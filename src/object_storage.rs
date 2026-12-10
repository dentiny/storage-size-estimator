use std::collections::HashMap;
use std::time::Duration;

use futures::TryStreamExt;
use futures::stream::{self, StreamExt};
use opendal::Operator;

use crate::{Backend, DirMetadata, Error, Listing, Result};

const MAX_LIST_RETRIES: usize = 5;

/// Lists object storage through an OpenDAL [`Operator`], e.g. S3.
///
/// Directories are `/`-delimited prefixes. Paths are URLs under
/// [`root`](Self::root), e.g. `s3://bucket/warehouse/a`.
#[derive(Debug, Clone)]
pub struct ObjectStorageBackend {
    operator: Operator,
    /// `{scheme}://{name}{operator root}` without a trailing `/`, e.g.
    /// `s3://bucket`.
    root: String,
}

impl ObjectStorageBackend {
    /// Creates a backend listing through `operator`.
    pub fn new(operator: Operator) -> Self {
        let info = operator.info();
        let root = format!(
            "{}://{}{}",
            info.scheme(),
            info.name(),
            info.root().trim_end_matches('/')
        );
        Self { operator, root }
    }

    /// URL of the operator's root, e.g. `s3://bucket`. Directories passed to
    /// [`estimate`](fn@crate::estimate) must be this or under it.
    pub fn root(&self) -> &str {
        &self.root
    }

    /// Converts a URL under the root into the operator-relative directory
    /// path OpenDAL lists, e.g. `s3://bucket/a` into `a/`, and the root into
    /// `/`.
    fn operator_dir(&self, dir: &str) -> Result<String> {
        match dir.strip_prefix(&self.root) {
            Some(rest) if rest.is_empty() || rest.starts_with('/') => {
                Ok(format!("{}/", rest.trim_matches('/')))
            }
            _ => Err(Error::PathOutsideRoot {
                path: dir.to_owned(),
                root: self.root.clone(),
            }),
        }
    }

    /// Lists a single prefix recursively (without delimiter) with retries on
    /// transient object-storage errors, accumulating into `dirs` up to
    /// `max_depth` relative to `root_prefix`.
    async fn list_prefix_recursive(
        &self,
        root_prefix: &str,
        prefix: &str,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let mut attempt = 0;
        loop {
            match self
                .list_prefix_recursive_once(root_prefix, prefix, max_depth)
                .await
            {
                Ok(map) => return Ok(map),
                Err(Error::Opendal(err)) if err.is_temporary() && attempt < MAX_LIST_RETRIES => {
                    attempt += 1;
                    let delay = Duration::from_millis(200 * (1u64 << attempt.min(5)));
                    tokio::time::sleep(delay).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn list_prefix_recursive_once(
        &self,
        root_prefix: &str,
        prefix: &str,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let mut lister = self.operator.lister_with(prefix).recursive(true).await?;
        let mut map: HashMap<String, DirMetadata> = HashMap::new();

        while let Some(entry) = lister.try_next().await? {
            let entry_path = entry.path();
            let rel = if root_prefix.is_empty() {
                entry_path
            } else {
                match entry_path.strip_prefix(root_prefix) {
                    Some(r) => r,
                    None => continue,
                }
            };
            let rel = rel.trim_start_matches('/');
            if rel.is_empty() {
                continue;
            }

            let metadata = entry.metadata();
            if metadata.is_dir() {
                let dir_key = rel.trim_end_matches('/');
                if !dir_key.is_empty() {
                    let depth = dir_key.bytes().filter(|&b| b == b'/').count() + 1;
                    if max_depth.is_none_or(|d| depth <= d) {
                        map.entry(dir_key.to_owned()).or_default();
                    }
                }
                continue;
            }

            let size = if metadata.is_file() {
                metadata.content_length()
            } else {
                self.operator.stat(entry_path).await?.content_length()
            };

            // Roll up into root `""`
            let root_entry = map.entry(String::new()).or_default();
            root_entry.total_size += size;
            root_entry.file_count += 1;

            if max_depth == Some(0) {
                continue;
            }

            // Roll up into every ancestor directory prefix of `rel`
            let mut depth = 0usize;
            for (idx, b) in rel.bytes().enumerate() {
                if b == b'/' {
                    depth += 1;
                    if let Some(limit) = max_depth {
                        if depth > limit {
                            break;
                        }
                    }
                    let dir_key = &rel[..idx];
                    if let Some(m) = map.get_mut(dir_key) {
                        m.total_size += size;
                        m.file_count += 1;
                    } else {
                        map.insert(
                            dir_key.to_owned(),
                            DirMetadata {
                                total_size: size,
                                file_count: 1,
                            },
                        );
                    }
                }
            }
        }
        Ok(map)
    }
}

impl Backend for ObjectStorageBackend {
    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let operator_dir = self.operator_dir(dir)?;
        let mut attempt = 0;
        loop {
            let res: Result<Listing> = async {
                let mut lister = self.operator.lister(&operator_dir).await?;
                let mut listing = Listing::default();
                while let Some(entry) = lister.try_next().await? {
                    if entry.path() == operator_dir {
                        continue;
                    }
                    let metadata = entry.metadata();
                    if metadata.is_dir() {
                        let path = format!("{}/{}", self.root, entry.path().trim_end_matches('/'));
                        listing.subdirs.push(path);
                        continue;
                    }

                    listing.files.total_size += if metadata.is_file() {
                        metadata.content_length()
                    } else {
                        self.operator.stat(entry.path()).await?.content_length()
                    };
                    listing.files.file_count += 1;
                }
                Ok(listing)
            }
            .await;

            match res {
                Ok(l) => return Ok(l),
                Err(Error::Opendal(err)) if err.is_temporary() && attempt < MAX_LIST_RETRIES => {
                    attempt += 1;
                    let delay = Duration::from_millis(200 * (1u64 << attempt.min(5)));
                    tokio::time::sleep(delay).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Two-phase fast estimator for object storage:
    /// 1. Shallow non-recursive listing of `root` to discover top-level shards.
    /// 2. Concurrent `recursive(true)` `ListObjectsV2` streams across shards
    ///    (1,000 objects per HTTP request instead of 1 request per directory).
    async fn estimate_tree(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let max_conc = max_concurrent_lists.max(1);
        let root_dir = self.operator_dir(root)?;
        let root_prefix = root_dir.trim_start_matches('/').to_owned();

        // Phase 1: list root non-recursively to fan out across top-level prefixes.
        let top = self.list_dir(root).await?;
        let mut merged: HashMap<String, DirMetadata> = HashMap::new();
        merged.insert(String::new(), top.files);

        if top.subdirs.is_empty() {
            return Ok(merged);
        }

        // Convert top-level subdir URLs to operator-relative prefixes (with trailing `/`).
        let mut shards: Vec<String> = Vec::with_capacity(top.subdirs.len());
        for sub_url in top.subdirs {
            let sub_op_dir = self.operator_dir(&sub_url)?;
            // Ensure the top-level directory exists in the result even if empty.
            let rel = sub_op_dir
                .trim_start_matches('/')
                .strip_prefix(&root_prefix)
                .unwrap_or("")
                .trim_matches('/');
            if !rel.is_empty() && max_depth.is_none_or(|d| 1 <= d) {
                merged.entry(rel.to_owned()).or_default();
            }
            shards.push(sub_op_dir);
        }

        // Phase 2: stream each shard concurrently with `recursive(true)`.
        let root_prefix_ref = root_prefix.as_str();
        let shard_maps: Vec<Result<HashMap<String, DirMetadata>>> = stream::iter(shards)
            .map(|shard| async move {
                self.list_prefix_recursive(root_prefix_ref, &shard, max_depth)
                    .await
            })
            .buffer_unordered(max_conc)
            .collect()
            .await;

        for shard_res in shard_maps {
            let shard_map = shard_res?;
            for (k, v) in shard_map {
                let entry = merged.entry(k).or_default();
                entry.total_size += v.total_size;
                entry.file_count += v.file_count;
            }
        }

        Ok(merged)
    }
}

#[cfg(test)]
mod tests {
    use opendal::services::Memory;

    use super::*;
    use crate::test_utils::{expected, meta};
    use crate::{DEFAULT_MAX_CONCURRENT_LISTS, estimate, estimate_with_max_depth};

    /// Creates a backend over in-memory objects of the given sizes.
    async fn backend(objects: &[(&str, usize)]) -> ObjectStorageBackend {
        let operator = Operator::new(Memory::default()).unwrap();
        for (path, size) in objects {
            operator.write(path, vec![0u8; *size]).await.unwrap();
        }
        ObjectStorageBackend::new(operator)
    }

    #[tokio::test]
    async fn nested_objects_roll_up() {
        let backend = backend(&[
            ("a/b/c.parquet", 100),
            ("a/d.parquet", 20),
            ("e.parquet", 3),
            ("foo/x", 1),
            ("foobar/y", 2),
        ])
        .await;
        assert_eq!(
            estimate(&backend, backend.root(), DEFAULT_MAX_CONCURRENT_LISTS)
                .await
                .unwrap(),
            expected(&[
                ("", meta(126, 5)),
                ("a", meta(120, 2)),
                ("a/b", meta(100, 1)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
        assert_eq!(
            estimate_with_max_depth(
                &backend,
                backend.root(),
                DEFAULT_MAX_CONCURRENT_LISTS,
                Some(0)
            )
            .await
            .unwrap(),
            expected(&[("", meta(126, 5))])
        );
        assert_eq!(
            estimate_with_max_depth(
                &backend,
                backend.root(),
                DEFAULT_MAX_CONCURRENT_LISTS,
                Some(1)
            )
            .await
            .unwrap(),
            expected(&[
                ("", meta(126, 5)),
                ("a", meta(120, 2)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
    }

    #[tokio::test]
    async fn sub_prefix_as_root() {
        let backend =
            backend(&[("warehouse/t1/f", 7), ("warehouse/f", 1), ("other/f", 1000)]).await;
        let root = format!("{}/warehouse/", backend.root());
        assert_eq!(
            estimate(&backend, &root, DEFAULT_MAX_CONCURRENT_LISTS)
                .await
                .unwrap(),
            expected(&[("", meta(8, 2)), ("t1", meta(7, 1))])
        );
    }

    #[tokio::test]
    async fn path_outside_root_is_an_error() {
        let backend = backend(&[]).await;
        let err = estimate(&backend, "s3://other/a", DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::PathOutsideRoot { .. }));
    }
}
