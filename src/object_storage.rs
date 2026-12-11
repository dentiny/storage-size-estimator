use std::collections::HashMap;
use std::time::SystemTime;

use futures::TryStreamExt;
use futures::stream::{self, StreamExt};
use opendal::{Entry, Operator};

use crate::{Backend, DirMetadata, Error, Listing, Result};

#[derive(Clone, Copy)]
struct EntryInfo {
    size: u64,
    last_modified: Option<SystemTime>,
}

fn add_file(dirs: &mut HashMap<String, DirMetadata>, key: &str, info: EntryInfo) {
    if let Some(m) = dirs.get_mut(key) {
        m.add_file_with_times(info.size, info.last_modified, info.last_modified);
    } else {
        dirs.entry(key.to_owned()).or_default().add_file_with_times(
            info.size,
            info.last_modified,
            info.last_modified,
        );
    }
}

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

    /// Services like S3 report size and last-modified time when listing;
    /// others only report them on stat.
    async fn entry_info(&self, entry: &Entry) -> Result<EntryInfo> {
        let meta = entry.metadata();
        if meta.is_file() {
            Ok(EntryInfo {
                size: meta.content_length(),
                last_modified: meta.last_modified().map(SystemTime::from),
            })
        } else {
            let meta = self.operator.stat(entry.path()).await?;
            Ok(EntryInfo {
                size: meta.content_length(),
                last_modified: meta.last_modified().map(SystemTime::from),
            })
        }
    }

    /// Lists a single prefix recursively (without delimiter) and accumulates
    /// directory totals up to `max_depth` relative to `root_prefix`.
    async fn list_prefix_recursive(
        &self,
        root_prefix: &str,
        prefix: &str,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let mut lister = self.operator.lister_with(prefix).recursive(true).await?;
        let mut map = HashMap::new();

        while let Some(entry) = lister.try_next().await? {
            let Some(rel) = entry
                .path()
                .strip_prefix(root_prefix)
                .map(|r| r.trim_start_matches('/'))
                .filter(|r| !r.is_empty())
            else {
                continue;
            };

            if entry.metadata().is_dir() {
                let key = rel.trim_end_matches('/');
                let depth = key.bytes().filter(|&b| b == b'/').count() + 1;
                if !key.is_empty() && max_depth.is_none_or(|d| depth <= d) {
                    map.entry(key.to_owned()).or_default();
                }
                continue;
            }

            let info = self.entry_info(&entry).await?;
            add_file(&mut map, /*key=*/ "", info);
            for (idx, _) in rel.match_indices('/').take(max_depth.unwrap_or(usize::MAX)) {
                add_file(&mut map, &rel[..idx], info);
            }
        }
        Ok(map)
    }
}

impl Backend for ObjectStorageBackend {
    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let operator_dir = self.operator_dir(dir)?;
        let mut lister = self.operator.lister(&operator_dir).await?;
        let mut listing = Listing::default();
        while let Some(entry) = lister.try_next().await? {
            // OpenDAL may list the directory itself, or its zero-byte marker
            // object.
            if entry.path() == operator_dir {
                continue;
            }
            if entry.metadata().is_dir() {
                listing.subdirs.push(format!(
                    "{}/{}",
                    self.root,
                    entry.path().trim_end_matches('/')
                ));
            } else {
                let info = self.entry_info(&entry).await?;
                listing.files.add_file_with_times(
                    info.size,
                    info.last_modified,
                    info.last_modified,
                );
            }
        }
        Ok(listing)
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
        let root_prefix = self.operator_dir(root)?.trim_start_matches('/').to_owned();
        let top = self.list_dir(root).await?;
        let mut merged = HashMap::from([(String::new(), top.files)]);
        if top.subdirs.is_empty() {
            return Ok(merged);
        }

        let mut shards = Vec::with_capacity(top.subdirs.len());
        for sub_url in top.subdirs {
            if max_depth.is_none_or(|d| d >= 1)
                && let Some(name) = sub_url.rsplit('/').next().filter(|s| !s.is_empty())
            {
                merged.entry(name.to_owned()).or_default();
            }
            shards.push(self.operator_dir(&sub_url)?);
        }

        let root_prefix_ref = root_prefix.as_str();
        let mut shard_stream = stream::iter(shards)
            .map(|s| async move {
                self.list_prefix_recursive(root_prefix_ref, &s, max_depth)
                    .await
            })
            .buffer_unordered(max_concurrent_lists.max(1));

        while let Some(shard_map) = shard_stream.try_next().await? {
            for (k, v) in shard_map {
                *merged.entry(k).or_default() += v;
            }
        }
        Ok(merged)
    }

    async fn estimate_tree_with_cache(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        _cache: Option<&dyn crate::DirCache>,
    ) -> Result<HashMap<String, DirMetadata>> {
        self.estimate_tree(root, max_concurrent_lists, max_depth)
            .await
    }

    async fn estimate_tree_stream<F, Fut>(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        _cache: Option<&dyn crate::DirCache>,
        mut on_dir: F,
    ) -> Result<DirMetadata>
    where
        F: FnMut(String, DirMetadata) -> Fut + Send,
        Fut: std::future::Future<Output = Result<()>> + Send,
    {
        let mut dirs = self
            .estimate_tree(root, max_concurrent_lists, max_depth)
            .await?;
        let root_meta = dirs.get("").copied().unwrap_or_default();
        for (key, meta) in dirs.drain() {
            on_dir(key, meta).await?;
        }
        Ok(root_meta)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use opendal::raw::Timestamp;
    use opendal::services::Memory;

    use super::*;
    use crate::test_utils::{expected, meta};
    use crate::timestamp_layer::TimestampLayer;
    use crate::{DEFAULT_MAX_CONCURRENT_LISTS, estimate, estimate_with_max_depth};

    async fn backend(objects: &[(&str, usize)]) -> ObjectStorageBackend {
        let op = Operator::new(Memory::default()).unwrap();
        for (path, size) in objects {
            op.write(path, vec![0u8; *size]).await.unwrap();
        }
        ObjectStorageBackend::new(op)
    }

    #[tokio::test]
    async fn nested_objects_roll_up() {
        let b = backend(&[
            ("a/b/c.parquet", 100),
            ("a/d.parquet", 20),
            ("e.parquet", 3),
            ("foo/x", 1),
            ("foobar/y", 2),
        ])
        .await;
        let run = |d| estimate_with_max_depth(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS, d);
        assert_eq!(
            run(None).await.unwrap(),
            expected(&[
                ("", meta(126, 5)),
                ("a", meta(120, 2)),
                ("a/b", meta(100, 1)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
        assert_eq!(run(Some(0)).await.unwrap(), expected(&[("", meta(126, 5))]));
        assert_eq!(
            run(Some(1)).await.unwrap(),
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
        let b = backend(&[("warehouse/t1/f", 7), ("warehouse/f", 1), ("other/f", 1000)]).await;
        let root = format!("{}/warehouse/", b.root());
        assert_eq!(
            estimate(&b, &root, DEFAULT_MAX_CONCURRENT_LISTS)
                .await
                .unwrap(),
            expected(&[("", meta(8, 2)), ("t1", meta(7, 1))])
        );
    }

    #[tokio::test]
    async fn path_outside_root_is_an_error() {
        let b = backend(&[]).await;
        let outside = format!("{}2/a", b.root());
        let err = estimate(&b, &outside, DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::PathOutsideRoot { path, .. } if path == outside));
    }

    fn ts(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).unwrap()
    }

    fn st(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn meta_t(size: u64, count: u64, created: u64, modified: u64) -> DirMetadata {
        DirMetadata {
            total_size: size,
            file_count: count,
            created_at: Some(st(created)),
            modified_at: Some(st(modified)),
        }
    }

    #[tokio::test]
    async fn aggregates_earliest_created_and_latest_modified() {
        let objects = [
            ("top.txt", 3usize, 50i64),
            ("a/b/c.parquet", 100, 10),
            ("a/b/d.parquet", 20, 40),
            ("a/e.parquet", 5, 90),
            ("other/f.parquet", 7, 120),
        ];
        let times: HashMap<String, Timestamp> = objects
            .iter()
            .map(|(p, _, s)| ((*p).to_owned(), ts(*s)))
            .collect();

        let op = Operator::new(Memory::default())
            .unwrap()
            .layer(TimestampLayer::new(times));
        for (path, size, _) in objects {
            op.write(path, vec![0u8; size]).await.unwrap();
        }
        let b = ObjectStorageBackend::new(op);

        let run = |d| estimate_with_max_depth(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS, d);

        assert_eq!(
            run(None).await.unwrap(),
            expected(&[
                ("", meta_t(135, 5, 10, 120)),
                ("a", meta_t(125, 3, 10, 90)),
                ("a/b", meta_t(120, 2, 10, 40)),
                ("other", meta_t(7, 1, 120, 120)),
            ])
        );
        assert_eq!(
            run(Some(0)).await.unwrap(),
            expected(&[("", meta_t(135, 5, 10, 120))])
        );
        assert_eq!(
            run(Some(1)).await.unwrap(),
            expected(&[
                ("", meta_t(135, 5, 10, 120)),
                ("a", meta_t(125, 3, 10, 90)),
                ("other", meta_t(7, 1, 120, 120)),
            ])
        );
    }
}
