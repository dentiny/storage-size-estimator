use std::collections::{HashMap, VecDeque};
use std::future::Future;

use futures::TryStreamExt;
use futures::stream::{FuturesUnordered, StreamExt};
use opendal::Operator;

use crate::{Backend, DirCache, DirMetadata, Error, Listing, Result};

mod shard_stream;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timestamp_layer;

use shard_stream::{ShardTask, entry_info, poll_shard};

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
                let info = entry_info(&self.operator, &entry).await?;
                listing.files.add_file_with_times(
                    info.size,
                    info.last_modified,
                    info.last_modified,
                );
            }
        }
        Ok(listing)
    }

    async fn estimate_tree(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let mut result = HashMap::new();
        self.estimate_tree_stream(
            root,
            max_concurrent_lists,
            max_depth,
            None,
            |key, meta| {
                result.insert(key, meta);
                std::future::ready(Ok(()))
            },
        )
        .await?;
        Ok(result)
    }

    async fn estimate_tree_with_cache(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        _cache: Option<&dyn DirCache>,
    ) -> Result<HashMap<String, DirMetadata>> {
        self.estimate_tree(root, max_concurrent_lists, max_depth)
            .await
    }

    /// Two-phase streaming estimator for object storage:
    /// 1. Shallow non-recursive listing of `root` to discover top-level shards.
    /// 2. Concurrent `recursive(true)` `ListObjectsV2` streams across shards,
    ///    emitting completed directories bottom-up using an O(depth) prefix
    ///    stack per active shard.
    async fn estimate_tree_stream<F, Fut>(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        _cache: Option<&dyn DirCache>,
        mut on_dir: F,
    ) -> Result<DirMetadata>
    where
        F: FnMut(String, DirMetadata) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        let root_prefix = self.operator_dir(root)?.trim_start_matches('/').to_owned();
        let top = self.list_dir(root).await?;
        let mut root_meta = top.files;

        let mut pending_shards = VecDeque::with_capacity(top.subdirs.len());
        for sub_url in top.subdirs {
            let shard_key = sub_url
                .rsplit('/')
                .next()
                .filter(|s| !s.is_empty())
                .unwrap_or_default()
                .to_owned();
            let shard_prefix = self.operator_dir(&sub_url)?;
            pending_shards.push_back((shard_prefix, shard_key));
        }

        let max_conc = max_concurrent_lists.max(1);
        let mut in_flight = FuturesUnordered::new();

        loop {
            while in_flight.len() < max_conc {
                let Some((shard_prefix, shard_key)) = pending_shards.pop_front() else {
                    break;
                };
                in_flight.push(poll_shard(ShardTask::Open {
                    operator: self.operator.clone(),
                    root_prefix: root_prefix.clone(),
                    shard_prefix,
                    shard_key,
                    max_depth,
                }));
            }

            let Some(res) = in_flight.next().await else {
                break;
            };
            let (shard, item) = res?;
            match item {
                Some((key, meta)) => {
                    on_dir(key, meta).await?;
                    in_flight.push(poll_shard(ShardTask::Next(shard)));
                }
                None => {
                    root_meta += shard.shard_total;
                }
            }
        }

        on_dir(String::new(), root_meta).await?;
        Ok(root_meta)
    }
}
