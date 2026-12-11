use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures::TryStreamExt;
use futures::stream::{FuturesUnordered, StreamExt};
use opendal::Operator;

use crate::backend::EntryFilter;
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
#[derive(Clone)]
pub struct ObjectStorageBackend {
    operator: Operator,
    /// `{scheme}://{name}{operator root}` without a trailing `/`, e.g.
    /// `s3://bucket`.
    root: String,
    /// Optional predicate deciding whether an entry (by full URL) is included.
    filter: Option<EntryFilter>,
}

impl fmt::Debug for ObjectStorageBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStorageBackend")
            .field("root", &self.root)
            .field("has_custom_filter", &self.filter.is_some())
            .finish_non_exhaustive()
    }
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
        Self {
            operator,
            root,
            filter: None,
        }
    }

    /// Sets a custom predicate deciding whether an object or prefix should be
    /// included (`true` = include, `false` = skip), receiving the entry's full
    /// URL (e.g. `s3://bucket/warehouse/a/file.parquet`).
    pub fn with_filter(mut self, filter: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(filter));
        self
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
            if let Some(filter) = &self.filter {
                let url = format!("{}/{}", self.root, entry.path().trim_end_matches('/'));
                if !filter(&url) {
                    continue;
                }
            }
            if entry.metadata().is_dir() {
                listing.subdirs.push(format!(
                    "{}/{}",
                    self.root,
                    entry.path().trim_end_matches('/')
                ));
            } else {
                entry_info(&self.operator, &entry)
                    .await?
                    .add_to(&mut listing.files);
            }
        }
        Ok(listing)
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
                    root_url: self.root.clone(),
                    root_prefix: root_prefix.clone(),
                    shard_prefix,
                    shard_key,
                    max_depth,
                    filter: self.filter.clone(),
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
