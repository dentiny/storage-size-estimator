use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::SystemTime;

use crate::{DirCache, DirMetadata, Result};

/// Shared predicate type used by backends to filter entries by full path/URL.
pub(crate) type EntryFilter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Direct contents of a listed directory.
#[derive(Debug, Clone, Default)]
pub struct Listing {
    /// Paths of subdirectories, passed back to [`Backend::list_dir`] as-is.
    /// The last `/`-separated component, so no trailing `/`, names the
    /// directory in the estimate's result.
    pub subdirs: Vec<String>,
    /// Total size, count, and timestamps of files directly in the directory.
    pub files: DirMetadata,
    /// Creation timestamp of the directory itself, if tracked natively by the
    /// backend (e.g. a local filesystem directory inode). When `Some`, this
    /// value is used directly for the directory instead of aggregating from
    /// descendants.
    pub created_at: Option<SystemTime>,
    /// Last modification timestamp of the directory itself, if tracked
    /// natively by the backend. When `Some`, this value is used directly for
    /// the directory instead of aggregating from descendants.
    pub modified_at: Option<SystemTime>,
}

/// A storage that lists one directory at a time.
pub trait Backend: Sync {
    /// Lists the direct contents of `dir`, leaving out anything the estimate
    /// should ignore (e.g. hidden files or symlinks).
    fn list_dir(&self, dir: &str) -> impl Future<Output = Result<Listing>> + Send;

    /// Returns the directory's current modification timestamp without listing
    /// its contents, if the backend can query it cheaply (e.g. `stat` on a
    /// local filesystem).
    ///
    /// Used by [`estimate_with_cache`](fn@crate::estimate_with_cache) to skip
    /// listing directories whose `modified_at` matches the cache. Backends
    /// returning `Ok(None)` never prune via the cache.
    fn dir_modified_at(
        &self,
        _dir: &str,
    ) -> impl Future<Output = Result<Option<SystemTime>>> + Send {
        async { Ok(None) }
    }

    /// Estimates `root` recursively, returning metadata for directories up to
    /// `max_depth` (`None` returns every directory; `Some(0)` returns only
    /// `""`).
    ///
    /// Backends that support faster recursive listing (such as S3
    /// `ListObjectsV2` without a delimiter) can override
    /// [`estimate_tree_stream`](Self::estimate_tree_stream) instead.
    fn estimate_tree(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
    ) -> impl Future<Output = Result<HashMap<String, DirMetadata>>> + Send
    where
        Self: Sized,
    {
        self.estimate_tree_with_cache(root, max_concurrent_lists, max_depth, None)
    }

    /// Like [`estimate_tree`](Self::estimate_tree), but accepts an optional
    /// [`DirCache`] for `modified_at`-based incremental subtree pruning.
    fn estimate_tree_with_cache(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        cache: Option<&dyn DirCache>,
    ) -> impl Future<Output = Result<HashMap<String, DirMetadata>>> + Send
    where
        Self: Sized,
    {
        async move {
            let mut result = HashMap::new();
            self.estimate_tree_stream(root, max_concurrent_lists, max_depth, cache, |key, meta| {
                result.insert(key, meta);
                std::future::ready(Ok(()))
            })
            .await?;
            Ok(result)
        }
    }

    /// Streams each directory's final [`DirMetadata`] to `on_dir` as soon as
    /// its subtree completes, returning the root's final metadata.
    fn estimate_tree_stream<F, Fut>(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        cache: Option<&dyn DirCache>,
        on_dir: F,
    ) -> impl Future<Output = Result<DirMetadata>> + Send
    where
        Self: Sized,
        F: FnMut(String, DirMetadata) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        crate::estimate::walk_tree_stream(
            self,
            root,
            max_concurrent_lists,
            max_depth,
            cache,
            on_dir,
        )
    }
}
