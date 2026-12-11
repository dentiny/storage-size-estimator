use std::collections::HashMap;
use std::future::Future;
use std::time::SystemTime;

use crate::{DirMetadata, Result};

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

    /// Estimates `root` recursively, returning metadata for directories up to
    /// `max_depth` (`None` returns every directory; `Some(0)` returns only
    /// `""`).
    ///
    /// Backends that support faster recursive listing (such as S3
    /// `ListObjectsV2` without a delimiter) can override this method.
    fn estimate_tree(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
    ) -> impl Future<Output = Result<HashMap<String, DirMetadata>>> + Send
    where
        Self: Sized,
    {
        crate::estimate::walk_tree(self, root, max_concurrent_lists, max_depth)
    }
}
