use std::future::Future;

use crate::{DirMetadata, Result};

/// Direct contents of a listed directory.
#[derive(Debug, Clone, Default)]
pub struct Listing {
    /// Paths of subdirectories, passed back to [`Backend::list_dir`] as-is.
    /// The last `/`-separated component, so no trailing `/`, names the
    /// directory in the estimate's result.
    pub subdirs: Vec<String>,
    /// Total size and count of files directly in the directory.
    pub files: DirMetadata,
}

/// A storage that lists one directory at a time.
pub trait Backend {
    /// Lists the direct contents of `dir`, leaving out anything the estimate
    /// should ignore (e.g. hidden files or symlinks).
    fn list_dir(&self, dir: &str) -> impl Future<Output = Result<Listing>> + Send;
}
