use std::future::Future;

use crate::Result;

/// A direct child of a listed directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Child {
    /// A file of `size` bytes.
    File { size: u64 },
    /// A subdirectory, which is listed recursively.
    Dir { path: String },
}

/// A storage that lists one directory at a time.
pub trait Backend {
    /// Lists the direct children of `dir`, leaving out anything the estimate
    /// should ignore (e.g. hidden files or symlinks). Paths of returned
    /// [`Child::Dir`]s are passed back to `list_dir` as-is, and become keys of
    /// the estimate's result.
    fn list_dir(&self, dir: &str) -> impl Future<Output = Result<Vec<Child>>> + Send;
}
