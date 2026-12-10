use futures::stream::BoxStream;

use crate::{Entry, Result};

/// Recursively lists everything under a root, as a flat stream of entries.
///
/// Implementations decide which entries to skip (e.g. hidden files or
/// symlinks on a local filesystem); the aggregator counts everything it
/// receives.
pub trait Lister {
    /// Absolute path of the directory being listed, e.g. `/data` or
    /// `s3://bucket/prefix`. Every emitted entry is under it.
    fn root(&self) -> &str;

    /// Recursively lists all files and directories under [`root`](Self::root),
    /// excluding the root itself. Entries come in no particular order. If
    /// listing fails, the stream yields an `Err`.
    fn list(&self) -> BoxStream<'_, Result<Entry>>;
}
