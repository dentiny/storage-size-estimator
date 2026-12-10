/// Aggregated metadata of a directory, covering all files under it
/// recursively.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirMetadata {
    /// Total size of all files under the directory, in bytes.
    pub total_size: u64,
    /// Number of files under the directory.
    pub file_count: u64,
}
