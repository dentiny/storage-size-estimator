use std::ops::AddAssign;

/// Aggregated metadata of a directory, covering all files under it
/// recursively.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirMetadata {
    /// Total size of all files under the directory, in bytes.
    pub total_size: u64,
    /// Number of files under the directory.
    pub file_count: u64,
}

impl DirMetadata {
    pub(crate) fn add_file(&mut self, size: u64) {
        self.total_size += size;
        self.file_count += 1;
    }
}

impl AddAssign for DirMetadata {
    fn add_assign(&mut self, rhs: Self) {
        self.total_size += rhs.total_size;
        self.file_count += rhs.file_count;
    }
}
