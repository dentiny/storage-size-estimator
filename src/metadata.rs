use std::ops::AddAssign;
use std::time::SystemTime;

/// Aggregated metadata of a directory, covering all files under it
/// recursively.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirMetadata {
    /// Total size of all files under the directory, in bytes.
    pub total_size: u64,
    /// Number of files under the directory.
    pub file_count: u64,
    /// Creation timestamp of the directory, if available.
    ///
    /// On local filesystems this is the directory's own creation time. On
    /// object storage this is the earliest timestamp among all objects under
    /// the directory.
    pub created_at: Option<SystemTime>,
    /// Last modification timestamp of the directory, if available.
    ///
    /// On local filesystems this is the directory's last modification time. On
    /// object storage this is the latest modification timestamp among all
    /// objects under the directory.
    pub modified_at: Option<SystemTime>,
}

fn merge_min(a: Option<SystemTime>, b: Option<SystemTime>) -> Option<SystemTime> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn merge_max(a: Option<SystemTime>, b: Option<SystemTime>) -> Option<SystemTime> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

impl DirMetadata {
    pub(crate) fn add_file(&mut self, size: u64) {
        self.total_size += size;
        self.file_count += 1;
    }

    /// Records a single file with optional creation and modification
    /// timestamps, updating `total_size`, `file_count`, `created_at` (earliest),
    /// and `modified_at` (latest).
    pub fn add_file_with_times(
        &mut self,
        size: u64,
        created_at: Option<SystemTime>,
        modified_at: Option<SystemTime>,
    ) {
        self.add_file(size);
        self.created_at = merge_min(self.created_at, created_at);
        self.modified_at = merge_max(self.modified_at, modified_at);
    }
}

impl AddAssign for DirMetadata {
    fn add_assign(&mut self, rhs: Self) {
        self.total_size += rhs.total_size;
        self.file_count += rhs.file_count;
        self.created_at = merge_min(self.created_at, rhs.created_at);
        self.modified_at = merge_max(self.modified_at, rhs.modified_at);
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;

    fn ts(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn add_file_with_times_tracks_min_created_and_max_modified() {
        let mut m = DirMetadata::default();
        m.add_file_with_times(10, Some(ts(200)), Some(ts(300)));
        m.add_file_with_times(5, Some(ts(100)), Some(ts(250)));
        m.add_file_with_times(1, Some(ts(150)), Some(ts(400)));
        m.add_file_with_times(2, None, None);

        assert_eq!(m.total_size, 18);
        assert_eq!(m.file_count, 4);
        assert_eq!(m.created_at, Some(ts(100)));
        assert_eq!(m.modified_at, Some(ts(400)));
    }

    #[test]
    fn add_assign_merges_timestamps() {
        let mut a = DirMetadata {
            total_size: 10,
            file_count: 1,
            created_at: Some(ts(200)),
            modified_at: Some(ts(300)),
        };
        let b = DirMetadata {
            total_size: 20,
            file_count: 2,
            created_at: Some(ts(100)),
            modified_at: Some(ts(500)),
        };
        a += b;
        assert_eq!(a.total_size, 30);
        assert_eq!(a.file_count, 3);
        assert_eq!(a.created_at, Some(ts(100)));
        assert_eq!(a.modified_at, Some(ts(500)));

        // Merging None does not clobber existing timestamps.
        a += DirMetadata::default();
        assert_eq!(a.created_at, Some(ts(100)));
        assert_eq!(a.modified_at, Some(ts(500)));

        // Merging Some into None populates timestamps.
        let mut empty = DirMetadata::default();
        empty += b;
        assert_eq!(empty.created_at, Some(ts(100)));
        assert_eq!(empty.modified_at, Some(ts(500)));
    }
}
