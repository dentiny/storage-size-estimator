use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::DirMetadata;

pub(crate) fn ts(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

pub(crate) fn meta(total_size: u64, file_count: u64) -> DirMetadata {
    let mut m = DirMetadata::default();
    m.total_size = total_size;
    m.file_count = file_count;
    m
}

pub(crate) fn meta_with_times(
    total_size: u64,
    file_count: u64,
    created_at: Option<u64>,
    modified_at: Option<u64>,
) -> DirMetadata {
    let mut m = meta(total_size, file_count);
    m.created_at = created_at.map(ts);
    m.modified_at = modified_at.map(ts);
    m
}

pub(crate) fn meta_from_sizes(sizes: &[u64]) -> DirMetadata {
    let mut m = DirMetadata::default();
    for &size in sizes {
        m.add_file(size);
    }
    m
}

pub(crate) fn meta_from_sizes_with_times(
    sizes: &[u64],
    created_at: Option<u64>,
    modified_at: Option<u64>,
) -> DirMetadata {
    let mut m = meta_from_sizes(sizes);
    m.created_at = created_at.map(ts);
    m.modified_at = modified_at.map(ts);
    m.oldest_file_modified_at = created_at.map(ts);
    m.latest_file_modified_at = modified_at.map(ts);
    m
}

pub(crate) fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect()
}
