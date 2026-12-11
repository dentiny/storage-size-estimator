use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::DirMetadata;

pub(crate) fn ts(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

pub(crate) fn meta(total_size: u64, file_count: u64) -> DirMetadata {
    DirMetadata {
        total_size,
        file_count,
        created_at: None,
        modified_at: None,
    }
}

pub(crate) fn meta_with_times(
    total_size: u64,
    file_count: u64,
    created_at: Option<u64>,
    modified_at: Option<u64>,
) -> DirMetadata {
    DirMetadata {
        total_size,
        file_count,
        created_at: created_at.map(ts),
        modified_at: modified_at.map(ts),
    }
}

pub(crate) fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}
