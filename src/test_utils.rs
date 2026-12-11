use std::collections::HashMap;

use crate::DirMetadata;

pub(crate) fn meta(total_size: u64, file_count: u64) -> DirMetadata {
    DirMetadata {
        total_size,
        file_count,
        created_at: None,
        modified_at: None,
    }
}

pub(crate) fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}
