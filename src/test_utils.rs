use std::collections::HashMap;

use crate::DirMetadata;

pub(crate) fn meta(total_size: u64, file_count: u64) -> DirMetadata {
    DirMetadata {
        total_size,
        file_count,
    }
}

pub(crate) fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

/// Re-keys an estimate by directory relative to `root` (`""` for the root),
/// so assertions don't depend on where the test tree lives.
pub(crate) fn relative(
    root: &str,
    dirs: HashMap<String, DirMetadata>,
) -> HashMap<String, DirMetadata> {
    dirs.into_iter()
        .map(|(dir, meta)| {
            let dir = dir.strip_prefix(root).unwrap().trim_start_matches('/');
            (dir.to_owned(), meta)
        })
        .collect()
}
