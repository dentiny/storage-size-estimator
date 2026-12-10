use std::collections::HashMap;

use crate::{Backend, DirMetadata, estimate};

pub(crate) fn meta(total_size: u64, file_count: u64) -> DirMetadata {
    DirMetadata {
        total_size,
        file_count,
    }
}

pub(crate) fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

/// Estimates `root`, keyed by directory relative to it (`""` for the root), so
/// assertions don't depend on where the test tree lives. Panics if a key isn't
/// under `root`.
pub(crate) async fn estimate_relative(
    backend: &impl Backend,
    root: &str,
) -> HashMap<String, DirMetadata> {
    let dirs = estimate(backend, root).await.unwrap();
    dirs.into_iter()
        .map(|(dir, meta)| {
            let dir = dir.strip_prefix(root).unwrap().trim_start_matches('/');
            (dir.to_owned(), meta)
        })
        .collect()
}
