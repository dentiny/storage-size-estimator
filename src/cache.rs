use std::collections::HashMap;
use std::hash::BuildHasher;

use crate::DirMetadata;

/// Cache of previously estimated directory metadata used for
/// `modified_at`-based incremental subtree pruning.
///
/// When a directory's current `modified_at` matches the cached entry's
/// `modified_at`, [`estimate_with_cache`](crate::estimate_with_cache) skips
/// listing that directory and its entire subtree, reusing the cached metadata
/// instead.
///
/// On POSIX filesystems a directory's `mtime` only changes when direct entries
/// are added, removed, or renamed; modifying existing file contents or nested
/// subdirectories does not update ancestor `mtime`. Only enable this
/// optimization when that heuristic is acceptable (for example, append-only or
/// immutable dataset/checkpoint trees).
pub trait DirCache: Sync {
    /// Returns the previously cached metadata for `key` (a `/`-separated path
    /// relative to the estimate root, or `""` for the root itself).
    fn get(&self, key: &str) -> Option<DirMetadata>;

    /// Returns cached descendant entries strictly under `prefix` (or all
    /// non-root entries when `prefix` is `""`), filtered to `max_depth`.
    ///
    /// Called when `prefix` hits the cache so that the returned map still
    /// includes its cached descendants when `max_depth` retains them.
    fn descendants(&self, _prefix: &str, _max_depth: Option<usize>) -> Vec<(String, DirMetadata)> {
        Vec::new()
    }
}

impl<T: DirCache + ?Sized> DirCache for &T {
    fn get(&self, key: &str) -> Option<DirMetadata> {
        (**self).get(key)
    }

    fn descendants(&self, prefix: &str, max_depth: Option<usize>) -> Vec<(String, DirMetadata)> {
        (**self).descendants(prefix, max_depth)
    }
}

impl<S: BuildHasher + Sync> DirCache for HashMap<String, DirMetadata, S> {
    fn get(&self, key: &str) -> Option<DirMetadata> {
        self.get(key).copied()
    }

    fn descendants(&self, prefix: &str, max_depth: Option<usize>) -> Vec<(String, DirMetadata)> {
        self.iter()
            .filter(|(k, _)| {
                let is_descendant = if prefix.is_empty() {
                    !k.is_empty()
                } else {
                    k.strip_prefix(prefix)
                        .is_some_and(|rest| rest.starts_with('/'))
                };
                if !is_descendant {
                    return false;
                }
                let depth = k.bytes().filter(|&b| b == b'/').count() + 1;
                max_depth.is_none_or(|d| depth <= d)
            })
            .map(|(k, &v)| (k.clone(), v))
            .collect()
    }
}
