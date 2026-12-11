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
/// subdirectories does not update ancestor `mtime`. Additionally, cross-directory
/// hard-link deduplication only spans directories actually listed in the current
/// run. Only enable this optimization when those heuristics are acceptable (for
/// example, append-only or immutable dataset/checkpoint trees).
pub trait DirCache: Sync {
    /// Returns the previously cached metadata for `key` (a `/`-separated path
    /// relative to the estimate root, or `""` for the root itself).
    fn get(&self, key: &str) -> Option<DirMetadata>;

    /// Returns cached descendant entries strictly under `prefix` (or all
    /// non-root entries when `prefix` is `""`), filtered to `max_depth`.
    ///
    /// Called when `prefix` hits the cache so that the returned map or stream
    /// still includes its cached descendants when `max_depth` retains them.
    /// Implementations should return entries in bottom-up order (children
    /// before parents) to preserve [`estimate_stream`](crate::estimate_stream)'s
    /// ordering guarantee.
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
        let mut entries: Vec<(String, DirMetadata)> = self
            .iter()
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
            .collect();
        // Sort longest paths first so children always precede their parents.
        entries.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{expected, meta};

    #[test]
    fn hashmap_descendants_are_ordered_bottom_up() {
        let cache = expected(&[
            ("", meta(10, 4)),
            ("a", meta(8, 3)),
            ("a/b", meta(5, 2)),
            ("a/b/c", meta(3, 1)),
            ("a/d", meta(2, 1)),
            ("other", meta(1, 1)),
        ]);

        let under_root: Vec<String> = cache
            .descendants("", None)
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        let pos = |k: &str| under_root.iter().position(|x| x == k).unwrap();
        more_asserts::assert_lt!(pos("a/b/c"), pos("a/b"));
        more_asserts::assert_lt!(pos("a/b"), pos("a"));
        more_asserts::assert_lt!(pos("a/d"), pos("a"));
        assert!(!under_root.iter().any(|k| k.is_empty()));

        let under_a: Vec<String> = cache
            .descendants("a", None)
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(under_a, vec!["a/b/c", "a/b", "a/d"]);

        let depth2: Vec<String> = cache
            .descendants("a", Some(2))
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(depth2, vec!["a/b", "a/d"]);
    }
}
