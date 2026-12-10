use std::collections::HashMap;

use futures::stream::{FuturesUnordered, StreamExt};

use crate::{Backend, DirMetadata, Result};

/// A reasonable `max_concurrent_lists` for [`estimate`](fn@estimate).
pub const DEFAULT_MAX_CONCURRENT_LISTS: usize = 64;

/// Recursively lists `root` and returns the metadata of every directory under
/// it, including `root` itself. Keys are `/`-separated paths relative to
/// `root`, e.g. `a/b`, and `""` for `root`.
///
/// Sibling directories are listed concurrently, with at most
/// `max_concurrent_lists` [`Backend::list_dir`] calls in flight at once; `0`
/// is treated as `1`.
pub async fn estimate(
    backend: &impl Backend,
    root: &str,
    max_concurrent_lists: usize,
) -> Result<HashMap<String, DirMetadata>> {
    estimate_with_max_depth(backend, root, max_concurrent_lists, None).await
}

/// Like [`estimate`], but only retains directories up to `max_depth` in the
/// returned map (`Some(0)` returns only `""`, `None` returns every directory).
///
/// All subdirectories are still traversed so totals are exact, while keeping
/// memory usage small when only top-level summaries are needed.
pub async fn estimate_with_max_depth(
    backend: &impl Backend,
    root: &str,
    max_concurrent_lists: usize,
    max_depth: Option<usize>,
) -> Result<HashMap<String, DirMetadata>> {
    backend
        .estimate_tree(root, max_concurrent_lists.max(1), max_depth)
        .await
}

struct DirNode {
    parent: usize,
    key: String,
    meta: DirMetadata,
}

/// Generic bounded-concurrency iterative tree walker used by [`Backend::estimate_tree`].
///
/// Uses a DFS stack and keeps at most `max_concurrent_lists` futures in flight
/// so memory stays proportional to the retained directory tree rather than
/// spawning millions of pinned futures simultaneously.
pub(crate) async fn walk_tree<B: Backend>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    max_depth: Option<usize>,
) -> Result<HashMap<String, DirMetadata>> {
    let max_conc = max_concurrent_lists.max(1);
    let mut nodes = vec![DirNode {
        parent: 0,
        key: String::new(),
        meta: DirMetadata::default(),
    }];
    // Pending `(target_idx, depth, path)` to list. Subdirectories deeper than
    // `max_depth` reuse their nearest retained ancestor's `target_idx` so
    // `nodes` stays O(1) when `max_depth == Some(0)`.
    let mut stack = vec![(0, 0, root.to_owned())];
    let mut in_flight = FuturesUnordered::new();

    loop {
        while in_flight.len() < max_conc {
            let Some((target_idx, depth, path)) = stack.pop() else {
                break;
            };
            in_flight.push(async move { (target_idx, depth, backend.list_dir(&path).await) });
        }
        let Some((target_idx, depth, res)) = in_flight.next().await else {
            break;
        };
        let listing = res?;
        nodes[target_idx].meta += listing.files;

        let child_depth = depth + 1;
        if max_depth.is_none_or(|d| child_depth <= d) {
            let parent_key = nodes[target_idx].key.clone();
            for subdir in listing.subdirs {
                let name = subdir.rsplit('/').next().unwrap_or_default();
                let key = if parent_key.is_empty() {
                    name.to_owned()
                } else {
                    format!("{parent_key}/{name}")
                };
                stack.push((nodes.len(), child_depth, subdir));
                nodes.push(DirNode {
                    parent: target_idx,
                    key,
                    meta: DirMetadata::default(),
                });
            }
        } else {
            for subdir in listing.subdirs {
                stack.push((target_idx, child_depth, subdir));
            }
        }
    }

    // Bottom-up roll-up: every child is pushed after its parent (`parent < child`).
    for i in (1..nodes.len()).rev() {
        let (parent, meta) = (nodes[i].parent, nodes[i].meta);
        nodes[parent].meta += meta;
    }

    Ok(nodes.into_iter().map(|n| (n.key, n.meta)).collect())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::executor::block_on;

    use super::*;
    use crate::Listing;
    use crate::test_utils::{expected, meta};

    struct FakeBackend(HashMap<&'static str, Listing>);

    impl Backend for FakeBackend {
        async fn list_dir(&self, dir: &str) -> Result<Listing> {
            Ok(self.0[dir].clone())
        }
    }

    fn listing(subdirs: &[&str], files: DirMetadata) -> Listing {
        Listing {
            subdirs: subdirs.iter().map(|s| (*s).to_owned()).collect(),
            files,
        }
    }

    #[test]
    fn nested_dirs_roll_up_to_all_ancestors() {
        let backend = FakeBackend(HashMap::from([
            ("/data", listing(&["/data/a", "/data/empty"], meta(1, 2))),
            ("/data/a", listing(&["/data/a/b", "/data/a/c"], meta(3, 1))),
            ("/data/a/b", listing(&[], meta(120, 2))),
            ("/data/a/c", listing(&[], meta(7, 1))),
            ("/data/empty", listing(&[], meta(0, 0))),
        ]));
        let run = |d| {
            block_on(estimate_with_max_depth(
                &backend,
                "/data",
                DEFAULT_MAX_CONCURRENT_LISTS,
                d,
            ))
            .unwrap()
        };
        assert_eq!(
            run(None),
            expected(&[
                ("", meta(131, 6)),
                ("a", meta(130, 4)),
                ("a/b", meta(120, 2)),
                ("a/c", meta(7, 1)),
                ("empty", meta(0, 0)),
            ])
        );
        assert_eq!(run(Some(0)), expected(&[("", meta(131, 6))]));
        assert_eq!(
            run(Some(1)),
            expected(&[
                ("", meta(131, 6)),
                ("a", meta(130, 4)),
                ("empty", meta(0, 0)),
            ])
        );
    }

    #[derive(Default)]
    struct CountingBackend {
        subdirs: usize,
        in_flight: AtomicUsize,
        peak_in_flight: AtomicUsize,
    }

    impl Backend for CountingBackend {
        async fn list_dir(&self, dir: &str) -> Result<Listing> {
            let n = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_in_flight.fetch_max(n, Ordering::SeqCst);
            tokio::task::yield_now().await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            let subdirs = if dir == "/" {
                (0..self.subdirs).map(|i| format!("/{i}")).collect()
            } else {
                Vec::new()
            };
            Ok(Listing {
                subdirs,
                files: meta(1, 1),
            })
        }
    }

    #[tokio::test]
    async fn lists_at_most_max_concurrent_dirs_at_once() {
        for (limit, want) in [(3, 3), (1, 1), (0, 1)] {
            let backend = CountingBackend {
                subdirs: 10,
                ..Default::default()
            };
            let dirs = estimate(&backend, "/", limit).await.unwrap();
            assert_eq!(dirs[""], meta(11, 11));
            assert_eq!(backend.peak_in_flight.load(Ordering::SeqCst), want);
        }
    }

    #[test]
    fn estimate_is_send() {
        fn assert_send(_: impl Send) {}
        assert_send(estimate(&CountingBackend::default(), "/", 1));
    }
}
