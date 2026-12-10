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
    parent: Option<usize>,
    key: Option<String>,
    depth: usize,
    meta: DirMetadata,
}

/// Generic bounded-concurrency iterative tree walker used by [`Backend::estimate_tree`].
///
/// Uses a DFS stack and keeps at most `max_concurrent_lists` futures in flight
/// so memory stays proportional to the directory tree rather than spawning
/// millions of pinned futures simultaneously.
pub(crate) async fn walk_tree<B: Backend>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    max_depth: Option<usize>,
) -> Result<HashMap<String, DirMetadata>> {
    let max_conc = max_concurrent_lists.max(1);
    let mut nodes = vec![DirNode {
        parent: None,
        key: Some(String::new()),
        depth: 0,
        meta: DirMetadata::default(),
    }];
    // Pending (node_idx, full_path) to list. LIFO (DFS) keeps the frontier small.
    let mut stack = vec![(0, root.to_owned())];
    let mut in_flight = FuturesUnordered::new();

    loop {
        while in_flight.len() < max_conc {
            let Some((node_idx, path)) = stack.pop() else {
                break;
            };
            in_flight.push(async move { (node_idx, backend.list_dir(&path).await) });
        }

        let Some((node_idx, res)) = in_flight.next().await else {
            break;
        };
        let listing = res?;
        nodes[node_idx].meta = listing.files;

        let child_depth = nodes[node_idx].depth + 1;
        let retain_child = max_depth.is_none_or(|d| child_depth <= d);
        let parent_key = retain_child.then(|| nodes[node_idx].key.clone()).flatten();

        for subdir in listing.subdirs {
            let sub_key = parent_key.as_deref().map(|pk| {
                let name = subdir.rsplit('/').next().unwrap_or_default();
                if pk.is_empty() {
                    name.to_owned()
                } else {
                    format!("{pk}/{name}")
                }
            });
            let child_idx = nodes.len();
            nodes.push(DirNode {
                parent: Some(node_idx),
                key: sub_key,
                depth: child_depth,
                meta: DirMetadata::default(),
            });
            stack.push((child_idx, subdir));
        }
    }

    // Bottom-up roll-up: every child is pushed after its parent (`parent < child`).
    for i in (1..nodes.len()).rev() {
        let meta = nodes[i].meta;
        if let Some(parent_idx) = nodes[i].parent {
            nodes[parent_idx].meta.total_size += meta.total_size;
            nodes[parent_idx].meta.file_count += meta.file_count;
        }
    }

    Ok(nodes
        .into_iter()
        .filter_map(|n| n.key.map(|k| (k, n.meta)))
        .collect())
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::executor::block_on;

    use super::*;
    use crate::Listing;
    use crate::test_utils::{expected, meta};

    /// Maps a directory path to its listing.
    struct FakeBackend(HashMap<&'static str, Listing>);

    impl Backend for FakeBackend {
        fn list_dir(&self, dir: &str) -> impl Future<Output = Result<Listing>> + Send {
            ready(Ok(self.0[dir].clone()))
        }
    }

    fn listing(subdirs: &[&str], files: DirMetadata) -> Listing {
        let subdirs = subdirs.iter().map(|dir| dir.to_string()).collect();
        Listing { subdirs, files }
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
        assert_eq!(
            block_on(estimate(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS)).unwrap(),
            expected(&[
                ("", meta(131, 6)),
                ("a", meta(130, 4)),
                ("a/b", meta(120, 2)),
                ("a/c", meta(7, 1)),
                ("empty", meta(0, 0)),
            ])
        );
        assert_eq!(
            block_on(estimate_with_max_depth(
                &backend,
                "/data",
                DEFAULT_MAX_CONCURRENT_LISTS,
                Some(0)
            ))
            .unwrap(),
            expected(&[("", meta(131, 6))])
        );
        assert_eq!(
            block_on(estimate_with_max_depth(
                &backend,
                "/data",
                DEFAULT_MAX_CONCURRENT_LISTS,
                Some(1)
            ))
            .unwrap(),
            expected(&[
                ("", meta(131, 6)),
                ("a", meta(130, 4)),
                ("empty", meta(0, 0))
            ])
        );
    }

    /// A root with `subdirs` empty subdirectories, each holding one file,
    /// that tracks how many listings are in flight.
    #[derive(Default)]
    struct CountingBackend {
        subdirs: usize,
        in_flight: AtomicUsize,
        peak_in_flight: AtomicUsize,
    }

    impl Backend for CountingBackend {
        async fn list_dir(&self, dir: &str) -> Result<Listing> {
            let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_in_flight.fetch_max(in_flight, Ordering::SeqCst);
            tokio::task::yield_now().await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            let subdirs = match dir {
                "/" => (0..self.subdirs).map(|i| format!("/{i}")).collect(),
                _ => Vec::new(),
            };
            Ok(Listing {
                subdirs,
                files: meta(1, 1),
            })
        }
    }

    /// Estimates a root with 10 subdirectories, returning the most listings
    /// seen in flight at once.
    async fn peak_in_flight(max_concurrent_lists: usize) -> usize {
        let backend = CountingBackend {
            subdirs: 10,
            ..Default::default()
        };
        let dirs = estimate(&backend, "/", max_concurrent_lists).await.unwrap();
        assert_eq!(dirs[""], meta(11, 11));
        backend.peak_in_flight.load(Ordering::SeqCst)
    }

    #[tokio::test]
    async fn lists_at_most_max_concurrent_dirs_at_once() {
        assert_eq!(peak_in_flight(3).await, 3);
        assert_eq!(peak_in_flight(1).await, 1);
        assert_eq!(peak_in_flight(0).await, 1);
    }

    #[test]
    fn estimate_is_send() {
        fn assert_send(_: impl Send) {}
        assert_send(estimate(&CountingBackend::default(), "/", 1));
    }
}
