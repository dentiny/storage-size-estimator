use std::collections::HashMap;
use std::time::SystemTime;

use futures::stream::{FuturesUnordered, StreamExt};

use crate::{Backend, DirCache, DirMetadata, Listing, Result};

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

/// Like [`estimate_with_max_depth`], but uses `cache` to skip listing
/// directories whose current `modified_at` matches the cached entry.
///
/// See [`DirCache`] for details and POSIX `mtime` caveats.
pub async fn estimate_with_cache(
    backend: &impl Backend,
    root: &str,
    max_concurrent_lists: usize,
    max_depth: Option<usize>,
    cache: &impl DirCache,
) -> Result<HashMap<String, DirMetadata>> {
    backend
        .estimate_tree_with_cache(root, max_concurrent_lists.max(1), max_depth, Some(cache))
        .await
}

struct DirNode {
    parent: usize,
    key: String,
    meta: DirMetadata,
    own_created_at: Option<SystemTime>,
    own_modified_at: Option<SystemTime>,
}

enum VisitOutcome {
    Cached(DirMetadata),
    Listed(Listing),
}

fn join_key(parent_key: &str, name: &str) -> String {
    if parent_key.is_empty() {
        name.to_owned()
    } else {
        format!("{parent_key}/{name}")
    }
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
    cache: Option<&dyn DirCache>,
) -> Result<HashMap<String, DirMetadata>> {
    let max_conc = max_concurrent_lists.max(1);
    let mut nodes = vec![DirNode {
        parent: 0,
        key: String::new(),
        meta: DirMetadata::default(),
        own_created_at: None,
        own_modified_at: None,
    }];
    // Pending `(target_idx, depth, key, path)` to visit. Subdirectories deeper
    // than `max_depth` reuse their nearest retained ancestor's `target_idx` so
    // `nodes` stays O(1) when `max_depth == Some(0)`.
    let mut stack = vec![(0, 0, String::new(), root.to_owned())];
    let mut in_flight = FuturesUnordered::new();
    let mut cached_descendants = Vec::new();

    loop {
        while in_flight.len() < max_conc {
            let Some((target_idx, depth, key, path)) = stack.pop() else {
                break;
            };
            in_flight.push(async move {
                if let Some(cache) = cache
                    && let Some(cached) = cache.get(&key)
                    && cached.modified_at.is_some()
                    && backend.dir_modified_at(&path).await? == cached.modified_at
                {
                    return Result::Ok((target_idx, depth, key, VisitOutcome::Cached(cached)));
                }
                let listing = backend.list_dir(&path).await?;
                Result::Ok((target_idx, depth, key, VisitOutcome::Listed(listing)))
            });
        }
        let Some(res) = in_flight.next().await else {
            break;
        };
        let (target_idx, depth, key, outcome) = res?;
        let within_depth = max_depth.is_none_or(|d| depth <= d);

        match outcome {
            VisitOutcome::Cached(cached) => {
                nodes[target_idx].meta += cached;
                if within_depth {
                    nodes[target_idx].own_created_at = cached.created_at;
                    nodes[target_idx].own_modified_at = cached.modified_at;
                    if let Some(cache) = cache {
                        cached_descendants.extend(cache.descendants(&key, max_depth));
                    }
                }
            }
            VisitOutcome::Listed(listing) => {
                nodes[target_idx].meta += listing.files;
                if within_depth {
                    nodes[target_idx].own_created_at = listing.created_at;
                    nodes[target_idx].own_modified_at = listing.modified_at;
                }

                let child_depth = depth + 1;
                if max_depth.is_none_or(|d| child_depth <= d) {
                    for subdir in listing.subdirs {
                        let name = subdir.rsplit('/').next().unwrap_or_default();
                        let child_key = join_key(&key, name);
                        stack.push((nodes.len(), child_depth, child_key.clone(), subdir));
                        nodes.push(DirNode {
                            parent: target_idx,
                            key: child_key,
                            meta: DirMetadata::default(),
                            own_created_at: None,
                            own_modified_at: None,
                        });
                    }
                } else {
                    for subdir in listing.subdirs {
                        let child_key = if cache.is_some() {
                            let name = subdir.rsplit('/').next().unwrap_or_default();
                            join_key(&key, name)
                        } else {
                            String::new()
                        };
                        stack.push((target_idx, child_depth, child_key, subdir));
                    }
                }
            }
        }
    }

    // Bottom-up roll-up: every child is pushed after its parent (`parent < child`).
    for i in (1..nodes.len()).rev() {
        let (parent, meta) = (nodes[i].parent, nodes[i].meta);
        nodes[parent].meta += meta;
    }

    let mut result: HashMap<String, DirMetadata> = nodes
        .into_iter()
        .map(|mut n| {
            n.meta.created_at = n.own_created_at.or(n.meta.created_at);
            n.meta.modified_at = n.own_modified_at.or(n.meta.modified_at);
            (n.key, n.meta)
        })
        .collect();
    result.extend(cached_descendants);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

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
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn nested_dirs_roll_up_to_all_ancestors() {
        let backend = FakeBackend(HashMap::from([
            ("/data", listing(&["/data/a", "/data/empty"], meta(1, 2))),
            ("/data/a", listing(&["/data/a/b", "/data/a/c"], meta(3, 1))),
            ("/data/a/b", listing(&[], meta(120, 2))),
            ("/data/a/c", listing(&[], meta(7, 1))),
            ("/data/empty", listing(&[], meta(0, 0))),
        ]));
        let run = |d| estimate_with_max_depth(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS, d);
        assert_eq!(
            run(None).await.unwrap(),
            expected(&[
                ("", meta(131, 6)),
                ("a", meta(130, 4)),
                ("a/b", meta(120, 2)),
                ("a/c", meta(7, 1)),
                ("empty", meta(0, 0)),
            ])
        );
        assert_eq!(run(Some(0)).await.unwrap(), expected(&[("", meta(131, 6))]));
        assert_eq!(
            run(Some(1)).await.unwrap(),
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
                ..Default::default()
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

    fn ts(secs: u64) -> SystemTime {
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs)
    }

    fn meta_with_times(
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

    #[tokio::test]
    async fn timestamps_roll_up_from_descendants() {
        let backend = FakeBackend(HashMap::from([
            (
                "/data",
                listing(
                    &["/data/a", "/data/empty"],
                    meta_with_times(1, 1, Some(50), Some(60)),
                ),
            ),
            (
                "/data/a",
                listing(&["/data/a/b"], meta_with_times(2, 1, Some(30), Some(70))),
            ),
            (
                "/data/a/b",
                listing(&[], meta_with_times(3, 1, Some(10), Some(100))),
            ),
            ("/data/empty", listing(&[], meta(0, 0))),
        ]));

        let run = |d| estimate_with_max_depth(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS, d);

        assert_eq!(
            run(None).await.unwrap(),
            expected(&[
                ("", meta_with_times(6, 3, Some(10), Some(100))),
                ("a", meta_with_times(5, 2, Some(10), Some(100))),
                ("a/b", meta_with_times(3, 1, Some(10), Some(100))),
                ("empty", meta(0, 0)),
            ])
        );
        assert_eq!(
            run(Some(0)).await.unwrap(),
            expected(&[("", meta_with_times(6, 3, Some(10), Some(100)))])
        );
        assert_eq!(
            run(Some(1)).await.unwrap(),
            expected(&[
                ("", meta_with_times(6, 3, Some(10), Some(100))),
                ("a", meta_with_times(5, 2, Some(10), Some(100))),
                ("empty", meta(0, 0)),
            ])
        );
    }

    #[tokio::test]
    async fn own_dir_timestamps_take_precedence_over_descendants() {
        let backend = FakeBackend(HashMap::from([
            (
                "/data",
                Listing {
                    subdirs: vec!["/data/a".to_owned()],
                    files: meta_with_times(1, 1, Some(1), Some(999)),
                    created_at: Some(ts(50)),
                    modified_at: Some(ts(60)),
                },
            ),
            (
                "/data/a",
                Listing {
                    subdirs: vec!["/data/a/b".to_owned()],
                    files: meta_with_times(2, 1, Some(2), Some(888)),
                    created_at: Some(ts(70)),
                    modified_at: Some(ts(80)),
                },
            ),
            (
                "/data/a/b",
                Listing {
                    subdirs: Vec::new(),
                    files: meta_with_times(3, 1, Some(3), Some(777)),
                    created_at: Some(ts(90)),
                    modified_at: Some(ts(100)),
                },
            ),
        ]));

        let run = |d| estimate_with_max_depth(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS, d);

        assert_eq!(
            run(None).await.unwrap(),
            expected(&[
                ("", meta_with_times(6, 3, Some(50), Some(60))),
                ("a", meta_with_times(5, 2, Some(70), Some(80))),
                ("a/b", meta_with_times(3, 1, Some(90), Some(100))),
            ])
        );
        assert_eq!(
            run(Some(0)).await.unwrap(),
            expected(&[("", meta_with_times(6, 3, Some(50), Some(60)))])
        );
        assert_eq!(
            run(Some(1)).await.unwrap(),
            expected(&[
                ("", meta_with_times(6, 3, Some(50), Some(60))),
                ("a", meta_with_times(5, 2, Some(70), Some(80))),
            ])
        );
    }

    struct TrackingBackend {
        entries: HashMap<&'static str, Listing>,
        listed: std::sync::Mutex<Vec<String>>,
    }

    impl TrackingBackend {
        fn new(entries: HashMap<&'static str, Listing>) -> Self {
            Self {
                entries,
                listed: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn take_listed(&self) -> Vec<String> {
            let mut v = std::mem::take(&mut *self.listed.lock().unwrap());
            v.sort();
            v
        }
    }

    impl Backend for TrackingBackend {
        async fn dir_modified_at(&self, dir: &str) -> Result<Option<SystemTime>> {
            Ok(self.entries[dir].modified_at)
        }

        async fn list_dir(&self, dir: &str) -> Result<Listing> {
            self.listed.lock().unwrap().push(dir.to_owned());
            Ok(self.entries[dir].clone())
        }
    }

    #[tokio::test]
    async fn cache_prunes_unchanged_subtrees_and_rescans_changed_ones() {
        let initial = TrackingBackend::new(HashMap::from([
            (
                "/data",
                Listing {
                    subdirs: vec!["/data/a".to_owned(), "/data/c".to_owned()],
                    files: meta(1, 1),
                    created_at: Some(ts(10)),
                    modified_at: Some(ts(100)),
                },
            ),
            (
                "/data/a",
                Listing {
                    subdirs: vec!["/data/a/b".to_owned()],
                    files: meta(2, 1),
                    created_at: Some(ts(20)),
                    modified_at: Some(ts(200)),
                },
            ),
            (
                "/data/a/b",
                Listing {
                    subdirs: Vec::new(),
                    files: meta(30, 1),
                    created_at: Some(ts(30)),
                    modified_at: Some(ts(300)),
                },
            ),
            (
                "/data/c",
                Listing {
                    subdirs: Vec::new(),
                    files: meta(4, 1),
                    created_at: Some(ts(40)),
                    modified_at: Some(ts(400)),
                },
            ),
        ]));

        let first = estimate(&initial, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap();
        assert_eq!(
            initial.take_listed(),
            vec!["/data", "/data/a", "/data/a/b", "/data/c"]
        );

        // Unchanged tree: root hits cache immediately, zero list_dir calls.
        let cached_all = estimate_with_cache(
            &initial,
            "/data",
            DEFAULT_MAX_CONCURRENT_LISTS,
            None,
            &first,
        )
        .await
        .unwrap();
        assert_eq!(cached_all, first);
        assert!(initial.take_listed().is_empty());

        // Respects max_depth when returning cached descendants.
        let cached_depth1 = estimate_with_cache(
            &initial,
            "/data",
            DEFAULT_MAX_CONCURRENT_LISTS,
            Some(1),
            &first,
        )
        .await
        .unwrap();
        assert_eq!(
            cached_depth1,
            expected(&[
                ("", first[""]),
                ("a", first["a"]),
                ("c", first["c"]),
            ])
        );
        assert!(initial.take_listed().is_empty());

        // Mutate `/data` and `/data/c`, leaving `/data/a` (and `/data/a/b`) unchanged.
        let updated = TrackingBackend::new(HashMap::from([
            (
                "/data",
                Listing {
                    subdirs: vec!["/data/a".to_owned(), "/data/c".to_owned()],
                    files: meta(1, 1),
                    created_at: Some(ts(10)),
                    modified_at: Some(ts(101)),
                },
            ),
            (
                "/data/a",
                Listing {
                    subdirs: vec!["/data/a/b".to_owned()],
                    files: meta(2, 1),
                    created_at: Some(ts(20)),
                    modified_at: Some(ts(200)),
                },
            ),
            (
                "/data/a/b",
                Listing {
                    subdirs: Vec::new(),
                    files: meta(30, 1),
                    created_at: Some(ts(30)),
                    modified_at: Some(ts(300)),
                },
            ),
            (
                "/data/c",
                Listing {
                    subdirs: Vec::new(),
                    files: meta(44, 2),
                    created_at: Some(ts(40)),
                    modified_at: Some(ts(401)),
                },
            ),
        ]));

        let second = estimate_with_cache(
            &updated,
            "/data",
            DEFAULT_MAX_CONCURRENT_LISTS,
            None,
            &first,
        )
        .await
        .unwrap();
        // Only `/data` and `/data/c` were listed; `/data/a` and `/data/a/b` were pruned.
        assert_eq!(updated.take_listed(), vec!["/data", "/data/c"]);
        assert_eq!(
            second,
            expected(&[
                ("", meta_with_times(77, 5, Some(10), Some(101))),
                ("a", meta_with_times(32, 2, Some(20), Some(200))),
                ("a/b", meta_with_times(30, 1, Some(30), Some(300))),
                ("c", meta_with_times(44, 2, Some(40), Some(401))),
            ])
        );

        // Also works with max_depth = Some(0) when deeper dirs hit the cache.
        let top_only = estimate_with_cache(
            &updated,
            "/data",
            DEFAULT_MAX_CONCURRENT_LISTS,
            Some(0),
            &first,
        )
        .await
        .unwrap();
        assert_eq!(updated.take_listed(), vec!["/data", "/data/c"]);
        assert_eq!(
            top_only,
            expected(&[("", meta_with_times(77, 5, Some(10), Some(101)))])
        );
    }
}
