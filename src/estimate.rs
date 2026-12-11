use std::collections::HashMap;
use std::future::Future;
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

/// Streams each directory's final [`DirMetadata`] to `on_dir` as soon as its
/// subtree completes, freeing completed nodes immediately so memory stays
/// bounded by the active frontier rather than the total number of directories.
///
/// Directories are emitted in bottom-up order (children before parents). If
/// `on_dir` returns an error (e.g. via [`Error::callback`](crate::Error::callback)),
/// traversal stops early and that error is returned. Returns the root
/// directory's final [`DirMetadata`].
pub async fn estimate_stream<B, F, Fut>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    max_depth: Option<usize>,
    cache: Option<&dyn DirCache>,
    on_dir: F,
) -> Result<DirMetadata>
where
    B: Backend,
    F: FnMut(String, DirMetadata) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    backend
        .estimate_tree_stream(root, max_concurrent_lists.max(1), max_depth, cache, on_dir)
        .await
}

/// In-flight state of a directory whose subtree has not yet finished.
///
/// Stored in [`NodeSlab`] and freed immediately once its subtree completes.
struct DirNode {
    /// Index of the parent directory node in [`NodeSlab`] for bottom-up
    /// roll-up (`None` only for the root directory `""`).
    parent: Option<usize>,
    key: String,
    meta: DirMetadata,
    own_created_at: Option<SystemTime>,
    own_modified_at: Option<SystemTime>,
    /// Number of unfinished pending/in-flight items under this directory; used
    /// to decide when the current directory and its entire subtree have been
    /// iterated through (reaches `0`) so the node can be emitted and freed.
    remaining_children: usize,
}

#[derive(Default)]
struct NodeSlab {
    slots: Vec<Option<DirNode>>,
    free: Vec<usize>,
}

impl NodeSlab {
    fn insert(&mut self, node: DirNode) -> usize {
        match self.free.pop() {
            Some(id) => {
                self.slots[id] = Some(node);
                id
            }
            None => {
                self.slots.push(Some(node));
                self.slots.len() - 1
            }
        }
    }

    fn get_mut(&mut self, id: usize) -> &mut DirNode {
        self.slots[id].as_mut().expect("live node")
    }

    fn remove(&mut self, id: usize) -> DirNode {
        self.free.push(id);
        self.slots[id].take().expect("live node")
    }
}

struct PendingDir {
    target_idx: usize,
    depth: usize,
    key: String,
    path: String,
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

struct WalkState {
    slab: NodeSlab,
    stack: Vec<PendingDir>,
    max_depth: Option<usize>,
    has_cache: bool,
    root_meta: Option<DirMetadata>,
}

impl WalkState {
    fn new(root: String, max_depth: Option<usize>, has_cache: bool) -> Self {
        let mut slab = NodeSlab::default();
        let root_id = slab.insert(DirNode {
            parent: None,
            key: String::new(),
            meta: DirMetadata::default(),
            own_created_at: None,
            own_modified_at: None,
            remaining_children: 1,
        });
        Self {
            slab,
            stack: vec![PendingDir {
                target_idx: root_id,
                depth: 0,
                key: String::new(),
                path: root,
            }],
            max_depth,
            has_cache,
            root_meta: None,
        }
    }

    fn within_depth(&self, depth: usize) -> bool {
        self.max_depth.is_none_or(|d| depth <= d)
    }

    fn record_listing(&mut self, dir: PendingDir, listing: Listing) -> Option<usize> {
        let within_depth = self.within_depth(dir.depth);
        let node = self.slab.get_mut(dir.target_idx);
        node.meta += listing.files;
        if within_depth {
            node.own_created_at = listing.created_at;
            node.own_modified_at = listing.modified_at;
        }
        node.remaining_children += listing.subdirs.len();
        node.remaining_children -= 1;

        let child_depth = dir.depth + 1;
        let retain_children = self.within_depth(child_depth);
        for subdir in listing.subdirs.into_iter().rev() {
            let child_key = if retain_children || self.has_cache {
                let name = subdir.rsplit('/').next().unwrap_or_default();
                join_key(&dir.key, name)
            } else {
                String::new()
            };
            let child_target = if retain_children {
                self.slab.insert(DirNode {
                    parent: Some(dir.target_idx),
                    key: child_key.clone(),
                    meta: DirMetadata::default(),
                    own_created_at: None,
                    own_modified_at: None,
                    remaining_children: 1,
                })
            } else {
                dir.target_idx
            };
            self.stack.push(PendingDir {
                target_idx: child_target,
                depth: child_depth,
                key: child_key,
                path: subdir,
            });
        }

        (self.slab.get_mut(dir.target_idx).remaining_children == 0).then_some(dir.target_idx)
    }

    async fn record_cached<F, Fut>(
        &mut self,
        dir: PendingDir,
        cached: DirMetadata,
        cache: Option<&dyn DirCache>,
        on_dir: &mut F,
    ) -> Result<Option<usize>>
    where
        F: FnMut(String, DirMetadata) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let within_depth = self.within_depth(dir.depth);
        let node = self.slab.get_mut(dir.target_idx);
        node.meta += cached;
        if within_depth {
            node.own_created_at = cached.created_at;
            node.own_modified_at = cached.modified_at;
        }
        node.remaining_children -= 1;
        let ready = (node.remaining_children == 0).then_some(dir.target_idx);

        if within_depth && let Some(cache) = cache {
            for (desc_key, desc_meta) in cache.descendants(&dir.key, self.max_depth) {
                on_dir(desc_key, desc_meta).await?;
            }
        }
        Ok(ready)
    }

    async fn propagate_up<F, Fut>(&mut self, mut id: usize, on_dir: &mut F) -> Result<()>
    where
        F: FnMut(String, DirMetadata) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        loop {
            let node = self.slab.remove(id);
            let raw_meta = node.meta;
            let mut final_meta = raw_meta;
            final_meta.created_at = node.own_created_at.or(final_meta.created_at);
            final_meta.modified_at = node.own_modified_at.or(final_meta.modified_at);
            on_dir(node.key, final_meta).await?;

            match node.parent {
                Some(p) => {
                    let parent = self.slab.get_mut(p);
                    parent.meta += raw_meta;
                    parent.remaining_children -= 1;
                    if parent.remaining_children > 0 {
                        break;
                    }
                    id = p;
                }
                None => {
                    self.root_meta = Some(final_meta);
                    break;
                }
            }
        }
        Ok(())
    }
}

/// Generic bounded-concurrency iterative tree walker that streams completed
/// directories bottom-up and frees nodes as soon as their subtrees finish.
pub(crate) async fn walk_tree_stream<B, F, Fut>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    max_depth: Option<usize>,
    cache: Option<&dyn DirCache>,
    mut on_dir: F,
) -> Result<DirMetadata>
where
    B: Backend,
    F: FnMut(String, DirMetadata) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let max_conc = max_concurrent_lists.max(1);
    let mut state = WalkState::new(root.to_owned(), max_depth, cache.is_some());
    let mut in_flight = FuturesUnordered::new();

    loop {
        while in_flight.len() < max_conc {
            let Some(dir) = state.stack.pop() else {
                break;
            };
            in_flight.push(async move {
                if let Some(cache) = cache
                    && let Some(cached) = cache.get(&dir.key)
                    && cached.modified_at.is_some()
                    && backend.dir_modified_at(&dir.path).await? == cached.modified_at
                {
                    return Result::Ok((dir, VisitOutcome::Cached(cached)));
                }
                let listing = backend.list_dir(&dir.path).await?;
                Result::Ok((dir, VisitOutcome::Listed(listing)))
            });
        }
        let Some(res) = in_flight.next().await else {
            break;
        };
        let (dir, outcome) = res?;
        let ready = match outcome {
            VisitOutcome::Cached(cached) => {
                state.record_cached(dir, cached, cache, &mut on_dir).await?
            }
            VisitOutcome::Listed(listing) => state.record_listing(dir, listing),
        };
        if let Some(id) = ready {
            state.propagate_up(id, &mut on_dir).await?;
        }
    }

    Ok(state.root_meta.unwrap_or_default())
}

/// Generic bounded-concurrency iterative tree walker used by [`Backend::estimate_tree`].
pub(crate) async fn walk_tree<B: Backend>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    max_depth: Option<usize>,
    cache: Option<&dyn DirCache>,
) -> Result<HashMap<String, DirMetadata>> {
    let mut result = HashMap::new();
    walk_tree_stream(
        backend,
        root,
        max_concurrent_lists,
        max_depth,
        cache,
        |key, meta| {
            result.insert(key, meta);
            std::future::ready(Ok(()))
        },
    )
    .await?;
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

    #[tokio::test]
    async fn estimate_stream_emits_bottom_up_and_returns_root_meta() {
        let backend = FakeBackend(HashMap::from([
            ("/data", listing(&["/data/a", "/data/empty"], meta(1, 2))),
            ("/data/a", listing(&["/data/a/b", "/data/a/c"], meta(3, 1))),
            ("/data/a/b", listing(&[], meta(120, 2))),
            ("/data/a/c", listing(&[], meta(7, 1))),
            ("/data/empty", listing(&[], meta(0, 0))),
        ]));

        let mut order = Vec::new();
        let mut seen = HashMap::new();
        let root_meta = estimate_stream(&backend, "/data", 1, None, None, |key, m| {
            order.push(key.clone());
            seen.insert(key, m);
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();

        assert_eq!(root_meta, meta(131, 6));
        assert_eq!(
            seen,
            expected(&[
                ("", meta(131, 6)),
                ("a", meta(130, 4)),
                ("a/b", meta(120, 2)),
                ("a/c", meta(7, 1)),
                ("empty", meta(0, 0)),
            ])
        );
        // Children are emitted before their parents; root is always last.
        let pos = |k: &str| order.iter().position(|x| x == k).unwrap();
        more_asserts::assert_lt!(pos("a/b"), pos("a"));
        more_asserts::assert_lt!(pos("a/c"), pos("a"));
        more_asserts::assert_lt!(pos("a"), pos(""));
        more_asserts::assert_lt!(pos("empty"), pos(""));
    }

    #[tokio::test]
    async fn estimate_stream_stops_early_on_callback_error() {
        let backend = TrackingBackend::new(HashMap::from([
            ("/data", listing(&["/data/a", "/data/b"], meta(1, 1))),
            ("/data/a", listing(&[], meta(2, 1))),
            ("/data/b", listing(&["/data/b/c"], meta(3, 1))),
            ("/data/b/c", listing(&[], meta(4, 1))),
        ]));

        let err = estimate_stream(&backend, "/data", 1, None, None, |key, _| {
            let res = if key == "a" {
                Err(crate::Error::callback("stop"))
            } else {
                Ok(())
            };
            std::future::ready(res)
        })
        .await
        .unwrap_err();

        assert!(matches!(err, crate::Error::Callback(_)));
        // Traversal stopped after `"a"` without listing `/data/b` or `/data/b/c`.
        assert_eq!(backend.take_listed(), vec!["/data", "/data/a"]);
    }

    #[test]
    fn estimate_stream_is_send() {
        fn assert_send(_: impl Send) {}
        assert_send(estimate_stream(
            &CountingBackend::default(),
            "/",
            1,
            None,
            None,
            |_, _| std::future::ready(Ok(())),
        ));
    }
}
