use std::collections::HashMap;
use std::future::Future;

use futures::stream::{FuturesUnordered, StreamExt};

use crate::{Backend, DirCache, DirMetadata, Listing, Result};

mod slab;
#[cfg(test)]
mod tests;

use slab::WalkState;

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

enum VisitOutcome {
    Cached(DirMetadata),
    Listed(Listing),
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
