use std::collections::HashMap;
use std::sync::Mutex;

use futures::future::try_join_all;
use tokio::sync::Semaphore;

use crate::{Backend, DirMetadata, Result};

/// Maximum number of [`Backend::list_dir`] calls in flight at once.
pub const MAX_CONCURRENT_LISTS: usize = 64;

/// Recursively lists `root` and returns the metadata of every directory under
/// it, including `root` itself. Keys are `/`-separated paths relative to
/// `root`, e.g. `a/b`, and `""` for `root`.
///
/// Sibling directories are listed concurrently, up to
/// [`MAX_CONCURRENT_LISTS`] at once.
pub async fn estimate(backend: &impl Backend, root: &str) -> Result<HashMap<String, DirMetadata>> {
    let walker = Walker {
        backend,
        permits: Semaphore::new(MAX_CONCURRENT_LISTS),
        dirs: Mutex::default(),
    };
    walker.walk(root.to_owned(), String::new()).await?;
    Ok(walker.dirs.into_inner().unwrap())
}

/// State shared by all directories of one estimate.
struct Walker<'a, B> {
    backend: &'a B,
    /// Bounds the number of concurrent [`Backend::list_dir`] calls.
    permits: Semaphore,
    /// Metadata of every directory walked so far.
    dirs: Mutex<HashMap<String, DirMetadata>>,
}

impl<B: Backend> Walker<'_, B> {
    /// Lists `dir` recursively, records its metadata under `key` (its path
    /// relative to the root), and returns it.
    async fn walk(&self, dir: String, key: String) -> Result<DirMetadata> {
        let listing = {
            let _permit = self.permits.acquire().await.expect("never closed");
            self.backend.list_dir(&dir).await?
        };
        let subdirs = listing.subdirs.into_iter().map(|subdir| {
            let name = subdir.rsplit('/').next().unwrap_or_default();
            let sub_key = if key.is_empty() {
                name.to_owned()
            } else {
                format!("{key}/{name}")
            };
            Box::pin(self.walk(subdir, sub_key))
        });
        let mut meta = listing.files;
        for sub in try_join_all(subdirs).await? {
            meta.total_size += sub.total_size;
            meta.file_count += sub.file_count;
        }
        self.dirs.lock().unwrap().insert(key, meta);
        Ok(meta)
    }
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
            block_on(estimate(&backend, "/data")).unwrap(),
            expected(&[
                ("", meta(131, 6)),
                ("a", meta(130, 4)),
                ("a/b", meta(120, 2)),
                ("a/c", meta(7, 1)),
                ("empty", meta(0, 0)),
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

    #[tokio::test]
    async fn lists_at_most_max_concurrent_dirs_at_once() {
        let backend = CountingBackend {
            subdirs: 2 * MAX_CONCURRENT_LISTS,
            ..Default::default()
        };
        let dirs = estimate(&backend, "/").await.unwrap();
        let total = 2 * MAX_CONCURRENT_LISTS as u64 + 1;
        assert_eq!(dirs[""], meta(total, total));
        assert_eq!(
            backend.peak_in_flight.load(Ordering::SeqCst),
            MAX_CONCURRENT_LISTS
        );
    }

    #[test]
    fn estimate_is_send() {
        fn assert_send(_: impl Send) {}
        assert_send(estimate(&CountingBackend::default(), "/"));
    }
}
