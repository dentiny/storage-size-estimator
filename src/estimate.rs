use std::collections::HashMap;

use crate::{Backend, DirMetadata, Result};

/// Recursively lists `root` and returns the metadata of every directory under
/// it, including `root` itself. Keys are `/`-separated paths relative to
/// `root`, e.g. `a/b`, and `""` for `root`.
pub async fn estimate(backend: &impl Backend, root: &str) -> Result<HashMap<String, DirMetadata>> {
    let mut dirs = HashMap::new();
    walk(backend, root.to_owned(), String::new(), &mut dirs).await?;
    Ok(dirs)
}

/// Lists `dir` recursively, records its metadata in `dirs` under `key` (its
/// path relative to the root), and returns it.
async fn walk(
    backend: &impl Backend,
    dir: String,
    key: String,
    dirs: &mut HashMap<String, DirMetadata>,
) -> Result<DirMetadata> {
    let listing = backend.list_dir(&dir).await?;
    let mut meta = listing.files;
    for subdir in listing.subdirs {
        let name = subdir.rsplit('/').next().unwrap_or_default();
        let sub_key = if key.is_empty() {
            name.to_owned()
        } else {
            format!("{key}/{name}")
        };
        let sub = Box::pin(walk(backend, subdir, sub_key, dirs)).await?;
        meta.total_size += sub.total_size;
        meta.file_count += sub.file_count;
    }
    dirs.insert(key, meta);
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};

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
}
