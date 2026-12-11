use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::sync::{Arc, Mutex};

use crate::error::{io_error, path_to_string};
use crate::{Backend, Listing, Result};

/// Lists a local filesystem.
///
/// Skips hidden entries (names starting with `.`, along with everything
/// under a hidden directory), symlinks (never followed), and anything that is
/// neither a regular file nor a directory. A file with several hard links is
/// counted once, under the first of its paths that gets listed.
#[derive(Debug, Default)]
pub struct LocalBackend {
    /// Every file with several hard links counted so far, keyed by `(dev, ino)`.
    seen_files: Arc<Mutex<HashSet<(u64, u64)>>>,
}

impl LocalBackend {
    /// Creates a backend. Hard links are deduplicated across all
    /// directories listed by the same backend, so use a fresh one per
    /// estimate.
    pub fn new() -> Self {
        Self::default()
    }
}

fn list_dir_sync(dir: &str, seen_files: &Mutex<HashSet<(u64, u64)>>) -> Result<Listing> {
    let dir_meta = fs::metadata(dir).map_err(io_error(dir))?;
    let mut listing = Listing {
        created_at: dir_meta.created().ok(),
        modified_at: dir_meta.modified().ok(),
        ..Default::default()
    };
    let mut hardlinked = Vec::new();

    for entry in fs::read_dir(dir).map_err(io_error(dir))? {
        let entry = entry.map_err(io_error(dir))?;
        if entry.file_name().as_encoded_bytes().starts_with(b".") {
            continue;
        }
        let path = entry.path();
        // `DirEntry::file_type` uses `d_type` when available (no extra syscall)
        // and never follows symlinks.
        let file_type = entry.file_type().map_err(io_error(&path))?;
        if file_type.is_dir() {
            listing.subdirs.push(path_to_string(path)?);
        } else if file_type.is_file() {
            let meta = entry.metadata().map_err(io_error(&path))?;
            if meta.nlink() > 1 {
                hardlinked.push(((meta.dev(), meta.ino()), meta.len()));
            } else {
                listing.files.add_file(meta.len());
            }
        }
    }

    if !hardlinked.is_empty() {
        let mut seen = seen_files.lock().unwrap();
        for (id, len) in hardlinked {
            if seen.insert(id) {
                listing.files.add_file(len);
            }
        }
    }
    Ok(listing)
}

impl Backend for LocalBackend {
    async fn dir_modified_at(&self, dir: &str) -> Result<Option<std::time::SystemTime>> {
        let dir = dir.to_owned();
        tokio::task::spawn_blocking(move || {
            let meta = fs::metadata(&dir).map_err(io_error(&dir))?;
            Ok(meta.modified().ok())
        })
        .await
        .expect("blocking task panicked")
    }

    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let dir = dir.to_owned();
        let seen_files = Arc::clone(&self.seen_files);
        tokio::task::spawn_blocking(move || list_dir_sync(&dir, &seen_files))
            .await
            .expect("blocking task panicked")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::os::unix::fs::symlink;
    use std::path::Path;

    use tempfile::TempDir;

    use super::*;
    use crate::test_utils::expected;
    use crate::{
        DEFAULT_MAX_CONCURRENT_LISTS, DirMetadata, Error, estimate, estimate_with_cache,
        estimate_with_max_depth,
    };

    fn dir_meta(path: &Path, total_size: u64, file_count: u64) -> DirMetadata {
        let m = fs::metadata(path).unwrap();
        DirMetadata {
            total_size,
            file_count,
            created_at: m.created().ok(),
            modified_at: m.modified().ok(),
        }
    }

    fn tree(files: &[(&str, usize)]) -> TempDir {
        let tmp = TempDir::new().unwrap();
        for (rel, size) in files {
            let path = tmp.path().join(rel);
            if rel.ends_with('/') {
                fs::create_dir_all(path).unwrap();
            } else {
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, vec![0u8; *size]).unwrap();
            }
        }
        tmp
    }

    async fn run(root: &Path) -> HashMap<String, DirMetadata> {
        estimate(
            &LocalBackend::new(),
            root.to_str().unwrap(),
            DEFAULT_MAX_CONCURRENT_LISTS,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn nested_files_skipping_hidden_entries_and_symlinks() {
        let tmp = tree(&[
            ("a/b/c.txt", 100),
            ("a/d.txt", 20),
            ("e.txt", 3),
            ("empty/", 0),
            ("a/.hidden", 1000),
            (".env", 10),
            (".git/objects/blob", 100),
        ]);
        let root = tmp.path();
        symlink(root.join("a/d.txt"), root.join("file_link")).unwrap();
        symlink(root.join("a"), root.join("dir_link")).unwrap();
        symlink(root.join("missing"), root.join("dangling")).unwrap();

        assert_eq!(
            run(root).await,
            expected(&[
                ("", dir_meta(root, 123, 3)),
                ("a", dir_meta(&root.join("a"), 120, 2)),
                ("a/b", dir_meta(&root.join("a/b"), 100, 1)),
                ("empty", dir_meta(&root.join("empty"), 0, 0)),
            ])
        );
    }

    #[tokio::test]
    async fn hard_links_are_counted_once() {
        let tmp = tree(&[("a/file", 7), ("b/", 0)]);
        let root = tmp.path();
        fs::hard_link(root.join("a/file"), root.join("b/link")).unwrap();
        fs::hard_link(root.join("a/file"), root.join("b/link2")).unwrap();
        assert_eq!(run(root).await[""], dir_meta(root, 7, 1));
    }

    #[tokio::test]
    async fn dir_timestamps_match_filesystem_metadata_with_max_depth() {
        let tmp = tree(&[("a/b/c.txt", 10), ("empty/", 0)]);
        let root = tmp.path();

        let top = estimate_with_max_depth(
            &LocalBackend::new(),
            root.to_str().unwrap(),
            DEFAULT_MAX_CONCURRENT_LISTS,
            Some(0),
        )
        .await
        .unwrap();
        assert_eq!(top, expected(&[("", dir_meta(root, 10, 1))]));
        assert!(top[""].modified_at.is_some());

        let depth1 = estimate_with_max_depth(
            &LocalBackend::new(),
            root.to_str().unwrap(),
            DEFAULT_MAX_CONCURRENT_LISTS,
            Some(1),
        )
        .await
        .unwrap();
        assert_eq!(
            depth1,
            expected(&[
                ("", dir_meta(root, 10, 1)),
                ("a", dir_meta(&root.join("a"), 10, 1)),
                ("empty", dir_meta(&root.join("empty"), 0, 0)),
            ])
        );
    }

    #[tokio::test]
    async fn estimate_with_cache_reuses_unchanged_dirs_and_detects_new_entries() {
        let tmp = tree(&[("a/x.txt", 10), ("b/y.txt", 20)]);
        let root = tmp.path();

        let first = run(root).await;
        // Second run with no changes reuses the cached root directly.
        let cached = estimate_with_cache(
            &LocalBackend::new(),
            root.to_str().unwrap(),
            DEFAULT_MAX_CONCURRENT_LISTS,
            None,
            &first,
        )
        .await
        .unwrap();
        assert_eq!(cached, first);

        // Sleep briefly so filesystem mtime advances on coarse-grained clocks,
        // then add a new file under `root` and `b/`.
        std::thread::sleep(std::time::Duration::from_millis(20));
        fs::write(root.join("top.txt"), vec![0u8; 5]).unwrap();
        fs::write(root.join("b/z.txt"), vec![0u8; 30]).unwrap();

        let updated = estimate_with_cache(
            &LocalBackend::new(),
            root.to_str().unwrap(),
            DEFAULT_MAX_CONCURRENT_LISTS,
            None,
            &first,
        )
        .await
        .unwrap();
        assert_eq!(
            updated,
            expected(&[
                ("", dir_meta(root, 65, 4)),
                ("a", dir_meta(&root.join("a"), 10, 1)),
                ("b", dir_meta(&root.join("b"), 50, 2)),
            ])
        );
    }

    #[tokio::test]
    async fn missing_root_is_an_error() {
        let tmp = TempDir::new().unwrap();
        let missing = tmp.path().join("missing");
        let err = estimate(
            &LocalBackend::new(),
            missing.to_str().unwrap(),
            DEFAULT_MAX_CONCURRENT_LISTS,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Io { path, .. } if path == missing));
    }
}
