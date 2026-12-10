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
    /// Every file with several hard links counted so far.
    seen_files: Arc<Mutex<HashSet<FileId>>>,
}

/// Uniquely identifies a file on the local machine, shared by all of its
/// hard links.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FileId {
    device: u64,
    inode: u64,
}

impl LocalBackend {
    /// Creates a backend. Hard links are deduplicated across all
    /// directories listed by the same backend, so use a fresh one per
    /// estimate.
    pub fn new() -> Self {
        Self::default()
    }
}

fn list_dir_sync(dir: &str, seen_files: &Mutex<HashSet<FileId>>) -> Result<Listing> {
    let read_dir = fs::read_dir(dir).map_err(io_error(dir))?;
    let mut listing = Listing::default();
    let mut hardlinked = Vec::new();

    for entry_res in read_dir {
        let entry = entry_res.map_err(io_error(dir))?;
        if entry.file_name().as_encoded_bytes().starts_with(b".") {
            continue;
        }
        let path = entry.path();
        // `DirEntry::file_type` uses `d_type` when available (no extra syscall)
        // and never follows symlinks.
        let file_type = entry.file_type().map_err(io_error(&path))?;
        if file_type.is_dir() {
            listing.subdirs.push(path_to_string(path)?);
            continue;
        }
        // Symlinks and special files.
        if !file_type.is_file() {
            continue;
        }

        let metadata = entry.metadata().map_err(io_error(&path))?;
        if metadata.nlink() > 1 {
            hardlinked.push((
                FileId {
                    device: metadata.dev(),
                    inode: metadata.ino(),
                },
                metadata.len(),
            ));
        } else {
            listing.files.total_size += metadata.len();
            listing.files.file_count += 1;
        }
    }

    if !hardlinked.is_empty() {
        let mut seen = seen_files.lock().unwrap();
        for (id, len) in hardlinked {
            if seen.insert(id) {
                listing.files.total_size += len;
                listing.files.file_count += 1;
            }
        }
    }

    Ok(listing)
}

impl Backend for LocalBackend {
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
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::Path;

    use tempfile::TempDir;

    use super::*;
    use crate::test_utils::{expected, meta};
    use crate::{DEFAULT_MAX_CONCURRENT_LISTS, DirMetadata, Error, estimate};

    /// Creates a temp dir with files of the given sizes. Paths ending in `/`
    /// are created as empty directories.
    fn tree(files: &[(&str, usize)]) -> TempDir {
        let tmp = TempDir::new().unwrap();
        for (relative, size) in files {
            let path = tmp.path().join(relative);
            if relative.ends_with('/') {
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
                ("", meta(123, 3)),
                ("a", meta(120, 2)),
                ("a/b", meta(100, 1)),
                ("empty", meta(0, 0)),
            ])
        );
    }

    #[tokio::test]
    async fn hard_links_are_counted_once() {
        let tmp = tree(&[("a/file", 7), ("b/", 0)]);
        let root = tmp.path();
        fs::hard_link(root.join("a/file"), root.join("b/link")).unwrap();
        fs::hard_link(root.join("a/file"), root.join("b/link2")).unwrap();

        // Which of `a` and `b` gets the file depends on listing order, but the
        // root covers both.
        assert_eq!(run(root).await[""], meta(7, 1));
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
