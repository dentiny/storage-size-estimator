use std::collections::HashSet;
use std::os::unix::fs::MetadataExt;
use std::sync::Mutex;

use tokio::fs;

use crate::error::{io_error, path_to_string};
use crate::{Backend, Child, Result};

/// Lists a local filesystem.
///
/// Skips hidden entries (names starting with `.`, along with everything
/// under a hidden directory), symlinks (never followed), and anything that is
/// neither a regular file nor a directory. A file with several hard links is
/// counted once, under the first of its paths that gets listed.
#[derive(Debug, Default)]
pub struct LocalBackend {
    /// Every file with several hard links counted so far.
    seen_files: Mutex<HashSet<FileId>>,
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

impl Backend for LocalBackend {
    async fn list_dir(&self, dir: &str) -> Result<Vec<Child>> {
        let mut read_dir = fs::read_dir(dir).await.map_err(io_error(dir))?;
        let mut children = Vec::new();
        while let Some(entry) = read_dir.next_entry().await.map_err(io_error(dir))? {
            if entry.file_name().as_encoded_bytes().starts_with(b".") {
                continue;
            }
            let path = entry.path();
            // Unlike `fs::metadata`, `DirEntry::file_type` and
            // `DirEntry::metadata` don't follow symlinks.
            let file_type = entry.file_type().await.map_err(io_error(&path))?;
            if file_type.is_dir() {
                children.push(Child::Dir {
                    path: path_to_string(path)?,
                });
                continue;
            }
            // Symlinks and special files.
            if !file_type.is_file() {
                continue;
            }

            let metadata = entry.metadata().await.map_err(io_error(&path))?;
            let id = FileId {
                device: metadata.dev(),
                inode: metadata.ino(),
            };
            if metadata.nlink() > 1 && !self.seen_files.lock().unwrap().insert(id) {
                continue;
            }
            children.push(Child::File {
                size: metadata.len(),
            });
        }
        Ok(children)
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
    use crate::{DirMetadata, Error, estimate};

    fn write(root: &Path, relative: &str, size: usize) {
        let path = root.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, vec![0u8; size]).unwrap();
    }

    fn mkdir(root: &Path, relative: &str) {
        fs::create_dir_all(root.join(relative)).unwrap();
    }

    async fn run(root: &Path) -> HashMap<String, DirMetadata> {
        estimate(&LocalBackend::new(), root.to_str().unwrap())
            .await
            .unwrap()
    }

    /// Re-keys the result by root-relative directory (`""` for the root), so
    /// assertions don't depend on the temp dir's path.
    fn relative(root: &Path, dirs: HashMap<String, DirMetadata>) -> HashMap<String, DirMetadata> {
        let root = root.to_str().unwrap();
        dirs.into_iter()
            .map(|(dir, meta)| {
                let dir = dir.strip_prefix(root).unwrap().trim_start_matches('/');
                (dir.to_owned(), meta)
            })
            .collect()
    }

    fn meta(total_size: u64, file_count: u64) -> DirMetadata {
        DirMetadata {
            total_size,
            file_count,
        }
    }

    fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    #[tokio::test]
    async fn nested_files_and_empty_dir() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        write(root, "a/b/c.txt", 100);
        write(root, "a/d.txt", 20);
        write(root, "e.txt", 3);
        mkdir(root, "empty");

        assert_eq!(
            relative(root, run(root).await),
            expected(&[
                ("", meta(123, 3)),
                ("a", meta(120, 2)),
                ("a/b", meta(100, 1)),
                ("empty", meta(0, 0)),
            ])
        );
    }

    #[tokio::test]
    async fn keys_are_full_paths() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        write(root, "a/x", 1);

        let result = run(root).await;
        let root = root.to_str().unwrap();
        assert!(result.contains_key(root));
        assert!(result.contains_key(&format!("{root}/a")));
    }

    #[tokio::test]
    async fn hidden_files_and_dirs_are_skipped() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        write(root, "visible.txt", 1);
        write(root, ".env", 10);
        write(root, ".git/objects/blob", 100);
        write(root, "a/.hidden", 1000);

        assert_eq!(
            relative(root, run(root).await),
            expected(&[("", meta(1, 1)), ("a", meta(0, 0))])
        );
    }

    #[tokio::test]
    async fn symlinks_are_skipped_and_not_followed() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        write(root, "real/file", 5);
        symlink(root.join("real/file"), root.join("file_link")).unwrap();
        symlink(root.join("real"), root.join("dir_link")).unwrap();
        symlink(root.join("missing"), root.join("dangling")).unwrap();

        assert_eq!(
            relative(root, run(root).await),
            expected(&[("", meta(5, 1)), ("real", meta(5, 1))])
        );
    }

    #[tokio::test]
    async fn hard_links_are_counted_once() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        write(root, "a/file", 7);
        mkdir(root, "b");
        fs::hard_link(root.join("a/file"), root.join("b/link")).unwrap();
        fs::hard_link(root.join("a/file"), root.join("b/link2")).unwrap();

        let result = relative(root, run(root).await);
        assert_eq!(result[""], meta(7, 1));
        // Which path gets the file depends on listing order.
        let (a, b) = (result["a"], result["b"]);
        assert_eq!(
            meta(a.total_size + b.total_size, a.file_count + b.file_count),
            meta(7, 1)
        );
    }

    #[tokio::test]
    async fn missing_root_is_an_error() {
        let tmp = TempDir::new().unwrap();
        let missing = tmp.path().join("missing");

        let err = estimate(&LocalBackend::new(), missing.to_str().unwrap())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Io { path, .. } if path == missing));
    }
}
