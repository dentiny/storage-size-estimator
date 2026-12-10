use std::collections::HashMap;

use futures::{Stream, TryStreamExt};

use crate::{DirMetadata, Entry, EntryKind, Result};

/// Rolls entries up into per-directory metadata.
///
/// Every file contributes to all of its ancestor directories, up to and
/// including the root. The root is always present in the result, even when
/// nothing was added.
#[derive(Debug)]
pub struct Aggregator {
    /// Normalized root, without a trailing `/` unless it is the filesystem
    /// root `/` itself.
    root: String,
    /// Maps a directory's absolute path (e.g. `/data/a` or `s3://bucket/a`)
    /// to the aggregated metadata of all files under it.
    dirs: HashMap<String, DirMetadata>,
}

impl Aggregator {
    /// `root` is the absolute path being listed, e.g. `/data` or
    /// `s3://bucket/prefix`. A trailing `/` is ignored.
    pub fn new(root: impl Into<String>) -> Self {
        let root = root.into();
        let trimmed = root.trim_end_matches('/');
        let root = if trimmed.is_empty() {
            "/".to_owned()
        } else {
            trimmed.to_owned()
        };

        let mut dirs = HashMap::new();
        dirs.insert(root.clone(), DirMetadata::default());
        Self { root, dirs }
    }

    /// Adds a file's size and count to all of its ancestors, or makes sure a
    /// directory and its ancestors are present in the result.
    pub fn add(&mut self, entry: &Entry) {
        debug_assert!(
            is_strictly_under(&self.root, &entry.path),
            "entry path {:?} is not under root {:?}",
            entry.path,
            self.root
        );

        match entry.kind {
            EntryKind::File { size } => {
                for dir in ancestors(&self.root, &entry.path) {
                    let meta = dir_mut(&mut self.dirs, dir);
                    meta.total_size += size;
                    meta.file_count += 1;
                }
            }
            EntryKind::Dir => {
                dir_mut(&mut self.dirs, &entry.path);
                for dir in ancestors(&self.root, &entry.path) {
                    dir_mut(&mut self.dirs, dir);
                }
            }
        }
    }

    /// Returns the metadata of every directory seen, keyed by absolute path.
    pub fn finish(self) -> HashMap<String, DirMetadata> {
        self.dirs
    }
}

fn dir_mut<'a>(dirs: &'a mut HashMap<String, DirMetadata>, dir: &str) -> &'a mut DirMetadata {
    // Look up by `&str` first so the common case of an already-known
    // directory doesn't allocate.
    if !dirs.contains_key(dir) {
        dirs.insert(dir.to_owned(), DirMetadata::default());
    }
    dirs.get_mut(dir).unwrap()
}

fn is_strictly_under(root: &str, path: &str) -> bool {
    match path.strip_prefix(root) {
        Some(rest) if root.ends_with('/') => !rest.is_empty() && !rest.ends_with('/'),
        Some(rest) => rest.len() > 1 && rest.starts_with('/') && !rest.ends_with('/'),
        None => false,
    }
}

/// Yields the proper ancestors of `path`, deepest first, ending with `root`.
/// For root `/data` and path `/data/a/b/c` this is `/data/a/b`, `/data/a`,
/// `/data`.
fn ancestors<'a>(root: &str, path: &'a str) -> impl Iterator<Item = &'a str> {
    let root_len = root.len();
    let mut current = path;
    std::iter::from_fn(move || {
        if current.len() <= root_len {
            return None;
        }
        let idx = current.rfind('/')?;
        // The separator right after the root, or the leading `/` when the
        // root is `/`, yields the root itself.
        current = &current[..idx.max(root_len)];
        Some(current)
    })
}

/// Aggregates in-memory entries listed under `root`.
pub fn aggregate<'a>(
    root: impl Into<String>,
    entries: impl IntoIterator<Item = &'a Entry>,
) -> HashMap<String, DirMetadata> {
    let mut aggregator = Aggregator::new(root);
    for entry in entries {
        aggregator.add(entry);
    }
    aggregator.finish()
}

/// Aggregates a lister's stream of entries under `root`, stopping at the
/// first error.
pub async fn aggregate_stream(
    root: impl Into<String>,
    entries: impl Stream<Item = Result<Entry>>,
) -> Result<HashMap<String, DirMetadata>> {
    entries
        .try_fold(Aggregator::new(root), |mut aggregator, entry| async move {
            aggregator.add(&entry);
            Ok(aggregator)
        })
        .await
        .map(Aggregator::finish)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use futures::executor::block_on;
    use futures::{StreamExt, stream};

    use super::*;
    use crate::Error;

    fn meta(total_size: u64, file_count: u64) -> DirMetadata {
        DirMetadata {
            total_size,
            file_count,
        }
    }

    fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    #[test]
    fn ancestors_of_nested_path() {
        assert_eq!(
            ancestors("/data", "/data/a/b/c").collect::<Vec<_>>(),
            ["/data/a/b", "/data/a", "/data"]
        );
    }

    #[test]
    fn ancestors_of_direct_child() {
        assert_eq!(ancestors("/data", "/data/a").collect::<Vec<_>>(), ["/data"]);
    }

    #[test]
    fn ancestors_under_filesystem_root() {
        assert_eq!(ancestors("/", "/a/b").collect::<Vec<_>>(), ["/a", "/"]);
    }

    #[test]
    fn ancestors_under_object_storage_root() {
        assert_eq!(
            ancestors("s3://bucket", "s3://bucket/a/b").collect::<Vec<_>>(),
            ["s3://bucket/a", "s3://bucket"]
        );
    }

    #[test]
    fn ancestors_of_root_itself() {
        assert_eq!(ancestors("/data", "/data").count(), 0);
    }

    #[test]
    fn is_strictly_under_cases() {
        assert!(is_strictly_under("/data", "/data/a"));
        assert!(is_strictly_under("/", "/a"));
        assert!(is_strictly_under("s3://bucket", "s3://bucket/a/b"));
        assert!(!is_strictly_under("/data", "/data"));
        assert!(!is_strictly_under("/data", "/database/a"));
        assert!(!is_strictly_under("/data", "/data/a/"));
        assert!(!is_strictly_under("/", "/"));
    }

    #[test]
    fn empty_input_yields_only_root() {
        assert_eq!(aggregate("/data", []), expected(&[("/data", meta(0, 0))]));
    }

    #[test]
    fn root_trailing_slash_is_ignored() {
        let entries = [Entry::file("/data/a.txt", 10)];
        assert_eq!(
            aggregate("/data/", &entries),
            expected(&[("/data", meta(10, 1))])
        );
    }

    #[test]
    fn file_directly_under_root() {
        let entries = [Entry::file("/data/a.txt", 10)];
        assert_eq!(
            aggregate("/data", &entries),
            expected(&[("/data", meta(10, 1))])
        );
    }

    #[test]
    fn nested_files_roll_up_to_all_ancestors() {
        let entries = [
            Entry::file("/data/a/b/c.txt", 100),
            Entry::file("/data/a/b/d.txt", 20),
            Entry::file("/data/a/e.txt", 3),
            Entry::file("/data/f.txt", 1),
        ];
        assert_eq!(
            aggregate("/data", &entries),
            expected(&[
                ("/data", meta(124, 4)),
                ("/data/a", meta(123, 3)),
                ("/data/a/b", meta(120, 2)),
            ])
        );
    }

    #[test]
    fn filesystem_root() {
        let entries = [Entry::file("/a/b.txt", 4), Entry::file("/c.txt", 1)];
        assert_eq!(
            aggregate("/", &entries),
            expected(&[("/", meta(5, 2)), ("/a", meta(4, 1))])
        );
    }

    #[test]
    fn object_storage_root() {
        let entries = [
            Entry::file("s3://bucket/warehouse/a/x.parquet", 7),
            Entry::file("s3://bucket/warehouse/y.parquet", 3),
        ];
        assert_eq!(
            aggregate("s3://bucket/warehouse/", &entries),
            expected(&[
                ("s3://bucket/warehouse", meta(10, 2)),
                ("s3://bucket/warehouse/a", meta(7, 1)),
            ])
        );
    }

    #[test]
    fn empty_dir_and_its_ancestors_are_present() {
        let entries = [Entry::dir("/data/a/b/empty")];
        assert_eq!(
            aggregate("/data", &entries),
            expected(&[
                ("/data", meta(0, 0)),
                ("/data/a", meta(0, 0)),
                ("/data/a/b", meta(0, 0)),
                ("/data/a/b/empty", meta(0, 0)),
            ])
        );
    }

    #[test]
    fn dir_entry_does_not_reset_counts_regardless_of_order() {
        let files_first = [Entry::file("/data/a/x", 5), Entry::dir("/data/a")];
        let dir_first = [Entry::dir("/data/a"), Entry::file("/data/a/x", 5)];
        let want = expected(&[("/data", meta(5, 1)), ("/data/a", meta(5, 1))]);
        assert_eq!(aggregate("/data", &files_first), want);
        assert_eq!(aggregate("/data", &dir_first), want);
    }

    #[test]
    fn sibling_with_shared_name_prefix_is_separate() {
        let entries = [
            Entry::file("/data/foo/x", 1),
            Entry::file("/data/foobar/y", 2),
        ];
        assert_eq!(
            aggregate("/data", &entries),
            expected(&[
                ("/data", meta(3, 2)),
                ("/data/foo", meta(1, 1)),
                ("/data/foobar", meta(2, 1)),
            ])
        );
    }

    #[test]
    fn zero_sized_file_is_counted() {
        let entries = [Entry::file("/data/a/empty.txt", 0)];
        assert_eq!(
            aggregate("/data", &entries),
            expected(&[("/data", meta(0, 1)), ("/data/a", meta(0, 1))])
        );
    }

    #[test]
    fn aggregate_stream_matches_aggregate() {
        let entries = vec![
            Entry::file("/data/a/b/c.txt", 7),
            Entry::dir("/data/d"),
            Entry::file("/data/e.txt", 2),
        ];
        let from_stream = block_on(aggregate_stream(
            "/data",
            stream::iter(entries.clone()).map(Ok),
        ))
        .unwrap();
        assert_eq!(from_stream, aggregate("/data", &entries));
    }

    #[test]
    fn aggregate_stream_propagates_error() {
        let items = vec![
            Ok(Entry::file("/data/a", 1)),
            Err(Error::Io {
                path: PathBuf::from("/broken"),
                source: std::io::Error::other("boom"),
            }),
            Ok(Entry::file("/data/b", 1)),
        ];
        let err = block_on(aggregate_stream("/data", stream::iter(items))).unwrap_err();
        assert!(matches!(err, Error::Io { .. }));
    }
}
