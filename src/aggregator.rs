use std::collections::HashMap;

use futures::{Stream, TryStreamExt};

use crate::{DirMetadata, Entry, EntryKind, Result};

/// Rolls entries up into per-directory metadata.
///
/// Every file contributes to all of its ancestor directories, up to and
/// including the root (keyed by `""`). The root is always present in the
/// result, even when nothing was added.
#[derive(Debug)]
pub struct Aggregator {
    dirs: HashMap<String, DirMetadata>,
}

impl Default for Aggregator {
    fn default() -> Self {
        Self::new()
    }
}

impl Aggregator {
    pub fn new() -> Self {
        let mut dirs = HashMap::new();
        dirs.insert(String::new(), DirMetadata::default());
        Self { dirs }
    }

    pub fn add(&mut self, entry: &Entry) {
        debug_assert!(
            !entry.path.starts_with('/') && !entry.path.ends_with('/'),
            "entry path must not have leading or trailing '/': {:?}",
            entry.path
        );

        match entry.kind {
            EntryKind::File { size } => {
                for dir in ancestors(&entry.path) {
                    let meta = self.dir_mut(dir);
                    meta.total_size += size;
                    meta.file_count += 1;
                }
            }
            EntryKind::Dir => {
                self.dir_mut(&entry.path);
                for dir in ancestors(&entry.path) {
                    self.dir_mut(dir);
                }
            }
        }
    }

    pub fn finish(self) -> HashMap<String, DirMetadata> {
        self.dirs
    }

    fn dir_mut(&mut self, dir: &str) -> &mut DirMetadata {
        // Look up by `&str` first so the common case of an already-known
        // directory doesn't allocate.
        if !self.dirs.contains_key(dir) {
            self.dirs.insert(dir.to_owned(), DirMetadata::default());
        }
        self.dirs.get_mut(dir).unwrap()
    }
}

/// Yields the proper ancestors of `path`, deepest first, ending with the root
/// `""`. For `"a/b/c"` this is `"a/b"`, `"a"`, `""`.
fn ancestors(path: &str) -> impl Iterator<Item = &str> {
    let mut rest = Some(path);
    std::iter::from_fn(move || {
        let current = rest?;
        match current.rfind('/') {
            Some(idx) => {
                rest = Some(&current[..idx]);
                Some(&current[..idx])
            }
            None if current.is_empty() => {
                rest = None;
                None
            }
            None => {
                rest = None;
                Some("")
            }
        }
    })
}

pub fn aggregate<'a>(entries: impl IntoIterator<Item = &'a Entry>) -> HashMap<String, DirMetadata> {
    let mut aggregator = Aggregator::new();
    for entry in entries {
        aggregator.add(entry);
    }
    aggregator.finish()
}

/// Consumes a lister's stream, stopping at the first error.
pub async fn aggregate_stream(
    entries: impl Stream<Item = Result<Entry>>,
) -> Result<HashMap<String, DirMetadata>> {
    entries
        .try_fold(Aggregator::new(), |mut aggregator, entry| async move {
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
        assert_eq!(ancestors("a/b/c").collect::<Vec<_>>(), ["a/b", "a", ""]);
    }

    #[test]
    fn ancestors_of_top_level_path() {
        assert_eq!(ancestors("a").collect::<Vec<_>>(), [""]);
    }

    #[test]
    fn ancestors_of_root() {
        assert_eq!(ancestors("").count(), 0);
    }

    #[test]
    fn empty_input_yields_only_root() {
        assert_eq!(aggregate([]), expected(&[("", meta(0, 0))]));
    }

    #[test]
    fn file_at_root() {
        let entries = [Entry::file("a.txt", 10)];
        assert_eq!(aggregate(&entries), expected(&[("", meta(10, 1))]));
    }

    #[test]
    fn nested_files_roll_up_to_all_ancestors() {
        let entries = [
            Entry::file("a/b/c.txt", 100),
            Entry::file("a/b/d.txt", 20),
            Entry::file("a/e.txt", 3),
            Entry::file("f.txt", 1),
        ];
        assert_eq!(
            aggregate(&entries),
            expected(&[
                ("", meta(124, 4)),
                ("a", meta(123, 3)),
                ("a/b", meta(120, 2)),
            ])
        );
    }

    #[test]
    fn empty_dir_and_its_ancestors_are_present() {
        let entries = [Entry::dir("a/b/empty")];
        assert_eq!(
            aggregate(&entries),
            expected(&[
                ("", meta(0, 0)),
                ("a", meta(0, 0)),
                ("a/b", meta(0, 0)),
                ("a/b/empty", meta(0, 0)),
            ])
        );
    }

    #[test]
    fn dir_entry_does_not_reset_counts_regardless_of_order() {
        let files_first = [Entry::file("a/x", 5), Entry::dir("a")];
        let dir_first = [Entry::dir("a"), Entry::file("a/x", 5)];
        let want = expected(&[("", meta(5, 1)), ("a", meta(5, 1))]);
        assert_eq!(aggregate(&files_first), want);
        assert_eq!(aggregate(&dir_first), want);
    }

    #[test]
    fn sibling_with_shared_name_prefix_is_separate() {
        let entries = [Entry::file("foo/x", 1), Entry::file("foobar/y", 2)];
        assert_eq!(
            aggregate(&entries),
            expected(&[
                ("", meta(3, 2)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
    }

    #[test]
    fn zero_sized_file_is_counted() {
        let entries = [Entry::file("a/empty.txt", 0)];
        assert_eq!(
            aggregate(&entries),
            expected(&[("", meta(0, 1)), ("a", meta(0, 1))])
        );
    }

    #[test]
    fn aggregate_stream_matches_aggregate() {
        let entries = vec![
            Entry::file("a/b/c.txt", 7),
            Entry::dir("d"),
            Entry::file("e.txt", 2),
        ];
        let from_stream =
            block_on(aggregate_stream(stream::iter(entries.clone()).map(Ok))).unwrap();
        assert_eq!(from_stream, aggregate(&entries));
    }

    #[test]
    fn aggregate_stream_propagates_error() {
        let items = vec![
            Ok(Entry::file("a", 1)),
            Err(Error::Io {
                path: PathBuf::from("/broken"),
                source: std::io::Error::other("boom"),
            }),
            Ok(Entry::file("b", 1)),
        ];
        let err = block_on(aggregate_stream(stream::iter(items))).unwrap_err();
        assert!(matches!(err, Error::Io { .. }));
    }
}
