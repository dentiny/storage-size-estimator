use std::collections::HashMap;

use crate::{Backend, Child, DirMetadata, Result};

/// Recursively lists `root` and returns the metadata of every directory under
/// it, including `root` itself, keyed by directory path.
pub async fn estimate(backend: &impl Backend, root: &str) -> Result<HashMap<String, DirMetadata>> {
    let mut dirs = HashMap::new();
    walk(backend, root.to_owned(), &mut dirs).await?;
    Ok(dirs)
}

/// Lists `dir` recursively, records its metadata in `dirs`, and returns it.
async fn walk(
    backend: &impl Backend,
    dir: String,
    dirs: &mut HashMap<String, DirMetadata>,
) -> Result<DirMetadata> {
    let mut meta = DirMetadata::default();
    for child in backend.list_dir(&dir).await? {
        match child {
            Child::File { size } => {
                meta.total_size += size;
                meta.file_count += 1;
            }
            Child::Dir { path } => {
                let sub = Box::pin(walk(backend, path, dirs)).await?;
                meta.total_size += sub.total_size;
                meta.file_count += sub.file_count;
            }
        }
    }
    dirs.insert(dir, meta);
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};
    use std::io::ErrorKind;

    use futures::executor::block_on;

    use super::*;
    use crate::Error;

    /// Maps a directory path to its children; listing any other path fails.
    struct FakeBackend(HashMap<&'static str, Vec<Child>>);

    impl Backend for FakeBackend {
        fn list_dir(&self, dir: &str) -> impl Future<Output = Result<Vec<Child>>> + Send {
            ready(self.0.get(dir).cloned().ok_or_else(|| Error::Io {
                path: dir.into(),
                source: ErrorKind::NotFound.into(),
            }))
        }
    }

    fn file(size: u64) -> Child {
        Child::File { size }
    }

    fn dir(path: &str) -> Child {
        Child::Dir {
            path: path.to_owned(),
        }
    }

    fn meta(total_size: u64, file_count: u64) -> DirMetadata {
        DirMetadata {
            total_size,
            file_count,
        }
    }

    fn run(
        tree: impl IntoIterator<Item = (&'static str, Vec<Child>)>,
        root: &str,
    ) -> Result<HashMap<String, DirMetadata>> {
        block_on(estimate(&FakeBackend(tree.into_iter().collect()), root))
    }

    fn expected(pairs: &[(&str, DirMetadata)]) -> HashMap<String, DirMetadata> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    #[test]
    fn empty_root() {
        let result = run([("/data", vec![])], "/data").unwrap();
        assert_eq!(result, expected(&[("/data", meta(0, 0))]));
    }

    #[test]
    fn files_directly_under_root() {
        let result = run([("/data", vec![file(10), file(0), file(5)])], "/data").unwrap();
        assert_eq!(result, expected(&[("/data", meta(15, 3))]));
    }

    #[test]
    fn nested_dirs_roll_up_to_all_ancestors() {
        let result = run(
            [
                ("/data", vec![dir("/data/a"), file(1)]),
                ("/data/a", vec![dir("/data/a/b"), file(3)]),
                ("/data/a/b", vec![file(100), file(20)]),
            ],
            "/data",
        )
        .unwrap();
        assert_eq!(
            result,
            expected(&[
                ("/data", meta(124, 4)),
                ("/data/a", meta(123, 3)),
                ("/data/a/b", meta(120, 2)),
            ])
        );
    }

    #[test]
    fn sibling_dirs_are_separate() {
        let result = run(
            [
                (
                    "s3://bucket",
                    vec![dir("s3://bucket/x"), dir("s3://bucket/y")],
                ),
                ("s3://bucket/x", vec![file(7)]),
                ("s3://bucket/y", vec![file(2), file(1)]),
            ],
            "s3://bucket",
        )
        .unwrap();
        assert_eq!(
            result,
            expected(&[
                ("s3://bucket", meta(10, 3)),
                ("s3://bucket/x", meta(7, 1)),
                ("s3://bucket/y", meta(3, 2)),
            ])
        );
    }

    #[test]
    fn empty_subdir_is_present() {
        let result = run(
            [("/data", vec![dir("/data/empty")]), ("/data/empty", vec![])],
            "/data",
        )
        .unwrap();
        assert_eq!(
            result,
            expected(&[("/data", meta(0, 0)), ("/data/empty", meta(0, 0))])
        );
    }

    #[test]
    fn listing_error_is_propagated() {
        let err = run([("/data", vec![dir("/data/missing")])], "/data").unwrap_err();
        assert!(matches!(err, Error::Io { path, .. } if path.to_str() == Some("/data/missing")));
    }
}
