use futures::TryStreamExt;
use opendal::Operator;

use crate::{Backend, Error, Listing, Result};

/// Lists object storage through an OpenDAL [`Operator`], e.g. S3.
///
/// Directories are `/`-delimited prefixes. Paths are URLs under
/// [`root`](Self::root), e.g. `s3://bucket/warehouse/a`.
#[derive(Debug, Clone)]
pub struct ObjectStorageBackend {
    operator: Operator,
    /// `{scheme}://{name}{operator root}` without a trailing `/`, e.g.
    /// `s3://bucket`.
    root: String,
}

impl ObjectStorageBackend {
    /// Creates a backend listing through `operator`.
    pub fn new(operator: Operator) -> Self {
        let info = operator.info();
        let root = format!(
            "{}://{}{}",
            info.scheme(),
            info.name(),
            info.root().trim_end_matches('/')
        );
        Self { operator, root }
    }

    /// URL of the operator's root, e.g. `s3://bucket`. Directories passed to
    /// [`estimate`](fn@crate::estimate) must be this or under it.
    pub fn root(&self) -> &str {
        &self.root
    }

    /// Converts a URL under the root into the operator-relative directory
    /// path OpenDAL lists, e.g. `s3://bucket/a` into `a/`, and the root into
    /// `/`.
    fn operator_dir(&self, dir: &str) -> Result<String> {
        match dir.strip_prefix(&self.root) {
            Some(rest) if rest.is_empty() || rest.starts_with('/') => {
                Ok(format!("{}/", rest.trim_matches('/')))
            }
            _ => Err(Error::PathOutsideRoot {
                path: dir.to_owned(),
                root: self.root.clone(),
            }),
        }
    }
}

impl Backend for ObjectStorageBackend {
    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let operator_dir = self.operator_dir(dir)?;
        let mut lister = self.operator.lister(&operator_dir).await?;
        let mut listing = Listing::default();
        while let Some(entry) = lister.try_next().await? {
            // OpenDAL may list the directory itself, or its zero-byte marker
            // object.
            if entry.path() == operator_dir {
                continue;
            }
            let metadata = entry.metadata();
            if metadata.is_dir() {
                let path = format!("{}/{}", self.root, entry.path().trim_end_matches('/'));
                listing.subdirs.push(path);
                continue;
            }

            // Services like S3 report the size when listing; others only
            // report it on stat.
            listing.files.total_size += if metadata.is_file() {
                metadata.content_length()
            } else {
                self.operator.stat(entry.path()).await?.content_length()
            };
            listing.files.file_count += 1;
        }
        Ok(listing)
    }
}

#[cfg(test)]
mod tests {
    use opendal::services::Memory;

    use super::*;
    use crate::test_utils::{expected, meta};
    use crate::{DEFAULT_MAX_CONCURRENT_LISTS, estimate};

    /// Creates a backend over in-memory objects of the given sizes.
    async fn backend(objects: &[(&str, usize)]) -> ObjectStorageBackend {
        let operator = Operator::new(Memory::default()).unwrap();
        for (path, size) in objects {
            operator.write(path, vec![0u8; *size]).await.unwrap();
        }
        ObjectStorageBackend::new(operator)
    }

    #[tokio::test]
    async fn nested_objects_roll_up() {
        let backend = backend(&[
            ("a/b/c.parquet", 100),
            ("a/d.parquet", 20),
            ("e.parquet", 3),
            ("foo/x", 1),
            ("foobar/y", 2),
        ])
        .await;
        assert_eq!(
            estimate(&backend, backend.root(), DEFAULT_MAX_CONCURRENT_LISTS)
                .await
                .unwrap(),
            expected(&[
                ("", meta(126, 5)),
                ("a", meta(120, 2)),
                ("a/b", meta(100, 1)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
    }

    #[tokio::test]
    async fn sub_prefix_as_root() {
        let backend =
            backend(&[("warehouse/t1/f", 7), ("warehouse/f", 1), ("other/f", 1000)]).await;
        let root = format!("{}/warehouse/", backend.root());
        assert_eq!(
            estimate(&backend, &root, DEFAULT_MAX_CONCURRENT_LISTS)
                .await
                .unwrap(),
            expected(&[("", meta(8, 2)), ("t1", meta(7, 1))])
        );
    }

    #[tokio::test]
    async fn path_outside_root_is_an_error() {
        let backend = backend(&[]).await;
        let outside = format!("{}2/a", backend.root());

        let err = estimate(&backend, &outside, DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::PathOutsideRoot { path, .. } if path == outside));
    }
}
