use futures::TryStreamExt;
use opendal::Operator;

use crate::error::opendal_error;
use crate::{Backend, Child, Error, Result};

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
    /// [`estimate`](crate::estimate) must be this or under it.
    pub fn root(&self) -> &str {
        &self.root
    }

    /// Converts a URL under the root into the operator-relative directory
    /// path OpenDAL lists, e.g. `s3://bucket/a` into `a/`, and the root into
    /// `/`.
    fn operator_dir(&self, dir: &str) -> Result<String> {
        let relative = dir
            .strip_prefix(&self.root)
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
            .ok_or_else(|| Error::PathOutsideRoot {
                path: dir.to_owned(),
                root: self.root.clone(),
            })?
            .trim_matches('/');
        Ok(if relative.is_empty() {
            "/".to_owned()
        } else {
            format!("{relative}/")
        })
    }
}

impl Backend for ObjectStorageBackend {
    async fn list_dir(&self, dir: &str) -> Result<Vec<Child>> {
        let operator_dir = self.operator_dir(dir)?;
        let mut lister = self
            .operator
            .lister(&operator_dir)
            .await
            .map_err(opendal_error(dir))?;
        let mut children = Vec::new();
        while let Some(entry) = lister.try_next().await.map_err(opendal_error(dir))? {
            // OpenDAL may list the directory itself, or its zero-byte marker
            // object.
            if entry.path() == operator_dir {
                continue;
            }
            let path = format!("{}/{}", self.root, entry.path().trim_end_matches('/'));
            let metadata = entry.metadata();
            if metadata.is_dir() {
                children.push(Child::Dir { path });
                continue;
            }

            // Services like S3 report the size when listing; others only
            // report it on stat.
            let size = if metadata.is_file() {
                metadata.content_length()
            } else {
                self.operator
                    .stat(entry.path())
                    .await
                    .map_err(opendal_error(&path))?
                    .content_length()
            };
            children.push(Child::File { size });
        }
        Ok(children)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use opendal::services::Memory;

    use super::*;
    use crate::{DirMetadata, estimate};

    fn operator() -> Operator {
        Operator::new(Memory::default()).unwrap()
    }

    async fn write(operator: &Operator, path: &str, size: usize) {
        operator.write(path, vec![0u8; size]).await.unwrap();
    }

    /// Re-keys the result relative to the backend root (`""` for the root),
    /// so assertions don't depend on the operator's name.
    fn relative(
        backend: &ObjectStorageBackend,
        dirs: HashMap<String, DirMetadata>,
    ) -> HashMap<String, DirMetadata> {
        dirs.into_iter()
            .map(|(dir, meta)| {
                let dir = dir.strip_prefix(backend.root()).unwrap();
                (dir.trim_start_matches('/').to_owned(), meta)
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
    async fn nested_objects_roll_up() {
        let operator = operator();
        write(&operator, "a/b/c.parquet", 100).await;
        write(&operator, "a/d.parquet", 20).await;
        write(&operator, "e.parquet", 3).await;
        let backend = ObjectStorageBackend::new(operator);

        let result = estimate(&backend, backend.root()).await.unwrap();
        assert_eq!(
            relative(&backend, result),
            expected(&[
                ("", meta(123, 3)),
                ("a", meta(120, 2)),
                ("a/b", meta(100, 1)),
            ])
        );
    }

    #[tokio::test]
    async fn keys_are_urls_under_root() {
        let operator = operator();
        write(&operator, "a/x", 1).await;
        let backend = ObjectStorageBackend::new(operator);
        let root = backend.root().to_owned();
        assert!(root.starts_with("memory://"));

        let result = estimate(&backend, &root).await.unwrap();
        assert!(result.contains_key(&root));
        assert!(result.contains_key(&format!("{root}/a")));
    }

    #[tokio::test]
    async fn sub_prefix_as_root() {
        let operator = operator();
        write(&operator, "warehouse/t1/f", 7).await;
        write(&operator, "warehouse/f", 1).await;
        write(&operator, "other/f", 1000).await;
        let backend = ObjectStorageBackend::new(operator);
        let root = format!("{}/warehouse/", backend.root());

        let result = estimate(&backend, &root).await.unwrap();
        assert_eq!(result[&root], meta(8, 2));
        assert_eq!(
            result[&format!("{}/warehouse/t1", backend.root())],
            meta(7, 1)
        );
        assert_eq!(result.len(), 2);
    }

    #[tokio::test]
    async fn sibling_prefix_with_shared_name_is_separate() {
        let operator = operator();
        write(&operator, "foo/x", 1).await;
        write(&operator, "foobar/y", 2).await;
        let backend = ObjectStorageBackend::new(operator);

        let result = estimate(&backend, backend.root()).await.unwrap();
        assert_eq!(
            relative(&backend, result),
            expected(&[
                ("", meta(3, 2)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
    }

    #[tokio::test]
    async fn path_outside_root_is_an_error() {
        let backend = ObjectStorageBackend::new(operator());
        let outside = format!("{}2/a", backend.root());

        let err = estimate(&backend, &outside).await.unwrap_err();
        assert!(matches!(err, Error::PathOutsideRoot { path, .. } if path == outside));
    }
}
