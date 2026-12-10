use std::path::{Path, PathBuf};

/// Result type of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors that can occur while listing a directory.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Failed to access a path on the local filesystem.
    #[error("I/O error at {}: {source}", path.display())]
    Io {
        /// Path that failed to be accessed.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// A local path isn't valid UTF-8, so it can't be a key of the result.
    #[error("path is not valid UTF-8: {}", path.display())]
    NonUtf8Path {
        /// The offending path.
        path: PathBuf,
    },
    /// Failed to access a path on object storage.
    #[error("object storage error at {path}: {source}")]
    Opendal {
        /// Path that failed to be accessed.
        path: String,
        /// Underlying OpenDAL error.
        #[source]
        source: opendal::Error,
    },
    /// A path passed to an object storage backend isn't under its operator's
    /// root.
    #[error("{path} is not under the operator root {root}")]
    PathOutsideRoot {
        /// The offending path.
        path: String,
        /// The operator's root, e.g. `s3://bucket`.
        root: String,
    },
}

/// Returns a closure for `map_err` that wraps an I/O error on `path`.
pub(crate) fn io_error(path: impl AsRef<Path>) -> impl FnOnce(std::io::Error) -> Error {
    let path = path.as_ref().to_owned();
    move |source| Error::Io { path, source }
}

/// Returns a closure for `map_err` that wraps an OpenDAL error on `path`.
pub(crate) fn opendal_error(path: &str) -> impl FnOnce(opendal::Error) -> Error {
    let path = path.to_owned();
    move |source| Error::Opendal { path, source }
}

/// Converts a local path into a result key, failing if it isn't UTF-8.
pub(crate) fn path_to_string(path: PathBuf) -> Result<String> {
    path.into_os_string()
        .into_string()
        .map_err(|path| Error::NonUtf8Path { path: path.into() })
}
