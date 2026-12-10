/// A single item produced by a [`Lister`](crate::Lister).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Absolute, `/`-separated path, e.g. `/data/a/b.txt` for a local
    /// filesystem or `s3://bucket/a/b.txt` for object storage. It has no
    /// trailing `/`, and must be strictly under the lister's root.
    pub path: String,
    /// Whether this is a file or a directory.
    pub kind: EntryKind,
}

/// Kind of an [`Entry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    /// A file, counted towards all of its ancestor directories.
    File {
        /// Size of the file, in bytes.
        size: u64,
    },
    /// Emitted so that directories without any files still show up in the
    /// result.
    Dir,
}

impl Entry {
    /// Creates a file entry of `size` bytes.
    pub fn file(path: impl Into<String>, size: u64) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::File { size },
        }
    }

    /// Creates a directory entry.
    pub fn dir(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::Dir,
        }
    }
}
