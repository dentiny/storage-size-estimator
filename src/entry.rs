/// A single item produced by a [`Lister`](crate::Lister).
///
/// `path` is absolute and `/`-separated, e.g. `/data/a/b.txt` for a local
/// filesystem or `s3://bucket/a/b.txt` for object storage. It has no trailing
/// `/`, and must be strictly under the lister's root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub path: String,
    pub kind: EntryKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    File {
        size: u64,
    },
    /// Emitted so that directories without any files still show up in the
    /// result.
    Dir,
}

impl Entry {
    pub fn file(path: impl Into<String>, size: u64) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::File { size },
        }
    }

    pub fn dir(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::Dir,
        }
    }
}
