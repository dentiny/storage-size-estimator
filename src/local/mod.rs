use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use crate::error::{io_error, path_to_string};
use crate::{Backend, Listing, Result};

#[cfg(test)]
mod tests;

/// Lists a local filesystem.
///
/// Skips hidden entries (names starting with `.`, along with everything
/// under a hidden directory), symlinks (never followed), and anything that is
/// neither a regular file nor a directory. A file with several hard links is
/// counted once, under the first of its paths that gets listed.
#[derive(Debug, Default)]
pub struct LocalBackend {
    /// Every file with several hard links counted so far, keyed by `(dev, ino)`.
    seen_files: Arc<Mutex<HashSet<(u64, u64)>>>,
}

impl LocalBackend {
    /// Creates a backend. Hard links are deduplicated across all
    /// directories listed by the same backend, so use a fresh one per
    /// estimate.
    pub fn new() -> Self {
        Self::default()
    }
}

fn list_dir_sync(dir: &str, seen_files: &Mutex<HashSet<(u64, u64)>>) -> Result<Listing> {
    let dir_meta = fs::metadata(dir).map_err(io_error(dir))?;
    let mut listing = Listing {
        created_at: dir_meta.created().ok(),
        modified_at: dir_meta.modified().ok(),
        ..Default::default()
    };
    let mut hardlinked = Vec::new();

    for entry in fs::read_dir(dir).map_err(io_error(dir))? {
        let entry = entry.map_err(io_error(dir))?;
        if entry.file_name().as_encoded_bytes().starts_with(b".") {
            continue;
        }
        let path = entry.path();
        // `DirEntry::file_type` uses `d_type` when available (no extra syscall)
        // and never follows symlinks.
        let file_type = entry.file_type().map_err(io_error(&path))?;
        if file_type.is_dir() {
            listing.subdirs.push(path_to_string(path)?);
        } else if file_type.is_file() {
            let meta = entry.metadata().map_err(io_error(&path))?;
            if meta.nlink() > 1 {
                hardlinked.push(((meta.dev(), meta.ino()), meta.len()));
            } else {
                listing.files.add_file(meta.len());
            }
        }
    }

    if !hardlinked.is_empty() {
        let mut seen = seen_files.lock().unwrap();
        for (id, len) in hardlinked {
            if seen.insert(id) {
                listing.files.add_file(len);
            }
        }
    }
    Ok(listing)
}

impl Backend for LocalBackend {
    async fn dir_modified_at(&self, dir: &str) -> Result<Option<SystemTime>> {
        let dir = dir.to_owned();
        tokio::task::spawn_blocking(move || {
            let meta = fs::metadata(&dir).map_err(io_error(&dir))?;
            Ok(meta.modified().ok())
        })
        .await
        .expect("blocking task panicked")
    }

    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let dir = dir.to_owned();
        let seen_files = Arc::clone(&self.seen_files);
        tokio::task::spawn_blocking(move || list_dir_sync(&dir, &seen_files))
            .await
            .expect("blocking task panicked")
    }
}
