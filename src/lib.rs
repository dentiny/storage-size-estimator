//! Recursively list a directory on a local filesystem or an object storage,
//! and compute per-directory metadata (total file size and file count).
//!
//! Listing and aggregation are decoupled: a [`Lister`] emits a flat stream of
//! [`Entry`]s, and the [`aggregator`] rolls every file up into all of its
//! ancestor directories.

pub mod aggregator;
pub mod entry;
pub mod error;
pub mod lister;
pub mod metadata;

pub use aggregator::{Aggregator, aggregate, aggregate_stream};
pub use entry::{Entry, EntryKind};
pub use error::{Error, Result};
pub use lister::Lister;
pub use metadata::DirMetadata;
