# storage-size-estimator

[![crates.io](https://img.shields.io/crates/v/storage-size-estimator.svg)](https://crates.io/crates/storage-size-estimator)
[![docs.rs](https://img.shields.io/docsrs/storage-size-estimator)](https://docs.rs/storage-size-estimator)

Recursively lists a directory, on the local filesystem or on object storage,
and reports the total size, file count, and timestamps of every directory under
it.

## Usage

```toml
[dependencies]
storage-size-estimator = "0.3"
```

### Local filesystem

```rust
use storage_size_estimator::{DEFAULT_MAX_CONCURRENT_LISTS, LocalBackend, estimate};

let dirs = estimate(&LocalBackend::new(), "/data", DEFAULT_MAX_CONCURRENT_LISTS).await?;
for (dir, meta) in &dirs {
    println!("{dir:?}: {} bytes in {} files", meta.total_size, meta.file_count);
}
```

### S3

Object storage goes through [OpenDAL](https://opendal.apache.org/), so add
`opendal = { version = "0.60", features = ["services-s3"] }` to build the
operator. Credentials are loaded from the usual AWS environment variables and
config files.

```rust
use opendal::{Operator, services::S3};
use storage_size_estimator::{ObjectStorageBackend, estimate};

let operator = Operator::new(S3::default().bucket("my-bucket").region("us-east-1"))?;
let backend = ObjectStorageBackend::new(operator);
// `backend.root()` is `s3://my-bucket`.
let root = format!("{}/warehouse", backend.root());
let dirs = estimate(&backend, &root, 16).await?;
```

## Output

`estimate` returns a `HashMap<String, DirMetadata>` with an entry for every
directory, including the root. Keys are `/`-separated paths relative to the
root, with `""` for the root itself. Sizes and counts are recursive.

```text
/data
├── a.txt               3 bytes
└── logs/
    ├── b.txt         100 bytes
    └── 2026/
        └── c.txt      20 bytes
```

| Key           | `total_size` | `file_count` |
| ------------- | -----------: | -----------: |
| `""`          |          123 |            3 |
| `"logs"`      |          120 |            2 |
| `"logs/2026"` |           20 |            1 |

## What gets counted

On the local filesystem (Unix only):

- Hidden files and directories (names starting with `.`) are skipped, along
  with everything under a hidden directory.
- Symlinks are skipped and never followed. So are special files such as
  sockets and FIFOs.
- A file with several hard links is counted once. Deduplication spans
  everything listed by one `LocalBackend`, so use a fresh one per estimate.

On object storage, directories are `/`-delimited prefixes and every object is
counted.

### Timestamps

`DirMetadata` also reports optional `created_at` and `modified_at` timestamps
(`Option<SystemTime>`):

- **Local filesystem**: `created_at` and `modified_at` come from the directory's
  own filesystem metadata (`created()` is `None` if unsupported by the
  filesystem).
- **Object storage**: `created_at` is the earliest `last_modified` timestamp
  among all objects under the prefix, and `modified_at` is the latest (`None`
  if the prefix has no objects or the service does not report timestamps).

## Concurrency

Sibling directories are listed concurrently, with at most
`max_concurrent_lists` listings in flight at once. Lower it if the storage
throttles requests, e.g. S3 rate limits.

## Incremental caching (`mtime` pruning)

For local filesystems / NFS where directory `mtime` changes whenever direct
entries are added or removed, pass a previous estimate (or any custom
`DirCache` implementation, e.g. backed by DuckDB/SQLite) to
`estimate_with_cache` to skip unchanged subtrees:

```rust
use storage_size_estimator::{
    DEFAULT_MAX_CONCURRENT_LISTS, LocalBackend, estimate, estimate_with_cache,
};

let prev = estimate(&LocalBackend::new(), "/data", DEFAULT_MAX_CONCURRENT_LISTS).await?;
let next = estimate_with_cache(
    &LocalBackend::new(),
    "/data",
    DEFAULT_MAX_CONCURRENT_LISTS,
    None,
    &prev,
).await?;
```

Note that POSIX directory `mtime` only updates when direct entries are added,
removed, or renamed (not when existing file contents or nested subdirectories
are modified), so use this optimization only when that heuristic fits your
workload.

## Streaming results

For very large directory trees where holding the entire `HashMap` in memory is
undesirable, use `estimate_stream` to receive each directory's `DirMetadata`
bottom-up as soon as its subtree completes (freeing completed nodes
immediately):

```rust
use storage_size_estimator::{DEFAULT_MAX_CONCURRENT_LISTS, LocalBackend, estimate_stream};

let root_meta = estimate_stream(
    &LocalBackend::new(),
    "/data",
    DEFAULT_MAX_CONCURRENT_LISTS,
    None,
    None,
    |dir, meta| async move {
        println!("{dir:?}: {} bytes", meta.total_size);
        Ok(())
    },
).await?;
```

## Other storages

Implement the `Backend` trait, which lists one directory at a time, and pass
it to `estimate`.

## License

MIT
