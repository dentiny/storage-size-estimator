use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::time::SystemTime;

use futures::TryStreamExt;
use futures::stream::{FuturesUnordered, StreamExt};
use opendal::{Entry, Lister, Operator};

use crate::{Backend, DirCache, DirMetadata, Error, Listing, Result};

#[derive(Clone, Copy)]
struct EntryInfo {
    size: u64,
    last_modified: Option<SystemTime>,
}

/// Returns whether `dir_path` is equal to or nested under `prefix`.
fn is_under_prefix(dir_path: &str, prefix: &str) -> bool {
    dir_path == prefix
        || dir_path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Iterates retained ancestor prefixes of `dir_path` up to `max_depth`,
/// e.g. `"a/b/c"` yields `"a"`, `"a/b"`, `"a/b/c"`.
fn retained_prefixes(dir_path: &str, max_depth: Option<usize>) -> impl Iterator<Item = &str> {
    let limit = max_depth.unwrap_or(usize::MAX);
    dir_path
        .match_indices('/')
        .map(|(idx, _)| &dir_path[..idx])
        .chain((!dir_path.is_empty()).then_some(dir_path))
        .take(limit)
}

/// Streaming state for a single top-level shard prefix.
///
/// Exploits lexicographical ordering of object storage listings (e.g. S3
/// `ListObjectsV2`) to emit completed directories bottom-up as soon as the
/// listing moves past their prefix, keeping memory O(directory depth).
struct ShardStream {
    operator: Operator,
    root_prefix: String,
    lister: Lister,
    max_depth: Option<usize>,
    /// Active nested `(key, meta)` stack; each entry is a strict prefix of the
    /// next.
    stack: Vec<(String, DirMetadata)>,
    /// Completed directories popped from `stack` and ready to emit bottom-up.
    ready: VecDeque<(String, DirMetadata)>,
    /// Total metadata across all objects in this shard, rolled into root once
    /// the shard completes.
    shard_total: DirMetadata,
    eof: bool,
}

impl ShardStream {
    async fn open(
        operator: Operator,
        root_prefix: String,
        shard_prefix: &str,
        shard_key: String,
        max_depth: Option<usize>,
    ) -> Result<Self> {
        let lister = operator.lister_with(shard_prefix).recursive(true).await?;
        let mut stack = Vec::new();
        if !shard_key.is_empty() && max_depth.is_none_or(|d| d >= 1) {
            stack.push((shard_key, DirMetadata::default()));
        }
        Ok(Self {
            operator,
            root_prefix,
            lister,
            max_depth,
            stack,
            ready: VecDeque::new(),
            shard_total: DirMetadata::default(),
            eof: false,
        })
    }

    async fn entry_info(&self, entry: &Entry) -> Result<EntryInfo> {
        let meta = entry.metadata();
        if meta.is_file() {
            Ok(EntryInfo {
                size: meta.content_length(),
                last_modified: meta.last_modified().map(SystemTime::from),
            })
        } else {
            let meta = self.operator.stat(entry.path()).await?;
            Ok(EntryInfo {
                size: meta.content_length(),
                last_modified: meta.last_modified().map(SystemTime::from),
            })
        }
    }

    fn pop_top(&mut self) {
        if let Some((key, meta)) = self.stack.pop() {
            if let Some((_, parent_meta)) = self.stack.last_mut() {
                *parent_meta += meta;
            }
            self.ready.push_back((key, meta));
        }
    }

    fn advance_stack(&mut self, dir_path: &str) {
        while let Some((top_key, _)) = self.stack.last() {
            if is_under_prefix(dir_path, top_key) {
                break;
            }
            self.pop_top();
        }
        let existing = self.stack.len();
        for prefix in retained_prefixes(dir_path, self.max_depth).skip(existing) {
            self.stack.push((prefix.to_owned(), DirMetadata::default()));
        }
    }

    async fn next_completed(&mut self) -> Result<Option<(String, DirMetadata)>> {
        loop {
            if let Some(done) = self.ready.pop_front() {
                return Ok(Some(done));
            }
            if self.eof {
                return Ok(None);
            }
            match self.lister.try_next().await? {
                Some(entry) => {
                    let Some(rel) = entry
                        .path()
                        .strip_prefix(&self.root_prefix)
                        .map(|r| r.trim_start_matches('/'))
                        .filter(|r| !r.is_empty())
                    else {
                        continue;
                    };

                    if entry.metadata().is_dir() {
                        let dir_path = rel.trim_end_matches('/');
                        if !dir_path.is_empty() {
                            self.advance_stack(dir_path);
                        }
                        continue;
                    }

                    let dir_path = rel.rsplit_once('/').map_or("", |(d, _)| d);
                    self.advance_stack(dir_path);

                    let info = self.entry_info(&entry).await?;
                    self.shard_total.add_file_with_times(
                        info.size,
                        info.last_modified,
                        info.last_modified,
                    );
                    if let Some((_, top_meta)) = self.stack.last_mut() {
                        top_meta.add_file_with_times(
                            info.size,
                            info.last_modified,
                            info.last_modified,
                        );
                    }
                }
                None => {
                    self.eof = true;
                    while !self.stack.is_empty() {
                        self.pop_top();
                    }
                }
            }
        }
    }
}

enum ShardTask {
    Open {
        operator: Operator,
        root_prefix: String,
        shard_prefix: String,
        shard_key: String,
        max_depth: Option<usize>,
    },
    Next(ShardStream),
}

async fn poll_shard(task: ShardTask) -> Result<(ShardStream, Option<(String, DirMetadata)>)> {
    let mut shard = match task {
        ShardTask::Open {
            operator,
            root_prefix,
            shard_prefix,
            shard_key,
            max_depth,
        } => ShardStream::open(operator, root_prefix, &shard_prefix, shard_key, max_depth).await?,
        ShardTask::Next(shard) => shard,
    };
    let item = shard.next_completed().await?;
    Ok((shard, item))
}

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

    /// Services like S3 report size and last-modified time when listing;
    /// others only report them on stat.
    async fn entry_info(&self, entry: &Entry) -> Result<EntryInfo> {
        let meta = entry.metadata();
        if meta.is_file() {
            Ok(EntryInfo {
                size: meta.content_length(),
                last_modified: meta.last_modified().map(SystemTime::from),
            })
        } else {
            let meta = self.operator.stat(entry.path()).await?;
            Ok(EntryInfo {
                size: meta.content_length(),
                last_modified: meta.last_modified().map(SystemTime::from),
            })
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
            if entry.metadata().is_dir() {
                listing.subdirs.push(format!(
                    "{}/{}",
                    self.root,
                    entry.path().trim_end_matches('/')
                ));
            } else {
                let info = self.entry_info(&entry).await?;
                listing.files.add_file_with_times(
                    info.size,
                    info.last_modified,
                    info.last_modified,
                );
            }
        }
        Ok(listing)
    }

    async fn estimate_tree(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let mut result = HashMap::new();
        self.estimate_tree_stream(
            root,
            max_concurrent_lists,
            max_depth,
            None,
            |key, meta| {
                result.insert(key, meta);
                std::future::ready(Ok(()))
            },
        )
        .await?;
        Ok(result)
    }

    async fn estimate_tree_with_cache(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        _cache: Option<&dyn DirCache>,
    ) -> Result<HashMap<String, DirMetadata>> {
        self.estimate_tree(root, max_concurrent_lists, max_depth)
            .await
    }

    /// Two-phase streaming estimator for object storage:
    /// 1. Shallow non-recursive listing of `root` to discover top-level shards.
    /// 2. Concurrent `recursive(true)` `ListObjectsV2` streams across shards,
    ///    emitting completed directories bottom-up using an O(depth) prefix
    ///    stack per active shard.
    async fn estimate_tree_stream<F, Fut>(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
        _cache: Option<&dyn DirCache>,
        mut on_dir: F,
    ) -> Result<DirMetadata>
    where
        F: FnMut(String, DirMetadata) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        let root_prefix = self.operator_dir(root)?.trim_start_matches('/').to_owned();
        let top = self.list_dir(root).await?;
        let mut root_meta = top.files;

        let mut pending_shards = VecDeque::with_capacity(top.subdirs.len());
        for sub_url in top.subdirs {
            let shard_key = sub_url
                .rsplit('/')
                .next()
                .filter(|s| !s.is_empty())
                .unwrap_or_default()
                .to_owned();
            let shard_prefix = self.operator_dir(&sub_url)?;
            pending_shards.push_back((shard_prefix, shard_key));
        }

        let max_conc = max_concurrent_lists.max(1);
        let mut in_flight = FuturesUnordered::new();

        loop {
            while in_flight.len() < max_conc {
                let Some((shard_prefix, shard_key)) = pending_shards.pop_front() else {
                    break;
                };
                in_flight.push(poll_shard(ShardTask::Open {
                    operator: self.operator.clone(),
                    root_prefix: root_prefix.clone(),
                    shard_prefix,
                    shard_key,
                    max_depth,
                }));
            }

            let Some(res) = in_flight.next().await else {
                break;
            };
            let (shard, item) = res?;
            match item {
                Some((key, meta)) => {
                    on_dir(key, meta).await?;
                    in_flight.push(poll_shard(ShardTask::Next(shard)));
                }
                None => {
                    root_meta += shard.shard_total;
                }
            }
        }

        on_dir(String::new(), root_meta).await?;
        Ok(root_meta)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use opendal::raw::Timestamp;
    use opendal::services::Memory;

    use super::*;
    use crate::test_utils::{expected, meta};
    use crate::timestamp_layer::TimestampLayer;
    use crate::{
        DEFAULT_MAX_CONCURRENT_LISTS, estimate, estimate_stream, estimate_with_max_depth,
    };

    async fn backend(objects: &[(&str, usize)]) -> ObjectStorageBackend {
        let op = Operator::new(Memory::default()).unwrap();
        for (path, size) in objects {
            op.write(path, vec![0u8; *size]).await.unwrap();
        }
        ObjectStorageBackend::new(op)
    }

    #[tokio::test]
    async fn nested_objects_roll_up() {
        let b = backend(&[
            ("a/b/c.parquet", 100),
            ("a/d.parquet", 20),
            ("e.parquet", 3),
            ("foo/x", 1),
            ("foobar/y", 2),
        ])
        .await;
        let run = |d| estimate_with_max_depth(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS, d);
        assert_eq!(
            run(None).await.unwrap(),
            expected(&[
                ("", meta(126, 5)),
                ("a", meta(120, 2)),
                ("a/b", meta(100, 1)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
        assert_eq!(run(Some(0)).await.unwrap(), expected(&[("", meta(126, 5))]));
        assert_eq!(
            run(Some(1)).await.unwrap(),
            expected(&[
                ("", meta(126, 5)),
                ("a", meta(120, 2)),
                ("foo", meta(1, 1)),
                ("foobar", meta(2, 1)),
            ])
        );
    }

    #[tokio::test]
    async fn sub_prefix_as_root() {
        let b = backend(&[("warehouse/t1/f", 7), ("warehouse/f", 1), ("other/f", 1000)]).await;
        let root = format!("{}/warehouse/", b.root());
        assert_eq!(
            estimate(&b, &root, DEFAULT_MAX_CONCURRENT_LISTS)
                .await
                .unwrap(),
            expected(&[("", meta(8, 2)), ("t1", meta(7, 1))])
        );
    }

    #[tokio::test]
    async fn path_outside_root_is_an_error() {
        let b = backend(&[]).await;
        let outside = format!("{}2/a", b.root());
        let err = estimate(&b, &outside, DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::PathOutsideRoot { path, .. } if path == outside));
    }

    fn ts(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).unwrap()
    }

    fn st(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn meta_t(size: u64, count: u64, created: u64, modified: u64) -> DirMetadata {
        DirMetadata {
            total_size: size,
            file_count: count,
            created_at: Some(st(created)),
            modified_at: Some(st(modified)),
        }
    }

    #[tokio::test]
    async fn aggregates_earliest_created_and_latest_modified() {
        let objects = [
            ("top.txt", 3usize, 50i64),
            ("a/b/c.parquet", 100, 10),
            ("a/b/d.parquet", 20, 40),
            ("a/e.parquet", 5, 90),
            ("other/f.parquet", 7, 120),
        ];
        let times: HashMap<String, Timestamp> = objects
            .iter()
            .map(|(p, _, s)| ((*p).to_owned(), ts(*s)))
            .collect();

        let op = Operator::new(Memory::default())
            .unwrap()
            .layer(TimestampLayer::new(times));
        for (path, size, _) in objects {
            op.write(path, vec![0u8; size]).await.unwrap();
        }
        let b = ObjectStorageBackend::new(op);

        let run = |d| estimate_with_max_depth(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS, d);

        assert_eq!(
            run(None).await.unwrap(),
            expected(&[
                ("", meta_t(135, 5, 10, 120)),
                ("a", meta_t(125, 3, 10, 90)),
                ("a/b", meta_t(120, 2, 10, 40)),
                ("other", meta_t(7, 1, 120, 120)),
            ])
        );
        assert_eq!(
            run(Some(0)).await.unwrap(),
            expected(&[("", meta_t(135, 5, 10, 120))])
        );
        assert_eq!(
            run(Some(1)).await.unwrap(),
            expected(&[
                ("", meta_t(135, 5, 10, 120)),
                ("a", meta_t(125, 3, 10, 90)),
                ("other", meta_t(7, 1, 120, 120)),
            ])
        );
    }

    #[tokio::test]
    async fn estimate_stream_emits_bottom_up_and_handles_shared_prefix_siblings() {
        let b = backend(&[
            ("a/b-2/f", 1),
            ("a/b/c/f", 10),
            ("a/b/f", 2),
            ("a/b0/f", 3),
            ("a/foo/x", 4),
            ("a/foobar/y", 5),
            ("top", 6),
        ])
        .await;

        let mut order = Vec::new();
        let mut seen = HashMap::new();
        let root_meta = estimate_stream(&b, b.root(), 2, None, None, |key, m| {
            order.push(key.clone());
            seen.insert(key, m);
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();

        assert_eq!(root_meta, meta(31, 7));
        assert_eq!(
            seen,
            expected(&[
                ("", meta(31, 7)),
                ("a", meta(25, 6)),
                ("a/b-2", meta(1, 1)),
                ("a/b", meta(12, 2)),
                ("a/b/c", meta(10, 1)),
                ("a/b0", meta(3, 1)),
                ("a/foo", meta(4, 1)),
                ("a/foobar", meta(5, 1)),
            ])
        );

        let pos = |k: &str| order.iter().position(|x| x == k).unwrap();
        more_asserts::assert_lt!(pos("a/b/c"), pos("a/b"));
        more_asserts::assert_lt!(pos("a/b"), pos("a"));
        more_asserts::assert_lt!(pos("a/b-2"), pos("a"));
        more_asserts::assert_lt!(pos("a/b0"), pos("a"));
        more_asserts::assert_lt!(pos("a/foo"), pos("a"));
        more_asserts::assert_lt!(pos("a/foobar"), pos("a"));
        more_asserts::assert_lt!(pos("a"), pos(""));
    }

    #[tokio::test]
    async fn estimate_stream_stops_early_on_callback_error() {
        let b = backend(&[("a/b/f", 10), ("c/f", 20)]).await;
        let err = estimate_stream(&b, b.root(), 1, None, None, |key, _| {
            let res = if key == "a/b" {
                Err(Error::callback("stop"))
            } else {
                Ok(())
            };
            std::future::ready(res)
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Callback(_)));
    }
}
