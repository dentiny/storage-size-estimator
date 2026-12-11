use std::collections::HashMap;
use std::time::SystemTime;

use futures::TryStreamExt;
use futures::stream::{self, StreamExt};
use opendal::{Entry, Operator};

use crate::{Backend, DirMetadata, Error, Listing, Result};

fn add_file(
    dirs: &mut HashMap<String, DirMetadata>,
    key: &str,
    size: u64,
    last_modified: Option<SystemTime>,
) {
    if let Some(m) = dirs.get_mut(key) {
        m.add_file_with_times(size, last_modified, last_modified);
    } else {
        dirs.entry(key.to_owned())
            .or_default()
            .add_file_with_times(size, last_modified, last_modified);
    }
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
    async fn entry_info(&self, entry: &Entry) -> Result<(u64, Option<SystemTime>)> {
        let meta = entry.metadata();
        if meta.is_file() {
            Ok((
                meta.content_length(),
                meta.last_modified().map(SystemTime::from),
            ))
        } else {
            let meta = self.operator.stat(entry.path()).await?;
            Ok((
                meta.content_length(),
                meta.last_modified().map(SystemTime::from),
            ))
        }
    }

    /// Lists a single prefix recursively (without delimiter) and accumulates
    /// directory totals up to `max_depth` relative to `root_prefix`.
    async fn list_prefix_recursive(
        &self,
        root_prefix: &str,
        prefix: &str,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let mut lister = self.operator.lister_with(prefix).recursive(true).await?;
        let mut map = HashMap::new();

        while let Some(entry) = lister.try_next().await? {
            let Some(rel) = entry
                .path()
                .strip_prefix(root_prefix)
                .map(|r| r.trim_start_matches('/'))
                .filter(|r| !r.is_empty())
            else {
                continue;
            };

            if entry.metadata().is_dir() {
                let key = rel.trim_end_matches('/');
                let depth = key.bytes().filter(|&b| b == b'/').count() + 1;
                if !key.is_empty() && max_depth.is_none_or(|d| depth <= d) {
                    map.entry(key.to_owned()).or_default();
                }
                continue;
            }

            let (size, last_modified) = self.entry_info(&entry).await?;
            add_file(&mut map, "", size, last_modified);
            for (idx, _) in rel.match_indices('/').take(max_depth.unwrap_or(usize::MAX)) {
                add_file(&mut map, &rel[..idx], size, last_modified);
            }
        }
        Ok(map)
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
                let (size, last_modified) = self.entry_info(&entry).await?;
                listing
                    .files
                    .add_file_with_times(size, last_modified, last_modified);
            }
        }
        Ok(listing)
    }

    /// Two-phase fast estimator for object storage:
    /// 1. Shallow non-recursive listing of `root` to discover top-level shards.
    /// 2. Concurrent `recursive(true)` `ListObjectsV2` streams across shards
    ///    (1,000 objects per HTTP request instead of 1 request per directory).
    async fn estimate_tree(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        max_depth: Option<usize>,
    ) -> Result<HashMap<String, DirMetadata>> {
        let root_prefix = self.operator_dir(root)?.trim_start_matches('/').to_owned();
        let top = self.list_dir(root).await?;
        let mut merged = HashMap::from([(String::new(), top.files)]);
        if top.subdirs.is_empty() {
            return Ok(merged);
        }

        let mut shards = Vec::with_capacity(top.subdirs.len());
        for sub_url in top.subdirs {
            if max_depth.is_none_or(|d| d >= 1)
                && let Some(name) = sub_url.rsplit('/').next().filter(|s| !s.is_empty())
            {
                merged.entry(name.to_owned()).or_default();
            }
            shards.push(self.operator_dir(&sub_url)?);
        }

        let root_prefix_ref = root_prefix.as_str();
        let mut shard_stream = stream::iter(shards)
            .map(|s| async move {
                self.list_prefix_recursive(root_prefix_ref, &s, max_depth)
                    .await
            })
            .buffer_unordered(max_concurrent_lists.max(1));

        while let Some(shard_map) = shard_stream.try_next().await? {
            for (k, v) in shard_map {
                *merged.entry(k).or_default() += v;
            }
        }
        Ok(merged)
    }
}

#[cfg(test)]
mod tests {
    use opendal::services::Memory;

    use super::*;
    use crate::test_utils::{expected, meta};
    use crate::{DEFAULT_MAX_CONCURRENT_LISTS, estimate, estimate_with_max_depth};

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

    mod timestamp_tests {
        use std::sync::Arc;
        use std::time::{Duration, UNIX_EPOCH};

        use opendal::raw::{
            Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore,
            OpStat, OpWrite, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, Service,
            ServiceInfo, Servicer, Timestamp, oio,
        };
        use opendal::{Capability, Hints, OperationContext};

        use super::*;

        /// Test layer that attaches deterministic `last_modified` timestamps to
        /// entries returned by `Memory` (which doesn't store timestamps).
        #[derive(Debug, Clone)]
        struct TimestampLayer(Arc<HashMap<String, Timestamp>>);

        impl Layer for TimestampLayer {
            fn apply_service(&self, inner: Servicer) -> Servicer {
                Arc::new(TimestampService {
                    inner,
                    times: Arc::clone(&self.0),
                })
            }
        }

        #[derive(Debug)]
        struct TimestampService {
            inner: Servicer,
            times: Arc<HashMap<String, Timestamp>>,
        }

        struct TimestampLister {
            inner: oio::Lister,
            times: Arc<HashMap<String, Timestamp>>,
        }

        impl oio::List for TimestampLister {
            async fn next(&mut self) -> opendal::Result<Option<oio::Entry>> {
                let Some(entry) = self.inner.next().await? else {
                    return Ok(None);
                };
                if let Some(&ts) = self.times.get(entry.path()) {
                    let path = entry.path().to_owned();
                    let mut builder = entry.metadata().clone().into_builder();
                    builder.last_modified(ts);
                    return Ok(Some(oio::Entry::with(path, builder.build())));
                }
                Ok(Some(entry))
            }
        }

        impl Service for TimestampService {
            type Reader = oio::Reader;
            type Writer = oio::Writer;
            type Lister = TimestampLister;
            type Deleter = oio::Deleter;
            type Copier = oio::Copier;
            type Composer = oio::Composer;

            fn info(&self) -> ServiceInfo {
                self.inner.info()
            }

            fn capability(&self) -> Capability {
                self.inner.capability()
            }

            fn hints(&self) -> Hints {
                self.inner.hints()
            }

            async fn create_dir(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpCreateDir,
            ) -> opendal::Result<RpCreateDir> {
                self.inner.create_dir(ctx, path, args).await
            }

            async fn stat(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpStat,
            ) -> opendal::Result<RpStat> {
                let rp = self.inner.stat(ctx, path, args).await?;
                if let Some(&ts) = self.times.get(path) {
                    return Ok(rp.map_metadata(|m| {
                        let mut builder = m.into_builder();
                        builder.last_modified(ts);
                        builder.build()
                    }));
                }
                Ok(rp)
            }

            fn read(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpRead,
            ) -> opendal::Result<Self::Reader> {
                self.inner.read(ctx, path, args)
            }

            fn write(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpWrite,
            ) -> opendal::Result<Self::Writer> {
                self.inner.write(ctx, path, args)
            }

            fn delete(&self, ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
                self.inner.delete(ctx)
            }

            fn list(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpList,
            ) -> opendal::Result<Self::Lister> {
                Ok(TimestampLister {
                    inner: self.inner.list(ctx, path, args)?,
                    times: Arc::clone(&self.times),
                })
            }

            fn copy(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                args: OpCopy,
            ) -> opendal::Result<Self::Copier> {
                self.inner.copy(ctx, from, to, args)
            }

            fn compose(
                &self,
                ctx: &OperationContext,
                to: &str,
                args: OpCompose,
            ) -> opendal::Result<Self::Composer> {
                self.inner.compose(ctx, to, args)
            }

            async fn rename(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                args: OpRename,
            ) -> opendal::Result<RpRename> {
                self.inner.rename(ctx, from, to, args).await
            }

            async fn restore(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpRestore,
            ) -> opendal::Result<RpRestore> {
                self.inner.restore(ctx, path, args).await
            }

            async fn presign(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpPresign,
            ) -> opendal::Result<RpPresign> {
                self.inner.presign(ctx, path, args).await
            }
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
                .layer(TimestampLayer(Arc::new(times)));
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
    }
}
