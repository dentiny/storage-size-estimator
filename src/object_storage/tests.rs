use std::collections::HashMap;

use opendal::Operator;
use opendal::raw::Timestamp;
use opendal::services::Memory;

use super::timestamp_layer::TimestampLayer;
use super::*;
use crate::test_utils::{expected, meta, meta_with_times};
use crate::{DEFAULT_MAX_CONCURRENT_LISTS, estimate, estimate_stream, estimate_with_max_depth};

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
        .map(|(p, _, s)| ((*p).to_owned(), Timestamp::from_second(*s).unwrap()))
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
            ("", meta_with_times(135, 5, Some(10), Some(120))),
            ("a", meta_with_times(125, 3, Some(10), Some(90))),
            ("a/b", meta_with_times(120, 2, Some(10), Some(40))),
            ("other", meta_with_times(7, 1, Some(120), Some(120))),
        ])
    );
    assert_eq!(
        run(Some(0)).await.unwrap(),
        expected(&[("", meta_with_times(135, 5, Some(10), Some(120)))])
    );
    assert_eq!(
        run(Some(1)).await.unwrap(),
        expected(&[
            ("", meta_with_times(135, 5, Some(10), Some(120))),
            ("a", meta_with_times(125, 3, Some(10), Some(90))),
            ("other", meta_with_times(7, 1, Some(120), Some(120))),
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
async fn custom_filter_excludes_matching_objects_and_prefixes() {
    let b = backend(&[
        ("a/keep.parquet", 100),
        ("a/skip.tmp", 999),
        ("a/skip_dir/nested.parquet", 400),
        ("skip_dir/x.parquet", 500),
        ("top.tmp", 888),
        ("top.parquet", 7),
    ])
    .await
    .with_filter(|url| !url.ends_with(".tmp") && !url.ends_with("/skip_dir"));

    assert_eq!(
        estimate(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[("", meta(107, 2)), ("a", meta(100, 1))])
    );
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
