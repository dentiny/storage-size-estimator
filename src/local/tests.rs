use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;

use tempfile::TempDir;

use super::*;
use crate::test_utils::expected;
use crate::{
    DEFAULT_MAX_CONCURRENT_LISTS, DirMetadata, Error, estimate, estimate_with_cache,
    estimate_with_max_depth,
};

fn dir_meta(path: &Path, total_size: u64, file_count: u64) -> DirMetadata {
    let m = fs::metadata(path).unwrap();
    DirMetadata {
        total_size,
        file_count,
        created_at: m.created().ok(),
        modified_at: m.modified().ok(),
    }
}

fn tree(files: &[(&str, usize)]) -> TempDir {
    let tmp = TempDir::new().unwrap();
    for (rel, size) in files {
        let path = tmp.path().join(rel);
        if rel.ends_with('/') {
            fs::create_dir_all(path).unwrap();
        } else {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, vec![0u8; *size]).unwrap();
        }
    }
    tmp
}

async fn run(root: &Path) -> HashMap<String, DirMetadata> {
    estimate(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn nested_files_skipping_hidden_entries_and_symlinks() {
    let tmp = tree(&[
        ("a/b/c.txt", 100),
        ("a/d.txt", 20),
        ("e.txt", 3),
        ("empty/", 0),
        ("a/.hidden", 1000),
        (".env", 10),
        (".git/objects/blob", 100),
    ]);
    let root = tmp.path();
    symlink(root.join("a/d.txt"), root.join("file_link")).unwrap();
    symlink(root.join("a"), root.join("dir_link")).unwrap();
    symlink(root.join("missing"), root.join("dangling")).unwrap();

    assert_eq!(
        run(root).await,
        expected(&[
            ("", dir_meta(root, 123, 3)),
            ("a", dir_meta(&root.join("a"), 120, 2)),
            ("a/b", dir_meta(&root.join("a/b"), 100, 1)),
            ("empty", dir_meta(&root.join("empty"), 0, 0)),
        ])
    );
}

#[tokio::test]
async fn hard_links_are_counted_once() {
    let tmp = tree(&[("a/file", 7), ("b/", 0)]);
    let root = tmp.path();
    fs::hard_link(root.join("a/file"), root.join("b/link")).unwrap();
    fs::hard_link(root.join("a/file"), root.join("b/link2")).unwrap();
    assert_eq!(run(root).await[""], dir_meta(root, 7, 1));
}

#[tokio::test]
async fn dir_timestamps_match_filesystem_metadata_with_max_depth() {
    let tmp = tree(&[("a/b/c.txt", 10), ("empty/", 0)]);
    let root = tmp.path();

    let top = estimate_with_max_depth(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
        Some(0),
    )
    .await
    .unwrap();
    assert_eq!(top, expected(&[("", dir_meta(root, 10, 1))]));
    assert!(top[""].modified_at.is_some());

    let depth1 = estimate_with_max_depth(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
        Some(1),
    )
    .await
    .unwrap();
    assert_eq!(
        depth1,
        expected(&[
            ("", dir_meta(root, 10, 1)),
            ("a", dir_meta(&root.join("a"), 10, 1)),
            ("empty", dir_meta(&root.join("empty"), 0, 0)),
        ])
    );
}

#[tokio::test]
async fn estimate_with_cache_reuses_unchanged_dirs_and_detects_new_entries() {
    let tmp = tree(&[("a/x.txt", 10), ("b/y.txt", 20)]);
    let root = tmp.path();

    let first = run(root).await;
    // Second run with no changes reuses the cached root directly.
    let cached = estimate_with_cache(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
        None,
        &first,
    )
    .await
    .unwrap();
    assert_eq!(cached, first);

    // Sleep briefly so filesystem mtime advances on coarse-grained clocks,
    // then add a new file under `root` and `b/`.
    std::thread::sleep(std::time::Duration::from_millis(20));
    fs::write(root.join("top.txt"), vec![0u8; 5]).unwrap();
    fs::write(root.join("b/z.txt"), vec![0u8; 30]).unwrap();

    let updated = estimate_with_cache(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
        None,
        &first,
    )
    .await
    .unwrap();
    assert_eq!(
        updated,
        expected(&[
            ("", dir_meta(root, 65, 4)),
            ("a", dir_meta(&root.join("a"), 10, 1)),
            ("b", dir_meta(&root.join("b"), 50, 2)),
        ])
    );
}

#[tokio::test]
async fn custom_filter_can_include_hidden_and_exclude_specific_paths() {
    let tmp = tree(&[
        (".hidden/f.txt", 12),
        ("a/b.txt", 20),
        ("internal.duckdb", 999),
        ("a/internal.duckdb", 5),
    ]);
    let root = tmp.path().to_path_buf();
    let root_for_filter = root.clone();
    let backend = LocalBackend::new().with_filter(move |path| {
        !(path.parent() == Some(root_for_filter.as_path())
            && path.file_name().and_then(|n| n.to_str()) == Some("internal.duckdb"))
    });

    let dirs = estimate(&backend, root.to_str().unwrap(), DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();
    assert_eq!(
        dirs,
        expected(&[
            ("", dir_meta(&root, 37, 3)),
            (".hidden", dir_meta(&root.join(".hidden"), 12, 1)),
            ("a", dir_meta(&root.join("a"), 25, 2)),
        ])
    );
}

#[tokio::test]
async fn missing_root_is_an_error() {
    let tmp = TempDir::new().unwrap();
    let missing = tmp.path().join("missing");
    let err = estimate(
        &LocalBackend::new(),
        missing.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Io { path, .. } if path == missing));
}
