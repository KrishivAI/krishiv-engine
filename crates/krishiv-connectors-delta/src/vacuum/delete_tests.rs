// SPDX-License-Identifier: Apache-2.0
//! Tests of VACUUM's deletes: order, counting, cancellation, a local tree and an object store.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use krishiv_common::error::{ErrorClass, KrishivError};
use object_store::path::Path;

use super::*;

fn doomed(path: &str, is_dir: bool) -> Doomed {
    Doomed {
        path: Path::from(path),
        is_dir,
        size: 0,
    }
}

fn set_of(entries: Vec<Doomed>) -> DeleteSet {
    DeleteSet {
        entries,
        ..DeleteSet::default()
    }
}

fn cancelled() -> KrishivError {
    krishiv_common::error::OperationCanceled {}.into()
}

#[tokio::test]
async fn files_then_directories_deepest_first() {
    // Given out of order: a directory before a file, a shallow one before a deep one.
    let set = set_of(vec![
        doomed("a", true),
        doomed("x.parquet", false),
        doomed("a/b/c", true),
        doomed("a/b", true),
        doomed("y.parquet", false),
    ]);
    let seen = Mutex::new(Vec::new());
    let n = run_deletes(
        &set,
        4,
        || Ok(()),
        |d| {
            seen.lock().unwrap().push(d.path.to_string());
            async { Ok(true) }
        },
    )
    .await
    .unwrap();
    assert_eq!(n, 5);
    let seen = seen.into_inner().unwrap();
    let mut files = seen[..2].to_vec();
    files.sort();
    assert_eq!(files, ["x.parquet", "y.parquet"]);
    assert_eq!(seen[2..], ["a/b/c", "a/b", "a"]);
}

#[tokio::test]
async fn a_false_removal_is_not_counted_and_not_an_error() {
    let set = set_of(vec![doomed("f", false), doomed("d", true)]);
    let n = run_deletes(
        &set,
        1,
        || Ok(()),
        |d| {
            let gone = !d.is_dir;
            async move { Ok(gone) }
        },
    )
    .await
    .unwrap();
    assert_eq!(n, 1);
}

#[tokio::test]
async fn an_empty_set_removes_nothing() {
    let n = run_deletes(&DeleteSet::default(), 0, || Ok(()), |_| async { Ok(true) })
        .await
        .unwrap();
    assert_eq!(n, 0);
}

#[tokio::test]
async fn cancellation_stops_before_the_next_batch() {
    // Concurrency 1: batches of 16. The check fails on the second batch.
    let entries = (0..40)
        .map(|i| doomed(&format!("f{i:02}"), false))
        .collect();
    let set = set_of(entries);
    let checks = AtomicUsize::new(0);
    let removed = AtomicUsize::new(0);
    let err = run_deletes(
        &set,
        1,
        || {
            if checks.fetch_add(1, Ordering::SeqCst) == 1 {
                Err(cancelled())
            } else {
                Ok(())
            }
        },
        |_| {
            removed.fetch_add(1, Ordering::SeqCst);
            async { Ok(true) }
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::OperationCanceled);
    assert_eq!(removed.load(Ordering::SeqCst), 16);
}

#[tokio::test]
async fn an_error_stops_the_run() {
    let set = set_of(vec![doomed("a", false), doomed("d", true)]);
    let dirs = AtomicUsize::new(0);
    let err = run_deletes(
        &set,
        2,
        || Ok(()),
        |d| {
            if d.is_dir {
                dirs.fetch_add(1, Ordering::SeqCst);
            }
            let fail = !d.is_dir;
            async move { if fail { Err(cancelled()) } else { Ok(true) } }
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::OperationCanceled);
    assert_eq!(
        dirs.load(Ordering::SeqCst),
        0,
        "no directory after a failed file"
    );
}

#[test]
fn under_joins_root_and_path() {
    assert_eq!(
        under(&Path::from("t/root"), &Path::from("p=1/f.parquet")).as_ref(),
        "t/root/p=1/f.parquet"
    );
    assert_eq!(under(&Path::from(""), &Path::from("f")).as_ref(), "f");
}

#[tokio::test]
async fn object_store_files_deleted_prefixes_untouched() {
    use krishiv_io::{IoConfig, IoScheduler, StoreId};
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload, memory::InMemory};

    let mem = Arc::new(InMemory::new());
    mem.put(
        &Path::from("t/p=1/old.parquet"),
        PutPayload::from_static(b"x"),
    )
    .await
    .unwrap();
    mem.put(&Path::from("t/live.parquet"), PutPayload::from_static(b"y"))
        .await
        .unwrap();
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("mem");
    sched.register_whole_listing_store(id.clone(), Arc::clone(&mem) as Arc<dyn ObjectStore>);
    let io = sched.context();
    let pinned = io.pin(&id).unwrap();
    let root = Path::from("t");
    let set = set_of(vec![
        doomed("p=1/old.parquet", false),
        doomed("gone.parquet", false),
        doomed("p=1", true),
    ]);
    let n = run_deletes(
        &set,
        2,
        || Ok(()),
        |d| remove_object(&io, &pinned, &root, d),
    )
    .await
    .unwrap();
    // The missing key counts as deleted; the prefix row makes no request and is not counted.
    assert_eq!(n, 2);
    assert!(mem.head(&Path::from("t/p=1/old.parquet")).await.is_err());
    assert!(mem.head(&Path::from("t/live.parquet")).await.is_ok());
}

#[cfg(unix)]
mod local {
    use std::os::unix::fs::symlink;

    use super::*;

    #[tokio::test]
    async fn a_local_tree_loses_exactly_the_delete_set() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let t = base.join("t");
        std::fs::create_dir_all(t.join("_delta_log")).unwrap();
        std::fs::create_dir_all(t.join("a/b/c")).unwrap();
        std::fs::create_dir_all(t.join("full")).unwrap();
        std::fs::write(t.join("old.parquet"), b"1234").unwrap();
        std::fs::write(t.join("full/keep.parquet"), b"k").unwrap();
        std::fs::write(base.join("outside"), b"o").unwrap();
        symlink(base.join("outside"), t.join("link")).unwrap();

        let listing = list_local(&t).await.unwrap();
        let set = set_of(vec![
            doomed("old.parquet", false),
            doomed("link", false),
            doomed("missing.parquet", false),
            doomed("a/b/c", true),
            doomed("a/b", true),
            doomed("a", true),
            doomed("full", true),
        ]);
        let n = run_deletes(&set, 3, || Ok(()), |d| remove_local(&listing, d))
            .await
            .unwrap();
        // old, link, a/b/c, a/b, a; a missing file and a non-empty directory are not counted.
        assert_eq!(n, 5);
        assert!(!t.join("old.parquet").exists());
        assert!(!t.join("a").exists());
        assert!(t.join("full/keep.parquet").exists());
        // The link went, never its target.
        assert!(t.join("link").symlink_metadata().is_err());
        assert!(base.join("outside").exists());
        assert!(t.join("_delta_log").is_dir());
    }

    #[tokio::test]
    async fn a_directory_where_a_file_was_listed_fails_with_its_path() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let t = base.join("t");
        std::fs::create_dir_all(t.join("swapped")).unwrap();
        let listing = list_local(&t).await.unwrap();
        let set = set_of(vec![doomed("swapped", false)]);
        let err = run_deletes(&set, 1, || Ok(()), |d| remove_local(&listing, d))
            .await
            .unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivObjectStoreRequestFailed
        );
        assert!(t.join("swapped").is_dir());
    }
}
