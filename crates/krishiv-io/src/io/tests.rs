// SPDX-License-Identifier: Apache-2.0
//! Scheduler, cache and upload tests over an in-memory store with faults.

#![expect(
    clippy::single_range_in_vec_init,
    reason = "single-range requests are the cases under test"
)]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::directories::without_markers;
use super::*;
use crate::format::ReadAt;

mod listing;

struct Setup {
    sched: Arc<IoScheduler>,
    io: IoContext,
    fault: Arc<FaultStore>,
    inner: Arc<InMemory>,
    id: StoreId,
}

fn setup(config: IoConfig) -> Setup {
    let inner = Arc::new(InMemory::new());
    let fault = FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::new(config);
    let id = StoreId::new("memory://t");
    sched.register_store(id.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    Setup {
        io: sched.context(),
        sched,
        fault,
        inner,
        id,
    }
}

async fn put(s: &Setup, name: &str, len: usize) -> FileRef {
    let data: Vec<u8> = (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect();
    let path = Path::from(name);
    s.inner.put(&path, data.into()).await.unwrap();
    FileRef::from_meta(s.id.clone(), &s.inner.head(&path).await.unwrap())
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}

fn count(c: &AtomicU64) -> u64 {
    IoCounters::get(c)
}

#[test]
fn ranges_are_coalesced_checked_and_counted() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let f = put(&s, "a", 10_000).await;
        let got =
            s.io.get_ranges(&f, &[10..20, 0..5, 9_000..9_010, 30..30])
                .await
                .unwrap();
        assert_eq!(got[0], Bytes::from((10_u8..20).collect::<Vec<_>>()));
        assert_eq!(got[1].len(), 5);
        assert!(got[3].is_empty());
        // One coalesced request (gap < 1 MiB).
        assert_eq!(s.fault.stats().gets, 1);
        assert_eq!(count(&s.io.counters().requests), 1);
        assert_eq!(count(&s.io.counters().bytes_read), 9_010);
        assert_eq!(count(&s.sched.totals().requests), 1);
        // Only empty ranges: no request at all.
        let empty = s.io.get_ranges(&f, &[5..5, 0..0]).await.unwrap();
        assert!(empty.iter().all(Bytes::is_empty));
        assert_eq!(s.fault.stats().gets, 1);
        let e = s.io.get_ranges(&f, &[0..10_001]).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint);
        assert_eq!(s.fault.stats().unscheduled, 0);
        // A tail read is one request, clamped to the file.
        let t = s.io.get_tail(&f, 1).await.unwrap();
        let (start, tail) = (t.start, t.bytes.clone());
        assert_eq!((start, tail.len()), (0, 10_000));
        let big = put(&s, "big", 3_000_000).await;
        let t = s.io.get_tail(&big, 5 << 20).await.unwrap();
        let (start, tail) = (t.start, t.bytes.clone());
        assert_eq!(
            (start, tail.len() as u64),
            (3_000_000 - MAX_TAIL_BYTES, MAX_TAIL_BYTES)
        );
        assert_eq!(count(&s.io.counters().tail_reads), 2);
        assert_eq!(s.fault.stats().tail_gets, 2);
        let r = s.io.reader(&f);
        assert_eq!(r.size(), 10_000);
        assert_eq!(r.read_at(1..3).await.unwrap().len(), 2);
        assert!(s.io.reader(&big).read_at(0..4_000_000).await.is_err());
    });
}

#[test]
fn gappy_coalesced_ranges_are_copied_out() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let f = put(&s, "a", 100_000).await;
        // Adjacent ranges: one request, sliced (no copy).
        let got =
            s.io.get_ranges(&f, &[0..1_000, 1_000..2_000])
                .await
                .unwrap();
        assert_eq!(got[0].as_ptr().wrapping_add(1_000), got[1].as_ptr());
        // One request with 97% gap bytes (a small gap, so still merged):
        // each range is its own copy, so the request's buffer is not kept
        // alive by them.
        let got =
            s.io.get_ranges(&f, &[0..1_000, 60_000..61_000])
                .await
                .unwrap();
        assert_eq!(s.fault.stats().gets, 2);
        assert_ne!(got[0].as_ptr().wrapping_add(60_000), got[1].as_ptr());
        let expected = |r: std::ops::Range<usize>| -> Vec<u8> {
            r.map(|i| u8::try_from(i % 251).unwrap()).collect()
        };
        assert_eq!(got[0].as_ref(), expected(0..1_000).as_slice());
        assert_eq!(got[1].as_ref(), expected(60_000..61_000).as_slice());
        // A large gap is not read at all: two requests.
        let got =
            s.io.get_ranges(&f, &[0..1_000, 99_000..100_000])
                .await
                .unwrap();
        assert_eq!(s.fault.stats().gets, 4);
        assert_eq!(got[1].as_ref(), expected(99_000..100_000).as_slice());
    });
}

#[test]
fn coalescing_waste_depends_on_the_store() {
    assert!(!StoreId::new("file").is_remote());
    assert!(!StoreId::new("file:///tmp").is_remote());
    for remote in [
        "s3://bucket",
        "S3A://b",
        "gs://b",
        "az://c",
        "abfss://c@a.dfs.core.windows.net",
        "https://h",
    ] {
        assert!(StoreId::new(remote).is_remote(), "{remote}");
    }
    let c = IoConfig::default();
    assert_eq!(c.waste(&StoreId::new("file")), Waste::LOCAL);
    assert_eq!(c.waste(&StoreId::new("s3://bucket")), Waste::REMOTE);
    let (set, _) = Config::from_pairs([
        ("krishiv.io.coalesceWasteBytes", "0"),
        ("krishiv.io.coalesceWasteDivisor", "4"),
    ])
    .unwrap();
    let c = IoConfig::from_config(&set);
    let w = Waste {
        floor: 0,
        divisor: 4,
    };
    assert_eq!(c.waste(&StoreId::new("file")), w);
    assert_eq!(c.waste(&StoreId::new("s3://bucket")), w);
}

#[test]
fn a_printed_object_path_re_parses_to_its_store_and_key() {
    for input in [
        "s3a://bucket/dir/k.parquet",
        "gs://bucket/k",
        "abfss://c@acct.dfs.core.windows.net/dir/k",
        "abfs://c@Acct.blob.core.windows.net/dir/k",
        "abfss://ws@onelake.blob.fabric.microsoft.com/lh/k",
        "abfss://ws@wsid.z28.dfs.fabric.microsoft.com/lh/k",
        "abfss://ws@wsid.z28.blob.fabric.microsoft.com/lh/k",
        "az://c/k",
    ] {
        let url = parse_object_url(input).unwrap();
        let file = FileRef {
            store: url.store_id.clone(),
            path: url.key.clone(),
            size: 1,
            version: VersionToken::Modified(0),
            modified_micros: None,
        };
        let printed = file.display_path();
        let again = parse_object_url(&printed).unwrap();
        assert_eq!(again.store_id, url.store_id, "{input} -> {printed}");
        assert_eq!(again.key, url.key, "{input} -> {printed}");
    }
    // An Azure Storage id names the account's `dfs` host, whichever name the path used.
    let blob = parse_object_url("abfs://c@acct.blob.core.windows.net/k").unwrap();
    assert_eq!(
        blob.store_id.to_string(),
        "abfss://c@acct.dfs.core.windows.net"
    );
}

#[test]
fn transient_failures_are_retried_with_backoff() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let f = put(&s, "a", 100).await;
        s.fault.fail_next_gets(3, Some(Duration::from_secs(2)));
        let start = tokio::time::Instant::now();
        s.io.get_ranges(&f, &[0..10]).await.unwrap();
        assert!(
            start.elapsed() >= Duration::from_secs(6),
            "Retry-After honoured"
        );
        assert_eq!(count(&s.io.counters().retries), 3);
        s.fault.fail_next_gets(100, None);
        let e = s.io.get_ranges(&f, &[0..10]).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivObjectStoreRequestFailed);
        assert_eq!(count(&s.io.counters().retries), 3 + 5);
    });
}

#[test]
fn a_whole_object_is_read_up_to_a_limit_in_one_plain_get() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        put(&s, "a", 100).await;
        let (a, none) = (Path::from("a"), Path::from("none"));
        let expected = Bytes::from((0_u8..100).collect::<Vec<_>>());
        // An object of exactly the limit is still read.
        let got = s.io.get_object_up_to(&s.id, &a, 100).await.unwrap();
        assert_eq!(got, ObjectUpTo::Found(expected.clone()));
        let got = s.io.get_object_up_to(&s.id, &a, 99).await.unwrap();
        assert_eq!(got, ObjectUpTo::TooLarge(100));
        let got = s.io.get_object_up_to(&s.id, &none, 100).await.unwrap();
        assert_eq!(got, ObjectUpTo::Missing);
        // One request each, without a range and not a HEAD: any web server answers it.
        let log = s.fault.take_get_log();
        assert_eq!(log.len(), 3, "{log:?}");
        assert!(log.iter().all(|r| r.range.is_none() && !r.head), "{log:?}");
        assert_eq!(count(&s.io.counters().requests), 3);
        // Only the object that was read counts.
        assert_eq!(count(&s.io.counters().bytes_read), 100);
        assert_eq!(s.fault.stats().unscheduled, 0);

        s.fault.fail_next_gets(1, None);
        let got = s.io.get_object_up_to(&s.id, &a, 100).await.unwrap();
        assert_eq!(got, ObjectUpTo::Found(expected));
        assert_eq!(count(&s.io.counters().retries), 1);
        s.fault.fail_next_gets(100, None);
        let e = s.io.get_object_up_to(&s.id, &a, 100).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivObjectStoreRequestFailed);
    });
}

#[test]
fn timeouts_are_retried_then_fail() {
    rt().block_on(async {
        let config = IoConfig {
            request_timeout: Duration::from_millis(10),
            max_retries: 1,
            ..IoConfig::default()
        };
        let s = setup(config);
        let f = put(&s, "a", 100).await;
        s.fault.set_latency(Duration::from_millis(50));
        let e = s.io.get_ranges(&f, &[0..10]).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivObjectStoreRequestFailed);
        assert_eq!(count(&s.io.counters().retries), 1);
    });
}

#[test]
fn a_store_that_lists_whole_has_no_listing_timeout() {
    rt().block_on(async {
        let config = IoConfig {
            request_timeout: Duration::from_millis(10),
            max_retries: 0,
            ..IoConfig::default()
        };
        let s = setup(config);
        put(&s, "d/a", 1).await;
        s.fault.set_list_latency(Duration::from_millis(50));
        let dir = Path::from("d");
        let e = s.io.list(&s.id, &dir).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivObjectStoreRequestFailed);
        s.sched.register_whole_listing_store(
            s.id.clone(),
            Arc::clone(&s.fault) as Arc<dyn ObjectStore>,
        );
        assert_eq!(s.io.list(&s.id, &dir).await.unwrap().len(), 1);
    });
}

/// On an object store a directory is what lies under it, so only its own listing is asked for:
/// the parent may hold thousands of other tables. A file system is asked about the parent, the
/// only place an empty directory shows.
#[test]
fn an_object_store_directory_is_found_by_its_own_listing() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        put(&s, "t/a", 1).await;
        put(&s, "t2/a", 1).await;
        let bucket = StoreId::new("s3://b");
        s.sched
            .register_store(bucket.clone(), Arc::clone(&s.fault) as Arc<dyn ObjectStore>);
        for (id, level_lists) in [(&bucket, 0), (&s.id, 4)] {
            let before = s.fault.stats().level_lists;
            assert!(s.io.is_directory(id, &Path::from("t")).await.unwrap());
            assert!(!s.io.is_directory(id, &Path::from("no")).await.unwrap());
            let listed = s.io.list_directory(id, &Path::from("t")).await.unwrap();
            assert_eq!(listed.unwrap().len(), 1);
            let missing = s.io.list_directory(id, &Path::from("no")).await.unwrap();
            assert!(missing.is_none());
            assert_eq!(s.fault.stats().level_lists - before, level_lists, "{id}");
            let root = s.io.list_directory(id, &Path::from("")).await.unwrap();
            assert_eq!(root.unwrap().len(), 2);
        }
        // A failed listing is asked again, as any request is.
        s.fault.fail_next_lists(1);
        assert!(!s.io.is_directory(&bucket, &Path::from("no")).await.unwrap());
        assert_eq!(count(&s.io.counters().retries), 1);
    });
}

/// Azure Data Lake Storage Gen2 has real directories. An empty one lists nothing, and only the
/// listing of its parent names it; that is asked for only when the directory's own is empty.
#[test]
fn an_empty_azure_directory_is_found_in_its_parent() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        put(&s, "d/full/a", 1).await;
        s.fault.set_empty_directory(Path::from("d/empty"));
        s.fault.set_empty_directory(Path::from("top"));
        let azure = StoreId::new("abfss://c@a.dfs.core.windows.net");
        let bucket = StoreId::new("s3://b");
        for id in [&azure, &bucket] {
            s.sched
                .register_store(id.clone(), Arc::clone(&s.fault) as Arc<dyn ObjectStore>);
        }
        // Path, whether it is a directory on Azure, and the listings of its parent that takes.
        for (path, there, level_lists) in [
            ("d/full", true, 0),
            ("d/empty", true, 1),
            ("top", true, 1),
            ("d/no", false, 1),
        ] {
            let path = Path::from(path);
            let before = s.fault.stats().level_lists;
            assert_eq!(s.io.is_directory(&azure, &path).await.unwrap(), there);
            assert_eq!(s.fault.stats().level_lists - before, level_lists, "{path}");
            let listed = s.io.list_directory(&azure, &path).await.unwrap();
            assert_eq!(listed.is_some(), there, "{path}");
            assert_eq!(
                s.fault.stats().level_lists - before,
                2 * level_lists,
                "{path}"
            );
        }
        // Elsewhere the parent is never asked.
        let before = s.fault.stats().level_lists;
        let empty = Path::from("d/empty");
        assert!(!s.io.is_directory(&bucket, &empty).await.unwrap());
        assert!(
            s.io.list_directory(&bucket, &empty)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(s.fault.stats().level_lists, before);
    });
}

/// `dir/`, the empty object a console or Hadoop makes for a directory, reaches us as `dir`.
#[test]
fn directory_markers_are_not_listed_as_files() {
    let meta = |name: &str, size| ObjectMeta {
        location: Path::from(name),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size,
        e_tag: None,
        version: None,
    };
    let left = |listed: Vec<ObjectMeta>| -> Vec<String> {
        without_markers(&Path::from("t"), listed)
            .into_iter()
            .map(|m| m.location.to_string())
            .collect()
    };
    assert_eq!(left(vec![meta("t", 0)]), [""; 0]);
    let listed = vec![
        meta("t", 0),
        meta("t/empty", 0),
        meta("t/p=1", 0),
        meta("t/p=1/q=2", 0),
        meta("t/p=1/q=2/f", 3),
        // An object with data that is also a prefix is a file.
        meta("t/x", 1),
        meta("t/x/f", 1),
    ];
    assert_eq!(left(listed), ["t/empty", "t/p=1/q=2/f", "t/x", "t/x/f"]);
}

#[test]
fn a_slow_listing_still_fails_when_told_to() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        put(&s, "d/a", 1).await;
        put(&s, "d/b", 1).await;
        s.fault.set_list_latency(Duration::from_millis(1));
        s.fault.fail_next_lists(1);
        let dir = Path::from("d");
        let failed: Vec<_> = s.fault.list(Some(&dir)).collect().await;
        assert_eq!(failed.len(), 2);
        assert!(failed[0].is_ok());
        assert!(failed[1].is_err());
        let next: Vec<_> = s.fault.list(Some(&dir)).collect().await;
        assert!(next.iter().all(Result::is_ok));
        assert_eq!(next.len(), 2);
    });
}

#[test]
fn versions_are_checked_on_every_read() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let f = put(&s, "a", 100).await;
        assert!(matches!(f.version, VersionToken::ETag(_)));
        put(&s, "a", 100).await;
        let e = s.io.get_ranges(&f, &[0..10]).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivFileChangedDuringRead);
        assert!(e.to_string().contains("memory://t/a"));
        // Modification time instead of an ETag.
        let fresh = put(&s, "b", 100).await;
        let by_time = FileRef {
            version: VersionToken::Modified(fresh.modified_micros.unwrap()),
            ..fresh.clone()
        };
        s.io.get_ranges(&by_time, &[0..10]).await.unwrap();
        let old = FileRef {
            version: VersionToken::Modified(0),
            ..fresh.clone()
        };
        assert_eq!(
            s.io.get_ranges(&old, &[0..1])
                .await
                .unwrap_err()
                .error_class(),
            ErrorClass::KrishivFileChangedDuringRead
        );
        // Immutable files are not version-checked, but a size change is caught.
        let imm = FileRef {
            version: VersionToken::Immutable,
            size: 99,
            ..fresh.clone()
        };
        assert_eq!(
            s.io.get_ranges(&imm, &[0..1])
                .await
                .unwrap_err()
                .error_class(),
            ErrorClass::KrishivFileChangedDuringRead
        );
        let gone = FileRef {
            path: Path::from("nope"),
            ..fresh
        };
        assert_eq!(
            s.io.get_ranges(&gone, &[0..1])
                .await
                .unwrap_err()
                .error_class(),
            ErrorClass::FailedReadFileFileNotExist
        );
        let unknown = FileRef {
            store: StoreId::new("s3://other"),
            ..f
        };
        assert_eq!(
            s.io.get_ranges(&unknown, &[0..1])
                .await
                .unwrap_err()
                .error_class(),
            ErrorClass::InternalError
        );
    });
}

#[test]
fn fetch_runs_on_the_io_runtime_and_aborts_when_dropped() {
    let io_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let inner = Arc::new(InMemory::new());
    let fault = FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::with_runtime(IoConfig::default(), io_rt.handle().clone());
    let id = StoreId::new("memory://t");
    sched.register_store(id.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    let io = sched.context();
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    caller.block_on(async {
        let path = Path::from("x");
        inner.put(&path, vec![7_u8; 64].into()).await.unwrap();
        let f = FileRef::from_meta(id, &inner.head(&path).await.unwrap());
        let got = io.fetch(f.clone(), vec![0..8]).await.unwrap();
        assert_eq!(got[0].len(), 8);
        fault.set_latency(Duration::from_secs(60));
        let pending = io.fetch(f, vec![0..8]);
        drop(pending);
    });
    assert!(format!("{sched:?}").contains("IoScheduler"));
}

/// A read that finished while the caller was busy reports its own duration,
/// not the time it then waited to be awaited.
#[test]
fn fetch_timed_measures_the_read_not_the_wait_to_use_it() {
    // One paused runtime for the read and the caller: the durations are
    // virtual, so a loaded host cannot stretch them.
    let io_rt = rt();
    let inner = Arc::new(InMemory::new());
    let fault = FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::with_runtime(IoConfig::default(), io_rt.handle().clone());
    let id = StoreId::new("memory://t");
    sched.register_store(id.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    let io = sched.context();
    io_rt.block_on(async {
        let path = Path::from("x");
        inner.put(&path, vec![7_u8; 64].into()).await.unwrap();
        let f = FileRef::from_meta(id, &inner.head(&path).await.unwrap());
        fault.set_latency(Duration::from_millis(100));
        let pending = io.fetch_timed(f, vec![0..8]);
        // The read runs on the I/O runtime while the caller does other work.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (bytes, took) = pending.await.unwrap();
        assert_eq!(bytes[0].len(), 8);
        assert!(took >= Duration::from_millis(100), "{took:?}");
        assert!(
            took < Duration::from_millis(400),
            "the 500 ms the result sat unused must not count: {took:?}"
        );
    });
}

#[test]
fn uploads_pick_put_or_multipart_and_abort() {
    rt().block_on(async {
        let config = IoConfig {
            multipart_part_bytes: 1,
            ..IoConfig::default()
        };
        let s = setup(config);
        // Small: one PUT.
        let mut u = s.io.upload(&s.id, Path::from("small")).unwrap();
        u.write(Bytes::from_static(b"hello")).await.unwrap();
        assert_eq!(u.written(), 5);
        assert!(!u.is_full());
        assert_eq!(u.finish().await.unwrap(), 5);
        assert_eq!(s.fault.stats().puts, 1);
        let small = s.inner.get(&Path::from("small")).await.unwrap();
        assert_eq!(small.bytes().await.unwrap(), "hello");
        // Large: parts of at least 5 MiB, then completion.
        let mut u = s.io.upload(&s.id, Path::from("large")).unwrap();
        assert_eq!(u.part_size(), upload::MIN_PART_BYTES);
        for _ in 0..13 {
            u.write(Bytes::from(vec![1_u8; 1 << 20])).await.unwrap();
        }
        assert_eq!(u.buffered(), 3 << 20);
        u.wait_capacity().await.unwrap();
        assert!(format!("{u:?}").contains("large"));
        assert_eq!(u.finish().await.unwrap(), 13 << 20);
        let st = s.fault.stats();
        assert_eq!((st.uploads_started, st.uploads_completed), (1, 1));
        let len = s.inner.head(&Path::from("large")).await.unwrap().size;
        assert_eq!(len, 13 << 20);
        // Explicit abort and drop both abort.
        let mut u = s.io.upload(&s.id, Path::from("aborted")).unwrap();
        u.write(Bytes::from(vec![1_u8; 6 << 20])).await.unwrap();
        u.abort().await;
        let mut u = s.io.upload(&s.id, Path::from("dropped")).unwrap();
        u.write(Bytes::from(vec![1_u8; 6 << 20])).await.unwrap();
        drop(u);
        tokio::task::yield_now().await;
        let st = s.fault.stats();
        assert_eq!(st.uploads_aborted, 2);
        assert_eq!(count(&s.io.counters().uploads_aborted), 2);
        assert_eq!(count(&s.sched.totals().uploads_aborted), 2);
        assert_eq!(count(&s.sched.totals().uploads_completed), 1);
        assert!(s.inner.head(&Path::from("aborted")).await.is_err());
        // A failed part fails the upload and aborts it.
        let mut u = s.io.upload(&s.id, Path::from("failed")).unwrap();
        s.fault.fail_next_puts(1);
        let r = async {
            u.write(Bytes::from(vec![1_u8; 6 << 20])).await?;
            u.finish().await
        }
        .await;
        assert_eq!(r.unwrap_err().error_class(), ErrorClass::TaskWriteFailed);
        // A transient PUT is retried.
        s.fault.fail_next_puts(1);
        let mut u = s.io.upload(&s.id, Path::from("retried")).unwrap();
        u.write(Bytes::from_static(b"x")).await.unwrap();
        u.finish().await.unwrap();
        s.io.delete(&s.id, &Path::from("retried")).await.unwrap();
        s.io.delete(&s.id, &Path::from("never-existed"))
            .await
            .unwrap();
        assert!(s.inner.head(&Path::from("retried")).await.is_err());
        assert!(s.io.upload(&StoreId::new("x://"), Path::from("p")).is_err());
        assert_eq!(s.fault.stats().unscheduled, 0);
    });
}

#[test]
fn upload_parts_stay_held_until_acknowledged_and_share_the_request_cap() {
    let run = |cap: usize| {
        rt().block_on(async {
            let s = setup(IoConfig {
                max_concurrent_requests: cap,
                multipart_part_bytes: 1,
                ..IoConfig::default()
            });
            s.fault.set_latency(Duration::from_millis(100));
            let mut u = s.io.upload(&s.id, Path::from("held")).unwrap();
            u.write(Bytes::from(vec![1_u8; 11 << 20])).await.unwrap();
            // Two 5 MiB parts sent, 1 MiB buffered: all of it still in memory.
            assert_eq!(u.in_flight_bytes(), 10 << 20);
            assert_eq!(u.held_bytes(), 11 << 20);
            let start = tokio::time::Instant::now();
            u.wait_idle().await.unwrap();
            let took = start.elapsed();
            assert_eq!((u.in_flight_bytes(), u.held_bytes()), (0, 1 << 20));
            assert_eq!(u.finish().await.unwrap(), 11 << 20);
            took
        })
    };
    // With one request in flight per store, the two parts run one after
    // the other; with more, together.
    assert!(run(1) >= Duration::from_millis(200));
    assert!(run(4) < Duration::from_millis(200));
}

#[derive(Debug)]
struct Meta(usize, crate::format::MetadataNeeds);

impl crate::format::FileMetadata for Meta {
    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::new(arrow_schema::Schema::empty())
    }
    fn statistics(&self) -> crate::stats::FileStatistics {
        crate::stats::FileStatistics::unknown()
    }
    fn heap_size(&self) -> usize {
        self.0
    }
    fn needs(&self) -> crate::format::MetadataNeeds {
        self.1
    }
}

#[test]
fn the_metadata_cache_is_a_byte_bounded_lru() {
    let f = |p: &str| FileRef {
        store: StoreId::new("s"),
        path: Path::from(p),
        size: 1,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    let none = crate::format::MetadataNeeds::default();
    let pages = crate::format::MetadataNeeds {
        page_index: true,
        bloom: false,
    };
    let c = MetadataCache::new(100);
    assert!(c.is_empty());
    c.insert(CacheKey::new("m", &f("a"), None), Arc::new(Meta(40, none)));
    c.insert(CacheKey::new("m", &f("b"), None), Arc::new(Meta(40, pages)));
    assert!(c.get(&CacheKey::new("m", &f("a"), None), none).is_ok());
    // "a" is now more recent than "b": "b" is evicted.
    c.insert(CacheKey::new("m", &f("c"), None), Arc::new(Meta(40, none)));
    assert!(c.get(&CacheKey::new("m", &f("b"), None), none).is_err());
    assert_eq!((c.len(), c.bytes()), (2, 80));
    // Needs not covered: reported with what was loaded.
    assert!(matches!(
        c.get(&CacheKey::new("m", &f("a"), None), pages),
        Err(Some(n)) if n == none
    ));
    // Another key fingerprint or format never hits.
    assert!(
        c.get(&CacheKey::new("m", &f("a"), Some([1; 16])), none)
            .is_err()
    );
    assert!(c.get(&CacheKey::new("x", &f("a"), None), none).is_err());
    // Too large to cache; replacing an entry.
    c.insert(CacheKey::new("m", &f("d"), None), Arc::new(Meta(101, none)));
    c.insert(CacheKey::new("m", &f("a"), None), Arc::new(Meta(10, none)));
    assert_eq!(c.bytes(), 50);
    c.invalidate_path(&StoreId::new("s"), &Path::from("a"));
    assert_eq!(c.len(), 1);
    assert!(format!("{c:?}").contains("entries"));
    assert!(format!("{:?}", CacheKey::new("m", &f("a"), Some([9; 16]))).contains("keyed: true"));
    c.clear();
    assert!(c.is_empty());
}

#[test]
fn identities_print_without_credentials() {
    let id = StoreId::new("s3://user:pa55word@bucket");
    assert!(!id.to_string().contains("pa55word"));
    assert!(!format!("{id:?}").contains("pa55word"));
    let f = FileRef {
        store: id,
        path: Path::from("a/b"),
        size: 1,
        version: VersionToken::ETag(Arc::from("e1")),
        modified_micros: None,
    };
    assert!(f.display_path().ends_with("@bucket/a/b"));
    assert_eq!(f.version.to_string(), "ETag e1");
    assert_eq!(VersionToken::Modified(5).to_string(), "modified at 5 us");
    assert_eq!(VersionToken::Immutable.to_string(), "immutable");
    let r = ByteRange::new(10, 20);
    assert!(r.owns(&(0..30)) && !r.owns(&(0..10)) && r.owns(&(19..20)));
    assert_eq!(
        (ByteRange::whole(5).len(), ByteRange::new(5, 5).is_empty()),
        (5, true)
    );
}

#[test]
fn config_keys_and_backoff() {
    let (c, _) = Config::from_pairs([
        ("krishiv.io.maxConcurrentRequests", "8"),
        ("krishiv.io.coalesceBytes", "4k"),
        ("krishiv.io.maxRequestBytes", "2m"),
        ("krishiv.io.footerReadBytes", "16k"),
        ("krishiv.io.metadataCacheBytes", "1m"),
        ("krishiv.io.multipartPartBytes", "16m"),
        ("krishiv.io.maxRetries", "2"),
        ("krishiv.io.requestTimeout", "5s"),
    ])
    .unwrap();
    let cfg = IoConfig::from_config(&c);
    assert_eq!(cfg.max_concurrent_requests, 8);
    assert_eq!(
        (cfg.coalesce_bytes, cfg.max_request_bytes),
        (4 << 10, 2 << 20)
    );
    assert_eq!(
        (cfg.footer_read_bytes, cfg.metadata_cache_bytes),
        (16 << 10, 1 << 20)
    );
    assert_eq!((cfg.multipart_part_bytes, cfg.max_retries), (16 << 20, 2));
    assert_eq!(cfg.request_timeout, Duration::from_secs(5));
    let s = IoScheduler::new(cfg);
    for attempt in 0..20 {
        assert!(s.backoff(attempt, None) <= Duration::from_secs(10));
    }
    assert!(s.backoff(0, Some(Duration::from_secs(3))) >= Duration::from_secs(3));
    assert!(s.backoff(0, Some(Duration::from_secs(9999))) <= Duration::from_secs(300));
    assert_eq!(s.config().max_retries, 2);
    assert!(s.cache().is_empty());
}

#[test]
fn io_errors_are_classified() {
    let f = FileRef {
        store: StoreId::new("s"),
        path: Path::from("p"),
        size: 1,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    let timeout = object_store::Error::Generic {
        store: "x",
        source: Box::new(std::io::Error::new(std::io::ErrorKind::TimedOut, "t")),
    };
    assert!(matches!(classify(&timeout, &f), Attempt::Retry(None)));
    let other = object_store::Error::Generic {
        store: "x",
        source: Box::new(std::io::Error::other("boom")),
    };
    assert!(matches!(classify(&other, &f), Attempt::Fail(_)));
    let unsupported = object_store::Error::NotImplemented {
        operation: "o".into(),
        implementer: "i".into(),
    };
    assert!(matches!(classify(&unsupported, &f), Attempt::Fail(_)));
    let t = TransientError {
        retry_after: Some(Duration::from_secs(1)),
    };
    assert!(t.to_string().contains("retry after"));
}

#[test]
fn the_fault_store_delegates_and_flags_unscheduled_requests() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let p = Path::from("d/x");
        s.fault.put(&p, vec![1_u8; 4].into()).await.unwrap();
        assert_eq!(s.fault.get_ranges(&p, &[0..2]).await.unwrap()[0].len(), 2);
        assert_eq!(s.fault.list(None).count().await, 1);
        assert!(s.fault.list_with_delimiter(None).await.is_ok());
        s.fault.copy(&p, &Path::from("d/y")).await.unwrap();
        assert_eq!(s.fault.stats().unscheduled, 3);
        assert!(s.fault.to_string().starts_with("FaultStore"));
        assert!(format!("{:?}", s.fault).starts_with("FaultStore"));
        let mut mp = s.fault.put_multipart(&Path::from("d/z")).await.unwrap();
        mp.put_part(vec![0_u8; 3].into()).await.unwrap();
        mp.complete().await.unwrap();
        assert!(format!("{:?}", s.io).contains("IoContext"));
        let _ = s.io.config();
        let _ = s.io.scheduler();
        let resolved =
            s.io.secrets()
                .resolve(s.io.principal(), "a", "b")
                .now_or_never();
        assert!(resolved.is_some_and(|r| r.is_err()));
    });
}

/// Two executions of one analyzed frame overlap: the newer one is charged while it lives, the
/// older one again when it ends, and the session pool only when both have.
#[test]
fn overlapping_bound_queries_hand_back_to_the_earlier_one() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    let root = TreePool::new(&MemoryConfig::default());
    let session = root.child("session", None);
    let s = setup(IoConfig::default());
    let io = s.io.with_memory(Arc::clone(&session));
    let (a, b) = (session.child("a", None), session.child("b", None));
    let bound_a = io.bind_query_memory(Arc::clone(&a));
    let bound_b = io.bind_query_memory(Arc::clone(&b));
    assert!(Arc::ptr_eq(&io.memory_pool().unwrap(), &b));
    drop(bound_b);
    assert!(
        Arc::ptr_eq(&io.memory_pool().unwrap(), &a),
        "the earlier query is charged again"
    );
    drop(bound_a);
    assert!(Arc::ptr_eq(&io.memory_pool().unwrap(), &session));
}

#[test]
fn a_bound_query_pool_charges_every_clone_until_it_ends() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    rt().block_on(async {
        let root = TreePool::new(&MemoryConfig::default());
        let session = root.child("session", None);
        let s = setup(IoConfig::default());
        let io = s.io.clone().with_memory(Arc::clone(&session));
        // A clone taken during planning (a file table) shares the binding.
        let planned = io.clone();
        let f = put(&s, "b", 200_000).await;
        let tail = planned.get_tail(&f, 0).await.unwrap();
        assert!(
            session.reserved() >= 64 << 10,
            "planning reads charge the session"
        );
        let query = session.child("q", None);
        let bound = io.bind_query_memory(Arc::clone(&query));
        assert!(
            Arc::ptr_eq(&planned.memory_pool().unwrap(), &query),
            "the clone charges the query"
        );
        let held = planned.get_ranges_held(&f, &[0..1000]).await.unwrap();
        assert!(
            query.reserved() >= 1000,
            "the query's reads charge the query"
        );
        drop(tail);
        assert_eq!(
            session.reserved(),
            query.reserved(),
            "the earlier read went back"
        );
        drop(held);
        assert_eq!(query.reserved(), 0);
        drop(bound);
        // The query is over: a clone kept past it charges the session again and holds no
        // consumer of the query's pool.
        assert!(Arc::ptr_eq(&planned.memory_pool().unwrap(), &session));
        assert!(
            !query.snapshot().entries.iter().any(|e| e.is_consumer),
            "no consumer left in the query pool"
        );
        let tail = planned.get_tail(&f, 0).await.unwrap();
        assert!(session.reserved() >= 64 << 10);
        assert_eq!(query.reserved(), 0);
        drop(tail);
        // `without_memory` and `with_memory` leave their clone's binding alone.
        let other = root.child("other", None);
        let apart = planned.clone().without_memory();
        assert!(apart.memory_pool().is_none());
        let moved = planned.clone().with_memory(Arc::clone(&other));
        assert!(Arc::ptr_eq(&moved.memory_pool().unwrap(), &other));
        assert!(Arc::ptr_eq(&planned.memory_pool().unwrap(), &session));
        assert_eq!(root.reserved(), 0);
    });
}

#[test]
fn the_first_attached_pool_is_the_runtime_memory() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    let s = setup(IoConfig::default());
    assert!(s.io.runtime_memory().is_none());
    let first: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let second: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    s.io.scheduler().attach_memory(&first);
    s.io.scheduler().attach_memory(&second);
    assert!(Arc::ptr_eq(s.io.runtime_memory().unwrap(), &first));
}

#[test]
fn a_context_without_memory_reserves_nothing_from_the_query() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    rt().block_on(async {
        let root = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", None);
        let s = setup(IoConfig::default());
        let io = s.io.clone().with_memory(Arc::clone(&query));
        let detached = io.clone().without_memory();
        assert!(detached.memory_pool().is_none());
        assert!(
            io.memory_pool().is_some(),
            "the original keeps its consumer"
        );
        let f = put(&s, "m", 200_000).await;
        let tail = detached.get_tail(&f, 0).await.unwrap();
        assert_eq!(
            query.reserved(),
            0,
            "the held tail is not charged to the query"
        );
        assert_eq!(
            query.peak_reserved(),
            0,
            "the read never reserved from the query, not even for a moment"
        );
        drop(tail);
    });
}

#[test]
fn metadata_reads_and_the_cache_are_reserved() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    rt().block_on(async {
        let root = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", None);
        let s = setup(IoConfig::default());
        let io = s.io.clone().with_memory(Arc::clone(&query));
        let f = put(&s, "m", 200_000).await;
        let tail = io.get_tail(&f, 0).await.unwrap();
        assert!(query.reserved() >= 64 << 10, "tail bytes are reserved");
        drop(tail);
        let held = io
            .get_ranges_held(&f, &[0..1000, 5000..6000])
            .await
            .unwrap();
        assert_eq!(held.len(), 2);
        assert!(query.reserved() >= 2000);
        drop(held);
        assert_eq!(query.reserved(), 0);
        // A tiny pool refuses the tail read with a memory error.
        let tiny = TreePool::new(&MemoryConfig {
            limit: Some(1 << 10),
            ..MemoryConfig::default()
        });
        let e =
            s.io.clone()
                .with_memory(tiny.child("q", None))
                .get_tail(&f, 0)
                .await
                .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    });
    // The cache holds memory in its own pool and caches only what it grants.
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(64 << 20),
        ..MemoryConfig::default()
    });
    let pool: Arc<dyn MemoryPool> = pool;
    let f = |p: &str| FileRef {
        store: StoreId::new("s"),
        path: Path::from(p),
        size: 1,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    let none = crate::format::MetadataNeeds::default();
    let c = MetadataCache::new(10 << 20);
    c.insert(
        CacheKey::new("m", &f("old"), None),
        Arc::new(Meta(10, none)),
    );
    c.attach_pool(&pool);
    assert!(
        c.is_empty(),
        "attaching starts from an empty, accounted cache"
    );
    c.insert(
        CacheKey::new("m", &f("a"), None),
        Arc::new(Meta(3 << 20, none)),
    );
    assert!(pool.reserved() >= 3 << 20);
    c.insert(
        CacheKey::new("m", &f("b"), None),
        Arc::new(Meta(3 << 20, none)),
    );
    c.invalidate_path(&StoreId::new("s"), &Path::from("a"));
    assert_eq!(c.bytes(), 3 << 20);
    c.clear();
    assert_eq!(pool.reserved(), 0);
    // A pool that cannot grant the bytes: the entry is not cached.
    let small: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(1 << 20),
        ..MemoryConfig::default()
    });
    let c = MetadataCache::new(10 << 20);
    c.attach_pool(&small);
    c.insert(
        CacheKey::new("m", &f("x"), None),
        Arc::new(Meta(2 << 20, none)),
    );
    assert!(c.is_empty());
    let s = setup(IoConfig::default());
    s.sched.attach_memory(&pool);
}

#[test]
fn secrets_are_resolved_once_per_context() {
    use std::sync::atomic::AtomicUsize;

    use futures::future::BoxFuture;
    use krishiv_common::secret::SecretString;

    #[derive(Debug, Default)]
    struct Counting(AtomicUsize);
    impl SecretResolver for Counting {
        fn resolve<'a>(
            &'a self,
            _p: &'a krishiv_common::Principal,
            _s: &'a str,
            key: &'a str,
        ) -> BoxFuture<'a, Result<SecretString>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move { Ok(SecretString::new(format!("v-{key}"))) })
        }
    }
    let counting = Arc::new(Counting::default());
    let s = setup(IoConfig::default());
    let io =
        s.io.clone()
            .with_secrets(Arc::clone(&counting) as Arc<dyn SecretResolver>)
            .with_principal(Arc::new(krishiv_common::Principal::local_user()));
    rt().block_on(async {
        for _ in 0..3 {
            assert_eq!(
                io.secrets()
                    .resolve(io.principal(), "sc", "k")
                    .await
                    .unwrap()
                    .expose_secret(),
                "v-k"
            );
        }
        io.secrets()
            .resolve(io.principal(), "sc", "other")
            .await
            .unwrap();
        // Another principal never gets a value cached for the first.
        let other = krishiv_common::Principal::new("other", krishiv_common::PrincipalKind::User);
        io.secrets().resolve(&other, "sc", "k").await.unwrap();
        // A context nobody told who it acts for resolves nothing and never asks the resolver.
        let unset =
            s.io.with_secrets(Arc::clone(&counting) as Arc<dyn SecretResolver>);
        assert!(unset.principal().is_unset());
        let e = unset
            .secrets()
            .resolve(unset.principal(), "sc", "k")
            .await
            .unwrap_err();
        assert_eq!(
            e.error_class(),
            krishiv_common::error::ErrorClass::KrishivInsufficientPermissions
        );
    });
    assert_eq!(counting.0.load(Ordering::Relaxed), 3);
}

#[test]
fn a_dropped_upload_aborts_only_after_its_parts_settle() {
    rt().block_on(async {
        let s = setup(IoConfig {
            multipart_part_bytes: 1,
            ..IoConfig::default()
        });
        s.fault.set_latency(Duration::from_millis(100));
        for explicit in [false, true] {
            let mut u =
                s.io.upload(&s.id, Path::from(format!("race{explicit}")))
                    .unwrap();
            u.write(Bytes::from(vec![1_u8; 11 << 20])).await.unwrap();
            assert_eq!(u.in_flight_bytes(), 10 << 20);
            if explicit {
                u.abort().await;
            } else {
                drop(u);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let st = s.fault.stats();
        assert_eq!(st.uploads_aborted, 2);
        assert_eq!(
            st.parts_after_abort, 0,
            "a part landed after its upload was aborted"
        );
    });
}

/// A coalesced read's gap bytes are reserved while it is in flight, and
/// only the ranges' bytes stay reserved (and held) afterwards.
#[test]
fn reservations_cover_the_whole_coalesced_read() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let f = put(&s, "a", 200_000).await;
        let root = TreePool::new(&MemoryConfig {
            limit: None,
            quantum: 1,
            ..MemoryConfig::default()
        });
        let pool: Arc<dyn MemoryPool> = root.child("q", None);
        let io = s.io.clone().with_memory(Arc::clone(&pool));
        // A 30 KB gap (within the local 64 KiB floor): one request.
        let ranges = [0..10_000, 40_000..50_000];
        assert_eq!(io.request_bytes(&f, &ranges), 50_000);
        let held = io.get_ranges_held(&f, &ranges).await.unwrap();
        assert_eq!(s.fault.stats().gets, 1);
        assert!(pool.peak_reserved() >= 50_000, "{}", pool.peak_reserved());
        assert_eq!(pool.reserved(), 20_000);
        // The ranges were copied out of the request: nothing keeps the gap.
        assert_eq!(held[0].len() + held[1].len(), 20_000);
        drop(held);
        assert_eq!(pool.reserved(), 0);
    });
}

#[test]
fn the_block_cache_settings_come_from_the_config() {
    let off = IoConfig::from_config(&Config::new());
    assert!(off.block_cache.is_none());
    let (c, _) = Config::from_pairs([
        ("krishiv.io.cache.enabled", "true"),
        ("krishiv.io.cache.path", "/cache/krishiv"),
        ("krishiv.io.cache.diskBytes", "2g"),
        ("krishiv.io.cache.memoryBytes", "8m"),
        ("krishiv.io.cache.blockBytes", "256k"),
    ])
    .unwrap();
    let on = IoConfig::from_config(&c).block_cache.unwrap();
    assert_eq!(on.dir, std::path::PathBuf::from("/cache/krishiv"));
    assert_eq!(on.disk_bytes, 2 << 30);
    assert_eq!(on.memory_bytes, 8 << 20);
    assert_eq!(on.block_bytes, 256 << 10);
}

#[test]
fn the_block_cache_directory_defaults_to_a_per_user_temp_directory() {
    let (c, _) = Config::from_pairs([("krishiv.io.cache.enabled", "true")]).unwrap();
    let dir = IoConfig::from_config(&c).block_cache.unwrap().dir;
    let name = dir.file_name().unwrap().to_string_lossy().into_owned();
    assert!(name.starts_with("krishiv-block-cache-"), "{name}");
    assert_eq!(dir.parent().unwrap(), std::env::temp_dir());
}

#[test]
fn if_unmodified_since_allows_the_rest_of_the_microsecond_or_of_a_whole_second() {
    use super::unmodified_since_limit;
    let ns = |d: Option<chrono::DateTime<chrono::Utc>>| d.unwrap().timestamp_nanos_opt().unwrap();
    assert_eq!(ns(unmodified_since_limit(1_500_001)), 1_500_001_999);
    // A whole-second token is an HTTP date: the store may hold a later fraction of that second.
    assert_eq!(ns(unmodified_since_limit(2_000_000)), 3_000_000_000);
    assert!(unmodified_since_limit(i64::MAX).is_none());
}

/// Metadata too large to cache is served to later readers while one still holds it, so a scan of
/// one large file decodes its footer once rather than once per split (SF1000 `lineitem`, kB1
/// 2026-11-05); once nobody holds it, or after an invalidation, it is read again.
#[test]
fn metadata_too_large_to_cache_is_shared_while_held() {
    let f = |p: &str| FileRef {
        store: StoreId::new("s"),
        path: Path::from(p),
        size: 1,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    let none = crate::format::MetadataNeeds::default();
    let pages = crate::format::MetadataNeeds {
        page_index: true,
        bloom: false,
    };
    let c = MetadataCache::new(100);
    let key = CacheKey::new("m", &f("big"), None);
    let big: Arc<dyn crate::format::FileMetadata> = Arc::new(Meta(1_000, none));
    c.insert(key.clone(), Arc::clone(&big));
    // Not cached: no entry and no bytes.
    assert_eq!((c.len(), c.bytes()), (0, 0));
    // Held by a reader: served, the same decoded metadata.
    let got = c.get(&key, none).unwrap();
    assert!(Arc::ptr_eq(&got, &big));
    // Needs it was not loaded with: reported as for a cached entry.
    assert!(matches!(c.get(&key, pages), Err(Some(n)) if n == none));
    drop(got);
    // An invalidation drops it even while held.
    c.invalidate_path(&StoreId::new("s"), &Path::from("big"));
    assert!(matches!(c.get(&key, none), Err(None)));
    c.insert(key.clone(), Arc::clone(&big));
    assert!(c.get(&key, none).is_ok());
    c.clear();
    assert!(matches!(c.get(&key, none), Err(None)));
    // Nobody holds it: read again.
    c.insert(key.clone(), Arc::clone(&big));
    drop(big);
    assert!(matches!(c.get(&key, none), Err(None)));
}

/// Review of the held entries (2026-11-05): a cached entry loaded with fewer needs does not mask
/// a held one with more; a refused pool holds; a disabled cache holds nothing; a read from an
/// older generation is not held; a held entry that later fits is cached.
#[test]
fn held_metadata_edges() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

    let f = |p: &str| FileRef {
        store: StoreId::new("s"),
        path: Path::from(p),
        size: 1,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    let none = crate::format::MetadataNeeds::default();
    let pages = crate::format::MetadataNeeds {
        page_index: true,
        bloom: false,
    };
    let key = CacheKey::new("m", &f("k"), None);
    // The footer fits; with its page index it does not.
    let c = MetadataCache::new(100);
    c.insert(key.clone(), Arc::new(Meta(50, none)));
    let full: Arc<dyn crate::format::FileMetadata> = Arc::new(Meta(500, pages));
    c.insert(key.clone(), Arc::clone(&full));
    assert!(Arc::ptr_eq(&c.get(&key, pages).unwrap(), &full));
    assert!(Arc::ptr_eq(&c.get(&key, none).unwrap(), &full));
    // A held entry that lacks needs reports what it was loaded with.
    let c = MetadataCache::new(100);
    let footer: Arc<dyn crate::format::FileMetadata> = Arc::new(Meta(500, none));
    c.insert(key.clone(), Arc::clone(&footer));
    assert!(matches!(c.get(&key, pages), Err(Some(n)) if n == none));
    // Later fitting metadata is cached and the held reference dropped.
    c.insert(key.clone(), Arc::new(Meta(10, pages)));
    assert_eq!(c.len(), 1);
    drop(footer);
    assert!(c.get(&key, pages).is_ok());
    // Limit 0: disabled, nothing held.
    let c = MetadataCache::new(0);
    let big: Arc<dyn crate::format::FileMetadata> = Arc::new(Meta(500, none));
    c.insert(key.clone(), Arc::clone(&big));
    assert!(matches!(c.get(&key, none), Err(None)));
    // A read begun before an invalidation is not held.
    let c = MetadataCache::new(100);
    let generation = c.generation();
    c.clear();
    c.insert_read_in(generation, key.clone(), Arc::clone(&big));
    assert!(matches!(c.get(&key, none), Err(None)));
    // The cache's pool refuses the bytes: held, not cached.
    let small: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(1 << 20),
        ..MemoryConfig::default()
    });
    let c = MetadataCache::new(10 << 20);
    c.attach_pool(&small);
    let refused: Arc<dyn crate::format::FileMetadata> = Arc::new(Meta(2 << 20, none));
    c.insert(key.clone(), Arc::clone(&refused));
    assert!(c.is_empty());
    assert!(Arc::ptr_eq(&c.get(&key, none).unwrap(), &refused));
}

#[test]
fn read_latency_counts_every_read_attempt_to_a_remote_store_only() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let local = put(&s, "a", 1_000).await;
        s.io.get_ranges(&local, &[0..10]).await.unwrap();
        let none: u64 = s.sched.totals().read_latency.counts().iter().sum();
        assert_eq!(none, 0, "a memory:// store is not remote");
        let remote_id = StoreId::new("s3://lat");
        s.sched.register_store(
            remote_id.clone(),
            Arc::clone(&s.fault) as Arc<dyn ObjectStore>,
        );
        let remote = FileRef::from_meta(remote_id, &s.inner.head(&Path::from("a")).await.unwrap());
        s.io.get_ranges(&remote, &[0..10]).await.unwrap();
        s.fault.fail_next_gets(1, None);
        s.io.get_ranges(&remote, &[20..30]).await.unwrap();
        // Three attempts: one read, then a failed one and its retry.
        let total: u64 = s.sched.totals().read_latency.counts().iter().sum();
        let own: u64 = s.io.counters().read_latency.counts().iter().sum();
        assert_eq!((total, own), (3, 3));
    });
}

#[cfg(unix)]
#[test]
fn list_from_is_recursive_sorted_and_strictly_after_the_offset() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("t/_delta_log");
        std::fs::create_dir_all(root.join("_sidecars/deep")).unwrap();
        // Written out of order so the store's walk order is not the answer.
        for name in [
            "00000000000000000002.json",
            "_sidecars/deep/a.parquet",
            "00000000000000000000.json",
            "00000000000000000001.json",
            "00000000000000000001.checkpoint.parquet",
            "_last_checkpoint",
        ] {
            std::fs::write(root.join(name), b"x").unwrap();
        }
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("file");
        sched.register_whole_listing_store(
            id.clone(),
            Arc::new(local_listing::SettledLocalFileSystem::new()) as Arc<dyn ObjectStore>,
        );
        let io = sched.context();
        let dir = Path::from_absolute_path(&root).unwrap();
        let names = |listed: Held<Vec<ObjectMeta>>| -> Vec<String> {
            listed
                .iter()
                .map(|m| {
                    m.location
                        .as_ref()
                        .strip_prefix(&format!("{dir}/"))
                        .unwrap()
                        .to_owned()
                })
                .collect()
        };
        let offset = Path::parse(format!("{dir}/00000000000000000000.json")).unwrap();
        let got = names(io.list_from(&id, &dir, &offset).await.unwrap());
        assert_eq!(
            got,
            [
                "00000000000000000001.checkpoint.parquet",
                "00000000000000000001.json",
                "00000000000000000002.json",
                "_last_checkpoint",
                "_sidecars/deep/a.parquet",
            ]
        );
        // An offset past everything lists nothing; an offset before everything lists all.
        let last = Path::parse(format!("{dir}/_sidecars/deep/a.parquet")).unwrap();
        assert!(io.list_from(&id, &dir, &last).await.unwrap().is_empty());
        let all = names(io.list_from(&id, &dir, &dir).await.unwrap());
        assert_eq!(all.len(), 6);
        assert!(all.windows(2).all(|w| w[0] < w[1]));
        // A missing directory is an empty listing.
        let missing = Path::parse(format!("{dir}/nope")).unwrap();
        assert!(
            io.list_from(&id, &missing, &missing)
                .await
                .unwrap()
                .is_empty()
        );
    });
}

/// A wrapper error with a text and a source, as reqwest and hyper-util chain theirs.
#[derive(Debug)]
struct Wrapped(&'static str, Box<dyn std::error::Error + Send + Sync>);

impl fmt::Display for Wrapped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Wrapped {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.1.as_ref())
    }
}

fn generic(source: Wrapped) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: Box::new(source),
    }
}

#[test]
fn a_store_failure_names_the_io_cause_its_text_leaves_out() {
    let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
    let e = generic(Wrapped(
        "error sending request",
        Box::new(Wrapped("tcp connect error", Box::new(refused))),
    ));
    let reason = store_reason(&e);
    assert!(reason.contains("error sending request"), "{reason}");
    assert!(reason.ends_with("(cause: connection refused)"), "{reason}");
}

#[test]
fn a_store_failure_names_an_egress_refusal_of_the_resolver() {
    let refusal = || krishiv_store::egress::EgressRefusal::NoAllowedAddress;
    let want = "(cause: the egress policy refused the store host (no allowed address))";
    // The resolver's error is the dns error's source; an adapter may also carry it in an I/O error.
    let direct = generic(Wrapped("dns error", Box::new(refusal())));
    let in_io = generic(Wrapped(
        "dns error",
        Box::new(std::io::Error::other(refusal())),
    ));
    for e in [direct, in_io] {
        let reason = store_reason(&e);
        assert!(reason.ends_with(want), "{reason}");
    }
}

#[test]
fn a_store_failure_never_adds_an_io_cause_that_shows_a_url() {
    // A URL's query may be presigned: such a cause is not added.
    let io = std::io::Error::other("https://bucket.s3.amazonaws.com/k?X-Amz-Signature=abc");
    let e = generic(Wrapped("error sending request", Box::new(io)));
    let reason = store_reason(&e);
    assert!(!reason.contains("X-Amz-Signature"), "{reason}");
    assert!(!reason.contains("cause:"), "{reason}");
}

#[test]
fn a_store_failure_names_a_failed_lookup() {
    // std's lookup failure is an I/O error with a message of its own.
    let io =
        std::io::Error::other("failed to lookup address information: Name or service not known");
    let e = generic(Wrapped(
        "error sending request",
        Box::new(Wrapped("dns error", Box::new(io))),
    ));
    let reason = store_reason(&e);
    assert!(
        reason
            .ends_with("(cause: failed to lookup address information: Name or service not known)"),
        "{reason}"
    );
}

#[test]
fn a_store_failure_whose_text_shows_the_cause_is_not_repeated() {
    let e = generic(Wrapped(
        "connection refused",
        Box::new(std::io::Error::from(std::io::ErrorKind::ConnectionRefused)),
    ));
    assert_eq!(store_reason(&e), "Generic S3 error: connection refused");
}

#[test]
fn a_refused_request_tells_the_client_only_that_access_was_denied() {
    let file = FileRef {
        store: StoreId::new("s3://bucket"),
        path: "secret-dir/k".into(),
        size: 1,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    let refused = |path: &str| object_store::Error::PermissionDenied {
        path: path.to_owned(),
        source: "SignatureDoesNotMatch".into(),
    };
    let unknown = object_store::Error::Unauthenticated {
        path: "k".to_owned(),
        source: "InvalidAccessKeyId".into(),
    };
    for store_error in [refused("secret-dir/k"), unknown] {
        let Attempt::Fail(e) = classify(&store_error, &file) else {
            panic!("a refused request is not retried: {store_error}");
        };
        assert_eq!(
            e.error_class(),
            krishiv_common::error::ErrorClass::KrishivObjectStoreAccessDenied
        );
        let client = e.for_client().error().to_string();
        assert!(client.contains("denied access"), "{client}");
        assert!(!client.contains("secret-dir"), "{client}");
    }
}

#[test]
fn a_refused_write_keeps_sparks_class_and_says_that_access_was_denied() {
    use krishiv_common::error::ErrorClass;
    let refused = object_store::Error::PermissionDenied {
        path: "secret-dir/k".to_owned(),
        source: "AccessDenied for key secret-dir/k".into(),
    };
    let e = crate::error::store_write_failed("s3://bucket/t", &refused);
    assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed);
    // Spark Connect sends each cause in its form for a client.
    let client = e.cause().unwrap().for_client();
    let cause = client.error();
    assert_eq!(
        cause.error_class(),
        ErrorClass::KrishivObjectStoreAccessDenied
    );
    assert!(cause.to_string().contains("denied access"), "{cause}");
    assert!(!cause.to_string().contains("secret-dir"), "{cause}");

    // Any other failure stays the operator's.
    let e = crate::error::store_write_failed(
        "s3://bucket/t",
        &generic(Wrapped(
            "disk full",
            Box::new(std::io::Error::other("disk full")),
        )),
    );
    assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed);
    assert_eq!(e.cause().unwrap().error_class(), ErrorClass::InternalError);
}

#[test]
fn a_store_failure_keeps_no_presigned_query_of_its_text() {
    // object_store's own text can hold the request URL; an Azure SAS signature is a query parameter.
    let reason =
        "Error performing GET https://acct.blob.core.windows.net/c/k?sv=2024&sig=s3cr3t in 1s";
    let e = crate::error::store_failed("abfss://c/k", 3, reason);
    let kept = e
        .message_parameters()
        .iter()
        .find(|(k, _)| *k == "reason")
        .map(|(_, v)| v.as_str());
    let kept = kept.unwrap_or_default();
    assert!(!kept.contains("s3cr3t"), "{kept}");
    assert!(kept.contains("Error performing GET"), "{kept}");
}

/// Spark 4.2.0 prints a local file `file:/<path>` in a footer error and the
/// quoted URI `file:///<path>` in every error its scan raises.
#[test]
fn a_local_file_is_printed_as_spark_prints_it() {
    let file = FileRef {
        store: StoreId::new("file"),
        path: crate::local_object_path(
            &"tmp/sp ace/pct%41/h#q?x/a+b=c;d,e@f/ünï.parquet"
                .split('/')
                .collect::<Vec<_>>(),
        )
        .unwrap(),
        size: 1,
        version: VersionToken::Modified(0),
        modified_micros: None,
    };
    let footer = "file:/tmp/sp ace/pct%41/h#q?x/a+b=c;d,e@f/ünï.parquet";
    let scan = "file:///tmp/sp%20ace/pct%2541/h%23q%3Fx/a+b=c;d,e@f/ünï.parquet";
    assert_eq!(file.display_path(), footer);
    let path = |e: crate::FormatError| {
        let e = e.into_error(&file.display_path());
        let found = e.message_parameters().iter().find(|(k, _)| *k == "path");
        found.map(|(_, v)| v.clone()).unwrap()
    };
    assert_eq!(path(crate::FormatError::CorruptFooter("x".into())), footer);
    assert_eq!(path(crate::FormatError::Corrupt("x".into())), scan);
    let mismatch = crate::FormatError::TypeMismatch {
        column: "[a]".into(),
        expected: "bigint".into(),
        actual: "BINARY".into(),
    };
    assert_eq!(path(mismatch), scan);
    let gone = crate::error::not_found(&file.display_path());
    assert!(
        gone.to_string().contains(&format!("reading file {scan}.")),
        "{gone}"
    );
    // Already in the scan form, and an object store's path: both stay.
    assert_eq!(crate::scan_path(scan), scan);
    assert_eq!(crate::scan_path("s3://b/a b"), "s3://b/a b");
}

#[test]
fn a_create_only_write_never_replaces_an_object() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        let path = Path::from("t/data");
        let read = async || s.inner.get(&path).await.unwrap().bytes().await.unwrap();
        let first = Bytes::from_static(b"first");
        s.io.create_object(&s.id, &path, first.clone())
            .await
            .unwrap();
        // After an unanswered attempt an object with these bytes is this write.
        s.fault.fail_next_puts(1);
        s.io.create_object(&s.id, &path, first.clone())
            .await
            .unwrap();
        // With every attempt answered it is someone else's, whatever it holds.
        for bytes in [first.clone(), Bytes::from_static(b"other")] {
            let e = s.io.create_object(&s.id, &path, bytes).await.unwrap_err();
            assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed);
        }
        assert_eq!(read().await, first);
    });
}

/// What a context keeps lives until its last clone is gone, a fork for one execution included; the context it
/// was made from keeps nothing.
#[test]
fn a_context_keeps_a_value_until_its_last_clone_is_gone() {
    let s = setup(IoConfig::default());
    let (first, second) = (Arc::new(()), Arc::new(()));
    let keeping =
        s.io.keeping(Arc::clone(&first))
            .keeping(Arc::clone(&second));
    let fork = keeping.charging(None);
    drop(keeping);
    assert_eq!(
        (Arc::strong_count(&first), Arc::strong_count(&second)),
        (2, 2)
    );
    drop(fork);
    assert_eq!(
        (Arc::strong_count(&first), Arc::strong_count(&second)),
        (1, 1)
    );
}
