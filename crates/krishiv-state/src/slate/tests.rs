// SPDX-License-Identifier: Apache-2.0
//! SlateDB backend tests of its own (the shared conformance suite is in `tests/`).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use futures::stream::BoxStream;
use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::key::{StateSlot, encode_key, slot_end};
use crate::snapshot::{KeyGroup, StateOperatorId};

/// The slot of the state under test.
const S: StateSlot = StateSlot(7);

fn slots() -> StateSlots {
    StateSlots::new([S], [])
}

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    }
}

fn key(g: u32, k: &str) -> Bytes {
    encode_key(
        KeyGroup::new(g).unwrap_or_else(|| unreachable!()),
        S,
        k.as_bytes(),
    )
}

/// The end of key group `g`'s part of the slot.
fn end(g: u32) -> Bytes {
    slot_end(KeyGroup::new(g).unwrap_or_else(|| unreachable!()), S)
}

fn backend() -> SlateDbBackend {
    SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("q1"),
        &SlateDbOptions::default(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn flushed_writes_are_invisible_until_commit_and_restore_sees_the_epoch() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let a = key(1, "a");
    h.put(a.clone(), Bytes::from_static(b"1"));
    h.flush().await.unwrap_or_else(|e| panic!("{e}"));
    let got = h
        .multi_get(&[KeyRef(&a)], EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![None]);
    let s1 = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.put(a.clone(), Bytes::from_static(b"2"));
    h.flush().await.unwrap_or_else(|e| panic!("{e}"));
    let got = h
        .multi_get(&[KeyRef(&a)], EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
    let _s2 = h
        .commit_epoch(EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let got = h
        .multi_get(&[KeyRef(&a)], EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
    let r = b
        .open(
            &ns,
            1,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&s1)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let got = r
        .multi_get(&[KeyRef(&a)], EpochId(5))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_range_and_narrower_restore() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for (g, k) in [(1, "a"), (1, "b"), (2, "c"), (9, "d")] {
        h.put(key(g, k), Bytes::from_static(b"v"));
    }
    h.delete_range(KeyRef(&key(1, "b")), KeyRef(&end(1)));
    h.delete_range(KeyRef(&key(2, "")), KeyRef(&key(2, "d")));
    let s = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let rows: Vec<_> = h
        .scan_range(KeyRef(&key(0, "")), KeyRef(&key(16, "")), EpochId(1))
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let keys: Vec<_> = rows.into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, vec![key(1, "a"), key(9, "d")]);
    let r = b
        .open(
            &ns,
            1,
            8..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&s)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let rows: Vec<_> = r
        .scan_range(KeyRef(&key(0, "")), KeyRef(&key(16, "")), EpochId(1))
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rows.len(), 1);
    let mut bad = s.clone();
    bad.checksum ^= 1;
    assert!(
        b.open(
            &ns,
            1,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&bad))
        )
        .await
        .is_err()
    );

    // D5: the checksum covers the version. A version flipped in place is damage (a fall-back),
    // a version outside the range with its checksum intact is the hard version error.
    let class = |snap: StateSnapshot| {
        let b = &b;
        let ns = &ns;
        async move {
            match b
                .open(
                    ns,
                    1,
                    0..16,
                    &slots(),
                    Restore::for_tests(std::slice::from_ref(&snap)),
                )
                .await
            {
                Ok(_) => panic!("opened a snapshot of format {}", snap.format_version),
                Err(e) => e.error_class(),
            }
        }
    };
    let mut flipped = s.clone();
    flipped.format_version = SLATEDB_FORMAT_VERSION + 1;
    assert_eq!(
        class(flipped).await,
        ErrorClass::CannotLoadStateStoreUncategorized
    );
    let newer = StateSnapshot::new(
        ns.clone(),
        s.groups.clone(),
        s.epoch,
        &s.backend,
        SLATEDB_FORMAT_VERSION + 1,
        &s.handle,
    );
    assert_eq!(
        class(newer).await,
        ErrorClass::CannotLoadStateStoreUnexpectedVersion
    );
    let moved = StateSnapshot::new(
        ns.clone(),
        s.groups.clone(),
        EpochId(s.epoch.0 + 1),
        &s.backend,
        SLATEDB_FORMAT_VERSION,
        &s.handle,
    );
    assert_eq!(
        class(moved).await,
        ErrorClass::CannotLoadStateStoreUncategorized
    );
    // So is one older than this build reads.
    let older = StateSnapshot::new(
        ns.clone(),
        s.groups.clone(),
        s.epoch,
        &s.backend,
        MIN_SLATEDB_FORMAT_VERSION - 1,
        &s.handle,
    );
    assert_eq!(
        class(older).await,
        ErrorClass::CannotLoadStateStoreUnexpectedVersion
    );
}

/// The error a fenced writer reports: a second SlateDB writer on the same instance (which Krishiv never
/// opens; nothing relies on the fence, design §2 item 4) makes the handle's next commit fail with
/// `CANNOT_WRITE_STATE_STORE`, the cause says it was fenced, and the handle stays broken; the last
/// committed snapshot still restores. The isolation that Krishiv does rely on is the next test's.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_writer_names_the_fence_and_stays_broken() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let a = key(1, "a");
    h.put(a.clone(), Bytes::from_static(b"1"));
    let s1 = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let rel = SlateHandle::decode(&s1.handle)
        .unwrap_or_else(|| panic!("handle"))
        .path;
    let rel = Path::parse(&rel).unwrap_or_else(|e| panic!("{e}"));
    let newer = b.open_writer(&rel).await.unwrap_or_else(|e| panic!("{e}"));
    h.put(a.clone(), Bytes::from_static(b"2"));
    let err = h
        .commit_epoch(EpochId(2))
        .await
        .err()
        .unwrap_or_else(|| panic!("fenced commit succeeded"));
    assert_eq!(
        err.error_class(),
        ErrorClass::CannotWriteStateStoreCannotCommit
    );
    assert!(
        err.causes().any(|c| c.message().contains("fenced")),
        "cause names the fence: {err:?}"
    );
    h.put(a.clone(), Bytes::from_static(b"3"));
    assert!(
        h.commit_epoch(EpochId(3)).await.is_err(),
        "the handle stays broken"
    );
    drop(newer.close().await);
    let r = b
        .open(
            &ns,
            1,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&s1)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let got = r
        .multi_get(&[KeyRef(&a)], EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
}

/// SlateDB counts encoded bytes, not a memtable's own overhead, so a range delete also flushes by row count; what it
/// flushed stays uncommitted.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_delete_flushes_the_memtable_by_row_count() {
    let store = Arc::new(InMemory::new());
    let mut b = SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
        Path::from("s"),
        &SlateDbOptions::default(),
    );
    b.max_unflushed_rows = DELETE_BATCH;
    let mut h = b
        .open(&ns(), 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for i in 0..4 * DELETE_BATCH {
        h.put(key(0, &format!("{i:06}")), Bytes::from_static(b"v"));
    }
    let snap = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let files = async || -> usize {
        store
            .list(None)
            .try_filter(|o| std::future::ready(o.location.as_ref().contains("/compacted/")))
            .count()
            .await
    };
    let before = files().await;
    h.delete_range(KeyRef(&key(0, "")), KeyRef(&end(0)));
    h.commit_epoch(EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let after = files().await;
    assert!(after >= before + 4, "{before} files, then {after}");
    assert_eq!(rows(&*h, EpochId(1)).await.len(), 4 * DELETE_BATCH);
    let restored = b
        .open(
            &ns(),
            1,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&snap)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rows(&*restored, EpochId(1)).await.len(), 4 * DELETE_BATCH);
    assert!(rows(&*h, EpochId(2)).await.is_empty());
}

/// The rows a snapshot's instance holds, those of pending ranges included.
async fn held(b: &SlateDbBackend, snap: &StateSnapshot) -> usize {
    let mut handle = SlateHandle::decode(&snap.handle).unwrap_or_else(|| panic!("handle"));
    handle.pending = Pending::default();
    let snap = StateSnapshot::new(
        snap.namespace.clone(),
        snap.groups.clone(),
        snap.epoch,
        SLATEDB_BACKEND,
        SLATEDB_FORMAT_VERSION,
        &handle.encode().unwrap_or_else(|| panic!("handle")),
    );
    let h = restored(b, 0..16, &snap).await;
    rows(&*h, snap.epoch).await.len()
}

async fn restored(
    b: &SlateDbBackend,
    groups: Range<u32>,
    snap: &StateSnapshot,
) -> Box<dyn StateHandle> {
    let from = Restore::for_tests(std::slice::from_ref(snap));
    b.open(&ns(), 2, groups, &slots(), from)
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// A commit moves a range's start to the next row. When that key is too long for the handle, more rows go at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_that_would_start_at_a_long_key_is_deleted_further() {
    let b = SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("q1"),
        &SlateDbOptions {
            range_deletes_per_commit: 1,
            ..SlateDbOptions::default()
        },
    );
    let mut h = b
        .open(&ns(), 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let long = "b".repeat(40_000);
    for name in ["a", &long, "c", "d"] {
        h.put(key(0, name), Bytes::from_static(b"old"));
    }
    h.commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.delete_range(KeyRef(&key(0, "")), KeyRef(&end(0)));
    let second = h
        .commit_epoch(EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(second.handle.len() < 1_000, "{}", second.handle.len());
    assert_eq!(held(&b, &second).await, 2, "`a` and the long key are gone");
    assert_eq!(count(&*h, EpochId(2)).await, 0);
    h.close().await;
}

/// A range of more rows than a commit deletes: every commit deletes some, none is visible, and the last leaves nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_range_delete_is_spread_over_epochs() {
    let b = SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("q1"),
        &SlateDbOptions {
            range_deletes_per_commit: 1,
            ..SlateDbOptions::default()
        },
    );
    let mut h = b
        .open(&ns(), 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for i in 0..20 {
        h.put(key(0, &format!("{i:02}")), Bytes::from_static(b"old"));
        h.put(key(1, &format!("{i:02}")), Bytes::from_static(b"kept"));
    }
    let commit = async |h: &mut Box<dyn StateHandle>, epoch| {
        h.commit_epoch(EpochId(epoch))
            .await
            .unwrap_or_else(|e| panic!("{e}"))
    };
    commit(&mut h, 1).await;
    h.delete_range(KeyRef(&key(0, "")), KeyRef(&end(0)));
    let second = commit(&mut h, 2).await;
    assert_eq!(held(&b, &second).await, 39, "one row deleted");
    assert_eq!(rows(&*h, EpochId(1)).await.len(), 40);
    assert_eq!(rows(&*h, EpochId(2)).await.len(), 20);
    // From inside the hidden range, up to inside it, and by key.
    let from_to = [("05", "15"), ("", "05"), ("15", "99")];
    for (from, to) in from_to {
        let found: Vec<_> = h
            .scan_range(KeyRef(&key(0, from)), KeyRef(&key(0, to)), EpochId(2))
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(found.is_empty(), "{from}..{to}: {found:?}");
    }
    let got = h.multi_get(&[KeyRef(&key(0, "19"))], EpochId(2)).await;
    assert_eq!(got.unwrap_or_else(|e| panic!("{e}")), [None]);

    // An epoch without writes goes on with the range, and so does a restored handle, which hides it too.
    let third = commit(&mut h, 3).await;
    assert_eq!(third.epoch, EpochId(3));
    assert_eq!(held(&b, &third).await, 37, "twice as many");
    let half = restored(&b, 1..16, &second).await;
    assert_eq!(rows(&*half, EpochId(2)).await.len(), 20);
    let mut again = restored(&b, 0..16, &second).await;
    assert_eq!(rows(&*again, EpochId(2)).await.len(), 20);
    commit(&mut again, 3).await;
    assert_eq!(rows(&*again, EpochId(3)).await.len(), 20);

    // A put into the range survives what is left of it.
    again.put(key(0, "19"), Bytes::from_static(b"new"));
    let fourth = commit(&mut again, 4).await;
    assert_eq!(held(&b, &fourth).await, 21);
    let found = rows(&*again, EpochId(4)).await;
    assert_eq!(found.len(), 21);
    assert_eq!(found[0], (key(0, "19"), Bytes::from_static(b"new")));
    assert_eq!(commit(&mut again, 5).await, fourth, "nothing is left");

    let mut last = third;
    for epoch in 4..=6 {
        last = commit(&mut h, epoch).await;
    }
    assert_eq!(held(&b, &last).await, 20);
    assert_eq!(commit(&mut h, 7).await, last, "nothing is left");
}

/// Small L0 files and a compactor and collector that run every 50 ms and delete at once: the old
/// writer's compaction and garbage collection get every chance to remove what a clone reads.
pub(super) fn small_and_busy(s: &mut Settings) {
    use ::slatedb::config::{
        CompactorOptions, GarbageCollectorDirectoryOptions, GarbageCollectorOptions,
    };
    let now = GarbageCollectorDirectoryOptions {
        interval: Some(std::time::Duration::from_millis(50)),
        min_age: std::time::Duration::ZERO,
        dry_run: false,
    };
    s.l0_sst_size_bytes = 1024;
    s.compactor_options = Some(CompactorOptions {
        poll_interval: std::time::Duration::from_millis(50),
        ..CompactorOptions::default()
    });
    if let Some(worker) = s.compactor_options.as_mut().and_then(|c| c.worker.as_mut()) {
        worker.compactions_poll_interval = std::time::Duration::from_millis(50);
    }
    s.garbage_collector_options = Some(GarbageCollectorOptions {
        manifest_options: Some(now),
        compacted_options: Some(now),
        ..GarbageCollectorOptions::default()
    });
}

async fn rows(h: &dyn StateHandle, at: EpochId) -> Vec<(Bytes, Bytes)> {
    h.scan_range(KeyRef(&key(0, "")), KeyRef(&key(16, "")), at)
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// The isolation test that replaces "two writers on one instance" (design §2 item 4, §5 "Added in
/// r2"): an old writer that keeps writing, overwriting, deleting and compacting after a clone was
/// taken does not change the clone's reads, and a clone taken from the same snapshot at the end
/// reads the same. Holds because the old task writes only into its own instance and the clone reads
/// only files its checkpoint pins.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_writer_compacting_after_a_clone_does_not_change_the_clones_reads() {
    let store = Arc::new(InMemory::new());
    let b = SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
        Path::from("q1"),
        &SlateDbOptions::default(),
    )
    .with_tuning(small_and_busy);
    let ns = ns();
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let value = |e: u64, i: u32| Bytes::from(format!("e{e}-{i}-{}", "x".repeat(48)));
    let mut model = std::collections::BTreeMap::new();
    for i in 0..256_u32 {
        let k = key(i % 16, &format!("k{i:03}"));
        h.put(k.clone(), value(1, i));
        model.insert(k, value(1, i));
    }
    let s1 = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let model: Vec<_> = model.into_iter().collect();
    let r = b
        .open(
            &ns,
            1,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&s1)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rows(&*r, EpochId(1)).await, model);

    let instance = SlateHandle::decode(&s1.handle)
        .unwrap_or_else(|| panic!("handle"))
        .path;
    let instance = b.full(&Path::parse(&instance).unwrap_or_else(|e| panic!("{e}")));
    let admin = Admin::builder(instance, Arc::clone(&store) as Arc<dyn ObjectStore>).build();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut epoch = 1;
    let mut compacted = false;
    while epoch < 12 || !compacted {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the old writer never compacted (epoch {epoch})"
        );
        epoch += 1;
        for i in 0..256_u32 {
            let k = key(i % 16, &format!("k{i:03}"));
            match (u64::from(i) + epoch) % 4 {
                0 => h.delete(k),
                _ => h.put(k, value(epoch, i)),
            }
        }
        let g = u32::try_from(epoch % 16).unwrap_or(0);
        h.delete_range(KeyRef(&key(g, "")), KeyRef(&end(g)));
        h.commit_epoch(EpochId(epoch))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(rows(&*r, EpochId(1)).await, model, "after epoch {epoch}");
        compacted = admin
            .read_manifest(None)
            .await
            .unwrap_or_else(|e| panic!("{e}"))
            .is_some_and(|m| !m.compacted().is_empty());
        if compacted && epoch >= 12 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // One more collection at once, then read again: nothing the clone reads may be gone.
    admin
        .run_gc_once(::slatedb::config::GarbageCollectorOptions {
            manifest_options: Some(::slatedb::config::GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: std::time::Duration::ZERO,
                dry_run: false,
            }),
            compacted_options: Some(::slatedb::config::GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: std::time::Duration::ZERO,
                dry_run: false,
            }),
            ..::slatedb::config::GarbageCollectorOptions::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rows(&*r, EpochId(1)).await, model, "after the collection");
    let r2 = b
        .open(
            &ns,
            1,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&s1)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        rows(&*r2, EpochId(1)).await,
        model,
        "a clone taken at the end"
    );
}

/// An object store whose writes wait while `held` is set. It notes what is read, and each read takes `latency`.
#[derive(Debug)]
struct HoldStore {
    inner: InMemory,
    held: tokio::sync::watch::Sender<bool>,
    /// Reads and lists get no answer while this is set.
    silent: AtomicBool,
    /// How long each read and each write of a data file takes.
    latency: std::time::Duration,
    reading: AtomicUsize,
    /// The most reads there were at once.
    most: AtomicUsize,
    /// Manifests written.
    manifests: AtomicUsize,
    /// What was read, in order.
    paths: std::sync::Mutex<Vec<Path>>,
}

impl fmt::Display for HoldStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HoldStore")
    }
}

impl HoldStore {
    fn new(latency: std::time::Duration) -> Self {
        Self {
            inner: InMemory::new(),
            held: tokio::sync::watch::channel(false).0,
            silent: AtomicBool::new(false),
            latency,
            reading: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            manifests: AtomicUsize::new(0),
            paths: std::sync::Mutex::default(),
        }
    }

    /// What was read since the last call.
    fn take_paths(&self) -> Vec<Path> {
        std::mem::take(&mut *self.paths.lock().unwrap_or_else(|e| panic!("{e}")))
    }

    /// The data files read since the last call: the blocks a scan did not find in the cache. Manifests do not
    /// count: SlateDB polls the manifest once in the background right after an open, whatever the poll interval.
    fn take_data_paths(&self) -> Vec<Path> {
        let mut paths = self.take_paths();
        paths.retain(|p| p.parts().any(|part| part.as_ref() == "compacted"));
        paths
    }

    async fn wait(&self) {
        let mut rx = self.held.subscribe();
        drop(rx.wait_for(|held| !held).await);
    }
}

#[async_trait::async_trait]
impl ObjectStore for HoldStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.wait().await;
        if !self.latency.is_zero() && location.parts().any(|p| p.as_ref() == "compacted") {
            tokio::time::sleep(self.latency).await;
        }
        let put = self.inner.put_opts(location, payload, opts).await;
        if put.is_ok() && location.as_ref().contains("/manifest/") {
            self.manifests.fetch_add(1, Ordering::SeqCst);
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.wait().await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if self.silent.load(Ordering::SeqCst) {
            return futures::future::pending().await;
        }
        self.paths
            .lock()
            .unwrap_or_else(|e| panic!("{e}"))
            .push(location.clone());
        let reading = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(reading, Ordering::SeqCst);
        if !self.latency.is_zero() {
            tokio::time::sleep(self.latency).await;
        }
        let got = self.inner.get_opts(location, options).await;
        self.reading.fetch_sub(1, Ordering::SeqCst);
        got
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if self.silent.load(Ordering::SeqCst) {
            return futures::stream::pending().boxed();
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.wait().await;
        self.inner.copy_opts(from, to, options).await
    }
}

/// The durability test (S0 §5.1 invariant; named in the PR for S7's review): `commit_epoch` does not
/// resolve while the object store holds back writes, and resolves once they go through.
#[tokio::test(flavor = "multi_thread")]
async fn commit_waits_until_its_objects_are_durable() {
    let store = Arc::new(HoldStore::new(std::time::Duration::ZERO));
    let b = SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
        Path::from("q1"),
        &SlateDbOptions::default(),
    );
    let ns = ns();
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.put(key(1, "a"), Bytes::from_static(b"1"));
    store.held.send_replace(true);
    let commit = tokio::spawn(async move {
        let r = h.commit_epoch(EpochId(1)).await;
        (h, r)
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !commit.is_finished(),
        "commit resolved while its writes were held"
    );
    store.held.send_replace(false);
    let (h, r) = commit.await.unwrap_or_else(|e| panic!("{e}"));
    let s1 = r.unwrap_or_else(|e| panic!("{e}"));
    // A kill right after `commit_epoch` returned, for an epoch smaller than one memtable: `h` is
    // never closed, and a new backend (its own block cache, so no cached block hides a missing
    // object) restores the snapshot from the store alone.
    let fresh = SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
        Path::from("q1"),
        &SlateDbOptions::default(),
    );
    let r = fresh
        .open(
            &ns,
            1,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&s1)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let a = key(1, "a");
    let got = r
        .multi_get(&[KeyRef(&a)], EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
    drop(h);
}

#[test]
fn depth_is_capped_by_the_instances_still_read() {
    assert_eq!(capped_depth(0, 0), 0);
    assert_eq!(capped_depth(7, 0), 0, "no other instance read");
    assert_eq!(capped_depth(33, 2), 2, "cold state in one old instance");
    assert_eq!(
        capped_depth(10, 80),
        10,
        "a rescale from 80 sources at depth 9"
    );
    assert_eq!(capped_depth(5, 5), 5, "a fast-restart chain still grows");
    assert_eq!(capped_depth(u16::MAX, usize::MAX), u16::MAX);
}

/// `small_and_busy`, and a size-tiered compactor that merges two similar runs but never a run four
/// times larger than the smallest: the large first run stays where it is.
fn merges_small_runs(s: &mut Settings) {
    small_and_busy(s);
    if let Some(c) = s.compactor_options.as_mut() {
        c.scheduler_options = [
            ("min_compaction_sources", "2"),
            ("max_compaction_sources", "8"),
            ("include_size_threshold", "4.0"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    }
}

/// Fails a wait-for-compaction loop only when the compactor stops making progress: the
/// manifest's compacted runs and the parent files it still reads have not changed for
/// [`Stall::LIMIT`]. A deadline on the whole wait failed on a loaded machine where compaction was
/// slow but moving (the pre-push hook running 15,700 tests at load 31).
struct Stall {
    last: String,
    since: tokio::time::Instant,
}

impl Stall {
    const LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

    fn new() -> Self {
        Self {
            last: String::new(),
            since: tokio::time::Instant::now(),
        }
    }

    /// Records the compactor's visible state; panics with `what` once it has not changed for
    /// [`Self::LIMIT`].
    fn check(&mut self, m: &::slatedb::VersionedManifest, what: &str) {
        let now = format!("{:?} {:?}", m.compacted(), m.external_dbs());
        if now != self.last {
            self.last = now;
            self.since = tokio::time::Instant::now();
        }
        assert!(
            self.since.elapsed() < Self::LIMIT,
            "{what}: no compaction progress for {:?}",
            Self::LIMIT
        );
    }
}

/// Design D3, r5 finding 1: a query whose cold state sits in its first instance, never compacted,
/// restarts ten times; each instance's compaction rewrites its parent's small files into its own.
/// The depth stays at the number of instances still read (2 or less), not one more per restart.
#[tokio::test(flavor = "multi_thread")]
async fn cold_state_in_one_old_instance_keeps_the_depth_low_across_restarts() {
    let store = Arc::new(InMemory::new());
    let b = SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
        Path::from("q1"),
        &SlateDbOptions::default(),
    )
    .with_tuning(merges_small_runs);
    let ns = ns();
    let manifest = |snap: StateSnapshot| {
        let store = Arc::clone(&store);
        let b = &b;
        async move {
            let rel = SlateHandle::decode(&snap.handle)
                .unwrap_or_else(|| panic!("handle"))
                .path;
            let path = b.full(&Path::parse(&rel).unwrap_or_else(|e| panic!("{e}")));
            Admin::builder(path, store as Arc<dyn ObjectStore>)
                .build()
                .read_manifest(None)
                .await
                .unwrap_or_else(|e| panic!("{e}"))
                .unwrap_or_else(|| panic!("no manifest"))
        }
    };
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    // Four commits, so four L0 files for the compactor to merge into a run.
    for part in 0..4_u32 {
        for i in part * 512..(part + 1) * 512 {
            h.put(key(0, &format!("cold{i:05}")), Bytes::from("c".repeat(64)));
        }
        h.commit_epoch(EpochId(u64::from(part) + 1))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    // The cold state sits in compacted runs of the first instance, none in L0, before the first
    // restart. SlateDB's size-tiered scheduler compacts L0 files only two or more at a time, all
    // it sees at once: a compaction that started before the last commit landed leaves that
    // commit's file alone in L0, where it stays. No other write happens in this loop, so one L0
    // file is a state no running compaction changes; then a commit of a few warm rows (key group 1)
    // gives it a partner, and the next compaction takes both.
    let mut stall = Stall::new();
    let mut epoch = 5;
    let mut first = h
        .commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    loop {
        let m = manifest(first.clone()).await;
        if m.l0().is_empty() && !m.compacted().is_empty() {
            break;
        }
        stall.check(
            &m,
            &format!(
                "the cold state never left L0 ({} L0 files, {} runs)",
                m.l0().len(),
                m.compacted().len()
            ),
        );
        if m.l0().len() == 1 {
            epoch += 1;
            for i in 0..8_u32 {
                h.put(
                    key(1, &format!("warm{epoch}-{i}")),
                    Bytes::from("w".repeat(64)),
                );
            }
            first = h
                .commit_epoch(EpochId(epoch))
                .await
                .unwrap_or_else(|e| panic!("{e}"));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    epoch += 1;
    let mut snap = h
        .commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    drop(h);
    for restart in 1..=10_u32 {
        let mut h = b
            .open(
                &ns,
                1,
                0..16,
                &slots(),
                Restore::for_tests(std::slice::from_ref(&snap)),
            )
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let mut stall = Stall::new();
        // The manifest is read after the commit, so a compaction that lands in between shows fewer
        // instances than the snapshot was taken over (and rightly recorded). `seen` is therefore the
        // bound for the next commit: its flush writes the manifest by compare-and-swap, so it starts
        // from this manifest or a later one, and compaction only ever removes a parent's files.
        let mut seen = usize::MAX;
        loop {
            epoch += 1;
            for i in 0..8_u32 {
                h.put(
                    key(1 + i % 15, &format!("r{restart}-{i}")),
                    Bytes::from("w".repeat(64)),
                );
            }
            snap = h
                .commit_epoch(EpochId(epoch))
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            let depth = SlateDbBackend::ancestry_depth(&snap).unwrap_or_else(|| panic!("depth"));
            assert!(
                usize::from(depth) <= seen,
                "restart {restart}: depth {depth}, but the commit before it left {seen} instances"
            );
            if seen <= 2 {
                break;
            }
            let m = manifest(snap.clone()).await;
            seen = m
                .external_dbs()
                .iter()
                .filter(|e| !e.sst_ids.is_empty())
                .count();
            stall.check(
                &m,
                &format!("restart {restart}: the parent's files were never compacted away"),
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let depth = SlateDbBackend::ancestry_depth(&snap).unwrap_or_else(|| panic!("depth"));
        assert!(depth <= 2, "restart {restart}: depth {depth}");
        assert_eq!(
            rows(&*h, EpochId(epoch))
                .await
                .iter()
                .filter(|(k, _)| k.starts_with(&key(0, "")))
                .count(),
            2048,
            "restart {restart}: the cold state is still read"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn misuse_is_refused_and_the_handle_reports_its_buffer() {
    let b = backend();
    let shown = format!("{b:?}");
    assert!(shown.starts_with("SlateDbBackend"), "{shown}");
    assert!(shown.contains("q1"), "{shown}");
    let ns = ns();
    let bad = b
        .open(&ns, 1, 0..KEY_GROUPS + 1, &slots(), None)
        .await
        .err();
    assert!(
        bad.as_ref()
            .is_some_and(|e| e.to_string().contains("invalid key-group range")),
        "{bad:?}"
    );
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(h.buffered_bytes(), 0);
    h.put(key(1, "a"), Bytes::from_static(b"1"));
    assert!(h.buffered_bytes() > 0);
    let s1 = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(h.buffered_bytes(), 0);
    let outside = key(20, "z");
    let read = h.multi_get(&[KeyRef(&outside)], EpochId(1)).await.err();
    assert!(
        read.as_ref()
            .is_some_and(|e| e.to_string().contains("outside key groups")),
        "{read:?}"
    );
    let again = h.commit_epoch(EpochId(1)).await.err();
    assert!(
        again
            .as_ref()
            .is_some_and(|e| e.to_string().contains("after epoch 1")),
        "{again:?}"
    );
    assert!(SlateDbBackend::ancestry_depth(&s1).is_some());
    let mut other = s1.clone();
    other.backend = Arc::from("memory");
    assert_eq!(SlateDbBackend::ancestry_depth(&other), None);
}

#[test]
fn a_missing_directory_is_refused_and_never_created() {
    let dir = std::env::temp_dir().join(format!("krishiv-no-state-{}", Uuid::new_v4()));
    let refused = StateStore::local(&dir).err();
    assert!(
        refused.as_ref().is_some_and(|e| e.error_class()
            == ErrorClass::CannotLoadStateStoreUncategorized
            && e.causes().any(|c| c.message().contains("krishiv-no-state"))),
        "{refused:?}"
    );
    assert!(!dir.exists());
}

#[test]
fn a_read_only_scheme_cannot_hold_state() {
    let registry = krishiv_store::StoreRegistry::new(Arc::new(Config::default()));
    for url in ["https://example.com/ck", "hf://datasets/a/b/ck"] {
        let parsed = krishiv_store::parse_object_url(url).unwrap_or_else(|e| panic!("{url}: {e}"));
        let refused = StateStore::remote(&registry, &parsed).err();
        assert!(
            refused
                .as_ref()
                .is_some_and(|e| e.error_class() == ErrorClass::KrishivUnsupportedFeature
                    && e.to_string().contains("read-only")),
            "{url}: {refused:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_handle_leaves_its_checkpoint_and_drops_what_was_not_committed() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.put(key(1, "a"), Bytes::from_static(b"1"));
    let s1 = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.put(key(1, "b"), Bytes::from_static(b"2"));
    h.flush().await.unwrap_or_else(|e| panic!("{e}"));
    h.close().await;
    let again = b
        .open(
            &ns,
            2,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&s1)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        rows(again.as_ref(), EpochId(1)).await,
        vec![(key(1, "a"), Bytes::from_static(b"1"))]
    );
    again.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn grouped_delete_ranges_keep_their_place_among_puts() {
    let b = backend();
    let mut h = b
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for g in 0..40 {
        h.put(key(g, "old"), Bytes::from_static(b"v"));
    }
    // More ranges than are scanned at once, one of them twice.
    for g in (0..40).chain([7]) {
        h.delete_range(KeyRef(&key(g, "")), KeyRef(&end(g)));
    }
    h.put(key(3, "new"), Bytes::from_static(b"v"));
    h.delete_range(KeyRef(&key(4, "")), KeyRef(&end(4)));
    let _ = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let rows: Vec<_> = h
        .scan_range(KeyRef(&key(0, "")), KeyRef(&key(64, "")), EpochId(1))
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let keys: Vec<_> = rows.into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, vec![key(3, "new")]);
}

/// No compactor and no garbage collector, so that no other reads of data files reach the store. SlateDB still polls the
/// manifest once right after the open, whatever the interval.
fn no_background_reads(s: &mut Settings) {
    s.compactor_options = None;
    s.garbage_collector_options = None;
    s.manifest_poll_interval = std::time::Duration::from_secs(3_600);
}

fn over_store(store: &Arc<HoldStore>) -> SlateDbBackend {
    SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(store) as Arc<dyn ObjectStore>),
        Path::from("q1"),
        &SlateDbOptions::default(),
    )
    .with_tuning(no_background_reads)
}

/// A backend with an empty block cache and a handle on it that holds eight rows of each of 40 key groups, large enough
/// that each group has blocks of its own.
async fn cold(store: &Arc<HoldStore>) -> Box<dyn StateHandle> {
    let mut h = over_store(store)
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for g in 0..40 {
        for i in 0..8 {
            h.put(key(g, &format!("{i}")), Bytes::from(vec![b'v'; 2_000]));
        }
    }
    let snapshot = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.close().await;
    over_store(store)
        .open(&ns(), 1, 0..64, &slots(), Restore::for_tests(&[snapshot]))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// A close asks the store who has the instance. Without an answer the question ends all the same, and proves nothing.
/// Only the question: SlateDB's own close, which comes first, waits for a store that never answers.
#[tokio::test(start_paused = true)]
async fn the_question_for_the_newest_writer_ends_when_the_store_does_not_answer() {
    let store = Arc::new(HoldStore::new(std::time::Duration::ZERO));
    store.silent.store(true, Ordering::SeqCst);
    let admin = over_store(&store).admin(Path::from("q1/state/instance"));
    let start = tokio::time::Instant::now();
    let asked = tokio::time::timeout(CLOSE_READ * 6, newest_writer(&admin)).await;
    assert_eq!(asked.ok(), Some(None));
    // Not an error that came at once.
    assert!(start.elapsed() >= CLOSE_READ, "{:?}", start.elapsed());
}

/// How many rows the 64 groups of a [`cold`] handle hold at `at`.
async fn count(h: &dyn StateHandle, at: EpochId) -> usize {
    h.scan_range(KeyRef(&key(0, "")), KeyRef(&key(64, "")), at)
        .try_fold(0, |n, _| async move { Ok(n + 1) })
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_scan_reads_the_block_cache() {
    let store = Arc::new(HoldStore::new(std::time::Duration::ZERO));
    let h = cold(&store).await;
    store.take_paths();
    assert_eq!(count(&*h, EpochId(1)).await, 320);
    assert!(
        !store.take_data_paths().is_empty(),
        "the first scan finds an empty cache"
    );
    assert_eq!(count(&*h, EpochId(1)).await, 320);
    assert_eq!(
        store.take_data_paths(),
        Vec::<Path>::new(),
        "the second scan finds every block"
    );
    h.close().await;
}

/// A cache with room for every block of the tests.
fn roomy() -> Arc<StateCache> {
    StateCache::new(64 << 20, None)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cache_counts_hits_and_misses() {
    let store = Arc::new(HoldStore::new(std::time::Duration::ZERO));
    let mut writer = over_store(&store)
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    writer.put(key(1, "a"), Bytes::from_static(b"v"));
    let snapshot = writer
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    writer.close().await;

    let reader = over_store(&store).with_cache(roomy());
    let h = reader
        .open(&ns(), 1, 0..64, &slots(), Restore::for_tests(&[snapshot]))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(count(&*h, EpochId(1)).await, 1);
    let first = reader.cache().stats();
    assert!(first.block_misses > 0, "an empty cache misses: {first:?}");
    assert_eq!(count(&*h, EpochId(1)).await, 1);
    let second = reader.cache().stats();
    assert_eq!(second.block_misses, first.block_misses, "{second:?}");
    assert!(second.block_hits > first.block_hits, "{second:?}");
    h.close().await;
}

/// A database closes after its query's claim ended: nothing it reads or writes stays in memory without a reservation.
#[tokio::test(flavor = "multi_thread")]
async fn a_cache_nobody_claims_keeps_no_blocks() {
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(1 << 30),
        ..MemoryConfig::default()
    });
    let cache = StateCache::new(64 << 20, Some(pool));
    let b = backend().with_cache(Arc::clone(&cache));
    let mut h = b
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    // Whether the second of two equal reads finds every block.
    let mut kept = async |epoch| {
        h.put(key(1, "a"), Bytes::from_static(b"v"));
        h.commit_epoch(EpochId(epoch))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(count(&*h, EpochId(epoch)).await, 1);
        let first = cache.stats();
        assert_eq!(count(&*h, EpochId(epoch)).await, 1);
        let second = cache.stats();
        assert_ne!(first, second, "the read goes to the files");
        second.block_misses == first.block_misses
    };
    assert!(!kept(1).await, "not claimed yet");
    let claim = cache.claim().unwrap_or_else(|e| panic!("{e}"));
    assert!(kept(2).await);
    drop(claim);
    assert!(!kept(3).await, "the last claim ended");
    let _claim = cache.claim().unwrap_or_else(|e| panic!("{e}"));
    assert!(kept(4).await);
    h.close().await;
}

/// Two queries' files have ids of their own instances; only the scope keeps equal ids apart.
#[tokio::test(flavor = "multi_thread")]
async fn backends_that_share_a_cache_read_their_own_blocks() {
    let cache = roomy();
    let mut handles = Vec::new();
    for value in ["one", "two"] {
        let b = backend().with_cache(Arc::clone(&cache));
        let mut h = b
            .open(&ns(), 1, 0..64, &slots(), None)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        h.put(key(1, "a"), Bytes::from(value));
        h.commit_epoch(EpochId(1))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        handles.push((h, value));
    }
    for _ in 0..2 {
        for (h, value) in &handles {
            let rows: Vec<_> = h
                .scan_range(KeyRef(&key(0, "")), KeyRef(&key(64, "")), EpochId(1))
                .try_collect()
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, Bytes::from(*value));
        }
    }
    let scopes = [cache.next_scope(), cache.next_scope()];
    assert_eq!(scopes, [3, 4], "each instance took a scope of its own");
    for (h, _) in handles {
        h.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn consecutive_range_deletes_scan_together() {
    let store = Arc::new(HoldStore::new(std::time::Duration::from_millis(20)));
    let mut h = cold(&store).await;
    for g in 0..40 {
        h.delete_range(KeyRef(&key(g, "")), KeyRef(&end(g)));
    }
    store.most.store(0, Ordering::SeqCst);
    h.commit_epoch(EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let most = store.most.load(Ordering::SeqCst);
    assert!(most > DELETE_SCAN_CONCURRENCY / 2, "{most} reads at once");
    assert_eq!(count(&*h, EpochId(2)).await, 0);
    h.close().await;
}

#[test]
fn equal_keys_are_read_once_and_in_order() {
    let asked: [&[u8]; 6] = [b"c", b"a", b"c", b"b", b"a", b"c"];
    let (distinct, places) = distinct_keys(&asked.map(KeyRef));
    assert_eq!(distinct, [&b"a"[..], b"b", b"c"]);
    assert_eq!(places, [2, 0, 2, 1, 0, 2]);
    assert_eq!(distinct_keys(&[]), (Vec::new(), Vec::new()));
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_get_answers_in_the_callers_order() {
    let mut h = backend()
        .open(&ns(), 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for (g, k) in [(1, "a"), (1, "b"), (9, "a")] {
        h.put(key(g, k), Bytes::from(format!("{g}{k}")));
    }
    h.commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let asked = [
        key(9, "a"),
        key(1, "none"),
        key(1, "b"),
        key(9, "a"),
        key(1, "a"),
        key(1, "none"),
    ];
    let refs: Vec<KeyRef<'_>> = asked.iter().map(|k| KeyRef(k)).collect();
    let got = h
        .multi_get(&refs, EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let want = [Some("9a"), None, Some("1b"), Some("9a"), Some("1a"), None];
    assert_eq!(got, want.map(|v| v.map(Bytes::from)));
    h.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_reads_of_one_multi_get_run_together() {
    let store = Arc::new(HoldStore::new(std::time::Duration::from_millis(20)));
    let h = cold(&store).await;
    // Rows of 2,000 bytes: these are far enough apart that no two share a block.
    let asked: Vec<Bytes> = (0..40).flat_map(|g| [key(g, "0"), key(g, "4")]).collect();
    let refs: Vec<KeyRef<'_>> = asked.iter().map(|k| KeyRef(k)).collect();
    store.most.store(0, Ordering::SeqCst);
    let got = h
        .multi_get(&refs, EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(got.iter().all(Option::is_some));
    let most = store.most.load(Ordering::SeqCst);
    assert!(most > GET_CONCURRENCY / 2, "{most} reads at once");
    h.close().await;
}

/// The checkpoint flushes the memtable itself, so its manifest is the only one an epoch writes. An
/// epoch without rows writes none.
/// The upload of a commit's data file takes time here, as in every real store. SlateDB freezes the memtable first and
/// asks for the checkpoint second; an upload that ends between the two gets a manifest of its own. With the clock
/// paused the upload ends only when every other task waits, so the order does not depend on the machine's load.
#[tokio::test(start_paused = true)]
async fn a_commit_writes_one_manifest() {
    let store = Arc::new(HoldStore::new(std::time::Duration::from_millis(20)));
    let mut h = over_store(&store)
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for epoch in 1..=6 {
        if epoch % 3 != 0 {
            h.put(key(1, &format!("{epoch}")), Bytes::from_static(b"v"));
        }
        let before = store.manifests.load(Ordering::SeqCst);
        h.commit_epoch(EpochId(epoch))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let written = store.manifests.load(Ordering::SeqCst) - before;
        assert_eq!(written, usize::from(epoch % 3 != 0), "epoch {epoch}");
    }
    assert_eq!(rows(&*h, EpochId(6)).await.len(), 4);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_release_does_not_wait_for_the_store() {
    let store = Arc::new(HoldStore::new(std::time::Duration::ZERO));
    let mut h = over_store(&store)
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for epoch in 1..=3 {
        h.put(key(1, &format!("{epoch}")), Bytes::from_static(b"v"));
        h.commit_epoch(EpochId(epoch))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    store.held.send_replace(true);
    // Also while the first one still runs.
    for through in 1..=2 {
        tokio::time::timeout(
            std::time::Duration::from_secs(60),
            h.release(EpochId(through)),
        )
        .await
        .unwrap_or_else(|_| panic!("the release waits for the store"));
    }
    store.held.send_replace(false);
    h.close().await;
}

/// Commits and releases write the same manifest. Neither may lose the other's change: every kept epoch must restore.
#[tokio::test(flavor = "multi_thread")]
async fn overlapping_commits_and_releases_keep_every_retained_epoch() {
    let store = Arc::new(HoldStore::new(std::time::Duration::from_millis(3)));
    let mut h = over_store(&store)
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let mut kept = VecDeque::new();
    for epoch in 1..=30 {
        h.put(key(1, &format!("{epoch:02}")), Bytes::from_static(b"v"));
        let snapshot = h
            .commit_epoch(EpochId(epoch))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        kept.push_back((epoch, snapshot));
        if kept.len() > 3 {
            kept.pop_front();
            h.release(EpochId(epoch - 3)).await;
        }
    }
    h.close().await;
    for (generation, (epoch, snapshot)) in (2..).zip(kept) {
        let r = over_store(&store)
            .open(
                &ns(),
                generation,
                0..64,
                &slots(),
                Restore::for_tests(&[snapshot]),
            )
            .await
            .unwrap_or_else(|e| panic!("epoch {epoch}: {e}"));
        let found = rows(&*r, EpochId(epoch)).await.len();
        assert_eq!(u64::try_from(found).ok(), Some(epoch));
        r.close().await;
    }
}

/// SlateDB's own limit of 8 files in L0 would hold the ninth commit until a compaction ends.
#[tokio::test(flavor = "multi_thread")]
async fn commits_go_on_while_the_compactor_is_behind() {
    let store = Arc::new(HoldStore::new(std::time::Duration::ZERO));
    let mut h = over_store(&store)
        .open(&ns(), 1, 0..64, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for epoch in 1..=40 {
        h.put(key(1, &format!("{epoch}")), Bytes::from_static(b"v"));
        let commit = h.commit_epoch(EpochId(epoch));
        // It would wait for ever; the limit only ends the test.
        tokio::time::timeout(std::time::Duration::from_secs(60), commit)
            .await
            .unwrap_or_else(|_| panic!("commit {epoch} waits for a compaction"))
            .unwrap_or_else(|e| panic!("{e}"));
    }
    assert_eq!(rows(&*h, EpochId(40)).await.len(), 40);
    h.close().await;
}

/// Both options hold an `Option` that SlateDB fills: were one empty, the short interval would be lost without an error.
#[test]
fn the_compactor_and_its_worker_poll_at_the_short_interval() {
    let backend = SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("q1"),
        &SlateDbOptions::default(),
    );
    let compactor = backend
        .settings()
        .compactor_options
        .unwrap_or_else(|| panic!("no compactor"));
    let worker = compactor.worker.unwrap_or_else(|| panic!("no worker"));
    assert_eq!(compactor.poll_interval, COMPACTOR_POLL);
    assert_eq!(worker.compactions_poll_interval, COMPACTOR_POLL);
}

#[test]
fn an_error_names_the_cause_below_the_one_that_slatedb_shows() {
    #[derive(Debug, thiserror::Error)]
    #[error("object store error")]
    struct Middle(#[source] std::io::Error);

    let e = || {
        let cause = Middle(std::io::Error::other("wal/02.sst: sync failed"));
        ::slatedb::Error::unavailable("wal unavailable".to_owned()).with_source(Box::new(cause))
    };
    assert!(
        !e().to_string().contains("sync failed"),
        "SlateDB now shows every cause: {}",
        e()
    );
    let text = Causes(&e()).to_string();
    assert_eq!(
        text,
        "Unavailable error: wal unavailable (object store error): wal/02.sst: sync failed"
    );
    for err in [failed_err("open", &e()), write_err("commit", &e())] {
        let cause = err.cause().map(ToString::to_string);
        assert!(cause.is_some_and(|c| c.contains(&text)), "{err:?}");
    }
}

/// Puts one row in each of two key groups under keys of `epoch`, and commits it.
async fn put_and_commit(h: &mut Box<dyn StateHandle>, epoch: u64, value: Bytes) -> StateSnapshot {
    h.put(key(1, &format!("a{epoch}")), value.clone());
    h.put(key(9, &format!("b{epoch}")), value);
    h.commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_tells_about_how_much_storage_the_state_takes() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    // Bytes that do not compress, so a file is at least as large as its values.
    let noise = |seed: u32| -> Bytes {
        let mut x = seed;
        (0..64 * 1024)
            .map(|_| {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                x.to_be_bytes()[0]
            })
            .collect()
    };
    let bytes = |s: &StateSnapshot| s.stored_bytes.unwrap_or_else(|| panic!("no size"));
    let first = put_and_commit(&mut h, 1, noise(1)).await;
    let one = bytes(&first);
    assert!((128 * 1024..256 * 1024).contains(&one), "{one}");
    let second = put_and_commit(&mut h, 2, noise(2)).await;
    let two = bytes(&second);
    assert!((256 * 1024..512 * 1024).contains(&two), "{two}");
    let idle = h
        .commit_epoch(EpochId(3))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(bytes(&idle), two, "an idle commit repeats the size");

    // A clone lists the files of its source.
    let mut clone = b
        .open(
            &ns,
            2,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&second)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let restored = clone
        .commit_epoch(EpochId(3))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(bytes(&restored) >= two, "{} < {two}", bytes(&restored));
}
