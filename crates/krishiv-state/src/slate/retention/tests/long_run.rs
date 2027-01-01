// SPDX-License-Identifier: Apache-2.0
//! T8 of the durable-state design: retention stays bounded over a long run with restarts. The test plays the
//! coordinator (a window of retained snapshots, a release per epoch, a sweep after each restart's first commit).
//! It compares rows and counts only, never object names or their order.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::stream::BoxStream;
use object_store::ObjectStore;

use super::*;
use crate::slate::tests::small_and_busy;

const RETENTION: usize = 100;
const RESTARTS: u32 = 5;
const EPOCHS_PER_RUN: u64 = 50;
const LAST_RUN: u64 = 250;
const KEYS: u64 = 40;

/// The checkpoints of the instance at `rel`: how many have a name, and how many are a clone's pin.
async fn checkpoints(b: &SlateDbBackend, rel: &Path) -> (usize, usize) {
    let all = Admin::builder(b.full(rel), Arc::clone(&b.store))
        .build()
        .list_checkpoints(None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let named = all.iter().filter(|c| c.name.is_some()).count();
    let pins = all
        .iter()
        .filter(|c| c.name.is_none() && c.expire_time.is_none())
        .count();
    (named, pins)
}

/// The bytes under the instances older than `generation`.
async fn bytes_below(b: &SlateDbBackend, generation: u32) -> u64 {
    let mut total = 0;
    for (g, rel) in b.instances().await.unwrap_or_else(|e| panic!("{e}")) {
        if g < generation {
            let objects: Vec<_> = b
                .store
                .list(Some(&b.full(&rel)))
                .try_collect()
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            total += objects.iter().map(|o| o.size).sum::<u64>();
        }
    }
    total
}

/// The query's side of the run: the open handle, the retained window and the rows it should hold.
struct Run {
    b: SlateDbBackend,
    generation: u32,
    epoch: u64,
    retained: VecDeque<StateSnapshot>,
    rows: BTreeMap<u64, u64>,
}

impl Run {
    async fn epochs(&mut self, h: &mut Box<dyn StateHandle>, count: u64) {
        for _ in 0..count {
            self.epoch += 1;
            let k = self.epoch % KEYS;
            h.put(
                key(&format!("k{k:02}")),
                Bytes::from(format!("{:0200}", self.epoch)),
            );
            self.rows.insert(k, self.epoch);
            let snapshot = h
                .commit_epoch(EpochId(self.epoch))
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            self.retained.push_back(snapshot);
            if self.retained.len() > RETENTION {
                self.retained.pop_front();
                h.release(EpochId(self.epoch - RETENTION as u64)).await;
            }
        }
        // The bounds below are those of finished releases.
        let through = self.epoch.saturating_sub(RETENTION as u64);
        let Some(last) = self.retained.back() else {
            return;
        };
        let is_due = |name: &String| {
            name.strip_prefix('e')
                .and_then(|e| e.parse::<u64>().ok())
                .is_some_and(|e| e <= through)
        };
        while named_checkpoints(&self.b, last).await.iter().any(is_due) {
            h.release(EpochId(through)).await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// One sweep, then bounds (i) to (iii).
    async fn sweep_and_check(&mut self) {
        let retained: Vec<_> = self.retained.iter().cloned().collect();
        sweep(&self.b, self.generation, &retained).await;
        let named = named(&retained).unwrap_or_else(|e| panic!("{e}"));
        let instances = self.b.instances().await.unwrap_or_else(|e| panic!("{e}"));
        assert!(
            instances.len() <= self.generation as usize,
            "{} directories after {} restarts",
            instances.len(),
            self.generation - 1
        );
        for (g, rel) in &instances {
            let (names, pins) = checkpoints(&self.b, rel).await;
            assert!(names <= RETENTION + 1, "g{g}: {names} named checkpoints");
            if !named.contains(rel.as_ref()) {
                assert!(pins > 0, "g{g} is neither named nor pinned");
                assert_eq!(names, 0, "g{g}: only departed manifests named it");
            }
        }
    }

    async fn check_rows(&self, h: &dyn StateHandle) {
        for (k, epoch) in &self.rows {
            let k = key(&format!("k{k:02}"));
            let got = h
                .multi_get(&[KeyRef(&k)], EpochId(self.epoch))
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(got, [Some(Bytes::from(format!("{epoch:0200}")))]);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retention_stays_bounded_over_a_long_run_with_restarts() {
    let mut run = Run {
        b: backend().with_tuning(small_and_busy),
        generation: 1,
        epoch: 0,
        retained: VecDeque::new(),
        rows: BTreeMap::new(),
    };
    let mut h = open(&run.b, 1, None).await;
    run.epochs(&mut h, EPOCHS_PER_RUN).await;
    let mut after_last_restart = 0;
    for _ in 0..RESTARTS {
        drop(h);
        run.generation += 1;
        h = open(&run.b, run.generation, run.retained.back()).await;
        run.check_rows(&*h).await;
        run.epochs(&mut h, 1).await;
        run.sweep_and_check().await;
        after_last_restart = bytes_below(&run.b, run.generation).await;
        run.epochs(&mut h, EPOCHS_PER_RUN - 1).await;
    }
    run.epochs(&mut h, LAST_RUN).await;
    run.sweep_and_check().await;
    // (iv): every retained manifest names the last instance only, so the check above saw no named checkpoint in an
    // older one; what the older ones still hold for their clones has shrunk.
    let left = bytes_below(&run.b, run.generation).await;
    assert!(
        left < after_last_restart,
        "{left} bytes left of {after_last_restart}"
    );
    run.check_rows(&*h).await;
}

/// An object store that refuses to write a manifest while `refuse` is set.
#[derive(Debug)]
struct RefuseManifests {
    inner: InMemory,
    refuse: AtomicBool,
    refused: AtomicUsize,
}

impl RefuseManifests {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: InMemory::new(),
            refuse: AtomicBool::new(false),
            refused: AtomicUsize::new(0),
        })
    }
}

impl fmt::Display for RefuseManifests {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RefuseManifests")
    }
}

#[async_trait::async_trait]
impl ObjectStore for RefuseManifests {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.refuse.load(Ordering::SeqCst) && location.as_ref().contains("/manifest/") {
            self.refused.fetch_add(1, Ordering::SeqCst);
            // An error SlateDB does not retry.
            return Err(object_store::Error::NotImplemented {
                operation: "put".to_owned(),
                implementer: "RefuseManifests".to_owned(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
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
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_release_is_made_up_for_at_the_next_epoch() {
    let store = RefuseManifests::new();
    let b = SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
        Path::from("q1"),
        &SlateDbOptions::default(),
    );
    let mut h = open(&b, 1, None).await;
    for e in 1..=3 {
        commit(&mut h, e, "a").await;
    }
    store.refuse.store(true, Ordering::SeqCst);
    h.release(EpochId(1)).await;
    while store.refused.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    store.refuse.store(false, Ordering::SeqCst);
    let last = commit(&mut h, 4, "a").await;
    assert_eq!(
        named_checkpoints(&b, &last).await,
        ["e1", "e2", "e3", "e4"],
        "the delete failed"
    );
    release_until(&b, &mut h, &last, 2, &["e3", "e4"]).await;
}

/// The files of the epoch reach L0, but the one manifest write that names them and the checkpoint does not happen.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_without_its_manifest_breaks_the_handle_and_leaves_the_last_epoch() {
    let store = RefuseManifests::new();
    let backend = || {
        SlateDbBackend::new(
            StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
            Path::from("q1"),
            &SlateDbOptions::default(),
        )
    };
    let b = backend();
    let mut h = open(&b, 1, None).await;
    let first = commit(&mut h, 1, "a").await;
    store.refuse.store(true, Ordering::SeqCst);
    h.put(key("b"), Bytes::from_static(b"b"));
    assert!(h.commit_epoch(EpochId(2)).await.is_err());
    store.refuse.store(false, Ordering::SeqCst);
    assert!(
        h.commit_epoch(EpochId(3)).await.is_err(),
        "a handle whose commit failed stays broken"
    );
    drop(h);
    assert_eq!(named_checkpoints(&b, &first).await, ["e1"]);

    let fresh = backend();
    let mut h = open(&fresh, 2, Some(&first)).await;
    let (a, b_key) = (key("a"), key("b"));
    let keys = [KeyRef(&a), KeyRef(&b_key)];
    let got = h
        .multi_get(&keys, EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, [Some(Bytes::from_static(b"a")), None]);
    // The epoch runs again on the restored handle.
    commit(&mut h, 2, "b").await;
    let got = h
        .multi_get(&keys, EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got.iter().flatten().count(), 2);
}
