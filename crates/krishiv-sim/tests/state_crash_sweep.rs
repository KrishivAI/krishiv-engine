// SPDX-License-Identifier: Apache-2.0
//! The crash sweep over durable state (0.4 DS-1): a process that keeps its state in SlateDB is killed at every await
//! of its run and at every object-store request, before the request and after it. A new process must then find every
//! epoch whose snapshot was published, and nothing of a later one.
//!
//! One process is one paused tokio runtime, dropped at the kill, so SlateDB's background tasks die with it. The
//! object store is in memory and outlives it. A kill point is named by its await or request index. The checks compare
//! rows and counts, never object names or request order.

#![expect(clippy::unwrap_used, reason = "test code")]
#![expect(clippy::panic, reason = "a failed check names its kill point")]

use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::ops::{Range, RangeInclusive};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use krishiv_common::error::KrishivError;
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult, UploadPart,
};
use tokio::sync::Notify;

/// The seed of a pull request's run; the nightly run gives its own in `STATE_CRASH_SEED`.
const DEFAULT_SEED: u64 = 0x5eed_0d51;

/// The seed of this run, printed once so that a failure's output holds the replay line.
#[expect(clippy::print_stderr, reason = "the line that repeats a failing seed")]
fn seed() -> u64 {
    static SEED: OnceLock<u64> = OnceLock::new();
    *SEED.get_or_init(|| {
        let seed = match std::env::var("STATE_CRASH_SEED") {
            Ok(text) => text
                .parse()
                .unwrap_or_else(|e| panic!("STATE_CRASH_SEED={text}: {e}")),
            Err(_) => DEFAULT_SEED,
        };
        eprintln!("replay: STATE_CRASH_SEED={seed}");
        seed
    })
}
/// The key groups of the one state under test.
const GROUPS: u32 = 8;
const KEYS: u64 = 40;
/// The simulated time of generation 0, in seconds since the Unix epoch (2001-09-09). `InMemory` stamps objects with
/// the machine's time, which is later, so no age rule of SlateDB can depend on the day the test runs.
const START_SECS: u64 = 1_000_000_000;
/// More kill points than any run has: a sweep that gets here does not end.
const MAX_KILL_POINTS: u64 = 5_000;

type Rows = BTreeMap<Bytes, Bytes>;

/// SplitMix64.
fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

// ---- the store that dies with its process ----

/// Which side of an object-store request the process dies on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    /// The request never reaches the store.
    Before,
    /// The store applies the request and nobody hears the answer.
    After,
}

/// Where a process dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kill {
    Never,
    /// At the `n`th time its main task has to wait.
    Await(u64),
    /// At its `n`th object-store request.
    Request(u64, Side),
}

#[derive(Debug, Default)]
struct Life {
    dead: bool,
    awaits: u64,
    requests: u64,
}

/// One process's life: what it has done so far, and its death.
#[derive(Debug)]
struct Fuse {
    kill: Kill,
    life: Mutex<Life>,
    died: Notify,
}

/// The answer to a request the process did not live to see.
fn dead() -> object_store::Error {
    object_store::Error::Generic {
        store: "crashing",
        source: "the process is dead".into(),
    }
}

impl Fuse {
    fn new(kill: Kill) -> Arc<Self> {
        Arc::new(Self {
            kill,
            life: Mutex::default(),
            died: Notify::new(),
        })
    }

    fn is_dead(&self) -> bool {
        self.life.lock().unwrap().dead
    }

    fn die(&self) {
        self.life.lock().unwrap().dead = true;
        self.died.notify_one();
    }

    /// Counts a wait of the main task; `true` when the process dies here.
    fn at_await(&self) -> bool {
        let n = {
            let mut life = self.life.lock().unwrap();
            life.awaits += 1;
            life.awaits
        };
        let dies = self.kill == Kill::Await(n);
        if dies {
            self.die();
        }
        dies
    }

    /// Counts a request; the answer goes to [`Fuse::answered`] once the store has applied it.
    fn request(&self) -> StoreResult<u64> {
        let n = {
            let mut life = self.life.lock().unwrap_or_else(PoisonError::into_inner);
            if life.dead {
                return Err(dead());
            }
            life.requests += 1;
            life.requests
        };
        if self.kill == Kill::Request(n, Side::Before) {
            self.die();
            return Err(dead());
        }
        Ok(n)
    }

    fn answered(&self, n: u64) -> StoreResult<()> {
        if self.kill == Kill::Request(n, Side::After) {
            self.die();
        }
        if self.is_dead() { Err(dead()) } else { Ok(()) }
    }
}

/// The shared store as one process sees it.
#[derive(Debug)]
struct Crashing {
    inner: Arc<InMemory>,
    fuse: Arc<Fuse>,
}

impl fmt::Display for Crashing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Crashing({})", self.inner)
    }
}

impl Crashing {
    async fn ask<T>(&self, request: impl Future<Output = StoreResult<T>>) -> StoreResult<T> {
        let n = self.fuse.request()?;
        let answer = request.await;
        self.fuse.answered(n)?;
        answer
    }
}

#[async_trait]
impl ObjectStore for Crashing {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.ask(self.inner.put_opts(location, payload, opts)).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        let inner = self
            .ask(self.inner.put_multipart_opts(location, opts))
            .await?;
        Ok(Box::new(CrashingUpload {
            inner,
            fuse: Arc::clone(&self.fuse),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.ask(self.inner.get_opts(location, options)).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> StoreResult<Vec<Bytes>> {
        self.ask(self.inner.get_ranges(location, ranges)).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let (inner, fuse) = (Arc::clone(&self.inner), Arc::clone(&self.fuse));
        locations
            .then(move |location| {
                let (inner, fuse) = (Arc::clone(&inner), Arc::clone(&fuse));
                async move {
                    let n = fuse.request()?;
                    let one = stream::iter([location]).boxed();
                    let deleted = inner.delete_stream(one).next().await.unwrap();
                    fuse.answered(n)?;
                    deleted
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let asked = self.fuse.request().and_then(|n| {
            let answer = self.inner.list(prefix);
            self.fuse.answered(n)?;
            Ok(answer)
        });
        asked.unwrap_or_else(|e| stream::iter([Err(e)]).boxed())
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.ask(self.inner.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.ask(self.inner.copy_opts(from, to, options)).await
    }
}

#[derive(Debug)]
struct CrashingUpload {
    inner: Box<dyn MultipartUpload>,
    fuse: Arc<Fuse>,
}

#[async_trait]
impl MultipartUpload for CrashingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.inner.put_part(data);
        let fuse = Arc::clone(&self.fuse);
        Box::pin(async move {
            let n = fuse.request()?;
            let answer = part.await;
            fuse.answered(n)?;
            answer
        })
    }

    async fn complete(&mut self) -> StoreResult<PutResult> {
        let n = self.fuse.request()?;
        let answer = self.inner.complete().await;
        self.fuse.answered(n)?;
        answer
    }

    async fn abort(&mut self) -> StoreResult<()> {
        let n = self.fuse.request()?;
        let answer = self.inner.abort().await;
        self.fuse.answered(n)?;
        answer
    }
}

// ---- the state and its model ----

fn namespace() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(0),
    }
}

/// The operator's two states: one instance holds both, one commit makes them durable.
const SLOTS: [StateSlot; 2] = [StateSlot(0), StateSlot(1)];

fn slots() -> StateSlots {
    StateSlots::new(SLOTS, [])
}

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap()
}

/// The group that `n` falls in.
fn group_of(n: u64) -> u32 {
    u32::try_from(n % u64::from(GROUPS)).unwrap()
}

enum Write {
    Put(Bytes, Bytes),
    Delete(Bytes),
    /// Every key of one group in the first state; the second one keeps its rows.
    Clear(u32),
}

/// The writes of an epoch: a function of the epoch alone, as a replayed epoch reads the same input.
fn writes(epoch: u64) -> Vec<Write> {
    let mut all = Vec::new();
    // First, so that the epoch's own writes to the group survive it.
    if epoch % 2 == 1 {
        all.push(Write::Clear(group_of(epoch)));
    }
    for i in 0..24 {
        let r = mix(seed() ^ (epoch << 32) ^ i);
        let id = r % KEYS;
        // The states share their keys.
        let slot = SLOTS[usize::from((r >> 40).is_multiple_of(2))];
        let key = encode_key(group(group_of(id)), slot, &id.to_be_bytes());
        all.push(if (r >> 32).is_multiple_of(4) {
            Write::Delete(key)
        } else {
            Write::Put(key, Bytes::from(format!("e{epoch}-{i}-{r:016x}")))
        });
    }
    all
}

/// The keys [`Write::Clear`] of group `g` deletes.
fn cleared(g: u32) -> (Bytes, Bytes) {
    (slot_start(group(g), SLOTS[0]), slot_end(group(g), SLOTS[0]))
}

/// The rows once epochs `0..epochs` are committed.
fn model(epochs: u64) -> Rows {
    let mut rows = Rows::new();
    for write in (0..epochs).flat_map(writes) {
        match write {
            Write::Put(k, v) => {
                rows.insert(k, v);
            }
            Write::Delete(k) => {
                rows.remove(&k);
            }
            Write::Clear(g) => {
                let (from, to) = cleared(g);
                rows.retain(|k, _| *k < from || *k >= to);
            }
        }
    }
    rows
}

/// Every row of the handle at a committed epoch.
async fn rows_at(handle: &dyn StateHandle, epoch: u64) -> Result<Rows, KrishivError> {
    let mut rows = Rows::new();
    for g in 0..GROUPS {
        let (from, to) = (slot_start(group(g), SLOTS[0]), slot_end(group(g), SLOTS[1]));
        let found: Vec<_> = handle
            .scan_range(KeyRef(&from), KeyRef(&to), EpochId(epoch))
            .try_collect()
            .await?;
        rows.extend(found);
    }
    Ok(rows)
}

// ---- one process ----

/// The snapshots published so far, by epoch: what the manifests of a query hold.
type Published = Arc<Mutex<Vec<StateSnapshot>>>;

fn backend(store: Arc<dyn ObjectStore>, generation: u32) -> SlateDbBackend {
    let options = SlateDbOptions {
        block_cache_bytes: 1 << 20,
        max_unflushed_bytes: 8 << 20,
        ..SlateDbOptions::default()
    };
    let high = u128::from(mix(seed() ^ u64::from(generation))) << 64;
    let next = AtomicU64::new(0);
    let start = Duration::from_secs(START_SECS + 3_600 * u64::from(generation));
    SlateDbBackend::new(StateStore::for_tests(store), Path::from("q"), &options)
        .with_instance_ids(move || high | u128::from(next.fetch_add(1, Ordering::Relaxed)))
        .with_simulation(seed() ^ u64::from(generation), start)
}

/// Opens the state at the last published snapshot, checks it, and runs `epochs` from there.
async fn run_epochs(
    backend: &SlateDbBackend,
    generation: u32,
    epochs: RangeInclusive<u64>,
    published: &Published,
) -> Result<(), KrishivError> {
    let from = published.lock().unwrap().last().cloned();
    let mut handle = backend
        .open(
            &namespace(),
            generation,
            0..GROUPS,
            &slots(),
            Restore::for_tests(from.as_slice()),
        )
        .await?;
    let first = *epochs.start();
    if first > 0 {
        assert_eq!(rows_at(&*handle, first - 1).await?, model(first));
    }
    for epoch in epochs {
        for (i, write) in writes(epoch).into_iter().enumerate() {
            match write {
                Write::Put(k, v) => handle.put(k, v),
                Write::Delete(k) => handle.delete(k),
                Write::Clear(g) => {
                    let (from, to) = cleared(g);
                    handle.delete_range(KeyRef(&from), KeyRef(&to));
                }
            }
            // Uncommitted writes in the store: a restore must not see them.
            if i == 12 {
                handle.flush().await?;
            }
        }
        let snapshot = handle.commit_epoch(EpochId(epoch)).await?;
        // A process may die between the commit and the manifest that names it.
        tokio::task::yield_now().await;
        published.lock().unwrap().push(snapshot);
        assert_eq!(rows_at(&*handle, epoch).await?, model(epoch + 1));
    }
    handle.close().await;
    Ok(())
}

/// Runs `work` as one process: its own paused runtime, which goes away with everything still running on it.
fn process<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let out = runtime.block_on(work);
    runtime.shutdown_background();
    out
}

/// How a process that may be killed ended.
#[derive(Debug, PartialEq, Eq)]
struct Ended {
    killed: bool,
    awaits: u64,
    requests: u64,
}

/// Runs `epochs` in a process that dies at `kill`.
fn run_until(
    store: &Arc<InMemory>,
    generation: u32,
    epochs: RangeInclusive<u64>,
    published: &Published,
    kill: Kill,
) -> Ended {
    let fuse = Fuse::new(kill);
    let crashing = Arc::new(Crashing {
        inner: Arc::clone(store),
        fuse: Arc::clone(&fuse),
    });
    let finished = process(async {
        let backend = backend(crashing, generation);
        let mut work = Box::pin(run_epochs(&backend, generation, epochs, published));
        let counted = poll_fn(|cx| match work.as_mut().poll(cx) {
            Poll::Ready(done) => Poll::Ready(Some(done)),
            Poll::Pending if fuse.at_await() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        });
        // SlateDB retries a failing store without end, so the death is waited for on its own.
        tokio::select! {
            biased;
            () = fuse.died.notified() => None,
            done = counted => done,
        }
    });
    let life = fuse.life.lock().unwrap();
    match finished {
        Some(Err(e)) if !life.dead => panic!("{kill:?}: a live process failed: {e}"),
        _ => Ended {
            // A death in a background task can come after the last await of the work.
            killed: life.dead,
            awaits: life.awaits,
            requests: life.requests,
        },
    }
}

/// The process after the crash: everything published is whole and restorable, the run goes on to `last`, and a sweep
/// keeps what the newest snapshot needs.
fn recover(
    store: &Arc<InMemory>,
    generation: u32,
    last: u64,
    published: &Published,
    kill: Kill,
) -> Rows {
    process(async {
        let backend = backend(Arc::clone(store) as _, generation);
        let (newest, done) = {
            let all = published.lock().unwrap();
            (all.last().cloned(), all.len() as u64)
        };
        if let Some(newest) = &newest
            && let Err(e) = backend.verify(newest, VerifyDepth::Full).await
        {
            panic!(
                "{kill:?}: the published snapshot of epoch {} is damaged: {e:?}",
                done - 1
            );
        }
        if done <= last {
            run_epochs(&backend, generation, done..=last, published)
                .await
                .unwrap_or_else(|e| panic!("{kill:?}: the restart failed: {e}"));
        }
        let newest = published.lock().unwrap().last().cloned().unwrap();
        let swept = backend
            .sweep(generation + 1, std::slice::from_ref(&newest))
            .await
            .unwrap_or_else(|e| panic!("{kill:?}: the sweep failed: {e}"));
        assert_eq!(swept.failed, 0, "{kill:?}: {:?}", swept.first_failure);
        let handle = backend
            .open(
                &namespace(),
                generation + 1,
                0..GROUPS,
                &slots(),
                Restore::for_tests(std::slice::from_ref(&newest)),
            )
            .await
            .unwrap_or_else(|e| panic!("{kill:?}: no restore after the sweep: {e}"));
        let rows = rows_at(&*handle, last).await.unwrap();
        handle.close().await;
        assert_eq!(rows, model(last + 1), "{kill:?}");
        rows
    })
}

/// A store in which generation 0 committed `epochs` epochs, and their snapshots.
fn base(epochs: u64) -> (InMemory, Vec<StateSnapshot>) {
    let store = Arc::new(InMemory::new());
    let published = Published::default();
    if epochs > 0 {
        let ended = run_until(&store, 0, 0..=epochs - 1, &published, Kill::Never);
        assert!(!ended.killed);
    }
    let snapshots = published.lock().unwrap().clone();
    (store.fork(), snapshots)
}

/// Kills generation 1 at every point `kill_at` names until a run gets past them all; returns the number of kills.
fn sweep(base_epochs: u64, last: u64, kill_at: impl Fn(u64) -> Kill) -> u64 {
    let (store, snapshots) = base(base_epochs);
    for n in 1..MAX_KILL_POINTS {
        let store = Arc::new(store.fork());
        let published: Published = Arc::new(Mutex::new(snapshots.clone()));
        let kill = kill_at(n);
        let ended = run_until(&store, 1, base_epochs..=last, &published, kill);
        recover(&store, 2, last, &published, kill);
        if !ended.killed {
            return n - 1;
        }
    }
    panic!("the sweep did not end after {MAX_KILL_POINTS} kill points");
}

/// Sweeps the awaits and both sides of the requests, on a thread each.
fn sweep_all(base_epochs: u64, last: u64) {
    let kills: Vec<u64> = std::thread::scope(|s| {
        let sweeps = [
            s.spawn(|| sweep(base_epochs, last, Kill::Await)),
            s.spawn(|| sweep(base_epochs, last, |n| Kill::Request(n, Side::Before))),
            s.spawn(|| sweep(base_epochs, last, |n| Kill::Request(n, Side::After))),
        ];
        sweeps.map(|t| t.join().unwrap()).into()
    });
    // Two commits alone write more objects than this: fewer kills means the sweep missed the work.
    assert!(kills.iter().all(|n| *n >= 10), "kill points: {kills:?}");
}

#[test]
fn a_first_start_killed_anywhere_restarts_from_what_it_published() {
    sweep_all(0, 1);
}

#[test]
fn a_restore_killed_anywhere_restarts_from_what_was_published() {
    sweep_all(2, 3);
}

#[test]
fn a_run_repeats_from_its_seed() {
    let run = || {
        let (store, snapshots) = base(2);
        let store = Arc::new(store);
        let published: Published = Arc::new(Mutex::new(snapshots));
        let ended = run_until(&store, 1, 2..=3, &published, Kill::Never);
        let rows = recover(&store, 2, 3, &published, Kill::Never);
        (ended, rows)
    };
    assert_eq!(run(), run());
}
