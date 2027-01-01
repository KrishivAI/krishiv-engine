// SPDX-License-Identifier: Apache-2.0
//! Kills a process that runs several operators over the shared state store `native` at every await and every
//! object-store request, before and after it, restarts it with other key-group ranges, and compares every row with a
//! model. One operator is always an epoch ahead of the seal, one has ended, small buffers spill, merges and releases
//! run in the background, and each start sweeps. At the end no file is left that the last checkpoint does not need.
//!
//! Each sweep is a test of its own, and only one runs at a time in a process: the limit on merges holds for the whole
//! process, so two at once would change each other's kill points.
#![expect(clippy::unwrap_used, reason = "test code")]
#![expect(clippy::panic, reason = "a failed check names its kill point")]

mod crash;

use std::collections::{BTreeMap, VecDeque};
use std::ops::{Range, RangeInclusive};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use crash::{Ended, Kill, MAX_KILL_POINTS, Side, mix, process, run_until, seed};
use futures::stream::TryStreamExt;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, StateBackend, StateHandle, StateNamespace, StateOperatorId,
    StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt};

const GROUPS: u32 = 8;
const KEYS: u64 = 40;
/// The checkpoints that a run keeps.
const RETAINED: usize = 2;
/// Waiting writes of this size count as a full buffer: about a third of what one epoch writes.
const FULL_AT: usize = 8 << 10;

/// The operator whose key groups two instances share, split elsewhere in each generation.
const SPLIT: u32 = 0;
/// The operator that commits an epoch before the one below it is sealed.
const AHEAD: u32 = 1;
/// The operator whose task ends after its first epoch in each generation.
const ENDED: u32 = 2;

/// Held by the test that runs.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

type Rows = BTreeMap<Bytes, Bytes>;

/// What the manifest of a checkpoint holds.
#[derive(Debug, Clone)]
struct Checkpoint {
    epoch: u64,
    snapshots: Vec<StateSnapshot>,
    /// The epochs in which [`ENDED`] wrote.
    ended_wrote: Vec<u64>,
}

/// The retained checkpoints, oldest first.
type Published = Arc<Mutex<Vec<Checkpoint>>>;

fn namespace(op: u32) -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(op),
    }
}

/// The two states of an operator: all operators share one store, so no two have a slot in common.
fn slots(op: u32) -> [StateSlot; 2] {
    let first = u16::try_from(2 * op).unwrap();
    [StateSlot(first), StateSlot(first + 1)]
}

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap()
}

/// The ranges of [`SPLIT`] in a generation: every restart is a rescale.
fn split(generation: u32) -> Vec<Range<u32>> {
    match generation % 4 {
        0 => vec![0..4, 4..GROUPS],
        1 => vec![0..3, 3..GROUPS],
        2 => vec![0..6, 6..GROUPS],
        _ => std::iter::once(0..GROUPS).collect(),
    }
}

enum Write {
    Put(Bytes, Bytes),
    Delete(Bytes),
    /// The rows between two keys of one group.
    Clear(Bytes, Bytes),
}

/// The writes of an operator in an epoch with the group of each: the same whenever the epoch runs again. Every fifth
/// epoch is idle.
fn writes(op: u32, epoch: u64) -> Vec<(u32, Write)> {
    let mut all = Vec::new();
    if epoch % 5 == 4 {
        return all;
    }
    let of = |n: u64| u32::try_from(n % u64::from(GROUPS)).unwrap();
    if epoch % 2 == 1 {
        let (g, slot) = (group(of(epoch)), slots(op)[0]);
        let whole = Write::Clear(slot_start(g, slot), slot_end(g, slot));
        all.push((of(epoch), whole));
    }
    if epoch % 3 == 1 {
        // Bounds too long for a manifest, so the range goes into the cut block of a data file.
        let bound = |id: u64| {
            let user = [&id.to_be_bytes()[..], &[7; 80]].concat();
            encode_key(group(of(epoch)), slots(op)[1], &user)
        };
        all.push((
            of(epoch),
            Write::Clear(bound(epoch), bound(KEYS / 2 + epoch)),
        ));
    }
    for i in 0..24 {
        let r = mix(seed() ^ (u64::from(op) << 56) ^ (epoch << 32) ^ i);
        let id = r % KEYS;
        let slot = slots(op)[usize::from((r >> 40).is_multiple_of(2))];
        let key = encode_key(group(of(id)), slot, &id.to_be_bytes());
        let write = if (r >> 32).is_multiple_of(4) {
            Write::Delete(key)
        } else {
            Write::Put(key, Bytes::from(format!("o{op}-e{epoch}-{i}-{r:016x}")))
        };
        all.push((of(id), write));
    }
    all
}

/// The rows of `groups` once `op` wrote `epochs`.
fn model(op: u32, epochs: impl IntoIterator<Item = u64>, groups: &Range<u32>) -> Rows {
    let mut rows = Rows::new();
    for (g, write) in epochs.into_iter().flat_map(|e| writes(op, e)) {
        if !groups.contains(&g) {
            continue;
        }
        match write {
            Write::Put(k, v) => {
                rows.insert(k, v);
            }
            Write::Delete(k) => {
                rows.remove(&k);
            }
            Write::Clear(from, to) => {
                rows.retain(|k, _| *k < from || *k >= to);
            }
        }
    }
    rows
}

/// One operator instance.
struct Task {
    op: u32,
    groups: Range<u32>,
    handle: Box<dyn StateHandle>,
}

impl Task {
    /// Opens the instance at the checkpoint, if there is one.
    async fn open(
        backend: &NativeBackend,
        generation: u32,
        op: u32,
        groups: Range<u32>,
        from: Option<&Checkpoint>,
    ) -> Result<Self, KrishivError> {
        let sources: Vec<_> = (from.iter())
            .flat_map(|c| &c.snapshots)
            .filter(|s| s.namespace.operator.0 == op)
            .filter(|s| s.groups.start < groups.end && groups.start < s.groups.end)
            .cloned()
            .collect();
        let restore = from.map(|c| Restore {
            epoch: EpochId(c.epoch),
            snapshots: &sources,
        });
        let slots = StateSlots::new(slots(op), []);
        let handle = backend
            .open(&namespace(op), generation, groups.clone(), &slots, restore)
            .await?;
        Ok(Self { op, groups, handle })
    }

    /// Writes and commits an epoch, with a flush in the middle.
    async fn epoch(&mut self, epoch: u64) -> Result<StateSnapshot, KrishivError> {
        for (i, (g, write)) in writes(self.op, epoch).into_iter().enumerate() {
            if self.groups.contains(&g) {
                match write {
                    Write::Put(k, v) => self.handle.put(k, v),
                    Write::Delete(k) => self.handle.delete(k),
                    Write::Clear(from, to) => {
                        self.handle.delete_range(KeyRef(&from), KeyRef(&to));
                    }
                }
            }
            if i == 12 {
                self.handle.flush().await?;
            }
        }
        self.handle.commit_epoch(EpochId(epoch)).await
    }

    async fn rows_at(&self, epoch: u64) -> Result<Rows, KrishivError> {
        let mut rows = Rows::new();
        let [first, second] = slots(self.op);
        for g in self.groups.clone() {
            let (from, to) = (slot_start(group(g), first), slot_end(group(g), second));
            let found: Vec<_> = self
                .handle
                .scan_range(KeyRef(&from), KeyRef(&to), EpochId(epoch))
                .try_collect()
                .await?;
            rows.extend(found);
        }
        Ok(rows)
    }
}

fn backend(store: Arc<dyn ObjectStore>, generation: u32, options: NativeOptions) -> NativeBackend {
    let high = u128::from(mix(seed() ^ u64::from(generation))) << 64;
    let next = AtomicU64::new(0);
    let files = PlainFiles::new(StateStore::for_tests(store), Path::from("q"));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    NativeBackend::new(Arc::new(files), pool, options)
        .unwrap()
        .with_store_ids(move || high | u128::from(next.fetch_add(1, Ordering::Relaxed)))
        .with_full_buffer_at(FULL_AT)
}

/// Opens every operator at the newest checkpoint and compares all rows with the model.
async fn open_all(
    backend: &NativeBackend,
    generation: u32,
    from: Option<&Checkpoint>,
) -> Result<Vec<Task>, KrishivError> {
    let mut wanted: Vec<_> = split(generation).into_iter().map(|g| (SPLIT, g)).collect();
    wanted.extend([(AHEAD, 0..GROUPS), (ENDED, 0..GROUPS)]);
    let mut tasks = Vec::new();
    for (op, groups) in wanted {
        let task = Task::open(backend, generation, op, groups, from).await?;
        if let Some(from) = from {
            let expected = if op == ENDED {
                model(op, from.ended_wrote.clone(), &task.groups)
            } else {
                model(op, 0..=from.epoch, &task.groups)
            };
            assert_eq!(task.rows_at(from.epoch).await?, expected, "operator {op}");
        }
        tasks.push(task);
    }
    Ok(tasks)
}

/// Restarts from the newest checkpoint and runs `epochs`, a checkpoint each.
async fn run_epochs(
    backend: &NativeBackend,
    generation: u32,
    epochs: RangeInclusive<u64>,
    published: &Published,
) -> Result<(), KrishivError> {
    let from = published.lock().unwrap().last().cloned();
    let mut tasks = open_all(backend, generation, from.as_ref()).await?;
    let mut ending = tasks.pop();
    let mut ahead = tasks.pop().unwrap();
    let mut ended_wrote = from.map(|c| c.ended_wrote).unwrap_or_default();
    let mut ended = None;
    let mut waiting = VecDeque::new();
    let first = *epochs.start();
    let mut next = first;
    for epoch in epochs {
        let mut given = Vec::new();
        for task in &mut tasks {
            given.push(task.epoch(epoch).await?);
        }
        while next <= epoch + 1 {
            waiting.push_back(ahead.epoch(next).await?);
            next += 1;
        }
        given.extend(waiting.pop_front());
        if let Some(mut task) = ending.take() {
            ended = Some(task.epoch(epoch).await?);
            ended_wrote.push(epoch);
            task.handle.close().await;
        }
        given.extend(ended.take());
        let sealed = backend.seal(EpochId(epoch), given).await?;
        // A process may die between the seal and the checkpoint that names it.
        tokio::task::yield_now().await;
        ended = sealed.last().cloned();
        let (retained, oldest) = {
            let mut all = published.lock().unwrap();
            all.push(Checkpoint {
                epoch,
                snapshots: sealed,
                ended_wrote: ended_wrote.clone(),
            });
            let departed = all.len().saturating_sub(RETAINED);
            all.drain(..departed);
            let retained: Vec<_> = all.iter().flat_map(|c| c.snapshots.clone()).collect();
            (retained, all[0].epoch)
        };
        if epoch == first {
            let swept = backend.sweep(generation, &retained).await?;
            if let Some(failure) = swept.first_failure {
                return Err(InternalError { message: failure }.into());
            }
        }
        for task in tasks.iter_mut().chain([&mut ahead]) {
            if let Some(through) = oldest.checked_sub(1) {
                task.handle.release(EpochId(through)).await;
            }
            assert_eq!(
                task.rows_at(epoch).await?,
                model(task.op, 0..=epoch, &task.groups),
                "operator {} at epoch {epoch}",
                task.op
            );
        }
        // In every other epoch the work in the background ends before the next one, in the rest it overlaps it.
        if epoch % 2 == 1 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    for task in tasks.into_iter().chain([ahead]) {
        task.handle.close().await;
    }
    Ok(())
}

fn run(
    store: &Arc<InMemory>,
    generation: u32,
    epochs: RangeInclusive<u64>,
    published: &Published,
    options: &NativeOptions,
    kill: Kill,
) -> Ended {
    // Every request takes time, so the process waits, and can die, at each, and merges run beside the epochs.
    let call = Duration::from_millis(1);
    let latency = ThrottleConfig {
        wait_get_per_call: call,
        wait_put_per_call: call,
        wait_list_per_call: call,
        wait_delete_per_call: call,
        ..ThrottleConfig::default()
    };
    run_until(store, kill, async |store| {
        let store = Arc::new(ThrottledStore::new(store, latency));
        let backend = backend(store, generation, options.clone());
        run_epochs(&backend, generation, epochs, published).await
    })
}

async fn paths(store: &InMemory) -> Vec<Path> {
    let all: Vec<_> = store.list(None).try_collect().await.unwrap();
    all.into_iter().map(|o| o.location).collect()
}

/// Whether every snapshot of the checkpoint can be restored from `store`.
async fn whole(
    store: Arc<InMemory>,
    generation: u32,
    checkpoint: &Checkpoint,
) -> Result<(), String> {
    let backend = backend(store, generation, NativeOptions::default());
    for snapshot in &checkpoint.snapshots {
        let checked = backend.verify(snapshot, VerifyDepth::Full).await;
        checked.map_err(|e| format!("{:?}: {e:?}", snapshot.namespace))?;
    }
    Ok(())
}

/// The processes after the crash: the newest checkpoint is whole, the run goes on to `last`, and after the next
/// generation's sweep every file that is left is one the newest checkpoint needs.
fn recover(store: &Arc<InMemory>, last: u64, published: &Published, kill: Kill) {
    let newest = || published.lock().unwrap().last().cloned();
    let from = newest();
    if let Some(from) = &from {
        process(whole(Arc::clone(store), 2, from))
            .unwrap_or_else(|e| panic!("{kill:?}: checkpoint {} is damaged: {e}", from.epoch));
    }
    let first = from.map_or(0, |c| c.epoch + 1);
    if first <= last {
        process(async {
            let backend = backend(Arc::clone(store) as _, 2, NativeOptions::default());
            run_epochs(&backend, 2, first..=last, published).await
        })
        .unwrap_or_else(|e| panic!("{kill:?}: the restart failed: {e}"));
    }
    let newest = newest().unwrap();
    process(async {
        let backend = backend(Arc::clone(store) as _, 3, NativeOptions::default());
        let swept = backend.sweep(3, &newest.snapshots).await.unwrap();
        assert_eq!(swept.failed, 0, "{kill:?}: {:?}", swept.first_failure);
        for path in paths(store).await {
            let without = Arc::new(store.fork());
            without.delete(&path).await.unwrap();
            let found = whole(without, 3, &newest).await;
            assert!(found.is_err(), "{kill:?}: nothing needs {path}");
        }
        let opened = open_all(&backend, 3, Some(&newest)).await;
        let tasks = opened.unwrap_or_else(|e| panic!("{kill:?}: no restore after the sweep: {e}"));
        for task in tasks {
            task.handle.close().await;
        }
    });
}

/// A store in which generation 0 ran `epochs` epochs, and its checkpoints.
fn base(epochs: u64) -> (InMemory, Vec<Checkpoint>) {
    let store = Arc::new(InMemory::new());
    let published = Published::default();
    if epochs > 0 {
        let ended = run(
            &store,
            0,
            0..=epochs - 1,
            &published,
            &NativeOptions::default(),
            Kill::Never,
        );
        assert!(!ended.killed);
    }
    let checkpoints = published.lock().unwrap().clone();
    (store.fork(), checkpoints)
}

/// Kills generation 1 at every point that `kill_at` names, until a run gets past them all: once without a cache, so
/// that every read is a request and can be killed, and in tests of their own with the cache, which has new files
/// before anybody reads them.
fn sweep(base_epochs: u64, last: u64, kill_at: impl Fn(u64) -> Kill) {
    let options = NativeOptions {
        cache_bytes: 0,
        ..NativeOptions::default()
    };
    sweep_with(&options, 10, base_epochs, last, kill_at);
}

fn sweep_cached(base_epochs: u64, last: u64, kill_at: impl Fn(u64) -> Kill) {
    sweep_with(&NativeOptions::default(), 5, base_epochs, last, kill_at);
}

/// Every epoch alone has more than `least` kill points: fewer mean that the sweep missed the work.
fn sweep_with(
    options: &NativeOptions,
    least: u64,
    base_epochs: u64,
    last: u64,
    kill_at: impl Fn(u64) -> Kill,
) {
    let _alone = alone();
    let (store, checkpoints) = base(base_epochs);
    for n in 1..MAX_KILL_POINTS {
        let store = Arc::new(store.fork());
        let published: Published = Arc::new(Mutex::new(checkpoints.clone()));
        let kill = kill_at(n);
        let ended = run(&store, 1, base_epochs..=last, &published, options, kill);
        recover(&store, last, &published, kill);
        if !ended.killed {
            assert!(n > least * (last - base_epochs + 1), "{n} kill points");
            return;
        }
    }
    panic!("the sweep did not end after {MAX_KILL_POINTS} kill points");
}

/// Epochs before the crash, so that merges are due in the generation that dies.
const BEFORE: u64 = 9;
const LAST: u64 = 12;

#[test]
fn a_first_start_killed_at_any_await() {
    sweep(0, 2, Kill::Await);
}

#[test]
fn a_first_start_killed_before_any_request() {
    sweep(0, 2, |n| Kill::Request(n, Side::Before));
}

#[test]
fn a_first_start_killed_after_any_request() {
    sweep(0, 2, |n| Kill::Request(n, Side::After));
}

#[test]
fn a_restart_killed_at_any_await() {
    sweep(BEFORE, LAST, Kill::Await);
}

#[test]
fn a_restart_killed_before_any_request() {
    sweep(BEFORE, LAST, |n| Kill::Request(n, Side::Before));
}

#[test]
fn a_restart_killed_after_any_request() {
    sweep(BEFORE, LAST, |n| Kill::Request(n, Side::After));
}

#[test]
fn a_first_start_with_a_cache_killed_at_any_await() {
    sweep_cached(0, 2, Kill::Await);
}

#[test]
fn a_first_start_with_a_cache_killed_before_any_request() {
    sweep_cached(0, 2, |n| Kill::Request(n, Side::Before));
}

#[test]
fn a_first_start_with_a_cache_killed_after_any_request() {
    sweep_cached(0, 2, |n| Kill::Request(n, Side::After));
}

#[test]
fn a_restart_with_a_cache_killed_at_any_await() {
    sweep_cached(BEFORE, LAST, Kill::Await);
}

#[test]
fn a_restart_with_a_cache_killed_before_any_request() {
    sweep_cached(BEFORE, LAST, |n| Kill::Request(n, Side::Before));
}

#[test]
fn a_restart_with_a_cache_killed_after_any_request() {
    sweep_cached(BEFORE, LAST, |n| Kill::Request(n, Side::After));
}

#[test]
fn a_run_repeats_from_its_seed_and_merges() {
    let _alone = alone();
    let run = || {
        let (store, checkpoints) = base(BEFORE);
        let store = Arc::new(store);
        let published: Published = Arc::new(Mutex::new(checkpoints));
        let ended = run(
            &store,
            1,
            BEFORE..=LAST,
            &published,
            &NativeOptions::default(),
            Kill::Never,
        );
        let files = process(paths(&store));
        (ended, files, store, published)
    };
    let (ended, files, store, published) = run();
    let (again, same_files, ..) = run();
    assert_eq!((again, same_files), (ended, files));

    let newest = published.lock().unwrap().last().cloned().unwrap();
    let needed = process(async {
        let backend = backend(Arc::clone(&store) as _, 2, NativeOptions::default());
        backend.sweep(2, &newest.snapshots).await.unwrap();
        paths(&store).await
    });
    // Each store numbers its files from 0. Without merges the newest checkpoint needs nearly all of them.
    let of = |generation: &str| -> Vec<u64> {
        let data = (needed.iter().map(Path::as_ref)).filter(|p| p.contains(generation));
        let numbers = data.filter_map(|p| p.split_once("/f/"));
        numbers.map(|(_, n)| n.parse().unwrap()).collect()
    };
    let (first, second) = (of("/g0-"), of("/g1-"));
    // The restart merged files that it took over, and files of its own.
    assert!(first.len() < 8, "{needed:?}");
    let made = second.iter().max().unwrap() + 1;
    assert!((second.len() as u64) < made, "{needed:?}");
}
