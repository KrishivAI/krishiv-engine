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

mod crash;

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use crash::{Ended, Kill, MAX_KILL_POINTS, Side, mix, process, seed};
use futures::stream::TryStreamExt;
use krishiv_common::error::KrishivError;
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

/// The key groups of the one state under test.
const GROUPS: u32 = 8;
const KEYS: u64 = 40;
/// The simulated time of generation 0, in seconds since the Unix epoch (2001-09-09). `InMemory` stamps objects with
/// the machine's time, which is later, so no age rule of SlateDB can depend on the day the test runs.
const START_SECS: u64 = 1_000_000_000;

type Rows = BTreeMap<Bytes, Bytes>;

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

/// Runs `epochs` in a process that dies at `kill`.
fn run_until(
    store: &Arc<InMemory>,
    generation: u32,
    epochs: RangeInclusive<u64>,
    published: &Published,
    kill: Kill,
) -> Ended {
    crash::run_until(store, kill, async |store| {
        let backend = backend(store, generation);
        run_epochs(&backend, generation, epochs, published).await
    })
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
