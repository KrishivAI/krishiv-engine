// SPDX-License-Identifier: Apache-2.0
//! Restarts of a query on the state store alone (T5 and T6 of the own store's test plan): killed at any request to the
//! object store, back to an older checkpoint, and with another number of partitions.
//!
//! Two operators run side by side. A value names the start that wrote it,
//! so a row of an epoch that was given up can never pass for the right one. The tests through a real query are in
//! krishiv-sim. As in `faults.rs`, [`backend`] and [`seal`] are all that names a store.

#![cfg(feature = "test-store")]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

#[path = "faults/store.rs"]
#[expect(
    dead_code,
    reason = "shared with faults.rs, which uses the other faults"
)]
mod store;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_common::error::KrishivError;
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::path::Path;
use tokio::time::sleep;

use self::store::{Faulty, Mode, mix};

// ---- the store ----

const STORES: [&str; 1] = ["slatedb"];

/// The backends of `parts` parts of one start. A store that shares files between the handles of a worker gives the
/// parts of one worker the same backend.
///
/// SlateDB's instances share nothing, and each needs a seed of its own here: with one seed and paused time two
/// instances give different files the same id, and a restore that joins the two then mixes them up. Outside a
/// simulation the ids are random.
fn backends(
    store: &str,
    objects: &Faulty,
    generation: u32,
    parts: usize,
) -> Vec<Arc<dyn StateBackend>> {
    (0_u32..)
        .take(parts)
        .map(|part| backend(store, objects, generation, part))
        .collect()
}

fn backend(store: &str, objects: &Faulty, generation: u32, part: u32) -> Arc<dyn StateBackend> {
    assert_eq!(store, "slatedb");
    let options = SlateDbOptions {
        block_cache_bytes: 1 << 20,
        max_unflushed_bytes: SlateDbOptions::MIN_UNFLUSHED_BYTES,
    };
    let next = AtomicU64::new(0);
    let high = (u128::from(generation) << 96) | (u128::from(part) << 64);
    let start = Duration::from_secs(1_000_000_000 + 100_000 * u64::from(generation));
    let backend = SlateDbBackend::new(
        StateStore::for_tests(Arc::new(objects.clone())),
        Path::from("q"),
        &options,
    )
    .with_instance_ids(move || high | u128::from(next.fetch_add(1, Ordering::Relaxed)))
    .with_simulation((u64::from(generation) << 32) | u64::from(part), start);
    Arc::new(backend)
}

/// Makes the checkpoint of `epoch` durable: the seal of a store that shares files between handles goes here.
#[expect(
    clippy::unused_async,
    reason = "the shared store's seal is awaited here"
)]
async fn seal(
    _backend: &dyn StateBackend,
    _epoch: u64,
    snapshots: Vec<StateSnapshot>,
) -> Result<Vec<StateSnapshot>, KrishivError> {
    Ok(snapshots)
}

// ---- the query ----

const OPERATORS: u32 = 2;
/// Checkpoints that stay; a query can fall back to each of them.
const RETAINED: usize = 3;
const SLOT: StateSlot = StateSlot(3);

type Rows = BTreeMap<(u32, Bytes), Bytes>;

fn namespace(operator: u32) -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(operator),
    }
}

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap_or_else(|| panic!("key group {g}"))
}

fn bounds(g: u32) -> (Bytes, Bytes) {
    (slot_start(group(g), SLOT), slot_end(group(g), SLOT))
}

/// The key groups of each of `parts` partitions.
fn split(groups: u32, parts: u32) -> Vec<Range<u32>> {
    (0..parts)
        .map(|i| i * groups / parts..(i + 1) * groups / parts)
        .collect()
}

#[derive(Debug, Clone)]
enum Write {
    Put(Bytes, Bytes),
    Delete(Bytes),
    Clear,
}

/// The writes of one key group in an epoch of a start. The first tenth of the groups ends after epoch 1; of the
/// others a third is written in each epoch, so a checkpoint names snapshots of several epochs.
fn writes(operator: u32, g: u32, groups: u32, epoch: u64, generation: u32) -> Vec<Write> {
    let tenth = u64::from(g * 10 / groups);
    if epoch > 1 && (tenth == 0 || !(tenth + epoch).is_multiple_of(3)) {
        return Vec::new();
    }
    let mut out = Vec::new();
    // The second operator drops whole groups, as an eviction does.
    if operator == 1 && epoch > 1 && (u64::from(g) + epoch).is_multiple_of(2) {
        out.push(Write::Clear);
    }
    for i in 0..3_u64 {
        let r = mix(epoch << 40 | u64::from(g) << 8 | u64::from(operator) << 4 | i);
        let key = encode_key(group(g), SLOT, &(r % 6).to_be_bytes());
        out.push(if epoch > 1 && (r >> 32).is_multiple_of(3) {
            Write::Delete(key)
        } else {
            let value = format!("generation {generation}, epoch {epoch}, {r:016x}");
            Write::Put(key, Bytes::from(value))
        });
    }
    out
}

/// A checkpoint the query may start from, and the rows it must have.
#[derive(Clone)]
struct Checkpoint {
    epoch: u64,
    /// Per operator.
    snapshots: Vec<Vec<StateSnapshot>>,
    rows: Rows,
}

struct Part {
    operator: u32,
    groups: Range<u32>,
    handle: Box<dyn StateHandle>,
}

struct Query {
    store: &'static str,
    objects: Faulty,
    groups: u32,
    parts: u32,
    generation: u32,
    /// Oldest first.
    checkpoints: Vec<Checkpoint>,
}

/// The rows a part finds at `epoch`.
async fn read(part: &Part, epoch: u64, rows: &mut Rows) -> Result<(), KrishivError> {
    let (from, to) = (bounds(part.groups.start).0, bounds(part.groups.end - 1).1);
    let found: Vec<(Bytes, Bytes)> = part
        .handle
        .scan_range(KeyRef(&from), KeyRef(&to), EpochId(epoch))
        .try_collect()
        .await?;
    rows.extend(found.into_iter().map(|(k, v)| ((part.operator, k), v)));
    Ok(())
}

impl Query {
    fn new(store: &'static str, groups: u32, parts: u32, seed: u64) -> Self {
        Self {
            store,
            objects: Faulty::new(seed),
            groups,
            parts,
            generation: 0,
            checkpoints: Vec::new(),
        }
    }

    fn check(&self, found: &Rows, want: &Rows, epoch: u64, what: &str) {
        assert!(
            found == want,
            "{}: epoch {epoch} {what} by generation {} with {} partitions has wrong rows: {} found, {} expected, first \
             difference {:?}",
            self.store,
            self.generation,
            self.parts,
            found.len(),
            want.len(),
            found
                .iter()
                .find(|(k, v)| want.get(*k) != Some(*v))
                .or_else(|| want.iter().find(|(k, _)| !found.contains_key(*k)))
        );
    }

    /// Starts from the last checkpoint, whole and with `parts` partitions, and commits `epochs` more.
    async fn run(&mut self, epochs: u64) -> Result<(), KrishivError> {
        let last = self.checkpoints.last().cloned();
        let from = last.as_ref().map_or(0, |c| c.epoch);
        let count = (OPERATORS * self.parts) as usize;
        let backends = backends(self.store, &self.objects, self.generation, count);
        let mut parts = Vec::new();
        for operator in 0..OPERATORS {
            for groups in split(self.groups, self.parts) {
                let restore = last.as_ref().map(|c| Restore {
                    epoch: EpochId(c.epoch),
                    snapshots: &c.snapshots[operator as usize],
                });
                let handle = backends[parts.len()]
                    .open(
                        &namespace(operator),
                        self.generation,
                        groups.clone(),
                        &StateSlots::new([SLOT], []),
                        restore,
                    )
                    .await?;
                parts.push(Part {
                    operator,
                    groups,
                    handle,
                });
            }
        }
        let mut rows = Rows::new();
        if let Some(last) = &last {
            for part in &parts {
                read(part, from, &mut rows).await?;
            }
            self.check(&rows, &last.rows, from, "restored");
        }
        for epoch in from + 1..=from + epochs {
            let mut snapshots = vec![Vec::new(); OPERATORS as usize];
            for part in &mut parts {
                for g in part.groups.clone() {
                    for write in writes(part.operator, g, self.groups, epoch, self.generation) {
                        apply(&mut rows, part.operator, g, &write);
                        match write {
                            Write::Put(k, v) => part.handle.put(k, v),
                            Write::Delete(k) => part.handle.delete(k),
                            Write::Clear => {
                                let (from, to) = bounds(g);
                                part.handle.delete_range(KeyRef(&from), KeyRef(&to));
                            }
                        }
                    }
                }
                // Some parts have uncommitted writes in the store when the process dies.
                if part.groups.start.is_multiple_of(2) {
                    part.handle.flush().await?;
                }
            }
            for part in &mut parts {
                let snapshot = part.handle.commit_epoch(EpochId(epoch)).await?;
                snapshots[part.operator as usize].push(snapshot);
            }
            let mut sealed = Vec::new();
            for of_operator in snapshots {
                let s = seal(&*backends[0], epoch, of_operator).await?;
                assert_eq!(
                    s.len(),
                    self.parts as usize,
                    "{}: partitions of the checkpoint",
                    self.store
                );
                sealed.push(s);
            }
            self.checkpoints.push(Checkpoint {
                epoch,
                snapshots: sealed,
                rows: rows.clone(),
            });
            let mut found = Rows::new();
            for part in &parts {
                read(part, epoch, &mut found).await?;
            }
            self.check(&found, &rows, epoch, "committed");
            self.retire(&backends, &mut parts).await?;
            // Compactions run between the epochs.
            sleep(Duration::from_secs(1)).await;
        }
        Ok(())
    }

    /// Lets the checkpoints beyond [`RETAINED`] go, in the handles and in the sweep of older starts.
    async fn retire(
        &mut self,
        backends: &[Arc<dyn StateBackend>],
        parts: &mut [Part],
    ) -> Result<(), KrishivError> {
        while self.checkpoints.len() > RETAINED {
            self.checkpoints.remove(0);
        }
        let oldest = self.checkpoints.first().map_or(0, |c| c.epoch);
        for part in parts {
            part.handle.release(EpochId(oldest.saturating_sub(1))).await;
        }
        let kept: Vec<_> = self
            .checkpoints
            .iter()
            .flat_map(|c| c.snapshots.iter().flatten().cloned())
            .collect();
        backends[0].sweep(self.generation, &kept).await?;
        Ok(())
    }

    /// One process: a start and `epochs` epochs, killed at the `nth` request if there is one. Whether it was killed.
    fn process(&mut self, epochs: u64, kill: Option<(u64, bool)>) -> bool {
        self.generation += 1;
        self.objects.revive();
        let mode = kill.map_or(Mode::Healthy, |(nth, applied)| Mode::DiesAt {
            nth,
            applied,
        });
        self.objects.set(mode);
        let objects = self.objects.clone();
        let killed = paused(async {
            tokio::select! {
                biased;
                () = objects.died() => true,
                done = self.run(epochs) => {
                    if let Err(e) = done {
                        panic!("{}: generation {}: {e:?}", self.store, self.generation);
                    }
                    false
                }
            }
        });
        self.objects.set(Mode::Healthy);
        killed
    }

    /// [`Self::process`], killed at a request that `r` picks from about as many as such a run makes. Counts the kill
    /// under the number of checkpoints made before it.
    fn killed_process(
        &mut self,
        epochs: u64,
        r: u64,
        requests: u64,
        kills: &mut BTreeMap<u64, u32>,
    ) {
        let before = self.checkpoints.last().map_or(0, |c| c.epoch);
        if self.process(
            epochs,
            Some((1 + (r >> 8) % requests, (r >> 40).is_multiple_of(2))),
        ) {
            let after = self.checkpoints.last().map_or(0, |c| c.epoch);
            *kills.entry(after - before).or_default() += 1;
        }
    }

    /// Gives up the last `n` checkpoints, but never all of them.
    fn fall_back(&mut self, n: usize) -> usize {
        let n = n.min(self.checkpoints.len().saturating_sub(1));
        self.checkpoints.truncate(self.checkpoints.len() - n);
        n
    }

    /// Every retained checkpoint is whole.
    fn verify_all(&self) {
        paused(async {
            let backend = backend(self.store, &self.objects, self.generation, u32::MAX);
            for c in &self.checkpoints {
                for s in c.snapshots.iter().flatten() {
                    if let Err(e) = backend.verify(s, VerifyDepth::Full).await {
                        panic!("{}: checkpoint {} is not whole: {e:?}", self.store, c.epoch);
                    }
                }
            }
        });
    }
}

fn apply(rows: &mut Rows, operator: u32, g: u32, write: &Write) {
    match write {
        Write::Put(k, v) => {
            rows.insert((operator, k.clone()), v.clone());
        }
        Write::Delete(k) => {
            rows.remove(&(operator, k.clone()));
        }
        Write::Clear => {
            let (from, to) = bounds(g);
            let gone: Vec<_> = rows
                .range((operator, from)..(operator, to))
                .map(|(k, _)| k.clone())
                .collect();
            for k in gone {
                rows.remove(&k);
            }
        }
    }
}

/// Runs `work` in a process of its own, in paused time; its end takes every task of the store with it.
fn paused<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap_or_else(|e| panic!("runtime: {e}"));
    runtime.block_on(work)
}

// ---- T5: recovery ----

#[test]
fn a_query_killed_at_any_request_restores_each_retained_checkpoint() {
    for store in STORES {
        let (mut kills, mut back) = (BTreeMap::new(), BTreeSet::new());
        for seed in 0..24 {
            let mut query = Query::new(store, 40, 4, seed);
            query.process(4, None);
            // Nine restarts in a row, most of them killed; some go back one or two checkpoints.
            for i in 0..9 {
                let r = mix((seed << 8) | i);
                back.insert(query.fall_back(usize::try_from(r % 4).unwrap_or(0).saturating_sub(1)));
                query.killed_process(3, r, 2_200, &mut kills);
                query.verify_all();
            }
            query.process(2, None);
        }
        println!("{store}: kills by checkpoints made before {kills:?}, back by {back:?}");
        // In the recovery, and in each epoch.
        for made in 0..3 {
            let n = kills.get(&made).copied().unwrap_or(0);
            assert!(n >= 15, "{store}: {n} kills after {made} checkpoints");
        }
        assert_eq!(back, BTreeSet::from([0, 1, 2]), "{store}");
    }
}

// ---- T6: another number of partitions ----

#[test]
fn a_query_goes_from_200_to_64_to_333_partitions() {
    for store in STORES {
        let mut query = Query::new(store, 666, 200, 1);
        query.process(4, None);
        for parts in [64, 333] {
            query.parts = parts;
            query.process(4, None);
            query.verify_all();
        }
        let of_epochs: BTreeSet<_> = query
            .checkpoints
            .iter()
            .flat_map(|c| c.snapshots.iter().flatten().map(|s| (c.epoch, s.epoch.0)))
            .collect();
        assert!(
            of_epochs.iter().any(|(checkpoint, own)| own < checkpoint),
            "{store}: no snapshot of an older epoch in {of_epochs:?}"
        );
    }
}

#[test]
fn a_rescale_from_an_older_checkpoint_survives_kills() {
    for store in STORES {
        let mut kills = BTreeMap::new();
        for seed in 100..116 {
            let mut query = Query::new(store, 60, 7, seed);
            query.process(4, None);
            for (i, parts) in [3, 20, 5, 1, 13, 7].into_iter().enumerate() {
                let r = mix((seed << 8) | i as u64);
                query.fall_back(1 + usize::try_from(r % 2).unwrap_or(0));
                query.parts = parts;
                query.killed_process(3, r, 550 * u64::from(parts), &mut kills);
                // The same number again, whole.
                query.process(3, None);
                query.verify_all();
            }
        }
        println!("{store}: kills by checkpoints made before {kills:?}");
        for made in 0..3 {
            let n = kills.get(&made).copied().unwrap_or(0);
            assert!(n >= 5, "{store}: {n} kills after {made} checkpoints");
        }
    }
}

#[test]
fn a_snapshot_newer_than_the_checkpoint_is_refused() {
    for store in STORES {
        let mut query = Query::new(store, 40, 4, 3);
        query.process(4, None);
        let [older, newer] = &query.checkpoints[1..] else {
            panic!("{} checkpoints", query.checkpoints.len());
        };
        // One part's snapshot from the next checkpoint, as a mixed-up manifest would name it.
        let mut mixed = older.snapshots[0].clone();
        let at = (0..mixed.len()).find(|i| newer.snapshots[0][*i].epoch.0 > older.epoch);
        let at = at.unwrap_or_else(|| panic!("{store}: no part was written in the last epoch"));
        mixed[at] = newer.snapshots[0][at].clone();
        let (objects, epoch) = (query.objects.clone(), EpochId(older.epoch));
        paused(async {
            for groups in [mixed[at].groups.clone(), 0..40] {
                let backend = backend(store, &objects, 9, 0);
                let restore = Some(Restore {
                    epoch,
                    snapshots: &mixed,
                });
                let slots = StateSlots::new([SLOT], []);
                let of = namespace(0);
                let opened = backend.open(&of, 9, groups.clone(), &slots, restore);
                assert!(opened.await.is_err(), "{store}: {groups:?} opened");
            }
        });
    }
}
