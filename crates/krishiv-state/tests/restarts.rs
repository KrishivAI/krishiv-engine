// SPDX-License-Identifier: Apache-2.0
//! Restarts of a query on the state store alone (T5 and T6 of the own store's test plan): killed at any request to the
//! object store, back to an older checkpoint, and with another number of partitions.
//!
//! Two operators run side by side. A value names the start that wrote it,
//! so a row of an epoch that was given up can never pass for the right one. The tests through a real query are in
//! krishiv-sim. As in `faults.rs`, [`backend`] and [`seal`] are all that names a store.
//!
//! Power loss and failed syncs (T10) run on the anchored local store over `faults/disk.rs`, which knows what is on disk.
//!
//! The objects are in memory and time is paused, except there and in the tests named `s3_*` (T11): they run in real time on an
//! S3-compatible server, and do nothing without one (`faults/s3.rs`).

#![cfg(all(feature = "slatedb", feature = "test-store"))]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

#[cfg(target_os = "linux")]
#[path = "faults/disk.rs"]
#[expect(
    dead_code,
    reason = "shared with failed_syncs.rs, which also syncs the files it finds"
)]
mod disk;
#[path = "faults/s3.rs"]
mod s3;
#[path = "faults/store.rs"]
#[expect(
    dead_code,
    reason = "shared with faults.rs, which uses the other faults"
)]
mod store;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::future::join_all;
use futures::{FutureExt as _, TryStreamExt as _};
use krishiv_common::error::KrishivError;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{MIN_WRITE_BUFFER_BYTES, NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutPayload};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::Notify;
use tokio::time::sleep;

use self::store::{Faulty, Mode, incompressible, mix};

// ---- the store ----

const STORES: [&str; 2] = ["slatedb", "native"];

/// The backends of `parts` parts of one start. A store that shares files between the handles of a worker gives the
/// parts of one worker the same backend.
///
/// SlateDB's instances share nothing, and each needs a seed of its own here: with one seed and paused time two
/// instances give different files the same id, and a restore that joins the two then mixes them up. Outside a
/// simulation the ids are random.
fn backends(
    store: &str,
    place: &Place,
    generation: u32,
    parts: usize,
    small_pool: bool,
) -> Vec<Arc<dyn StateBackend>> {
    if store == "native" {
        let one: Arc<dyn StateBackend> = Arc::new(native(place, generation, 0, small_pool));
        return vec![one; parts];
    }
    (0_u32..)
        .take(parts)
        .map(|part| backend(store, place, generation, part))
        .collect()
}

fn backend(store: &str, place: &Place, generation: u32, part: u32) -> Arc<dyn StateBackend> {
    if store == "native" {
        return Arc::new(native(place, generation, part, false));
    }
    assert_eq!(store, "slatedb");
    let options = SlateDbOptions {
        block_cache_bytes: 1 << 20,
        max_unflushed_bytes: SlateDbOptions::MIN_UNFLUSHED_BYTES,
        ..SlateDbOptions::default()
    };
    let objects = StateStore::for_tests(Arc::new(place.objects.clone()));
    let backend = SlateDbBackend::new(objects, place.root.clone(), &options);
    if place.real {
        return Arc::new(backend);
    }
    let next = AtomicU64::new(0);
    let high = (u128::from(generation) << 96) | (u128::from(part) << 64);
    let start = Duration::from_secs(1_000_000_000 + 100_000 * u64::from(generation));
    let backend = backend
        .with_instance_ids(move || high | u128::from(next.fetch_add(1, Ordering::Relaxed)))
        .with_simulation((u64::from(generation) << 32) | u64::from(part), start);
    Arc::new(backend)
}

/// The shared store of one process. In every second start its buffer is full after a few rows, so it spills. A small
/// pool has room for the buffer and the reserves, but not for the 48 MiB more that a merge asks for.
fn native(place: &Place, generation: u32, part: u32, small_pool: bool) -> NativeBackend {
    let files = PlainFiles::new(
        StateStore::for_tests(Arc::new(place.objects.clone())),
        place.root.clone(),
    );
    let mut memory = MemoryConfig::default();
    if small_pool {
        memory.limit = Some(MIN_WRITE_BUFFER_BYTES + (88 << 20));
        memory.spill_scratch_reserve = 0;
    }
    let pool: Arc<dyn MemoryPool> = TreePool::new(&memory);
    let options = NativeOptions {
        write_buffer_bytes: MIN_WRITE_BUFFER_BYTES,
        cache_bytes: 1 << 20,
    };
    let backend = NativeBackend::new(Arc::new(files), pool, options);
    let backend = backend.unwrap_or_else(|e| panic!("{e}"));
    let backend = if generation.is_multiple_of(2) {
        backend.with_full_buffer_at(2_000)
    } else {
        backend
    };
    if place.real {
        return backend;
    }
    let next = AtomicU64::new(0);
    let high = (u128::from(generation) << 96) | (u128::from(part) << 64);
    backend.with_store_ids(move || high | u128::from(next.fetch_add(1, Ordering::Relaxed)))
}

/// Makes the checkpoint of `epoch` durable, once for all handles of the query.
async fn seal(
    backend: &dyn StateBackend,
    epoch: u64,
    snapshots: Vec<StateSnapshot>,
) -> Result<Vec<StateSnapshot>, KrishivError> {
    backend.seal(EpochId(epoch), snapshots).await
}

/// Makes the client of a new process, which may fail as any start may.
type Connect = Box<dyn Fn() -> object_store::Result<Arc<dyn ObjectStore>>>;

/// Where the objects of a query are.
struct Place {
    objects: Faulty,
    /// `None`: all processes use the same objects in memory.
    connect: Option<Connect>,
    /// Told when the power of the disk fails, which ends the process.
    power: Option<Arc<Notify>>,
    root: Path,
    /// A server in real time, not memory in paused time.
    real: bool,
}

impl Place {
    /// The runtime of one process; its end takes every task of the store with it.
    fn runtime(&self) -> Runtime {
        let mut runtime = Builder::new_current_thread();
        runtime.enable_all().start_paused(!self.real);
        runtime.build().unwrap_or_else(|e| panic!("runtime: {e}"))
    }
}

/// How a process ended.
#[derive(Debug)]
enum End {
    Done,
    Killed,
    Failed(String),
    /// Neither an answer nor an error in ten minutes.
    Stuck,
}

// ---- the query ----

const OPERATORS: u32 = 2;
/// Checkpoints that stay; a query can fall back to each of them.
const RETAINED: usize = 3;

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

/// Each operator has its own, as the operators of one query do.
fn slot(operator: u32) -> StateSlot {
    StateSlot(3 + u16::try_from(operator).unwrap_or(0))
}

fn bounds(operator: u32, g: u32) -> (Bytes, Bytes) {
    let slot = slot(operator);
    (slot_start(group(g), slot), slot_end(group(g), slot))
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
        let key = encode_key(group(g), slot(operator), &(r % 6).to_be_bytes());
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
    place: Place,
    groups: u32,
    parts: u32,
    /// The bytes of one more row in each epoch. 0: no such row.
    large: usize,
    generation: u32,
    /// Oldest first.
    checkpoints: Vec<Checkpoint>,
    /// The requests for each epoch of the last process that was not killed.
    requests: u64,
}

/// The rows a part finds at `epoch`.
async fn read(part: &Part, epoch: u64, rows: &mut Rows) -> Result<(), KrishivError> {
    let (from, to) = (
        bounds(part.operator, part.groups.start).0,
        bounds(part.operator, part.groups.end - 1).1,
    );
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
        let place = Place {
            objects: Faulty::new(seed),
            connect: None,
            power: None,
            root: Path::from("q"),
            real: false,
        };
        Self::at(place, store, groups, parts)
    }

    fn at(place: Place, store: &'static str, groups: u32, parts: u32) -> Self {
        Self {
            store,
            place,
            groups,
            parts,
            large: 0,
            generation: 0,
            checkpoints: Vec::new(),
            requests: 0,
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
        let backends = backends(
            self.store,
            &self.place,
            self.generation,
            count,
            self.large > 0,
        );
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
                        &StateSlots::new([slot(operator)], []),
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
            let mut snapshots = Vec::new();
            for part in &mut parts {
                for g in part.groups.clone() {
                    let mut all = writes(part.operator, g, self.groups, epoch, self.generation);
                    if self.large > 0 && (part.operator, g) == (0, 1) {
                        let key = encode_key(group(g), slot(0), b"large");
                        let seed = u64::from(self.generation) << 32 | epoch;
                        all.push(Write::Put(key, incompressible(seed, self.large)));
                    }
                    for write in all {
                        apply(&mut rows, part.operator, g, &write);
                        match write {
                            Write::Put(k, v) => part.handle.put(k, v),
                            Write::Delete(k) => part.handle.delete(k),
                            Write::Clear => {
                                let (from, to) = bounds(part.operator, g);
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
                snapshots.push(part.handle.commit_epoch(EpochId(epoch)).await?);
            }
            // One seal for the whole checkpoint; the parts are in the order of their operators.
            let sealed = seal(&*backends[0], epoch, snapshots).await?;
            assert_eq!(
                sealed.len(),
                count,
                "{}: parts of the checkpoint",
                self.store
            );
            self.checkpoints.push(Checkpoint {
                epoch,
                snapshots: sealed
                    .chunks(self.parts as usize)
                    .map(<[_]>::to_vec)
                    .collect(),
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
        match self.start(epochs, kill) {
            End::Done => false,
            End::Killed => true,
            end => panic!("{}: generation {}: {end:?}", self.store, self.generation),
        }
    }

    /// [`Self::process`], which may also fail or wait without end.
    fn start(&mut self, epochs: u64, kill: Option<(u64, bool)>) -> End {
        self.generation += 1;
        self.place.objects.revive();
        let power = self.place.power.clone().unwrap_or_default();
        // The end of the process before may have left a word of its own power loss.
        let _ = power.notified().now_or_never();
        if let Some(connect) = &self.place.connect {
            // The connections of the process before went with it.
            match connect() {
                Ok(client) => self.place.objects.reconnect(client),
                Err(e) => return End::Failed(format!("{e:?}")),
            }
        }
        let mode = kill.map_or(Mode::Healthy, |(nth, applied)| Mode::DiesAt {
            nth,
            applied,
        });
        self.place.objects.set(mode);
        let objects = self.place.objects.clone();
        let runtime = self.place.runtime();
        let end = runtime.block_on(async {
            tokio::select! {
                biased;
                () = objects.died() => End::Killed,
                () = power.notified() => End::Killed,
                done = self.run(epochs) => match done {
                    Ok(()) => End::Done,
                    Err(e) => End::Failed(format!("{e:?}")),
                },
                () = sleep(Duration::from_secs(600)) => End::Stuck,
            }
        });
        drop(runtime);
        if matches!(end, End::Done) {
            self.requests = self.place.objects.requests().div_ceil(epochs);
        }
        self.place.objects.set(Mode::Healthy);
        end
    }

    /// About as many requests as a process with `epochs` epochs makes.
    fn requests_of(&self, epochs: u64) -> u64 {
        match (self.store, self.place.real) {
            // Each partition has a database of its own; on the server time does not jump, so fewer polls fit in a run.
            ("slatedb", false) => 184 * u64::from(self.parts) * epochs,
            ("slatedb", true) => 125 * u64::from(self.parts) * epochs,
            // One store for all partitions, so their number hardly matters.
            _ => self.requests * epochs,
        }
    }

    /// [`Self::process`], killed at a request that `r` picks from about as many as such a run makes. Counts the kill
    /// under the number of checkpoints made before it.
    fn killed_process(&mut self, epochs: u64, r: u64, kills: &mut BTreeMap<u64, u32>) {
        let requests = self.requests_of(epochs);
        let before = self.checkpoints.last().map_or(0, |c| c.epoch);
        if self.process(
            epochs,
            Some((1 + (r >> 8) % requests, (r >> 40).is_multiple_of(2))),
        ) {
            let after = self.checkpoints.last().map_or(0, |c| c.epoch);
            *kills.entry(after - before).or_default() += 1;
        }
    }

    /// The starts that still have objects under the root, by the generation in the name of their instances.
    fn starts_with_objects(&self) -> BTreeSet<String> {
        let found = (self.place.runtime()).block_on(listed(&*server(), &self.place.root));
        found
            .iter()
            .map(|path| {
                let mut below = path.prefix_match(&self.place.root).into_iter().flatten();
                let instance = below.find(|p| p.as_ref().starts_with('g'));
                let instance = instance.unwrap_or_else(|| panic!("{path} is of no instance"));
                let name = instance.as_ref();
                name.split('-').next().unwrap_or(name).to_owned()
            })
            .collect()
    }

    /// Gives up the last `n` checkpoints, but never all of them.
    fn fall_back(&mut self, n: usize) -> usize {
        let n = n.min(self.checkpoints.len().saturating_sub(1));
        self.checkpoints.truncate(self.checkpoints.len() - n);
        n
    }

    /// Every retained checkpoint is whole.
    fn verify_all(&mut self) {
        if let Err(e) = self.whole() {
            panic!("{}: {e}", self.store);
        }
    }

    /// Whether every retained checkpoint is whole, as a new process sees it.
    fn whole(&mut self) -> Result<(), String> {
        if let Some(connect) = &self.place.connect {
            // After a power loss the anchor of the client before is a directory that is gone.
            let client = connect().map_err(|e| format!("no client: {e:?}"))?;
            self.place.objects.reconnect(client);
        }
        self.place.runtime().block_on(async {
            let backend = backend(self.store, &self.place, self.generation, u32::MAX);
            for c in &self.checkpoints {
                for s in c.snapshots.iter().flatten() {
                    if let Err(e) = backend.verify(s, VerifyDepth::Full).await {
                        return Err(format!("checkpoint {} is not whole: {e:?}", c.epoch));
                    }
                }
            }
            Ok(())
        })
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
            let (from, to) = bounds(operator, g);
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

// ---- T5: recovery ----

#[expect(
    clippy::print_stdout,
    reason = "how many kills hit which part of a run belongs in the test's output"
)]
fn a_query_killed_at_any_request_restores_each_retained_checkpoint(store: &'static str) {
    let (mut kills, mut back) = (BTreeMap::new(), BTreeSet::new());
    for seed in 0..24 {
        let mut query = Query::new(store, 40, 4, seed);
        query.process(4, None);
        // The kills are drawn from the requests of a start that restores, which makes more than a first one.
        query.process(3, None);
        // Nine restarts in a row, most of them killed; some go back one or two checkpoints.
        for i in 0..9 {
            let r = mix((seed << 8) | i);
            back.insert(query.fall_back(usize::try_from(r % 4).unwrap_or(0).saturating_sub(1)));
            query.killed_process(3, r, &mut kills);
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
        // The shared store has one manifest for all parts, so all its snapshots are of the checkpoint's own epoch.
        assert_eq!(
            of_epochs.iter().any(|(checkpoint, own)| own < checkpoint),
            store == "slatedb",
            "{store}: snapshots of older epochs in {of_epochs:?}"
        );
    }
}

#[expect(
    clippy::print_stdout,
    reason = "how many kills hit which part of a run belongs in the test's output"
)]
fn a_rescale_from_an_older_checkpoint_survives_kills(store: &'static str) {
    let mut kills = BTreeMap::new();
    for seed in 100..116 {
        let mut query = Query::new(store, 60, 7, seed);
        query.process(4, None);
        for (i, parts) in [3, 20, 5, 1, 13, 7].into_iter().enumerate() {
            let r = mix((seed << 8) | i as u64);
            query.fall_back(1 + usize::try_from(r % 2).unwrap_or(0));
            query.parts = parts;
            query.killed_process(3, r, &mut kills);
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
        let epoch = EpochId(older.epoch);
        query.place.runtime().block_on(async {
            for groups in [mixed[at].groups.clone(), 0..40] {
                let backend = backend(store, &query.place, 9, 0);
                let restore = Some(Restore {
                    epoch,
                    snapshots: &mixed,
                });
                let slots = StateSlots::new([slot(0)], []);
                let of = namespace(0);
                let opened = backend.open(&of, 9, groups.clone(), &slots, restore);
                assert!(opened.await.is_err(), "{store}: {groups:?} opened");
            }
        });
    }
}

// ---- T10: local files, power loss and failed syncs ----

/// A query on `disk`, in a checkpoint location of which three directories do not exist yet.
#[cfg(target_os = "linux")]
fn on_disk(disk: &Arc<disk::Disk>, store: &'static str, seed: u64) -> Query {
    let (root, power, disk) = (disk.path("a/b/c/q"), disk.power(), Arc::clone(disk));
    let connect = move || disk.connect("a/b/c/q");
    let first = connect().unwrap_or_else(|e| panic!("{e}"));
    let place = Place {
        objects: Faulty::over(first, seed),
        connect: Some(Box::new(connect)),
        power: Some(power),
        root,
        real: false,
    };
    Query::at(place, store, 40, 2)
}

/// The most syncs that a start with `epochs` epochs makes, the first one or one that restores.
#[cfg(target_os = "linux")]
fn syncs_of(store: &'static str, epochs: u64, large: usize) -> u64 {
    let disk = Arc::new(disk::Disk::new());
    let mut query = on_disk(&disk, store, 1);
    query.large = large;
    let mut most = 1;
    if large > 0 {
        query.process(epochs_before(store), None);
    }
    for _ in 0..2 {
        let before = disk.syncs();
        query.process(epochs, None);
        most = most.max(disk.syncs() - before);
    }
    if large > 0 {
        let steps = query.place.objects.seen().upload_steps;
        assert!(
            steps >= 3,
            "{store}: only {steps} steps of uploads in parts"
        );
    }
    most
}

/// The power fails before any one sync, so in the middle of a request: every retained checkpoint is still whole and
/// starts a query. Between two requests there is nothing to lose, because an answered request is on disk.
#[cfg(target_os = "linux")]
#[expect(
    clippy::print_stdout,
    reason = "how the starts ended belongs in the test's output"
)]
fn power_losses(store: &'static str, large: usize, seeds: Range<u64>) {
    let (mut cuts, mut lost) = (BTreeMap::<u64, u32>::new(), 0);
    let syncs = syncs_of(store, 3, large);
    for seed in seeds {
        let disk = Arc::new(disk::Disk::new());
        let mut query = on_disk(&disk, store, seed);
        query.large = large;
        for i in 0..6 {
            let r = mix((seed << 8) | i);
            query.fall_back(usize::try_from(r % 4).unwrap_or(0).saturating_sub(1));
            let before = query.checkpoints.last().map_or(0, |c| c.epoch);
            disk.cut_power(1 + (r >> 8) % syncs);
            let end = query.start(3, None);
            let cut = disk.is_cut();
            assert!(cut || matches!(end, End::Done), "{store}: {end:?}");
            let gone = disk.lose_power();
            if cut {
                let after = query.checkpoints.last().map_or(0, |c| c.epoch);
                *cuts.entry(after - before).or_default() += 1;
                lost += u32::from(gone > 0);
            }
            query.verify_all();
        }
        query.process(2, None);
        disk.lose_power();
        query.verify_all();
        query.process(1, None);
    }
    println!(
        "{store}: power losses by checkpoints made before {cuts:?}, {lost} of them took something; {syncs} syncs in a start"
    );
    assert!(lost >= 5, "{store}: {lost} power losses took something");
    let recovering = cuts.get(&0).copied().unwrap_or(0);
    let later: u32 = cuts.range(1..).map(|(_, n)| n).sum();
    assert!(recovering >= 5 && later >= 5, "{store}: {cuts:?}");
}

/// Any one sync fails, then the power: the start ends with an error or waits, and no checkpoint it made is lost, also
/// not after a restart, one more checkpoint and a second power loss.
///
/// Up to `tries` of the syncs, evenly spread; this run takes every fourth of them, from `part` (0 to 3). Most of its
/// time is a wait, so the four parts run side by side, but as tests of their own and never as threads of one process:
/// the store limits its reads and merges per process, and a paused clock whose thread waits for a permit of a thread
/// with another clock jumps ahead, over any timeout.
#[cfg(target_os = "linux")]
#[expect(
    clippy::print_stdout,
    reason = "how the starts ended belongs in the test's output"
)]
fn failed_syncs(store: &'static str, large: usize, tries: u64, part: u64) {
    let syncs = syncs_of(store, 3, large);
    let step = syncs.div_ceil(tries);
    let mut ends: BTreeMap<&str, usize> = BTreeMap::new();
    let mine = (part..).step_by(4).map(|i| 1 + i * step);
    for nth in mine.take_while(|nth| *nth <= syncs) {
        if let Some(name) = a_start_with_a_failed_sync(store, large, nth) {
            *ends.entry(name).or_default() += 1;
        }
    }
    println!("{store}: part {part}: starts with a failed sync, of {syncs}, ended {ends:?}");
    assert!(ends.values().sum::<usize>() >= 5, "{store}: {ends:?}");
}

/// How a start ended whose `nth` sync failed, if it came to that sync. Every checkpoint is whole after it.
#[cfg(target_os = "linux")]
fn a_start_with_a_failed_sync(store: &'static str, large: usize, nth: u64) -> Option<&'static str> {
    let disk = Arc::new(disk::Disk::new());
    let mut query = on_disk(&disk, store, nth);
    query.large = large;
    query.process(if large > 0 { epochs_before(store) } else { 2 }, None);
    disk.fail_sync(nth);
    let end = query.start(3, None);
    let failed = disk.sync_failed();
    let name = match &end {
        End::Done => "done",
        End::Failed(e) => {
            assert!(failed, "{store}: sync {nth}: {e}");
            "failed"
        }
        End::Stuck => "stuck",
        End::Killed => panic!("{store}: nothing kills here"),
    };
    disk.lose_power();
    query.verify_all();
    query.process(1, None);
    disk.lose_power();
    query.verify_all();
    query.process(1, None);
    failed.then_some(name)
}

#[cfg(target_os = "linux")]
fn a_power_loss_at_any_sync_keeps_each_retained_checkpoint(store: &'static str) {
    power_losses(store, 0, 300..312);
}

#[cfg(target_os = "linux")]
fn a_failed_sync_never_loses_a_checkpoint(store: &'static str, part: u64) {
    failed_syncs(store, 0, 60, part);
}

/// The bytes of a row that makes the store upload a file in parts: over the 10 MiB at which SlateDB's writer changes to
/// it, and over the 16 MiB that a merge of our own store has for its output in a small pool.
#[cfg(target_os = "linux")]
fn large_row(store: &str) -> usize {
    if store == "native" {
        17 << 20
    } else {
        11 << 20
    }
}

/// The epochs before a start of three epochs in which the store uploads in parts. Our own store does it in a merge,
/// which waits for eight files, one of each epoch.
#[cfg(target_os = "linux")]
fn epochs_before(store: &str) -> u64 {
    if store == "native" { 6 } else { 2 }
}

#[cfg(target_os = "linux")]
fn a_power_loss_with_files_in_parts_keeps_each_retained_checkpoint(store: &'static str) {
    power_losses(store, large_row(store), 320..326);
}

#[cfg(target_os = "linux")]
fn a_failed_sync_with_files_in_parts_never_loses_a_checkpoint(store: &'static str, part: u64) {
    failed_syncs(store, large_row(store), 30, part);
}

/// The first start makes the directories of the checkpoint location and ends at one of its first syncs. The next start
/// finds them and has to sync them: how many of its first checkpoints a power loss takes.
#[cfg(target_os = "linux")]
fn lost_below_unsynced_directories(store: &'static str, trust: bool) -> u32 {
    let mut lost = 0;
    for nth in 1..=syncs_of(store, 1, 0).min(12) {
        let disk = Arc::new(disk::Disk::new());
        let mut query = on_disk(&disk, store, nth);
        if trust {
            disk.trust_directories();
        }
        disk.fail_sync(nth);
        let end = query.start(1, None);
        assert!(disk.sync_failed(), "{store}: sync {nth} never came");
        assert!(!matches!(end, End::Killed), "{store}: nothing kills here");
        query.checkpoints.clear();
        query.process(1, None);
        disk.lose_power();
        lost += u32::from(query.whole().is_err());
    }
    lost
}

#[cfg(target_os = "linux")]
fn directories_of_a_start_that_died_before_their_sync_are_synced_by_the_next(store: &'static str) {
    assert_eq!(lost_below_unsynced_directories(store, false), 0, "{store}");
    // The control: without that sync the same power loss does take checkpoints.
    let lost = lost_below_unsynced_directories(store, true);
    assert!(lost > 0, "{store}: the disk loses nothing");
}

// ---- T11: a real S3-compatible server ----

/// A new client of the server for each process.
fn clients() -> Option<Connect> {
    Some(Box::new(|| Ok(server())))
}

fn server() -> Arc<dyn ObjectStore> {
    s3::connect().unwrap_or_else(|| panic!("KRISHIV_TEST_S3_ENDPOINT is gone"))
}

/// A directory of the bucket that no other run uses.
fn own_root(test: &str) -> Path {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.map_or(0, |d| d.as_nanos());
    Path::from(format!("{test}-{}-{now}", std::process::id()))
}

/// What the state store relies on: one of many creators of an object wins, and reads and listings show a write or a
/// delete as soon as it is answered.
#[test]
fn s3_creates_once_and_shows_each_change_at_once() {
    let Some(store) = s3::connect() else { return };
    let root = own_root("contract");
    let runtime = Builder::new_multi_thread().enable_all().build();
    let runtime = runtime.unwrap_or_else(|e| panic!("runtime: {e}"));
    runtime.block_on(async {
        for round in 0..20 {
            let path = root.clone().join(format!("{round:020}.manifest"));
            let creators = (0..16).map(|i| {
                let (store, path) = (Arc::clone(&store), path.clone());
                tokio::spawn(async move {
                    let body = PutPayload::from(format!("creator {i}"));
                    store.put_opts(&path, body, PutMode::Create.into()).await
                })
            });
            let mut winners = Vec::new();
            for (i, done) in join_all(creators).await.into_iter().enumerate() {
                match done.unwrap_or_else(|e| panic!("creator {i}: {e}")) {
                    Ok(_) => winners.push(i),
                    Err(object_store::Error::AlreadyExists { .. }) => {}
                    Err(e) => panic!("round {round}, creator {i}: {e:?}"),
                }
            }
            assert_eq!(winners.len(), 1, "round {round}: winners {winners:?}");
            let found = store.get(&path).await.unwrap_or_else(|e| panic!("{e}"));
            let found = found.bytes().await.unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(found, format!("creator {}", winners[0]), "round {round}");
        }
        for i in 0..200 {
            let path = root.clone().join("list").join(format!("{i:03}"));
            let body = PutPayload::from(format!("{i}"));
            store
                .put(&path, body)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            assert!(
                listed(&*store, &root).await.contains(&path),
                "{path} after its write"
            );
            if i % 2 == 0 {
                store.delete(&path).await.unwrap_or_else(|e| panic!("{e}"));
                assert!(
                    !listed(&*store, &root).await.contains(&path),
                    "{path} after its delete"
                );
                let gone = store.get(&path).await;
                assert!(
                    matches!(gone, Err(object_store::Error::NotFound { .. })),
                    "{path} after its delete: {gone:?}"
                );
            }
        }
    });
}

async fn listed(store: &dyn ObjectStore, under: &Path) -> BTreeSet<Path> {
    let found: Result<_, _> = store
        .list(Some(under))
        .map_ok(|o| o.location)
        .try_collect()
        .await;
    found.unwrap_or_else(|e| panic!("list {under}: {e}"))
}

/// T5 on the server: nine restarts in a row, killed at any request, back by up to two checkpoints; then a rescale.
#[expect(
    clippy::print_stdout,
    reason = "how many kills hit which part of a run belongs in the test's output"
)]
fn s3_a_killed_and_rescaled_query_restores_each_retained_checkpoint(store: &'static str) {
    let Some(data) = s3::connect() else { return };
    let (mut kills, mut back) = (BTreeMap::new(), BTreeSet::new());
    for seed in 200..204 {
        let place = Place {
            objects: Faulty::over(Arc::clone(&data), seed),
            connect: clients(),
            power: None,
            root: own_root("restarts"),
            real: true,
        };
        let mut query = Query::at(place, store, 40, 4);
        query.process(3, None);
        for i in 0..9 {
            let r = mix((seed << 8) | i);
            back.insert(query.fall_back(usize::try_from(r % 4).unwrap_or(0).saturating_sub(1)));
            query.killed_process(3, r, &mut kills);
            query.verify_all();
        }
        for parts in [2, 9] {
            query.parts = parts;
            query.process(3, None);
            query.verify_all();
        }
    }
    println!("{store}: kills by checkpoints made before {kills:?}, back by {back:?}");
    let recovering = kills.get(&0).copied().unwrap_or(0);
    let later: u32 = kills.range(1..).map(|(_, n)| n).sum();
    assert!(recovering >= 5 && later >= 5, "{store}: kills {kills:?}");
    assert_eq!(back, BTreeSet::from([0, 1, 2]), "{store}");
}

/// Starts that were killed and whose checkpoints were all given up leave no object behind once a later start sweeps.
#[test]
fn s3_a_sweep_removes_every_object_of_the_starts_given_up() {
    let Some(data) = s3::connect() else { return };
    for store in STORES {
        let place = Place {
            objects: Faulty::over(Arc::clone(&data), 1),
            connect: clients(),
            power: None,
            root: own_root("garbage"),
            real: true,
        };
        let mut query = Query::at(place, store, 40, 4);
        query.process(3, None);
        // Two more epochs keep the third checkpoint; the first two may go.
        let first = query.checkpoints.split_off(RETAINED - 1);
        query.checkpoints.clone_from(&first);
        let mut kills = BTreeMap::new();
        for i in 0..6 {
            query.killed_process(2, mix(i), &mut kills);
            query.checkpoints.clone_from(&first);
        }
        assert!(kills.values().sum::<u32>() >= 3, "{store}: kills {kills:?}");
        let before = query.starts_with_objects();
        assert!(
            before.len() > 2,
            "{store}: no garbage to remove, only {before:?}"
        );
        query.process(3, None);
        let last = format!("g{}", query.generation);
        // The last start may still read files of the first one, which it was restored from.
        let left = query.starts_with_objects();
        assert!(
            left.contains(&last) && left.iter().all(|g| *g == last || g == "g1"),
            "{store}: objects of {left:?} are left, of {before:?} before the sweep of {last}"
        );
        query.verify_all();
    }
}

/// The long tests, one for each store, so that the stores run at the same time.
macro_rules! for_each_store {
    ($($(#[$when:meta])* $test:ident),* $(,)?) => {
        mod on_slatedb {
            $($(#[$when])* #[test] fn $test() { super::$test("slatedb"); })*
        }
        mod on_native {
            $($(#[$when])* #[test] fn $test() { super::$test("native"); })*
        }
    };
}

for_each_store!(
    a_query_killed_at_any_request_restores_each_retained_checkpoint,
    a_rescale_from_an_older_checkpoint_survives_kills,
    s3_a_killed_and_rescaled_query_restores_each_retained_checkpoint,
    #[cfg(target_os = "linux")]
    a_power_loss_at_any_sync_keeps_each_retained_checkpoint,
    #[cfg(target_os = "linux")]
    a_power_loss_with_files_in_parts_keeps_each_retained_checkpoint,
    #[cfg(target_os = "linux")]
    directories_of_a_start_that_died_before_their_sync_are_synced_by_the_next,
);

/// Tests in four parts, each a process of its own under nextest.
#[cfg(target_os = "linux")]
macro_rules! in_four_parts {
    ($($test:ident),* $(,)?) => {
        $(mod $test {
            #[test] fn on_slatedb_1() { super::$test("slatedb", 0); }
            #[test] fn on_slatedb_2() { super::$test("slatedb", 1); }
            #[test] fn on_slatedb_3() { super::$test("slatedb", 2); }
            #[test] fn on_slatedb_4() { super::$test("slatedb", 3); }
            #[test] fn on_native_1() { super::$test("native", 0); }
            #[test] fn on_native_2() { super::$test("native", 1); }
            #[test] fn on_native_3() { super::$test("native", 2); }
            #[test] fn on_native_4() { super::$test("native", 3); }
        })*
    };
}

#[cfg(target_os = "linux")]
in_four_parts!(
    a_failed_sync_never_loses_a_checkpoint,
    a_failed_sync_with_files_in_parts_never_loses_a_checkpoint,
);
