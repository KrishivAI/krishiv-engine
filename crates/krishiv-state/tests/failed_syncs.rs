// SPDX-License-Identifier: Apache-2.0
//! Power loss and failed syncs (T10) under a query on the state store alone: after a power loss at any sync each
//! retained checkpoint is there, and each failed sync ends the query with an error instead of a wait.
//!
//! Two operators run side by side. A value names the start that wrote it, so a row of an epoch that was given up can
//! never pass for the right one. The store is the anchored local one over `faults/disk.rs`, which knows what is on
//! disk; time is real.

#![cfg(all(feature = "slatedb", feature = "test-slatedb"))]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

#[cfg(target_os = "linux")]
#[path = "faults/disk.rs"]
mod disk;
#[path = "faults/store.rs"]
#[expect(
    dead_code,
    reason = "the objects of the other fault tests, most of whose faults are not used here"
)]
mod store;

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::{FutureExt as _, TryStreamExt as _};
use krishiv_common::error::KrishivError;
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::path::Path;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::Notify;
use tokio::time::sleep;

use self::store::{Faulty, Mode, incompressible, mix};

// ---- the store ----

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
) -> Vec<Arc<dyn StateBackend>> {
    (0_u32..)
        .take(parts)
        .map(|part| backend(store, place, generation, part))
        .collect()
}

fn backend(store: &str, place: &Place, generation: u32, part: u32) -> Arc<dyn StateBackend> {
    assert_eq!(store, "slatedb");
    let options = SlateDbOptions {
        block_cache_bytes: 1 << 20,
        max_unflushed_bytes: SlateDbOptions::MIN_UNFLUSHED_BYTES,
        ..SlateDbOptions::default()
    };
    // As krishiv-stream's recovery/state.rs builds the store of an anchored location.
    let sync = place.disk.as_ref().map(|d| d.sync());
    let objects = match sync {
        Some(sync) => StateStore::anchored(Arc::new(place.objects.clone()), place.root.clone())
            .with_synced_reads(sync),
        None => panic!("only on disk here"),
    };
    let backend = SlateDbBackend::new(objects, Path::default(), &options);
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
    disk: Option<Arc<disk::Disk>>,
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
    /// What the last sweep of this start that failed said.
    sweep_failure: Option<String>,
    /// Whether a start goes on for one more epoch when a sync failed in its last one, so that a request is left to report it.
    epoch_after_failure: bool,
    /// The epoch in which a sync of the last start failed first, as far as its loop saw it.
    failed_in: Option<u64>,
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
    fn at(place: Place, store: &'static str, groups: u32, parts: u32) -> Self {
        Self {
            store,
            place,
            groups,
            parts,
            large: 0,
            generation: 0,
            checkpoints: Vec::new(),
            sweep_failure: None,
            epoch_after_failure: false,
            failed_in: None,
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
        let backends = backends(self.store, &self.place, self.generation, count);
        let mut parts = Vec::new();
        for operator in 0..OPERATORS {
            for groups in split(self.groups, self.parts) {
                let restore = last
                    .as_ref()
                    .map_or(&[][..], |c| &c.snapshots[operator as usize]);
                let handle = backends[parts.len()]
                    .open(
                        &namespace(operator),
                        self.generation,
                        groups.clone(),
                        &StateSlots::new([slot(operator)], []),
                        Restore::for_tests(restore),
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
        let mut until = from + epochs;
        let mut epoch = from;
        while epoch < until {
            epoch += 1;
            let failed_before = self.sync_failed();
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
            if self.sync_failed() && !failed_before {
                self.failed_in = Some(epoch - from);
                if self.epoch_after_failure && epoch == until {
                    until += 1;
                }
            }
        }
        Ok(())
    }

    /// Whether the sync that the disk was told to fail has failed.
    fn sync_failed(&self) -> bool {
        #[cfg(target_os = "linux")]
        return self.place.disk.as_ref().is_some_and(|d| d.sync_failed());
        #[cfg(not(target_os = "linux"))]
        false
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
        let report = backends[0].sweep(self.generation, &kept).await?;
        if report.failed > 0 {
            self.sweep_failure = Some(report.first_failure.unwrap_or_default());
        }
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
        self.sweep_failure = None;
        self.failed_in = None;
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

// ---- T10: local files, power loss and failed syncs ----

/// A query on `disk`, in a checkpoint location of which three directories do not exist yet.
#[cfg(target_os = "linux")]
fn on_disk(disk: &Arc<disk::Disk>, store: &'static str, seed: u64) -> Query {
    let (root, power, disk) = (disk.path("a/b/c/q"), disk.power(), Arc::clone(disk));
    let of = Arc::clone(&disk);
    let connect = move || disk.connect("a/b/c/q");
    let first = connect().unwrap_or_else(|e| panic!("{e}"));
    let place = Place {
        objects: Faulty::over(first, seed),
        connect: Some(Box::new(connect)),
        power: Some(power),
        disk: Some(of),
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
    for _ in 0..2 {
        let before = disk.syncs();
        query.process(epochs, None);
        most = most.max(disk.syncs() - before);
    }
    if large > 0 {
        let steps = query.place.objects.seen().upload_steps;
        // Our own store uploads in parts only in a merge, for a row that its memory has no room for.
        assert_eq!(steps > 0, store == "slatedb", "{store}: {steps} steps");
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
#[cfg(target_os = "linux")]
#[expect(
    clippy::print_stdout,
    reason = "how the starts ended belongs in the test's output"
)]
fn failed_syncs(store: &'static str, large: usize, shard: u64, of: u64, ends_expected: bool) {
    let mut ends: BTreeMap<&str, u32> = BTreeMap::new();
    let syncs = syncs_of(store, 3, large);
    for nth in (1..=syncs).filter(|n| n % of == shard) {
        let disk = Arc::new(disk::Disk::new());
        let mut query = on_disk(&disk, store, nth);
        query.large = large;
        query.process(2, None);
        query.epoch_after_failure = true;
        disk.set_final(ends_expected);
        disk.fail_sync(nth);
        // A failed sync must be reported by a request that follows it. SlateDB's collector only logs its errors, and under load
        // it may come after the last request of the last epoch: then the start goes on for one more.
        let end = query.start(4, None);
        let failed = disk.sync_failed();
        let name = match &end {
            End::Done => match &query.sweep_failure {
                Some(_) => "reported by the sweep",
                None => "done",
            },
            End::Failed(e) => {
                assert!(failed, "{store}: sync {nth}: {e}");
                "failed"
            }
            End::Stuck => "stuck",
            End::Killed => panic!("{store}: nothing kills here"),
        };
        if failed {
            let at = disk.failed_at();
            let named = match &end {
                End::Failed(e) if e.contains("injected: the sync failed") => "names it",
                End::Failed(e) if e.contains("op timeout") => "only a timeout",
                End::Failed(_) => "does not name it",
                End::Done => match &query.sweep_failure {
                    Some(e) if e.contains("injected: the sync failed") => "names it",
                    Some(_) => "does not name it",
                    None => "-",
                },
                _ => "-",
            };
            println!(
                "fix={ends_expected} {store}: sync {nth} of {syncs}, {at}: {name}, {named}, seen in epoch {:?}",
                query.failed_in
            );
            if let (End::Failed(e), true) = (&end, named != "names it") {
                println!("TEXT fix={ends_expected} {nth}: {e}");
            }
            *ends.entry(name).or_default() += 1;
        }
        disk.set_final(true);
        disk.lose_power();
        query.verify_all();
        query.process(1, None);
        disk.lose_power();
        query.verify_all();
        query.process(1, None);
    }
    println!("{store}: starts with a failed sync, of {syncs}, ended {ends:?}");
    let stuck = ends.get("stuck").copied().unwrap_or(0);
    assert!(ends.values().sum::<u32>() >= 4, "{store}: {ends:?}");
    if ends_expected {
        assert_eq!(stuck, 0, "{store}: {ends:?}");
        assert_eq!(ends.get("done"), None, "{store}: {ends:?}");
    } else {
        assert!(stuck > 0, "the control does not wait: {ends:?}");
    }
}

#[cfg(target_os = "linux")]
fn a_power_loss_at_any_sync_keeps_each_retained_checkpoint(store: &'static str) {
    power_losses(store, 0, 300..312);
}

/// Over the 10 MiB at which SlateDB's writer changes to an upload in parts.
#[cfg(target_os = "linux")]
const LARGE_ROW: usize = 11 << 20;

#[cfg(target_os = "linux")]
fn a_power_loss_with_files_in_parts_keeps_each_retained_checkpoint(store: &'static str) {
    power_losses(store, LARGE_ROW, 320..326);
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

#[test]
fn power_loss() {
    a_power_loss_at_any_sync_keeps_each_retained_checkpoint("slatedb");
}
#[test]
fn power_loss_parts() {
    a_power_loss_with_files_in_parts_keeps_each_retained_checkpoint("slatedb");
}
#[test]
fn directories() {
    directories_of_a_start_that_died_before_their_sync_are_synced_by_the_next("slatedb");
}
#[test]
fn each_failed_sync_ends_0() {
    failed_syncs("slatedb", 0, 0, 4, true);
}
#[test]
fn each_failed_sync_ends_parts_0() {
    failed_syncs("slatedb", LARGE_ROW, 0, 16, true);
}
#[test]
fn each_failed_sync_ends_1() {
    failed_syncs("slatedb", 0, 1, 4, true);
}
#[test]
fn each_failed_sync_ends_parts_1() {
    failed_syncs("slatedb", LARGE_ROW, 5, 16, true);
}
#[test]
fn each_failed_sync_ends_2() {
    failed_syncs("slatedb", 0, 2, 4, true);
}
#[test]
fn each_failed_sync_ends_parts_2() {
    failed_syncs("slatedb", LARGE_ROW, 10, 16, true);
}
#[test]
fn each_failed_sync_ends_3() {
    failed_syncs("slatedb", 0, 3, 4, true);
}
#[test]
fn each_failed_sync_ends_parts_3() {
    failed_syncs("slatedb", LARGE_ROW, 15, 16, true);
}
#[test]
fn control_without_the_fix_waits() {
    failed_syncs("slatedb", 0, 5, 32, false);
}
