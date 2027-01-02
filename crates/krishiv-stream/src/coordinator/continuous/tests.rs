// SPDX-License-Identifier: Apache-2.0
//! The continuous loop over a fake io and a logging store, on a paused clock.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{
    EpochId, SourceEntry, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
};
use tokio::sync::{Notify, mpsc};

use super::{ContinuousLoop, ContinuousStart};
use crate::ack::BarrierAck;
use crate::checkpoint_file::WriterId;
use crate::coordinator::cadence::{Cadence, Profile};
use crate::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use crate::coordinator::log_position::Held;
use crate::coordinator::retention::{Inherited, Retention};
use crate::coordinator::run::{EpochOutcome, LoopConfig, Resume};
use crate::coordinator::store::{CheckpointStore, MemoryCheckpointStore, PutOutcome};
use crate::coordinator::watermark::WatermarkTracker;
use crate::log_entry::{EntryBody, EntryHeader, LOG_DIR, decode_entry, entry_path, entry_slot};
use crate::manifest::Manifest;
use crate::manifest::tests::sample_at;
use crate::marker::marker_path;
use crate::record::{EpochCut, RecordHeader, cut_path, decode_record, record_path};
use crate::source::{ReadLimit, ReadUnit};
use crate::task::SourceControl;

/// The start entry every test loop claims to run under.
const START_SLOT: u64 = 3;

const GEN: u32 = 1;

fn task(partition: u32) -> TaskId {
    TaskId {
        fragment: 0,
        partition,
    }
}

fn split(n: u32) -> SourceSplit {
    SourceSplit {
        source: SourceId(0),
        split: SplitId::new(&format!("s{n}")),
    }
}

fn off(n: u8) -> SourceOffset {
    SourceOffset {
        version: 1,
        bytes: Arc::from(vec![n]),
    }
}

fn unit(split: &SourceSplit, index: u32) -> ReadUnit {
    ReadUnit {
        split: split.split.clone(),
        index,
        version: 1,
        descriptor: Arc::from(Vec::new()),
    }
}

fn ack(
    epoch: EpochId,
    task: TaskId,
    positions: Vec<(SourceSplit, ReadUnit, SourceOffset)>,
) -> BarrierAck {
    BarrierAck {
        epoch,
        generation: GEN,
        task,
        source_positions: positions,
        event_time: Vec::new(),
        watermarks: Vec::new(),
        split_watermarks: Vec::new(),
        ended_splits: Vec::new(),
        new_splits: Vec::new(),
        state: Vec::new(),
        prepared: Vec::new(),
        rows_in: 0,
        rows_out: 0,
        late_rows: Vec::new(),
        key_load: Vec::new(),
        future_rows: Vec::new(),
        bad_records: 0,
        source_gaps: Vec::new(),
    }
}

type Log = Arc<Mutex<Vec<String>>>;

fn note(log: &Log, line: String) {
    if let Ok(mut log) = log.lock() {
        log.push(line);
    }
}

fn lines(log: &Log) -> Vec<String> {
    log.lock().map(|l| l.clone()).unwrap_or_default()
}

fn index_of(log: &[String], line: &str) -> usize {
    log.iter()
        .position(|l| l == line)
        .unwrap_or_else(|| panic!("{line:?} not in {log:?}"))
}

/// The memory store, logging each landed put; a put at a held path waits for `release`.
struct LogStore {
    inner: MemoryCheckpointStore,
    log: Log,
    held: Mutex<BTreeSet<String>>,
    release: Notify,
}

impl LogStore {
    fn new(log: Log) -> Self {
        Self {
            inner: MemoryCheckpointStore::new(),
            log,
            held: Mutex::new(BTreeSet::new()),
            release: Notify::new(),
        }
    }

    fn hold(&self, path: String) {
        if let Ok(mut held) = self.held.lock() {
            let _new = held.insert(path);
        }
    }

    fn release_all(&self) {
        if let Ok(mut held) = self.held.lock() {
            held.clear();
        }
        self.release.notify_waiters();
    }

    fn is_held(&self, path: &str) -> bool {
        self.held.lock().is_ok_and(|h| h.contains(path))
    }
}

impl CheckpointStore for LogStore {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        Box::pin(async move {
            while self.is_held(path) {
                self.release.notified().await;
            }
            let outcome = self.inner.put_if_absent(path, bytes).await;
            note(&self.log, format!("put {path}"));
            outcome
        })
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        self.inner.read(path)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        self.inner.list(prefix)
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.inner.delete(path)
    }
}

/// One `read_units` call: the split, its units' start and end.
type Read = (SourceSplit, SourceOffset, Option<SourceOffset>);

mod commit_retry;

/// One ack a fake manifest got: its task partition and its positions' splits.
type ManifestAck = (u32, Vec<SourceSplit>);

/// The sinks' commit takes `commit_takes` and a seal `seal_takes` on the paused clock.
struct FakeWriter {
    log: Log,
    commit_takes: Duration,
    seal_takes: Duration,
    /// The epoch whose seal fails.
    seal_fails: Option<EpochId>,
    /// Per manifest built: its epoch and, per ack, the task partition and its positions' splits.
    manifests: Mutex<Vec<(u64, Vec<ManifestAck>)>>,
    /// Per manifest built, by epoch: the ended splits it was given (S0 §5.5).
    ended: Mutex<BTreeMap<u64, BTreeSet<SourceSplit>>>,
    /// The errors of the next commits, the last one first.
    failures: Mutex<Vec<KrishivError>>,
}

impl CheckpointWriter for FakeWriter {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        ended_splits: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        if let Ok(mut ended) = self.ended.lock() {
            let _old = ended.insert(epoch.0, ended_splits.clone());
        }
        if let Ok(mut manifests) = self.manifests.lock() {
            let tasks = acks
                .iter()
                .map(|a| {
                    let splits = a.source_positions.iter().map(|(s, _, _)| s.clone());
                    (a.task.partition, splits.collect())
                })
                .collect();
            manifests.push((epoch.0, tasks));
        }
        let mut ended: BTreeMap<SourceId, Vec<SplitId>> = BTreeMap::new();
        for split in ended_splits {
            let splits = ended.entry(split.source).or_default();
            splits.push(split.split.clone());
        }
        Ok(Manifest {
            generation: acks.first().map_or(GEN, |a| a.generation),
            ended_splits: ended,
            ..sample_at(epoch)
        })
    }

    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>, KrishivError>> {
        Box::pin(async move {
            note(&self.log, format!("seal start {}", epoch.0));
            tokio::time::sleep(self.seal_takes).await;
            if self.seal_fails == Some(epoch) {
                return Err(InternalError {
                    message: "the seal failed".to_owned(),
                }
                .into());
            }
            note(&self.log, format!("seal end {}", epoch.0));
            Ok(snapshots)
        })
    }

    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            note(&self.log, format!("commit start {}", epoch.0));
            tokio::time::sleep(self.commit_takes).await;
            if let Some(error) = self.failures.lock().ok().and_then(|mut f| f.pop()) {
                note(&self.log, format!("commit failed {}", epoch.0));
                return Err(error);
            }
            note(&self.log, format!("commit end {}", epoch.0));
            Ok(())
        })
    }
}

struct NoHook;

impl BatchSinkHook for NoHook {
    fn call(
        &self,
        _epoch: EpochId,
        _txns: Vec<crate::sink::PreparedTxn>,
    ) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }

    fn cancel(&self, _epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
}

/// One source with splits `s0` and `s1`. A `BarrierRequest` is acked after `ack_takes` while
/// `auto_ack`, each task reporting the position `epoch + 1` for its splits' units.
struct FakeIo {
    tx: mpsc::UnboundedSender<CoordinatorEvent>,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<CoordinatorEvent>>,
    log: Log,
    auto_ack: AtomicBool,
    ack_takes: Duration,
    requests: AtomicUsize,
    owned: Mutex<BTreeMap<TaskId, Vec<SourceSplit>>>,
    /// Per epoch, a split the first ack of that epoch reports as found (`new_splits`).
    finds: Mutex<BTreeMap<u64, SourceSplit>>,
    /// Splits `splits` lists besides `s0` and `s1` once that many barrier requests were sent,
    /// counted per task (added to the source while the query runs).
    added: Mutex<Vec<(usize, SourceSplit)>>,
    /// Each request's new units: (request epoch, task partition, split).
    assigned: Mutex<Vec<(u64, u32, SourceSplit)>>,
    /// Per request epoch, a task partition that answers it with `Ended` (R15).
    ends: Mutex<BTreeMap<u64, u32>>,
    /// Each `read_units` call: the split, where its units start and where they end (`None`:
    /// open-ended).
    reads: Mutex<Vec<Read>>,
    /// Per request epoch, a split its acks report ended (it is read no more after it).
    split_ends: Mutex<BTreeMap<u64, SourceSplit>>,
    /// What `initial_offset` answers (the source's latest moves while a query is down).
    initial: Mutex<SourceOffset>,
    /// `initial_offset` calls.
    initial_asked: AtomicUsize,
    /// Every `source_committed` call.
    told: Mutex<Vec<(EpochId, Offsets)>>,
    /// What `source_committed` does from this epoch on.
    told_ends: Mutex<Option<(EpochId, ToldEnd)>>,
    destructive: AtomicBool,
    writer: FakeWriter,
    hook: Option<NoHook>,
}

/// How a `source_committed` call ends the run.
#[derive(Clone, Copy)]
enum ToldEnd {
    /// It queues a cancel and never returns.
    Cancel,
    Error,
}

impl FakeIo {
    fn new(log: &Log) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            tx,
            rx: tokio::sync::Mutex::new(rx),
            log: Arc::clone(log),
            auto_ack: AtomicBool::new(true),
            ack_takes: Duration::ZERO,
            requests: AtomicUsize::new(0),
            owned: Mutex::new(BTreeMap::new()),
            finds: Mutex::new(BTreeMap::new()),
            added: Mutex::new(Vec::new()),
            assigned: Mutex::new(Vec::new()),
            ends: Mutex::new(BTreeMap::new()),
            reads: Mutex::new(Vec::new()),
            split_ends: Mutex::new(BTreeMap::new()),
            initial: Mutex::new(off(0)),
            initial_asked: AtomicUsize::new(0),
            told: Mutex::new(Vec::new()),
            told_ends: Mutex::new(None),
            destructive: AtomicBool::new(false),
            writer: FakeWriter {
                log: Arc::clone(log),
                commit_takes: Duration::ZERO,
                seal_takes: Duration::ZERO,
                seal_fails: None,
                manifests: Mutex::new(Vec::new()),
                ended: Mutex::new(BTreeMap::new()),
                failures: Mutex::default(),
            },
            hook: None,
        }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    fn owns(&self, start: &ContinuousStart) {
        if let Ok(mut owned) = self.owned.lock() {
            for (task, units) in &start.units {
                owned.insert(*task, units.iter().map(|(s, _)| s.clone()).collect());
            }
        }
    }
}

impl CoordinatorIo for FakeIo {
    fn send(&self, task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<(), KrishivError>> {
        if let SourceControl::BarrierRequest {
            epoch,
            kind,
            next,
            units,
            at_units_end,
        } = &msg
        {
            let _n = self.requests.fetch_add(1, Ordering::SeqCst);
            note(
                &self.log,
                format!(
                    "request {} {:?} next {} to {}{}",
                    epoch.0,
                    kind,
                    next.epoch.0,
                    task.partition,
                    if *at_units_end { " at units end" } else { "" }
                ),
            );
            if self.auto_ack.load(Ordering::SeqCst) {
                let owned = self
                    .owned
                    .lock()
                    .map(|o| o.get(&task).cloned().unwrap_or_default())
                    .unwrap_or_default();
                let at = u8::try_from(epoch.0 + 1).unwrap_or(u8::MAX);
                let positions = owned
                    .into_iter()
                    .map(|s| {
                        let u = unit(&s, 0);
                        (s, u, off(at))
                    })
                    .collect();
                let mut acked = ack(*epoch, task, positions);
                if let (Ok(ends), Ok(mut owned)) = (self.split_ends.lock(), self.owned.lock())
                    && let Some(ended) = ends.get(&epoch.0)
                    && let Some(owned) = owned.get_mut(&task)
                    && owned.contains(ended)
                {
                    acked.ended_splits.push(ended.clone());
                    owned.retain(|s| s != ended);
                }
                if let Ok(mut finds) = self.finds.lock()
                    && let Some(found) = finds.remove(&epoch.0)
                {
                    acked.new_splits.push(found);
                }
                let ends = self
                    .ends
                    .lock()
                    .is_ok_and(|e| e.get(&epoch.0) == Some(&task.partition));
                let event = if ends {
                    CoordinatorEvent::Ended(acked)
                } else {
                    CoordinatorEvent::Ack(acked)
                };
                if self.ack_takes.is_zero() {
                    let _sent = self.tx.send(event);
                } else {
                    let line = format!("acked {}", epoch.0);
                    let (tx, log, takes) = (self.tx.clone(), Arc::clone(&self.log), self.ack_takes);
                    let _task = tokio::spawn(async move {
                        tokio::time::sleep(takes).await;
                        note(&log, line);
                        let _sent = tx.send(event);
                    });
                }
            }
            // As the real task: `Barrier(epoch)` is cut first, the new units open after it.
            if let (Ok(mut assigned), Ok(mut owned)) = (self.assigned.lock(), self.owned.lock()) {
                for (s, _) in units {
                    assigned.push((epoch.0, task.partition, s.clone()));
                    let owned = owned.entry(task).or_default();
                    if !owned.contains(s) {
                        owned.push(s.clone());
                    }
                }
            }
        }
        Box::pin(async { Ok(()) })
    }

    fn next_event(&self) -> BoxFuture<'_, CoordinatorEvent> {
        Box::pin(async move {
            match self.rx.lock().await.recv().await {
                Some(event) => event,
                None => std::future::pending().await,
            }
        })
    }

    fn initial_offset<'a>(
        &'a self,
        _split: &'a SourceSplit,
        _at_start: bool,
    ) -> BoxFuture<'a, Result<SourceOffset, KrishivError>> {
        let _n = self.initial_asked.fetch_add(1, Ordering::SeqCst);
        let at = self.initial.lock().map_or_else(|_| off(0), |a| a.clone());
        Box::pin(async move { Ok(at) })
    }

    fn latest_offset<'a>(
        &'a self,
        _source: SourceId,
        _start: &'a Offsets,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        Box::pin(async { Ok(Offsets::new()) })
    }

    fn splits(&self, _source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>> {
        let mut listed = vec![split(0), split(1)];
        if let Ok(added) = self.added.lock() {
            let sent = self.requests();
            listed.extend(
                added
                    .iter()
                    .filter(|(n, _)| sent >= *n)
                    .map(|(_, s)| s.clone()),
            );
        }
        Box::pin(async move { Ok(listed) })
    }

    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, KrishivError>> {
        if let Ok(mut reads) = self.reads.lock() {
            reads.push((split.clone(), from.clone(), to.cloned()));
        }
        Box::pin(async move { Ok(vec![unit(split, 0)]) })
    }

    fn combine_positions(
        &self,
        _split: &SourceSplit,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        Ok(units.last().map_or_else(|| off(0), |(_, o)| o.clone()))
    }

    fn source_committed<'a>(
        &'a self,
        _source: SourceId,
        epoch: EpochId,
        offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            note(&self.log, format!("told {}", epoch.0));
            if let Ok(mut told) = self.told.lock() {
                told.push((epoch, offsets.clone()));
            }
            let end = self.told_ends.lock().ok().and_then(|e| *e);
            match end.filter(|(from, _)| epoch >= *from) {
                Some((_, ToldEnd::Cancel)) => {
                    let _sent = self.tx.send(CoordinatorEvent::Cancel);
                    std::future::pending().await
                }
                Some((_, ToldEnd::Error)) => Err(InternalError {
                    message: "cleanup failed".to_owned(),
                }
                .into()),
                None => Ok(()),
            }
        })
    }

    fn committed_is_destructive(&self, _source: SourceId) -> bool {
        self.destructive.load(Ordering::SeqCst)
    }

    fn batch_sink(&self) -> Option<&dyn BatchSinkHook> {
        self.hook.as_ref().map(|h| h as &dyn BatchSinkHook)
    }

    fn writer(&self) -> &dyn CheckpointWriter {
        &self.writer
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// The slot of each checkpoint in `store`'s log, by its epoch.
fn checkpoints(store: &LogStore) -> BTreeMap<EpochId, u64> {
    // The hints are in a folder whose name starts the same.
    let dir = format!("{LOG_DIR}/");
    let names = store.inner.list(&dir).now_or_never().unwrap().unwrap();
    names
        .iter()
        .map(|path| {
            let entry = decode_entry(&store.inner.get(path).unwrap()).unwrap();
            let slot = entry_slot(path.rsplit('/').next().unwrap()).unwrap();
            (EpochId(entry.header.epoch.unwrap()), slot)
        })
        .collect()
}

/// The newest slot of `store`'s log: a resumed run writes after it.
fn log_end(store: &LogStore) -> u64 {
    checkpoints(store)
        .into_values()
        .next_back()
        .unwrap_or(START_SLOT)
}

fn config() -> LoopConfig {
    LoopConfig {
        generation: GEN,
        writer: WriterId([7; 16]),
        start_slot: START_SLOT,
        start_header: EntryHeader::start(None, None, GEN),
        sources: vec![SourceEntry {
            id: SourceId(0),
            name: None,
        }],
        tasks: vec![task(0), task(1)],
        task_sources: BTreeMap::new(),
        aligned_tasks: Vec::new(),
        limit: ReadLimit::All,
        conf: BTreeMap::new(),
        commit_every: 1,
        close_timeout: Duration::from_secs(10),
        commit_retry: Duration::from_secs(60),
        previous: None,
        cancel_grace_period: Duration::from_secs(30),
        destructive_hold_back: false,
        released: crate::ReleasedThrough::default(),
    }
}

/// A 1 s epoch interval; `checkpoint` the checkpoint interval.
fn cadence(checkpoint: Duration, max_in_flight: u32, commit_every: u32) -> Cadence {
    Cadence {
        profile: Profile::Continuous,
        epoch_interval: Duration::from_secs(1),
        epoch_ceiling: Duration::from_secs(1),
        checkpoint_interval: checkpoint,
        commit_every,
        max_in_flight_checkpoints: max_in_flight,
        max_epoch_attempts: 3,
        cancel_grace_period: Duration::from_secs(30),
        close_timeout: Duration::from_secs(10),
        commit_retry: Duration::from_secs(60),
    }
}

fn new_loop<'a>(io: &'a FakeIo, store: &'a LogStore, cadence: &Cadence) -> ContinuousLoop<'a> {
    ContinuousLoop::new(
        io,
        store,
        config(),
        cadence,
        WatermarkTracker::continuous([]),
        EpochId::FIRST,
    )
}

async fn started(lp: &mut ContinuousLoop<'_>, io: &FakeIo) -> ContinuousStart {
    let start = lp
        .start(&Offsets::new(), 1_000)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| panic!("the start failed"));
    io.owns(&start);
    start
}

/// Runs the loop for `for_` on the paused clock, then drops it mid-run.
async fn run_for(lp: &mut ContinuousLoop<'_>, for_: Duration) {
    let outcome = tokio::time::timeout(for_, lp.run()).await;
    assert!(outcome.is_err(), "the loop ended early: {outcome:?}");
}

#[tokio::test(start_paused = true)]
async fn the_start_creates_e0s_record_and_hands_each_task_an_open_ended_unit() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let start = started(&mut lp, &io).await;
    assert_eq!(start.context.epoch, EpochId::FIRST);
    assert_eq!(start.context.batch_timestamp_us, 1_000);
    let per_task: Vec<usize> = start.units.values().map(Vec::len).collect();
    assert_eq!(
        per_task,
        vec![1, 1],
        "each task reads one of the two splits"
    );
    let bytes = store.inner.get(&record_path(EpochId::FIRST));
    let record = decode_record(EpochId::FIRST, &bytes.unwrap_or_default()).map(|d| d.body);
    let record = record.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(record.end_offsets, None, "a continuous record has no end");
    assert_eq!(
        record.start_offsets.len(),
        2,
        "both starts resolved once (R2)"
    );
    assert!(
        !record.checkpoint,
        "e0's barrier comes before any checkpoint interval"
    );
    assert_eq!(io.requests(), 0, "no barrier before the first tick");
}

#[tokio::test(start_paused = true)]
async fn each_request_follows_the_landed_record_of_the_next_epoch() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(3_500)).await;
    let log = lines(&log);
    for e in 0..3_u64 {
        let record = index_of(&log, &format!("put {}", record_path(EpochId(e + 1))));
        let request = index_of(&log, &format!("request {e} EpochOnly next {} to 0", e + 1));
        assert!(
            record < request,
            "R10: record {} before request {e}: {log:?}",
            e + 1
        );
    }
    assert_eq!(io.requests(), 6, "three ticks, two tasks each");
}

#[tokio::test(start_paused = true)]
async fn the_cut_file_holds_each_splits_barrier_position() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(2_500)).await;
    let bytes = store.inner.get(&cut_path(EpochId(1))).unwrap_or_default();
    let cut = EpochCut::decode(EpochId(1), &bytes).map(|d| d.body);
    let cut = cut.unwrap_or_else(|e| panic!("{e}"));
    let expected: BTreeMap<SourceSplit, SourceOffset> =
        [(split(0), off(2)), (split(1), off(2))].into();
    assert_eq!(cut.epoch, EpochId(1));
    assert_eq!(cut.positions, expected);
    assert!(
        !checkpoints(&store).contains_key(&EpochId(1)),
        "an EpochOnly epoch has no manifest"
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_sink_commit_does_not_delay_epoch_only_barriers() {
    // T11: a 5 s commit, a 1 s interval, a checkpoint every 3 s.
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.commit_takes = Duration::from_secs(5);
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(3), 4, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(8_500)).await;
    let log = lines(&log);
    let commit_start = index_of(&log, "commit start 3");
    let during = log[commit_start..]
        .iter()
        .take_while(|l| *l != "commit end 3")
        .filter(|l| l.starts_with("request") && l.ends_with("to 0"))
        .count();
    assert!(during >= 4, "barriers went on during the commit: {log:?}");
    assert_eq!(io.requests(), 16, "one barrier a second, two tasks");
}

#[tokio::test(start_paused = true)]
async fn requests_wait_at_max_in_flight_checkpoints_and_resume_when_durable() {
    // T16: `maxInFlightCheckpoints` 1, `commitEveryCheckpoints` 3, a checkpoint every barrier
    // after e0.
    let log = Log::default();
    let io = FakeIo::new(&log);
    let store = Arc::new(LogStore::new(Arc::clone(&log)));
    // The first checkpoint, e1.
    store.hold(entry_path(START_SLOT + 1));
    let cadence = cadence(Duration::from_secs(1), 1, 3);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    let (held, held_log) = (Arc::clone(&store), Arc::clone(&log));
    let _release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(5_500)).await;
        note(&held_log, "released".to_owned());
        held.release_all();
    });
    run_for(&mut lp, Duration::from_secs(12)).await;
    // e2's barrier was due at 3 s and held to 5.5 s: the ticks at 4 s and 5 s started nothing.
    assert_eq!(lp.held_ticks(), 2);
    let log = lines(&log);
    let released = index_of(&log, "released");
    let requests = |lines: &[String]| lines.iter().filter(|l| l.starts_with("request")).count();
    // e0 (EpochOnly) and e1 (a checkpoint whose manifest hangs) were requested; e2 waited.
    assert_eq!(requests(&log[..released]), 4, "{log:?}");
    assert!(requests(&log[released..]) > 4, "requests resumed: {log:?}");
    let _marker = index_of(&log, &format!("put {}", marker_path(EpochId(3))));
}

#[tokio::test(start_paused = true)]
async fn at_most_64_barriers_wait_for_their_acks() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    io.auto_ack.store(false, Ordering::SeqCst);
    let cadence = cadence(Duration::from_secs(3_600), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_secs(100)).await;
    assert_eq!(io.requests(), 2 * 64, "the 65th barrier waits (R11)");
    assert!(lp.held_ticks() >= 34, "{} ticks held", lp.held_ticks());
}

#[tokio::test(start_paused = true)]
async fn a_cancel_ends_the_run_and_later_calls_are_refused() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    let tx = io.tx.clone();
    let _cancel = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        let _sent = tx.send(CoordinatorEvent::Cancel);
    });
    let outcome = lp.run().await.map_err(|e| e.to_string());
    assert_eq!(outcome, Ok(EpochOutcome::Cancelled));
    assert!(lp.run().await.is_err(), "a run after its end is refused");
}

#[tokio::test(start_paused = true)]
async fn a_foreach_batch_sink_is_refused_at_the_start() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.hook = Some(NoHook);
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let started = lp.start(&Offsets::new(), 0).await;
    assert!(started.is_err(), "foreachBatch has no continuous form");
    assert!(store.inner.get(&record_path(EpochId::FIRST)).is_none());
    assert!(lp.run().await.is_err(), "no run without a start");
}

#[tokio::test(start_paused = true)]
async fn a_split_found_in_epoch_e_starts_in_record_e_plus_2_and_goes_to_one_task() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    if let Ok(mut finds) = io.finds.lock() {
        // Found in e1 and reported twice (e1 and e2): one start, one owner.
        let _e1 = finds.insert(1, split(7));
        let _e2 = finds.insert(2, split(7));
    }
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(4_500)).await;
    let starts = |e: u64| {
        let bytes = store
            .inner
            .get(&record_path(EpochId(e)))
            .unwrap_or_default();
        let record = decode_record(EpochId(e), &bytes).unwrap_or_else(|e| panic!("{e}"));
        record
            .body
            .start_offsets
            .keys()
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        starts(2),
        Vec::<SourceSplit>::new(),
        "e2's record existed before e1's ack"
    );
    assert_eq!(starts(3), vec![split(7)]);
    assert_eq!(
        starts(4),
        Vec::<SourceSplit>::new(),
        "a start is resolved once"
    );
    let assigned = io.assigned.lock().map(|a| a.clone()).unwrap_or_default();
    // Sent with the request that opens e3 (the request of e2), to one task.
    assert_eq!(assigned.len(), 1, "{assigned:?}");
    assert_eq!((assigned[0].0, &assigned[0].2), (2, &split(7)));
}

#[tokio::test(start_paused = true)]
async fn a_split_the_source_lists_later_starts_once_in_the_next_record_opened() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    let asked = io.initial_asked.load(Ordering::SeqCst);
    let records = |store: &LogStore| {
        (0..16)
            .filter_map(|e| store.inner.get(&record_path(EpochId(e))).map(|b| (e, b)))
            .map(|(e, b)| {
                (
                    e,
                    decode_record(EpochId(e), &b).unwrap_or_else(|e| panic!("{e}")),
                )
            })
            .collect::<Vec<_>>()
    };
    if let Ok(mut added) = io.added.lock() {
        // Listed once e1's request reached one task (two tasks, two sends per request): the
        // listing as record 2 opens (before e1's request) misses it, the one for record 3 sees it.
        added.push((3, split(7)));
    }
    run_for(&mut lp, Duration::from_millis(5_500)).await;
    let holding: Vec<u64> = records(&store)
        .into_iter()
        .filter(|(_, r)| r.body.start_offsets.contains_key(&split(7)))
        .map(|(e, _)| e)
        .collect();
    assert_eq!(holding.len(), 1, "one record holds its start: {holding:?}");
    assert_eq!(
        holding,
        vec![3],
        "the first record opened after it was listed"
    );
    assert_eq!(
        io.initial_asked.load(Ordering::SeqCst),
        asked + 1,
        "asked once"
    );
    let assigned = io.assigned.lock().map(|a| a.clone()).unwrap_or_default();
    assert_eq!(assigned.len(), 1, "{assigned:?}");
    assert_eq!(&assigned[0].2, &split(7));
}

#[tokio::test(start_paused = true)]
async fn an_ended_tasks_unread_split_goes_to_a_live_task_and_its_ack_is_carried() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    // Task 1 ends at e1's barrier still holding s1 (no `ended_splits`), at position 2.
    if let Ok(mut ends) = io.ends.lock() {
        let _e1 = ends.insert(1, 1);
    }
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(5_500)).await;

    let lines = lines(&log);
    assert!(
        !lines.iter().any(|l| l.starts_with("request ")
            && l.ends_with(" to 1")
            && !l.starts_with("request 0 ")
            && !l.starts_with("request 1 ")),
        "no request after the end: {lines:?}"
    );
    let assigned = io.assigned.lock().map(|a| a.clone()).unwrap_or_default();
    assert_eq!(assigned.len(), 1, "{assigned:?}");
    assert_eq!(
        (assigned[0].1, &assigned[0].2),
        (0, &split(1)),
        "to the live task"
    );
    let reads = io.reads.lock().map(|r| r.clone()).unwrap_or_default();
    assert_eq!(
        reads.last(),
        Some(&(split(1), off(2), None)),
        "from its last position, not a new start: {reads:?}"
    );
    for e in 2..=4 {
        let bytes = store
            .inner
            .get(&record_path(EpochId(e)))
            .unwrap_or_default();
        let record = decode_record(EpochId(e), &bytes).unwrap_or_else(|e| panic!("{e}"));
        assert!(record.body.start_offsets.is_empty(), "no new start in e{e}");
    }
    let manifests = io
        .writer
        .manifests
        .lock()
        .map(|m| m.clone())
        .unwrap_or_default();
    let later: Vec<_> = manifests.iter().filter(|(e, _)| *e >= 2).collect();
    assert!(later.len() >= 2, "{manifests:?}");
    for (epoch, acks) in later {
        let tasks: Vec<u32> = acks.iter().map(|(t, _)| *t).collect();
        assert_eq!(
            tasks,
            [0, 1],
            "e{epoch}: its ack and the ended task's carried one"
        );
        let s1: Vec<u32> = acks
            .iter()
            .filter(|(_, splits)| splits.contains(&split(1)))
            .map(|(t, _)| *t)
            .collect();
        // R15: task 0 opens s1's unit after `Barrier(2)`, so e2 still carries task 1's position;
        // from e3 on task 0 reports it.
        let holder = if *epoch == 2 { 1 } else { 0 };
        assert_eq!(
            s1,
            [holder],
            "e{epoch}: s1 has exactly one position: {acks:?}"
        );
    }
    for (e, at) in [(2, off(2)), (3, off(4))] {
        let bytes = store.inner.get(&cut_path(EpochId(e))).unwrap_or_default();
        let cut = EpochCut::decode(EpochId(e), &bytes).map_or_else(|e| panic!("{e}"), |d| d.body);
        assert_eq!(cut.positions.get(&split(1)), Some(&at), "cut {e}: {cut:?}");
    }
}

/// R15: a split handed over twice before the first handover's epoch aligns is read on from
/// where the first ended task left it, not from its start: the second task ended before it
/// reported the split, so only the handover knows the position.
#[tokio::test(start_paused = true)]
async fn a_second_handover_before_the_epoch_aligns_keeps_the_handed_position() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    // No task acks a barrier, so e0 never aligns.
    io.auto_ack.store(false, Ordering::SeqCst);
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut config = config();
    config.tasks = vec![task(0), task(1), task(2)];
    let mut lp = ContinuousLoop::new(
        &io,
        &store,
        config,
        &cadence,
        WatermarkTracker::continuous([]),
        EpochId::FIRST,
    );
    let start = started(&mut lp, &io).await;
    let owner = |s: &SourceSplit| {
        start
            .units
            .iter()
            .find(|(_, units)| units.iter().any(|(u, _)| u == s))
            .map(|(t, _)| t.partition)
    };
    assert_eq!(owner(&split(1)), Some(1), "{:?}", start.units);
    // s1's owner ends in the open e0 at position 9.
    let first = ack(
        EpochId(0),
        task(1),
        vec![(split(1), unit(&split(1), 0), off(9))],
    );
    let _sent = io.tx.send(CoordinatorEvent::Ended(first));
    // `run` runs once per loop (a dropped run poisons it), so the second end is sent while it runs.
    let second = async {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let assigned = io.assigned.lock().map(|a| a.clone()).unwrap_or_default();
        assert_eq!(
            assigned
                .iter()
                .map(|(_, t, s)| (*t, s.clone()))
                .collect::<Vec<_>>(),
            [(2, split(1))],
            "to the task with the fewest splits"
        );
        // Task 2 ends in e0 too, before it opened s1's unit: its ack has no position for s1.
        let _sent = io.tx.send(CoordinatorEvent::Ended(ack(
            EpochId(0),
            task(2),
            Vec::new(),
        )));
    };
    let ((), ()) = tokio::join!(run_for(&mut lp, Duration::from_millis(3_500)), second);
    let assigned = io.assigned.lock().map(|a| a.clone()).unwrap_or_default();
    assert_eq!(
        assigned
            .iter()
            .map(|(_, t, s)| (*t, s.clone()))
            .collect::<Vec<_>>(),
        [(2, split(1)), (0, split(1))],
        "then to the last live task"
    );
    let reads: Vec<_> = io
        .reads
        .lock()
        .map(|r| r.clone())
        .unwrap_or_default()
        .into_iter()
        .filter(|(s, _, _)| s == &split(1))
        .collect();
    assert_eq!(
        reads,
        [
            (split(1), off(0), None),
            (split(1), off(9), None),
            (split(1), off(9), None)
        ],
        "the start reads s1 from 0, then both handovers read on from 9"
    );
}

/// R15: once a moved split's new owner reported it, the ended task's old position never comes
/// back, also after the split ends and has no owner.
#[tokio::test(start_paused = true)]
async fn a_moved_split_that_ends_drops_the_ended_tasks_position_for_good() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    // Task 1 ends at e1's barrier still holding s1; s1 moves to task 0, whose e4 ack ends it.
    if let (Ok(mut ends), Ok(mut split_ends)) = (io.ends.lock(), io.split_ends.lock()) {
        let _e1 = ends.insert(1, 1);
        let _e4 = split_ends.insert(4, split(1));
    }
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(8_500)).await;
    let manifests = io
        .writer
        .manifests
        .lock()
        .map(|m| m.clone())
        .unwrap_or_default();
    assert!(manifests.iter().any(|(e, _)| *e >= 7), "{manifests:?}");
    for (epoch, acks) in &manifests {
        let s1: Vec<u32> = acks
            .iter()
            .filter(|(_, splits)| splits.contains(&split(1)))
            .map(|(t, _)| *t)
            .collect();
        // One position at most, task 0's from e3 on (it reports s1 then), none after the end.
        assert!(
            s1.len() <= 1,
            "e{epoch}: s1 from more than one task: {acks:?}"
        );
        if *epoch >= 3 {
            assert!(
                !s1.contains(&1),
                "e{epoch}: the ended task's position is back: {acks:?}"
            );
        }
        if *epoch >= 5 {
            assert!(s1.is_empty(), "e{epoch}: s1 ended in e4: {acks:?}");
        }
    }
}

/// S0 §5.5: a split that ends in an `EpochOnly` epoch is in every later manifest's ended splits.
#[tokio::test(start_paused = true)]
async fn a_split_ended_in_an_epoch_only_epoch_is_in_every_later_manifest() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    if let Ok(mut ends) = io.split_ends.lock() {
        let _e0 = ends.insert(0, split(0));
    }
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(7_500)).await;
    assert!(
        !checkpoints(&store).contains_key(&EpochId(0)),
        "e0 is EpochOnly"
    );
    let bytes = store.inner.get(&cut_path(EpochId(0))).unwrap_or_default();
    let cut = EpochCut::decode(EpochId(0), &bytes).map_or_else(|e| panic!("{e}"), |d| d.body);
    assert_eq!(cut.ended, [split(0)].into(), "{cut:?}");
    let ended = io
        .writer
        .ended
        .lock()
        .map(|e| e.clone())
        .unwrap_or_default();
    assert!(ended.len() >= 2, "{ended:?}");
    for (epoch, splits) in &ended {
        assert_eq!(splits, &BTreeSet::from([split(0)]), "manifest {epoch}");
    }
}

/// The manifest of checkpoint `epoch` in `store`.
fn stored_manifest(store: &LogStore, epoch: EpochId) -> Manifest {
    let slot = checkpoints(store)[&epoch];
    let entry = decode_entry(&store.inner.get(&entry_path(slot)).unwrap()).unwrap();
    let Ok(EntryBody::Checkpoint(manifest)) = entry.body else {
        panic!("slot {slot} holds no checkpoint");
    };
    *manifest
}

/// A checkpoint's facts are fixed when its epoch aligns: s0 ends in e2, which aligns while e1 still
/// waits in its seal. A crash right after e1's checkpoint must restore s0 as a live split, or e2's
/// input of it is never read again.
#[tokio::test(start_paused = true)]
async fn a_split_that_ends_while_a_seal_waits_is_not_in_that_checkpoint() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.seal_takes = Duration::from_millis(2_500);
    // e1 aligns at 3.5 s and is sealed until 6 s; e2 aligns at 4.5 s.
    io.ack_takes = Duration::from_millis(1_500);
    let store = LogStore::new(Arc::clone(&log));
    if let Ok(mut ends) = io.split_ends.lock() {
        let _e2 = ends.insert(2, split(0));
    }
    let cadence = cadence(Duration::from_secs(1), 4, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(9_500)).await;

    let lines = lines(&log);
    let (sealing, sealed) = (
        index_of(&lines, "seal start 1"),
        index_of(&lines, "seal end 1"),
    );
    let acked = lines[sealing..sealed].iter().filter(|l| *l == "acked 2");
    assert_eq!(acked.count(), 2, "e2 aligns while e1 is sealed: {lines:?}");
    assert!(
        io.writer.ended.lock().unwrap()[&2].contains(&split(0)),
        "e2 is told of the end"
    );
    let ended = |epoch| stored_manifest(&store, EpochId(epoch)).ended_splits;
    assert_eq!(ended(1), BTreeMap::new());
    assert_eq!(
        ended(2),
        BTreeMap::from([(SourceId(0), vec![split(0).split])])
    );
}

/// Checkpoints are sealed one at a time in epoch order, each before its entry is made.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_is_sealed_before_its_entry_and_after_the_one_before_it() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.seal_takes = Duration::from_millis(1_500);
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(1), 4, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(8_500)).await;
    let slots = checkpoints(&store);
    let lines = lines(&log);
    let mut wanted = Vec::new();
    for epoch in 1..=3 {
        wanted.extend([
            index_of(&lines, &format!("seal start {epoch}")),
            index_of(&lines, &format!("seal end {epoch}")),
            index_of(
                &lines,
                &format!("put {}", entry_path(slots[&EpochId(epoch)])),
            ),
        ]);
    }
    assert!(wanted.is_sorted(), "{wanted:?} in {lines:?}");
}

/// A failed seal ends the run with its error: no entry, no sink commit and no later checkpoint.
#[tokio::test(start_paused = true)]
async fn a_failed_seal_ends_the_run_without_its_checkpoint() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.seal_takes = Duration::from_millis(1_500);
    io.writer.seal_fails = Some(EpochId(2));
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(1), 4, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    let ended = tokio::time::timeout(Duration::from_secs(60), lp.run()).await;
    let error = ended
        .expect("the run goes on past a failed seal")
        .unwrap_err();
    assert!(error.to_string().contains("the seal failed"), "{error}");
    let made: Vec<EpochId> = checkpoints(&store).into_keys().collect();
    assert_eq!(made, [EpochId(1)]);
    let lines = lines(&log);
    for line in ["commit start 2", "seal start 3"] {
        assert!(!lines.iter().any(|l| l == line), "{lines:?}");
    }
}

/// S0 §5.5: a resumed loop's manifests keep the ended splits the restored manifest listed.
#[tokio::test(start_paused = true)]
async fn a_resumed_loop_keeps_the_restored_ended_splits_in_its_manifests() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence)
        .resume(Resume {
            ended_splits: [split(1)].into(),
            ..Resume::default()
        })
        .unwrap_or_else(|e| panic!("{e}"));
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(2_500)).await;
    let ended = io
        .writer
        .ended
        .lock()
        .map(|e| e.clone())
        .unwrap_or_default();
    assert!(!ended.is_empty(), "{ended:?}");
    for (epoch, splits) in &ended {
        assert_eq!(splits, &BTreeSet::from([split(1)]), "manifest {epoch}");
    }
}

/// A source task that ends between two barriers acks `End` for the open epoch it is in: the
/// epoch is injected without waiting for it, and the query goes on.
#[tokio::test(start_paused = true)]
async fn an_end_in_an_open_epoch_is_its_ack_of_that_epoch() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    // e0 is open (its barrier is requested at the first tick): task 1 ends in it first.
    let ended = ack(
        EpochId(0),
        task(1),
        vec![(split(1), unit(&split(1), 0), off(1))],
    );
    let _sent = io.tx.send(CoordinatorEvent::Ended(ended));
    run_for(&mut lp, Duration::from_millis(3_500)).await;
    let lines = lines(&log);
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("request 0 ") && l.ends_with(" to 0")),
        "{lines:?}"
    );
    assert!(
        !lines
            .iter()
            .any(|l| l.starts_with("request ") && l.ends_with(" to 1")),
        "no request to the ended task: {lines:?}"
    );
    let bytes = store.inner.get(&cut_path(EpochId(0))).unwrap_or_default();
    let cut = EpochCut::decode(EpochId(0), &bytes).map_or_else(|e| panic!("{e}"), |d| d.body);
    assert_eq!(cut.positions.get(&split(1)), Some(&off(1)), "{cut:?}");
    assert!(
        store.inner.get(&cut_path(EpochId(2))).is_some(),
        "{lines:?}"
    );
}

/// What a restart reads back from `store`: every record and cut, the newest manifest's epoch,
/// and that epoch's positions (the restored manifest's, which its cut holds too).
async fn read_back(store: &LogStore) -> (Resume, Offsets) {
    let (mut records, mut cuts) = (Vec::new(), Vec::new());
    for path in store.list("epochs/").await.unwrap_or_default() {
        let bytes = store.inner.get(&path).unwrap_or_default();
        if path.ends_with(".cut.json") {
            cuts.push(
                EpochCut::decode(epoch_of(&path), &bytes)
                    .map_or_else(|e| panic!("{e}"), |d| d.body),
            );
        } else {
            records.push(
                decode_record(epoch_of(&path), &bytes).map_or_else(|e| panic!("{e}"), |d| d.body),
            );
        }
    }
    let durable = checkpoints(store).into_keys().next_back();
    let restored = durable
        .and_then(|d| cuts.iter().find(|c| c.epoch == d))
        .map(|c| c.positions.clone())
        .unwrap_or_default();
    let resume = Resume {
        records,
        durable,
        ended_splits: BTreeSet::new(),
        cuts,
        ..Resume::default()
    };
    (resume, restored)
}

fn newest_cut(resume: &Resume) -> u64 {
    resume.cuts.iter().map(|c| c.epoch.0).max().unwrap_or(0)
}

/// A first run of 6.5 s (a checkpoint every 3 s), dropped mid-run; the source's latest moves to
/// 99 while it is down; then a resumed run of 1.5 s, on the same io (in place) or a new one.
/// Returns the resumed run's log lines, the durable epoch, the newest cut and the io's reads.
async fn resumed_run(
    new_process: bool,
    split_ends: &[(u64, u32)],
) -> (Vec<String>, u64, u64, Vec<Read>) {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    let first = FakeIo::new(&log);
    if let Ok(mut ends) = first.split_ends.lock() {
        for (epoch, n) in split_ends {
            ends.insert(*epoch, split(*n));
        }
    }
    {
        let mut lp = new_loop(&first, &store, &cadence);
        let _start = started(&mut lp, &first).await;
        run_for(&mut lp, Duration::from_millis(6_500)).await;
    }
    let (resume, restored) = read_back(&store).await;
    let log_end = log_end(&store);
    let durable = resume
        .durable
        .map_or_else(|| panic!("no manifest landed"), |d| d.0);
    let cut = newest_cut(&resume);
    let fresh = FakeIo::new(&log);
    let io = if new_process {
        &fresh
    } else {
        if let Ok(mut rx) = first.rx.try_lock() {
            while rx.try_recv().is_ok() {}
        }
        if let Ok(mut reads) = first.reads.lock() {
            reads.clear();
        }
        &first
    };
    if let Ok(mut initial) = io.initial.lock() {
        *initial = off(99);
    }
    // A replay reads the same data: its acks report the same ends.
    if let Ok(mut ends) = io.split_ends.lock() {
        for (epoch, n) in split_ends {
            ends.insert(*epoch, split(*n));
        }
    }
    let asked = io.initial_asked.load(Ordering::SeqCst);
    let before = lines(&log).len();
    let mut lp = new_loop(io, &store, &cadence)
        .resume(resume)
        .unwrap_or_else(|e| panic!("{e}"));
    lp.core.log_end.0 = log_end;
    let start = lp
        .start(&restored, 9_000)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| panic!("the resumed start failed"));
    assert_eq!(
        start.context.epoch,
        EpochId(durable + 1),
        "the epoch after the durable one"
    );
    io.owns(&start);
    run_for(&mut lp, Duration::from_millis(1_500)).await;
    assert_eq!(
        io.initial_asked.load(Ordering::SeqCst),
        asked,
        "R2: no start asked again, though the latest moved"
    );
    // The chain has no hole across the restart, and every file names its run's start entry.
    for e in 0..=cut + 2 {
        let bytes = store.inner.get(&record_path(EpochId(e)));
        let bytes = bytes.unwrap_or_else(|| panic!("no record {e}"));
        let header = RecordHeader::decode(EpochId(e), &bytes).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(header.prev_epoch, e.checked_sub(1).map(EpochId));
        assert_eq!(header.start_slot, START_SLOT);
    }
    let bytes = store.inner.get(&cut_path(EpochId(cut)));
    let slot = EpochCut::decode_start_slot(&bytes.unwrap_or_default());
    assert_eq!(slot.ok(), Some(START_SLOT));
    let reads = io.reads.lock().map(|r| r.clone()).unwrap_or_default();
    (lines(&log).split_off(before), durable, cut, reads)
}

async fn a_resume_replays_each_epoch_to_its_cut_and_reuses_the_stored_records(new_process: bool) {
    let (log, d, c, reads) = resumed_run(new_process, &[]).await;
    assert!(
        c > d,
        "the first run leaves a cut past the durable epoch: d {d}, c {c}"
    );
    // Replayed epochs d+1..=c read from the previous cut to their own; c+1 reads on from cut c.
    let mut expected = Vec::new();
    for e in d + 1..=c {
        for s in [split(0), split(1)] {
            let (from, to) = (
                u8::try_from(e).unwrap_or(0),
                u8::try_from(e + 1).unwrap_or(0),
            );
            expected.push((s, off(from), Some(off(to))));
        }
    }
    for s in [split(0), split(1)] {
        expected.push((s, off(u8::try_from(c + 1).unwrap_or(0)), None));
    }
    let mut got = reads;
    let key = |r: &Read| (r.2.is_none(), r.1.bytes.to_vec(), r.0.clone());
    got.sort_by_key(key);
    expected.sort_by_key(key);
    assert_eq!(got, expected, "units bounded by the cuts, then open-ended");
    // The stored records d+1..=c+1 are reused, never created again.
    for e in d + 1..=c + 1 {
        let put = format!("put {}", record_path(EpochId(e)));
        assert!(!log.contains(&put), "record {e} created again: {log:?}");
    }
    for e in d + 1..=c {
        let put = format!("put {}", cut_path(EpochId(e)));
        assert!(!log.contains(&put), "cut {e} created again: {log:?}");
    }
    // The replayed requests go out at once and wait for the units' end; the timer starts at
    // c+1, so its request follows the next record's create.
    let next_record = index_of(&log, &format!("put {}", record_path(EpochId(c + 2))));
    for e in d + 1..=c {
        for t in 0..2 {
            let at = log
                .iter()
                .position(|l| {
                    l.starts_with(&format!("request {e} "))
                        && l.ends_with(&format!("to {t} at units end"))
                })
                .unwrap_or_else(|| panic!("no replay request {e} to {t}: {log:?}"));
            assert!(
                at < next_record,
                "replay request {e} before any tick: {log:?}"
            );
        }
    }
    let live = log
        .iter()
        .position(|l| l.starts_with(&format!("request {} ", c + 1)))
        .unwrap_or_else(|| panic!("no request {} after the replay: {log:?}", c + 1));
    assert!(
        !log[live].ends_with("at units end"),
        "a timer request cuts where it is"
    );
    assert!(
        next_record < live,
        "R10: record {} before request {}",
        c + 2,
        c + 1
    );
}

#[tokio::test(start_paused = true)]
async fn a_resume_in_a_new_process_replays_to_the_cuts_and_asks_no_start_again() {
    a_resume_replays_each_epoch_to_its_cut_and_reuses_the_stored_records(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_retry_in_place_replays_to_the_cuts_and_asks_no_start_again() {
    a_resume_replays_each_epoch_to_its_cut_and_reuses_the_stored_records(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_split_ended_in_a_replayed_cut_gets_no_later_unit() {
    // Split s1 ends in epoch 4's cut (the first run's acks of request 4 report it ended).
    let (_log, d, c, reads) = resumed_run(true, &[(4, 1)]).await;
    assert!(
        d < 4 && 4 < c,
        "epoch 4 is replayed, and one after it: d {d}, c {c}"
    );
    let s1: Vec<Read> = reads.iter().filter(|r| r.0 == split(1)).cloned().collect();
    let expected: Vec<Read> = (d + 1..=4)
        .map(|e| {
            let from = u8::try_from(e).unwrap();
            (split(1), off(from), Some(off(from + 1)))
        })
        .collect();
    assert_eq!(
        s1, expected,
        "s1 is read up to its end in cut 4, then never"
    );
    assert!(
        reads.iter().any(|r| r.0 == split(0) && r.2.is_none()),
        "s0 reads on: {reads:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_resume_refuses_a_gap_in_the_cuts_or_a_missing_replayed_record() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    {
        let mut lp = new_loop(&io, &store, &cadence);
        let _start = started(&mut lp, &io).await;
        run_for(&mut lp, Duration::from_millis(6_500)).await;
    }
    let (resume, _) = read_back(&store).await;
    let c = newest_cut(&resume);
    let d = resume.durable.map_or(0, |d| d.0);
    assert!(c > d + 1, "two replayed epochs: d {d}, c {c}");
    let mut gap = resume.clone();
    gap.cuts.retain(|cut| cut.epoch.0 != d + 1);
    let err = new_loop(&io, &store, &cadence).resume(gap).err();
    assert!(err.is_some_and(|e| e.to_string().contains("is missing before the cut")));
    let mut missing = resume;
    missing.records.retain(|r| r.context.epoch.0 != c + 1);
    let err = new_loop(&io, &store, &cadence).resume(missing).err();
    assert!(err.is_some_and(|e| e.to_string().contains("record of the replayed epoch")));
}

/// The epoch an `epochs/<e>.json` or `epochs/<e>.cut.json` path names.
fn epoch_of(path: &str) -> EpochId {
    let name = path.trim_start_matches("epochs/");
    let digits: String = name.chars().take_while(char::is_ascii_digit).collect();
    EpochId(digits.parse().unwrap_or_else(|e| panic!("{path}: {e}")))
}

/// A split that finished in e0's barrier ack is not handed over, nor read again, when its task
/// ends in e1 before e0 aligned (#1464 review at 9e883f08b): the end does not list it, since a
/// source reports a finished split once.
#[tokio::test(start_paused = true)]
async fn a_split_finished_in_an_unaligned_barrier_is_not_handed_over() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    io.auto_ack.store(false, Ordering::SeqCst);
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    let acks = async {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let mut finished = ack(
            EpochId(0),
            task(1),
            vec![(split(1), unit(&split(1), 0), off(9))],
        );
        finished.ended_splits.push(split(1));
        let _sent = io.tx.send(CoordinatorEvent::Ack(finished));
        let _sent = io.tx.send(CoordinatorEvent::Ended(ack(
            EpochId(1),
            task(1),
            Vec::new(),
        )));
        let _sent = io.tx.send(CoordinatorEvent::Ack(ack(
            EpochId(0),
            task(0),
            vec![(split(0), unit(&split(0), 0), off(9))],
        )));
    };
    let ((), ()) = tokio::join!(run_for(&mut lp, Duration::from_millis(5_500)), acks);
    let assigned = io.assigned.lock().map(|a| a.clone()).unwrap_or_default();
    let reads = io.reads.lock().map(|r| r.clone()).unwrap_or_default();
    assert!(io.requests() > 2, "e0 aligned and e1 was requested");
    assert!(
        assigned.iter().all(|(_, _, s)| s != &split(1)),
        "s1 finished in e0, yet it was handed over: {assigned:?}, reads {reads:?}"
    );
}

/// Manifests written and commits started, by the log.
fn manifests_and_commits(log: &Log) -> (usize, usize) {
    let log = lines(log);
    (
        log.iter().filter(|l| l.starts_with("put log/")).count(),
        log.iter().filter(|l| l.starts_with("commit start")).count(),
    )
}

/// A sink commit that never returns bounds the checkpoints behind it: one group commits and
/// `maxInFlightCheckpoints` groups wait; barriers of epoch-only kind are not held by it.
#[tokio::test(start_paused = true)]
async fn checkpoints_wait_while_the_sink_commits_are_behind() {
    for (max, every, manifests) in [(2, 1, 3), (1, 3, 6)] {
        let log = Log::default();
        let mut io = FakeIo::new(&log);
        io.writer.commit_takes = Duration::from_secs(3_600);
        let store = LogStore::new(Arc::clone(&log));
        let cadence = cadence(Duration::from_secs(1), max, every);
        let mut lp = new_loop(&io, &store, &cadence);
        let _start = started(&mut lp, &io).await;
        run_for(&mut lp, Duration::from_secs(60)).await;
        assert_eq!(
            manifests_and_commits(&log),
            (manifests, 1),
            "max {max}, every {every}"
        );
    }
}

/// The marker that lands lets the held checkpoint go.
#[tokio::test(start_paused = true)]
async fn a_landed_commit_resumes_the_held_checkpoints() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.commit_takes = Duration::from_secs(20);
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_secs(50)).await;
    assert_eq!(manifests_and_commits(&log), (4, 3));
}

/// Sends `event` to the loop `after` this long.
fn send_after(io: &FakeIo, after: Duration, event: CoordinatorEvent) {
    let tx = io.tx.clone();
    let _send = tokio::spawn(async move {
        tokio::time::sleep(after).await;
        let _sent = tx.send(event);
    });
}

/// A stop commits the open group at its newest durable checkpoint, waits for a slow sink and the
/// marker, then ends; later calls are refused.
#[tokio::test(start_paused = true)]
async fn a_stop_commits_the_open_group_then_ends() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.commit_takes = Duration::from_secs(5);
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(1), 1, 100);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    send_after(&io, Duration::from_millis(3_500), CoordinatorEvent::Stop);
    let outcome = lp.run().await.map_err(|e| e.to_string());
    assert_eq!(outcome, Ok(EpochOutcome::Stopped));
    let (manifests, commits) = manifests_and_commits(&log);
    assert!(manifests > 1, "several checkpoints in the open group");
    assert_eq!(commits, 1);
    let log = lines(&log);
    let last = checkpoints(&store).into_keys().next_back().unwrap();
    let end = index_of(&log, &format!("commit end {}", last.0));
    assert!(end < index_of(&log, &format!("put {}", marker_path(last))));
    assert!(lp.run().await.is_err(), "a run after its end is refused");
}

/// A stop read while the sink commits waits for that commit, then commits the checkpoints that
/// became durable behind it.
#[tokio::test(start_paused = true)]
async fn a_stop_during_a_commit_waits_for_it_and_the_ones_behind_it() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.commit_takes = Duration::from_secs(10);
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(1), 2, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    send_after(&io, Duration::from_millis(5_500), CoordinatorEvent::Stop);
    let outcome = lp.run().await.map_err(|e| e.to_string());
    assert_eq!(outcome, Ok(EpochOutcome::Stopped));
    let (manifests, commits) = manifests_and_commits(&log);
    assert!(manifests > 1, "checkpoints waited behind the commit");
    assert_eq!(manifests, commits, "one commit per checkpoint");
}

/// A stop read while a manifest is pending, with the next barrier held back by
/// `maxInFlightCheckpoints`, waits for the manifest, commits it and requests no barrier.
#[tokio::test(start_paused = true)]
async fn a_stop_with_a_held_back_barrier_commits_the_pending_checkpoint() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    let store = Arc::new(LogStore::new(Arc::clone(&log)));
    // The first checkpoint, e1.
    store.hold(entry_path(START_SLOT + 1));
    let cadence = cadence(Duration::from_secs(1), 1, 3);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    send_after(&io, Duration::from_millis(4_500), CoordinatorEvent::Stop);
    let (held, held_log) = (Arc::clone(&store), Arc::clone(&log));
    let _release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(5_500)).await;
        note(&held_log, "released".to_owned());
        held.release_all();
    });
    let outcome = lp.run().await.map_err(|e| e.to_string());
    assert_eq!(outcome, Ok(EpochOutcome::Stopped));
    let log = lines(&log);
    let released = index_of(&log, "released");
    let _marker = index_of(&log, &format!("put {}", marker_path(EpochId(1))));
    let later = log[released..].iter().filter(|l| l.starts_with("request"));
    assert_eq!(later.count(), 0, "{log:?}");
}

/// A stop with every checkpoint committed commits nothing again.
#[tokio::test(start_paused = true)]
async fn a_stop_without_an_open_group_commits_nothing_more() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    send_after(&io, Duration::from_millis(3_500), CoordinatorEvent::Stop);
    let outcome = lp.run().await.map_err(|e| e.to_string());
    assert_eq!(outcome, Ok(EpochOutcome::Stopped));
    let (manifests, commits) = manifests_and_commits(&log);
    assert!(manifests > 1);
    assert_eq!(manifests, commits, "one commit per checkpoint");
}

/// The manifest epochs a source was told of.
fn told(io: &FakeIo) -> Vec<u64> {
    io.told
        .lock()
        .map(|t| t.iter().map(|(e, _)| e.0).collect())
        .unwrap_or_default()
}

/// S0 §6.1: a source is told a checkpoint's own cut, after that checkpoint's marker.
#[tokio::test(start_paused = true)]
async fn a_source_is_told_a_checkpoints_cut_after_its_marker() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(9_500)).await;
    let epochs = told(&io);
    assert!(epochs.len() >= 2, "{epochs:?}");
    let log = lines(&log);
    for epoch in &epochs {
        let marker = index_of(&log, &format!("put {}", marker_path(EpochId(*epoch))));
        assert!(marker < index_of(&log, &format!("told {epoch}")), "{log:?}");
    }
    let (resume, _) = read_back(&store).await;
    for (epoch, at) in io.told.lock().map(|t| t.clone()).unwrap_or_default() {
        let cut = resume.cuts.iter().find(|c| c.epoch == epoch);
        assert_eq!(cut.map(|c| &c.positions), Some(&at), "epoch {}", epoch.0);
    }
}

/// S0 §5.4 step 3a (iv): a destructive source hears of a checkpoint once the next is committed.
#[tokio::test(start_paused = true)]
async fn a_destructive_source_is_told_the_checkpoint_before() {
    let mut runs = Vec::new();
    for destructive in [false, true] {
        let log = Log::default();
        let io = FakeIo::new(&log);
        io.destructive.store(destructive, Ordering::SeqCst);
        let store = LogStore::new(Arc::clone(&log));
        let cadence = cadence(Duration::from_secs(3), 1, 1);
        let cfg = LoopConfig {
            destructive_hold_back: true,
            ..config()
        };
        let watermark = WatermarkTracker::continuous([]);
        let mut lp = ContinuousLoop::new(&io, &store, cfg, &cadence, watermark, EpochId::FIRST);
        let _start = started(&mut lp, &io).await;
        run_for(&mut lp, Duration::from_millis(9_500)).await;
        runs.push(told(&io));
    }
    let (own, held) = (&runs[0], &runs[1]);
    assert!(own.len() >= 2, "{own:?}");
    assert_eq!(held.as_slice(), &own[..own.len() - 1]);
}

/// A cancel or an error between the marker and the source's call: the checkpoint stays committed,
/// and the one two before it, which the next release removes, is still there: the source was not
/// told.
#[tokio::test(start_paused = true)]
async fn an_end_between_the_marker_and_the_source_call_keeps_the_marker_and_releases_nothing() {
    for end in [ToldEnd::Cancel, ToldEnd::Error] {
        let log = Log::default();
        let io = FakeIo::new(&log);
        let store = LogStore::new(Arc::clone(&log));
        let cadence = cadence(Duration::from_secs(1), 1, 1);
        let mut lp =
            new_loop(&io, &store, &cadence).with_retention(Retention::new(1, [], Inherited::FRESH));
        let _start = started(&mut lp, &io).await;
        // The first checkpoint epoch opens at 1 s and closes with the barrier at 2 s.
        let (outcome, last) = tokio::join!(
            tokio::time::timeout(Duration::from_millis(13_500), lp.run()),
            async {
                tokio::time::sleep(Duration::from_millis(5_500)).await;
                let calls = told(&io);
                let last = *calls.last().unwrap_or_else(|| panic!("no source call"));
                if let Ok(mut ends) = io.told_ends.lock() {
                    *ends = Some((EpochId(last + 1), end));
                }
                last
            }
        );
        match (end, outcome) {
            (ToldEnd::Cancel, Ok(Ok(EpochOutcome::Cancelled))) => {}
            (ToldEnd::Error, Ok(Err(e))) => assert!(e.to_string().contains("cleanup failed")),
            (_, other) => panic!("the run ended with {other:?}"),
        }
        let calls = told(&io);
        let [.., kept, before, at] = calls.as_slice() else {
            panic!("too few source calls: {calls:?}");
        };
        let at = *at;
        assert!(at > last);
        assert!(store.inner.get(&marker_path(EpochId(at))).is_some());
        let left = checkpoints(&store);
        assert!(left.contains_key(&EpochId(*kept)) && left.contains_key(&EpochId(*before)));
    }
}

/// Checkpoint 2 closes a commit group and is released only after its 4 s sink commit, when 3 and 5
/// were released before it. Whatever the retention, no checkpoint above the limit in the last but
/// one goes, and the sweep still reads every one a start may fall back to.
#[tokio::test(start_paused = true)]
async fn a_slow_group_commit_releases_checkpoints_out_of_order_and_removes_none_too_early() {
    for (keep, oldest, after) in [(1, 3, 3..=6), (2, 2, 2..=6)] {
        let log = Log::default();
        let mut io = FakeIo::new(&log);
        io.writer.commit_takes = Duration::from_secs(4);
        let store = LogStore::new(Arc::clone(&log));
        let cadence = cadence(Duration::from_secs(1), 4, 2);
        let mut lp = new_loop(&io, &store, &cadence).with_retention(Retention::new(
            keep,
            [],
            Inherited::FRESH,
        ));
        let position = lp.log_position();
        let _start = started(&mut lp, &io).await;
        let left = || -> Vec<u64> { checkpoints(&store).keys().map(|e| e.0).collect() };
        // e<n> is durable at n + 1 s; e2's sink commit runs from 3 s to 7 s.
        let (_ended, (held, early)) =
            tokio::join!(run_for(&mut lp, Duration::from_millis(7_500)), async {
                tokio::time::sleep(Duration::from_millis(6_500)).await;
                (position.held(), left())
            });
        let slots = |epoch: u64| START_SLOT + epoch;
        let wanted = Some(Held {
            newest: slots(5),
            oldest: slots(oldest),
        });
        assert_eq!(held, wanted, "keep {keep}");
        assert_eq!(early, [2, 3, 4, 5], "keep {keep}");
        assert!(lines(&log).contains(&"told 2".to_owned()), "keep {keep}");
        assert_eq!(position.held(), wanted, "keep {keep}, after 2 was told");
        assert_eq!(left(), after.collect::<Vec<u64>>(), "keep {keep}");
    }
}

/// A restart repeats the newest committed checkpoint's call, before any later one.
#[tokio::test(start_paused = true)]
async fn a_restart_tells_the_last_committed_checkpoint_again() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    let first = FakeIo::new(&log);
    {
        let mut lp = new_loop(&first, &store, &cadence);
        let _start = started(&mut lp, &first).await;
        run_for(&mut lp, Duration::from_millis(6_500)).await;
    }
    let (mut resume, restored) = read_back(&store).await;
    let log_end = log_end(&store);
    let last = resume.durable.unwrap_or_else(|| panic!("no manifest"));
    assert!(store.inner.get(&marker_path(last)).is_some());
    resume.committed = Some(last);
    resume.manifests = BTreeMap::from([(last, restored.clone())]);
    let again = FakeIo::new(&log);
    let mut lp = new_loop(&again, &store, &cadence)
        .resume(resume)
        .unwrap_or_else(|e| panic!("{e}"));
    lp.core.log_end.0 = log_end;
    let start = lp.start(&restored, 9_000).await.ok().flatten();
    assert!(start.is_some(), "the resumed start failed");
    let calls = again.told.lock().map(|t| t.clone()).unwrap_or_default();
    assert_eq!(calls, [(last, restored)]);
}

mod fall_back;

#[tokio::test(start_paused = true)]
async fn another_writers_record_or_cut_ends_the_attempt() {
    for theirs in [cut_path(EpochId(1)), record_path(EpochId(2))] {
        let log = Log::default();
        let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
        let cadence = cadence(Duration::from_secs(60), 1, 1);
        let put = store.inner.put_if_absent(&theirs, b"not ours").await;
        assert!(put.is_ok());
        let mut lp = new_loop(&io, &store, &cadence);
        let _start = started(&mut lp, &io).await;
        let ended = tokio::time::timeout(Duration::from_secs(10), lp.run()).await;
        let error = ended.unwrap_or_else(|_| panic!("the run goes on past {theirs}"));
        assert_eq!(
            error.err().map(|e| e.error_class()),
            Some(ErrorClass::ConcurrentStreamLogUpdate),
            "{theirs}"
        );
    }
}

/// S4 §3.2: an io that does not say its source supports `AvailableNow` refuses the two calls.
#[tokio::test]
async fn an_io_refuses_available_now_by_default() {
    let io = FakeIo::new(&Log::default());
    let (source, none) = (SourceId(0), Offsets::new());
    assert!(!io.supports_available_now(source));
    let targets = io.prepare_available_now(source, &none).await;
    let error = targets.unwrap_err().to_string();
    assert!(
        error.contains("source 0 does not support AvailableNow"),
        "{error}"
    );
    let cut = io
        .latest_offset_until(source, &none, &ReadLimit::All, &none)
        .await;
    let error = cut.unwrap_err().to_string();
    assert!(
        error.contains("source 0 does not read up to a target"),
        "{error}"
    );
}
