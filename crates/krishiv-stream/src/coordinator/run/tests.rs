// SPDX-License-Identifier: Apache-2.0
//! Tests for the epoch-batched coordinator loop over a fake io and the memory store.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{
    EpochId, EpochRecord, NoDataEpoch, SourceEntry, SourceId, SourceOffset, SourceSplit, SplitId,
    TaskId, WatermarkId,
};
use tokio::sync::mpsc;

use super::{CloseOutcome, EpochBatchedLoop, EpochOutcome, LoopConfig, PreviousGeneration, Resume};
use crate::ack::BarrierAck;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::hint_path;
use crate::coordinator::cut::{NoDataRule, OperatorNoData};
use crate::coordinator::facts::EpochFacts;
use crate::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use crate::coordinator::log_position::Held;
use crate::coordinator::retention::{Checkpoint, Inherited, ManifestState, Retention};
use crate::coordinator::store::{CheckpointStore, MemoryCheckpointStore};
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::data_loss::{SourceGap, SourceLoss};
use crate::late_rows::LateRowsAlert;
use crate::log_entry::{EntryBody, EntryHeader, decode_entry, entry_path};
use crate::manifest::Manifest;
use crate::manifest::tests::sample_at;
use crate::marker::{decode_marker, marker_path};
use crate::record::{RecordHeader, decode_record, record_path};
use crate::source::{ReadLimit, ReadUnit};
use crate::task::SourceControl;

/// The start entry every test loop claims to run under.
const START_SLOT: u64 = 3;

/// `start_slot` and `prev_epoch` of the record of `epoch`.
fn follows(store: &MemoryCheckpointStore, epoch: u64) -> Option<(u64, Option<EpochId>)> {
    let bytes = store.get(&record_path(EpochId(epoch)))?;
    let header = RecordHeader::decode(EpochId(epoch), &bytes).ok()?;
    Some((header.start_slot, header.prev_epoch))
}

/// The log entry of `epoch`: every epoch of these loops ends in a checkpoint, and the first one
/// follows the start.
fn manifest_path(epoch: u64) -> String {
    entry_path(checkpoint(epoch).slot)
}

fn checkpoint(epoch: u64) -> Checkpoint {
    Checkpoint {
        epoch: EpochId(epoch),
        slot: START_SLOT + 1 + epoch,
    }
}

/// What [`FakeWriter`] puts into a manifest to tell the acks it was built from.
fn acks_note(acks: usize) -> String {
    format!("{acks} acks")
}

/// The epoch and the ack note of the checkpoint stored for `epoch`.
fn written(store: &MemoryCheckpointStore, epoch: u64) -> Option<(EpochId, String)> {
    let entry = decode_entry(&store.get(&manifest_path(epoch))?).ok()?;
    match entry.body.ok()? {
        EntryBody::Checkpoint(manifest) => Some((manifest.epoch, manifest.engine_version)),
        _ => None,
    }
}

/// Puts the end of `run`'s log after the checkpoint of `durable`, as a start on it would.
fn log_after(run: &mut EpochBatchedLoop<'_>, durable: Option<EpochId>) {
    if let Some(epoch) = durable {
        run.core.log_end.0 = checkpoint(epoch.0).slot;
    }
}

const GEN: u32 = 1;

fn task(partition: u32) -> TaskId {
    TaskId {
        fragment: 0,
        partition,
    }
}

fn split() -> SourceSplit {
    numbered_split(0)
}

fn numbered_split(n: u32) -> SourceSplit {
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

fn ack(epoch: EpochId, task: TaskId) -> BarrierAck {
    BarrierAck {
        epoch,
        generation: GEN,
        task,
        source_positions: Vec::new(),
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

mod commit_retry;

struct FakeWriter {
    commits: AtomicUsize,
    /// Sends `Cancel` on the commit, once.
    cancel_on_commit: Mutex<Option<mpsc::UnboundedSender<CoordinatorEvent>>>,
    /// The errors of the next commits, the last one first.
    failures: Mutex<Vec<KrishivError>>,
}

impl CheckpointWriter for FakeWriter {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        _ended_splits: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        Ok(Manifest {
            generation: acks.first().map_or(GEN, |a| a.generation),
            engine_version: acks_note(acks.len()),
            ..sample_at(epoch)
        })
    }

    fn seal(
        &self,
        _epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>, KrishivError>> {
        Box::pin(async { Ok(snapshots) })
    }

    fn commit(&self, _epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        if let Some(tx) = self.cancel_on_commit.lock().ok().and_then(|mut c| c.take()) {
            let _sent = tx.send(CoordinatorEvent::Cancel);
        }
        let failure = self.failures.lock().ok().and_then(|mut f| f.pop());
        Box::pin(async { failure.map_or(Ok(()), Err) })
    }
}

type FutureCall = (u64, BTreeMap<WatermarkId, u64>, BTreeMap<WatermarkId, u64>);

/// One source with one split `s0` whose end is `end`; every `StartEpoch` is acked at once unless
/// `lose` is set, then the task is reported lost instead.
struct FakeIo {
    tx: mpsc::UnboundedSender<CoordinatorEvent>,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<CoordinatorEvent>>,
    end: AtomicU8,
    lose: AtomicBool,
    /// `latest_offset` never returns (a slow source).
    hang_latest: AtomicBool,
    /// Tasks past the sources that ack each epoch once task 0 got its `StartEpoch` (R4).
    downstream: Mutex<Vec<TaskId>>,
    initial_calls: AtomicUsize,
    /// `startingOffsets = latest`: a split's start is the source's end when it is asked.
    latest_start: AtomicBool,
    /// The generation acks carry.
    generation: AtomicU32,
    /// Every `read_units` range, as (from, to) bytes.
    ranges: Mutex<Vec<(u8, u8)>>,
    /// The splits of each `read_epoch_units` call.
    epoch_plans: Mutex<Vec<Vec<SourceSplit>>>,
    /// The source's splits: `s0`, and `s1` when set to 2.
    split_count: AtomicU32,
    /// The units `read_epoch_units` cuts each split into.
    units_per_split: AtomicU32,
    sent: Mutex<Vec<(TaskId, SourceControl)>>,
    /// Every `source_committed` call.
    told: Mutex<Vec<(SourceId, EpochId, Offsets)>>,
    told_fails: AtomicBool,
    /// `source_committed` queues a cancel and never returns.
    told_cancels: AtomicBool,
    destructive: AtomicBool,
    writer: FakeWriter,
    hook: Option<FakeHook>,
    /// Every limit `latest_offset` was asked with (S4 §3.1).
    limits: Mutex<Vec<ReadLimit>>,
    /// `AvailableNow` targets asked (S4 §3.2).
    prepared: AtomicUsize,
    /// The late rows every ack reports.
    late: Mutex<Vec<(u32, u64)>>,
    /// The hot and wide keys every ack reports.
    key_load: Mutex<Vec<crate::key_load::KeyLoad>>,
    /// The state every task but the downstream ones reports.
    state: Mutex<Vec<StateSnapshot>>,
    /// The future rows every ack reports.
    future: Mutex<Vec<(WatermarkId, u64)>>,
    /// Every `future_rows` call: the epoch, its rows and the totals.
    future_calls: Mutex<Vec<FutureCall>>,
    /// The bad records every ack reports.
    bad: AtomicU64,
    /// Every `bad_records` call: the epoch, its records and the total.
    bad_calls: Mutex<Vec<(u64, u64, u64)>>,
    /// The gaps every ack reports.
    read_gaps: Mutex<Vec<SourceGap>>,
    /// The gaps the source finds at every cut.
    cut_gaps: Mutex<Vec<SourceGap>>,
    /// Every `source_gaps` call: the epoch and its new gaps.
    gap_calls: Mutex<Vec<(u64, Vec<SourceGap>)>>,
    /// What `head` answers; `None` is a source that knows none.
    newest: Mutex<Option<u8>>,
    /// Every `epoch_facts`, `late_rows` and `data_time` call.
    facts: Mutex<Vec<(u64, EpochFacts)>>,
    alerts: Mutex<Vec<(LateRowsAlert, BTreeMap<u32, u64>)>>,
    times: Mutex<Vec<Option<i64>>>,
}

/// A `foreachBatch` fake. A call with an event set sends it, then runs until its actions are
/// cancelled (a call whose input was lost); otherwise it returns at once. It returns
/// `user_error` when set, else `Ok`.
struct FakeHook {
    tx: mpsc::UnboundedSender<CoordinatorEvent>,
    during: Mutex<Option<CoordinatorEvent>>,
    user_error: bool,
    /// The call goes on after its cancel until `released` (S0 §2.7's straggler).
    ignores_cancel: bool,
    /// The cancel itself never finishes.
    cancel_hangs: bool,
    cancelled: tokio::sync::Notify,
    released: tokio::sync::Notify,
    log: Mutex<Vec<String>>,
}

impl FakeHook {
    fn new(tx: mpsc::UnboundedSender<CoordinatorEvent>, during: Option<CoordinatorEvent>) -> Self {
        Self {
            tx,
            during: Mutex::new(during),
            user_error: false,
            ignores_cancel: false,
            cancel_hangs: false,
            cancelled: tokio::sync::Notify::new(),
            released: tokio::sync::Notify::new(),
            log: Mutex::new(Vec::new()),
        }
    }

    fn note(&self, line: String) {
        if let Ok(mut log) = self.log.lock() {
            log.push(line);
        }
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().map(|l| l.clone()).unwrap_or_default()
    }
}

impl BatchSinkHook for FakeHook {
    fn call(
        &self,
        epoch: EpochId,
        _txns: Vec<crate::sink::PreparedTxn>,
    ) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            self.note(format!("call {}", epoch.0));
            let during = self.during.lock().ok().and_then(|mut d| d.take());
            if let Some(event) = during {
                let _sent = self.tx.send(event);
                self.cancelled.notified().await;
                if self.ignores_cancel {
                    self.released.notified().await;
                }
            }
            self.note(format!("returned {}", epoch.0));
            if self.user_error {
                Err(InternalError {
                    message: "user error".to_owned(),
                }
                .into())
            } else {
                Ok(())
            }
        })
    }

    fn cancel(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.note(format!("cancel {}", epoch.0));
        self.cancelled.notify_one();
        if self.cancel_hangs {
            Box::pin(std::future::pending())
        } else {
            Box::pin(async { Ok(()) })
        }
    }
}

fn lost(task: TaskId) -> CoordinatorEvent {
    lost_in(task, GEN)
}

fn lost_in(task: TaskId, generation: u32) -> CoordinatorEvent {
    CoordinatorEvent::TaskLost {
        task,
        generation,
        worker_dead: true,
        error: InternalError {
            message: "worker lost".to_owned(),
        }
        .into(),
    }
}

impl FakeIo {
    fn new(end: u8) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            tx,
            rx: tokio::sync::Mutex::new(rx),
            end: AtomicU8::new(end),
            lose: AtomicBool::new(false),
            hang_latest: AtomicBool::new(false),
            downstream: Mutex::new(Vec::new()),
            initial_calls: AtomicUsize::new(0),
            latest_start: AtomicBool::new(false),
            generation: AtomicU32::new(GEN),
            ranges: Mutex::new(Vec::new()),
            epoch_plans: Mutex::new(Vec::new()),
            split_count: AtomicU32::new(1),
            units_per_split: AtomicU32::new(1),
            sent: Mutex::new(Vec::new()),
            told: Mutex::new(Vec::new()),
            told_fails: AtomicBool::new(false),
            told_cancels: AtomicBool::new(false),
            destructive: AtomicBool::new(false),
            writer: FakeWriter {
                commits: AtomicUsize::new(0),
                cancel_on_commit: Mutex::new(None),
                failures: Mutex::default(),
            },
            hook: None,
            limits: Mutex::new(Vec::new()),
            prepared: AtomicUsize::new(0),
            late: Mutex::new(Vec::new()),
            key_load: Mutex::new(Vec::new()),
            state: Mutex::new(Vec::new()),
            future: Mutex::new(Vec::new()),
            future_calls: Mutex::new(Vec::new()),
            bad: AtomicU64::new(0),
            bad_calls: Mutex::new(Vec::new()),
            read_gaps: Mutex::new(Vec::new()),
            cut_gaps: Mutex::new(Vec::new()),
            gap_calls: Mutex::new(Vec::new()),
            newest: Mutex::new(None),
            facts: Mutex::new(Vec::new()),
            alerts: Mutex::new(Vec::new()),
            times: Mutex::new(Vec::new()),
        }
    }

    fn start_epochs(&self) -> Vec<(TaskId, EpochId, usize)> {
        self.sent
            .lock()
            .map(|sent| {
                sent.iter()
                    .filter_map(|(t, m)| match m {
                        SourceControl::StartEpoch { context, units, .. } => {
                            Some((*t, context.epoch, units.len()))
                        }
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl CoordinatorIo for FakeIo {
    fn send(&self, task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<(), KrishivError>> {
        if let SourceControl::StartEpoch { context, .. } = &msg {
            let event = if self.lose.load(Ordering::SeqCst) {
                lost_in(task, self.generation.load(Ordering::SeqCst))
            } else {
                CoordinatorEvent::Ack(BarrierAck {
                    generation: self.generation.load(Ordering::SeqCst),
                    late_rows: self.late.lock().map(|l| l.clone()).unwrap_or_default(),
                    key_load: self.key_load.lock().map(|l| l.clone()).unwrap_or_default(),
                    state: self.state.lock().map(|l| l.clone()).unwrap_or_default(),
                    future_rows: self.future.lock().map(|l| l.clone()).unwrap_or_default(),
                    bad_records: self.bad.load(Ordering::SeqCst),
                    source_gaps: self.read_gaps.lock().map(|l| l.clone()).unwrap_or_default(),
                    ..ack(context.epoch, task)
                })
            };
            let _sent = self.tx.send(event);
            if task.partition == 0 {
                for down in self
                    .downstream
                    .lock()
                    .map(|d| d.clone())
                    .unwrap_or_default()
                {
                    let _sent = self.tx.send(CoordinatorEvent::Ack(BarrierAck {
                        generation: self.generation.load(Ordering::SeqCst),
                        ..ack(context.epoch, down)
                    }));
                }
            }
        }
        if let Ok(mut sent) = self.sent.lock() {
            sent.push((task, msg));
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
        self.initial_calls.fetch_add(1, Ordering::SeqCst);
        let start = if self.latest_start.load(Ordering::SeqCst) {
            self.end.load(Ordering::SeqCst)
        } else {
            0
        };
        Box::pin(async move { Ok(off(start)) })
    }

    fn latest_offset<'a>(
        &'a self,
        _source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        if let Ok(mut limits) = self.limits.lock() {
            limits.push(limit.clone());
        }
        let end = self.end.load(Ordering::SeqCst);
        if self.hang_latest.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        Box::pin(async move { Ok(start.keys().map(|s| (s.clone(), off(end))).collect()) })
    }

    fn head(&self, _source: SourceId, cut: &Offsets) -> Option<Offsets> {
        let newest = self.newest.lock().ok().and_then(|n| *n)?;
        Some(cut.keys().map(|s| (s.clone(), off(newest))).collect())
    }

    fn reached(&self, _split: &SourceSplit, at: &SourceOffset, head: &SourceOffset) -> bool {
        at.bytes[0] >= head.bytes[0]
    }

    fn epoch_facts(&self, epoch: EpochId, facts: &EpochFacts) {
        if let Ok(mut all) = self.facts.lock() {
            all.push((epoch.0, facts.clone()));
        }
    }

    fn late_rows(&self, alert: &LateRowsAlert, totals: &BTreeMap<u32, u64>) {
        if let Ok(mut all) = self.alerts.lock() {
            all.push((alert.clone(), totals.clone()));
        }
    }

    fn future_rows(
        &self,
        epoch: EpochId,
        rows: &BTreeMap<WatermarkId, u64>,
        totals: &BTreeMap<WatermarkId, u64>,
    ) {
        if let Ok(mut all) = self.future_calls.lock() {
            all.push((epoch.0, rows.clone(), totals.clone()));
        }
    }

    fn bad_records(&self, epoch: EpochId, records: u64, total: u64) {
        if let Ok(mut all) = self.bad_calls.lock() {
            all.push((epoch.0, records, total));
        }
    }

    fn take_gaps(&self, _source: SourceId) -> Vec<SourceGap> {
        self.cut_gaps.lock().map(|g| g.clone()).unwrap_or_default()
    }

    fn source_gaps(
        &self,
        epoch: EpochId,
        gaps: &[SourceGap],
        _totals: &BTreeMap<SourceSplit, SourceLoss>,
    ) {
        if let Ok(mut all) = self.gap_calls.lock() {
            all.push((epoch.0, gaps.to_vec()));
        }
    }

    fn data_time(&self, at_us: Option<i64>) {
        if let Ok(mut all) = self.times.lock() {
            all.push(at_us);
        }
    }

    fn supports_available_now(&self, _source: SourceId) -> bool {
        true
    }

    /// The targets: the end now.
    fn prepare_available_now<'a>(
        &'a self,
        _source: SourceId,
        start: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        self.prepared.fetch_add(1, Ordering::SeqCst);
        let end = self.end.load(Ordering::SeqCst);
        if self.hang_latest.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        Box::pin(async move { Ok(start.keys().map(|s| (s.clone(), off(end))).collect()) })
    }

    /// `MaxRows(n)` moves at most `n` from the start, never past `until` or the end.
    fn latest_offset_until<'a>(
        &'a self,
        _source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
        until: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        let end = self.end.load(Ordering::SeqCst);
        let step = match limit {
            ReadLimit::MaxRows(n) => u8::try_from(*n).unwrap_or(u8::MAX),
            _ => u8::MAX,
        };
        Box::pin(async move {
            Ok(start
                .iter()
                .map(|(s, from)| {
                    let to = from.bytes[0]
                        .saturating_add(step)
                        .min(end)
                        .min(until.get(s).map_or(end, |u| u.bytes[0]));
                    (s.clone(), off(to))
                })
                .collect())
        })
    }

    fn splits(&self, _source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>> {
        let count = self.split_count.load(Ordering::SeqCst);
        Box::pin(async move { Ok((0..count).map(numbered_split).collect()) })
    }

    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, KrishivError>> {
        if let (Ok(mut ranges), Some(to)) = (self.ranges.lock(), to) {
            ranges.push((from.bytes[0], to.bytes[0]));
        }
        Box::pin(async move {
            Ok(vec![ReadUnit {
                split: split.split.clone(),
                index: 0,
                version: 1,
                descriptor: Arc::from(Vec::new()),
            }])
        })
    }

    /// The units of the splits in turns, as a planner over the whole epoch may order them.
    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SourceSplit, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<(SourceSplit, ReadUnit)>, KrishivError>> {
        if let Ok(mut plans) = self.epoch_plans.lock() {
            plans.push(ranges.keys().cloned().collect());
        }
        Box::pin(async move {
            let mut units = Vec::new();
            for index in 0..self.units_per_split.load(Ordering::SeqCst) {
                for (split, (from, to)) in ranges {
                    for unit in self.read_units(split, from, Some(to)).await? {
                        units.push((split.clone(), ReadUnit { index, ..unit }));
                    }
                }
            }
            Ok(units)
        })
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
        source: SourceId,
        epoch: EpochId,
        offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            if let Ok(mut told) = self.told.lock() {
                told.push((source, epoch, offsets.clone()));
            }
            if self.told_cancels.load(Ordering::SeqCst) {
                let _sent = self.tx.send(CoordinatorEvent::Cancel);
                std::future::pending::<()>().await;
            }
            if self.told_fails.load(Ordering::SeqCst) {
                return Err(InternalError {
                    message: "cleanup failed".to_owned(),
                }
                .into());
            }
            Ok(())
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

fn config(writer: WriterId) -> LoopConfig {
    LoopConfig {
        generation: GEN,
        writer,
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

fn new_loop<'a>(io: &'a FakeIo, store: &'a MemoryCheckpointStore) -> EpochBatchedLoop<'a> {
    new_loop_with(io, store, config(WriterId([7; 16])))
}

fn new_loop_with<'a>(
    io: &'a FakeIo,
    store: &'a MemoryCheckpointStore,
    config: LoopConfig,
) -> EpochBatchedLoop<'a> {
    EpochBatchedLoop::new(
        io,
        store,
        config,
        WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new()),
        NoDataRule::new(true, false),
        EpochId::FIRST,
    )
}

#[tokio::test]
async fn epochs_run_from_record_to_commit_and_every_task_gets_start_epoch() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);

    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    io.end.store(9, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(20, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );

    // R2: the split's start was asked once, into record 0; record 1 holds none.
    assert_eq!(io.initial_calls.load(Ordering::SeqCst), 1);
    let record0 = store
        .get(&record_path(EpochId(0)))
        .map(|b| decode_record(EpochId(0), &b));
    let Some(Ok(record0)) = record0 else {
        panic!("record 0 missing or unreadable");
    };
    assert_eq!(record0.body.start_offsets.get(&split()), Some(&off(0)));
    assert_eq!(
        record0
            .body
            .end_offsets
            .and_then(|e| e.get(&split()).cloned()),
        Some(off(5))
    );
    let record1 = store
        .get(&record_path(EpochId(1)))
        .map(|b| decode_record(EpochId(1), &b));
    let Some(Ok(record1)) = record1 else {
        panic!("record 1 missing or unreadable");
    };
    assert!(record1.body.start_offsets.is_empty());
    assert_eq!(record1.body.context.batch_timestamp_us, 20);
    // Each record names the one it follows and the start entry of its run.
    assert_eq!(follows(&store, 0), Some((START_SLOT, None)));
    assert_eq!(follows(&store, 1), Some((START_SLOT, Some(EpochId(0)))));
    // R3: both tasks got `StartEpoch` each epoch; only the split's owner has units.
    let starts = io.start_epochs();
    assert_eq!(
        starts,
        vec![
            (task(0), EpochId(0), 1),
            (task(1), EpochId(0), 0),
            (task(0), EpochId(1), 1),
            (task(1), EpochId(1), 0),
        ]
    );
    // Durable and Committed.
    assert!(store.get(&manifest_path(1)).is_some());
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 2);
    for e in [0, 1] {
        let marker = store
            .get(&marker_path(EpochId(e)))
            .map(|b| decode_marker(EpochId(e), &b));
        assert!(
            matches!(marker, Some(Ok(_))),
            "commits/{e} missing or unreadable"
        );
    }
}

/// A source may cut by the size of the whole epoch (Spark's `minPartitions`), so all tasks' ranges
/// are planned in one call, and each task gets only its own split's units.
#[tokio::test]
async fn one_call_plans_the_units_of_every_task() {
    let io = FakeIo::new(5);
    io.split_count.store(2, Ordering::SeqCst);
    io.units_per_split.store(2, Ordering::SeqCst);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);

    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );

    let plans = io.epoch_plans.lock().map(|p| p.clone()).unwrap_or_default();
    assert_eq!(plans, vec![vec![numbered_split(0), numbered_split(1)]]);
    let mut started: Vec<Vec<(SourceSplit, u32)>> = io
        .sent
        .lock()
        .map(|sent| {
            sent.iter()
                .filter_map(|(_, m)| match m {
                    SourceControl::StartEpoch { units, .. } => {
                        Some(units.iter().map(|(s, u)| (s.clone(), u.index)).collect())
                    }
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    started.sort();
    assert_eq!(
        started,
        vec![
            vec![(numbered_split(0), 0), (numbered_split(0), 1)],
            vec![(numbered_split(1), 0), (numbered_split(1), 1)],
        ]
    );
}

#[tokio::test]
async fn markers_are_written_only_for_epochs_that_close_a_commit_group() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut cfg = config(WriterId([7; 16]));
    cfg.commit_every = 2;
    let mut run = new_loop_with(&io, &store, cfg);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert!(store.get(&manifest_path(0)).is_some());
    assert!(store.get(&marker_path(EpochId(0))).is_none());
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 0);
    io.end.store(9, Ordering::SeqCst);
    let second = run.run_epoch(20, &[]).await;
    assert!(
        matches!(second, Ok(EpochOutcome::Ran(EpochId(1)))),
        "{second:?}"
    );
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert!(store.get(&marker_path(EpochId(0))).is_none());
    assert!(store.get(&marker_path(EpochId(1))).is_some());
}

/// A stop read during an epoch lets it finish; `stop` then commits the open group once, with its
/// marker, and every later call is refused.
#[tokio::test]
async fn a_stop_commits_the_open_group_with_its_marker() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut cfg = config(WriterId([7; 16]));
    cfg.commit_every = 3;
    let mut run = new_loop_with(&io, &store, cfg);
    next_epoch(&mut run, &io, 0).await;
    assert!(!run.stop_requested());
    assert!(io.tx.send(CoordinatorEvent::Stop).is_ok());
    next_epoch(&mut run, &io, 1).await;
    assert!(run.stop_requested());
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 0);
    assert_eq!(run.stop().await.ok(), Some(EpochOutcome::Stopped));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert!(store.get(&marker_path(EpochId(0))).is_none());
    assert!(store.get(&marker_path(EpochId(1))).is_some());
    assert!(run.run_epoch(30, &[]).await.is_err());
    assert!(run.stop().await.is_err());
}

/// A stop with no open group commits nothing.
#[tokio::test]
async fn a_stop_without_an_open_group_commits_nothing() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    next_epoch(&mut run, &io, 0).await;
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert_eq!(run.stop().await.ok(), Some(EpochOutcome::Stopped));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
}

/// A failed marker write fails the stop.
#[tokio::test]
async fn a_stop_whose_marker_is_another_writers_fails() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let theirs = store
        .put_if_absent(&marker_path(EpochId(0)), b"not ours")
        .await;
    assert!(theirs.is_ok());
    let mut cfg = config(WriterId([7; 16]));
    cfg.commit_every = 2;
    let mut run = new_loop_with(&io, &store, cfg);
    next_epoch(&mut run, &io, 0).await;
    assert!(run.stop().await.is_err());
    assert!(run.run_epoch(10, &[]).await.is_err());
}

#[tokio::test]
async fn another_writers_marker_ends_the_attempt_after_the_commit() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let theirs = store
        .put_if_absent(&marker_path(EpochId(0)), b"not ours")
        .await;
    assert!(theirs.is_ok());
    let mut run = new_loop(&io, &store);
    assert!(run.run_epoch(10, &[]).await.is_err());
    assert!(store.get(&manifest_path(0)).is_some());
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert!(run.run_epoch(20, &[]).await.is_err());
}

#[tokio::test]
async fn an_epoch_with_no_new_data_writes_nothing() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(
        run.run_epoch(20, &[]).await.ok(),
        Some(EpochOutcome::NoData)
    );
    assert!(store.get(&record_path(EpochId(1))).is_none());
    // The next epoch with data is still epoch 1 (R1: batchId = epoch, no gap).
    io.end.store(6, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(30, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
}

#[tokio::test]
async fn another_writers_record_ends_the_attempt_and_the_loop_refuses_later_calls() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let theirs = store
        .put_if_absent(&record_path(EpochId(0)), b"not ours")
        .await;
    assert!(theirs.is_ok());
    let mut run = new_loop(&io, &store);
    let taken = run.run_epoch(10, &[]).await.err();
    assert_eq!(
        taken.map(|e| e.error_class()),
        Some(ErrorClass::ConcurrentStreamLogUpdate)
    );
    assert!(
        io.start_epochs().is_empty(),
        "no task started on a record that is not ours"
    );
    assert!(run.run_epoch(20, &[]).await.is_err());
}

#[tokio::test]
async fn a_task_lost_before_its_ack_fails_the_epoch_before_its_manifest() {
    let io = FakeIo::new(5);
    io.lose.store(true, Ordering::SeqCst);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    assert!(run.run_epoch(10, &[]).await.is_err());
    assert!(store.get(&record_path(EpochId(0))).is_some());
    assert!(store.get(&manifest_path(0)).is_none());
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_cancel_before_the_record_create_starts_drops_it_and_ends_the_run() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    // Queued before the record's create: the `select` reads the event first, so the create is
    // still queued and is dropped (only a create already in flight finishes, R12).
    assert!(io.tx.send(CoordinatorEvent::Cancel).is_ok());
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Cancelled)
    );
    assert!(store.get(&record_path(EpochId(0))).is_none());
    assert!(
        io.start_epochs().is_empty(),
        "no task started after the cancel"
    );
    assert!(store.get(&manifest_path(0)).is_none());
    assert!(
        run.run_epoch(20, &[]).await.is_err(),
        "a cancelled run takes no epoch"
    );
}

#[tokio::test]
async fn a_cancel_after_the_sink_commit_leaves_the_group_without_its_marker() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    // The sink commit queues the cancel, so the loop reads it before `commits/0` starts: the group
    // stays uncommitted (a restart commits it again, S0 §5.3).
    if let Ok(mut cancel) = io.writer.cancel_on_commit.lock() {
        *cancel = Some(io.tx.clone());
    }
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Cancelled)
    );
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert!(store.get(&manifest_path(0)).is_some());
    assert!(store.get(&marker_path(EpochId(0))).is_none());
    assert!(
        run.run_epoch(20, &[]).await.is_err(),
        "a cancelled run takes no epoch"
    );
}

fn hooked(during: Option<CoordinatorEvent>, user_error: bool) -> FakeIo {
    let mut io = FakeIo::new(5);
    let mut hook = FakeHook::new(io.tx.clone(), during);
    hook.user_error = user_error;
    io.hook = Some(hook);
    io
}

fn hook_log(io: &FakeIo) -> Vec<String> {
    io.hook.as_ref().map(FakeHook::log).unwrap_or_default()
}

fn message(e: &KrishivError) -> String {
    e.to_string()
}

#[tokio::test]
async fn the_hook_runs_once_per_epoch_in_order_before_the_manifest() {
    let io = hooked(None, false);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    io.end.store(9, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(20, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
    assert_eq!(
        hook_log(&io),
        vec!["call 0", "returned 0", "call 1", "returned 1"]
    );
    assert!(store.get(&manifest_path(1)).is_some());
}

/// T12 (R14, S0 §2.7): a worker dies during the call. The call's actions are cancelled, the
/// call is waited for, its outcome is dropped (a normal return or the user's error alike) and
/// the attempt fails with the lost task; the epoch gets no manifest and no commit.
#[tokio::test]
async fn a_worker_lost_during_the_call_drops_its_outcome_and_fails_with_the_loss() {
    for user_error in [false, true] {
        let io = hooked(Some(lost(task(1))), user_error);
        let store = MemoryCheckpointStore::new();
        let mut run = new_loop(&io, &store);
        let outcome = run.run_epoch(10, &[]).await;
        let Err(error) = outcome else {
            panic!("user_error {user_error}: the epoch ran: {outcome:?}");
        };
        assert!(
            message(&error).contains("worker lost"),
            "user_error {user_error}: {error}"
        );
        assert_eq!(
            hook_log(&io),
            vec!["call 0", "cancel 0", "returned 0"],
            "user_error {user_error}"
        );
        assert!(store.get(&manifest_path(0)).is_none());
        assert_eq!(io.writer.commits.load(Ordering::SeqCst), 0);
        assert!(run.retryable(), "user_error {user_error}");
        assert!(run.run_epoch(20, &[]).await.is_err());
    }
}

/// S0 §2.7: a call that does not return after its cancel holds the retry for twice
/// `cancelGracePeriod`; then the attempt fails with the primary failure, not retryable, and
/// the call is kept until it returns.
#[tokio::test(start_paused = true)]
async fn a_call_still_running_after_its_grace_fails_the_query_and_is_kept_until_it_returns() {
    let mut io = hooked(Some(lost(task(1))), false);
    if let Some(hook) = io.hook.as_mut() {
        hook.ignores_cancel = true;
    }
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    let started = tokio::time::Instant::now();
    let outcome = run.run_epoch(10, &[]).await;
    let Err(error) = outcome else {
        panic!("the epoch ran: {outcome:?}");
    };
    assert!(message(&error).contains("worker lost"), "{error}");
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    assert!(!run.retryable());
    assert_eq!(hook_log(&io), vec!["call 0", "cancel 0"]);
    assert!(store.get(&manifest_path(0)).is_none());

    // A dropped wait keeps the call.
    let dropped = tokio::time::timeout(Duration::from_secs(1), run.wait_straggler()).await;
    assert!(dropped.is_err());
    assert!(!run.retryable());
    if let Some(hook) = io.hook.as_ref() {
        hook.released.notify_one();
    }
    run.wait_straggler().await;
    assert!(run.retryable());
    assert_eq!(hook_log(&io), vec!["call 0", "cancel 0", "returned 0"]);
    // Nothing left to wait for.
    run.wait_straggler().await;
}

/// A call that returns while its cancel hangs is not a straggler: the wait ends at the grace
/// bound and the failure stays retryable.
#[tokio::test(start_paused = true)]
async fn a_hanging_cancel_after_the_call_returned_leaves_the_failure_retryable() {
    let mut io = hooked(Some(lost(task(1))), false);
    if let Some(hook) = io.hook.as_mut() {
        hook.cancel_hangs = true;
    }
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    let started = tokio::time::Instant::now();
    let outcome = run.run_epoch(10, &[]).await;
    assert!(outcome.is_err(), "{outcome:?}");
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    assert!(run.retryable());
    assert_eq!(hook_log(&io), vec!["call 0", "cancel 0", "returned 0"]);
}

#[tokio::test]
async fn a_cancel_during_the_call_cancels_its_actions_and_waits_for_it() {
    let io = hooked(Some(CoordinatorEvent::Cancel), false);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Cancelled)
    );
    assert_eq!(hook_log(&io), vec!["call 0", "cancel 0", "returned 0"]);
    assert!(store.get(&manifest_path(0)).is_none());
    assert!(run.run_epoch(20, &[]).await.is_err());
}

#[tokio::test]
async fn a_user_error_with_no_failure_recorded_ends_the_attempt_with_it() {
    let io = hooked(None, true);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    let outcome = run.run_epoch(10, &[]).await;
    let Err(error) = outcome else {
        panic!("the epoch ran: {outcome:?}");
    };
    assert!(message(&error).contains("user error"), "{error}");
    assert_eq!(hook_log(&io), vec!["call 0", "returned 0"]);
    assert!(store.get(&manifest_path(0)).is_none());
}

fn closed(task: TaskId, generation: u32) -> CoordinatorEvent {
    CoordinatorEvent::Closed { task, generation }
}

fn after_failure(previous_tasks: Vec<TaskId>) -> LoopConfig {
    LoopConfig {
        previous: Some(PreviousGeneration {
            generation: GEN - 1,
            tasks: previous_tasks,
        }),
        ..config(WriterId([7; 16]))
    }
}

impl FakeIo {
    /// Every `Release` sent, in order.
    fn releases(&self) -> Vec<(TaskId, EpochId)> {
        self.sent
            .lock()
            .map(|sent| {
                sent.iter()
                    .filter_map(|(task, msg)| match msg {
                        SourceControl::Release { epoch } => Some((*task, *epoch)),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Runs the next epoch with new data and checks it ran.
async fn next_epoch(run: &mut EpochBatchedLoop<'_>, io: &FakeIo, n: u8) {
    io.end.store(n + 1, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(i64::from(n), &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(u64::from(n))))
    );
}

/// The release limit the manifest of `epoch` records.
fn kept_from(store: &MemoryCheckpointStore, epoch: u64) -> Option<EpochId> {
    let entry = decode_entry(&store.get(&manifest_path(epoch))?).ok()?;
    match entry.body {
        Ok(EntryBody::Checkpoint(manifest)) => manifest.kept_from,
        _ => None,
    }
}

/// R16 (b): a manifest leaving retention is deleted, then its epoch is released to every live
/// source task; the newest `minEpochsToRetain` manifests stay. That happens once the checkpoint
/// that records the limit is followed by another one.
#[tokio::test]
async fn a_manifest_leaving_retention_is_deleted_then_released_to_every_task() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store).with_retention(Retention::new(2, [], Inherited::FRESH));
    next_epoch(&mut run, &io, 0).await;
    next_epoch(&mut run, &io, 1).await;
    next_epoch(&mut run, &io, 2).await;
    for (epoch, limit) in [(0, 0), (1, 0), (2, 1)] {
        assert_eq!(kept_from(&store, epoch), Some(EpochId(limit)), "{epoch}");
    }
    assert!(io.releases().is_empty());
    next_epoch(&mut run, &io, 3).await;
    assert_eq!(store.get(&manifest_path(0)), None);
    assert_eq!(kept_from(&store, 1), Some(EpochId(0)));
    assert_eq!(kept_from(&store, 2), Some(EpochId(1)));
    assert_eq!(kept_from(&store, 3), Some(EpochId(2)));
    assert_eq!(
        io.releases(),
        vec![(task(0), EpochId(0)), (task(1), EpochId(0))]
    );
    // Records and markers stay (they go with S7's cleanup, back to the oldest retained).
    assert!(store.get(&record_path(EpochId(0))).is_some());
    assert!(store.get(&marker_path(EpochId(0))).is_some());
    assert_eq!(run.retention().oldest_retained(), Some(EpochId(2)));
}

/// What the sweep is told: the newest durable checkpoint and the oldest one a start may fall back
/// to, before the entries below it are deleted.
#[tokio::test]
async fn the_log_position_follows_the_durable_checkpoints() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store).with_retention(Retention::new(1, [], Inherited::FRESH));
    let position = run.log_position();
    assert_eq!((position.held(), position.begun()), (None, START_SLOT));
    for (n, oldest) in [(0_u8, 0_u64), (1, 0), (2, 1), (3, 2)] {
        next_epoch(&mut run, &io, n).await;
        let newest = checkpoint(u64::from(n)).slot;
        let held = Held {
            newest,
            oldest: checkpoint(oldest).slot,
        };
        assert_eq!((position.held(), position.begun()), (Some(held), newest));
    }
}

/// Writer-token design, hints: each durable checkpoint gets a hint named by its slot, and the
/// hints below the one before it go; a hint store that fails does not fail the run.
#[tokio::test]
async fn a_durable_checkpoint_leaves_its_hint_and_the_one_before_it() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let older = hint_path(0);
    store.put_if_absent(&older, b"").await.unwrap();
    let mut run = new_loop(&io, &store).with_retention(Retention::new(2, [], Inherited::FRESH));
    let hints = || async { store.list("log-hints/").await.unwrap() };
    let hint = |e: u64| hint_path(checkpoint(e).slot);
    next_epoch(&mut run, &io, 0).await;
    store.fail_delete(&older);
    next_epoch(&mut run, &io, 1).await;
    assert_eq!(hints().await, [older.clone(), hint(0), hint(1)]);
    store.heal_delete(&older);
    next_epoch(&mut run, &io, 2).await;
    assert_eq!(hints().await, [hint(1), hint(2)]);
}

/// 0.4 durable-state note, D3: the cell the stateful tasks read rises with each `Release`. A run
/// that found manifests releases nothing before its own checkpoints allow it: the run it follows
/// may not have recorded how far it removed state.
#[tokio::test]
async fn the_released_cell_rises_with_each_release_and_not_at_a_start() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store).with_retention(Retention::new(2, [], Inherited::FRESH));
    let released = run.core.config.released.clone();
    for n in 0..3 {
        next_epoch(&mut run, &io, n).await;
        assert_eq!(released.get(), None, "{n}");
    }
    next_epoch(&mut run, &io, 3).await;
    assert_eq!(released.get(), Some(EpochId(0)));
    next_epoch(&mut run, &io, 4).await;
    assert_eq!(released.get(), Some(EpochId(1)));

    let found = [
        (checkpoint(7), ManifestState::Usable),
        (checkpoint(8), ManifestState::Usable),
    ];
    let inherited = Inherited {
        kept_from: EpochId(7),
        recorded: true,
    };
    let run = new_loop(&io, &store).with_retention(Retention::new(2, found, inherited));
    assert_eq!(run.core.config.released.get(), None);
}

/// R16 (b): a failed delete releases nothing past it; it is tried again with the next durable
/// manifest, and the release then names the newest deleted.
#[tokio::test]
async fn a_failed_manifest_delete_holds_the_release_until_it_is_deleted() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store).with_retention(Retention::new(1, [], Inherited::FRESH));
    next_epoch(&mut run, &io, 0).await;
    next_epoch(&mut run, &io, 1).await;
    store.fail_delete(&manifest_path(0));
    next_epoch(&mut run, &io, 2).await;
    assert!(store.get(&manifest_path(0)).is_some());
    assert!(
        io.releases().is_empty(),
        "nothing released past a manifest still readable"
    );
    store.heal_delete(&manifest_path(0));
    next_epoch(&mut run, &io, 3).await;
    for e in [0, 1] {
        assert_eq!(store.get(&manifest_path(e)), None, "{e}");
    }
    assert_eq!(
        io.releases(),
        vec![(task(0), EpochId(1)), (task(1), EpochId(1))]
    );
}

/// R16 (b): the settled listing's manifests count; an unreadable one takes no slot and is deleted
/// once the release limit passed it. It names nothing, so a failed delete of it holds no release;
/// it is tried again.
#[tokio::test]
async fn listed_manifests_count_and_an_unreadable_one_is_only_deleted() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    for (e, body) in [(0_u64, b"old".as_slice()), (1, b"bad".as_slice())] {
        assert!(matches!(
            crate::coordinator::store::create(&store, &manifest_path(e), body).await,
            crate::coordinator::store::CreateOutcome::Created
        ));
    }
    let found = [
        (checkpoint(0), ManifestState::Usable),
        (checkpoint(1), ManifestState::Unreadable),
    ];
    let mut run = new_loop(&io, &store).with_retention(Retention::new(1, found, Inherited::FRESH));
    store.fail_delete(&manifest_path(1));
    // The run's first epoch (2, as after a restore at 0) records that 0 and 1 may go.
    run.next = EpochId(2);
    log_after(&mut run, Some(EpochId(1)));
    next_epoch(&mut run, &io, 2).await;
    assert!(store.get(&manifest_path(0)).is_some());
    assert!(io.releases().is_empty());
    next_epoch(&mut run, &io, 3).await;
    assert_eq!(store.get(&manifest_path(0)), None);
    assert!(store.get(&manifest_path(1)).is_some());
    assert_eq!(
        io.releases(),
        vec![(task(0), EpochId(1)), (task(1), EpochId(1))]
    );
    store.heal_delete(&manifest_path(1));
    next_epoch(&mut run, &io, 4).await;
    assert_eq!(store.get(&manifest_path(1)), None);
    assert_eq!(io.releases().last(), Some(&(task(1), EpochId(2))));
}

/// A store whose create of `trigger` reports a task lost while that create is in flight: the
/// event is sent from inside the put, which then takes a second before it lands.
struct LoseDuringPut {
    inner: MemoryCheckpointStore,
    trigger: String,
    event: Mutex<Option<(mpsc::UnboundedSender<CoordinatorEvent>, CoordinatorEvent)>>,
    puts: Mutex<Vec<String>>,
}

impl CheckpointStore for LoseDuringPut {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<crate::coordinator::store::PutOutcome, KrishivError>> {
        Box::pin(async move {
            if let Ok(mut puts) = self.puts.lock() {
                puts.push(path.to_owned());
            }
            if path == self.trigger {
                let event = self.event.lock().ok().and_then(|mut e| e.take());
                if let Some((tx, event)) = event {
                    let _sent = tx.send(event);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
            self.inner.put_if_absent(path, bytes).await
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

// T13 (R12): a failure read while e's manifest create is in flight lets that create finish, starts
// no later write (no sink commit, no marker, no next record) and ends the generation's run.
#[tokio::test(start_paused = true)]
async fn a_failure_during_the_manifest_write_lets_it_finish_and_starts_no_new_write() {
    let io = FakeIo::new(5);
    let manifest = manifest_path(0);
    let store = LoseDuringPut {
        inner: MemoryCheckpointStore::new(),
        trigger: manifest.clone(),
        event: Mutex::new(Some((io.tx.clone(), lost(task(1))))),
        puts: Mutex::new(Vec::new()),
    };
    let mut run = EpochBatchedLoop::new(
        &io,
        &store,
        config(WriterId([7; 16])),
        WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new()),
        NoDataRule::new(true, false),
        EpochId::FIRST,
    );
    let failed = run.run_epoch(10, &[]).await;
    let Err(error) = failed else {
        panic!("the loss fails the epoch: {failed:?}");
    };
    assert!(
        message(&error).contains("worker lost"),
        "{}",
        message(&error)
    );
    assert!(
        store.inner.get(&manifest).is_some(),
        "the manifest create in flight finished before the run returned"
    );
    assert!(store.inner.get(&marker_path(EpochId(0))).is_none());
    assert_eq!(
        io.writer.commits.load(Ordering::SeqCst),
        0,
        "no sink commit"
    );
    io.end.store(9, Ordering::SeqCst);
    assert!(
        run.run_epoch(20, &[]).await.is_err(),
        "the failed generation takes no epoch"
    );
    let puts = store.puts.lock().map(|p| p.clone()).unwrap_or_default();
    assert_eq!(puts, vec![record_path(EpochId(0)), manifest]);
    assert_eq!(
        run.close_outcome(),
        CloseOutcome {
            tried: true,
            all_closed: Some(true)
        }
    );
}

fn loop_with_rule<'a>(
    io: &'a FakeIo,
    store: &'a MemoryCheckpointStore,
    rule: NoDataRule,
) -> EpochBatchedLoop<'a> {
    EpochBatchedLoop::new(
        io,
        store,
        config(WriterId([7; 16])),
        WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new()),
        rule,
        EpochId::FIRST,
    )
}

const ALWAYS: [OperatorNoData; 1] = [OperatorNoData {
    policy: NoDataEpoch::Always,
    input_watermark_us: 0,
}];

// T10 (R3, R8): an operator that asks for a no-data epoch gets one: every source task gets
// `StartEpoch` with empty `units` and acks, and the epoch runs to its manifest and commit.
#[tokio::test]
async fn a_no_data_epoch_starts_every_task_with_no_units_and_runs_to_its_commit() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = loop_with_rule(&io, &store, NoDataRule::new(true, false));
    assert_eq!(
        run.run_epoch(10, &ALWAYS).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(
        run.run_epoch(20, &ALWAYS).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
    let starts: Vec<(TaskId, usize)> = io
        .start_epochs()
        .into_iter()
        .filter(|(_, e, _)| *e == EpochId(1))
        .map(|(t, _, n)| (t, n))
        .collect();
    assert_eq!(starts, vec![(task(0), 0), (task(1), 0)]);
    assert_eq!(written(&store, 1), Some((EpochId(1), acks_note(2))));
    assert!(store.get(&marker_path(EpochId(1))).is_some());
    let record = store
        .get(&record_path(EpochId(1)))
        .and_then(|b| decode_record(EpochId(1), &b).ok());
    assert!(record.is_some_and(|r| r.body.start_offsets.is_empty()));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 2);
    // A `Never` operator asks for none.
    let never = [OperatorNoData {
        policy: NoDataEpoch::Never,
        input_watermark_us: 0,
    }];
    assert_eq!(
        run.run_epoch(30, &never).await.ok(),
        Some(EpochOutcome::NoData)
    );
}

// T10 (R8): off by conf, and none after a `Once` trigger's epoch, even when asked for.
#[tokio::test]
async fn no_data_epoch_is_off_by_conf_and_after_once() {
    for rule in [NoDataRule::new(false, false), NoDataRule::new(true, true)] {
        let io = FakeIo::new(5);
        let store = MemoryCheckpointStore::new();
        let mut run = loop_with_rule(&io, &store, rule);
        assert_eq!(
            run.run_epoch(10, &ALWAYS).await.ok(),
            Some(EpochOutcome::Ran(EpochId(0)))
        );
        assert_eq!(
            run.run_epoch(20, &ALWAYS).await.ok(),
            Some(EpochOutcome::NoData)
        );
        assert!(store.get(&record_path(EpochId(1))).is_none());
        assert!(io.start_epochs().iter().all(|(_, e, _)| *e == EpochId(0)));
    }
}

/// The records `store` holds for epochs `0..=newest`, decoded.
fn stored_records(store: &MemoryCheckpointStore, newest: u64) -> Vec<EpochRecord> {
    (0..=newest)
        .filter_map(|e| store.get(&record_path(EpochId(e))).map(|b| (e, b)))
        .filter_map(|(e, b)| decode_record(EpochId(e), &b).ok().map(|r| r.body))
        .collect()
}

fn ranges(io: &FakeIo) -> Vec<(u8, u8)> {
    io.ranges.lock().map(|r| r.clone()).unwrap_or_default()
}

/// A loop of generation `generation` with writer `writer_byte`, resumed from what `store` holds.
fn resumed<'a>(
    io: &'a FakeIo,
    store: &'a MemoryCheckpointStore,
    generation: u32,
    durable: Option<EpochId>,
) -> EpochBatchedLoop<'a> {
    io.generation.store(generation, Ordering::SeqCst);
    let cfg = LoopConfig {
        generation,
        start_header: EntryHeader::start(None, None, generation),
        ..config(WriterId([u8::try_from(generation).unwrap_or(u8::MAX); 16]))
    };
    let run = new_loop_with(io, store, cfg).resume(Resume {
        records: stored_records(store, 10),
        durable,
        ended_splits: BTreeSet::new(),
        cuts: Vec::new(),
        ..Resume::default()
    });
    match run {
        Ok(mut run) => {
            log_after(&mut run, durable);
            run
        }
        Err(e) => panic!("resume: {}", message(&e)),
    }
}

/// Generation 1 with `latest` starts: epoch 0 runs from the end it found (5), epoch 1's record
/// (5..8) is created and its task is lost before the ack.
async fn fail_in_epoch_one(io: &FakeIo, store: &MemoryCheckpointStore) {
    io.latest_start.store(true, Ordering::SeqCst);
    let mut run = new_loop(io, store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    io.end.store(8, Ordering::SeqCst);
    io.lose.store(true, Ordering::SeqCst);
    assert!(run.run_epoch(20, &[]).await.is_err());
    io.lose.store(false, Ordering::SeqCst);
}

// T7 (R2), epoch-batched, retry in place: rows that arrive between the failure and the retry are
// not in the replayed epoch; it reads to its record's end, and the next epoch reads them.
#[tokio::test]
async fn a_retry_replays_the_pending_record_and_asks_no_start_again() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    fail_in_epoch_one(&io, &store).await;
    let record1 = store.get(&record_path(EpochId(1)));
    io.end.store(12, Ordering::SeqCst);

    let mut retry = resumed(&io, &store, GEN + 1, Some(EpochId(0)));
    assert_eq!(
        retry.run_epoch(30, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
    assert_eq!(
        retry.run_epoch(40, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(2)))
    );
    assert_eq!(
        io.initial_calls.load(Ordering::SeqCst),
        1,
        "the start was resolved once"
    );
    // Epoch 0 read nothing (5..5); the failed and the replayed epoch 1 read 5..8; epoch 2 8..12.
    assert_eq!(ranges(&io), vec![(5, 8), (5, 8), (8, 12)]);
    assert_eq!(
        store.get(&record_path(EpochId(1))),
        record1,
        "record 1 is not created again"
    );
    let records = stored_records(&store, 2);
    let replayed = records.iter().find(|r| r.context.epoch == EpochId(1));
    assert_eq!(
        replayed.map(|r| r.context.batch_timestamp_us),
        Some(20),
        "the replay keeps the record's batch timestamp"
    );
    assert!(store.get(&manifest_path(2)).is_some());
    // The failed generation's second loss, read by the retry, was stale and dropped.
    assert_eq!(retry.stale_losses(), 1);
}

// R2, R9: a restart loads the durable epoch's record only, which does not name the start of a split
// an earlier record resolved. That split is not new: its start is not asked for again, and no epoch
// runs until there is new data.
#[tokio::test]
async fn a_restart_after_epoch_one_runs_no_epoch_without_new_data() {
    let first = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&first, &store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    first.end.store(8, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(20, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );

    let second = FakeIo::new(8);
    second.generation.store(GEN + 1, Ordering::SeqCst);
    let cfg = LoopConfig {
        generation: GEN + 1,
        start_header: EntryHeader::start(None, None, GEN + 1),
        ..config(WriterId([u8::try_from(GEN + 1).unwrap_or(u8::MAX); 16]))
    };
    let mut records = stored_records(&store, 10);
    records.retain(|r| r.context.epoch == EpochId(1));
    let mut restarted = match new_loop_with(&second, &store, cfg).resume(Resume {
        records,
        durable: Some(EpochId(1)),
        ..Resume::default()
    }) {
        Ok(run) => run,
        Err(e) => panic!("resume: {}", message(&e)),
    };
    log_after(&mut restarted, Some(EpochId(1)));
    assert_eq!(
        restarted.run_epoch(30, &[]).await.ok(),
        Some(EpochOutcome::NoData)
    );
    assert_eq!(second.initial_calls.load(Ordering::SeqCst), 0);
    second.end.store(9, Ordering::SeqCst);
    assert_eq!(
        restarted.run_epoch(40, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(2)))
    );
    assert_eq!(ranges(&second), vec![(8, 9)]);
}

// R11, R16 (a): an older generation's loss does not fail this one; its dead worker is skipped
// only by the wait for that generation's close, not by this generation's own close wait.
#[tokio::test(start_paused = true)]
async fn an_older_generations_loss_is_dropped_and_marks_only_its_own_dead_worker() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, after_failure(vec![task(0), task(1)]));
    let _sent = io.tx.send(lost_in(task(1), GEN - 1));
    let _sent = io.tx.send(closed(task(0), GEN - 1));
    let started = tokio::time::Instant::now();
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(started.elapsed(), Duration::ZERO, "task 1's worker is dead");
    assert_eq!(run.stale_losses(), 1);
    // This generation's task 1 is not taken for dead: its own close is waited for.
    let _sent = io.tx.send(closed(task(0), GEN));
    assert!(!run.wait_for_close().await);
    assert_eq!(started.elapsed(), Duration::from_secs(10));
}

// T7 (R2), epoch-batched, new process: a failure before epoch 0's manifest. The new process
// replays record 0 from its recorded `latest` start, not the source's newer end.
#[tokio::test]
async fn a_new_process_replays_epoch_zero_from_its_recorded_latest_start() {
    let first = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    first.latest_start.store(true, Ordering::SeqCst);
    first.lose.store(true, Ordering::SeqCst);
    let mut run = new_loop(&first, &store);
    assert!(run.run_epoch(10, &[]).await.is_err());
    assert!(store.get(&record_path(EpochId(0))).is_some());
    assert!(store.get(&manifest_path(0)).is_none());

    // The new process: the source has rows up to 9 now.
    let second = FakeIo::new(9);
    second.latest_start.store(true, Ordering::SeqCst);
    let mut restarted = resumed(&second, &store, GEN + 1, None);
    assert_eq!(
        restarted.run_epoch(30, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(
        second.initial_calls.load(Ordering::SeqCst),
        0,
        "the recorded start is used"
    );
    assert_eq!(
        restarted.run_epoch(40, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
    // Epoch 0 is 5..5 (no range read); epoch 1 reads the rows that arrived, 5..9.
    assert_eq!(ranges(&second), vec![(5, 9)]);
    let record1 = stored_records(&store, 1)
        .into_iter()
        .find(|r| r.context.epoch == EpochId(1));
    assert_eq!(
        record1.map(|r| r.start_offsets.is_empty()),
        Some(true),
        "record 1 resolves no start"
    );
}

#[test]
fn resume_refuses_a_missing_durable_record_and_a_record_past_the_next_epoch() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let missing = new_loop(&io, &store).resume(Resume {
        records: Vec::new(),
        durable: Some(EpochId(3)),
        ended_splits: BTreeSet::new(),
        cuts: Vec::new(),
        ..Resume::default()
    });
    let Err(e) = missing else {
        panic!("a missing durable record is refused");
    };
    assert!(message(&e).contains("durable epoch 3"), "{}", message(&e));
    let ahead = EpochRecord {
        profile: krishiv_types::stream::ProfileKind::EpochBatched,
        context: krishiv_types::stream::EpochContext {
            epoch: EpochId(2),
            batch_timestamp_us: 0,
            watermark: WatermarkTracker::epoch_batched(
                MultipleWatermarkPolicy::Min,
                BTreeMap::new(),
            )
            .next_record_view(),
        },
        sources: config(WriterId([7; 16])).sources,
        end_offsets: Some(BTreeMap::new()),
        start_offsets: BTreeMap::new(),
        static_versions: BTreeMap::new(),
        checkpoint: true,
        conf: BTreeMap::new(),
    };
    let past = new_loop(&io, &store).resume(Resume {
        records: vec![ahead.clone()],
        durable: None,
        ended_splits: BTreeSet::new(),
        cuts: Vec::new(),
        ..Resume::default()
    });
    let Err(e) = past else {
        panic!("a record past the next epoch is refused");
    };
    assert!(
        message(&e).contains("past the next epoch 0"),
        "{}",
        message(&e)
    );
    let no_ends = new_loop(&io, &store).resume(Resume {
        records: vec![EpochRecord {
            profile: krishiv_types::stream::ProfileKind::EpochBatched,
            end_offsets: None,
            ..ahead
        }],
        durable: None,
        ended_splits: BTreeSet::new(),
        cuts: Vec::new(),
        ..Resume::default()
    });
    let Err(e) = no_ends else {
        panic!("a record without ends is refused");
    };
    assert!(message(&e).contains("no end offsets"), "{}", message(&e));
}

/// R8 after a retry in place: the resumed loop compares with the durable record's eviction
/// value, so `OnWatermarkAdvance` runs no no-data epoch for a watermark it already evicted at.
#[tokio::test]
async fn a_resumed_loop_takes_the_last_eviction_value_from_the_durable_record() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    let mut records = stored_records(&store, 0);
    records[0].context.watermark.for_eviction_us = 50;
    let mut rule = NoDataRule::new(true, false);
    rule.ran();
    let advance = |us| {
        [OperatorNoData {
            policy: NoDataEpoch::OnWatermarkAdvance,
            input_watermark_us: us,
        }]
    };
    let resume = || Resume {
        records: records.clone(),
        durable: Some(EpochId(0)),
        ..Resume::default()
    };
    let mut retry = loop_with_rule(&io, &store, rule.clone())
        .resume(resume())
        .unwrap_or_else(|e| panic!("{}", message(&e)));
    log_after(&mut retry, Some(EpochId(0)));
    assert_eq!(
        retry.run_epoch(20, &advance(40)).await.ok(),
        Some(EpochOutcome::NoData),
        "40 is not above the evicted 50"
    );
    assert_eq!(
        retry.run_epoch(20, &advance(60)).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
    assert_eq!(
        follows(&store, 1),
        Some((START_SLOT, Some(EpochId(0)))),
        "the first record after a resume follows the durable one"
    );
}

/// A committed epoch's acks are not kept for the rest of the run.
#[tokio::test]
async fn committed_epochs_are_forgotten() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    io.end.store(7, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(20, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
    assert_eq!(run.core.tracker.phase(EpochId(0)), None);
    assert_eq!(run.core.tracker.phase(EpochId(1)), None);
}

/// R12: a `Cancel` or a lost task is read while a source call runs, not after it returns.
#[tokio::test]
async fn events_are_read_while_a_source_call_runs() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    io.hang_latest.store(true, Ordering::SeqCst);
    let mut run = new_loop(&io, &store);
    let _sent = io.tx.send(CoordinatorEvent::Cancel);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Cancelled)
    );
    assert!(store.get(&record_path(EpochId(0))).is_none());

    let mut run = new_loop(&io, &store);
    let _sent = io.tx.send(lost(task(0)));
    let failed = run.run_epoch(10, &[]).await;
    assert!(failed.is_err_and(|e| message(&e).contains("worker lost")));
}

/// R4: an epoch waits for the acks of the tasks past the sources too.
#[tokio::test(start_paused = true)]
async fn an_epoch_waits_for_the_aligned_tasks_acks() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let cfg = LoopConfig {
        aligned_tasks: vec![task(9)],
        ..config(WriterId([7; 16]))
    };
    let mut run = new_loop_with(&io, &store, cfg.clone());
    let waiting = tokio::time::timeout(Duration::from_secs(5), run.run_epoch(10, &[])).await;
    assert!(waiting.is_err(), "no ack from task 9 yet");
    assert!(store.get(&manifest_path(0)).is_none());

    let store = MemoryCheckpointStore::new();
    if let Ok(mut down) = io.downstream.lock() {
        down.push(task(9));
    }
    let mut run = new_loop_with(&io, &store, cfg);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(written(&store, 0), Some((EpochId(0), acks_note(3))));
}

mod bound;
mod close_wait;
mod driven;
mod facts;
mod fall_back;
mod groups;
mod no_data;
mod source_told;

/// The calls so far: each manifest's epoch and the position it gives for the split.
fn told(io: &FakeIo) -> Vec<(u64, Option<SourceOffset>)> {
    io.told
        .lock()
        .map(|t| {
            t.iter()
                .map(|(_, epoch, at)| (epoch.0, at.get(&split()).cloned()))
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn a_taken_log_slot_ends_the_run_before_its_commit() {
    for (token, condition) in [
        (Some(5), "KRISHIV_STREAM_WRITER_FENCED.REPLACED"),
        (None, "CONCURRENT_STREAM_LOG_UPDATE"),
    ] {
        let io = FakeIo::new(5);
        let store = MemoryCheckpointStore::new();
        let theirs = store.put_if_absent(&manifest_path(0), b"not ours").await;
        assert!(theirs.is_ok());
        let mut cfg = config(WriterId([7; 16]));
        cfg.start_header = EntryHeader::start(None, token, GEN);
        let mut run = new_loop_with(&io, &store, cfg);
        match run.run_epoch(10, &[]).await {
            Ok(outcome) => panic!("the epoch ended as {outcome:?}"),
            Err(e) => assert!(message(&e).contains(condition), "{e}"),
        }
        assert_eq!(io.writer.commits.load(Ordering::SeqCst), 0);
        assert!(run.run_epoch(20, &[]).await.is_err());
    }
}
