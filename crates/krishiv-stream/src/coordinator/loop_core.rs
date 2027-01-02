// SPDX-License-Identifier: Apache-2.0
//! The parts of the coordinator's loop (S2 §4.5) both profiles share: one `select` over
//! [`CoordinatorIo::next_event`] and the write lane (R12), event and write handling, the R16 (a)
//! close waits, the R16 (b) manifest deletes and releases, and the R14 `foreachBatch` call.
//!
//! [`super::run::EpochBatchedLoop`] and the continuous loop each hold one [`LoopCore`].

use std::collections::{BTreeMap, BTreeSet};
use std::future::poll_fn;
use std::task::Poll;

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::{EpochId, SourceId, SourceOffset, SourceSplit, TaskId, WatermarkId};

use super::cut::Assignment;
use super::data_time::DataTime;
use super::epoch::{AckOutcome, EpochTracker};
use super::facts::EpochFacts;
use super::io::{BatchSinkHook, CoordinatorEvent, CoordinatorIo, Offsets};
use super::log_position::{Held, LogPosition};
use super::retention::{Checkpoint, Leaving, Retention};
use super::run::{CloseOutcome, LoopConfig};
use super::source_commit::SourceCommits;
use super::state_size::StateSizes;
use super::store::{CheckpointStore, CreateOutcome, PutOutcome};
use super::write::{CheckpointWrite, WriteDone, WriteKind, WriteLane};
use crate::ack::BarrierAck;
use crate::checkpoint_file::concurrent_update;
use crate::checkpoint_log::{HINT_DIR, hint_path, hint_slot};
use crate::data_loss::LossTally;
use crate::late_rows::LateRowsTally;
use crate::log_entry::{EntryHeader, entry_path};
use crate::record::{cut_path, record_path};
use crate::recovery::token::replaced;
use crate::source::ReadUnit;
use crate::tally::RowTally;
use crate::task::{AckKind, SourceControl};

/// `$core.race($call)` (see [`LoopCore::race`]): its value, or `return $stop` on `Cancel`.
macro_rules! raced {
    ($core:expr, $call:expr, $stop:expr) => {
        match $core.race($call).await? {
            Some(value) => value,
            None => return $stop,
        }
    };
}
pub(crate) use raced;

/// A warning is logged each time this many more checkpoints were held back.
const HELD_BACK_WARN: u64 = 100;

/// The splits `ack` reports: a position or its end.
fn reported(ack: &BarrierAck) -> BTreeSet<SourceSplit> {
    ack.source_positions
        .iter()
        .map(|(split, _, _)| split.clone())
        .chain(ack.ended_splits.iter().cloned())
        .collect()
}

pub(crate) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// Whose tasks a close wait waits for (R16 (a)).
#[derive(Debug, Clone, Copy)]
pub(crate) enum Generation {
    /// The previous generation's, before this one's first manifest.
    Previous,
    /// This generation's, when it ends.
    Own,
}

/// A split of an ended task that had not ended, moved to a live task (R15). Its position in the
/// ended task's last ack stays in every cut and manifest until the new owner reports the split
/// in an ack: the new owner opens its units after the barrier the request carried, so its ack
/// of that epoch has no position for it.
#[derive(Debug, Clone)]
pub(crate) struct Handover {
    /// The ended task.
    pub(crate) from: TaskId,
    /// The epoch of its `Ended` ack.
    pub(crate) ended_in: EpochId,
    /// The split's position for a cut file (the continuous loop's `combine_positions` of the
    /// ack's units, else its newest cut); `None` until the loop resolved it.
    pub(crate) at: Option<SourceOffset>,
    /// The first epoch whose ack from another task reports the split (a position or its end):
    /// from that epoch on the position is no longer carried.
    pub(crate) taken_at: Option<EpochId>,
}

impl Handover {
    /// Whether epoch `epoch`'s cut and manifest carry the ended task's position.
    fn carried_in(&self, epoch: EpochId) -> bool {
        self.ended_in < epoch && self.taken_at.is_none_or(|t| epoch < t)
    }
}

/// What the `select` yielded.
#[expect(
    clippy::large_enum_variant,
    reason = "one short-lived value per turn of the loop, matched at once and never stored"
)]
pub(crate) enum Step {
    Event(CoordinatorEvent),
    Write(WriteDone),
}

/// The state and waits both loops share; see the module docs.
pub(crate) struct LoopCore<'a> {
    pub(crate) io: &'a dyn CoordinatorIo,
    pub(crate) store: &'a dyn CheckpointStore,
    pub(crate) lane: WriteLane<'a>,
    pub(crate) config: LoopConfig,
    pub(crate) retention: Retention,
    /// The newest log entry this run made or handed to the write lane: its slot and its header.
    /// The next checkpoint takes the slot after it.
    pub(super) log_end: (u64, EntryHeader),
    /// Where the run's durable checkpoints stand, for the sweep.
    pub(super) position: LogPosition,
    /// The slots of the hints in the store, listed with the first checkpoint of this run; `None`
    /// before that and after a list that failed.
    hints: Option<BTreeSet<u64>>,
    /// The slots of the checkpoints handed to the write lane and not yet released.
    slots: BTreeMap<EpochId, u64>,
    pub(crate) tracker: EpochTracker,
    pub(crate) assignment: Assignment,
    /// This generation's tasks that reported `Closed` (R16 (a)).
    pub(crate) closed: BTreeSet<TaskId>,
    /// The previous generation's tasks that reported `Closed` (R16 (a)).
    pub(crate) closed_previous: BTreeSet<TaskId>,
    /// This generation's tasks whose worker is dead: not waited for (R16 (a)).
    pub(crate) dead: BTreeSet<TaskId>,
    /// An older generation's tasks whose worker is dead.
    pub(crate) dead_previous: BTreeSet<TaskId>,
    /// Losses of an older generation's tasks read by this one, dropped (R11).
    pub(crate) stale_losses: u64,
    /// Splits an ended task held that had not ended, with its last position of each, if it read
    /// one (R15): the loop gives them to a live task.
    pub(crate) orphaned: Vec<(SourceSplit, Vec<(ReadUnit, SourceOffset)>)>,
    /// Per moved split, its handovers in the order they happened (R15).
    pub(crate) handovers: BTreeMap<SourceSplit, Vec<Handover>>,
    /// Ended tasks' positions of moved splits that no manifest carries again: a handover's,
    /// once another task reported the split and the handover was pruned (R15). The split may
    /// later end with no owner; the ended task's old position must not come back then.
    pub(crate) released: BTreeSet<(TaskId, SourceSplit)>,
    /// Every split ended through the newest aligned epoch, from the restored manifest on: each
    /// manifest lists them all (S0 §5.5), and none is listed or read again.
    pub(crate) ended_splits: BTreeSet<SourceSplit>,
    /// Splits this generation's acks reported found (`new_splits`, R2), not yet in a record.
    pub(crate) found: BTreeSet<SourceSplit>,
    /// What the sources are told once an epoch is committed (S0 §6.1).
    pub(crate) source_commits: SourceCommits,
    /// Late rows per operator, each ack counted once, when its epoch aligns.
    pub(crate) late_rows: LateRowsTally,
    /// The rows dated too far ahead, per watermark.
    pub(crate) future_rows: RowTally<WatermarkId>,
    /// Records left out of the query's input (`onBadRecord`).
    pub(crate) bad_records: RowTally<()>,
    /// The gaps of sources that go on after lost records.
    pub(crate) source_loss: LossTally,
    /// How much storage the state takes, per checkpoint.
    pub(crate) state_sizes: StateSizes,
    /// Through which time the sources are in the output.
    pub(crate) data_time: DataTime,
    /// A `Cancel` was read by [`LoopCore::race`]: the caller's loop ends as cancelled.
    pub(crate) cancelled: bool,
    /// A `Stop` was read: no later epoch starts.
    pub(crate) stopping: bool,
    pub(crate) close: CloseOutcome,
    /// A cancelled `foreachBatch` call that did not return within its grace (S0 §2.7): the
    /// attempt is not retried, and a new start waits for it.
    pub(crate) straggler: Option<BoxFuture<'a, Result<(), KrishivError>>>,
}

impl<'a> LoopCore<'a> {
    /// A core over `io` and `store`, with `max_in_flight_checkpoints` as R11's bound and
    /// `retention` as R16 (b)'s.
    pub(crate) fn new(
        io: &'a dyn CoordinatorIo,
        store: &'a dyn CheckpointStore,
        config: LoopConfig,
        max_in_flight_checkpoints: u32,
        retention: Retention,
    ) -> Self {
        let tracker = EpochTracker::new(config.generation, max_in_flight_checkpoints);
        let assignment =
            Assignment::new(config.tasks.iter().copied()).reading(config.task_sources.clone());
        let data_time = DataTime::new(config.sources.iter().map(|s| s.id), None);
        let log_end = (config.start_slot, config.start_header.clone());
        let position = LogPosition::new(config.start_slot);
        Self {
            io,
            store,
            lane: WriteLane::new(store),
            config,
            retention,
            log_end,
            position,
            hints: None,
            slots: BTreeMap::new(),
            tracker,
            assignment,
            closed: BTreeSet::new(),
            closed_previous: BTreeSet::new(),
            dead: BTreeSet::new(),
            dead_previous: BTreeSet::new(),
            stale_losses: 0,
            orphaned: Vec::new(),
            handovers: BTreeMap::new(),
            released: BTreeSet::new(),
            ended_splits: BTreeSet::new(),
            found: BTreeSet::new(),
            source_commits: SourceCommits::default(),
            late_rows: LateRowsTally::new(),
            future_rows: RowTally::default(),
            bad_records: RowTally::default(),
            source_loss: LossTally::default(),
            state_sizes: StateSizes::default(),
            data_time,
            cancelled: false,
            stopping: false,
            close: CloseOutcome {
                tried: false,
                all_closed: None,
            },
            straggler: None,
        }
    }

    /// Whether a task `which` waits for has not reported `Closed` and is not on a dead worker.
    pub(crate) fn any_unclosed(&self, which: Generation) -> bool {
        let (tasks, closed, dead) = match which {
            Generation::Previous => (
                self.config
                    .previous
                    .as_ref()
                    .map_or(&[][..], |p| p.tasks.as_slice()),
                &self.closed_previous,
                &self.dead_previous,
            ),
            Generation::Own => (self.config.tasks.as_slice(), &self.closed, &self.dead),
        };
        let aligned = match which {
            Generation::Previous => &[][..],
            Generation::Own => &self.config.aligned_tasks[..],
        };
        tasks
            .iter()
            .chain(aligned)
            .any(|t| !closed.contains(t) && !dead.contains(t))
    }

    /// Whether `generation` is the one whose close the first manifest waits for.
    fn is_previous(&self, generation: u32) -> bool {
        self.config
            .previous
            .as_ref()
            .is_some_and(|p| p.generation == generation)
    }

    /// Records a dead worker's task: this generation's, or the previous one's (R16 (a)); any
    /// other generation's is ignored.
    pub(crate) fn on_dead(&mut self, task: TaskId, generation: u32) {
        if generation == self.config.generation {
            let _new = self.dead.insert(task);
        } else if self.is_previous(generation) {
            let _new = self.dead_previous.insert(task);
        }
    }

    /// Records a `Closed`: this generation's, or the previous one's (R16 (a)). A late `Closed`
    /// of a still older generation is ignored: the same task id runs again in the previous one.
    pub(crate) fn on_closed(&mut self, task: TaskId, generation: u32) {
        if generation == self.config.generation {
            let _new = self.closed.insert(task);
        } else if self.is_previous(generation) {
            let _new = self.closed_previous.insert(task);
        }
    }

    /// R16 (a) after a failure or at the generation's end: waits until every task of this
    /// generation not on a dead worker reported `Closed` or the timeout passed, reading only
    /// `Closed` and dead-worker losses (the attempt already ended). Returns whether all closed.
    pub(crate) async fn wait_for_close(&mut self) -> bool {
        // Not strict, so no error and no `Cancel` stop it.
        let all = matches!(
            self.close_wait(Generation::Own, false).await,
            Ok(Some(true))
        );
        self.close.all_closed = Some(all);
        all
    }

    /// The close wait (R16 (a)) for `which`'s tasks: `Some(all closed)`; `None` on `Cancel` when
    /// `strict`. A strict wait handles every event as the epoch does (a lost task fails the
    /// attempt); a lenient one only records `Closed` and dead workers.
    pub(crate) async fn close_wait(
        &mut self,
        which: Generation,
        strict: bool,
    ) -> Result<Option<bool>, KrishivError> {
        if !self.any_unclosed(which) {
            return Ok(Some(true));
        }
        let io = self.io;
        let mut timer = io.sleep(self.config.close_timeout);
        loop {
            let step = {
                let step = self.step();
                futures::pin_mut!(step);
                match select(step, &mut timer).await {
                    Either::Left((step, _)) => step,
                    Either::Right(((), _)) => return Ok(Some(false)),
                }
            };
            match step {
                Step::Event(event) if strict => {
                    if !self.on_event(event)? {
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Event(event) => match event {
                    CoordinatorEvent::Closed { task, generation } => {
                        self.on_closed(task, generation);
                    }
                    CoordinatorEvent::TaskLost {
                        task,
                        generation,
                        worker_dead: true,
                        ..
                    } => self.on_dead(task, generation),
                    _ => {}
                },
                Step::Write(done) => {
                    if strict {
                        let _ = self.on_write(done)?;
                    }
                }
            }
            if !self.any_unclosed(which) {
                return Ok(Some(true));
            }
        }
    }

    /// Takes the manifests the run found at its start. Nothing is released before this run's own
    /// checkpoints allow it.
    pub(super) fn set_retention(&mut self, retention: Retention) {
        self.retention = retention;
    }

    /// Moves `position` from here on, in place of the loop's own. Call it before the first epoch.
    pub(super) fn set_position(&mut self, position: LogPosition) {
        self.position = position;
    }

    /// Whether this run wrote `epoch`'s checkpoint and has not released it yet.
    pub(crate) fn holds_checkpoint(&self, epoch: EpochId) -> bool {
        self.slots.contains_key(&epoch)
    }

    /// The slot of the oldest checkpoint a start may still fall back to, those the retention was not
    /// told of yet included: the checkpoint that closes a commit group is released after the sinks'
    /// commit, and later ones may be released before it.
    fn oldest_held_slot(&self) -> Option<u64> {
        let below = self.retention.removable_below();
        let untold = self.slots.range(below..).map(|(_, slot)| *slot).min();
        self.retention
            .oldest_held_slot()
            .into_iter()
            .chain(untold)
            .min()
    }

    /// R16 (b): `epoch`'s manifest is durable; deletes the manifests the release limit passed,
    /// oldest first, then releases the epochs below the limit, or below the oldest manifest
    /// whose delete failed, to every live task. `None` on
    /// `Cancel` (read while a delete or a send runs, R12); a manifest whose delete was cut short
    /// goes back to the retention.
    pub(crate) async fn release(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        let slot = self.slots.remove(&epoch).ok_or_else(|| {
            internal(format!(
                "epoch {} was released without a checkpoint",
                epoch.0
            ))
        })?;
        // Before the retention: a cancelled delete below ends this call.
        if self.hint(slot).await?.is_none() {
            return Ok(None);
        }
        let leaving = self.retention.durable(Checkpoint { epoch, slot });
        let held = self.retention.held_back();
        if held > 0 && held.is_multiple_of(HELD_BACK_WARN) {
            tracing::warn!(
                epoch = epoch.0,
                checkpoints = held,
                "older checkpoints and their state are held back: the release limit did not rise"
            );
        }
        // Before the deletes: a sweep that finds one of these entries gone asks here.
        self.position.set(Held {
            newest: slot,
            oldest: self.oldest_held_slot().unwrap_or(slot),
        });
        let mut through = leaving.through;
        let mut back = Leaving::default();
        let mut stop = None;
        for gone in leaving.unreadable {
            if stop.is_some() {
                back.unreadable.push(gone);
                continue;
            }
            match self.delete(gone).await {
                Ok(Some(true)) => {}
                Ok(Some(false)) => back.unreadable.push(gone),
                Ok(None) => {
                    back.unreadable.push(gone);
                    stop = Some(Ok(None));
                }
                Err(e) => {
                    back.unreadable.push(gone);
                    stop = Some(Err(e));
                }
            }
        }
        for gone in leaving.release {
            if stop.is_some() || !back.release.is_empty() {
                back.release.push(gone);
                continue;
            }
            match self.delete(gone).await {
                Ok(Some(true)) => {}
                Ok(Some(false)) => back.release.push(gone),
                Ok(None) => {
                    back.release.push(gone);
                    stop = Some(Ok(None));
                }
                Err(e) => {
                    back.release.push(gone);
                    stop = Some(Err(e));
                }
            }
        }
        if let Some(first) = back.release.first() {
            through = through.min(first.epoch.0.checked_sub(1).map(EpochId));
        }
        if !back.is_empty() {
            self.retention.retry(back);
        }
        if let Some(stop) = stop {
            return stop;
        }
        let Some(through) = through.filter(|t| Some(*t) > self.config.released.get()) else {
            return Ok(Some(()));
        };
        self.config.released.raise(through);
        let io = self.io;
        let tasks: Vec<TaskId> = self.assignment.tasks().collect();
        for task in tasks {
            raced!(
                self,
                io.send(task, SourceControl::Release { epoch: through }),
                Ok(None)
            );
        }
        Ok(Some(()))
    }

    /// Creates the hint of the durable checkpoint in entry `slot`, then deletes the hints below the
    /// one before it. A hint only shortens a start's list, so a store that fails here costs nothing
    /// but that: the next checkpoint tries again. `None` on `Cancel`.
    async fn hint(&mut self, slot: u64) -> Result<Option<()>, KrishivError> {
        let store = self.store;
        let known = self.hints.take();
        let call: BoxFuture<'_, Result<Option<BTreeSet<u64>>, KrishivError>> =
            Box::pin(async move {
                if !matches!(
                    store.put_if_absent(&hint_path(slot), &[]).await,
                    Ok(PutOutcome::Written | PutOutcome::Exists)
                ) {
                    return Ok(None);
                }
                let mut hints = match known {
                    Some(hints) => hints,
                    None => match store.list(&format!("{HINT_DIR}/")).await {
                        Ok(paths) => paths
                            .iter()
                            .filter_map(|path| hint_slot(path.rsplit('/').next()?))
                            .collect(),
                        Err(_) => return Ok(None),
                    },
                };
                let previous = hints.range(..slot).next_back().copied().unwrap_or(slot);
                hints.insert(slot);
                for old in hints.range(..previous).copied().collect::<Vec<_>>() {
                    if store.delete(&hint_path(old)).await.is_ok() {
                        hints.remove(&old);
                    }
                }
                Ok(Some(hints))
            });
        let Some(hints) = self.race(call).await? else {
            return Ok(None);
        };
        self.hints = hints;
        Ok(Some(()))
    }

    /// Deletes `gone`'s manifest while reading events: whether it went, `None` on `Cancel`.
    async fn delete(&mut self, gone: Checkpoint) -> Result<Option<bool>, KrishivError> {
        let store = self.store;
        let path = entry_path(gone.slot);
        let delete: BoxFuture<'_, Result<bool, KrishivError>> =
            Box::pin(async move { Ok(store.delete(&path).await.is_ok()) });
        self.race(delete).await
    }

    /// One turn of the `select` (R12): the next event or the next finished write.
    pub(crate) async fn step(&mut self) -> Step {
        let event = self.io.next_event();
        let write = self.lane.next();
        futures::pin_mut!(write);
        match select(event, write).await {
            Either::Left((event, _)) => Step::Event(event),
            Either::Right((done, _)) => Step::Write(done),
        }
    }

    /// R14: the `foreachBatch` call for `epoch`, reading events meanwhile (S0 §2.7). A failure
    /// recorded before the call returns (a lost task, a refused ack) or a `Cancel` cancels the
    /// call's actions; the call is still waited for, since it holds the retry, and its outcome,
    /// an error or a normal return, is dropped: the failure is returned, or `None` on `Cancel`.
    /// That wait lasts at most twice `cancelGracePeriod`; a call still running then is kept as
    /// the straggler, so the failure is not retryable (`retryable`). With no such event
    /// the call's own result is returned; its error is the user's. No write is in flight here:
    /// the record's create finished and the previous epoch's writes were waited for.
    pub(crate) async fn call_hook(
        &mut self,
        hook: &'a dyn BatchSinkHook,
        epoch: EpochId,
    ) -> Result<Option<()>, KrishivError> {
        let acks = self.tracker.acks(epoch);
        let txns = acks.flat_map(|a| a.prepared.iter().cloned()).collect();
        let mut call = hook.call(epoch, txns);
        let failure = loop {
            match select(self.io.next_event(), &mut call).await {
                Either::Right((result, _)) => return result.map(Some),
                Either::Left((event, _)) => match self.on_event(event) {
                    Ok(true) => {}
                    Ok(false) => break None,
                    Err(e) => break Some(e),
                },
            }
        };
        // The cancel's own error is not the attempt's failure: the failure recorded first is
        // (S0 §2.7), and a cancelled query stays cancelled.
        let mut cancel = Some(hook.cancel(epoch));
        let mut timer = self
            .io
            .sleep(self.config.cancel_grace_period.saturating_mul(2));
        let mut returned = false;
        poll_fn(|cx| {
            if let Some(c) = cancel.as_mut()
                && c.as_mut().poll(cx).is_ready()
            {
                cancel = None;
            }
            if !returned && call.as_mut().poll(cx).is_ready() {
                returned = true;
            }
            if (returned && cancel.is_none()) || timer.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        if !returned {
            self.straggler = Some(call);
        }
        failure.map_or(Ok(None), Err)
    }

    /// Hands checkpoint `epoch`'s log entry to the write lane, in the slot after this run's newest
    /// entry. A slot is never tried twice: a create that finds another run's entry in it ends
    /// this run. The manifest in it holds the epoch's acks and the ended tasks' carried ones (R15),
    /// and every split ended so far (S0 §5.5). An ended task's position of a split is carried
    /// while no other task holds the split, and for a moved split until its new owner reports
    /// it ([`Handover`]). Only the state snapshots are still open: the lane seals them.
    /// `watermarks` are the tracker's values with this epoch's acks observed (R7).
    pub(crate) fn push_manifest(
        &mut self,
        epoch: EpochId,
        watermarks: BTreeMap<WatermarkId, i64>,
    ) -> Result<(), KrishivError> {
        let carried = self
            .tracker
            .carried_acks(epoch, |task, split| self.carries(task, split, epoch));
        let acks: Vec<&BarrierAck> = self.tracker.acks(epoch).chain(&carried).collect();
        let io = self.io;
        let facts = EpochFacts {
            late_rows: self.late_rows.per_operator().clone(),
            future_rows: self.future_rows.totals().clone(),
            watermarks,
            bad_records: self.bad_records.total(),
            source_loss: self.source_loss.totals().clone(),
            data_time_us: self
                .data_time
                .once_committed(epoch, &|s, at, head| io.reached(s, at, head)),
            key_load: crate::key_load::fold(acks.iter().flat_map(|a| &a.key_load)),
        };
        io.epoch_facts(epoch, &facts);
        self.state_sizes.note(acks.iter().flat_map(|a| &a.state));
        let writer = io.writer();
        let mut manifest = writer.manifest(epoch, &acks, &self.ended_splits)?;
        manifest.kept_from = Some(self.retention.stamp(epoch));
        let (last, previous) = &self.log_end;
        let slot = last
            .checked_add(1)
            .ok_or_else(|| internal("the checkpoint log is full".to_string()))?;
        let header =
            EntryHeader::checkpoint(previous, previous.token, self.config.generation, epoch);
        self.position.begin(slot);
        self.lane.push_checkpoint(CheckpointWrite {
            path: entry_path(slot),
            header: header.clone(),
            manifest: Box::new(manifest),
            writer: self.config.writer,
            sealer: writer,
        })?;
        self.log_end = (slot, header);
        let _none = self.slots.insert(epoch, slot);
        Ok(())
    }

    /// Whether `epoch`'s manifest carries ended task `task`'s position of `split`.
    fn carries(&self, task: TaskId, split: &SourceSplit, epoch: EpochId) -> bool {
        if self.released.contains(&(task, split.clone())) {
            return false;
        }
        match self.handovers.get(split) {
            Some(moves) => moves.iter().any(|h| h.from == task && h.carried_in(epoch)),
            None => self.assignment.owner(split).is_none(),
        }
    }

    /// The moved splits whose ended task's position `epoch`'s cut carries (R15), with that
    /// position, for those the loop resolved.
    pub(crate) fn carried_cut_positions(&self, epoch: EpochId) -> Vec<(SourceSplit, SourceOffset)> {
        self.handovers
            .iter()
            .filter_map(|(split, moves)| {
                moves
                    .iter()
                    .rev()
                    .find(|h| h.carried_in(epoch))
                    .and_then(|h| h.at.clone())
                    .map(|at| (split.clone(), at))
            })
            .collect()
    }

    /// `epoch` aligned and its cut and manifest are built: its splits that ended join
    /// [`LoopCore::ended_splits`] and its late rows the totals. Call it before the manifest.
    pub(crate) fn note_ended(&mut self, epoch: EpochId) {
        let ended: Vec<SourceSplit> = self
            .tracker
            .acks(epoch)
            .flat_map(|ack| ack.ended_splits.iter().cloned())
            .collect();
        self.ended_splits.extend(ended);
        for ack in self.tracker.acks(epoch) {
            self.late_rows.record(epoch, &ack.late_rows);
            self.future_rows.record(epoch, &ack.future_rows);
            self.bad_records.record(epoch, &[((), ack.bad_records)]);
            self.source_loss.record(epoch, &ack.source_gaps);
        }
        if let Some(alert) = self.late_rows.end_epoch(epoch) {
            self.io.late_rows(&alert, self.late_rows.per_operator());
        }
        if let Some((rows, _)) = self.future_rows.end_epoch(epoch) {
            self.io.future_rows(epoch, &rows, self.future_rows.totals());
        }
        if let Some((_, records)) = self.bad_records.end_epoch(epoch) {
            self.io
                .bad_records(epoch, records, self.bad_records.total());
        }
        let gaps = self.source_loss.end_epoch(epoch);
        if !gaps.is_empty() {
            self.io.source_gaps(epoch, &gaps, self.source_loss.totals());
        }
    }

    /// `epoch` read through `ends`: what its commit tells the sources, and what it does to the
    /// data time.
    /// Only an epoch that writes a manifest (`checkpoint`) has offsets to commit to the sources.
    pub(crate) fn note_ends(&mut self, epoch: EpochId, ends: Offsets, checkpoint: bool) {
        if checkpoint {
            self.source_commits.note(epoch, ends.clone());
        }
        let ended = self
            .tracker
            .acks(epoch)
            .flat_map(|ack| ack.ended_splits.iter().cloned())
            .collect();
        self.data_time.note(epoch, ends, ended);
    }

    /// `source`'s newest positions at `at_us` were `head`.
    pub(crate) fn observe_head(&mut self, source: SourceId, head: Option<Offsets>, at_us: i64) {
        let Some(head) = head else { return };
        let io = self.io;
        let moved = self
            .data_time
            .observe(source, head, at_us, &|s, at, head| io.reached(s, at, head));
        if moved {
            io.data_time(self.data_time.current());
        }
    }

    /// Drops the handovers that no epoch after `epoch` carries; their ended tasks' positions of
    /// the split are [`LoopCore::released`] for good.
    pub(crate) fn prune_handovers(&mut self, epoch: EpochId) {
        let released = &mut self.released;
        self.handovers.retain(|split, moves| {
            moves.retain(|h| {
                let keep = h.taken_at.is_none_or(|t| t > epoch);
                if !keep {
                    let _new = released.insert((h.from, split.clone()));
                }
                keep
            });
            !moves.is_empty()
        });
    }

    /// A taken ack of another task than a handover's that reports the moved split ends its
    /// carry from the ack's epoch on.
    fn note_takeover(&mut self, task: TaskId, epoch: EpochId, reported: &BTreeSet<SourceSplit>) {
        for split in reported {
            for h in self.handovers.get_mut(split).into_iter().flatten() {
                if h.from != task && h.ended_in < epoch {
                    h.taken_at = Some(h.taken_at.map_or(epoch, |t| t.min(epoch)));
                }
            }
        }
    }

    /// Handles an event; `Ok(false)` on `Cancel`.
    pub(crate) fn on_event(&mut self, event: CoordinatorEvent) -> Result<bool, KrishivError> {
        if let CoordinatorEvent::Ack(ack) | CoordinatorEvent::Ended(ack) = &event
            && ack.generation == self.config.generation
        {
            self.found.extend(ack.new_splits.iter().cloned());
        }
        match event {
            CoordinatorEvent::Ack(ack) => {
                let (task, epoch, reported) = (ack.task, ack.epoch, reported(&ack));
                if let AckOutcome::Taken { .. } = self.tracker.ack(ack, AckKind::Barrier)? {
                    self.note_takeover(task, epoch, &reported);
                }
            }
            CoordinatorEvent::Ended(ack) => {
                let (task, epoch, reported) = (ack.task, ack.epoch, reported(&ack));
                let ended = ack.ended_splits.clone();
                let mut positions: BTreeMap<SourceSplit, Vec<(ReadUnit, SourceOffset)>> =
                    BTreeMap::new();
                for (split, unit, at) in &ack.source_positions {
                    positions
                        .entry(split.clone())
                        .or_default()
                        .push((unit.clone(), at.clone()));
                }
                // R15: only a taken end drops the task (another generation's is dropped).
                if let AckOutcome::Taken { .. } = self.tracker.ack(ack, AckKind::Ended)? {
                    // This end's ack replaces any older one of the task, and with it what was
                    // released of that one.
                    self.released.retain(|(t, _)| *t != task);
                    self.note_takeover(task, epoch, &reported);
                    // A split this task ended in an epoch that has not aligned yet is reported
                    // once, in that ack, not in this end: it finished, so it is not moved (its
                    // epoch's alignment retires it).
                    let ended_before = self.tracker.ended_unaligned(task);
                    for split in self.assignment.remove_task(task) {
                        if !ended.contains(&split) && !ended_before.contains(&split) {
                            let at = positions.remove(&split).unwrap_or_default();
                            self.handovers
                                .entry(split.clone())
                                .or_default()
                                .push(Handover {
                                    from: task,
                                    ended_in: epoch,
                                    at: None,
                                    taken_at: None,
                                });
                            self.orphaned.push((split, at));
                        }
                    }
                }
            }
            CoordinatorEvent::Closed { task, generation } => self.on_closed(task, generation),
            CoordinatorEvent::TaskLost {
                task,
                generation,
                worker_dead,
                error,
            } => {
                if worker_dead {
                    self.on_dead(task, generation);
                }
                // Another generation's loss is stale (R11): that attempt already ended.
                if generation == self.config.generation {
                    return Err(error);
                }
                self.stale_losses += 1;
            }
            CoordinatorEvent::Stop => self.stopping = true,
            CoordinatorEvent::Cancel => return Ok(false),
        }
        Ok(true)
    }

    /// Runs `call` (a source call, a send, a delete, a sink commit) while reading events (R12),
    /// so a lost task or a `Cancel` is seen before it returns. `Ok(None)` on `Cancel`; a failure
    /// recorded first is returned. Either drops `call` (a sink commit in flight is the caller's to
    /// wait for: `GroupCommit::finish`). The write lane is not polled here; its writes go on at
    /// the loop's next wait.
    pub(crate) async fn race<T>(
        &mut self,
        call: BoxFuture<'_, Result<T, KrishivError>>,
    ) -> Result<Option<T>, KrishivError> {
        let mut call = call;
        let stop = loop {
            // The call first: one that is ready returns, as it did without the race.
            match select(&mut call, self.io.next_event()).await {
                Either::Left((result, _)) => return result.map(Some),
                Either::Right((event, _)) => match self.on_event(event) {
                    Ok(true) => {}
                    Ok(false) => {
                        self.cancelled = true;
                        break None;
                    }
                    Err(e) => break Some(e),
                },
            }
        };
        stop.map_or(Ok(None), Err)
    }

    /// Tells every source that `epoch` is committed (S0 §6.1), after its marker is durable. The
    /// calls are idempotent and a restart repeats them, so a failure or a `Cancel` (`Ok(None)`)
    /// may drop one.
    pub(crate) async fn source_committed(
        &mut self,
        epoch: EpochId,
    ) -> Result<Option<()>, KrishivError> {
        let io = self.io;
        if self
            .data_time
            .commit(epoch, &|s, at, head| io.reached(s, at, head))
        {
            io.data_time(self.data_time.current());
        }
        for entry in self.config.sources.clone() {
            let source = entry.id;
            let held_back =
                self.config.destructive_hold_back && io.committed_is_destructive(source);
            let Some((manifest, offsets)) = self.source_commits.due(epoch, source, held_back)
            else {
                continue;
            };
            raced!(
                self,
                io.source_committed(source, manifest, &offsets),
                Ok(None)
            );
        }
        self.source_commits.told(epoch);
        Ok(Some(()))
    }

    /// The restart's repeat of the newest committed epoch's calls, once.
    pub(crate) async fn repeat_source_committed(&mut self) -> Result<Option<()>, KrishivError> {
        match self.source_commits.take_repeat() {
            Some(epoch) => self.source_committed(epoch).await,
            None => Ok(Some(())),
        }
    }

    /// Checks a finished write: only `Created` goes on (R13). A taken log slot belongs to a newer
    /// start or a fence, so this run was replaced (ADR 0085). A taken record or cut is
    /// `CONCURRENT_STREAM_LOG_UPDATE`: the driver restarts in place while this run is the newest
    /// start ([`crate::recovery::WriterClaim::name_taken`]).
    pub(crate) fn on_write(&self, done: WriteDone) -> Result<(EpochId, WriteKind), KrishivError> {
        match done.outcome {
            CreateOutcome::Created => Ok((done.epoch, done.kind)),
            CreateOutcome::AlreadyExists if done.kind == WriteKind::Manifest => {
                let slot = self
                    .slots
                    .get(&done.epoch)
                    .copied()
                    .unwrap_or(self.log_end.0);
                Err(replaced(self.log_end.1.token, slot, None))
            }
            CreateOutcome::AlreadyExists if done.kind == WriteKind::Record => {
                Err(concurrent_update(&record_path(done.epoch)))
            }
            CreateOutcome::AlreadyExists if done.kind == WriteKind::Cut => {
                Err(concurrent_update(&cut_path(done.epoch)))
            }
            CreateOutcome::AlreadyExists => Err(internal(format!(
                "the {:?} file of epoch {} was created by another writer",
                done.kind, done.epoch.0
            ))),
            CreateOutcome::Unknown(e) => Err(e),
        }
    }

    /// Waits for the write `(epoch, kind)`, reading events meanwhile; `None` on `Cancel`, once the
    /// write in flight finished (R12).
    pub(crate) async fn wait_write(
        &mut self,
        epoch: EpochId,
        kind: WriteKind,
    ) -> Result<Option<()>, KrishivError> {
        loop {
            match self.step().await {
                Step::Event(event) => {
                    if !self.on_event(event)? {
                        let _dropped = self.lane.fail();
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Write(done) => {
                    if self.on_write(done)? == (epoch, kind) {
                        return Ok(Some(()));
                    }
                }
            }
        }
    }

    /// Waits for `sleep` (the driver's idle or interval wait, S4 §2) while reading events, so a
    /// `Cancel` or a task's loss is seen at once: `Some(())` when `sleep` finished or a
    /// `Stop` was read (`stopping` says which), `None` on `Cancel` (the write in flight finished first, R12); a loss of this generation's task is
    /// the error `on_event` gives.
    pub(crate) async fn idle(
        &mut self,
        sleep: BoxFuture<'_, ()>,
    ) -> Result<Option<()>, KrishivError> {
        let mut sleep = sleep;
        loop {
            if self.stopping {
                return Ok(Some(()));
            }
            let step = {
                let step = self.step();
                futures::pin_mut!(step);
                match select(step, &mut sleep).await {
                    Either::Left((step, _)) => step,
                    Either::Right(((), _)) => return Ok(Some(())),
                }
            };
            match step {
                Step::Event(event) => {
                    if !self.on_event(event)? {
                        let _dropped = self.lane.fail();
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Write(done) => {
                    let _ = self.on_write(done)?;
                }
            }
        }
    }

    /// Waits until every task `epoch` waits for acked; `None` on `Cancel`.
    pub(crate) async fn wait_acks(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        while !self.tracker.all_acked(epoch) {
            match self.step().await {
                Step::Event(event) => {
                    if !self.on_event(event)? {
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Write(done) => {
                    let _ = self.on_write(done)?;
                }
            }
        }
        Ok(Some(()))
    }

    /// Lets the write in flight finish (R12); the queue was dropped or is empty.
    pub(crate) async fn drain(&mut self) {
        while self.lane.in_flight().is_some() {
            let _done = self.lane.next().await;
        }
    }
}
