// SPDX-License-Identifier: Apache-2.0
//! The coordinator's loop (S2 §4.5), epoch-batched profile: one epoch at a time from its record to
//! `Committed`.
//!
//! [`EpochBatchedLoop::run_epoch`] lists the splits, resolves each new split's start once into the
//! record (R2), asks each source for its end offsets, cuts the epoch when there is new data or R8
//! asks for a no-data epoch (R9), creates the record (R1, R13), sends `StartEpoch` with the task's
//! units to every live source task (R3), then waits for the acks. Between the last ack and
//! `Aligned` it runs the `foreachBatch` hook (R14); then the manifest is created (`Durable`) and,
//! when it closes a commit group, the sinks commit and the `commits/<c>` marker is created
//! (`Committed`).
//!
//! Every wait is one `select` over [`CoordinatorIo::next_event`] and the write lane (R12), so an
//! event is read while a write is in flight. The first failure (a create that is not ours, a lost
//! task) stops the lane; the loop lets the write in flight finish and returns the error, so the
//! caller starts the next generation. After an error the loop refuses every call (R12).
//!
//! R16 (a): before the generation's first manifest create, the loop waits until every task of
//! the previous generation reported `Closed`, or `krishiv.stream.recovery.closeTimeout` passed; a
//! task on a dead worker is not waited for. "Tried" is recorded before that create is sent, so a
//! create whose outcome is unknown counts as tried. [`EpochBatchedLoop::wait_for_close`] waits
//! the same way for this generation's own tasks, for a generation that ends without a manifest
//! (S7's own cleanup); [`EpochBatchedLoop::close_outcome`] is what its `state_removed` reads.
//!
//! S0 §2.7: a `foreachBatch` call cancelled by a failure is waited for at most twice
//! `krishiv.stream.cancelGracePeriod`; one still running then makes the failure not retryable
//! ([`EpochBatchedLoop::retryable`]) and is kept until it returns
//! ([`EpochBatchedLoop::wait_straggler`]).
//!
//! R16 (b) (S0 §5.5): after an epoch's manifest is durable (and its group committed), the
//! manifests that leave [`Retention`] are deleted, each `manifests/<e>` **before** its state is
//! released, then every live source task gets one `Release` naming the newest released epoch
//! (each task knows its own instances; S7 targets the tasks that own each named instance). The
//! deletes run in epoch order and stop at the first failure: that manifest and the later ones go
//! back to the retention and are tried again with the next durable manifest, so a release never
//! passes a manifest that can still be read.

use std::collections::{BTreeMap, BTreeSet};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_types::stream::{EpochContext, EpochId, EpochRecord, SourceId, SourceSplit, TaskId};

use super::cut::{Assignment, NoDataRule, OperatorNoData, first_seen, has_new_data, read_starts};
use super::epoch::{AckOutcome, EpochTracker};
use super::io::{BatchSinkHook, CoordinatorEvent, CoordinatorIo, Offsets};
use super::retention::{Leaving, Retention};
use super::store::{CheckpointStore, CreateOutcome};
use super::watermark::{TaskAck, WatermarkTracker};
use super::write::{Write, WriteDone, WriteKind, WriteLane};
use crate::checkpoint_file::WriterId;
use crate::manifest::Manifest;
use crate::marker::{encode_marker, marker_path};
use crate::record::{encode_record, record_path};
use crate::source::ReadLimit;
use crate::task::{AckKind, SourceControl};

/// `krishiv.stream.minEpochsToRetain`'s default (Spark's `minBatchesToRetain`).
const DEFAULT_MIN_EPOCHS_TO_RETAIN: u32 = 100;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// What one call of [`EpochBatchedLoop::run_epoch`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpochOutcome {
    /// The epoch ran to `Aligned` (and `Durable`, `Committed` as its group asked).
    Ran(EpochId),
    /// No source had new data and R8 asked for no epoch: nothing was written.
    NoData,
    /// The query was cancelled; the write in flight finished first.
    Cancelled,
}

/// What a run is fixed with.
#[derive(Debug, Clone)]
pub struct LoopConfig {
    /// The generation every ack must carry (R11).
    pub generation: u32,
    /// This generation's writer id, in every file's header (R13).
    pub writer: WriterId,
    /// The query's streaming sources.
    pub sources: Vec<SourceId>,
    /// The live source tasks (R3).
    pub tasks: Vec<TaskId>,
    /// The sources' read limit (`maxOffsetsPerTrigger` and the like).
    pub limit: ReadLimit,
    /// The confs a record pins (R1).
    pub conf: BTreeMap<String, String>,
    /// `krishiv.stream.commitEveryCheckpoints` (at least 1).
    pub commit_every: u32,
    /// `krishiv.stream.recovery.closeTimeout`: the longest wait for the tasks' `Closed` (R16 (a)).
    pub close_timeout: Duration,
    /// The previous generation's tasks whose `Closed` the first manifest waits for (R16 (a)):
    /// empty for a new query; the driver leaves out tasks whose worker it knows is dead.
    pub previous_tasks: Vec<TaskId>,
    /// `krishiv.stream.cancelGracePeriod`: after a failure cancels the `foreachBatch` call, the
    /// call is waited for twice this long before the query fails instead of retrying (S0 §2.7).
    pub cancel_grace_period: Duration,
}

/// The R16 (a) state S7's end record reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseOutcome {
    /// A manifest create of this generation was sent (or about to be: set before the send).
    pub tried: bool,
    /// The last close wait's result: `Some(true)` when every task waited for reported `Closed`,
    /// `Some(false)` when the timeout passed first, `None` when no wait ran.
    pub all_closed: Option<bool>,
}

/// The epoch-batched coordinator loop; see the module docs.
pub struct EpochBatchedLoop<'a> {
    io: &'a dyn CoordinatorIo,
    store: &'a dyn CheckpointStore,
    lane: WriteLane<'a>,
    config: LoopConfig,
    retention: Retention,
    tracker: EpochTracker,
    watermarks: WatermarkTracker,
    no_data: NoDataRule,
    assignment: Assignment,
    /// The next epoch to cut.
    next: EpochId,
    /// The newest record's end offsets (the next epoch's starts), and every start resolved (R2).
    previous_end: Option<Offsets>,
    resolved: Offsets,
    ended_splits: BTreeSet<SourceSplit>,
    last_eviction_us: i64,
    open_in_group: u32,
    closed: BTreeSet<TaskId>,
    /// The previous generation's tasks that reported `Closed` (R16 (a)).
    closed_previous: BTreeSet<TaskId>,
    /// Tasks whose worker is dead: not waited for (R16 (a)).
    dead: BTreeSet<TaskId>,
    close: CloseOutcome,
    /// A cancelled `foreachBatch` call that did not return within its grace (S0 §2.7): the
    /// attempt is not retried, and a new start waits for it.
    straggler: Option<BoxFuture<'a, Result<(), KrishivError>>>,
    poisoned: bool,
}

impl std::fmt::Debug for EpochBatchedLoop<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EpochBatchedLoop")
            .field("next", &self.next)
            .field("generation", &self.config.generation)
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

/// Whose tasks a close wait waits for (R16 (a)).
#[derive(Debug, Clone, Copy)]
enum Generation {
    /// The previous generation's, before this one's first manifest.
    Previous,
    /// This generation's, when it ends.
    Own,
}

/// What the `select` yielded.
enum Step {
    Event(CoordinatorEvent),
    Write(WriteDone),
}

impl<'a> EpochBatchedLoop<'a> {
    /// A loop starting at `first` (epoch 0 for a new query), with `max_in_flight_checkpoints` as
    /// R11's bound.
    #[must_use]
    pub fn new(
        io: &'a dyn CoordinatorIo,
        store: &'a dyn CheckpointStore,
        config: LoopConfig,
        watermarks: WatermarkTracker,
        no_data: NoDataRule,
        first: EpochId,
    ) -> Self {
        let tracker = EpochTracker::new(config.generation, 1);
        let assignment = Assignment::new(config.tasks.iter().copied());
        Self {
            io,
            store,
            lane: WriteLane::new(store),
            config,
            retention: Retention::new(DEFAULT_MIN_EPOCHS_TO_RETAIN, []),
            tracker,
            watermarks,
            no_data,
            assignment,
            next: first,
            previous_end: None,
            resolved: Offsets::new(),
            ended_splits: BTreeSet::new(),
            last_eviction_us: 0,
            open_in_group: 0,
            closed: BTreeSet::new(),
            closed_previous: BTreeSet::new(),
            dead: BTreeSet::new(),
            close: CloseOutcome {
                tried: false,
                all_closed: None,
            },
            straggler: None,
            poisoned: false,
        }
    }

    /// The run's manifest retention (R16 (b)), built from `krishiv.stream.minEpochsToRetain`
    /// and the settled listing; without it the loop keeps Spark's default of 100 manifests and
    /// knows none from before the run.
    #[must_use]
    pub fn with_retention(mut self, retention: Retention) -> Self {
        self.retention = retention;
        self
    }

    /// The run's manifest retention (R16 (b)).
    #[must_use]
    pub fn retention(&self) -> &Retention {
        &self.retention
    }

    /// Whether the failure this loop returned may be retried by a restore in place (S0 §2.7):
    /// `false` while a cancelled `foreachBatch` call has not returned within twice
    /// `cancelGracePeriod`; the query then fails with that failure.
    #[must_use]
    pub fn retryable(&self) -> bool {
        self.straggler.is_none()
    }

    /// Waits until a `foreachBatch` call left running past its grace returns (S0 §2.7: the
    /// query stays active until then, so a new start of it waits here); its outcome is dropped.
    pub async fn wait_straggler(&mut self) {
        if let Some(call) = self.straggler.take() {
            let _dropped_outcome = call.await;
        }
    }

    /// Whether a manifest create was tried and how the last close wait ended (R16 (a)).
    #[must_use]
    pub fn close_outcome(&self) -> CloseOutcome {
        self.close
    }

    /// Whether a task `which` waits for has not reported `Closed` and is not on a dead worker.
    fn any_unclosed(&self, which: Generation) -> bool {
        let (tasks, closed) = match which {
            Generation::Previous => (&self.config.previous_tasks, &self.closed_previous),
            Generation::Own => (&self.config.tasks, &self.closed),
        };
        tasks
            .iter()
            .any(|t| !closed.contains(t) && !self.dead.contains(t))
    }

    /// Records a `Closed`: this generation's, or an older one's (R16 (a)).
    fn on_closed(&mut self, task: TaskId, generation: u32) {
        let _new = if generation == self.config.generation {
            self.closed.insert(task)
        } else {
            self.closed_previous.insert(task)
        };
    }

    /// R16 (a) after a failure or at the generation's end: waits until every task of this
    /// generation not on a dead worker reported `Closed` or the timeout passed, reading only
    /// `Closed` and dead-worker losses (the attempt already ended). Returns whether all closed.
    pub async fn wait_for_close(&mut self) -> bool {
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
    async fn close_wait(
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
                        worker_dead: true,
                        ..
                    } => {
                        let _new = self.dead.insert(task);
                    }
                    _ => {}
                },
                Step::Write(done) => {
                    if strict {
                        let _ = Self::on_write(done)?;
                    }
                }
            }
            if !self.any_unclosed(which) {
                return Ok(Some(true));
            }
        }
    }

    /// This generation's tasks that closed their state writer (R16 (a)).
    #[must_use]
    pub fn closed(&self) -> &BTreeSet<TaskId> {
        &self.closed
    }

    /// Cuts and runs the next epoch. `batch_timestamp_us` is its `current_timestamp()`;
    /// `operators` the stateful operators' R8 view.
    ///
    /// # Errors
    /// A source's, a task's or a write's failure (the write in flight finished first), or any
    /// call after one of those (R12) or after `Cancelled`.
    pub async fn run_epoch(
        &mut self,
        batch_timestamp_us: i64,
        operators: &[OperatorNoData],
    ) -> Result<EpochOutcome, KrishivError> {
        if self.poisoned {
            return Err(internal(
                "the coordinator loop was called after it failed or was cancelled".to_owned(),
            ));
        }
        self.poisoned = true;
        let outcome = self.epoch(batch_timestamp_us, operators).await;
        match outcome {
            Err(_) => {
                let _dropped = self.lane.fail();
                self.drain().await;
            }
            // The query is cancelled: no later epoch of it runs.
            Ok(EpochOutcome::Cancelled) => {}
            Ok(_) => self.poisoned = false,
        }
        outcome
    }

    async fn epoch(
        &mut self,
        batch_timestamp_us: i64,
        operators: &[OperatorNoData],
    ) -> Result<EpochOutcome, KrishivError> {
        let epoch = self.next;
        // R2: list, resolve each new split's start once.
        let mut listed = Vec::new();
        for source in &self.config.sources {
            listed.extend(self.io.splits(*source).await?);
        }
        let known: Offsets = self
            .resolved
            .iter()
            .map(|(s, o)| (s.clone(), o.clone()))
            .collect();
        let mut new_starts = Offsets::new();
        let at_start = self.previous_end.is_none();
        for split in first_seen(&known, &self.ended_splits, listed) {
            let start = self.io.initial_offset(&split, at_start).await?;
            new_starts.insert(split, start);
        }
        let previous_end = self.previous_end.clone().unwrap_or_default();
        let mut all_starts = self.resolved.clone();
        all_starts.extend(new_starts.iter().map(|(s, o)| (s.clone(), o.clone())));
        let starts = read_starts(&previous_end, &all_starts, &self.ended_splits);
        // The cut, per source.
        let mut ends = Offsets::new();
        for source in &self.config.sources {
            let from: Offsets = starts
                .iter()
                .filter(|(s, _)| s.source == *source)
                .map(|(s, o)| (s.clone(), o.clone()))
                .collect();
            ends.extend(
                self.io
                    .latest_offset(*source, &from, &self.config.limit)
                    .await?,
            );
        }
        // R9 / R8.
        let first_epoch = self.previous_end.is_none() && epoch == EpochId::FIRST;
        let data = has_new_data(first_epoch, &new_starts, &starts, &ends);
        let wanted_no_data = !data && self.no_data.wants(operators, self.last_eviction_us);
        if !data && !wanted_no_data {
            return Ok(EpochOutcome::NoData);
        }
        let view = self.watermarks.next_record_view();
        // R1: the record, created once.
        let record = EpochRecord {
            context: EpochContext {
                epoch,
                batch_timestamp_us,
                watermark: view,
            },
            end_offsets: Some(ends.clone()),
            start_offsets: new_starts.clone(),
            static_versions: BTreeMap::new(),
            checkpoint: true,
            conf: self.config.conf.clone(),
        };
        let bytes = encode_record(&record, self.config.writer)
            .map_err(|e| internal(format!("epoch {} record: {e}", epoch.0)))?;
        self.tracker.open(epoch, true)?;
        self.lane.push(Write {
            epoch,
            kind: WriteKind::Record,
            path: record_path(epoch),
            bytes,
        })?;
        let Some(()) = self.wait_write(epoch, WriteKind::Record).await? else {
            return Ok(EpochOutcome::Cancelled);
        };
        self.resolved.extend(new_starts);
        // R3: every live source task gets `StartEpoch`, its units in split order.
        for split in ends.keys() {
            if self.assignment.owner(split).is_none() {
                let _task = self.assignment.assign(split.clone())?;
            }
        }
        let context = Arc::new(record.context);
        let tasks: Vec<TaskId> = self.assignment.tasks().collect();
        self.tracker.inject(epoch, tasks.iter().copied())?;
        for task in &tasks {
            let mut units = Vec::new();
            let splits: Vec<SourceSplit> = self.assignment.splits_of(*task).cloned().collect();
            for split in splits {
                let (Some(from), Some(to)) = (starts.get(&split), ends.get(&split)) else {
                    continue;
                };
                for unit in self.io.read_units(&split, from, Some(to)).await? {
                    units.push((split.clone(), unit));
                }
            }
            self.io
                .send(
                    *task,
                    SourceControl::StartEpoch {
                        context: Arc::clone(&context),
                        units,
                        kind: BarrierKind::Checkpoint,
                    },
                )
                .await?;
        }
        // Acks, then R14's call, then `Aligned`.
        let Some(()) = self.wait_acks(epoch).await? else {
            return Ok(EpochOutcome::Cancelled);
        };
        let io = self.io;
        if let Some(hook) = io.batch_sink() {
            let Some(()) = self.call_hook(hook, epoch).await? else {
                return Ok(EpochOutcome::Cancelled);
            };
        }
        self.tracker.align(epoch)?;
        self.no_data.ran();
        {
            let acks: Vec<TaskAck<'_>> = self
                .tracker
                .acks(epoch)
                .map(|ack| TaskAck { ack, ended: false })
                .collect();
            self.watermarks.observe(&acks)?;
        }
        for ack in self.tracker.acks(epoch) {
            self.ended_splits.extend(ack.ended_splits.iter().cloned());
        }
        for split in &self.ended_splits {
            self.assignment.retire(split);
        }
        self.last_eviction_us = view.for_eviction_us;
        self.previous_end = Some(ends);
        // R16 (a): the first manifest create of the generation waits for the tasks' close, and
        // is "tried" from before it is sent.
        if !self.close.tried {
            let Some(all) = self.close_wait(Generation::Previous, true).await? else {
                return Ok(EpochOutcome::Cancelled);
            };
            self.close = CloseOutcome {
                tried: true,
                all_closed: Some(all),
            };
        }
        // `Durable`.
        let manifest = {
            let acks: Vec<_> = self.tracker.acks(epoch).collect();
            self.io.writer().manifest(epoch, &acks)?
        };
        self.lane.push(Write {
            epoch,
            kind: WriteKind::Manifest,
            path: Manifest::path(epoch),
            bytes: manifest,
        })?;
        let Some(()) = self.wait_write(epoch, WriteKind::Manifest).await? else {
            return Ok(EpochOutcome::Cancelled);
        };
        self.tracker.durable(epoch)?;
        // `Committed` when the group closes.
        self.open_in_group += 1;
        if self.open_in_group >= self.config.commit_every.max(1) {
            self.open_in_group = 0;
            self.io.writer().commit(epoch).await?;
            // §5.3 step 4: `commits/<c>` once every sink returned, then `Committed`.
            let bytes = encode_marker(epoch, self.config.writer)
                .map_err(|e| internal(format!("epoch {} commit marker: {e}", epoch.0)))?;
            self.lane.push(Write {
                epoch,
                kind: WriteKind::Commit,
                path: marker_path(epoch),
                bytes,
            })?;
            let Some(()) = self.wait_write(epoch, WriteKind::Commit).await? else {
                return Ok(EpochOutcome::Cancelled);
            };
            self.tracker.committed(epoch)?;
        }
        self.release(epoch).await?;
        self.next = epoch
            .next()
            .ok_or_else(|| internal("the epoch id ran out".to_owned()))?;
        Ok(EpochOutcome::Ran(epoch))
    }

    /// R16 (b): `epoch`'s manifest is durable; deletes the manifests that left retention, oldest
    /// first, then releases the newest one deleted to every live source task.
    async fn release(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        let leaving = self.retention.durable(epoch);
        let mut back = Leaving::default();
        for gone in leaving.unreadable {
            if self.store.delete(&Manifest::path(gone)).await.is_err() {
                back.unreadable.push(gone);
            }
        }
        let mut released = None;
        for gone in leaving.release {
            if !back.release.is_empty() || self.store.delete(&Manifest::path(gone)).await.is_err() {
                back.release.push(gone);
            } else {
                released = Some(gone);
            }
        }
        if !back.is_empty() {
            self.retention.retry(back);
        }
        let Some(through) = released else {
            return Ok(());
        };
        let tasks: Vec<TaskId> = self.assignment.tasks().collect();
        for task in tasks {
            self.io
                .send(task, SourceControl::Release { epoch: through })
                .await?;
        }
        Ok(())
    }

    /// One turn of the `select` (R12): the next event or the next finished write.
    async fn step(&mut self) -> Step {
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
    /// the straggler, so the failure is not retryable ([`Self::retryable`]). With no such event
    /// the call's own result is returned; its error is the user's. No write is in flight here:
    /// the record's create finished and the previous epoch's writes were waited for.
    async fn call_hook(
        &mut self,
        hook: &'a dyn BatchSinkHook,
        epoch: EpochId,
    ) -> Result<Option<()>, KrishivError> {
        let mut call = hook.call(epoch);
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

    /// Handles an event; `Ok(false)` on `Cancel`.
    fn on_event(&mut self, event: CoordinatorEvent) -> Result<bool, KrishivError> {
        match event {
            CoordinatorEvent::Ack(ack) => {
                let _outcome: AckOutcome = self.tracker.ack(ack, AckKind::Barrier)?;
            }
            CoordinatorEvent::Ended(ack) => {
                let task = ack.task;
                let _outcome: AckOutcome = self.tracker.ack(ack, AckKind::Ended)?;
                let _held = self.assignment.remove_task(task);
            }
            CoordinatorEvent::Closed { task, generation } => self.on_closed(task, generation),
            CoordinatorEvent::TaskLost {
                task,
                worker_dead,
                error,
            } => {
                if worker_dead {
                    let _new = self.dead.insert(task);
                }
                return Err(error);
            }
            CoordinatorEvent::Cancel => return Ok(false),
        }
        Ok(true)
    }

    /// Checks a finished write: only `Created` goes on (R13).
    fn on_write(done: WriteDone) -> Result<(EpochId, WriteKind), KrishivError> {
        match done.outcome {
            CreateOutcome::Created => Ok((done.epoch, done.kind)),
            CreateOutcome::AlreadyExists => Err(internal(format!(
                "the {:?} file of epoch {} was created by another writer",
                done.kind, done.epoch.0
            ))),
            CreateOutcome::Unknown(e) => Err(e),
        }
    }

    /// Waits for the write `(epoch, kind)`, reading events meanwhile; `None` on `Cancel`, once the
    /// write in flight finished (R12).
    async fn wait_write(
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
                    if Self::on_write(done)? == (epoch, kind) {
                        return Ok(Some(()));
                    }
                }
            }
        }
    }

    /// Waits until every task `epoch` waits for acked; `None` on `Cancel`.
    async fn wait_acks(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        while !self.tracker.all_acked(epoch) {
            match self.step().await {
                Step::Event(event) => {
                    if !self.on_event(event)? {
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Write(done) => {
                    let _ = Self::on_write(done)?;
                }
            }
        }
        Ok(Some(()))
    }

    /// Lets the write in flight finish (R12); the queue was dropped or is empty.
    async fn drain(&mut self) {
        while self.lane.in_flight().is_some() {
            let _done = self.lane.next().await;
        }
    }
}

#[cfg(test)]
mod tests;
