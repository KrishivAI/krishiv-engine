// SPDX-License-Identifier: Apache-2.0
//! The coordinator's loop (S2 §4.5), continuous profile: barriers on a timer while the source
//! tasks read without stopping.
//!
//! [`ContinuousLoop::start`] waits for the previous generation's `Closed` (R16 (a), before any
//! epoch of this one), resolves every split's start once into epoch e0's record (R2), creates it
//! (R1, R13), and returns e0's context with each task's open-ended units: the driver launches the
//! source tasks with them, so each emits `EpochStart(e0)` and reads on.
//!
//! [`ContinuousLoop::run`] then runs until `Cancel` or a failure, in one `select` over the
//! events, the write lane (R12), the epoch timer and the sink commit in flight:
//!
//! - Every `krishiv.stream.epochInterval` a barrier is due. **R10**: the record of e+1 is created
//!   **before** e's `BarrierRequest` goes to every live source task (the request waits for the
//!   create to land), carrying e+1's context (the tasks then emit `Barrier(e)` and `EpochStart(e+1)`). The barrier's kind
//!   is fixed by e's record: e+1's kind is taken from [`BarrierKinds`] when its record is made,
//!   so a replay uses the same kind. A barrier that would pass an R11 bound
//!   (`maxInFlightCheckpoints`, or
//!   [`MAX_QUEUED_BARRIERS`](krishiv_exec::exchange::stream::MAX_QUEUED_BARRIERS) not aligned) stays due and is sent
//!   once an epoch aligns or becomes durable; due barriers do not pile up.
//! - When every task e waits for acked, e is `Aligned`: the cut file of e (each split's barrier
//!   position, from the units' positions through the source's `combine_positions`) is queued,
//!   then, for a checkpoint epoch, its manifest. An `EpochOnly` epoch is finished at `Aligned`.
//! - A durable manifest closes a commit group every `commitEveryCheckpoints`: the sinks'
//!   commit runs beside the loop (barriers go on), then the `commits/<c>` marker is queued, and
//!   once it lands the group is `Committed`. R16 (b)'s deletes and release follow the manifest
//!   (or the marker, for a group-closing epoch), as in the epoch-batched loop.
//! - The record, cut, manifest and marker creates share the one write lane; the sinks' commit
//!   is not on it, so a slow commit never delays a barrier (T11). A slow create delays the
//!   record behind it and so, by R10, the next barrier.
//!
//! The first failure (a create not ours, a lost task, a sink commit's error) stops the lane: the
//! write in flight and a sink commit in flight finish first, then the error is returned and every
//! later call is refused. A `Cancel` does the same and returns [`EpochOutcome::Cancelled`].
//!
//! The continuous profile has no `foreachBatch` (Spark refuses it with a continuous trigger at
//! analysis): a query that reaches this loop with a hook is a planner bug, `INTERNAL_ERROR`.
//!
//! The loop's time is its count of ticks times the interval, so a replay of the same events picks
//! the same kinds; a record's `batch_timestamp_us` is the start's timestamp plus that time.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_types::stream::{EpochContext, EpochId, EpochRecord, SourceSplit, TaskId};

use super::cadence::{BarrierKinds, Cadence, CommitGroups};
use super::cut::barrier_positions;
use super::epoch::EpochPhase;
use super::io::{CoordinatorEvent, CoordinatorIo, Offsets};
use super::loop_core::{Generation, LoopCore, internal};
use super::retention::Retention;
use super::run::{CloseOutcome, EpochOutcome, LoopConfig};
use super::store::CheckpointStore;
use super::watermark::{TaskAck, WatermarkTracker};
use super::write::{Write, WriteDone, WriteKind};
use crate::manifest::Manifest;
use crate::marker::{encode_marker, marker_path};
use crate::record::{EpochCut, cut_path, encode_record, record_path};
use crate::source::ReadUnit;
use crate::task::{AckKind, SourceControl};

/// `krishiv.stream.minEpochsToRetain`'s default (Spark's `minBatchesToRetain`).
const DEFAULT_MIN_EPOCHS_TO_RETAIN: u32 = 100;

/// What [`ContinuousLoop::start`] hands the driver: e0's context and each live source task's
/// units, open-ended (read until a barrier, R3 continuous).
#[derive(Debug, Clone)]
pub struct ContinuousStart {
    /// Epoch e0's context, from its record; each task emits `EpochStart` with it.
    pub context: Arc<EpochContext>,
    /// Per task, its units in split order.
    pub units: BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>>,
}

/// What one turn of the loop's `select` yielded.
enum Turn {
    Event(CoordinatorEvent),
    Write(WriteDone),
    Tick,
    Committed(EpochId, Result<(), KrishivError>),
}

/// The continuous coordinator loop; see the module docs.
pub struct ContinuousLoop<'a> {
    core: LoopCore<'a>,
    interval: Duration,
    kinds: BarrierKinds,
    groups: CommitGroups,
    watermarks: WatermarkTracker,
    /// The loop's time: ticks times `interval`.
    elapsed: Duration,
    start_timestamp_us: i64,
    /// The next epoch to open.
    next: EpochId,
    /// The newest open epoch's context, sent in the request of the epoch before it (R10).
    contexts: BTreeMap<EpochId, Arc<EpochContext>>,
    /// Open epochs whose record landed (R10).
    landed: BTreeSet<EpochId>,
    /// Injected epochs not yet aligned, oldest first.
    injected: VecDeque<EpochId>,
    /// The oldest epoch not forgotten.
    oldest: EpochId,
    /// Splits a task found mid-epoch (an ack's `new_splits`, R2), not yet in a record.
    found: BTreeSet<SourceSplit>,
    /// Per open epoch, the units of the splits its record starts, per task: sent with the
    /// request that opens the epoch (R2).
    assigning: BTreeMap<EpochId, BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>>>,
    /// Per split, its newest known position: its start, then each cut (R10).
    positions: Offsets,
    /// Splits of an ended task that had not ended, with where the next owner reads from (R15):
    /// given out with the next record opened, as found splits are.
    moved: Offsets,
    /// A barrier is due and waits at an R11 bound.
    due: bool,
    timer: Option<BoxFuture<'a, ()>>,
    /// Durable epochs that closed a commit group, waiting for the sink commit in flight.
    to_commit: VecDeque<EpochId>,
    committing: Option<(EpochId, BoxFuture<'a, Result<(), KrishivError>>)>,
    started: bool,
    poisoned: bool,
}

impl std::fmt::Debug for ContinuousLoop<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContinuousLoop")
            .field("next", &self.next)
            .field("generation", &self.core.config.generation)
            .field("started", &self.started)
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

impl<'a> ContinuousLoop<'a> {
    /// A loop whose first epoch is `first`, cut by `cadence` (its interval, R11 bound and commit
    /// grouping; `config.commit_every` is not read). `watermarks` is
    /// [`WatermarkTracker::continuous`].
    #[must_use]
    pub fn new(
        io: &'a dyn CoordinatorIo,
        store: &'a dyn CheckpointStore,
        config: LoopConfig,
        cadence: &Cadence,
        watermarks: WatermarkTracker,
        first: EpochId,
    ) -> Self {
        Self {
            core: LoopCore::new(
                io,
                store,
                config,
                cadence.max_in_flight_checkpoints,
                Retention::new(DEFAULT_MIN_EPOCHS_TO_RETAIN, []),
            ),
            interval: cadence.epoch_interval,
            kinds: cadence.barriers(),
            groups: cadence.commit_groups(),
            watermarks,
            elapsed: Duration::ZERO,
            start_timestamp_us: 0,
            next: first,
            contexts: BTreeMap::new(),
            landed: BTreeSet::new(),
            injected: VecDeque::new(),
            oldest: first,
            found: BTreeSet::new(),
            assigning: BTreeMap::new(),
            positions: Offsets::new(),
            moved: Offsets::new(),
            due: false,
            timer: None,
            to_commit: VecDeque::new(),
            committing: None,
            started: false,
            poisoned: false,
        }
    }

    /// The run's manifest retention (R16 (b)); see [`super::run::EpochBatchedLoop::with_retention`].
    #[must_use]
    pub fn with_retention(mut self, retention: Retention) -> Self {
        self.core.retention = retention;
        self
    }

    /// The run's manifest retention (R16 (b)).
    #[must_use]
    pub fn retention(&self) -> &Retention {
        &self.core.retention
    }

    /// Whether a manifest create was tried and how the last close wait ended (R16 (a)).
    #[must_use]
    pub fn close_outcome(&self) -> CloseOutcome {
        self.core.close
    }

    /// R16 (a) after a failure; see [`super::run::EpochBatchedLoop::wait_for_close`].
    pub async fn wait_for_close(&mut self) -> bool {
        self.core.wait_for_close().await
    }

    /// Creates e0's record and returns what the driver launches the source tasks with; `None` on
    /// `Cancel`. `restored` holds each split's position from the restored manifest (empty for a
    /// new query); a split not in it starts at its initial offset, resolved once into the record
    /// (R2). `start_timestamp_us` is e0's `current_timestamp()`.
    ///
    /// # Errors
    /// A `foreachBatch` hook (`INTERNAL_ERROR`), a source's or a write's failure, a lost task of
    /// the previous generation during the close wait, or a second call.
    pub async fn start(
        &mut self,
        restored: &Offsets,
        start_timestamp_us: i64,
    ) -> Result<Option<ContinuousStart>, KrishivError> {
        if self.started || self.poisoned {
            return Err(internal(
                "the continuous coordinator loop was started twice".to_owned(),
            ));
        }
        self.poisoned = true;
        let outcome = self.begin(restored, start_timestamp_us).await;
        match &outcome {
            Ok(Some(_)) => {
                self.started = true;
                self.poisoned = false;
            }
            Ok(None) => {}
            Err(_) => {
                let _dropped = self.core.lane.fail();
                self.core.drain().await;
            }
        }
        outcome
    }

    async fn begin(
        &mut self,
        restored: &Offsets,
        start_timestamp_us: i64,
    ) -> Result<Option<ContinuousStart>, KrishivError> {
        let io = self.core.io;
        if io.batch_sink().is_some() {
            return Err(internal(
                "a foreachBatch sink reached the continuous coordinator loop".to_owned(),
            ));
        }
        self.start_timestamp_us = start_timestamp_us;
        // R16 (a): no epoch of this generation runs before the previous one's tasks closed.
        let Some(all) = self.core.close_wait(Generation::Previous, true).await? else {
            return Ok(None);
        };
        self.core.close.all_closed = Some(all);
        // R2: every split's start, a new one resolved once into e0's record.
        let mut listed = Vec::new();
        for source in &self.core.config.sources {
            listed.extend(io.splits(*source).await?);
        }
        let mut new_starts = Offsets::new();
        let mut starts = Offsets::new();
        for split in listed {
            let start = match restored.get(&split) {
                Some(at) => at.clone(),
                None => {
                    let at = io.initial_offset(&split, restored.is_empty()).await?;
                    let _new = new_starts.insert(split.clone(), at.clone());
                    at
                }
            };
            let _start = starts.insert(split, start);
        }
        let epoch = self.next;
        let context = self.open(epoch, new_starts)?;
        let Some(()) = self.core.wait_write(epoch, WriteKind::Record).await? else {
            return Ok(None);
        };
        // R3 continuous: each task reads its splits' units from their starts, open-ended.
        let mut units: BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>> = BTreeMap::new();
        self.positions.clone_from(&starts);
        for (split, from) in &starts {
            let task = self.core.assignment.assign(split.clone())?;
            for unit in io.read_units(split, from, None).await? {
                units.entry(task).or_default().push((split.clone(), unit));
            }
        }
        for task in self.core.assignment.tasks() {
            let _units = units.entry(task).or_default();
        }
        Ok(Some(ContinuousStart { context, units }))
    }

    /// Runs until `Cancel` ([`EpochOutcome::Cancelled`]) or a failure; the driver restarts the
    /// generation after a failure (R17).
    ///
    /// # Errors
    /// A task's, a write's or a sink commit's failure (the write and the commit in flight
    /// finished first), or a call before [`ContinuousLoop::start`] returned a start or after
    /// `run` returned.
    pub async fn run(&mut self) -> Result<EpochOutcome, KrishivError> {
        if !self.started || self.poisoned {
            return Err(internal(
                "the continuous coordinator loop was run before its start or after it ended"
                    .to_owned(),
            ));
        }
        self.poisoned = true;
        let outcome = self.drive().await;
        let _dropped = self.core.lane.fail();
        self.core.drain().await;
        if let Some((_, commit)) = self.committing.take() {
            // The sinks' commit is not cut short; its outcome no longer counts.
            let _dropped_outcome = commit.await;
        }
        outcome
    }

    async fn drive(&mut self) -> Result<EpochOutcome, KrishivError> {
        loop {
            match self.turn().await {
                Turn::Event(event) => {
                    if let CoordinatorEvent::Ack(ack) | CoordinatorEvent::Ended(ack) = &event
                        && ack.generation == self.core.config.generation
                    {
                        self.found.extend(ack.new_splits.iter().cloned());
                    }
                    if !self.core.on_event(event)? {
                        return Ok(EpochOutcome::Cancelled);
                    }
                    self.take_orphans()?;
                    self.align_ready()?;
                }
                Turn::Write(done) => {
                    let (epoch, kind) = LoopCore::on_write(done)?;
                    self.written(epoch, kind).await?;
                }
                Turn::Tick => {
                    self.elapsed = self.elapsed.saturating_add(self.interval);
                    self.due = true;
                }
                Turn::Committed(epoch, outcome) => {
                    outcome?;
                    // S0 §5.3 step 4: `commits/<c>` once every sink returned.
                    let bytes = encode_marker(epoch, self.core.config.writer)
                        .map_err(|e| internal(format!("epoch {} commit marker: {e}", epoch.0)))?;
                    self.core.lane.push(Write {
                        epoch,
                        kind: WriteKind::Commit,
                        path: marker_path(epoch),
                        bytes,
                    })?;
                }
            }
            self.request().await?;
            self.start_commit();
        }
    }

    /// One `select` over the next event, the next finished write, the sink commit in flight and
    /// the epoch timer. Each arm is cancel safe: the timer and the commit stay in the loop.
    async fn turn(&mut self) -> Turn {
        let io = self.core.io;
        let interval = self.interval;
        let mut event = io.next_event();
        let write = self.core.lane.next();
        futures::pin_mut!(write);
        let timer = self.timer.get_or_insert_with(|| io.sleep(interval));
        let committing = &mut self.committing;
        let turn = poll_fn(|cx| {
            if let Poll::Ready(event) = event.as_mut().poll(cx) {
                return Poll::Ready(Turn::Event(event));
            }
            if let Poll::Ready(done) = write.as_mut().poll(cx) {
                return Poll::Ready(Turn::Write(done));
            }
            if let Some((epoch, commit)) = committing.as_mut()
                && let Poll::Ready(outcome) = commit.as_mut().poll(cx)
            {
                let epoch = *epoch;
                *committing = None;
                return Poll::Ready(Turn::Committed(epoch, outcome));
            }
            if timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Turn::Tick);
            }
            Poll::Pending
        })
        .await;
        if matches!(turn, Turn::Tick) {
            self.timer = None;
        }
        turn
    }

    /// Opens `epoch`: queues its record (R1) and keeps its context for the request before it.
    fn open(
        &mut self,
        epoch: EpochId,
        start_offsets: Offsets,
    ) -> Result<Arc<EpochContext>, KrishivError> {
        let checkpoint = self.kinds.kind(self.elapsed) == BarrierKind::Checkpoint;
        let since_start = i64::try_from(self.elapsed.as_micros()).unwrap_or(i64::MAX);
        let record = EpochRecord {
            context: EpochContext {
                epoch,
                batch_timestamp_us: self.start_timestamp_us.saturating_add(since_start),
                watermark: self.watermarks.next_record_view(),
            },
            end_offsets: None,
            start_offsets,
            static_versions: BTreeMap::new(),
            checkpoint,
            conf: self.core.config.conf.clone(),
        };
        let bytes = encode_record(&record, self.core.config.writer)
            .map_err(|e| internal(format!("epoch {} record: {e}", epoch.0)))?;
        self.core.tracker.open(epoch, checkpoint)?;
        self.core.lane.push(Write {
            epoch,
            kind: WriteKind::Record,
            path: record_path(epoch),
            bytes,
        })?;
        self.next = epoch
            .next()
            .ok_or_else(|| internal("the epoch id ran out".to_owned()))?;
        let context = Arc::new(record.context);
        let _old = self.contexts.insert(epoch, Arc::clone(&context));
        Ok(context)
    }

    /// Keeps an ended task's unfinished splits for the next record opened, each from its position
    /// in the task's last ack, else from its newest cut or start (R15).
    fn take_orphans(&mut self) -> Result<(), KrishivError> {
        for (split, units) in std::mem::take(&mut self.core.orphaned) {
            let at = if units.is_empty() {
                self.positions.get(&split).cloned().ok_or_else(|| {
                    internal(format!("split {split:?} of an ended task has no position"))
                })?
            } else {
                self.core.io.combine_positions(&split, &units)?
            };
            let _old = self.moved.insert(split, at);
        }
        Ok(())
    }

    /// Opens `epoch` with the splits found since the last record (R2: an ack of e lands in
    /// record e+2 at the earliest, since e+1's exists before e's request, R10): each start is
    /// resolved once into the record, and the split goes to the task with the fewest, which
    /// reads it from `epoch` on.
    async fn open_with_found(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        let io = self.core.io;
        let mut starts = Offsets::new();
        let mut units: BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>> = BTreeMap::new();
        for split in std::mem::take(&mut self.found) {
            if self.core.assignment.owner(&split).is_some() {
                continue;
            }
            let at = io.initial_offset(&split, false).await?;
            let task = self.core.assignment.assign(split.clone())?;
            for unit in io.read_units(&split, &at, None).await? {
                units.entry(task).or_default().push((split.clone(), unit));
            }
            let _known = self.positions.insert(split.clone(), at.clone());
            let _new = starts.insert(split, at);
        }
        // R15: an ended task's splits are no new splits; their starts are in earlier records.
        for (split, at) in std::mem::take(&mut self.moved) {
            let task = self.core.assignment.assign(split.clone())?;
            for unit in io.read_units(&split, &at, None).await? {
                units.entry(task).or_default().push((split.clone(), unit));
            }
        }
        let _context = self.open(epoch, starts)?;
        if !units.is_empty() {
            let _old = self.assigning.insert(epoch, units);
        }
        Ok(())
    }

    /// Sends the due barrier when R11 allows, once e+1's record landed (R10): its create is
    /// queued first, and the request waits for it.
    async fn request(&mut self) -> Result<(), KrishivError> {
        if !self.due || !self.core.tracker.may_inject() {
            return Ok(());
        }
        let Some(epoch) = self.core.tracker.next_to_inject() else {
            return Ok(());
        };
        let following = epoch
            .next()
            .ok_or_else(|| internal("the epoch id ran out".to_owned()))?;
        if self.next == following {
            self.open_with_found(following).await?;
        }
        if !self.landed.contains(&following) {
            return Ok(());
        }
        let next = self
            .contexts
            .get(&following)
            .cloned()
            .ok_or_else(|| internal(format!("epoch {} has no context", following.0)))?;
        let kind = if self.core.tracker.is_checkpoint(epoch) == Some(true) {
            BarrierKind::Checkpoint
        } else {
            BarrierKind::EpochOnly
        };
        let tasks: Vec<TaskId> = self.core.assignment.tasks().collect();
        self.core.tracker.inject(epoch, tasks.iter().copied())?;
        let _context = self.contexts.remove(&epoch);
        let _landed = self.landed.remove(&epoch);
        self.injected.push_back(epoch);
        self.due = false;
        let mut assigning = self.assigning.remove(&following).unwrap_or_default();
        for task in tasks {
            self.core
                .io
                .send(
                    task,
                    SourceControl::BarrierRequest {
                        epoch,
                        kind,
                        next: Arc::clone(&next),
                        units: assigning.remove(&task).unwrap_or_default(),
                        at_units_end: false,
                    },
                )
                .await?;
        }
        // An epoch whose tasks all ended is aligned at once.
        self.align_ready()
    }

    /// Aligns every injected epoch, oldest first, whose acks are all in.
    fn align_ready(&mut self) -> Result<(), KrishivError> {
        while let Some(&epoch) = self.injected.front()
            && self.core.tracker.all_acked(epoch)
        {
            let _aligned = self.injected.pop_front();
            self.align(epoch)?;
        }
        Ok(())
    }

    /// `epoch` is aligned: its cut file, then (a checkpoint) its manifest, are queued.
    fn align(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        self.core.tracker.align(epoch)?;
        {
            let acks: Vec<TaskAck<'_>> = self
                .core
                .tracker
                .acks_with_kind(epoch)
                .map(|(ack, kind)| TaskAck {
                    ack,
                    ended: kind == AckKind::Ended,
                })
                .collect();
            self.watermarks.observe(&acks)?;
        }
        // R10: the cut, per split.
        let mut positions = BTreeMap::new();
        for (split, units) in barrier_positions(self.core.tracker.acks(epoch))? {
            let at = self.core.io.combine_positions(&split, &units)?;
            let _known = self.positions.insert(split.clone(), at.clone());
            let _old = positions.insert(split, at);
        }
        let bytes = EpochCut { epoch, positions }
            .encode(self.core.config.writer)
            .map_err(|e| internal(format!("epoch {} cut: {e}", epoch.0)))?;
        self.core.lane.push(Write {
            epoch,
            kind: WriteKind::Cut,
            path: cut_path(epoch),
            bytes,
        })?;
        if self.core.tracker.is_checkpoint(epoch) == Some(true) {
            // R16 (a): the close wait ran at the start; "tried" from before the create is sent.
            self.core.close.tried = true;
            let manifest = self.core.manifest(epoch)?;
            self.core.lane.push(Write {
                epoch,
                kind: WriteKind::Manifest,
                path: Manifest::path(epoch),
                bytes: manifest,
            })?;
        }
        self.forget()
    }

    /// A create landed.
    async fn written(&mut self, epoch: EpochId, kind: WriteKind) -> Result<(), KrishivError> {
        match kind {
            WriteKind::Record => {
                let _new = self.landed.insert(epoch);
            }
            WriteKind::Cut => {}
            WriteKind::Manifest => {
                self.core.tracker.durable(epoch)?;
                if self.groups.durable() {
                    self.to_commit.push_back(epoch);
                } else {
                    self.core.release(epoch).await?;
                }
            }
            WriteKind::Commit => {
                self.core.tracker.committed(epoch)?;
                self.core.release(epoch).await?;
                self.forget()?;
            }
        }
        Ok(())
    }

    /// Starts the next group's sink commit when none is in flight.
    fn start_commit(&mut self) {
        if self.committing.is_none()
            && let Some(epoch) = self.to_commit.pop_front()
        {
            self.committing = Some((epoch, self.core.io.writer().commit(epoch)));
        }
    }

    /// Forgets the finished epochs at the front (an `EpochOnly` epoch at `Aligned`, a checkpoint
    /// epoch at `Committed`).
    fn forget(&mut self) -> Result<(), KrishivError> {
        let mut through = None;
        let mut at = self.oldest;
        loop {
            let finished = match self.core.tracker.phase(at) {
                Some(EpochPhase::Aligned) => self.core.tracker.is_checkpoint(at) == Some(false),
                Some(EpochPhase::Committed) => true,
                _ => false,
            };
            if !finished {
                break;
            }
            through = Some(at);
            let Some(after) = at.next() else { break };
            at = after;
        }
        if let Some(through) = through {
            self.core.tracker.forget_through(through)?;
            self.oldest = at;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
