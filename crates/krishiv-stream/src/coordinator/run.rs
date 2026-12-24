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
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_types::stream::{EpochContext, EpochId, EpochRecord, SourceId, SourceSplit, TaskId};

use super::cut::{NoDataRule, OperatorNoData, first_seen, has_new_data, read_starts};
use super::epoch::EpochPhase;
use super::io::{CoordinatorIo, Offsets};
use super::loop_core::{Generation, LoopCore, internal, raced};
use super::retention::{DEFAULT_MIN_EPOCHS_TO_RETAIN, Retention};
use super::source_commit::SourceCommits;
use super::store::CheckpointStore;
use super::watermark::{TaskAck, WatermarkTracker};
use super::write::{Write, WriteKind};
use crate::checkpoint_file::WriterId;
use crate::manifest::Manifest;
use crate::marker::{encode_marker, marker_path};
use crate::record::{encode_record, record_path};
use crate::source::ReadLimit;
use crate::task::{AckKind, SourceControl};

/// What one call of [`EpochBatchedLoop::run_epoch`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpochOutcome {
    /// The epoch ran to `Aligned` (and `Durable`, `Committed` as its group asked).
    Ran(EpochId),
    /// No source had new data and R8 asked for no epoch: nothing was written.
    NoData,
    /// The query stopped: every durable checkpoint is committed.
    Stopped,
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
    /// The tasks past the sources (operators and sinks, R4): every epoch waits for their acks
    /// too, and the close waits for their `Closed` (R16 (a)). They get no control message: their
    /// barriers come in band. `Release` to the tasks that hold state is DS-0's.
    pub aligned_tasks: Vec<TaskId>,
    /// The sources' read limit (`maxOffsetsPerTrigger` and the like).
    pub limit: ReadLimit,
    /// The confs a record pins (R1).
    pub conf: BTreeMap<String, String>,
    /// `krishiv.stream.commitEveryCheckpoints` (at least 1).
    pub commit_every: u32,
    /// `krishiv.stream.recovery.closeTimeout`: the longest wait for the tasks' `Closed` (R16 (a)).
    pub close_timeout: Duration,
    /// The previous generation, whose `Closed` the first manifest waits for (R16 (a)); `None` for
    /// a new query.
    pub previous: Option<PreviousGeneration>,
    /// `krishiv.stream.cancelGracePeriod`: after a failure cancels the `foreachBatch` call, the
    /// call is waited for twice this long before the query fails instead of retrying (S0 §2.7).
    pub cancel_grace_period: Duration,
    /// Whether a restart may fall back to the manifest before the newest one: a source whose
    /// committed call is destructive is then told the positions of the newest manifest below
    /// the committed epoch, not that epoch's own (S0 §5.4 step 3a (iv)).
    pub destructive_hold_back: bool,
}

/// The generation before this one, as far as the close wait needs it (R16 (a)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviousGeneration {
    /// Its number: a `Closed` or a loss of any other older generation says nothing about `tasks`
    /// and is ignored.
    pub generation: u32,
    /// Its tasks; the driver leaves out tasks whose worker it knows is dead.
    pub tasks: Vec<TaskId>,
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

/// What a restart resumes from (the driver reads it from S7's restore point); a retry in place
/// resumes the same way, from what is stored.
#[derive(Debug, Clone, Default)]
pub struct Resume {
    /// The stored records, any order. Their `start_offsets` are the starts already resolved
    /// (R2); the record past `durable`, if any, is replayed as it is.
    pub records: Vec<EpochRecord>,
    /// The newest durable manifest's epoch; `None` when no manifest is durable.
    pub durable: Option<EpochId>,
    /// The splits the durable manifests report ended.
    pub ended_splits: BTreeSet<SourceSplit>,
    /// The continuous loop's stored cut files (R10 replay), any order; the epoch-batched loop
    /// has none and ignores them.
    pub cuts: Vec<crate::record::EpochCut>,
    /// The newest epoch with a commit marker: its sources are told again (S0 §6.1), as the
    /// attempt before may have ended before it told them. One past `durable` is ignored.
    pub committed: Option<EpochId>,
    /// The positions each retained usable manifest holds; the caller leaves unreadable ones
    /// out, and those past `durable` are ignored.
    pub manifests: BTreeMap<EpochId, Offsets>,
}

/// The epoch-batched coordinator loop; see the module docs.
pub struct EpochBatchedLoop<'a> {
    core: LoopCore<'a>,
    watermarks: WatermarkTracker,
    no_data: NoDataRule,
    /// The next epoch to cut.
    next: EpochId,
    /// The newest record's end offsets (the next epoch's starts), and every start resolved (R2).
    previous_end: Option<Offsets>,
    resolved: Offsets,
    /// A restart's record of the next epoch, replayed as it is.
    replay: Option<EpochRecord>,
    last_eviction_us: i64,
    open_in_group: u32,
    /// The newest durable epoch.
    last_durable: Option<EpochId>,
    poisoned: bool,
}

impl std::fmt::Debug for EpochBatchedLoop<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EpochBatchedLoop")
            .field("next", &self.next)
            .field("generation", &self.core.config.generation)
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

impl<'a> EpochBatchedLoop<'a> {
    /// A loop starting at `first` (epoch 0 for a new query). One epoch runs at a time, so R11's
    /// `maxInFlightCheckpoints` bound is 1.
    #[must_use]
    pub fn new(
        io: &'a dyn CoordinatorIo,
        store: &'a dyn CheckpointStore,
        config: LoopConfig,
        watermarks: WatermarkTracker,
        no_data: NoDataRule,
        first: EpochId,
    ) -> Self {
        Self {
            core: LoopCore::new(
                io,
                store,
                config,
                1,
                Retention::new(DEFAULT_MIN_EPOCHS_TO_RETAIN, []),
            ),
            watermarks,
            no_data,
            next: first,
            previous_end: None,
            resolved: Offsets::new(),
            replay: None,
            last_eviction_us: 0,
            open_in_group: 0,
            last_durable: None,
            poisoned: false,
        }
    }

    /// Resumes after a failure (a retry in place or a new process): the next epoch follows
    /// `durable` and reads from its record's ends; every stored start is known, so no split's
    /// start is asked again (R2); a record of the next epoch is replayed with its own ends, batch
    /// timestamp and watermark, and not created again. The watermark seed (R7) and the no-data
    /// rule (R8) are the caller's, through [`EpochBatchedLoop::new`].
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `durable`'s record is missing, a record has no end offsets, or a
    /// record is past the next epoch.
    pub fn resume(mut self, resume: Resume) -> Result<Self, KrishivError> {
        let next = match resume.durable {
            Some(durable) => durable
                .next()
                .ok_or_else(|| internal("the epoch id ran out".to_owned()))?,
            None => EpochId::FIRST,
        };
        let mut records = resume.records;
        records.sort_by_key(|r| r.context.epoch);
        let mut resolved = Offsets::new();
        let mut previous_end = None;
        let mut replay = None;
        let mut last_eviction_us = None;
        for record in records {
            let epoch = record.context.epoch;
            let Some(ends) = record.end_offsets.as_ref() else {
                return Err(internal(format!(
                    "the stored record of epoch {} has no end offsets",
                    epoch.0
                )));
            };
            if epoch > next {
                return Err(internal(format!(
                    "the stored record of epoch {} is past the next epoch {}",
                    epoch.0, next.0
                )));
            }
            for (split, start) in &record.start_offsets {
                resolved
                    .entry(split.clone())
                    .or_insert_with(|| start.clone());
            }
            if Some(epoch) == resume.durable {
                previous_end = Some(ends.clone());
                // R8: the last record's eviction value, as the run before the failure had it.
                last_eviction_us = Some(record.context.watermark.for_eviction_us);
            } else if epoch == next {
                replay = Some(record);
            }
        }
        if let (Some(durable), None) = (resume.durable, &previous_end) {
            return Err(internal(format!(
                "the record of the durable epoch {} is missing",
                durable.0
            )));
        }
        for split in &resume.ended_splits {
            self.core.assignment.retire(split);
        }
        self.core.ended_splits = resume.ended_splits;
        self.core.source_commits =
            SourceCommits::resume(resume.durable, resume.committed, resume.manifests);
        self.resolved = resolved;
        self.previous_end = previous_end;
        self.replay = replay;
        self.last_eviction_us = last_eviction_us.unwrap_or(self.last_eviction_us);
        self.next = next;
        Ok(self)
    }

    /// The run's manifest retention (R16 (b)), built from `krishiv.stream.minEpochsToRetain`
    /// and the settled listing; without it the loop keeps Spark's default of 100 manifests and
    /// knows none from before the run.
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

    /// Whether the failure this loop returned may be retried by a restore in place (S0 §2.7):
    /// `false` while a cancelled `foreachBatch` call has not returned within twice
    /// `cancelGracePeriod`; the query then fails with that failure.
    #[must_use]
    pub fn retryable(&self) -> bool {
        self.core.straggler.is_none()
    }

    /// Waits until a `foreachBatch` call left running past its grace returns (S0 §2.7: the
    /// query stays active until then, so a new start of it waits here); its outcome is dropped.
    pub async fn wait_straggler(&mut self) {
        if let Some(call) = self.core.straggler.as_mut() {
            let _dropped_outcome = call.await;
            // Cleared only once it returned: a wait dropped half-way keeps the call, so the
            // query stays not retryable and the next wait goes on with it.
            self.core.straggler = None;
        }
    }

    /// Whether a manifest create was tried and how the last close wait ended (R16 (a)).
    #[must_use]
    pub fn close_outcome(&self) -> CloseOutcome {
        self.core.close
    }

    /// R16 (a) after a failure or at the generation's end: waits until every task of this
    /// generation not on a dead worker reported `Closed` or the timeout passed, reading only
    /// `Closed` and dead-worker losses (the attempt already ended). Returns whether all closed.
    pub async fn wait_for_close(&mut self) -> bool {
        self.core.wait_for_close().await
    }

    /// Losses of an older generation's tasks this loop read and dropped (R11).
    #[must_use]
    pub fn stale_losses(&self) -> u64 {
        self.core.stale_losses
    }

    /// This generation's tasks that closed their state writer (R16 (a)).
    #[must_use]
    pub fn closed(&self) -> &BTreeSet<TaskId> {
        &self.core.closed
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
        // R15: an ended task's unfinished splits have no owner now; the next epoch's split list
        // gives each to a live task from the previous end.
        self.core.orphaned.clear();
        // Splits the acks found are listed again with the next record (R2).
        self.core.found.clear();
        let outcome = self.epoch(batch_timestamp_us, operators).await;
        match outcome {
            Err(_) => {
                let _dropped = self.core.lane.fail();
                self.core.drain().await;
            }
            // The query is cancelled: no later epoch of it runs.
            Ok(EpochOutcome::Cancelled) => {}
            Ok(_) => self.poisoned = false,
        }
        outcome
    }

    /// Whether a `Stop` was read: the driver runs no later epoch and calls
    /// [`EpochBatchedLoop::stop`].
    #[must_use]
    pub fn stop_requested(&self) -> bool {
        self.core.stopping
    }

    /// Ends the run: the open commit group is committed at its newest durable epoch, with its
    /// marker. Every later call is refused. It waits for no `Closed` and no `foreachBatch`
    /// straggler: no epoch is open, so no call runs, and the tasks are the driver's to end.
    ///
    /// # Errors
    /// The sinks' commit's or the marker's failure, or a call after the loop failed or ended.
    pub async fn stop(&mut self) -> Result<EpochOutcome, KrishivError> {
        if self.poisoned {
            return Err(internal(
                "the coordinator loop was stopped after it failed or ended".to_owned(),
            ));
        }
        self.poisoned = true;
        let outcome = self.close_open_group().await;
        if outcome.is_err() {
            let _dropped = self.core.lane.fail();
            self.core.drain().await;
        }
        outcome
    }

    async fn close_open_group(&mut self) -> Result<EpochOutcome, KrishivError> {
        if self.open_in_group > 0
            && let Some(epoch) = self.last_durable
        {
            if self.commit_group(epoch).await?.is_none() {
                return Ok(EpochOutcome::Cancelled);
            }
            let _released = self.core.release(epoch).await?;
            self.core.tracker.forget_through(epoch)?;
        }
        Ok(EpochOutcome::Stopped)
    }

    /// Commits the open group, whose last epoch is `epoch`: the sinks, then the marker. `None`
    /// when the query was cancelled.
    async fn commit_group(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        self.open_in_group = 0;
        let io = self.core.io;
        // The sinks' commit is not cut short by an event (R12): it is waited for.
        let Some(()) = self.core.race(io.writer().commit(epoch), true).await? else {
            return Ok(None);
        };
        // §5.3 step 4: `commits/<c>` once every sink returned, then `Committed`.
        let bytes = encode_marker(epoch, self.core.config.writer)
            .map_err(|e| internal(format!("epoch {} commit marker: {e}", epoch.0)))?;
        self.core.lane.push(Write {
            epoch,
            kind: WriteKind::Commit,
            path: marker_path(epoch),
            bytes,
        })?;
        let Some(()) = self.core.wait_write(epoch, WriteKind::Commit).await? else {
            return Ok(None);
        };
        self.core.tracker.committed(epoch)?;
        self.core.source_committed(epoch).await
    }

    async fn epoch(
        &mut self,
        batch_timestamp_us: i64,
        operators: &[OperatorNoData],
    ) -> Result<EpochOutcome, KrishivError> {
        let epoch = self.next;
        if self.core.repeat_source_committed().await?.is_none() {
            return Ok(EpochOutcome::Cancelled);
        }
        // A restart's pending record is replayed as it is (R2: no start asked again, no new cut,
        // its batch timestamp and watermark kept); otherwise the epoch is cut now.
        let (record, written) = match self.replay.take() {
            Some(record) => (record, true),
            None => match self.cut(epoch, batch_timestamp_us, operators).await? {
                Ok(record) => (record, false),
                Err(stop) => return Ok(stop),
            },
        };
        let new_starts = record.start_offsets.clone();
        let ends = record
            .end_offsets
            .clone()
            .ok_or_else(|| internal(format!("epoch {} record has no end offsets", epoch.0)))?;
        let view = record.context.watermark;
        self.resolved
            .extend(new_starts.iter().map(|(s, o)| (s.clone(), o.clone())));
        let starts = read_starts(
            &self.previous_end.clone().unwrap_or_default(),
            &self.resolved,
            &self.core.ended_splits,
        );
        self.core.tracker.open(epoch, record.checkpoint)?;
        if !written {
            // R1: the record, created once.
            let bytes = encode_record(&record, self.core.config.writer)
                .map_err(|e| internal(format!("epoch {} record: {e}", epoch.0)))?;
            self.core.lane.push(Write {
                epoch,
                kind: WriteKind::Record,
                path: record_path(epoch),
                bytes,
            })?;
            let Some(()) = self.core.wait_write(epoch, WriteKind::Record).await? else {
                return Ok(EpochOutcome::Cancelled);
            };
        }
        // R3: every live source task gets `StartEpoch`, its units in split order.
        for split in ends.keys() {
            if self.core.assignment.owner(split).is_none() {
                let _task = self.core.assignment.assign(split.clone())?;
            }
        }
        let context = Arc::new(record.context);
        let io = self.core.io;
        let tasks: Vec<TaskId> = self.core.assignment.tasks().collect();
        let aligned = self.core.config.aligned_tasks.iter().copied();
        self.core
            .tracker
            .inject(epoch, tasks.iter().copied().chain(aligned))?;
        for task in &tasks {
            let mut units = Vec::new();
            let splits: Vec<SourceSplit> = self.core.assignment.splits_of(*task).cloned().collect();
            for split in splits {
                let (Some(from), Some(to)) = (starts.get(&split), ends.get(&split)) else {
                    continue;
                };
                // A split whose end did not move has nothing to read: a no-data epoch's tasks
                // get empty `units` (R3) whatever the source would cut from an empty range.
                if from == to {
                    continue;
                }
                let read = raced!(
                    self.core,
                    io.read_units(&split, from, Some(to)),
                    Ok(EpochOutcome::Cancelled)
                );
                for unit in read {
                    units.push((split.clone(), unit));
                }
            }
            let start = SourceControl::StartEpoch {
                context: Arc::clone(&context),
                units,
                kind: BarrierKind::Checkpoint,
            };
            raced!(
                self.core,
                io.send(*task, start),
                Ok(EpochOutcome::Cancelled)
            );
        }
        // Acks, then R14's call, then `Aligned`.
        let Some(()) = self.core.wait_acks(epoch).await? else {
            return Ok(EpochOutcome::Cancelled);
        };
        if let Some(hook) = io.batch_sink() {
            let Some(()) = self.core.call_hook(hook, epoch).await? else {
                return Ok(EpochOutcome::Cancelled);
            };
        }
        self.core.tracker.align(epoch)?;
        self.no_data.ran();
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
        self.core.note_ended(epoch);
        for split in &self.core.ended_splits {
            self.core.assignment.retire(split);
        }
        self.last_eviction_us = view.for_eviction_us;
        self.core.source_commits.note(epoch, ends.clone());
        self.previous_end = Some(ends);
        // R16 (a): the first manifest create of the generation waits for the tasks' close, and
        // is "tried" from before it is sent.
        if !self.core.close.tried {
            let Some(all) = self.core.close_wait(Generation::Previous, true).await? else {
                return Ok(EpochOutcome::Cancelled);
            };
            self.core.close = CloseOutcome {
                tried: true,
                all_closed: Some(all),
            };
        }
        // `Durable`.
        let manifest = self.core.manifest(epoch)?;
        self.core.lane.push(Write {
            epoch,
            kind: WriteKind::Manifest,
            path: Manifest::path(epoch),
            bytes: manifest,
        })?;
        let Some(()) = self.core.wait_write(epoch, WriteKind::Manifest).await? else {
            return Ok(EpochOutcome::Cancelled);
        };
        self.core.tracker.durable(epoch)?;
        self.core.prune_handovers(epoch);
        // `Committed` when the group closes.
        self.open_in_group += 1;
        self.last_durable = Some(epoch);
        if self.open_in_group >= self.core.config.commit_every.max(1)
            && self.commit_group(epoch).await?.is_none()
        {
            return Ok(EpochOutcome::Cancelled);
        }
        let released = self.core.release(epoch).await?;
        if self.core.tracker.phase(epoch) == Some(EpochPhase::Committed) {
            // Every epoch up to `epoch` is committed: their acks are no longer kept.
            self.core.tracker.forget_through(epoch)?;
        }
        self.next = epoch
            .next()
            .ok_or_else(|| internal("the epoch id ran out".to_owned()))?;
        if released.is_none() {
            return Ok(EpochOutcome::Cancelled);
        }
        Ok(EpochOutcome::Ran(epoch))
    }

    /// Cuts epoch `epoch` (R2, R9, R8): the record to create, else `NoData` when no epoch runs
    /// or `Cancelled` on a `Cancel` read while a source call ran (R12).
    async fn cut(
        &mut self,
        epoch: EpochId,
        batch_timestamp_us: i64,
        operators: &[OperatorNoData],
    ) -> Result<Result<EpochRecord, EpochOutcome>, KrishivError> {
        const CANCELLED: Result<Result<EpochRecord, EpochOutcome>, KrishivError> =
            Ok(Err(EpochOutcome::Cancelled));
        let io = self.core.io;
        let sources = self.core.config.sources.clone();
        // R2: list, resolve each new split's start once.
        let mut listed = Vec::new();
        for source in &sources {
            listed.extend(raced!(self.core, io.splits(*source), CANCELLED));
        }
        let mut new_starts = Offsets::new();
        let at_start = self.previous_end.is_none();
        for split in first_seen(&self.resolved, &self.core.ended_splits, listed) {
            let start = raced!(self.core, io.initial_offset(&split, at_start), CANCELLED);
            new_starts.insert(split, start);
        }
        let previous_end = self.previous_end.clone().unwrap_or_default();
        let mut all_starts = self.resolved.clone();
        all_starts.extend(new_starts.iter().map(|(s, o)| (s.clone(), o.clone())));
        let starts = read_starts(&previous_end, &all_starts, &self.core.ended_splits);
        // The cut, per source.
        let mut ends = Offsets::new();
        let limit = self.core.config.limit.clone();
        for source in &sources {
            let from: Offsets = starts
                .iter()
                .filter(|(s, _)| s.source == *source)
                .map(|(s, o)| (s.clone(), o.clone()))
                .collect();
            ends.extend(raced!(
                self.core,
                io.latest_offset(*source, &from, &limit),
                CANCELLED
            ));
        }
        // R9 / R8.
        let first_epoch = self.previous_end.is_none() && epoch == EpochId::FIRST;
        let data = has_new_data(first_epoch, &new_starts, &starts, &ends);
        let wanted_no_data = !data && self.no_data.wants(operators, self.last_eviction_us);
        if !data && !wanted_no_data {
            return Ok(Err(EpochOutcome::NoData));
        }
        Ok(Ok(EpochRecord {
            context: EpochContext {
                epoch,
                batch_timestamp_us,
                watermark: self.watermarks.next_record_view(),
            },
            end_offsets: Some(ends),
            start_offsets: new_starts,
            static_versions: BTreeMap::new(),
            checkpoint: true,
            conf: self.core.config.conf.clone(),
        }))
    }
}

#[cfg(test)]
mod tests;
