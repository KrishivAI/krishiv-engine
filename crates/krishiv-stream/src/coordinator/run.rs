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
//! manifests that leave [`Retention`] are deleted, each log entry **before** its state is
//! released, then every live source task gets one `Release` naming the newest released epoch
//! (each task knows its own instances; S7 targets the tasks that own each named instance). The
//! deletes run in epoch order and stop at the first failure: that manifest and the later ones go
//! back to the retention and are tried again with the next durable manifest, so a release never
//! passes a manifest that can still be read.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_types::stream::{
    EpochContext, EpochId, EpochRecord, NoDataEpoch, ProfileKind, RecordId, RecordReplay,
    ReplayFacts, SourceEntry, SourceId, SourceSplit, TaskId, WatermarkId,
};

use super::commit_retry::GroupCommit;
use super::cut::{NoDataRule, OperatorNoData, first_seen, has_new_data, read_starts};
use super::data_time::DataTime;
use super::epoch::EpochPhase;
use super::io::{CoordinatorIo, Offsets};
use super::loop_core::{Generation, LoopCore, internal, raced};
use super::retention::{DEFAULT_MIN_EPOCHS_TO_RETAIN, Retention};
use super::source_commit::SourceCommits;
use super::store::CheckpointStore;
use super::watermark::{TaskAck, WatermarkTracker};
use super::write::{Write, WriteKind};
use crate::checkpoint_file::WriterId;
use crate::data_loss::{LossTally, SourceLoss};
use crate::late_rows::LateRowsTally;
use crate::log_entry::EntryHeader;
use crate::marker::{encode_marker, marker_path};
use crate::propagate::StatefulOpId;
use crate::record::{RecordHeader, encode_record, record_path};
use crate::released::ReleasedThrough;
use crate::source::{ReadLimit, ReadUnit};
use crate::tally::RowTally;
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

/// The rows of an epoch, summed over its tasks' acks. With one stage, `rows_in` is what the
/// sources read and `rows_out` what went to the sink.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EpochRows {
    /// Rows the tasks read.
    pub rows_in: u64,
    /// Rows the tasks wrote.
    pub rows_out: u64,
}

/// What a run is fixed with.
#[derive(Debug, Clone)]
pub struct LoopConfig {
    /// The generation every ack must carry (R11).
    pub generation: u32,
    /// This generation's writer id, in every file's header (R13).
    pub writer: WriterId,
    /// The query's streaming sources in plan order; every record lists them (design D9).
    pub sources: Vec<SourceEntry>,
    /// The slot of this start's log entry, in the header of every record and cut it writes.
    pub start_slot: u64,
    /// The header of that entry: the first checkpoint entry's header follows from it.
    pub start_header: EntryHeader,
    /// The live source tasks (R3).
    pub tasks: Vec<TaskId>,
    /// The source each of them reads: a split goes only to a task of its source. A task without an
    /// entry takes splits of any source.
    pub task_sources: BTreeMap<TaskId, SourceId>,
    /// The tasks past the sources (operators and sinks, R4): every epoch waits for their acks
    /// too, and the close waits for their `Closed` (R16 (a)). They get no control message: their
    /// barriers come in band, and those that hold state read `released`.
    pub aligned_tasks: Vec<TaskId>,
    /// The sources' read limit (`maxOffsetsPerTrigger` and the like).
    pub limit: ReadLimit,
    /// The confs a record pins (R1).
    pub conf: BTreeMap<String, String>,
    /// `krishiv.stream.commitEveryCheckpoints` (at least 1).
    pub commit_every: u32,
    /// `krishiv.stream.recovery.closeTimeout`: the longest wait for the tasks' `Closed` (R16 (a)).
    pub close_timeout: Duration,
    /// `krishiv.stream.sinkCommitRetryTimeout`: how long a failed sink commit is repeated (zero:
    /// never).
    pub commit_retry: Duration,
    /// The previous generation, whose `Closed` the first manifest waits for (R16 (a)); `None` for
    /// a new query.
    pub previous: Option<PreviousGeneration>,
    /// `krishiv.stream.cancelGracePeriod`: after a failure cancels the `foreachBatch` call, the
    /// call is waited for twice this long before the query fails instead of retrying (S0 §2.7).
    pub cancel_grace_period: Duration,
    /// What a replay of this generation's records must repeat, written in every new record;
    /// `None` when no sink commits in its tasks.
    pub replay: Option<ReplayFacts>,
    /// Whether a restart may fall back to the manifest before the newest one: a source whose
    /// committed call is destructive is then told the positions of the newest manifest below
    /// the committed epoch, not that epoch's own (S0 §5.4 step 3a (iv)).
    pub destructive_hold_back: bool,
    /// The cell this query's stateful tasks read: raised where `Release` is sent (R16 (b)).
    pub released: ReleasedThrough,
}

impl LoopConfig {
    /// The replay facts of one new record, still without its splits' tasks, under a random record
    /// id: two records of one epoch number, written by two generations, never share an id.
    #[must_use]
    pub fn new_record_replay(&self) -> Option<RecordReplay> {
        self.replay.as_ref().map(|facts| RecordReplay {
            id: RecordId(uuid::Uuid::new_v4().as_u128()),
            facts: facts.clone(),
            owners: BTreeMap::new(),
        })
    }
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
    /// The newest commit marker's epoch (S0 §5.3 step 4); `None` when no group was committed.
    /// The durable epochs after it are the open lake-commit group, which
    /// [`EpochBatchedLoop::close_group`] commits (S0 §5.4 step 4 at a restart). The sources
    /// are told of this epoch again (S0 §6.1), as the attempt before may have ended before it
    /// told them; one past `durable` is not repeated.
    pub committed: Option<EpochId>,
    /// The positions each retained usable manifest holds; the caller leaves unreadable ones
    /// out, and those past `durable` are ignored.
    pub manifests: BTreeMap<EpochId, Offsets>,
    /// The `durable` manifest's late rows per operator ([`Manifest::late_rows`]).
    ///
    /// [`Manifest::late_rows`]: crate::manifest::Manifest::late_rows
    pub late_rows: BTreeMap<StatefulOpId, u64>,
    /// The `durable` manifest's future rows per watermark.
    pub future_rows: BTreeMap<WatermarkId, u64>,
    /// The `durable` manifest's left-out records.
    pub bad_records: u64,
    /// The `durable` manifest's lost records per split.
    pub source_loss: BTreeMap<SourceSplit, SourceLoss>,
    /// The `committed` epoch's data time ([`Manifest::data_time_us`]).
    ///
    /// [`Manifest::data_time_us`]: crate::manifest::Manifest::data_time_us
    pub data_time_us: Option<i64>,
    /// After a fall-back, the newest epoch a skipped checkpoint may have had: no epoch up to it
    /// gets a manifest or a commit marker again. The restored checkpoint's lake-commit group stays
    /// open and is closed by the first checkpoint epoch above it.
    pub b_max: Option<EpochId>,
    /// The first epoch to cut. Given, the caller planned the replay
    /// ([`crate::recovery::plan_replay`]): `records` holds only the chain's records and
    /// `durable`'s, and epochs between them may be missing. `None`: at most the one record after
    /// `durable` is replayed by the epoch-batched loop, and a gap is an error.
    pub first_new: Option<EpochId>,
    /// The starts that skipped records resolved (R2): used, not asked again, when a new record
    /// first lists the split.
    pub starts: Offsets,
}

impl Resume {
    /// Checks a planned replay: `records` in order, all of them between `durable` and `first_new`.
    pub(crate) fn check_plan(&self) -> Result<(), KrishivError> {
        let Some(first_new) = self.first_new else {
            return if self.b_max.is_some() {
                Err(internal(
                    "a fall-back resumes without a planned replay".to_owned(),
                ))
            } else {
                Ok(())
            };
        };
        let newest = self
            .records
            .iter()
            .map(|r| r.context.epoch)
            .chain(self.durable)
            .chain(self.b_max)
            .max();
        match newest {
            Some(newest) if newest >= first_new => Err(internal(format!(
                "the first new epoch {} is not after epoch {}",
                first_new.0, newest.0
            ))),
            _ => Ok(()),
        }
    }
}

/// What bounds each cut (S4 §2, §3).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CutBound {
    /// The sources' read limit ([`LoopConfig::limit`]): epoch-batched.
    #[default]
    Limit,
    /// Everything available: `Once` ignores read limits (S4 §3.1).
    All,
    /// `AvailableNow` (S4 §3.2): never past `targets`, fixed when the run started; a split absent
    /// from them is not read in this run. A source in `wrapped` (no native support, read under
    /// `spark.sql.streaming.triggerAvailableNowWrapper.enabled`) is cut to its targets in one step.
    UpTo {
        /// The run's targets, per split.
        targets: Offsets,
        /// The sources cut to their targets in one step.
        wrapped: BTreeSet<SourceId>,
    },
}

/// The epoch-batched coordinator loop; see the module docs.
pub struct EpochBatchedLoop<'a> {
    core: LoopCore<'a>,
    watermarks: WatermarkTracker,
    no_data: NoDataRule,
    /// What the query's own stateful operators ask for ([`Self::with_no_data_epochs`]).
    no_data_epochs: Vec<NoDataEpoch>,
    /// The next epoch to cut.
    next: EpochId,
    last_rows: EpochRows,
    /// The epoch the next record follows (its `prev_epoch`): the last one opened or replayed here,
    /// at first the restored one.
    prev_epoch: Option<EpochId>,
    /// The newest record's end offsets (the next epoch's starts), and every start resolved (R2).
    previous_end: Option<Offsets>,
    resolved: Offsets,
    /// A restart's records still to replay as they are, in epoch order.
    replay: VecDeque<EpochRecord>,
    /// The first epoch to cut after a planned replay ([`Resume::first_new`]).
    first_new: Option<EpochId>,
    /// After a fall-back, until its first checkpoint epoch is committed: [`Resume::b_max`].
    b_max: Option<EpochId>,
    last_eviction_us: i64,
    /// The durable epochs of the open lake-commit group (S0 §2.5).
    open_in_group: u32,
    /// The newest durable epoch.
    last_durable: Option<EpochId>,
    poisoned: bool,
    /// The profile written into each record this run creates (S4 §1).
    profile: ProfileKind,
    /// What bounds each cut (S4 §3).
    bound: CutBound,
    /// When the `AvailableNow` targets were asked for.
    targets_at_us: Option<i64>,
    /// The head of each wrapped source when its target was asked for; `None` when it knew none.
    wrapped_heads: BTreeMap<SourceId, Option<Offsets>>,
    /// Starts resolved for the targets (S4 §3.2), kept for the record that first assigns the
    /// split, so no start is asked twice (R2).
    pending_starts: Offsets,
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
            no_data_epochs: Vec::new(),
            next: first,
            prev_epoch: None,
            previous_end: None,
            resolved: Offsets::new(),
            replay: VecDeque::new(),
            first_new: None,
            b_max: None,
            last_eviction_us: 0,
            open_in_group: 0,
            last_rows: EpochRows::default(),
            last_durable: None,
            poisoned: false,
            profile: ProfileKind::EpochBatched,
            bound: CutBound::Limit,
            targets_at_us: None,
            wrapped_heads: BTreeMap::new(),
            pending_starts: Offsets::new(),
        }
    }

    /// The profile each record this run creates names (S4 §1); epoch-batched by default.
    #[must_use]
    pub fn with_profile(mut self, profile: ProfileKind) -> Self {
        self.profile = profile;
        self
    }

    /// When the query's stateful operators ask for an epoch with no new data (R8). The input watermark of each is
    /// the global one, so this is for a query with one watermark; the operators a caller gives to
    /// [`Self::run_epoch`] come on top.
    #[must_use]
    pub fn with_no_data_epochs(mut self, asked: Vec<NoDataEpoch>) -> Self {
        self.no_data_epochs = asked;
        self
    }

    /// Sets what bounds the cuts from the next one on (S4 §3).
    pub fn set_bound(&mut self, bound: CutBound) {
        self.bound = bound;
    }

    /// The rows of the last epoch that ran (zero before the first).
    #[must_use]
    pub fn last_rows(&self) -> EpochRows {
        self.last_rows
    }

    /// The epoch the next cut takes.
    #[must_use]
    pub fn next_epoch(&self) -> EpochId {
        self.next
    }

    /// Whether the next epoch is a restart's stored record, replayed as recorded (S2 R1): `Once`
    /// runs only it (S4 §3.1), `AvailableNow` runs it first (§3.2).
    #[must_use]
    pub fn has_replay(&self) -> bool {
        !self.replay.is_empty()
    }

    /// Whether the run fell back and has not yet committed its first checkpoint above the skipped
    /// ones: it runs epochs until then, an empty one when there is no new data.
    #[must_use]
    pub fn is_recovering(&self) -> bool {
        self.b_max.is_some()
    }

    /// `AvailableNow`'s targets (S4 §3.2, Spark's `prepareForTriggerAvailableNow`, asked once per
    /// run start) from where the next cut starts (a stored record still to replay: from its
    /// ends): a supporting source's own targets, a source in `wrapped` its end with everything
    /// available (Spark's wrapper prefetch). The starts of new splits are resolved here once and
    /// kept for the record that first assigns them (R2).
    ///
    /// `None` on a `Cancel` read while a source call ran.
    ///
    /// # Errors
    /// A source's error, or the loop already failed (R12).
    pub async fn available_now_targets(
        &mut self,
        wrapped: &BTreeSet<SourceId>,
        at_us: i64,
    ) -> Result<Option<Offsets>, KrishivError> {
        self.enter()?;
        self.targets_at_us = Some(at_us);
        let outcome = self.targets(wrapped).await;
        self.leave(outcome, Option::is_none).await
    }

    async fn targets(
        &mut self,
        wrapped: &BTreeSet<SourceId>,
    ) -> Result<Option<Offsets>, KrishivError> {
        let io = self.core.io;
        let sources = self.core.config.sources.clone();
        let mut listed = Vec::new();
        for source in &sources {
            listed.extend(raced!(self.core, io.splits(source.id), Ok(None)));
        }
        let mut known = self.resolved.clone();
        for record in &self.replay {
            known.extend(
                record
                    .start_offsets
                    .iter()
                    .map(|(s, o)| (s.clone(), o.clone())),
            );
        }
        known.extend(
            self.pending_starts
                .iter()
                .map(|(s, o)| (s.clone(), o.clone())),
        );
        let at_start = self.previous_end.is_none() && self.replay.is_empty();
        for split in first_seen(&known, &self.core.ended_splits, listed) {
            let start = raced!(self.core, io.initial_offset(&split, at_start), Ok(None));
            known.insert(split.clone(), start.clone());
            self.pending_starts.insert(split, start);
        }
        let from_end = match self.replay.back() {
            Some(record) => record.end_offsets.clone().unwrap_or_default(),
            None => self.previous_end.clone().unwrap_or_default(),
        };
        let starts = read_starts(&from_end, &known, &self.core.ended_splits);
        let mut targets = Offsets::new();
        for source in &sources {
            let from: Offsets = starts
                .iter()
                .filter(|(s, _)| s.source == source.id)
                .map(|(s, o)| (s.clone(), o.clone()))
                .collect();
            let is_wrapped = wrapped.contains(&source.id);
            let call = if is_wrapped {
                io.latest_offset(source.id, &from, &ReadLimit::All)
            } else {
                io.prepare_available_now(source.id, &from)
            };
            let target = raced!(self.core, call, Ok(None));
            if is_wrapped {
                let head = io.head(source.id, &target);
                self.wrapped_heads.insert(source.id, head);
            }
            targets.extend(target);
        }
        Ok(Some(targets))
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
        resume.check_plan()?;
        let after_durable = match resume.durable {
            Some(durable) => durable
                .next()
                .ok_or_else(|| internal("the epoch id ran out".to_owned()))?,
            None => EpochId::FIRST,
        };
        let mut records = resume.records;
        records.sort_by_key(|r| r.context.epoch);
        let mut resolved = Offsets::new();
        let mut previous_end = None;
        let mut replay = VecDeque::new();
        let mut last_eviction_us = None;
        for record in records {
            let epoch = record.context.epoch;
            let Some(ends) = record.end_offsets.as_ref() else {
                return Err(internal(format!(
                    "the stored record of epoch {} has no end offsets",
                    epoch.0
                )));
            };
            if epoch > after_durable && resume.first_new.is_none() {
                return Err(internal(format!(
                    "the stored record of epoch {} is past the next epoch {}",
                    epoch.0, after_durable.0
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
            } else if epoch >= after_durable {
                replay.push_back(record);
            }
        }
        if let (Some(durable), None) = (resume.durable, &previous_end) {
            return Err(internal(format!(
                "the record of the durable epoch {} is missing",
                durable.0
            )));
        }
        // A split the durable record read is known, also when the record that resolved its start is
        // not loaded: its start is not asked for again, and no epoch runs for it alone (R2, R9).
        for (split, end) in previous_end.iter().flatten() {
            resolved.entry(split.clone()).or_insert_with(|| end.clone());
        }
        for split in &resume.ended_splits {
            self.core.assignment.retire(split);
        }
        self.core.late_rows = LateRowsTally::restored(resume.late_rows);
        self.core.future_rows = RowTally::restored(resume.future_rows);
        self.core.bad_records = RowTally::restored_total(resume.bad_records);
        self.core.source_loss = LossTally::restored(resume.source_loss);
        self.core.data_time = DataTime::new(
            self.core.config.sources.iter().map(|s| s.id),
            resume.data_time_us,
        );
        if let (Some(durable), Some(ends)) = (resume.durable, &previous_end) {
            let ended = resume.ended_splits.clone();
            self.core.data_time.note(durable, ends.clone(), ended);
            if resume.committed >= Some(durable) {
                let io = self.core.io;
                self.core
                    .data_time
                    .commit(durable, &|s, at, head| io.reached(s, at, head));
            }
        }
        self.core.ended_splits = resume.ended_splits;
        self.core.source_commits =
            SourceCommits::resume(resume.durable, resume.committed, resume.manifests);
        self.pending_starts.extend(
            resume
                .starts
                .into_iter()
                .filter(|(split, _)| !resolved.contains_key(split)),
        );
        self.resolved = resolved;
        self.previous_end = previous_end;
        if resume.first_new.is_some() {
            for epoch in replay
                .iter()
                .map(|r: &EpochRecord| r.context.epoch)
                .chain(resume.first_new)
            {
                self.core.tracker.allow_gap(epoch);
            }
        }
        self.next = replay
            .front()
            .map(|r| r.context.epoch)
            .or(resume.first_new)
            .unwrap_or(after_durable);
        self.replay = replay;
        self.first_new = resume.first_new;
        self.b_max = resume.b_max;
        self.last_eviction_us = last_eviction_us.unwrap_or(self.last_eviction_us);
        self.prev_epoch = resume.durable;
        // After a fall-back the restored checkpoint's group stays open: the first checkpoint epoch
        // above `b_max` closes it (S0 §5.4 step 3a).
        if let Some(durable) = resume.durable
            && resume.b_max.is_none()
        {
            let after = resume.committed.map_or(0, |c| c.0.saturating_add(1));
            if durable.0 >= after {
                self.open_in_group = u32::try_from(durable.0 - after + 1).unwrap_or(u32::MAX);
                self.last_durable = Some(durable);
            }
        }
        Ok(self)
    }

    /// The run's manifest retention (R16 (b)), built from `krishiv.stream.minEpochsToRetain`
    /// and the settled listing; without it the loop keeps Spark's default of 100 manifests and
    /// knows none from before the run.
    #[must_use]
    pub fn with_retention(mut self, retention: Retention) -> Self {
        self.core.set_retention(retention);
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

    /// Closes the open lake-commit group early (S0 §2.5): a triggered run's end (S4 §3), or a
    /// restart's open group (S0 §5.4 step 4): `Some(())` when done (nothing is written when no
    /// group is open), `None` on `Cancel`. Sending `End` to the tasks afterwards is the
    /// caller's.
    ///
    /// # Errors
    /// A sink's commit or the marker's write failed, or the loop already failed (R12).
    pub async fn close_group(&mut self) -> Result<Option<()>, KrishivError> {
        self.enter()?;
        let outcome = self
            .close_open_group()
            .await
            .map(|end| (end != EpochOutcome::Cancelled).then_some(()));
        self.leave(outcome, Option::is_none).await
    }

    /// Waits for `sleep` (the driver's idle or interval wait) while the coordinator's events
    /// are read, so a `Cancel`, a `Stop` or a task's loss ends the wait (S4 §2): `Some(())` when
    /// `sleep` finished or a `Stop` was read ([`EpochBatchedLoop::stop_requested`]), `None` on
    /// `Cancel`.
    ///
    /// # Errors
    /// A task of this generation was lost, or the loop already failed (R12).
    pub async fn idle(&mut self, sleep: BoxFuture<'_, ()>) -> Result<Option<()>, KrishivError> {
        self.enter()?;
        let outcome = self.core.idle(sleep).await;
        self.leave(outcome, Option::is_none).await
    }

    /// R12: refuses a call after a failure or `Cancelled`, and marks the loop busy.
    fn enter(&mut self) -> Result<(), KrishivError> {
        if self.poisoned {
            return Err(internal(
                "the coordinator loop was called after it failed or was cancelled".to_owned(),
            ));
        }
        self.poisoned = true;
        Ok(())
    }

    /// R12: a failure drops the queued writes and lets the one in flight finish; `Cancelled`
    /// leaves the loop refusing calls.
    async fn leave<T>(
        &mut self,
        outcome: Result<T, KrishivError>,
        cancelled: impl Fn(&T) -> bool,
    ) -> Result<T, KrishivError> {
        match &outcome {
            Err(_) => {
                let _dropped = self.core.lane.fail();
                self.core.drain().await;
            }
            Ok(done) if cancelled(done) => {}
            Ok(_) => self.poisoned = false,
        }
        outcome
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
        self.enter()?;
        // R15: an ended task's unfinished splits have no owner now; the next epoch's split list
        // gives each to a live task from the previous end.
        self.core.orphaned.clear();
        // Splits the acks found are listed again with the next record (R2).
        self.core.found.clear();
        let outcome = self.epoch(batch_timestamp_us, operators).await;
        self.leave(outcome, |o| *o == EpochOutcome::Cancelled).await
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
            // Its checkpoint was released when it became durable (`epoch`), or by the run before a
            // restart: a group's close releases nothing.
            if self.core.tracker.tracks(epoch) {
                self.core.tracker.forget_through(epoch)?;
            }
        }
        Ok(EpochOutcome::Stopped)
    }

    /// Commits the open group, whose last epoch is `epoch`: the sinks, then the marker. `None`
    /// when the query was cancelled.
    async fn commit_group(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        self.open_in_group = 0;
        let io = self.core.io;
        let mut commit = GroupCommit::new(io, epoch, self.core.config.commit_retry);
        let outcome = self.core.race(Box::pin(commit.outcome())).await;
        // A commit in flight is not cut short by an event (R12): it is waited for.
        commit.finish().await;
        let Some(()) = outcome? else {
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
        // A restart's group (S0 §5.4 step 4) holds epochs this process did not run.
        if self.core.tracker.tracks(epoch) {
            self.core.tracker.committed(epoch)?;
        }
        self.core.source_committed(epoch).await
    }

    /// Gives every split of `ends` that no live task reads to one.
    fn assign_all(&mut self, ends: &Offsets) -> Result<(), KrishivError> {
        for split in ends.keys() {
            if self.core.assignment.owner(split).is_none() {
                let _task = self.core.assignment.assign(split.clone())?;
            }
        }
        Ok(())
    }

    /// The task that reads each split of `ends`.
    fn owners_of(&self, ends: &Offsets) -> BTreeMap<SourceSplit, TaskId> {
        let owner = |s: &SourceSplit| Some((s.clone(), self.core.assignment.owner(s)?));
        ends.keys().filter_map(owner).collect()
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
        let (mut record, written) = match self.replay.pop_front() {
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
        // An epoch up to `b_max` gets no manifest: its rows stay with the sink writers, which
        // prepare them at the next checkpoint barrier.
        let checkpoint = record.checkpoint && self.b_max.is_none_or(|b| epoch > b);
        self.core.tracker.open(epoch, checkpoint)?;
        // Before the record is written, which keeps who reads what; a replay repeats it.
        if written && let Some(replay) = &record.replay {
            for split in ends.keys() {
                let task = replay.owners.get(split).ok_or_else(|| {
                    internal(format!(
                        "epoch {} record has no task for split {split:?}",
                        epoch.0
                    ))
                })?;
                self.core.assignment.place(split, *task)?;
            }
        }
        self.assign_all(&ends)?;
        if !written {
            if let Some(replay) = &mut record.replay {
                replay.owners = self.owners_of(&ends);
            }
            // R1: the record, created once.
            let header = RecordHeader::new(self.core.config.start_slot, self.prev_epoch);
            let bytes = encode_record(&record, &header, self.core.config.writer)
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
        // R3: every live source task gets `StartEpoch`, its units in split order. A task that ended
        // during the write left its splits.
        self.assign_all(&ends)?;
        if let Some(replay) = &record.replay
            && replay.owners != self.owners_of(&ends)
        {
            return Err(internal(format!(
                "a source task ended while the record of epoch {} was written",
                epoch.0
            )));
        }
        let context = Arc::new(record.context);
        let io = self.core.io;
        let tasks: Vec<TaskId> = self.core.assignment.tasks().collect();
        let aligned = self.core.config.aligned_tasks.iter().copied();
        self.core
            .tracker
            .inject(epoch, tasks.iter().copied().chain(aligned))?;
        // The units of all tasks are planned together: a source may cut by the size of the epoch.
        let mut ranges = BTreeMap::new();
        for split in tasks
            .iter()
            .flat_map(|t| self.core.assignment.splits_of(*t))
        {
            // A split whose end did not move has nothing to read: a no-data epoch's tasks
            // get empty `units` (R3) whatever the source would cut from an empty range.
            if let (Some(from), Some(to)) = (starts.get(split), ends.get(split))
                && from != to
            {
                ranges.insert(split.clone(), (from.clone(), to.clone()));
            }
        }
        let mut planned: BTreeMap<SourceSplit, Vec<ReadUnit>> = BTreeMap::new();
        let read = raced!(
            self.core,
            io.read_epoch_units(&ranges),
            Ok(EpochOutcome::Cancelled)
        );
        for (split, unit) in read {
            planned.entry(split).or_default().push(unit);
        }
        for task in &tasks {
            let mut units = Vec::new();
            for split in self.core.assignment.splits_of(*task) {
                for unit in planned.remove(split).unwrap_or_default() {
                    units.push((split.clone(), unit));
                }
            }
            let start = SourceControl::StartEpoch {
                context: Arc::clone(&context),
                units,
                kind: if checkpoint {
                    BarrierKind::Checkpoint
                } else {
                    BarrierKind::EpochOnly
                },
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
        let mut rows = EpochRows::default();
        for ack in self.core.tracker.acks(epoch) {
            rows.rows_in += ack.rows_in;
            rows.rows_out += ack.rows_out;
        }
        self.last_rows = rows;
        self.core.note_ended(epoch);
        for split in &self.core.ended_splits {
            self.core.assignment.retire(split);
        }
        self.last_eviction_us = view.for_eviction_us;
        self.core.note_ends(epoch, ends.clone(), checkpoint);
        self.previous_end = Some(ends);
        if !checkpoint {
            // Finished at `Aligned`.
            self.core.tracker.forget_through(epoch)?;
            self.advance(epoch)?;
            return Ok(EpochOutcome::Ran(epoch));
        }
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
        self.core
            .push_manifest(epoch, self.watermarks.manifest_values())?;
        let Some(()) = self.core.wait_write(epoch, WriteKind::Manifest).await? else {
            return Ok(EpochOutcome::Cancelled);
        };
        self.core.tracker.durable(epoch)?;
        self.core.prune_handovers(epoch);
        // `Committed` when the group closes.
        self.open_in_group += 1;
        self.last_durable = Some(epoch);
        if self.is_recovering() || self.open_in_group >= self.core.config.commit_every.max(1) {
            if self.commit_group(epoch).await?.is_none() {
                return Ok(EpochOutcome::Cancelled);
            }
            self.b_max = None;
        }
        let released = self.core.release(epoch).await?;
        if self.core.tracker.phase(epoch) == Some(EpochPhase::Committed) {
            // Every epoch up to `epoch` is committed: their acks are no longer kept.
            self.core.tracker.forget_through(epoch)?;
        }
        self.advance(epoch)?;
        if released.is_none() {
            return Ok(EpochOutcome::Cancelled);
        }
        Ok(EpochOutcome::Ran(epoch))
    }

    /// Moves on from the finished `epoch`: to the next stored record, else to the next new epoch.
    fn advance(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        let after = epoch
            .next()
            .ok_or_else(|| internal("the epoch id ran out".to_owned()))?;
        self.prev_epoch = Some(epoch);
        self.next = match self.replay.front() {
            Some(record) => record.context.epoch,
            None => self.first_new.map_or(after, |first| first.max(after)),
        };
        Ok(())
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
        let limit = self.core.config.limit.clone();
        // R2: list, resolve each new split's start once.
        let mut listed = Vec::new();
        for source in &sources {
            listed.extend(raced!(self.core, io.splits(source.id), CANCELLED));
        }
        // AvailableNow: a split found after the run's start is not read in this run (S4 §3.2).
        if let CutBound::UpTo { targets, .. } = &self.bound {
            listed.retain(|s| targets.contains_key(s));
        }
        let mut new_starts = Offsets::new();
        let at_start = self.previous_end.is_none();
        for split in first_seen(&self.resolved, &self.core.ended_splits, listed) {
            let start = match self.pending_starts.remove(&split) {
                Some(start) => start,
                None => raced!(self.core, io.initial_offset(&split, at_start), CANCELLED),
            };
            new_starts.insert(split, start);
        }
        let previous_end = self.previous_end.clone().unwrap_or_default();
        let mut all_starts = self.resolved.clone();
        all_starts.extend(new_starts.iter().map(|(s, o)| (s.clone(), o.clone())));
        let starts = read_starts(&previous_end, &all_starts, &self.core.ended_splits);
        // The cut, per source.
        let mut ends = Offsets::new();
        for source in &sources {
            let from: Offsets = starts
                .iter()
                .filter(|(s, _)| s.source == source.id)
                .map(|(s, o)| (s.clone(), o.clone()))
                .collect();
            let cut = raced!(
                self.core,
                Box::pin(source_cut(io, &self.bound, &limit, source.id, &from)),
                CANCELLED
            );
            self.core
                .source_loss
                .record(epoch, &io.take_gaps(source.id));
            // Data time: what the source had when it was asked, and when that was. Only the source
            // knows its head: its own options can end a cut early, whatever limit it was given.
            let (head, at_us) = match &self.bound {
                CutBound::All | CutBound::Limit => {
                    (io.head(source.id, &cut), Some(batch_timestamp_us))
                }
                CutBound::UpTo { wrapped, .. } if wrapped.contains(&source.id) => (
                    self.wrapped_heads.get(&source.id).cloned().flatten(),
                    self.targets_at_us,
                ),
                CutBound::UpTo { .. } => (io.head(source.id, &cut), self.targets_at_us),
            };
            if let Some(at_us) = at_us {
                self.core.observe_head(source.id, head, at_us);
            }
            ends.extend(cut);
        }
        // R9 / R8.
        let first_epoch = self.previous_end.is_none() && epoch == EpochId::FIRST;
        let data = has_new_data(first_epoch, &new_starts, &starts, &ends);
        let input_watermark_us = self.watermarks.global_us();
        let own = self.no_data_epochs.iter().map(|&policy| OperatorNoData {
            policy,
            input_watermark_us,
        });
        let operators: Vec<OperatorNoData> = own.chain(operators.iter().copied()).collect();
        let wanted_no_data = !data && self.no_data.wants(&operators, self.last_eviction_us);
        // A run that fell back needs a checkpoint above the skipped ones, also with no new data.
        if !data && !wanted_no_data && !self.is_recovering() {
            return Ok(Err(EpochOutcome::NoData));
        }
        Ok(Ok(EpochRecord {
            profile: self.profile,
            context: EpochContext {
                epoch,
                batch_timestamp_us,
                watermark: self.watermarks.next_record_view(),
            },
            sources: self.core.config.sources.clone(),
            end_offsets: Some(ends),
            start_offsets: new_starts,
            static_versions: BTreeMap::new(),
            checkpoint: true,
            conf: self.core.config.conf.clone(),
            replay: self.core.config.new_record_replay(),
        }))
    }
}

/// One source's cut from `from` under the run's [`CutBound`].
async fn source_cut(
    io: &dyn CoordinatorIo,
    bound: &CutBound,
    limit: &ReadLimit,
    source: SourceId,
    from: &Offsets,
) -> Result<Offsets, KrishivError> {
    match bound {
        CutBound::Limit => io.latest_offset(source, from, limit).await,
        CutBound::All => io.latest_offset(source, from, &ReadLimit::All).await,
        CutBound::UpTo { targets, wrapped } => {
            let until: Offsets = targets
                .iter()
                .filter(|(s, _)| s.source == source)
                .map(|(s, o)| (s.clone(), o.clone()))
                .collect();
            if wrapped.contains(&source) {
                // Spark's wrapper: the fixed target, whatever the limit.
                return Ok(from
                    .iter()
                    .map(|(s, o)| (s.clone(), until.get(s).unwrap_or(o).clone()))
                    .collect());
            }
            let mut ends = io.latest_offset_until(source, from, limit, &until).await?;
            // A split the targets lack does not move, whatever the source answered.
            for (split, start) in from {
                if !until.contains_key(split) {
                    ends.insert(split.clone(), start.clone());
                }
            }
            Ok(ends)
        }
    }
}
#[cfg(test)]
mod tests;
