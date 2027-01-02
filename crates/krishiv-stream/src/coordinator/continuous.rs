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
//!   record behind it and so, by R10, the next barrier. A checkpoint barrier that would start a
//!   new commit group waits while `maxInFlightCheckpoints` groups wait behind the committing one.
//!
//! The first failure (a create not ours, a lost task, a sink commit's error) stops the lane: the
//! write in flight and a sink commit in flight finish first, then the error is returned and every
//! later call is refused. A `Cancel` does the same and returns [`EpochOutcome::Cancelled`].
//!
//! A `Stop` requests no later barrier: the epochs in flight finish, the open commit group is
//! closed at its newest durable checkpoint and committed, then the loop returns
//! [`EpochOutcome::Stopped`].
//!
//! The driver may follow the epochs with [`EpochHooks`]: it is asked before each epoch and told when
//! one starts and when it is over. A refused epoch ends the run as a `Stop` does, with the refusal as
//! its error. The tasks are told to read no more ([`SourceControl::Halt`]), since no epoch would hold
//! a further row; the rows read between the last barrier and that message are left to the next start,
//! so a sink that takes rows as they come gets those again (at least once).
//!
//! The continuous profile has no `foreachBatch` (Spark refuses it with a continuous trigger at
//! analysis): a query that reaches this loop with a hook is a planner bug, `INTERNAL_ERROR`.
//!
//! Checkpoint kinds follow the count of ticks times the interval, so a replay of the same events
//! picks the same kinds. A record's `batch_timestamp_us` is the start's timestamp plus the time that
//! passed on the run's clock since, never less than the epoch's before it: ticks leave out the time
//! the loop spends listing splits or waiting for a write, and a row on time would then look as if
//! it came from the future.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_types::stream::{EpochContext, EpochId, EpochRecord, SourceId, SourceSplit, TaskId};

use super::cadence::{BarrierKinds, Cadence, CommitGroups};
use super::commit_retry::GroupCommit;
use super::cut::barrier_positions;
use super::data_time::DataTime;
use super::epoch::EpochPhase;
use super::io::{CoordinatorEvent, CoordinatorIo, Offsets};
use super::loop_core::{Generation, LoopCore, internal, raced};
use super::retention::{DEFAULT_MIN_EPOCHS_TO_RETAIN, Retention};
use super::run::{CloseOutcome, EpochOutcome, EpochRows, LoopConfig, Resume};
use super::source_commit::SourceCommits;
use super::store::CheckpointStore;
use super::watermark::{TaskAck, WatermarkTracker};
use super::write::{Write, WriteDone, WriteKind};
use crate::data_loss::LossTally;
use crate::late_rows::LateRowsTally;
use crate::marker::{encode_marker, marker_path};
use crate::record::{EpochCut, RecordHeader, cut_path, encode_record, record_path};
use crate::source::{ReadLimit, ReadUnit};
use crate::tally::RowTally;
use crate::task::{AckKind, SourceControl};
use krishiv_types::stream::SourceOffset;

/// What [`ContinuousLoop::start`] hands the driver: e0's context and each live source task's
/// units, open-ended (read until a barrier, R3 continuous).
#[derive(Debug, Clone)]
pub struct ContinuousStart {
    /// Epoch e0's context, from its record; each task emits `EpochStart` with it.
    pub context: Arc<EpochContext>,
    /// Per task, its units in split order.
    pub units: BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>>,
    /// Per task, the splits it takes on that have no rows in e0, a replayed epoch: see
    /// [`SourceControl::BarrierRequest`]'s `empty`.
    pub empty: BTreeMap<TaskId, Vec<SourceSplit>>,
}

/// What a driver does around the epochs of a [`ContinuousLoop`]. The calls come from the loop's own
/// thread, so those that are not a future must return at once.
pub trait EpochHooks: Send + Sync {
    /// Asked before the first epoch and before each barrier that starts another one; an error ends
    /// the run, once the epochs whose barrier was sent are committed. A cancel does not wait for
    /// the answer.
    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>>;

    /// `epoch` starts: its tasks read from here on, or at once for a replayed one. Rows that are in
    /// the source now are read by this epoch at the latest.
    fn begun(&self, epoch: EpochId);

    /// `epoch` is over, with the rows its tasks read and wrote: it is committed, or what ends it
    /// without a commit of its own (a checkpoint inside an open commit group is durable, an epoch
    /// without a checkpoint is aligned). `checkpoint` tells which. Told once per epoch this loop
    /// ran.
    fn ended(&self, epoch: EpochId, rows: EpochRows, checkpoint: bool);

    /// The number of the newest call that waits until all data that was in the sources when it was
    /// made is processed; the calls are numbered from 1. `0`: none was made.
    fn wanted(&self) -> u64 {
        0
    }

    /// What was in the sources when the call `call` ([`EpochHooks::wanted`]) and every one before
    /// it were made is read and committed.
    fn processed(&self, _call: u64) {}

    /// The run ends with a refusal, and the epochs before it could not be finished for `failure`.
    fn unfinished(&self, failure: &KrishivError);
}

/// What a call of [`EpochHooks::wanted`] waits for.
struct Goal {
    call: u64,
    /// The sources' latest offsets, asked after the call was made.
    offsets: Offsets,
    /// The splits whose log was cut back below their position when the offsets were asked
    /// ([`CoordinatorIo::cut_back`]): these are not reached, whatever the numbers say.
    cut_back: BTreeMap<SourceSplit, CutBack>,
    /// The newest aligned epoch when the positions reached `offsets`: once the rows up to it are
    /// committed, the call is answered.
    met: Option<EpochId>,
}

/// A split whose log was cut back below its position, which is a place in the old log and says
/// nothing about the rows of the new one. It is over when the reader went back (it reported the
/// gap, or its position is lower), or when it asked the new log and found nothing wrong.
struct CutBack {
    /// The newest position. A higher one may still come from the old log: an older barrier's.
    at: SourceOffset,
    /// The log had grown to the position again when the offsets were asked once more, its new rows
    /// perhaps unread: the reader may notice the cut with its next answer, or never.
    refilled: Option<Refilled>,
}

/// Waits for an answer that a reader asked for after the log had grown again.
struct Refilled {
    /// The newest epoch whose barrier may have been sent by then.
    asked: Option<EpochId>,
    /// The reader's [`requests`](crate::SplitReader::requests) at the first cut after that.
    requests: Option<u64>,
}

impl CutBack {
    /// Takes the split's position `at` in the cut of `epoch`, and the least and the most requests
    /// its readers had sent; whether the split still waits.
    fn waits(
        &mut self,
        epoch: EpochId,
        at: &SourceOffset,
        sent: Option<(u64, u64)>,
        lower: bool,
    ) -> bool {
        if lower {
            return false;
        }
        self.at = at.clone();
        let (Some(refilled), Some((least, most))) = (&mut self.refilled, sent) else {
            return true;
        };
        if refilled.asked >= Some(epoch) {
            return true;
        }
        match refilled.requests {
            // One request may have been under way at that cut; the one after it was sent later,
            // and is answered once another one is sent.
            Some(before) if least >= before.saturating_add(2) => return false,
            // Fewer: a new reader, or the request under way failed.
            Some(before) if most >= before => {}
            _ => refilled.requests = Some(most),
        }
        true
    }
}

/// What one turn of the loop's `select` yielded.
#[expect(
    clippy::large_enum_variant,
    reason = "one short-lived value per turn of the loop, matched at once and never stored"
)]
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
    /// `maxInFlightCheckpoints`: also the commit groups that may wait behind the committing one.
    max_in_flight_checkpoints: u32,
    /// Closed groups whose commit marker has not landed.
    uncommitted: usize,
    /// The newest durable checkpoint epoch.
    last_durable: Option<EpochId>,
    watermarks: WatermarkTracker,
    /// The loop's time: ticks times `interval`.
    elapsed: Duration,
    start_timestamp_us: i64,
    /// The run's clock when `start_timestamp_us` was read.
    started_at: Option<Instant>,
    /// The timestamp of the last epoch opened or replayed here.
    last_timestamp_us: i64,
    /// The next epoch to open.
    next: EpochId,
    /// The epoch the next record follows (its `prev_epoch`): the last one opened or replayed here,
    /// at first the restored one.
    prev_epoch: Option<EpochId>,
    /// The newest open epoch's context, sent in the request of the epoch before it (R10).
    contexts: BTreeMap<EpochId, Arc<EpochContext>>,
    /// Open epochs whose record landed (R10).
    landed: BTreeSet<EpochId>,
    /// Injected epochs not yet aligned, oldest first.
    injected: VecDeque<EpochId>,
    /// The oldest epoch not forgotten.
    oldest: EpochId,
    /// A planned replay's epochs: its stored records and the first new epoch
    /// ([`Resume::first_new`]). Epochs between them do not exist. Empty without a plan.
    chain: BTreeSet<EpochId>,
    /// [`Resume::b_max`]: no epoch up to it is a checkpoint again.
    b_max: Option<EpochId>,
    /// The first checkpoint epoch above `b_max`, once open: its manifest closes the commit group.
    first_checkpoint: Option<EpochId>,
    /// [`Resume::starts`].
    starts: Offsets,
    /// [`Resume::recorded`].
    recorded: bool,
    /// Per open epoch, the units of the splits its record starts, per task: sent with the
    /// request that opens the epoch (R2).
    assigning: BTreeMap<EpochId, BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>>>,
    /// Per replayed epoch, the splits without rows in it, per task: sent as `assigning` is.
    empty: BTreeMap<EpochId, BTreeMap<TaskId, Vec<SourceSplit>>>,
    /// Per split, its newest known position: its start, then each cut (R10).
    positions: Offsets,
    /// Splits of an ended task that had not ended, with where the next owner reads from (R15):
    /// given out with the next record opened, as found splits are.
    moved: Offsets,
    /// A barrier is due and waits at an R11 bound.
    due: bool,
    /// [`ContinuousLoop::held_ticks`].
    held_ticks: u64,
    timer: Option<BoxFuture<'a, ()>>,
    /// Durable epochs that closed a commit group, waiting for the sink commit in flight.
    to_commit: VecDeque<EpochId>,
    committing: Option<GroupCommit<'a>>,
    /// After [`ContinuousLoop::resume`]: the stored records not yet opened, reused as they are,
    /// never created again (R1, R13).
    stored: BTreeMap<EpochId, EpochRecord>,
    /// After [`ContinuousLoop::resume`]: the stored cuts past the durable epoch (R10 replay).
    cuts: BTreeMap<EpochId, EpochCut>,
    /// The newest epoch replayed to its cut; its request and those before it wait for their
    /// units to end (`at_units_end`), and are sent without waiting for the timer.
    replay_through: Option<EpochId>,
    /// The stored cuts of the replayed epochs not yet aligned: a split whose range in the replay
    /// is empty has no read unit, so no task reports its position or its end.
    replayed: BTreeMap<EpochId, EpochCut>,
    /// Replayed epochs whose cut is stored: not created again at their alignment (R13: a new
    /// process's writer id would make the same cut another writer's file).
    stored_cuts: BTreeSet<EpochId>,
    /// After [`ContinuousLoop::resume`]: the durable epoch whose commit group is still open.
    restored_group: Option<EpochId>,
    hooks: Option<&'a dyn EpochHooks>,
    /// The rows of each aligned epoch the hooks were not told of yet.
    rows: BTreeMap<EpochId, EpochRows>,
    /// The aligned epochs that read rows and are not committed.
    with_rows: BTreeSet<EpochId>,
    /// The newest epoch aligned by this loop.
    aligned: Option<EpochId>,
    /// What the calls not answered yet wait for.
    goal: Option<Goal>,
    /// An epoch without rows did not reach `goal`: its offsets are asked again. Opaque offsets only
    /// compare as equal, and a position may have passed such a goal between two cuts; a log cut
    /// back may end below it.
    goal_stale: bool,
    /// The newest call answered ([`EpochHooks::processed`]).
    answered: u64,
    /// The newest epoch whose barrier the hooks allowed.
    asked: Option<EpochId>,
    /// The hooks refused the next epoch: the run stops, then ends with this.
    refused: Option<KrishivError>,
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
            max_in_flight_checkpoints: cadence.max_in_flight_checkpoints,
            uncommitted: 0,
            last_durable: None,
            watermarks,
            elapsed: Duration::ZERO,
            start_timestamp_us: 0,
            started_at: None,
            last_timestamp_us: i64::MIN,
            next: first,
            prev_epoch: None,
            contexts: BTreeMap::new(),
            landed: BTreeSet::new(),
            injected: VecDeque::new(),
            oldest: first,
            chain: BTreeSet::new(),
            b_max: None,
            first_checkpoint: None,
            starts: Offsets::new(),
            recorded: false,
            assigning: BTreeMap::new(),
            empty: BTreeMap::new(),
            positions: Offsets::new(),
            moved: Offsets::new(),
            due: false,
            held_ticks: 0,
            timer: None,
            to_commit: VecDeque::new(),
            committing: None,
            stored: BTreeMap::new(),
            cuts: BTreeMap::new(),
            replay_through: None,
            replayed: BTreeMap::new(),
            stored_cuts: BTreeSet::new(),
            restored_group: None,
            hooks: None,
            rows: BTreeMap::new(),
            with_rows: BTreeSet::new(),
            aligned: None,
            goal: None,
            goal_stale: false,
            answered: 0,
            asked: None,
            refused: None,
            started: false,
            poisoned: false,
        }
    }

    /// Resumes after a failure (a retry in place or a new process), from what is stored (R10
    /// replay, T7). With durable epoch d (none: before e0) and newest cut c, epochs d+1..=c are
    /// replayed: each reads bounded units from the previous cut (cut d: the `restored` positions
    /// [`ContinuousLoop::start`] gets) to its own, and its barrier request is sent at once,
    /// held by each task until its units ended (`at_units_end`). Epoch c+1 reads open-ended from
    /// cut c, and the timer starts there. The stored records from d+1 on are reused with their
    /// kinds, contexts and starts, never created again; a split first assigned in a replayed
    /// epoch starts at its record's start; a split ended in a cut gets no later unit. With no cut
    /// past d nothing is replayed.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when two stored records or cuts share an epoch, the cuts past d are not
    /// d+1..=c without a gap, or a record of d+1..=c+1 is missing.
    pub fn resume(mut self, resume: Resume) -> Result<Self, KrishivError> {
        resume.check_plan()?;
        let mut next = match resume.durable {
            Some(durable) => durable
                .next()
                .ok_or_else(|| internal("the epoch id ran out".to_owned()))?,
            None => EpochId::FIRST,
        };
        for record in resume.records {
            let epoch = record.context.epoch;
            if epoch >= next && self.stored.insert(epoch, record).is_some() {
                return Err(internal(format!("two stored records of epoch {}", epoch.0)));
            }
        }
        for cut in resume.cuts {
            let epoch = cut.epoch;
            if epoch >= next && self.cuts.insert(epoch, cut).is_some() {
                return Err(internal(format!("two stored cuts of epoch {}", epoch.0)));
            }
        }
        if let Some(first_new) = resume.first_new {
            if let Some(stray) = self.cuts.keys().find(|e| !self.stored.contains_key(e)) {
                return Err(internal(format!(
                    "the cut of epoch {} has no record in the planned replay",
                    stray.0
                )));
            }
            self.chain = self.stored.keys().copied().chain([first_new]).collect();
            for epoch in &self.chain {
                self.core.tracker.allow_gap(*epoch);
            }
            next = self.chain.first().copied().unwrap_or(first_new);
        }
        self.b_max = resume.b_max;
        // After a fall-back the group stays open until the first checkpoint above `b_max`.
        self.restored_group = (resume.durable)
            .filter(|d| resume.b_max.is_none() && resume.committed.is_none_or(|c| c < *d));
        // After a fall-back the restored epochs may have rows that are not committed.
        self.with_rows
            .extend(resume.durable.filter(|_| resume.b_max.is_some()));
        self.starts = resume.starts;
        self.recorded = resume.recorded;
        let newest_cut = self.cuts.keys().next_back().copied();
        if let Some(c) = newest_cut {
            let mut epoch = next;
            loop {
                if epoch <= c && !self.cuts.contains_key(&epoch) {
                    return Err(internal(format!(
                        "the cut of epoch {} is missing before the cut of epoch {}",
                        epoch.0, c.0
                    )));
                }
                let is_new = epoch > c && resume.first_new == Some(epoch);
                if !self.stored.contains_key(&epoch) && !is_new {
                    return Err(internal(format!(
                        "the stored record of the replayed epoch {} is missing",
                        epoch.0
                    )));
                }
                if epoch > c {
                    break;
                }
                epoch = self.following(epoch)?;
            }
        }
        self.replay_through = newest_cut;
        self.stored_cuts = self.cuts.keys().copied().collect();
        self.core.late_rows = LateRowsTally::restored(resume.late_rows);
        self.core.future_rows = RowTally::restored(resume.future_rows);
        self.core.bad_records = RowTally::restored_total(resume.bad_records);
        self.core.source_loss = LossTally::restored(resume.source_loss);
        self.core.data_time = DataTime::new(
            self.core.config.sources.iter().map(|s| s.id),
            resume.data_time_us,
        );
        self.core.ended_splits = resume.ended_splits;
        self.core.source_commits =
            SourceCommits::resume(resume.durable, resume.committed, resume.manifests);
        self.next = next;
        self.prev_epoch = resume.durable;
        self.oldest = next;
        Ok(self)
    }

    /// The epoch after `epoch`: the next one of a planned replay, else the next number.
    fn following(&self, epoch: EpochId) -> Result<EpochId, KrishivError> {
        let after = epoch
            .next()
            .ok_or_else(|| internal("the epoch id ran out".to_owned()))?;
        Ok(self.chain.range(after..).next().copied().unwrap_or(after))
    }

    /// Whether the run fell back and has not opened a checkpoint epoch above `b_max` yet.
    fn needs_checkpoint(&self) -> bool {
        self.b_max.is_some() && self.first_checkpoint.is_none()
    }

    /// The run's manifest retention (R16 (b)); see [`super::run::EpochBatchedLoop::with_retention`].
    #[must_use]
    pub fn with_retention(mut self, retention: Retention) -> Self {
        self.core.set_retention(retention);
        self
    }

    /// The driver's hooks around each epoch; none without this call.
    #[must_use]
    pub fn with_hooks(mut self, hooks: &'a dyn EpochHooks) -> Self {
        self.hooks = Some(hooks);
        self
    }

    /// The run's manifest retention (R16 (b)).
    #[must_use]
    pub fn retention(&self) -> &Retention {
        &self.core.retention
    }

    /// Timer ticks that started no epoch: the barrier of an earlier tick still waited, at the
    /// bound on checkpoints in flight, on barriers without all acks, or on commits (R11). The
    /// epoch that is open then grows instead. Ticks during a replay are not counted.
    #[must_use]
    pub fn held_ticks(&self) -> u64 {
        self.held_ticks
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

    /// Commits the group that the restored manifest left open (S0 §5.4 step 4), if there is one:
    /// called after [`ContinuousLoop::resume`] and before [`ContinuousLoop::start`], so that no new
    /// epoch runs before it. `None` on `Cancel`.
    ///
    /// # Errors
    /// The sink commit's or the marker write's failure, or a call after the start.
    pub async fn commit_restored(&mut self) -> Result<Option<()>, KrishivError> {
        if self.started || self.poisoned {
            return Err(internal(
                "the restored commit group was committed after the start of the loop".to_owned(),
            ));
        }
        let Some(epoch) = self.restored_group.take() else {
            return Ok(Some(()));
        };
        self.poisoned = true;
        let outcome = self.commit_group(epoch).await;
        if let Ok(Some(())) = outcome {
            self.poisoned = false;
        } else {
            let _dropped = self.core.lane.fail();
            self.core.drain().await;
        }
        outcome
    }

    /// The commit of [`ContinuousLoop::commit_restored`]: the sinks, then the marker.
    async fn commit_group(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        let mut commit = GroupCommit::new(self.core.io, epoch, self.core.config.commit_retry);
        let outcome = self.core.race(Box::pin(commit.outcome())).await;
        // A commit in flight is not cut short by an event (R12): it is waited for.
        commit.finish().await;
        if outcome?.is_none() {
            return Ok(None);
        }
        self.push_marker(epoch)?;
        if (self.core.wait_write(epoch, WriteKind::Commit).await?).is_none() {
            return Ok(None);
        }
        self.core.source_committed(epoch).await
    }

    /// Queues `commits/<epoch>`, once every sink returned (S0 §5.3 step 4).
    fn push_marker(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        let bytes = encode_marker(epoch, self.core.config.writer)
            .map_err(|e| internal(format!("epoch {} commit marker: {e}", epoch.0)))?;
        self.core.lane.push(Write {
            epoch,
            kind: WriteKind::Commit,
            path: marker_path(epoch),
            bytes,
        })
    }

    /// Asks the hooks whether another epoch may run: `Ok(None)` on `Cancel`, else their answer.
    async fn ask(&mut self) -> Result<Option<Result<(), KrishivError>>, KrishivError> {
        let Some(hooks) = self.hooks else {
            return Ok(Some(Ok(())));
        };
        let asked = Box::pin(async move { Ok(hooks.before_epoch().await) });
        self.core.race(asked).await
    }

    /// Tells the hooks that `epoch` starts.
    fn begun(&self, epoch: EpochId) {
        if let Some(hooks) = self.hooks {
            hooks.begun(epoch);
        }
    }

    /// Tells the hooks that `epoch` is over, once.
    fn ended(&mut self, epoch: EpochId, checkpoint: bool) {
        if let (Some(hooks), Some(rows)) = (self.hooks, self.rows.remove(&epoch)) {
            hooks.ended(epoch, rows, checkpoint);
        }
    }

    /// Whether `split` has an owner or a start: it is not one to open from its initial offset.
    fn knows(&self, split: &SourceSplit) -> bool {
        self.positions.contains_key(split)
            || self.core.ended_splits.contains(split)
            || self.moved.contains_key(split)
            || self.core.assignment.owner(split).is_some()
            || (self.stored.values()).any(|r| r.start_offsets.contains_key(split))
    }

    /// Where `source`'s splits stand: each one's newest position, and for a split that has none
    /// yet where its first reader will start. The source is listed, so a split added while the
    /// query runs is in the answer before a record starts it. `None` on `Cancel`.
    async fn standing(&mut self, source: SourceId) -> Result<Option<Offsets>, KrishivError> {
        let io = self.core.io;
        let mut at: Offsets = (self.positions.iter())
            .filter(|(split, _)| split.source == source)
            .map(|(split, at)| (split.clone(), at.clone()))
            .collect();
        let mut listed = raced!(self.core, io.splits_now(source), Ok(None));
        let found = self.core.found.iter().filter(|s| s.source == source);
        listed.extend(found.cloned());
        for split in listed {
            if at.contains_key(&split) || self.core.ended_splits.contains(&split) {
                continue;
            }
            let start = if self.knows(&split) {
                let stored =
                    || (self.stored.values()).find_map(|r| r.start_offsets.get(&split).cloned());
                self.moved.get(&split).cloned().or_else(stored)
            } else if let Some(start) = self.starts.get(&split) {
                Some(start.clone())
            } else {
                let initial = io.initial_offset(&split, false);
                Some(raced!(self.core, initial, Ok(None)))
            };
            if let Some(start) = start {
                let _new = at.insert(split, start);
            }
        }
        Ok(Some(at))
    }

    /// Asks the sources for their latest offsets when a call waits for them, and only then. An
    /// epoch without rows says nothing by itself: it may be a replayed one, or its barrier came
    /// before a slow fetch. A split cut back before stays so ([`CutBack`]).
    async fn take_goal(&mut self) -> Result<(), KrishivError> {
        let Some(hooks) = self.hooks else {
            return Ok(());
        };
        let call = hooks.wanted();
        if self.core.stopping
            || self.core.cancelled
            || call <= self.answered
            || (self.goal.is_some() && !self.goal_stale)
            || self.goal.as_ref().is_some_and(|goal| goal.met.is_some())
        {
            return Ok(());
        }
        let io = self.core.io;
        let mut offsets = Offsets::new();
        // What this round finds: the goal keeps its own if the round is given up below.
        let mut cut = BTreeMap::new();
        for source in self.core.config.sources.clone() {
            let Some(at) = self.standing(source.id).await? else {
                return Ok(());
            };
            let latest = io.latest_offset(source.id, &at, &ReadLimit::All);
            for (split, latest) in raced!(self.core, latest, Ok(())) {
                if let Some(at) = at.get(&split) {
                    let is_cut = io.cut_back(&split, at, &latest);
                    let _new = cut.insert(split.clone(), is_cut.then(|| at.clone()));
                }
                let _old = offsets.insert(split, latest);
            }
        }
        let mut cut_back = (self.goal.take()).map_or_else(BTreeMap::new, |goal| goal.cut_back);
        for (split, at) in cut {
            if let Some(at) = at {
                let _old = cut_back.insert(split, CutBack { at, refilled: None });
            } else if let Some(entry) = cut_back.get_mut(&split) {
                let _since = entry.refilled.get_or_insert(Refilled {
                    asked: self.asked,
                    requests: None,
                });
            }
        }
        self.goal_stale = false;
        self.goal = Some(Goal {
            call,
            offsets,
            cut_back,
            met: None,
        });
        self.settle_goal();
        Ok(())
    }

    /// Answers the calls that wait, once the aligned positions reached their goal and the rows up
    /// to there are committed.
    fn settle_goal(&mut self) {
        let (Some(hooks), Some(goal), Some(aligned)) = (self.hooks, &mut self.goal, self.aligned)
        else {
            return;
        };
        if goal.met.is_none() {
            let core = &self.core;
            let positions = &self.positions;
            let reached = goal.offsets.iter().all(|(split, latest)| {
                core.ended_splits.contains(split)
                    || (!goal.cut_back.contains_key(split)
                        && (positions.get(split))
                            .is_some_and(|at| core.io.reached(split, at, latest)))
            });
            if !reached {
                return;
            }
            goal.met = Some(aligned);
        }
        let met = goal.met;
        if self.with_rows.first().is_none_or(|e| Some(*e) > met) {
            let call = goal.call;
            self.goal = None;
            self.answered = call;
            hooks.processed(call);
        }
    }

    /// Creates e0's record and returns what the driver launches the source tasks with; `None` on
    /// `Cancel`. `restored` holds each split's position from the restored manifest (empty for a
    /// new query); a split not in it starts at its initial offset, resolved once into the record
    /// (R2). `start_timestamp_us` is e0's `current_timestamp()`.
    ///
    /// # Errors
    /// A `foreachBatch` hook (`INTERNAL_ERROR`), the refusal of [`EpochHooks::before_epoch`], a
    /// source's or a write's failure, a lost task of the previous generation during the close wait,
    /// or a second call.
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
        self.started_at = Some(io.now());
        match self.ask().await? {
            Some(allowed) => allowed?,
            None => return Ok(None),
        }
        // R16 (a): no epoch of this generation runs before the previous one's tasks closed.
        let Some(all) = self.core.close_wait(Generation::Previous, true).await? else {
            return Ok(None);
        };
        self.core.close.all_closed = Some(all);
        if self.core.repeat_source_committed().await?.is_none() {
            return Ok(None);
        }
        // R2: every split's start, a new one resolved once into the first record created; a
        // stored record's starts are known (no start asked again).
        let mut listed = Vec::new();
        for source in self.core.config.sources.clone() {
            listed.extend(raced!(self.core, io.splits(source.id), Ok(None)));
        }
        let first = self.next;
        let mut stored_starts: BTreeMap<SourceSplit, (EpochId, SourceOffset)> = BTreeMap::new();
        for (epoch, record) in &self.stored {
            for (split, at) in &record.start_offsets {
                let _first_seen = stored_starts
                    .entry(split.clone())
                    .or_insert_with(|| (*epoch, at.clone()));
            }
        }
        // Each live split's position at the end of the epoch before the one being planned.
        let mut at = Offsets::new();
        let mut new_starts = Offsets::new();
        // Only a query without a checkpoint, a record or a planned start is at its start: a manifest
        // or a skipped record may name no split at all, and a split found after it starts at the
        // earliest offset.
        let fresh = self.prev_epoch.is_none()
            && restored.is_empty()
            && self.stored.is_empty()
            && self.starts.is_empty()
            && !self.recorded;
        let gone = self.lost_splits(restored, &stored_starts, &listed);
        for source in self.core.config.sources.clone() {
            let lost: Offsets = (gone.iter())
                .filter(|(split, _)| split.source == source.id)
                .map(|(split, at)| (split.clone(), at.clone()))
                .collect();
            if !lost.is_empty() {
                raced!(self.core, io.splits_lost(source.id, &lost), Ok(None));
            }
        }
        // The source goes on without them: no later cut or manifest names them, so one that comes
        // back is a new split.
        stored_starts.retain(|split, _| !gone.contains_key(split));
        self.starts.retain(|split, _| !gone.contains_key(split));
        for record in self.stored.values_mut() {
            record
                .start_offsets
                .retain(|split, _| !gone.contains_key(split));
        }
        for cut in self.cuts.values_mut() {
            cut.positions.retain(|split, _| !gone.contains_key(split));
        }
        for split in listed {
            if self.core.ended_splits.contains(&split) || stored_starts.contains_key(&split) {
                continue;
            }
            if let Some(position) = restored.get(&split) {
                let _old = at.insert(split, position.clone());
            } else if self.stored.contains_key(&first) {
                // First's record is stored and cannot take it: the next record opened does.
                let _new = self.core.found.insert(split);
            } else {
                let start = match self.starts.get(&split) {
                    Some(start) => start.clone(),
                    None => raced!(self.core, io.initial_offset(&split, fresh), Ok(None)),
                };
                let _new = new_starts.insert(split, start);
            }
        }
        // R10 replay: first..=c each read to their cut; c+1 (or `first`) reads open-ended.
        let live = match self.replay_through {
            Some(c) => self.following(c)?,
            None => first,
        };
        let mut start = None;
        let mut epoch = first;
        loop {
            let created = !self.stored.contains_key(&epoch);
            let context = match self.stored.remove(&epoch) {
                Some(record) => self.reuse(record)?,
                None => {
                    at.extend(new_starts.clone());
                    self.open(epoch, std::mem::take(&mut new_starts))?
                }
            };
            for (split, (from, start)) in &stored_starts {
                if *from == epoch {
                    let _first = at.entry(split.clone()).or_insert_with(|| start.clone());
                }
            }
            self.positions.extend(at.clone());
            let mut units: BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>> = BTreeMap::new();
            let mut empty: BTreeMap<TaskId, Vec<SourceSplit>> = BTreeMap::new();
            match self.cuts.remove(&epoch) {
                Some(cut) => {
                    for (split, from) in &at {
                        // A split not in the cut ended in an earlier epoch.
                        if let Some(to) = cut.positions.get(split) {
                            let task = self.core.assignment.assign(split.clone())?;
                            let read =
                                raced!(self.core, io.read_units(split, from, Some(to)), Ok(None));
                            // It was assigned in the first run and held the watermark back. One that
                            // ended in this epoch holds nothing back after it, and no reader would
                            // say here that it ended.
                            if read.is_empty() && !cut.ended.contains(split) {
                                empty.entry(task).or_default().push(split.clone());
                            }
                            for unit in read {
                                units.entry(task).or_default().push((split.clone(), unit));
                            }
                        }
                    }
                    at = (cut.positions.iter())
                        .filter(|(split, _)| !cut.ended.contains(split))
                        .map(|(split, to)| (split.clone(), to.clone()))
                        .collect();
                    let _new = self.replayed.insert(epoch, cut);
                }
                None => {
                    // R3 continuous: open-ended from where the previous epoch ended.
                    for (split, from) in &at {
                        let task = self.core.assignment.assign(split.clone())?;
                        let read = raced!(self.core, io.read_units(split, from, None), Ok(None));
                        for unit in read {
                            units.entry(task).or_default().push((split.clone(), unit));
                        }
                    }
                }
            }
            if epoch == first {
                if created {
                    let Some(()) = self.core.wait_write(epoch, WriteKind::Record).await? else {
                        return Ok(None);
                    };
                }
                for task in self.core.assignment.tasks() {
                    let _units = units.entry(task).or_default();
                }
                start = Some(ContinuousStart {
                    context,
                    units,
                    empty,
                });
            } else {
                if !units.is_empty() {
                    let _old = self.assigning.insert(epoch, units);
                }
                if !empty.is_empty() {
                    let _old = self.empty.insert(epoch, empty);
                }
            }
            if epoch >= live {
                break;
            }
            epoch = self.following(epoch)?;
        }
        start.map_or_else(
            || Err(internal("the continuous start planned no epoch".to_owned())),
            |start| Ok(Some(start)),
        )
    }

    /// The splits this run would read on from a stored position, or start at a stored start, that
    /// the source no longer lists, each with its newest known position.
    fn lost_splits(
        &self,
        restored: &Offsets,
        stored_starts: &BTreeMap<SourceSplit, (EpochId, SourceOffset)>,
        listed: &[SourceSplit],
    ) -> Offsets {
        // Oldest first: a skipped record's start, a replayed one's, the checkpoint, each cut.
        let mut known = self.starts.clone();
        known.extend((stored_starts.iter()).map(|(split, (_, at))| (split.clone(), at.clone())));
        known.extend(restored.clone());
        let mut ended = self.core.ended_splits.clone();
        for cut in self.cuts.values() {
            known.extend(cut.positions.clone());
            ended.extend(cut.ended.iter().cloned());
        }
        known.retain(|split, _| !ended.contains(split) && !listed.contains(split));
        known
    }

    /// Runs until a `Stop` ([`EpochOutcome::Stopped`], after the open commit group is committed),
    /// a `Cancel` ([`EpochOutcome::Cancelled`]) or a failure; the driver restarts the generation
    /// after a failure (R17).
    ///
    /// # Errors
    /// A task's, a write's or a sink commit's failure (the write and the commit in flight
    /// finished first), the refusal of [`EpochHooks::before_epoch`], or a call before
    /// [`ContinuousLoop::start`] returned a start or after `run` returned.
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
        if let Some(commit) = self.committing.take() {
            commit.finish().await;
        }
        match (self.refused.take(), outcome) {
            (None, outcome) => outcome,
            (Some(_), Ok(EpochOutcome::Cancelled)) => Ok(EpochOutcome::Cancelled),
            (Some(refused), Ok(_)) => Err(refused),
            (Some(refused), Err(failure)) => {
                if let Some(hooks) = self.hooks {
                    hooks.unfinished(&failure);
                }
                Err(refused)
            }
        }
    }

    async fn drive(&mut self) -> Result<EpochOutcome, KrishivError> {
        if let Some(first) = self.core.tracker.next_to_inject() {
            self.begun(first);
        }
        // R10 replay: the replayed epochs' requests go out at once.
        self.request().await?;
        loop {
            if self.core.cancelled {
                return Ok(EpochOutcome::Cancelled);
            }
            if self.core.stopping {
                if self.stopped() {
                    return Ok(EpochOutcome::Stopped);
                }
                self.start_commit();
            }
            match self.turn().await {
                Turn::Event(event) => {
                    if !self.core.on_event(event)? {
                        return Ok(EpochOutcome::Cancelled);
                    }
                    self.take_orphans()?;
                    self.align_ready()?;
                }
                Turn::Write(done) => {
                    let (epoch, kind) = self.core.on_write(done)?;
                    self.written(epoch, kind).await?;
                }
                Turn::Tick => {
                    self.elapsed = self.elapsed.saturating_add(self.interval);
                    if self.due && self.replay_through.is_none() {
                        self.held_ticks = self.held_ticks.saturating_add(1);
                    }
                    self.due = true;
                }
                Turn::Committed(epoch, outcome) => {
                    outcome?;
                    self.push_marker(epoch)?;
                }
            }
            if !self.core.cancelled {
                // Events read while a call ran (R12) may have ended a task or completed an epoch.
                self.take_orphans()?;
                self.align_ready()?;
                self.take_goal().await?;
                self.request().await?;
            }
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
            if let Some(commit) = committing.as_mut()
                && let Poll::Ready(outcome) = commit.poll(cx)
            {
                let epoch = commit.epoch();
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
        // After a fall-back the first new epoch is a checkpoint, unless a replayed one was.
        let checkpoint =
            self.kinds.kind(self.elapsed) == BarrierKind::Checkpoint || self.needs_checkpoint();
        if checkpoint && self.needs_checkpoint() {
            self.first_checkpoint = Some(epoch);
        }
        let since_start = (self.started_at).map_or(Duration::ZERO, |at| {
            self.core.io.now().saturating_duration_since(at)
        });
        let since_start = i64::try_from(since_start.as_micros()).unwrap_or(i64::MAX);
        let now_us = self.start_timestamp_us.saturating_add(since_start);
        self.last_timestamp_us = self.last_timestamp_us.max(now_us);
        let record = EpochRecord {
            profile: krishiv_types::stream::ProfileKind::Continuous,
            context: EpochContext {
                epoch,
                batch_timestamp_us: self.last_timestamp_us,
                watermark: self.watermarks.next_record_view(),
            },
            sources: self.core.config.sources.clone(),
            end_offsets: None,
            start_offsets,
            static_versions: BTreeMap::new(),
            checkpoint,
            conf: self.core.config.conf.clone(),
        };
        let header = RecordHeader::new(self.core.config.start_slot, self.prev_epoch);
        let bytes = encode_record(&record, &header, self.core.config.writer)
            .map_err(|e| internal(format!("epoch {} record: {e}", epoch.0)))?;
        self.core.tracker.open(epoch, checkpoint)?;
        self.core.lane.push(Write {
            epoch,
            kind: WriteKind::Record,
            path: record_path(epoch),
            bytes,
        })?;
        self.prev_epoch = Some(epoch);
        self.next = self.following(epoch)?;
        let context = Arc::new(record.context);
        let _old = self.contexts.insert(epoch, Arc::clone(&context));
        Ok(context)
    }

    /// Opens a stored record's epoch as it is: not created again (R1, R13), so it has landed.
    fn reuse(&mut self, record: EpochRecord) -> Result<Arc<EpochContext>, KrishivError> {
        let epoch = record.context.epoch;
        // An epoch up to `b_max` gets no manifest: its rows stay with the sink writers, which
        // prepare them at the next checkpoint barrier.
        let checkpoint = record.checkpoint && self.b_max.is_none_or(|b| epoch > b);
        if checkpoint && self.needs_checkpoint() {
            self.first_checkpoint = Some(epoch);
        }
        self.core.tracker.open(epoch, checkpoint)?;
        self.last_timestamp_us = (self.last_timestamp_us).max(record.context.batch_timestamp_us);
        self.prev_epoch = Some(epoch);
        self.next = self.following(epoch)?;
        let context = Arc::new(record.context);
        let _old = self.contexts.insert(epoch, Arc::clone(&context));
        let _new = self.landed.insert(epoch);
        Ok(context)
    }

    /// Keeps an ended task's unfinished splits for the next record opened, each from its position
    /// in the task's last ack, else from the position it was last handed over at (the task ended
    /// before it reported the split, and that handover's epoch may not have aligned yet), else
    /// from its newest cut or start (R15).
    fn take_orphans(&mut self) -> Result<(), KrishivError> {
        for (split, units) in std::mem::take(&mut self.core.orphaned) {
            let at = if units.is_empty() {
                let handed = self.core.handovers.get(&split).and_then(|moves| {
                    moves
                        .iter()
                        .rev()
                        .filter(|h| h.taken_at.is_none())
                        .find_map(|h| h.at.clone())
                });
                handed
                    .or_else(|| self.positions.get(&split).cloned())
                    .ok_or_else(|| {
                        internal(format!("split {split:?} of an ended task has no position"))
                    })?
            } else {
                self.core.io.combine_positions(&split, &units)?
            };
            if let Some(h) = self
                .core
                .handovers
                .get_mut(&split)
                .and_then(|moves| moves.last_mut())
            {
                h.at = Some(at.clone());
            }
            let _old = self.moved.insert(split, at);
        }
        Ok(())
    }

    /// Opens `epoch` with the splits found since the last record (R2: an ack of e lands in
    /// record e+2 at the earliest, since e+1's exists before e's request, R10): each start is
    /// resolved once into the record, and the split goes to the task with the fewest, which
    /// reads it from `epoch` on.
    /// `None` on `Cancel`, read while a source call runs (R12).
    async fn open_with_found(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        let io = self.core.io;
        let mut starts = Offsets::new();
        let mut units: BTreeMap<TaskId, Vec<(SourceSplit, ReadUnit)>> = BTreeMap::new();
        // R2: the coordinator finds new splits too (a Kafka partition added while the query
        // runs): a listed split it never saw joins the found ones. Found splits live in memory
        // only; after a failure `begin` lists them again, as no record holds their start.
        for source in self.core.config.sources.clone() {
            for split in raced!(self.core, io.splits(source.id), Ok(None)) {
                if !self.knows(&split) {
                    let _new = self.core.found.insert(split);
                }
            }
        }
        // A record stored before a failure (its request went out, its cut did not land) is
        // reused: its new splits start at its starts; the splits found since wait for the next.
        let stored = self.stored.remove(&epoch);
        if let Some(record) = &stored {
            for (split, at) in &record.start_offsets {
                let _found = self.core.found.remove(split);
                if self.core.assignment.owner(split).is_some() {
                    continue;
                }
                let task = self.core.assignment.assign(split.clone())?;
                for unit in raced!(self.core, io.read_units(split, at, None), Ok(None)) {
                    units.entry(task).or_default().push((split.clone(), unit));
                }
                let _known = self.positions.insert(split.clone(), at.clone());
            }
        }
        let found = if stored.is_some() {
            BTreeSet::new()
        } else {
            std::mem::take(&mut self.core.found)
        };
        for split in found {
            if self.core.assignment.owner(&split).is_some() {
                continue;
            }
            let at = match self.starts.get(&split) {
                Some(start) => start.clone(),
                None => raced!(self.core, io.initial_offset(&split, false), Ok(None)),
            };
            let task = self.core.assignment.assign(split.clone())?;
            for unit in raced!(self.core, io.read_units(&split, &at, None), Ok(None)) {
                units.entry(task).or_default().push((split.clone(), unit));
            }
            let _known = self.positions.insert(split.clone(), at.clone());
            let _new = starts.insert(split, at);
        }
        // R15: an ended task's splits are no new splits; their starts are in earlier records.
        for (split, at) in std::mem::take(&mut self.moved) {
            let task = self.core.assignment.assign(split.clone())?;
            for unit in raced!(self.core, io.read_units(&split, &at, None), Ok(None)) {
                units.entry(task).or_default().push((split.clone(), unit));
            }
        }
        let _context = match stored {
            Some(record) => self.reuse(record)?,
            None => self.open(epoch, starts)?,
        };
        if !units.is_empty() {
            let _old = self.assigning.insert(epoch, units);
        }
        Ok(Some(()))
    }

    /// Sends the due barrier when R11 allows, once e+1's record landed (R10): its create is
    /// queued first, and the request waits for it.
    async fn request(&mut self) -> Result<(), KrishivError> {
        while !self.core.cancelled && self.request_one().await? {}
        Ok(())
    }

    /// Sends one barrier request if one is due (a timer tick, or a replayed epoch) and allowed;
    /// `true` when it was sent.
    async fn request_one(&mut self) -> Result<bool, KrishivError> {
        let Some(epoch) = self.core.tracker.next_to_inject() else {
            return Ok(false);
        };
        if self.core.stopping {
            return Ok(false);
        }
        let replay = self.replay_through.is_some_and(|c| epoch <= c);
        if !(self.due || replay) || !self.core.tracker.may_inject() {
            return Ok(false);
        }
        // The barrier stays due: the marker that lands asks again.
        if self.core.tracker.is_checkpoint(epoch) == Some(true) && self.commits_behind() {
            return Ok(false);
        }
        // Asked before the next epoch is opened: a refusal lists no splits and writes no record.
        // Asked once per barrier, also when the barrier then waits for the record to land.
        if self.asked != Some(epoch) {
            match self.ask().await? {
                Some(Ok(())) => self.asked = Some(epoch),
                Some(Err(refused)) => {
                    self.refused = Some(refused);
                    self.core.stopping = true;
                    // No barrier follows, so a row read from here on would reach a writer and no
                    // epoch: the tasks stop reading, and only the epochs already requested finish.
                    let tasks: Vec<TaskId> = self.core.assignment.tasks().collect();
                    let io = self.core.io;
                    for task in tasks {
                        raced!(self.core, io.send(task, SourceControl::Halt), Ok(false));
                    }
                    return Ok(false);
                }
                None => return Ok(false),
            }
        }
        let following = self.following(epoch)?;
        if self.next == following && self.open_with_found(following).await?.is_none() {
            return Ok(false);
        }
        if !self.landed.contains(&following) {
            return Ok(false);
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
        let aligned = self.core.config.aligned_tasks.iter().copied();
        self.core
            .tracker
            .inject(epoch, tasks.iter().copied().chain(aligned))?;
        let _context = self.contexts.remove(&epoch);
        let _landed = self.landed.remove(&epoch);
        self.injected.push_back(epoch);
        if !replay {
            self.due = false;
        } else if self.replay_through == Some(epoch) {
            // The last replayed epoch: the timer starts with the next one.
            self.replay_through = None;
            self.timer = None;
            self.due = false;
        }
        let mut assigning = self.assigning.remove(&following).unwrap_or_default();
        let mut empty = self.empty.remove(&following).unwrap_or_default();
        let io = self.core.io;
        for task in tasks {
            let request = SourceControl::BarrierRequest {
                epoch,
                kind,
                next: Arc::clone(&next),
                units: assigning.remove(&task).unwrap_or_default(),
                empty: empty.remove(&task).unwrap_or_default(),
                at_units_end: replay,
            };
            raced!(self.core, io.send(task, request), Ok(false));
        }
        self.begun(following);
        // An epoch whose tasks all ended is aligned at once.
        self.align_ready()?;
        Ok(true)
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
        // R10: the cut, per split, with the splits that ended in it (no later unit, also in a
        // replay): they leave the assignment, so a task's later end does not move them.
        let mut ended: BTreeSet<SourceSplit> = self
            .core
            .tracker
            .acks(epoch)
            .flat_map(|ack| ack.ended_splits.iter().cloned())
            .collect();
        let replayed = self.replayed.remove(&epoch);
        if let Some(cut) = &replayed {
            ended.extend(cut.ended.iter().cloned());
        }
        for split in &ended {
            self.core.assignment.retire(split);
        }
        let mut positions = BTreeMap::new();
        for (split, units) in barrier_positions(self.core.tracker.acks(epoch))? {
            let at = self.core.io.combine_positions(&split, &units)?;
            let _known = self.positions.insert(split.clone(), at.clone());
            let _old = positions.insert(split, at);
        }
        for (split, at) in replayed.into_iter().flat_map(|cut| cut.positions) {
            if let Entry::Vacant(entry) = positions.entry(split) {
                let _known = (self.positions).insert(entry.key().clone(), at.clone());
                let _new = entry.insert(at);
            }
        }
        // R15: a split moved off an ended task keeps that task's position until its new owner
        // reports it (the new owner opens its units after this barrier).
        for (split, at) in self.core.carried_cut_positions(epoch) {
            let _first = positions.entry(split).or_insert(at);
        }
        self.core.note_ended(epoch);
        self.core.ended_splits.extend(ended.iter().cloned());
        let mut rows = EpochRows::default();
        for ack in self.core.tracker.acks(epoch) {
            rows.rows_in += ack.rows_in;
            rows.rows_out += ack.rows_out;
        }
        let _new = self.rows.insert(epoch, rows);
        if rows.rows_in > 0 {
            let _new = self.with_rows.insert(epoch);
        }
        self.aligned = Some(epoch);
        if let Some(goal) = &mut self.goal {
            for gap in (self.core.tracker.acks(epoch)).flat_map(|ack| &ack.source_gaps) {
                let _went_back = goal.cut_back.remove(&gap.split);
            }
            let (io, positions) = (self.core.io, &self.positions);
            let tracker = &self.core.tracker;
            goal.cut_back.retain(|split, entry| {
                let Some(at) = positions.get(split) else {
                    return true;
                };
                let sent = (tracker.acks(epoch))
                    .flat_map(|ack| &ack.source_requests)
                    .filter(|(of, _)| of == split)
                    .map(|(_, sent)| (*sent, *sent))
                    .reduce(|a, b| (a.0.min(b.0), a.1.max(b.1)));
                // The old position lies past the new one.
                let lower = io.cut_back(split, &entry.at, at);
                entry.waits(epoch, at, sent, lower)
            });
        }
        self.settle_goal();
        self.goal_stale |= self.goal.is_some() && rows.rows_in == 0;
        let checkpoint = self.core.tracker.is_checkpoint(epoch) == Some(true);
        if checkpoint {
            self.core.source_commits.note(epoch, positions.clone());
        }
        let ends = checkpoint.then(|| positions.clone());
        if !self.stored_cuts.remove(&epoch) {
            let bytes = EpochCut {
                epoch,
                positions,
                ended,
            }
            .encode(self.core.config.start_slot, self.core.config.writer)
            .map_err(|e| internal(format!("epoch {} cut: {e}", epoch.0)))?;
            self.core.lane.push(Write {
                epoch,
                kind: WriteKind::Cut,
                path: cut_path(epoch),
                bytes,
            })?;
        }
        if checkpoint {
            // R16 (a): the close wait ran at the start; "tried" from before the create is sent.
            self.core.close.tried = true;
            self.core
                .push_manifest(epoch, self.watermarks.manifest_values(), ends)?;
        } else {
            self.ended(epoch, false);
        }
        self.core.prune_handovers(epoch);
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
                self.last_durable = Some(epoch);
                // The first checkpoint after a fall-back closes the restored one's open group.
                let full = self.groups.durable();
                if full || (self.first_checkpoint == Some(epoch) && self.groups.close()) {
                    self.uncommitted += 1;
                    self.to_commit.push_back(epoch);
                } else {
                    self.ended(epoch, true);
                    let _cancelled = self.core.release(epoch).await?;
                }
            }
            WriteKind::Commit => {
                self.core.tracker.committed(epoch)?;
                self.uncommitted = self.uncommitted.saturating_sub(1);
                self.ended(epoch, true);
                self.with_rows.retain(|e| *e > epoch);
                self.settle_goal();
                if self.core.source_committed(epoch).await?.is_none() {
                    return Ok(());
                }
                // The checkpoint of a group that a stop closed was released when it became durable.
                if self.core.holds_checkpoint(epoch) {
                    let _cancelled = self.core.release(epoch).await?;
                }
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
            let limit = self.core.config.commit_retry;
            self.committing = Some(GroupCommit::new(self.core.io, epoch, limit));
        }
    }

    /// Whether the next checkpoint would start a commit group while the sinks' commits are already
    /// `maxInFlightCheckpoints` groups behind the one committing.
    fn commits_behind(&self) -> bool {
        let count = |n: u32| usize::try_from(n).unwrap_or(usize::MAX);
        let every = count(self.groups.every().max(1));
        let started =
            count(self.groups.open()).saturating_add(self.core.tracker.in_flight_checkpoints());
        started.is_multiple_of(every)
            && self.uncommitted.saturating_add(started / every)
                > count(self.max_in_flight_checkpoints.max(1))
    }

    /// Whether a stop is done: every epoch in flight is aligned and durable, and every durable
    /// checkpoint committed. Closes the open group once nothing more can join it.
    fn stopped(&mut self) -> bool {
        if !self.injected.is_empty() || self.core.tracker.in_flight_checkpoints() > 0 {
            return false;
        }
        if self.groups.close()
            && let Some(epoch) = self.last_durable
        {
            self.to_commit.push_back(epoch);
            self.uncommitted += 1;
        }
        self.uncommitted == 0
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
            let Ok(after) = self.following(at) else {
                break;
            };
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
