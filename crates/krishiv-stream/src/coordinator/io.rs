// SPDX-License-Identifier: Apache-2.0
//! What the coordinator's loop talks to (S2 §4.5): [`CoordinatorIo`] sends control messages to
//! tasks, yields [`CoordinatorEvent`]s, resolves offsets and hands out the [`BatchSinkHook`]
//! (R14) and the [`CheckpointWriter`] (`Durable` / `Committed`). The loop is one `select` over
//! [`CoordinatorIo::next_event`] and the write lane's in-flight write (R12), so a task loss is
//! read even while a `foreachBatch` call runs (R14, S0 §2.7).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_types::stream::{EpochId, SourceId, SourceOffset, SourceSplit, TaskId, WatermarkId};

use super::facts::EpochFacts;
use crate::ack::BarrierAck;
use crate::data_loss::{SourceGap, SourceLoss};
use crate::late_rows::LateRowsAlert;
use crate::manifest::Manifest;
use crate::propagate::StatefulOpId;
use crate::sink::PreparedTxn;
use crate::source::{ReadLimit, ReadUnit};
use crate::task::SourceControl;

/// A position per split: an epoch's start or end offsets (R2).
pub type Offsets = BTreeMap<SourceSplit, SourceOffset>;

/// What reaches the coordinator from its tasks and its driver.
#[derive(Debug)]
pub enum CoordinatorEvent {
    /// A task's barrier ack for one epoch (R11).
    Ack(BarrierAck),
    /// An ended task's last ack, a checkpoint for the epoch it was in (R15).
    Ended(BarrierAck),
    /// A task closed its state writer (R16 (a)). Task ids repeat across generations, so the
    /// event names the generation it ran in.
    Closed {
        /// The task.
        task: TaskId,
        /// The generation the task ran in.
        generation: u32,
    },
    /// A task failed or its worker was lost (S0 §2.7).
    TaskLost {
        /// The task.
        task: TaskId,
        /// The generation the task ran in: another generation's loss is stale and dropped, as
        /// its acks are (R11), and only its dead worker is kept for the close wait (R16 (a)).
        generation: u32,
        /// The worker is known dead (its process exit was reported or it registered again);
        /// only unreachable is `false`. A dead worker's `Closed` is not waited for (R16).
        worker_dead: bool,
        /// Why.
        error: KrishivError,
    },
    /// The sink's [`background`](crate::sink::StreamSink::background) work failed: the run fails with
    /// its error.
    SinkFailed(KrishivError),
    /// The query stops: the epochs in flight finish, the durable checkpoints no sink commit covers
    /// yet are committed, then the loop ends.
    Stop,
    /// The query is cancelled.
    Cancel,
}

/// The coordinator's input and output (S2 §4.5). Tests use a fake; the scheduler supplies the
/// real one.
pub trait CoordinatorIo: Send + Sync {
    /// Sends `msg` to `task`.
    ///
    /// # Errors
    /// The task's channel is gone.
    fn send(&self, task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<(), KrishivError>>;

    /// The next event; cancel safe (the loop drops it when the write arm wins).
    fn next_event(&self) -> BoxFuture<'_, CoordinatorEvent>;

    /// The start of a split nobody has read yet, as the source's `initial_offset`:
    /// `startingOffsets` when `at_start` (a split known at query start), earliest for a split
    /// found later; resolved once and recorded (R2).
    ///
    /// # Errors
    /// The source's error.
    fn initial_offset<'a>(
        &'a self,
        split: &'a SourceSplit,
        at_start: bool,
    ) -> BoxFuture<'a, Result<SourceOffset, KrishivError>>;

    /// The end offsets of `source`'s next epoch from `start`, bounded by `limit` (R2).
    ///
    /// # Errors
    /// The source's error.
    fn latest_offset<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>>;

    /// Whether `source` reads `AvailableNow` by its read limit up to targets (Spark's
    /// `SupportsTriggerAvailableNow`, S4 §3.2). Default: no.
    fn supports_available_now(&self, source: SourceId) -> bool {
        let _ = source;
        false
    }

    /// `source`'s targets for an `AvailableNow` run from `start` (Spark's
    /// `prepareForTriggerAvailableNow`, S4 §3.2), read back only by
    /// [`CoordinatorIo::latest_offset_until`]. Asked only of a source that
    /// [`CoordinatorIo::supports_available_now`].
    ///
    /// # Errors
    /// The source's error; by default `INTERNAL_ERROR`.
    fn prepare_available_now<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        let _ = start;
        Box::pin(std::future::ready(Err(KrishivError::from(
            krishiv_common::error::InternalError {
                message: format!("source {} does not support AvailableNow", source.0),
            },
        ))))
    }

    /// [`CoordinatorIo::latest_offset`] never past `until`, the targets of
    /// [`CoordinatorIo::prepare_available_now`] (S4 §3.2). Asked only of a source that
    /// [`CoordinatorIo::supports_available_now`].
    ///
    /// # Errors
    /// The source's error; by default `INTERNAL_ERROR` (the source does not support it).
    fn latest_offset_until<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
        until: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        let _ = (start, limit, until);
        Box::pin(std::future::ready(Err(KrishivError::from(
            krishiv_common::error::InternalError {
                message: format!("source {} does not read up to a target", source.0),
            },
        ))))
    }

    /// `source`'s current splits, re-listed for each record (R2).
    ///
    /// # Errors
    /// The source's error.
    fn splits(&self, source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>>;

    /// The read units of `split` in `[from, to)`, deterministic so a replay reads the same units
    /// (R3).
    ///
    /// # Errors
    /// The source's error.
    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, KrishivError>>;

    /// The read units of one bounded epoch, planned over all its splits at once: `ranges` gives
    /// each split's `[from, to)`. Deterministic, as [`Self::read_units`]. Default: each split's
    /// own units.
    ///
    /// # Errors
    /// The source's error.
    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SourceSplit, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<(SourceSplit, ReadUnit)>, KrishivError>> {
        Box::pin(async move {
            let mut units = Vec::new();
            for (split, (from, to)) in ranges {
                for unit in self.read_units(split, from, Some(to)).await? {
                    units.push((split.clone(), unit));
                }
            }
            Ok(units)
        })
    }

    /// The source's `combine_positions` for `split`: its units' barrier positions as one offset,
    /// the continuous cut file's entry (R10).
    ///
    /// # Errors
    /// The source's error, e.g. a position that does not belong to `split`.
    fn combine_positions(
        &self,
        split: &SourceSplit,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError>;

    /// Tells `source` that the positions `offsets` of its splits, held by the manifest of
    /// `epoch`, are committed (S0 §6.1): called after a commit marker is durable, never before,
    /// and again after a restart, so it must be idempotent. The positions may be
    /// lower than an earlier call's ([`StreamSource::committed`](crate::StreamSource::committed)).
    /// It is dropped when the query fails or is cancelled meanwhile; the restart's call makes up
    /// for that.
    ///
    /// # Errors
    /// The source's error; the query fails with it.
    fn source_committed<'a>(
        &'a self,
        source: SourceId,
        epoch: EpochId,
        offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// Whether `source`'s committed call destroys what a replay would read (S0 §5.4 step 3a
    /// (iv)): see [`super::run::LoopConfig::destructive_hold_back`].
    fn committed_is_destructive(&self, source: SourceId) -> bool;

    /// The `foreachBatch` hook, if the query has one (R14).
    fn batch_sink(&self) -> Option<&dyn BatchSinkHook>;

    /// Builds what makes an epoch `Durable` and `Committed`.
    fn writer(&self) -> &dyn CheckpointWriter;

    /// The newest positions `source` knew when it answered `cut`
    /// ([`StreamSource::head`](crate::source::StreamSource::head)); `None` when it cannot tell,
    /// and then the query has no data time from this source.
    fn head(&self, _source: SourceId, _cut: &Offsets) -> Option<Offsets> {
        None
    }

    /// Whether `split` read through `at` has everything before `head`
    /// ([`StreamSource::reached`](crate::source::StreamSource::reached)).
    fn reached(&self, _split: &SourceSplit, at: &SourceOffset, head: &SourceOffset) -> bool {
        at == head
    }

    /// `epoch`'s facts, given just before [`CheckpointWriter::manifest`] builds its manifest.
    fn epoch_facts(&self, _epoch: EpochId, _facts: &EpochFacts) {}

    /// Every group of an earlier run is committed: the sink's work between groups may begin. Once per run.
    fn recovered(&self) {}

    /// The marker of the group that ends with `epoch` is durable; `oldest_manifest` is the oldest
    /// one kept. What fails in the sink is not the run's failure. Dropped on `Cancel`.
    ///
    /// # Errors
    /// The run fails with it.
    fn group_closed(
        &self,
        _epoch: EpochId,
        _oldest_manifest: EpochId,
    ) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// The manifest of `epoch` is durable: what its tasks staged and it does not name can go.
    /// Dropped on `Cancel`.
    ///
    /// # Errors
    /// The run fails with it.
    fn manifest_durable(&self, _epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// The manifest of `epoch` left the retention and is deleted: what only it named can go.
    /// Dropped on `Cancel`.
    ///
    /// # Errors
    /// The run fails with it.
    fn manifest_released(&self, _epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// An epoch dropped late rows: that epoch's counts, and the totals per operator so far.
    fn late_rows(&self, _alert: &LateRowsAlert, _totals: &BTreeMap<StatefulOpId, u64>) {}

    /// An epoch read rows dated too far ahead: how many per watermark, and the totals so far.
    fn future_rows(
        &self,
        _epoch: EpochId,
        _rows: &BTreeMap<WatermarkId, u64>,
        _totals: &BTreeMap<WatermarkId, u64>,
    ) {
    }

    /// An epoch left out bad records (`onBadRecord`): how many, and the total so far.
    fn bad_records(&self, _epoch: EpochId, _records: u64, _total: u64) {}

    /// The gaps `source` found since the last call; asked after each cut of it
    /// ([`StreamSource::take_gaps`](crate::source::StreamSource::take_gaps)).
    fn take_gaps(&self, _source: SourceId) -> Vec<SourceGap> {
        Vec::new()
    }

    /// An epoch passed over lost records: the gaps not reported before, and what each split lost
    /// so far.
    fn source_gaps(
        &self,
        _epoch: EpochId,
        _gaps: &[SourceGap],
        _totals: &BTreeMap<SourceSplit, SourceLoss>,
    ) {
    }

    /// The query's data time moved: every source change visible at this time is in its output,
    /// late rows and rows of open windows excepted.
    fn data_time(&self, _data_time_us: Option<i64>) {}

    /// Resolves once `duration` has passed on the run's clock; the loop's timeouts (R16 (a))
    /// race it. Cancel safe.
    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()>;
}

/// The `foreachBatch` call between "all acks of e" and `Aligned` (R14): one call at a time, in
/// epoch order. T024 supplies it; tests use a fake.
pub trait BatchSinkHook: Send + Sync {
    /// Runs the user function for epoch `epoch`. `txns` is what its tasks prepared, of every sink:
    /// no later commit gets them.
    ///
    /// # Errors
    /// The user function's error.
    fn call(
        &self,
        epoch: EpochId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<(), KrishivError>>;

    /// Cancels the actions of the call for `epoch` after a task failure was recorded before
    /// the call returned (S0 §2.7); its outcome is dropped.
    ///
    /// # Errors
    /// The cancel's error.
    fn cancel(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>>;
}

/// Turns an epoch's acks into its manifest and commits its sinks; S7 implements it over the
/// object store, tests use a fake. The manifest goes through the write lane, in its log entry (R12).
pub trait CheckpointWriter: Send + Sync {
    /// The manifest for epoch `epoch` from its acks (and the ended tasks' carried
    /// acks, R15), with `ended_splits`: every split that ended through `epoch`, also in an
    /// `EpochOnly` epoch or before this run, since the manifest's `ended_splits` lives as long as
    /// the checkpoint (S0 §5.5).
    ///
    /// # Errors
    /// An ack that cannot go into a manifest.
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        ended_splits: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError>;

    /// Commits the sinks' prepared transactions up to `epoch` (§5.3); the commit marker is
    /// written after it.
    ///
    /// # Errors
    /// A sink's commit error: the query fails (§5.3).
    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>>;
}
