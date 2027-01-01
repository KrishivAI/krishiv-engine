// SPDX-License-Identifier: Apache-2.0
//! [`WatermarkAssigner`]: the watermark of a continuous source task, kept per split (S5 R5, F24).
//!
//! A split's value is its largest event time, in whole milliseconds, minus the delay (Spark's
//! rule), and only grows. Splits are read at different speeds, so one value for the task would
//! make the rows of a slow split late: the task forwards the lowest value of its counted splits
//! instead. The merge is the one a downstream task makes over its inputs (`EpochAligner` in
//! `krishiv-exec`):
//! - A split counts until it is idle or has ended. A split without an event time yet counts
//!   with `i64::MIN`, so it holds the watermark back. That includes a split that is assigned but
//!   not open yet.
//! - With no counted split the forwarded value is the highest of all, with the state `Idle`, so
//!   the task does not hold others back.
//! - The forwarded value never goes down. A split assigned late can be behind it.
//!
//! **Idle.** Off unless [`with_idle_after`](WatermarkAssigner::with_idle_after) is set: an idle
//! split then holds the watermark back, and no row becomes late because its source was slow. The
//! time counts from the first read that found nothing to the last one; a batch without rows is
//! such a read. A split with several units is idle when each of them found nothing for that time.
//! A reader that waits inside its read, or that is not read because the task waits for credit,
//! says nothing meanwhile, so its split does not become idle.
//!
//! **Restart.** Each split's value is in the ack ([`SourceCut::split_watermarks`]), and
//! [`split_watermarks_of`] collects them for the manifest. A start seeds each split from there,
//! whichever task reads it now. A split the manifest does not name starts without a value. Two
//! values come from no split that is read again, so a start needs them too:
//! - The forwarded value can be above every split's (a split assigned late is behind it). The
//!   manifest has the query's watermark, and
//!   [`with_floor`](WatermarkAssigner::with_floor) starts there.
//! - A split that ended can have the highest value, which counts once all others are idle or
//!   ended. Its value stays in the acks and in the manifest. The only task of a source takes it
//!   from there ([`with_seeds`](WatermarkAssigner::with_seeds)). One of several tasks must not:
//!   its own split may be idle and far behind, and the value it sends never goes back, so the
//!   split's next rows would be late. There the merge of the tasks' values takes it
//!   ([`ended_watermark_of`], `EpochAligner::with_ended_watermark`).
//!
//! **Limits.** The event-time column has to be a column of the source's own batches. Hints of a
//! source ([`SplitEvent::Watermark`](crate::SplitEvent::Watermark)) are not used. With several
//! tasks the manifest's watermark is the lowest of theirs, so after a start a task may send a
//! lower value than it had sent before. A task's own value cannot be restored, because its splits
//! may move to other tasks. This only delays what the watermark closes: no row is lost, and the
//! query's watermark does not go back.
//!
//! [`SourceCut::split_watermarks`]: super::SourceCut::split_watermarks

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{InputState, WatermarkFrame};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceSplit, SplitId, WatermarkId};

use crate::ack::BarrierAck;
use crate::future_rows::{EventTimeGuard, FutureRowsAction};
use crate::watermark::floor_to_ms;

/// The watermark of a continuous source task over its splits (see the module docs).
#[derive(Debug)]
pub struct WatermarkAssigner {
    guard: EventTimeGuard,
    delay_us: i64,
    idle_after: Option<Duration>,
    /// The values of a checkpoint, each used when its split is assigned.
    seeds: BTreeMap<SourceSplit, (i64, InputState)>,
    splits: BTreeMap<SourceSplit, (i64, InputState)>,
    /// The value of each split that ended in this task, for its acks.
    ended: BTreeMap<SourceSplit, i64>,
    /// The highest value of the splits that ended, those before the start included.
    ended_us: i64,
    /// The forwarded value is never lower, from the first epoch on.
    floor_us: i64,
    /// The timestamp of the open epoch, which the future-row limit counts from.
    epoch_time_us: i64,
    forwarded: (i64, InputState),
    emitted: (i64, InputState),
}

impl WatermarkAssigner {
    /// An assigner that reads the event times `guard` names and stays `delay_ms` behind them.
    /// Rows past the guard's future-row limit count as its policy says; they stay in the batch,
    /// for the guard in the operator chain to handle.
    #[must_use]
    pub fn new(mut guard: EventTimeGuard, delay_ms: i64) -> Self {
        // `Ignore` has the statistics of `SideOutput` without building the batches.
        if let Some(policy) = &mut guard.policy
            && policy.action == FutureRowsAction::SideOutput
        {
            policy.action = FutureRowsAction::Ignore;
        }
        let start = (i64::MIN, InputState::Active);
        Self {
            guard,
            delay_us: delay_ms.saturating_mul(1_000),
            idle_after: None,
            seeds: BTreeMap::new(),
            splits: BTreeMap::new(),
            ended: BTreeMap::new(),
            ended_us: i64::MIN,
            floor_us: i64::MIN,
            epoch_time_us: 0,
            forwarded: start,
            emitted: start,
        }
    }

    /// The same assigner, whose splits start at the values of a checkpoint
    /// ([`Manifest::split_watermarks`](crate::Manifest::split_watermarks)). Splits of other tasks
    /// may be in `seeds`; they are not used. An idle split stays idle until it has rows.
    ///
    /// `ended` are the checkpoint's ended splits
    /// ([`Manifest::ended_splits`](crate::Manifest::ended_splits)). No task reads them again; the
    /// highest value of those of `source`, which this task reads, counts as that of a split that
    /// ended here, but only when the source has one task (`tasks`); see the module docs.
    #[must_use]
    pub fn with_seeds(
        mut self,
        source: SourceId,
        mut seeds: BTreeMap<SourceSplit, (i64, InputState)>,
        ended: &BTreeMap<SourceId, Vec<SplitId>>,
        tasks: usize,
    ) -> Self {
        if tasks == 1 {
            self.ended_us = ended_watermark_of(source, &seeds, ended);
        }
        for split in ended.get(&source).into_iter().flatten() {
            let split = SourceSplit {
                source,
                split: split.clone(),
            };
            seeds.remove(&split);
        }
        self.seeds = seeds;
        self
    }

    /// The same assigner, which never sends less than `watermark_us`: the value of its watermark
    /// in a checkpoint ([`Manifest::watermarks`](crate::Manifest::watermarks)). With several tasks
    /// that is the lowest of theirs, and no row behind it was kept before the stop either.
    #[must_use]
    pub fn with_floor(mut self, watermark_us: i64) -> Self {
        self.floor_us = watermark_us;
        self
    }

    /// The same assigner, where a split without rows for `after` no longer holds the watermark
    /// back. Its next rows may be late. A read that starts after the limit has passed does not take
    /// that back, even if it then waits for rows.
    #[must_use]
    pub fn with_idle_after(mut self, after: Duration) -> Self {
        self.idle_after = Some(after);
        self
    }

    /// An epoch stamped `epoch_time_us` starts, and the task reads `assigned` too from here on.
    pub(super) fn start_epoch<'a>(
        &mut self,
        epoch_time_us: i64,
        assigned: impl IntoIterator<Item = &'a SourceSplit>,
    ) {
        self.epoch_time_us = epoch_time_us;
        for split in assigned {
            if !self.splits.contains_key(split) {
                self.ended.remove(split);
                let start = self
                    .seeds
                    .remove(split)
                    .unwrap_or((i64::MIN, InputState::Active));
                self.splits.insert(split.clone(), start);
            }
        }
        self.merge();
    }

    /// Counts the event times of `batch`, rows read from `split`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the event-time column is not one of `batch`, or `split` was never
    /// assigned.
    pub(super) fn observe(
        &mut self,
        split: &SourceSplit,
        batch: &Batch,
    ) -> Result<(), KrishivError> {
        let stats = self.guard.judge(batch.clone(), self.epoch_time_us)?.stats;
        let Some((value, state)) = self.splits.get_mut(split) else {
            return Err(internal(format!("rows of {split:?}, which is not read")));
        };
        if stats.count > 0 {
            *value = (*value).max(floor_to_ms(stats.max_us).saturating_sub(self.delay_us));
        }
        *state = InputState::Active;
        self.merge();
        Ok(())
    }

    /// Nothing was there to read from `split` at any read from `since` to `until`.
    pub(super) fn found_nothing(&mut self, split: &SourceSplit, since: Instant, until: Instant) {
        let idle = self
            .idle_after
            .is_some_and(|after| until.saturating_duration_since(since) >= after);
        if idle && let Some((_, state)) = self.splits.get_mut(split) {
            *state = InputState::Idle;
            self.merge();
        }
    }

    /// `split` has no more rows, ever.
    pub(super) fn end_split(&mut self, split: &SourceSplit) {
        if let Some((value, _)) = self.splits.remove(split) {
            self.ended.insert(split.clone(), value);
            self.ended_us = self.ended_us.max(value);
            self.merge();
        }
    }

    /// The frame to send, if the forwarded watermark changed since the last one.
    pub(super) fn take_frame(&mut self) -> Option<WatermarkFrame> {
        if self.forwarded == self.emitted {
            return None;
        }
        self.emitted = self.forwarded;
        Some(WatermarkFrame {
            event_time_us: self.forwarded.0,
            state: self.forwarded.1,
        })
    }

    /// The task's watermark, for its ack.
    pub(super) fn watermark(&self) -> (WatermarkId, i64, InputState) {
        (self.guard.watermark, self.forwarded.0, self.forwarded.1)
    }

    /// The value of each split the task reads, then of each that ended here (as `Idle`), for the
    /// task's ack.
    pub(super) fn split_watermarks(&self) -> Vec<(SourceSplit, i64, InputState)> {
        let read = self
            .splits
            .iter()
            .map(|(split, &(value, state))| (split.clone(), value, state));
        let ended = self
            .ended
            .iter()
            .map(|(split, &value)| (split.clone(), value, InputState::Idle));
        read.chain(ended).collect()
    }

    fn merge(&mut self) {
        let counted = || {
            self.splits
                .values()
                .filter(|(_, state)| *state != InputState::Idle)
        };
        let (value, state) = match counted().map(|(value, _)| *value).min() {
            Some(lowest) if counted().any(|(_, state)| *state == InputState::Paused) => {
                (lowest, InputState::Paused)
            }
            Some(lowest) => (lowest, InputState::Active),
            None => {
                let values = self.splits.values().map(|(value, _)| *value);
                (values.fold(self.ended_us, i64::max), InputState::Idle)
            }
        };
        self.forwarded = (self.forwarded.0.max(self.floor_us).max(value), state);
    }
}

/// The highest value of the splits of `source` that ended before a checkpoint (`i64::MIN` for none),
/// from its [`split_watermarks`](crate::Manifest::split_watermarks) and
/// [`ended_splits`](crate::Manifest::ended_splits). With several tasks it belongs in the aligner that
/// merges their watermarks (see the module docs).
#[must_use]
pub fn ended_watermark_of(
    source: SourceId,
    split_watermarks: &BTreeMap<SourceSplit, (i64, InputState)>,
    ended: &BTreeMap<SourceId, Vec<SplitId>>,
) -> i64 {
    let ended = ended.get(&source).into_iter().flatten();
    ended
        .filter_map(|split| {
            let split = split.clone();
            split_watermarks.get(&SourceSplit { source, split })
        })
        .fold(i64::MIN, |highest, (value, _)| highest.max(*value))
}

/// The value of each split in the acks of one epoch, for its manifest
/// ([`Manifest::split_watermarks`](crate::Manifest::split_watermarks)).
///
/// `previous` is the same map of the epoch before, or of the checkpoint the query started from,
/// and `ended` every split that ended so far, this epoch's included. Their values stay: after a
/// restart no task reads such a split, so no ack has it.
///
/// # Errors
/// `INTERNAL_ERROR` when two acks hold the same split: one of the tasks no longer reads it, and
/// its value is old.
pub fn split_watermarks_of<'a>(
    previous: &BTreeMap<SourceSplit, (i64, InputState)>,
    ended: &BTreeSet<SourceSplit>,
    acks: impl IntoIterator<Item = &'a BarrierAck>,
) -> Result<BTreeMap<SourceSplit, (i64, InputState)>, KrishivError> {
    let mut acked = BTreeMap::new();
    for ack in acks {
        for (split, value, state) in &ack.split_watermarks {
            if acked.insert(split.clone(), (*value, *state)).is_some() {
                return Err(internal(format!(
                    "two tasks acked {split:?} in epoch {}",
                    ack.epoch.0
                )));
            }
        }
    }
    for (split, value) in previous {
        if ended.contains(split) && !acked.contains_key(split) {
            acked.insert(split.clone(), *value);
        }
    }
    Ok(acked)
}

fn internal(what: String) -> KrishivError {
    InternalError {
        message: format!("split watermarks: {what}"),
    }
    .into()
}
