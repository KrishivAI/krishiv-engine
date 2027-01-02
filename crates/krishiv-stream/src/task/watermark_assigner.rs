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
//!   not open yet, and one without rows in a replayed epoch, which no reader is opened for.
//! - With no counted split the forwarded value is the highest of all, with the state `Idle`, so
//!   the task does not hold others back.
//! - The forwarded value never goes down. A split assigned late can be behind it.
//!
//! **Idle.** Off unless [`with_idle_after`](WatermarkAssigner::with_idle_after) is set: an idle
//! split then holds the watermark back, and no row becomes late because its source was slow. The
//! time counts from the first read that found nothing. A reader that waits inside its read, or
//! that is not read because the task waits for credit, never becomes idle.
//!
//! **Restart.** Each split's value is in the ack ([`SourceCut::split_watermarks`]), and
//! [`split_watermarks_of`] collects them for the manifest. A start seeds each split from there,
//! whichever task reads it now. A split the manifest does not name starts without a value.
//!
//! **Limits.** The event-time column has to be a column of the source's own batches. Hints of a
//! source ([`SplitEvent::Watermark`](crate::SplitEvent::Watermark)) are not used.
//!
//! [`SourceCut::split_watermarks`]: super::SourceCut::split_watermarks

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{InputState, WatermarkFrame};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, SourceSplit, WatermarkId};

use crate::ack::BarrierAck;
use crate::future_rows::{EpochPolicies, EventTimeGuard, FutureRowsAction, FutureRowsPolicy};
use crate::watermark::floor_to_ms;

/// The watermark of a continuous source task over its splits (see the module docs).
#[derive(Debug)]
pub struct WatermarkAssigner {
    /// Its policy is the open epoch's.
    guard: EventTimeGuard,
    policies: EpochPolicies,
    delay_us: i64,
    idle_after: Option<Duration>,
    /// The values of a checkpoint, each used when its split is assigned.
    seeds: BTreeMap<SourceSplit, (i64, InputState)>,
    splits: BTreeMap<SourceSplit, (i64, InputState)>,
    /// The highest value of the splits that ended.
    ended_us: i64,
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
        guard.policy = guard.policy.map(counted);
        let start = (i64::MIN, InputState::Active);
        Self {
            guard,
            policies: EpochPolicies::new(guard.policy, BTreeMap::new()),
            delay_us: delay_ms.saturating_mul(1_000),
            idle_after: None,
            seeds: BTreeMap::new(),
            splits: BTreeMap::new(),
            ended_us: i64::MIN,
            epoch_time_us: 0,
            forwarded: start,
            emitted: start,
        }
    }

    /// The same assigner, whose splits start at the values of a checkpoint
    /// ([`Manifest::split_watermarks`](crate::Manifest::split_watermarks)). Splits of other tasks
    /// may be in `seeds`; they are not used. An idle split stays idle until it has rows.
    #[must_use]
    pub fn with_seeds(mut self, seeds: BTreeMap<SourceSplit, (i64, InputState)>) -> Self {
        self.seeds = seeds;
        self
    }

    /// The same assigner, where the epochs in `replayed` have a future-row limit of their own.
    #[must_use]
    pub(crate) fn with_replayed_policies(
        mut self,
        replayed: BTreeMap<EpochId, Option<FutureRowsPolicy>>,
    ) -> Self {
        let replayed = (replayed.into_iter())
            .map(|(epoch, policy)| (epoch, policy.map(counted)))
            .collect();
        self.policies = EpochPolicies::new(self.guard.policy, replayed);
        self
    }

    /// The same assigner, where a split without rows for `after` no longer holds the watermark
    /// back. Its next rows may be late.
    #[must_use]
    pub fn with_idle_after(mut self, after: Duration) -> Self {
        self.idle_after = Some(after);
        self
    }

    /// The epoch `id` stamped `epoch_time_us` starts, and the task reads `assigned` too from here on.
    pub(super) fn start_epoch<'a>(
        &mut self,
        (id, epoch_time_us): (EpochId, i64),
        assigned: impl IntoIterator<Item = &'a SourceSplit>,
    ) {
        self.epoch_time_us = epoch_time_us;
        self.guard.policy = self.policies.of(id);
        for split in assigned {
            if !self.splits.contains_key(split) {
                let start = self
                    .seeds
                    .remove(split)
                    .unwrap_or((i64::MIN, InputState::Active));
                self.splits.insert(split.clone(), start);
            }
        }
        self.merge();
    }

    /// Counts the event times of `batch`, read from `split`.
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
            return Err(internal(&format!("rows of {split:?}, which is not read")));
        };
        if stats.count > 0 {
            *value = (*value).max(floor_to_ms(stats.max_us).saturating_sub(self.delay_us));
        }
        *state = InputState::Active;
        self.merge();
        Ok(())
    }

    /// Nothing was there to read from `split` at `now`, nor at any read since `since`.
    pub(super) fn found_nothing(&mut self, split: &SourceSplit, since: Instant, now: Instant) {
        let idle = self
            .idle_after
            .is_some_and(|after| now.saturating_duration_since(since) >= after);
        if idle && let Some((_, state)) = self.splits.get_mut(split) {
            *state = InputState::Idle;
            self.merge();
        }
    }

    /// `split` has no more rows, ever.
    pub(super) fn end_split(&mut self, split: &SourceSplit) {
        if let Some((value, _)) = self.splits.remove(split) {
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

    /// The value of each split that has not ended, for the task's ack.
    pub(super) fn split_watermarks(&self) -> Vec<(SourceSplit, i64, InputState)> {
        self.splits
            .iter()
            .map(|(split, &(value, state))| (split.clone(), value, state))
            .collect()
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
        self.forwarded = (self.forwarded.0.max(value), state);
    }
}

/// `policy` as far as the statistics go: `Ignore` has those of `SideOutput` without building the
/// batches.
fn counted(policy: FutureRowsPolicy) -> FutureRowsPolicy {
    match policy.action {
        FutureRowsAction::SideOutput => FutureRowsPolicy {
            action: FutureRowsAction::Ignore,
            ..policy
        },
        FutureRowsAction::Ignore | FutureRowsAction::Cap => policy,
    }
}

/// The value of each split in the acks of one epoch, for its manifest
/// ([`Manifest::split_watermarks`](crate::Manifest::split_watermarks)).
///
/// # Errors
/// `INTERNAL_ERROR` when two acks hold the same split: one of the tasks no longer reads it, and
/// its value is old.
pub fn split_watermarks_of<'a>(
    acks: impl IntoIterator<Item = &'a BarrierAck>,
) -> Result<BTreeMap<SourceSplit, (i64, InputState)>, KrishivError> {
    let mut values = BTreeMap::new();
    for ack in acks {
        for (split, value, state) in &ack.split_watermarks {
            if values.insert(split.clone(), (*value, *state)).is_some() {
                return Err(internal(&format!(
                    "two tasks acked {split:?} in epoch {}",
                    ack.epoch.0
                )));
            }
        }
    }
    Ok(values)
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("split watermarks: {what}"),
    }
    .into()
}
