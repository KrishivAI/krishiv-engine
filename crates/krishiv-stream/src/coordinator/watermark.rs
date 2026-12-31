// SPDX-License-Identifier: Apache-2.0
//! The coordinator's watermark tracker (S2 R6, R7; S0 §1.1, §2.2): the value per `WatermarkId` after
//! each epoch's acks, the query's global watermark, and the two values each new epoch record carries.
//!
//! Epoch-batched and triggered follow Spark 4.2.0's `WatermarkTracker.updateWatermark`: per id,
//! `max(event_time.max) - delay` over the epoch's acks with rows, kept only when it grows; an id never
//! seen counts as 0; the global is the policy (`min` or `max`) over the ids and only moves up. The
//! next record's view is `{ for_late_events: previous record's for_eviction, for_eviction: global }`
//! (`IncrementalExecution`: late rows use batch N-1's value). Continuous: per id the min over the acking
//! tasks whose assigner is neither `Idle` nor ended, never below its previous value; the global is the
//! min over the ids once each has a value, also only up, and the record holds it in both fields.
//! Spark keeps watermarks in milliseconds; so does the tracker (records and manifests take
//! microseconds, a multiple of 1,000).

use std::collections::BTreeMap;

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::InputState;
use krishiv_types::stream::{WatermarkId, WatermarkView};

use crate::ack::{BarrierAck, EventTimeStats};

/// The global watermark before any epoch moved it, milliseconds (Spark's `WatermarkTracker` starts
/// at 0; S5's goldens confirm it for pre-1970 rows).
pub const START_WATERMARK_MS: i64 = 0;

/// `spark.sql.streaming.multipleWatermarkPolicy`: how the global watermark combines the ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MultipleWatermarkPolicy {
    /// The slowest id holds the global back (`min`, Spark's default).
    #[default]
    Min,
    /// The fastest id sets the global; rows of slower ids may be dropped as late (`max`).
    Max,
}

impl MultipleWatermarkPolicy {
    /// The policy a conf value names, case ignored (Spark's `MultipleWatermarkPolicy.apply`);
    /// `None` for any other value (the config layer refuses it when it is set).
    #[must_use]
    pub fn from_conf(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("min") {
            Some(Self::Min)
        } else if name.eq_ignore_ascii_case("max") {
            Some(Self::Max)
        } else {
            None
        }
    }

    fn choose(self, values: impl Iterator<Item = i64>) -> Option<i64> {
        match self {
            Self::Min => values.min(),
            Self::Max => values.max(),
        }
    }
}

/// Which rule of R6 the tracker applies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Rule {
    /// Epoch-batched and triggered: Spark's rule, with each id's delay in milliseconds.
    EpochBatched {
        policy: MultipleWatermarkPolicy,
        delays_ms: BTreeMap<WatermarkId, i64>,
    },
    /// Continuous: the min over counted tasks; `min` policy only (S5 refuses `max` at planning).
    Continuous,
}

/// One task's ack as the tracker reads it.
#[derive(Debug, Clone, Copy)]
pub struct TaskAck<'a> {
    /// The ack of the epoch.
    pub ack: &'a BarrierAck,
    /// The task reached `End` (its last ack, R15): continuous leaves it out of the min.
    pub ended: bool,
}

/// The coordinator's watermark state across epochs (R6, R7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkTracker {
    rule: Rule,
    /// Per id, its value in milliseconds; `None` until an epoch set it.
    per_id_ms: BTreeMap<WatermarkId, Option<i64>>,
    global_ms: i64,
    /// The previous record's `for_eviction`, microseconds.
    prev_eviction_us: i64,
}

impl WatermarkTracker {
    /// A tracker for an epoch-batched or triggered query whose watermark operators have these delays
    /// (milliseconds, Spark's `EventTimeWatermark.getDelayMs`).
    #[must_use]
    pub fn epoch_batched(
        policy: MultipleWatermarkPolicy,
        delays_ms: BTreeMap<WatermarkId, i64>,
    ) -> Self {
        let per_id_ms = delays_ms.keys().map(|id| (*id, None)).collect();
        Self::with(Rule::EpochBatched { policy, delays_ms }, per_id_ms)
    }

    /// A tracker for a continuous query with these watermark ids.
    #[must_use]
    pub fn continuous(ids: impl IntoIterator<Item = WatermarkId>) -> Self {
        let per_id_ms = ids.into_iter().map(|id| (id, None)).collect();
        Self::with(Rule::Continuous, per_id_ms)
    }

    fn with(rule: Rule, per_id_ms: BTreeMap<WatermarkId, Option<i64>>) -> Self {
        Self {
            rule,
            per_id_ms,
            global_ms: START_WATERMARK_MS,
            prev_eviction_us: ms_to_us(START_WATERMARK_MS),
        }
    }

    /// Seeds a start from the checkpoint (R7, Spark's `populateStartOffsets`: `setWatermark` only):
    /// the global is the max of the newest record's eviction value and the newest durable manifest's
    /// ([`manifest_values`](Self::manifest_values); `i64::MIN`: none); no per-id value is seeded. The next record's late-row
    /// value is the newest record's eviction value.
    pub fn restore(&mut self, newest_record: WatermarkView, manifest_global_ms: i64) {
        self.global_ms = us_to_ms(newest_record.for_eviction_us).max(manifest_global_ms);
        self.prev_eviction_us = newest_record.for_eviction_us;
        for value in self.per_id_ms.values_mut() {
            *value = None;
        }
    }

    /// Folds one epoch's acks into the per-id values and the global (R6).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when an ack names a watermark id the plan does not have (Spark: "Unknown
    /// watermark node ID").
    pub fn observe(&mut self, acks: &[TaskAck<'_>]) -> Result<(), KrishivError> {
        for task in acks {
            let ids = task
                .ack
                .event_time
                .iter()
                .map(|(id, _)| id)
                .chain(task.ack.watermarks.iter().map(|(id, _, _)| id));
            for id in ids {
                if !self.per_id_ms.contains_key(id) {
                    return Err(InternalError {
                        message: format!(
                            "task {:?} acked epoch {} with unknown watermark id {}; known ids: {:?}",
                            task.ack.task,
                            task.ack.epoch.0,
                            id.0,
                            self.per_id_ms.keys().map(|k| k.0).collect::<Vec<_>>()
                        ),
                    }
                    .into());
                }
            }
        }
        if self.per_id_ms.is_empty() {
            return Ok(());
        }
        match &self.rule {
            Rule::EpochBatched { policy, delays_ms } => {
                let policy = *policy;
                for (id, delay_ms) in delays_ms {
                    let mut stats = EventTimeStats::EMPTY;
                    for task in acks {
                        for (_, s) in task.ack.event_time.iter().filter(|(i, _)| i == id) {
                            stats.merge(s);
                        }
                    }
                    if stats.count == 0 {
                        continue;
                    }
                    // Java's long subtraction wraps; Spark's value is `max - delayMs`.
                    let new_ms = us_to_ms(stats.max_us).wrapping_sub(*delay_ms);
                    if let Some(slot) = self.per_id_ms.get_mut(id)
                        && slot.is_none_or(|prev| new_ms > prev)
                    {
                        *slot = Some(new_ms);
                    }
                }
                let chosen = policy.choose(
                    self.per_id_ms
                        .values()
                        .map(|v| v.unwrap_or(START_WATERMARK_MS)),
                );
                if let Some(chosen) = chosen
                    && chosen > self.global_ms
                {
                    self.global_ms = chosen;
                }
            }
            Rule::Continuous => {
                for (id, slot) in &mut self.per_id_ms {
                    let mut counted = acks
                        .iter()
                        .filter(|t| !t.ended)
                        .flat_map(|t| t.ack.watermarks.iter())
                        .filter(|(i, _, state)| i == id && *state != InputState::Idle)
                        .map(|(_, value_us, _)| *value_us)
                        .peekable();
                    if counted.peek().is_none() {
                        // Every task hosting it is idle or ended: the old value stays.
                        continue;
                    }
                    let values: Vec<i64> = counted.collect();
                    if values.contains(&i64::MIN) {
                        // A counted task has no value yet: the id does not move.
                        continue;
                    }
                    if let Some(min_us) = values.into_iter().min() {
                        let min_ms = us_to_ms(min_us);
                        if slot.is_none_or(|prev| min_ms > prev) {
                            *slot = Some(min_ms);
                        }
                    }
                }
                let all: Option<Vec<i64>> = self.per_id_ms.values().copied().collect();
                if let Some(min) = all.and_then(|v| v.into_iter().min())
                    && min > self.global_ms
                {
                    self.global_ms = min;
                }
            }
        }
        Ok(())
    }

    /// The global watermark, milliseconds.
    #[must_use]
    pub const fn global_ms(&self) -> i64 {
        self.global_ms
    }

    /// The global watermark in microseconds: the eviction value the next record would get.
    #[must_use]
    pub fn global_us(&self) -> i64 {
        ms_to_us(self.global_ms)
    }

    /// A manifest's `watermarks`: the global value, microseconds, under every id of the plan.
    /// Never the ids' own values: a restart restores the global alone, and under the `min`
    /// policy an id's own value may be ahead of it.
    #[must_use]
    pub fn manifest_values(&self) -> BTreeMap<WatermarkId, i64> {
        let global_us = self.global_us();
        self.per_id_ms.keys().map(|id| (*id, global_us)).collect()
    }

    /// The ids with a value, microseconds.
    #[must_use]
    pub fn per_id_us(&self) -> BTreeMap<WatermarkId, i64> {
        self.per_id_ms
            .iter()
            .filter_map(|(id, v)| v.map(|ms| (*id, ms_to_us(ms))))
            .collect()
    }

    /// The view of the next epoch record, from the acks observed so far; the next call takes this
    /// record's eviction value as its late-row value.
    pub fn next_record_view(&mut self) -> WatermarkView {
        let eviction_us = self.global_us();
        let view = match self.rule {
            Rule::EpochBatched { .. } => WatermarkView {
                for_late_events_us: self.prev_eviction_us,
                for_eviction_us: eviction_us,
            },
            Rule::Continuous => WatermarkView::both(eviction_us),
        };
        self.prev_eviction_us = eviction_us;
        view
    }
}

/// Microseconds to milliseconds, rounding down (Spark's `microsToMillis`).
const fn us_to_ms(us: i64) -> i64 {
    us.div_euclid(1_000)
}

/// Milliseconds to microseconds; saturates where Java's multiply would wrap (no real watermark is
/// within a factor of 1,000 of `i64::MAX`).
const fn ms_to_us(ms: i64) -> i64 {
    ms.saturating_mul(1_000)
}

#[cfg(test)]
mod tests;
