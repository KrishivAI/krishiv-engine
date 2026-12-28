// SPDX-License-Identifier: Apache-2.0
//! The query's global event-time watermark in the epoch-batched and triggered profiles (0.4 S5
//! step A; S0 §1.1, §2.2, §2.6).
//!
//! The coordinator feeds a [`WatermarkTracker`] each aligned epoch's event-time stats from the
//! barrier acks and takes the [`WatermarkView`] of the next epoch's record from it. The rules are
//! Spark 4.2's `WatermarkTracker` and `WatermarkPropagator` (tag v4.2.0,
//! `sql/core/.../streaming/runtime/`), checked against
//! `tests/spark-golden/streaming/watermark/spark-4.2.0.json` and `spark-4.3.0.json`:
//! - a watermark operator's value is `max event time (ms) - delay`, kept only when it grows; it has
//!   no value until it sees a row;
//! - the global value starts at [`START_WATERMARK_US`] (0), combines the operators' values by the
//!   [`WatermarkPolicy`] (an operator without a value counts as 0) and never goes down;
//! - epoch e+1 filters late rows with epoch e's value and evicts with the new one, both clamped
//!   at 0 (`max(v, 0)`).
//!
//! Every value is microseconds floored to milliseconds ([`floor_to_ms`]).

use std::collections::BTreeMap;

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::{WatermarkId, WatermarkView};

use crate::ack::EventTimeStats;

/// The global watermark before any operator has a value: 1970-01-01 00:00:00 UTC (Spark's
/// `WatermarkTracker.globalWatermarkMs` starts at 0). It already filters late rows in the first
/// epoch: a window that ends at or before it is late.
pub const START_WATERMARK_US: i64 = 0;

/// Floors microseconds to a whole millisecond (`floorDiv`, Spark's `microsToMillis`), so a
/// pre-1970 value rounds down. Saturates at `i64::MIN` (no valid event time is that small).
#[must_use]
pub const fn floor_to_ms(us: i64) -> i64 {
    us.div_euclid(1_000).saturating_mul(1_000)
}

/// How the global watermark combines the watermark operators' values
/// (`spark.sql.streaming.multipleWatermarkPolicy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WatermarkPolicy {
    /// The smallest value: the global watermark moves only when every input has moved
    /// (Spark's default).
    #[default]
    Min,
    /// The largest value: the global watermark moves with the fastest input.
    Max,
}

impl WatermarkPolicy {
    /// Reads a conf value: `min` or `max` in any case (Spark lower-cases it,
    /// `MultipleWatermarkPolicy.apply`). Anything else is `None`; the config layer rejects it
    /// with `INVALID_CONF_VALUE.REQUIREMENT` when it is set.
    #[must_use]
    pub fn from_conf(value: &str) -> Option<Self> {
        if value.eq_ignore_ascii_case("min") {
            Some(Self::Min)
        } else if value.eq_ignore_ascii_case("max") {
            Some(Self::Max)
        } else {
            None
        }
    }
}

/// One watermark operator (`withWatermark`): its delay and its value so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Operator {
    delay_ms: i64,
    value_us: Option<i64>,
}

/// The global watermark of one query (S0 §1.1): a pure state machine the coordinator drives once
/// per aligned epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkTracker {
    policy: WatermarkPolicy,
    operators: BTreeMap<WatermarkId, Operator>,
    global_us: i64,
    /// The eviction value of the last view handed out: the next view's late-row value.
    last_view_us: i64,
}

impl WatermarkTracker {
    /// A tracker for a query whose watermark operators are `operators` (id, delay in
    /// milliseconds, never negative: the planner refuses a negative delay).
    #[must_use]
    pub fn new(
        policy: WatermarkPolicy,
        operators: impl IntoIterator<Item = (WatermarkId, i64)>,
    ) -> Self {
        Self {
            policy,
            operators: operators
                .into_iter()
                .map(|(id, delay_ms)| {
                    (
                        id,
                        Operator {
                            delay_ms,
                            value_us: None,
                        },
                    )
                })
                .collect(),
            global_us: START_WATERMARK_US,
            last_view_us: START_WATERMARK_US,
        }
    }

    /// Restores a tracker from a checkpoint's global value. As in Spark, the operators' own values
    /// are not restored: each starts without a value, so under [`WatermarkPolicy::Min`] the
    /// global value stays put after a restart until every operator has seen rows again
    /// (`MicroBatchExecution.scala:766-767` builds a new `WatermarkTracker` and sets only
    /// `batchWatermarkMs`; golden run `union-policy-min`, whose steps are restarts). The restored
    /// value is also the first view's late-row value.
    #[must_use]
    pub fn restore(
        policy: WatermarkPolicy,
        operators: impl IntoIterator<Item = (WatermarkId, i64)>,
        global_us: i64,
    ) -> Self {
        let mut tracker = Self::new(policy, operators);
        tracker.global_us = floor_to_ms(global_us).max(START_WATERMARK_US);
        tracker.last_view_us = tracker.global_us;
        tracker
    }

    /// The policy the tracker combines by.
    #[must_use]
    pub const fn policy(&self) -> WatermarkPolicy {
        self.policy
    }

    /// The global watermark, microseconds (a multiple of 1,000, never below 0).
    #[must_use]
    pub const fn global_us(&self) -> i64 {
        self.global_us
    }

    /// Each operator's value (progress and diagnostics); operators without a value are left out.
    #[must_use]
    pub fn values_us(&self) -> BTreeMap<WatermarkId, i64> {
        self.operators
            .iter()
            .filter_map(|(id, op)| op.value_us.map(|v| (*id, v)))
            .collect()
    }

    /// Takes one aligned epoch's event-time stats (from every ack; several entries for one
    /// operator are merged) and advances the operators and the global value. Empty stats change
    /// nothing. Returns whether the global value moved.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a stat names a watermark operator the query does not have.
    pub fn observe<'a>(
        &mut self,
        stats: impl IntoIterator<Item = &'a (WatermarkId, EventTimeStats)>,
    ) -> Result<bool, KrishivError> {
        let mut merged: BTreeMap<WatermarkId, EventTimeStats> = BTreeMap::new();
        for (id, s) in stats {
            self.operator_mut(*id)?;
            merged.entry(*id).or_default().merge(s);
        }
        for (id, s) in merged {
            if s.count == 0 {
                continue;
            }
            let op = self.operator_mut(id)?;
            let max_ms = s.max_us.div_euclid(1_000);
            let value_us = max_ms.saturating_sub(op.delay_ms).saturating_mul(1_000);
            if op.value_us.is_none_or(|prev| value_us > prev) {
                op.value_us = Some(value_us);
            }
        }
        let values = self
            .operators
            .values()
            .map(|op| op.value_us.unwrap_or(START_WATERMARK_US));
        let chosen = match self.policy {
            WatermarkPolicy::Min => values.min(),
            WatermarkPolicy::Max => values.max(),
        };
        match chosen {
            Some(v) if v > self.global_us => {
                self.global_us = v;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// The view of the next epoch's record (S0 §2.6): late rows are those at or below the
    /// previous view's eviction value, eviction and emission use the current global value.
    /// The first view is `{0, global}`.
    pub fn next_view(&mut self) -> WatermarkView {
        let view = WatermarkView {
            for_late_events_us: self.last_view_us,
            for_eviction_us: self.global_us,
        };
        self.last_view_us = self.global_us;
        view
    }

    fn operator_mut(&mut self, id: WatermarkId) -> Result<&mut Operator, KrishivError> {
        let known = self.operators.len();
        self.operators.get_mut(&id).ok_or_else(|| {
            InternalError {
                message: format!(
                    "event-time stats for watermark operator {} but the query has {known}",
                    id.0
                ),
            }
            .into()
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{START_WATERMARK_US, WatermarkPolicy, WatermarkTracker, floor_to_ms};
}
