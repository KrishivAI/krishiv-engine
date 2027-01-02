// SPDX-License-Identifier: Apache-2.0
//! Adaptive epoch sizing (S3-B, ADR 0015 §6): the epoch grows under load. A pure policy over the
//! costs the tasks' barrier acks report, so a replay of the same acks picks the same intervals;
//! the coordinator records the chosen interval and each barrier's kind in the epoch record.
//!
//! **Policy.** The bottleneck is the task whose per-epoch work (its barrier step, alignment and
//! sink prepare) takes the largest share of the interval. Growing the epoch only helps when that
//! per-epoch work is what holds the query back, so the interval doubles when the share is above
//! [`HIGH_WATER`] **and** some task was backpressured (backpressure says the work matters; a sink
//! that is slow per row grows nothing), up to the ceiling. It halves back toward the base after
//! [`CALM_EPOCHS`] epochs in a row below [`LOW_WATER`] (hysteresis), never below the base.
//! The constants are E16's to set; S3-B ships the mechanism and its bounds.
//!
//! **Checkpoints** (amends S0 §2.4): a barrier is a checkpoint barrier when
//! `krishiv.checkpointInterval` of time has passed since the last one ([`CheckpointTimer`]), not
//! every k-th barrier, so a grown epoch does not multiply the checkpoint interval. A checkpoint
//! falls on a barrier, so the gap between two is the interval plus at most one epoch; the
//! ceiling (`krishiv.stream.maxEpochInterval`) is at most the checkpoint interval
//! ([`epoch_ceiling`]), so the gap stays under twice the interval.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::config::{
    ConfigEntry, ConfigValue, EXPERIMENTAL_STREAM_ADAPT_EPOCHS, STREAM_MAX_EPOCH_INTERVAL,
};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};

use crate::task::TaskTimes;

/// A share of the interval, as `numerator / denominator` (integers, so replays agree exactly).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Share {
    /// The numerator.
    pub numerator: u32,
    /// The denominator (above zero).
    pub denominator: u32,
}

impl Share {
    /// Whether `part` is more than this share of `whole`.
    fn exceeded_by(self, part: Duration, whole: Duration) -> bool {
        part.as_nanos() * u128::from(self.denominator)
            > whole.as_nanos() * u128::from(self.numerator)
    }

    /// Whether `part` is less than this share of `whole`.
    fn not_reached_by(self, part: Duration, whole: Duration) -> bool {
        part.as_nanos() * u128::from(self.denominator)
            < whole.as_nanos() * u128::from(self.numerator)
    }
}

/// The per-epoch share above which the epoch doubles (when a task was backpressured).
pub const HIGH_WATER: Share = Share {
    numerator: 1,
    denominator: 2,
};

/// The per-epoch share below which an epoch counts as calm.
pub const LOW_WATER: Share = Share {
    numerator: 1,
    denominator: 10,
};

/// Calm epochs in a row before the interval halves.
pub const CALM_EPOCHS: u32 = 3;

/// One task's cost in one epoch, from its barrier ack.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EpochCost {
    /// The task's per-epoch work: its barrier step (`TaskTimes::barrier_ns`), its alignment
    /// wait and its sink's prepare.
    pub per_epoch: Duration,
    /// The time the task waited to send in the epoch.
    pub backpressured: Duration,
}

impl EpochCost {
    /// The task's own part of its cost in the epoch between two readings of its meter (at the
    /// previous barrier and at this one): the barrier step's time and the time it waited to send.
    /// The barrier ack adds the alignment wait and the sink's prepare (S2's `AckBuilder`);
    /// `TaskTimes::align_ns` measures that wait and is left out here: no caller adds it yet, so
    /// the policy sizes epochs without it. A
    /// counter that went back (a restarted task's fresh meter) counts as zero, never as a wrap.
    pub fn between(before: &TaskTimes, now: &TaskTimes) -> Self {
        let delta = |a: u64, b: u64| Duration::from_nanos(b.saturating_sub(a));
        Self {
            per_epoch: delta(before.barrier_ns, now.barrier_ns),
            backpressured: delta(before.backpressured_ns, now.backpressured_ns),
        }
    }
}

/// The adaptive interval of one query: the policy's state between epochs (see the module docs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochSizer {
    base: Duration,
    ceiling: Duration,
    interval: Duration,
    calm: u32,
}

impl EpochSizer {
    /// A sizer starting at `base` (`krishiv.stream.epochInterval`) that grows up to `ceiling`
    /// (from [`epoch_ceiling`]; a ceiling below the base is the base: no growth).
    pub fn new(base: Duration, ceiling: Duration) -> Self {
        Self {
            base,
            ceiling: ceiling.max(base),
            interval: base,
            calm: 0,
        }
    }

    /// The interval of the next epoch.
    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Takes the costs of the epoch that ran with [`interval`](Self::interval), one per task
    /// that acked, and returns the interval of the next epoch.
    pub fn observe(&mut self, costs: &[EpochCost]) -> Duration {
        let bottleneck = costs
            .iter()
            .map(|c| c.per_epoch)
            .max()
            .unwrap_or(Duration::ZERO);
        let backpressured = costs.iter().any(|c| !c.backpressured.is_zero());
        if HIGH_WATER.exceeded_by(bottleneck, self.interval) && backpressured {
            self.interval = self.interval.saturating_mul(2).min(self.ceiling);
            self.calm = 0;
        } else if LOW_WATER.not_reached_by(bottleneck, self.interval) {
            self.calm += 1;
            if self.calm >= CALM_EPOCHS {
                self.interval = (self.interval / 2).max(self.base);
                self.calm = 0;
            }
        } else {
            self.calm = 0;
        }
        self.interval
    }
}

/// Which barriers are checkpoint barriers: one when the checkpoint interval has passed since the
/// last checkpoint (amends S0 §2.4's every k-th barrier, so growing epochs never stretch it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointTimer {
    every: Duration,
    last: Duration,
}

impl CheckpointTimer {
    /// A timer for `every` (`krishiv.checkpointInterval`), counting from the query's start.
    pub fn new(every: Duration) -> Self {
        Self {
            every,
            last: Duration::ZERO,
        }
    }

    /// Whether the barrier injected at `at` (time since the query started, on the coordinator's
    /// clock) is a checkpoint barrier; if so, the next interval counts from `at`.
    pub fn is_checkpoint(&mut self, at: Duration) -> bool {
        if at.saturating_sub(self.last) >= self.every {
            self.last = at;
            true
        } else {
            false
        }
    }
}

/// The ceiling of a run's epoch interval: `krishiv.stream.maxEpochInterval` from the run's fixed
/// confs, else its default lowered to `checkpoint` when that is shorter, never below `base`.
///
/// A `base` above `checkpoint` keeps the default ceiling at `base`, above `checkpoint`: the epoch
/// cannot be shorter than `base`, so it never grows and every barrier is a checkpoint barrier
/// ([`CheckpointTimer`]); a set value is then refused, since none is both at most `checkpoint`
/// and at least `base`.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when the value is no duration, or a set value is above
/// `checkpoint` (`krishiv.checkpointInterval`: a grown epoch would stretch it) or below `base`
/// (`krishiv.stream.epochInterval`).
pub fn epoch_ceiling(
    conf: &BTreeMap<String, String>,
    base: Duration,
    checkpoint: Duration,
) -> Result<Duration, KrishivError> {
    let entry = &STREAM_MAX_EPOCH_INTERVAL;
    let Some(raw) = conf.get(entry.key) else {
        let default = entry
            .default
            .as_ref()
            .and_then(ConfigValue::as_duration)
            .unwrap_or(base);
        return Ok(default.min(checkpoint).max(base));
    };
    let ceiling = entry
        .parse(entry.key, raw)?
        .as_duration()
        .ok_or_else(|| invalid(entry, raw, "it is no duration"))?;
    if ceiling > checkpoint {
        return Err(invalid(
            entry,
            raw,
            &format!("it must be at most `krishiv.checkpointInterval` ({checkpoint:?})"),
        ));
    }
    if ceiling < base {
        return Err(invalid(
            entry,
            raw,
            &format!("it must be at least `krishiv.stream.epochInterval` ({base:?})"),
        ));
    }
    Ok(ceiling)
}

/// Whether an epoch-batched run adapts its epochs (`krishiv.experimental.stream.adaptEpochs`
/// from the run's fixed confs; off by default, as the trigger interval is observable there).
/// A continuous run always adapts; a triggered one never does (its read limits bound it).
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when the value is no boolean.
pub fn epoch_batched_adapts(conf: &BTreeMap<String, String>) -> Result<bool, KrishivError> {
    let entry = &EXPERIMENTAL_STREAM_ADAPT_EPOCHS;
    match conf.get(entry.key) {
        None => Ok(false),
        Some(raw) => match entry.parse(entry.key, raw)? {
            ConfigValue::Bool(on) => Ok(on),
            _ => Err(invalid(entry, raw, "it is no boolean")),
        },
    }
}

fn invalid(entry: &ConfigEntry, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{}\"", entry.key),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
