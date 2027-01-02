// SPDX-License-Identifier: Apache-2.0
//! The coordinator's cadences and bounds (S0 §2.4, S2 §4.3), read once from a run's fixed confs:
//! the barrier interval `krishiv.stream.epochInterval` (continuous; epoch-batched runs use their
//! trigger's interval), the checkpoint interval `krishiv.checkpointInterval` (a time rule, S3-B:
//! [`CheckpointTimer`]), the lake commit grouping `krishiv.stream.commitEveryCheckpoints`, the
//! bound `krishiv.stream.maxInFlightCheckpoints` (R11), `krishiv.stream.maxEpochAttempts` and
//! `krishiv.stream.cancelGracePeriod` (R17),
//! `krishiv.stream.recovery.closeTimeout` (R16 (a)), and
//! `krishiv.stream.sinkCommitRetryTimeout`. Epoch-batched: every barrier is a checkpoint barrier,
//! as Spark commits each micro-batch.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::config::{
    ConfigEntry, ConfigValue, STREAM_CANCEL_GRACE_PERIOD, STREAM_CHECKPOINT_INTERVAL,
    STREAM_COMMIT_EVERY_CHECKPOINTS, STREAM_EPOCH_INTERVAL, STREAM_MAX_EPOCH_ATTEMPTS,
    STREAM_MAX_IN_FLIGHT_CHECKPOINTS, STREAM_RECOVERY_CLOSE_TIMEOUT,
    STREAM_SINK_COMMIT_RETRY_TIMEOUT,
};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_exec::exchange::stream::BarrierKind;

use super::adapt::{CheckpointTimer, epoch_batched_adapts, epoch_ceiling};

/// How a run cuts its epochs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    /// Epoch-batched (a processing-time trigger): epochs are cut at the trigger's interval and
    /// every barrier is a checkpoint barrier.
    EpochBatched {
        /// The trigger's interval (zero: the next epoch starts as soon as the last one ends).
        trigger: Duration,
    },
    /// Continuous: epochs are cut at `krishiv.stream.epochInterval`, checkpoints by time.
    Continuous,
}

/// A run's cadences and bounds, fixed when it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cadence {
    /// The run's profile.
    pub profile: Profile,
    /// The base barrier interval: the trigger's (epoch-batched) or `krishiv.stream.epochInterval`.
    pub epoch_interval: Duration,
    /// The longest interval adaptive epochs grow to; `epoch_interval` when the run does not adapt.
    pub epoch_ceiling: Duration,
    /// `krishiv.checkpointInterval` (continuous only; epoch-batched checkpoints every barrier).
    pub checkpoint_interval: Duration,
    /// `krishiv.stream.commitEveryCheckpoints`: checkpoints per lake commit group (at least 1).
    pub commit_every: u32,
    /// `krishiv.stream.maxInFlightCheckpoints` (R11, at least 1).
    pub max_in_flight_checkpoints: u32,
    /// `krishiv.stream.maxEpochAttempts` (R17, at least 1).
    pub max_epoch_attempts: u32,
    /// `krishiv.stream.cancelGracePeriod` (R17).
    pub cancel_grace_period: Duration,
    /// `krishiv.stream.recovery.closeTimeout` (R16 (a)).
    pub close_timeout: Duration,
    /// `krishiv.stream.sinkCommitRetryTimeout` (zero: a failed sink commit is not repeated).
    pub commit_retry: Duration,
}

impl Cadence {
    /// The cadences of a run of `profile` from its fixed confs (keys absent take their defaults).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when a value does not parse, is out of its range, or an
    /// interval is zero; `krishiv.stream.maxEpochInterval` as [`epoch_ceiling`] refuses it.
    pub fn from_conf(
        conf: &BTreeMap<String, String>,
        profile: Profile,
    ) -> Result<Self, KrishivError> {
        let checkpoint_interval = positive_duration(conf, &STREAM_CHECKPOINT_INTERVAL)?;
        let (epoch_interval, epoch_ceiling) = match profile {
            Profile::Continuous => {
                let base = positive_duration(conf, &STREAM_EPOCH_INTERVAL)?;
                (base, epoch_ceiling(conf, base, checkpoint_interval)?)
            }
            Profile::EpochBatched { trigger } => {
                // Every barrier is a checkpoint, so the checkpoint interval does not bound it.
                let ceiling = if epoch_batched_adapts(conf)? {
                    epoch_ceiling(conf, trigger, Duration::MAX)?
                } else {
                    trigger
                };
                (trigger, ceiling)
            }
        };
        Ok(Self {
            profile,
            epoch_interval,
            epoch_ceiling,
            checkpoint_interval,
            commit_every: count(conf, &STREAM_COMMIT_EVERY_CHECKPOINTS)?,
            max_in_flight_checkpoints: count(conf, &STREAM_MAX_IN_FLIGHT_CHECKPOINTS)?,
            max_epoch_attempts: count(conf, &STREAM_MAX_EPOCH_ATTEMPTS)?,
            cancel_grace_period: duration(conf, &STREAM_CANCEL_GRACE_PERIOD)?,
            close_timeout: duration(conf, &STREAM_RECOVERY_CLOSE_TIMEOUT)?,
            commit_retry: duration(conf, &STREAM_SINK_COMMIT_RETRY_TIMEOUT)?,
        })
    }

    /// The run's barrier kinds, counting from its start.
    pub fn barriers(&self) -> BarrierKinds {
        match self.profile {
            Profile::EpochBatched { .. } => BarrierKinds { timer: None },
            Profile::Continuous => BarrierKinds {
                timer: Some(CheckpointTimer::new(self.checkpoint_interval)),
            },
        }
    }

    /// The run's lake commit grouping, counting from its start (or its restored manifest).
    pub fn commit_groups(&self) -> CommitGroups {
        CommitGroups {
            every: self.commit_every,
            open: 0,
        }
    }
}

/// Picks each barrier's kind: every barrier in an epoch-batched run, by time in a continuous one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BarrierKinds {
    timer: Option<CheckpointTimer>,
}

impl BarrierKinds {
    /// The kind of the barrier injected at `at` (time since the run started, on the
    /// coordinator's clock). The coordinator writes it into the epoch record, so a replay of the
    /// epoch uses the same kind.
    pub fn kind(&mut self, at: Duration) -> BarrierKind {
        match self.timer.as_mut().map(|timer| timer.is_checkpoint(at)) {
            Some(false) => BarrierKind::EpochOnly,
            Some(true) | None => BarrierKind::Checkpoint,
        }
    }
}

/// Groups durable checkpoints into lake commits of `commitEveryCheckpoints` each (one grouping
/// for every sink of the query, S0 §2.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitGroups {
    every: u32,
    open: u32,
}

impl CommitGroups {
    /// Checkpoints per group.
    #[must_use]
    pub fn every(&self) -> u32 {
        self.every
    }

    /// Counts a checkpoint whose manifest became durable; true when it closes a group, which the
    /// coordinator then commits.
    pub fn durable(&mut self) -> bool {
        self.open += 1;
        if self.open >= self.every {
            self.open = 0;
            true
        } else {
            false
        }
    }

    /// Checkpoints counted into the open group.
    pub fn open(&self) -> u32 {
        self.open
    }

    /// Closes the open group early (a retry or a stop commits what it has, S0 §2.7); true when
    /// it held a checkpoint.
    pub fn close(&mut self) -> bool {
        std::mem::take(&mut self.open) > 0
    }
}

fn duration(
    conf: &BTreeMap<String, String>,
    entry: &ConfigEntry,
) -> Result<Duration, KrishivError> {
    match conf.get(entry.key) {
        None => Ok(entry
            .default
            .as_ref()
            .and_then(ConfigValue::as_duration)
            .unwrap_or_default()),
        Some(raw) => entry
            .parse(entry.key, raw)?
            .as_duration()
            .ok_or_else(|| invalid(entry, raw, "it is no duration")),
    }
}

fn positive_duration(
    conf: &BTreeMap<String, String>,
    entry: &ConfigEntry,
) -> Result<Duration, KrishivError> {
    let value = duration(conf, entry)?;
    if value.is_zero() {
        let raw = conf.get(entry.key).map_or("0", String::as_str);
        return Err(invalid(entry, raw, "it must be above zero"));
    }
    Ok(value)
}

fn count(conf: &BTreeMap<String, String>, entry: &ConfigEntry) -> Result<u32, KrishivError> {
    let (raw, value) = match conf.get(entry.key) {
        None => ("", entry.default.as_ref().and_then(ConfigValue::as_int)),
        Some(raw) => (raw.as_str(), entry.parse(entry.key, raw)?.as_int()),
    };
    value
        .and_then(|n| u32::try_from(n).ok())
        .filter(|n| *n >= 1)
        .ok_or_else(|| invalid(entry, raw, "it must be a count of at least 1"))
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
