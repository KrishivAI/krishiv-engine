// SPDX-License-Identifier: Apache-2.0
//! Spark's trigger surface and the profile a run takes from it (S4 §1, ADR 0015 §2):
//! [`StreamTrigger`] is the trigger as the user gave it, [`Profile`] what the coordinator runs.
//! A `writeStream` with no trigger is `ProcessingTime(0)`, as in Spark (observable batch ids).
//! [`RunTrigger`] is what a run is given: a Spark trigger, or `krishiv.mode=continuous`, which has
//! none.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::error::{
    InvalidStreamingRealTimeModeTriggerInterval, KrishivError, KrishivInvalidConfigValue,
    KrishivStreamModeConflict, KrishivStreamRealTimeBatchDuration, LegacyErrorTemp3262,
};
use krishiv_types::stream::ProfileKind;

use crate::coordinator::cadence::{self, Cadence};

/// Microseconds in a day: Spark counts a trigger's days as 24 hours.
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// A streaming query's trigger, as the user gave it (Spark 4.2.0 `Trigger`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTrigger {
    /// `Trigger.ProcessingTime(interval)`; also "no trigger set" (`ProcessingTime(0)`).
    ProcessingTime {
        /// The interval, milliseconds (0: the next batch starts as soon as the last ends).
        interval_ms: u64,
    },
    /// `Trigger.Once` (deprecated since Spark 3.4.0).
    Once,
    /// `Trigger.AvailableNow`.
    AvailableNow,
    /// The legacy `Trigger.Continuous(interval)`: the interval is the epoch length.
    Continuous {
        /// The interval, milliseconds.
        interval_ms: u64,
    },
    /// `Trigger.RealTime(batchDuration)`.
    RealTime {
        /// The batch duration, milliseconds (positive, [`StreamTrigger::real_time`]).
        batch_duration_ms: u64,
    },
}

impl Default for StreamTrigger {
    /// No trigger set: Spark's `ProcessingTime(0)` (`DataStreamWriter`).
    fn default() -> Self {
        Self::ProcessingTime { interval_ms: 0 }
    }
}

impl StreamTrigger {
    /// The trigger's name in Spark's API.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::ProcessingTime { .. } => "Trigger.ProcessingTime",
            Self::Once => "Trigger.Once",
            Self::AvailableNow => "Trigger.AvailableNow",
            Self::Continuous { .. } => "Trigger.Continuous",
            Self::RealTime { .. } => "Trigger.RealTime",
        }
    }

    /// `Trigger.RealTime(batch_duration_ms)`: Spark's construction check
    /// `require(batchDurationMs > 0, "the batch duration should not be negative")`, raised by the
    /// `trigger(realTime=...)` call itself, with that text even for 0 (Spark 4.2.0 run, GOLD-S
    /// `1.realTime_argument`). The `minBatchDuration` check is `start()`'s.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_REAL_TIME_BATCH_DURATION`, Spark's `IllegalArgumentException` text
    /// ("requirement failed: the batch duration should not be negative"), for a duration that is
    /// not positive.
    pub fn real_time(batch_duration_ms: i64) -> Result<Self, KrishivError> {
        match u64::try_from(batch_duration_ms) {
            Ok(ms) if ms > 0 => Ok(Self::RealTime {
                batch_duration_ms: ms,
            }),
            _ => Err(KrishivStreamRealTimeBatchDuration {}.into()),
        }
    }

    /// A trigger's interval text in milliseconds, as Spark's `Triggers.convert`: calendar-interval
    /// text without months, days of 24 hours, microseconds truncated. The sign is the caller's to
    /// check.
    ///
    /// # Errors
    /// `INVALID_INTERVAL_FORMAT.*` for text that is no interval, `_LEGACY_ERROR_TEMP_3262` for one
    /// with months or years.
    pub fn parse_interval_ms(text: &str) -> Result<i64, KrishivError> {
        let (interval, _) = krishiv_types::interval_parse::parse_string(text)?;
        if interval.months != 0 {
            return Err(LegacyErrorTemp3262 {
                interval: text.to_owned(),
            }
            .into());
        }
        // In 128 bits the sum cannot overflow, and in milliseconds it always fits 64.
        let micros =
            i128::from(interval.days) * i128::from(MICROS_PER_DAY) + i128::from(interval.micros);
        Ok(i64::try_from(micros / 1000).unwrap_or(i64::MAX))
    }
}

/// `spark.sql.streaming.realTimeMode.minBatchDuration`'s default (Spark 4.2.0: `5000ms`).
const MIN_BATCH_DURATION_MS: i64 = 5_000;

impl StreamTrigger {
    /// The trigger checks `start()` makes, synchronously, before every other check (S4 §1):
    /// `RealTime(d)` with `d` below `spark.sql.streaming.realTimeMode.minBatchDuration` is
    /// `INVALID_STREAMING_REAL_TIME_MODE_TRIGGER_INTERVAL`; equal to the minimum is accepted
    /// (GOLD-S `1.realTime_4999ms_at_start`). A value of the key that does not parse as a time
    /// keeps the default: Spark refuses it when it is set, before any query starts. A negative one
    /// is a value like any other in Spark, and no duration is below it.
    ///
    /// # Errors
    /// `INVALID_STREAMING_REAL_TIME_MODE_TRIGGER_INTERVAL` as above.
    pub fn check_at_start(self, settings: &BTreeMap<String, String>) -> Result<(), KrishivError> {
        let Self::RealTime { batch_duration_ms } = self else {
            return Ok(());
        };
        let min_ms = settings
            .get("spark.sql.streaming.realTimeMode.minBatchDuration")
            .and_then(|v| spark_time_ms(v))
            .unwrap_or(MIN_BATCH_DURATION_MS);
        if i64::try_from(batch_duration_ms).is_ok_and(|d| d < min_ms) {
            return Err(InvalidStreamingRealTimeModeTriggerInterval {
                interval: batch_duration_ms.to_string(),
                min_batch_duration: min_ms.to_string(),
            }
            .into());
        }
        Ok(())
    }
}

/// A Spark `timeConf` value in milliseconds units (`spark_time_ms`) that is not negative. `None`
/// when it does not parse or is negative.
#[must_use]
pub fn spark_time(value: &str) -> Option<Duration> {
    let ms = u64::try_from(spark_time_ms(value)?).ok()?;
    Some(Duration::from_millis(ms))
}

/// A Spark `timeConf` value in whole milliseconds (`JavaUtils.timeStringAs`, Spark 4.2.0): a whole
/// number, negative or not, with an optional unit `us`, `ms`, `s`, `m`/`min`, `h` or `d`; no unit
/// is milliseconds. As Java's `TimeUnit.convert`, microseconds truncate towards zero (`250us` is 0)
/// and a value past the range is its end. `None` when it does not parse.
fn spark_time_ms(value: &str) -> Option<i64> {
    let v = value.trim().to_ascii_lowercase();
    let unsigned = v.strip_prefix('-').unwrap_or(&v);
    let digits = unsigned
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(unsigned.len());
    let (n, unit) = v.split_at(v.len() - unsigned.len() + digits);
    let n: i64 = n.parse().ok()?;
    let ms = match unit {
        "us" => n / 1_000,
        "" | "ms" => n,
        "s" => n.saturating_mul(1_000),
        "m" | "min" => n.saturating_mul(60_000),
        "h" => n.saturating_mul(3_600_000),
        "d" => n.saturating_mul(86_400_000),
        _ => return None,
    };
    Some(ms)
}

/// The option of a `writeStream` that names its profile (S4 §1).
pub const MODE_OPTION: &str = "krishiv.mode";

/// The setting that says what `krishiv.mode=triggered` runs without a trigger.
pub const TRIGGERED_KIND: &str = "krishiv.stream.triggeredKind";

/// What starts a run's epochs: a Spark trigger, or none for `krishiv.mode=continuous` (S4 §1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunTrigger {
    /// A Spark trigger, with Spark's rules.
    Spark(StreamTrigger),
    /// `krishiv.mode=continuous` without a trigger: epochs and checkpoints by
    /// `krishiv.stream.epochInterval` and `krishiv.checkpointInterval`, and no Spark refusals.
    Continuous,
}

impl From<StreamTrigger> for RunTrigger {
    fn from(trigger: StreamTrigger) -> Self {
        Self::Spark(trigger)
    }
}

impl Default for RunTrigger {
    fn default() -> Self {
        Self::Spark(StreamTrigger::default())
    }
}

impl RunTrigger {
    /// The trigger of a query whose user set `explicit`, or none, and `mode` as its
    /// [`MODE_OPTION`]. `triggered_kind` is [`TRIGGERED_KIND`]'s value, read only for
    /// `triggered` without a trigger.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_MODE_CONFLICT` for a trigger of another profile than `mode`,
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a `mode` or a `triggered_kind` that does not exist.
    pub fn choose(
        explicit: Option<StreamTrigger>,
        mode: Option<&str>,
        triggered_kind: Option<&str>,
    ) -> Result<Self, KrishivError> {
        let Some(text) = mode else {
            return Ok(explicit.unwrap_or_default().into());
        };
        let mode = match text.to_ascii_lowercase().as_str() {
            "continuous" => ProfileKind::Continuous,
            "epoch-batched" => ProfileKind::EpochBatched,
            "triggered" => ProfileKind::Triggered,
            _ => {
                return Err(invalid(
                    MODE_OPTION,
                    text,
                    "use 'continuous', 'epoch-batched' or 'triggered'",
                ));
            }
        };
        if let Some(trigger) = explicit {
            return if Profile::of_trigger(trigger, Duration::ZERO).kind() == mode {
                Ok(trigger.into())
            } else {
                Err(KrishivStreamModeConflict {
                    mode: text.to_owned(),
                    trigger: trigger.name().to_owned(),
                }
                .into())
            };
        }
        match mode {
            ProfileKind::Continuous => Ok(Self::Continuous),
            ProfileKind::EpochBatched => Ok(Self::default()),
            ProfileKind::Triggered => match triggered_kind {
                None => Ok(StreamTrigger::AvailableNow.into()),
                Some(kind) if kind.eq_ignore_ascii_case("availableNow") => {
                    Ok(StreamTrigger::AvailableNow.into())
                }
                Some(kind) if kind.eq_ignore_ascii_case("once") => Ok(StreamTrigger::Once.into()),
                Some(kind) => Err(invalid(
                    TRIGGERED_KIND,
                    kind,
                    "use 'availableNow' or 'once'",
                )),
            },
        }
    }

    /// [`StreamTrigger::check_at_start`]; `krishiv.mode=continuous` has nothing to check.
    ///
    /// # Errors
    /// Those of [`StreamTrigger::check_at_start`].
    pub fn check_at_start(self, settings: &BTreeMap<String, String>) -> Result<(), KrishivError> {
        match self {
            Self::Spark(trigger) => trigger.check_at_start(settings),
            Self::Continuous => Ok(()),
        }
    }

    /// Whether the run ends by itself, at the offsets that exist when it starts.
    #[must_use]
    pub fn bounded(self) -> bool {
        matches!(
            self,
            Self::Spark(StreamTrigger::Once | StreamTrigger::AvailableNow)
        )
    }

    /// Whether records flow as they come, so the query has no micro-batches.
    #[must_use]
    pub fn continuous(self) -> bool {
        matches!(
            self,
            Self::Continuous
                | Self::Spark(StreamTrigger::RealTime { .. } | StreamTrigger::Continuous { .. })
        )
    }

    /// The profile of the run, with the intervals of `settings` for `krishiv.mode=continuous`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for an interval setting that is not valid.
    pub fn profile(self, settings: &BTreeMap<String, String>) -> Result<Profile, KrishivError> {
        match self {
            // The floor only sizes a legacy continuous trigger, which no run takes yet.
            Self::Spark(trigger) => Ok(Profile::of_trigger(trigger, Duration::ZERO)),
            Self::Continuous => {
                let cadence = Cadence::from_conf(settings, cadence::Profile::Continuous)?;
                Ok(Profile::Continuous {
                    epoch_interval: cadence.epoch_interval,
                    checkpoint_interval: cadence.checkpoint_interval,
                    spark: ContinuousParity::Krishiv,
                })
            }
        }
    }
}

fn invalid(key: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{key}\""),
        reason: reason.to_owned(),
    }
    .into()
}

/// Which kind of triggered run (S4 §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggeredKind {
    /// One epoch with everything available, read limits ignored (S4 §3.1).
    Once,
    /// Epochs by the sources' read limits up to targets fixed at the run's start (S4 §3.2).
    AvailableNow,
}

/// Which refusals and progress rules a continuous run follows (S4 §6, §7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContinuousParity {
    /// `Trigger.RealTime`: Spark's real-time mode checks.
    RealTime,
    /// The legacy `Trigger.Continuous`.
    LegacyContinuous,
    /// Krishiv's own entry points (`krishiv.mode=continuous`, SQL DDL): no Spark refusals.
    Krishiv,
}

/// What the coordinator runs (S0 §2.5): a parameter of the coordinator and the sources, never of
/// operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    /// Records flow at once; epochs and checkpoints by time (S4 §4).
    Continuous {
        /// The barrier interval.
        epoch_interval: Duration,
        /// The checkpoint interval.
        checkpoint_interval: Duration,
        /// Which Spark rules apply.
        spark: ContinuousParity,
    },
    /// A processing-time trigger: epochs on a wall-clock grid of `interval` (S4 §2).
    EpochBatched {
        /// The trigger's interval (zero: back to back).
        interval: Duration,
    },
    /// `Once` or `AvailableNow`: epochs up to a target, then the query ends (S4 §3).
    Triggered(TriggeredKind),
}

impl Profile {
    /// The profile of a Spark trigger (S4 §1's table). `RealTime(d)` and `Continuous(x)` fix
    /// epoch = checkpoint = their interval; a legacy `Continuous(0)` ("as fast as possible")
    /// takes `epoch_interval_floor`, `krishiv.stream.epochInterval`'s value, since an epoch is at
    /// least one barrier round trip (documented).
    #[must_use]
    pub fn of_trigger(trigger: StreamTrigger, epoch_interval_floor: Duration) -> Self {
        match trigger {
            StreamTrigger::ProcessingTime { interval_ms } => Self::EpochBatched {
                interval: Duration::from_millis(interval_ms),
            },
            StreamTrigger::Once => Self::Triggered(TriggeredKind::Once),
            StreamTrigger::AvailableNow => Self::Triggered(TriggeredKind::AvailableNow),
            StreamTrigger::RealTime { batch_duration_ms } => {
                let d = Duration::from_millis(batch_duration_ms);
                Self::Continuous {
                    epoch_interval: d,
                    checkpoint_interval: d,
                    spark: ContinuousParity::RealTime,
                }
            }
            StreamTrigger::Continuous { interval_ms } => {
                let x = if interval_ms == 0 {
                    epoch_interval_floor
                } else {
                    Duration::from_millis(interval_ms)
                };
                Self::Continuous {
                    epoch_interval: x,
                    checkpoint_interval: x,
                    spark: ContinuousParity::LegacyContinuous,
                }
            }
        }
    }

    /// The kind each record of the run names (S4 §1).
    #[must_use]
    pub fn kind(self) -> ProfileKind {
        match self {
            Self::Continuous { .. } => ProfileKind::Continuous,
            Self::EpochBatched { .. } => ProfileKind::EpochBatched,
            Self::Triggered(_) => ProfileKind::Triggered,
        }
    }
}

#[cfg(test)]
mod tests;
