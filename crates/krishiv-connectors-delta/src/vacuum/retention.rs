// SPDX-License-Identifier: Apache-2.0
//! VACUUM's retention horizon (`design/0.4-delta-D1.md` §3.1 items 4-5): the `RETAIN` argument,
//! delta-spark's rule that ignores it, and the safety check (`VacuumCommand.gc` and
//! `checkRetentionPeriodSafety`, delta-spark 4.4.1 `VacuumCommand.scala:179-196, 757-774`).

use krishiv_common::error::{
    DeltaVacuumRetentionPeriodNegative, DeltaVacuumRetentionPeriodTooShort, KrishivError,
    KrishivUnsupportedFeature,
};
use krishiv_types::interval_parse::parse_string;

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

/// The table property the horizon comes from.
pub const RETENTION_PROPERTY: &str = "delta.deletedFileRetentionDuration";

/// delta-spark's default `delta.deletedFileRetentionDuration`: `interval 1 week`.
pub const DEFAULT_RETENTION_MS: i64 = 7 * 24 * HOUR_MS;

/// The table's retention in milliseconds from its raw [`RETENTION_PROPERTY`] (unset: one week), by
/// delta-spark's rule (`DeltaConfigs.parseCalendarInterval`, then `getMilliSeconds`): trimmed, any
/// case, the word `interval` optional, several units. The kernel's parsed property is not used: it
/// takes one lowercase `interval <n> <unit>` only, stops after the first unit and drops any other
/// value without an error.
///
/// # Errors
/// Spark's `INVALID_INTERVAL_FORMAT.*` for a value that does not parse;
/// `KRISHIV_UNSUPPORTED_FEATURE` for one with months or below zero (delta-spark's validation
/// refuses both). Never the default: a shorter horizon than the table asks for deletes files it
/// still needs.
pub fn table_ms(property: Option<&str>) -> Result<i64, KrishivError> {
    let Some(text) = property else {
        return Ok(DEFAULT_RETENTION_MS);
    };
    let lower = text.trim().to_lowercase();
    let interval = if lower.starts_with("interval ") {
        parse_string(&lower)?.0
    } else {
        parse_string(&format!("interval {lower}"))?.0
    };
    let ms = i64::from(interval.days)
        .saturating_mul(DAY_MS)
        .saturating_add(interval.micros / 1_000);
    if interval.months != 0 || ms < 0 {
        return Err(KrishivUnsupportedFeature {
            feature: format!(
                "VACUUM of a table with `{RETENTION_PROPERTY}` = `{text}` (months or a negative \
                 duration)"
            ),
        }
        .into());
    }
    Ok(ms)
}

/// The confs the horizon reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionConf {
    /// `spark.databricks.delta.retentionDurationCheck.enabled` (default true).
    pub check: bool,
    /// `spark.databricks.delta.vacuum.retentionWindowIgnore.enabled` (default true).
    pub ignore_window: bool,
}

impl Default for RetentionConf {
    fn default() -> Self {
        Self {
            check: true,
            ignore_window: true,
        }
    }
}

/// The `RETAIN h HOURS` value used, in milliseconds: `TimeUnit.HOURS.toMillis(math.round(h))`
/// (Java's half-up rounding, `NaN` as 0, both steps saturating), `None` when no value was given
/// or the conf ignores it (any value whose millis are not 0).
#[must_use]
pub fn specified_ms(hours: Option<f64>, conf: RetentionConf) -> Option<i64> {
    let ms = java_round(hours?).saturating_mul(HOUR_MS);
    (!conf.ignore_window || ms == 0).then_some(ms)
}

/// delta-spark's safety check of `specified` against the table's retention `table_ms`.
///
/// # Errors
/// `DELTA_VACUUM_RETENTION_PERIOD_NEGATIVE` for a negative value;
/// `DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT` (the table's hours, rounded up) for one below the
/// table's, while the check is on.
pub fn check(
    specified: Option<i64>,
    table_ms: i64,
    conf: RetentionConf,
) -> Result<(), KrishivError> {
    if specified.is_some_and(|ms| ms < 0) {
        return Err(DeltaVacuumRetentionPeriodNegative {}.into());
    }
    if conf.check && specified.is_some_and(|ms| ms < table_ms) {
        let mut hours = table_ms / HOUR_MS;
        if hours.saturating_mul(HOUR_MS) < table_ms {
            hours += 1;
        }
        return Err(DeltaVacuumRetentionPeriodTooShort {
            configured_retention_hours: hours.to_string(),
        }
        .into());
    }
    Ok(())
}

/// The cut (`deleteBeforeTimestamp`) at the clock reading `now_ms`: `now − specified`, else
/// `now − table_ms` (`Snapshot.minFileRetentionTimestamp`).
#[must_use]
pub fn cut_ms(now_ms: i64, specified: Option<i64>, table_ms: i64) -> i64 {
    now_ms.saturating_sub(specified.unwrap_or(table_ms))
}

/// Java's `Math.round(double)`: `floor(x + 0.5)` (as Java computes it, without the double
/// rounding of `x + 0.5`), `NaN` as 0, saturating at the `long` bounds.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a float-to-int `as` saturates and maps NaN to 0, as Java's Math.round"
)]
fn java_round(x: f64) -> i64 {
    let floor = x.floor();
    let rounded = if x - floor >= 0.5 { floor + 1.0 } else { floor };
    rounded as i64
}
