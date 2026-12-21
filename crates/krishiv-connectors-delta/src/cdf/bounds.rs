// SPDX-License-Identifier: Apache-2.0
//! The ends of a change-data-feed read, as delta-spark resolves them (`CDCReaderBase`
//! `getVersionForCDC`, `verifyStartingVersion`, `verifyEndingVersion`).
//!
//! An end is a version or an instant. A version option that is not a `Long` is
//! `DELTA_VERSION_INVALID`; a timestamp string is Spark's non-ANSI cast in the session zone, and
//! one the cast reads as NULL is `DELTA_TIMESTAMP_INVALID`. A version key wins over its
//! timestamp key; no start at all is `DELTA_NO_START_FOR_CDC_READ`.
//!
//! On the table, a start instant is the first commit at or after it (the earliest commit for an
//! instant before the log; past the latest commit `DELTA_TIMESTAMP_GREATER_THAN_COMMIT`), an end
//! instant the last commit at or before it (before the earliest recreatable commit
//! `DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION`; past the latest commit
//! `DELTA_TIMESTAMP_GREATER_THAN_COMMIT`). Commit times are the in-commit timestamps where the
//! table has them, else the commit files' modification times made increasing (the kernel's
//! history search, delta-spark's `DeltaHistoryManager`). Two instants between the same two
//! commits read nothing; a start instant after the end instant is `DELTA_INVALID_CDC_RANGE`.

use chrono::DateTime;
use delta_kernel::history_manager::error::{LogHistoryError, NearestTimestamp};
use delta_kernel::history_manager::{HistoryCommitType, first_version_after, latest_version_as_of};
use delta_kernel::{KernelError, Snapshot};
use krishiv_common::error::{
    DeltaMultipleCdcBoundary, DeltaNoStartForCdcRead, DeltaTimestampEarlierThanCommitRetention,
    DeltaTimestampGreaterThanCommit, DeltaTimestampInvalid, DeltaVersionInvalid, KrishivError,
};
use krishiv_kernels::datetime::{FixedOffset, TimeZoneRules, ZoneRef};
use krishiv_kernels::text::spark_string_to_timestamp;

use crate::engine::DeltaEngine;
use crate::error::from_kernel;

/// The option naming the first version read.
pub const STARTING_VERSION: &str = "startingVersion";
/// The option naming the first instant read.
pub const STARTING_TIMESTAMP: &str = "startingTimestamp";
/// The option naming the last version read.
pub const ENDING_VERSION: &str = "endingVersion";
/// The option naming the last instant read.
pub const ENDING_TIMESTAMP: &str = "endingTimestamp";

/// Set (to `true`) by `table_changes` beside `startingTimestamp` when its argument is a
/// `TIMESTAMP`: delta-spark formats it as `yyyy-MM-dd HH:mm:ss.SSS`, so it is read cut to
/// milliseconds.
pub const STARTING_TIMESTAMP_MILLIS: &str = "\0startingTimestampMillis";
/// As [`STARTING_TIMESTAMP_MILLIS`], for `endingTimestamp`.
pub const ENDING_TIMESTAMP_MILLIS: &str = "\0endingTimestampMillis";

/// One end of a change-data-feed read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeBound {
    /// A table version (delta-spark keeps a `Long`: a negative one fails when its snapshot is
    /// read, `DELTA_LOG_FILE_NOT_FOUND`).
    Version(i64),
    /// An instant, microseconds since the epoch.
    Timestamp(i64),
}

impl ChangeBound {
    /// `text` as delta-spark reads a timestamp option or a string argument of `table_changes`:
    /// Spark's non-ANSI cast to `TIMESTAMP` in `zone`, a time of day on `today` (days since the
    /// epoch in `zone`).
    ///
    /// # Errors
    /// `DELTA_TIMESTAMP_INVALID` when the cast gives NULL.
    pub fn parse_timestamp(text: &str, zone: &ZoneRef, today: i32) -> Result<Self, KrishivError> {
        match spark_string_to_timestamp(text, zone, today)? {
            Some(micros) => Ok(Self::Timestamp(micros)),
            None => Err(DeltaTimestampInvalid {
                expr: string_literal_sql(text),
            }
            .into()),
        }
    }

    /// `text` as delta-spark reads a version option: a Java `Long`.
    ///
    /// # Errors
    /// `DELTA_VERSION_INVALID`.
    pub fn parse_version(text: &str) -> Result<Self, KrishivError> {
        text.parse::<i64>().map(Self::Version).map_err(|_| {
            DeltaVersionInvalid {
                version: text.to_owned(),
            }
            .into()
        })
    }
}

/// The versions or instants to read, and the session zone errors show instants in.
#[derive(Debug, Clone)]
pub struct ChangeRange {
    /// The first version or instant read.
    pub start: ChangeBound,
    /// The last version or instant read; up to the latest version when `None`, and an end
    /// version past the latest reads up to the latest.
    pub end: Option<ChangeBound>,
    /// The session zone.
    pub zone: ZoneRef,
}

impl ChangeRange {
    /// Versions `start` to `end` (the latest when `None`), instants shown in UTC.
    #[must_use]
    pub fn versions(start: i64, end: Option<i64>) -> Self {
        Self {
            start: ChangeBound::Version(start),
            end: end.map(ChangeBound::Version),
            zone: ZoneRef::Fixed(FixedOffset(0)),
        }
    }

    /// The check delta-spark makes of a catalog table read's options (`DeltaTableV2.withOptions`,
    /// `checkCDCOptionsValidity`): both starting keys, or both ending keys, are
    /// `DELTA_MULTIPLE_CDC_BOUNDARY` (a read by path takes the version key instead).
    ///
    /// # Errors
    /// `DELTA_MULTIPLE_CDC_BOUNDARY`.
    pub fn check_single_bounds(has: impl Fn(&str) -> bool) -> Result<(), KrishivError> {
        for (version, timestamp, which) in [
            (STARTING_VERSION, STARTING_TIMESTAMP, "starting"),
            (ENDING_VERSION, ENDING_TIMESTAMP, "ending"),
        ] {
            if has(version) && has(timestamp) {
                return Err(DeltaMultipleCdcBoundary {
                    starting_or_ending: which.to_owned(),
                }
                .into());
            }
        }
        Ok(())
    }

    /// The range a `readChangeFeed` read's options name. `option` looks a key up without
    /// regard to case (Spark's `CaseInsensitiveStringMap`).
    ///
    /// # Errors
    /// `DELTA_VERSION_INVALID`, `DELTA_TIMESTAMP_INVALID`, `DELTA_NO_START_FOR_CDC_READ`; the
    /// start's error before the end's.
    pub fn from_options<'a>(
        option: impl Fn(&str) -> Option<&'a str>,
        zone: ZoneRef,
        today: i32,
    ) -> Result<Self, KrishivError> {
        let bound = |version: &str,
                     timestamp: &str,
                     millis: &str|
         -> Result<Option<ChangeBound>, KrishivError> {
            if let Some(v) = option(version) {
                ChangeBound::parse_version(v).map(Some)
            } else if let Some(ts) = option(timestamp) {
                let parsed = ChangeBound::parse_timestamp(ts, &zone, today)?;
                Ok(Some(match parsed {
                    ChangeBound::Timestamp(t)
                        if option(millis).is_some_and(|v| v.eq_ignore_ascii_case("true")) =>
                    {
                        ChangeBound::Timestamp(t / 1000 * 1000)
                    }
                    other => other,
                }))
            } else {
                Ok(None)
            }
        };
        let start = bound(
            STARTING_VERSION,
            STARTING_TIMESTAMP,
            STARTING_TIMESTAMP_MILLIS,
        )?
        .ok_or_else(|| KrishivError::from(DeltaNoStartForCdcRead {}))?;
        let end = bound(ENDING_VERSION, ENDING_TIMESTAMP, ENDING_TIMESTAMP_MILLIS)?;
        Ok(Self { start, end, zone })
    }
}

/// A resolved end: its version, and the instant it was found from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Resolved {
    pub(crate) version: i64,
    pub(crate) instant: Option<i64>,
}

/// What a range resolves to on the latest snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Versions {
    /// Read `start..=end` (both checked against the latest version by the caller).
    Range(Resolved, Option<Resolved>),
    /// Two instants between the same two commits: nothing to read; the start's version (at
    /// least 1, the end's is one less).
    Empty(u64),
}

/// Resolves `range`'s instants on `latest` (on the log pool), in delta-spark's order: the start,
/// then the end, then the two instants against each other. The version checks against the
/// latest version are the caller's.
pub(crate) fn resolve(
    e: &DeltaEngine,
    latest: &Snapshot,
    range: &ChangeRange,
    label: &str,
) -> Result<Versions, KrishivError> {
    let zone = &range.zone;
    let start = match range.start {
        ChangeBound::Version(v) => Resolved {
            version: v,
            instant: None,
        },
        ChangeBound::Timestamp(t) => {
            let commit = first_version_after(latest, e, millis(t), HistoryCommitType::Published)
                .map_err(|err| history_error(&err, t, zone, label))?;
            Resolved {
                version: version_i64(commit.version),
                instant: Some(t),
            }
        }
    };
    let end = match range.end {
        None => None,
        Some(ChangeBound::Version(v)) => Some(Resolved {
            version: v,
            instant: None,
        }),
        Some(ChangeBound::Timestamp(t)) => {
            let commit = latest_version_as_of(latest, e, millis(t), HistoryCommitType::Recreatable)
                .map_err(|err| history_error(&err, t, zone, label))?;
            if commit.version == latest.version() && commit.timestamp < millis(t) {
                return Err(after_latest(t, commit.timestamp, zone));
            }
            Some(Resolved {
                version: version_i64(commit.version),
                instant: Some(t),
            })
        }
    };
    if let (
        Some(s),
        Some(Resolved {
            version: end_version,
            instant: Some(end_instant),
        }),
    ) = (start.instant, end)
        && s <= end_instant
        && end_version == start.version - 1
        && let Ok(first) = u64::try_from(start.version)
    {
        return Ok(Versions::Empty(first));
    }
    Ok(Versions::Range(start, end))
}

/// Whether both ends are instants and the start's is after the end's (delta-spark's early
/// `DELTA_INVALID_CDC_RANGE`, before the version comparison).
pub(crate) fn instants_reversed(start: Resolved, end: Option<Resolved>) -> bool {
    matches!((start.instant, end.and_then(|e| e.instant)), (Some(s), Some(e)) if s > e)
}

fn version_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// Java's `Timestamp.getTime`: milliseconds, rounded down.
fn millis(micros: i64) -> i64 {
    micros.div_euclid(1_000)
}

fn history_error(err: &KernelError, t: i64, zone: &ZoneRef, label: &str) -> KrishivError {
    if let KernelError::LogHistory(h) = err.without_backtrace()
        && let LogHistoryError::TimestampOutOfRange {
            nearest_timestamp, ..
        } = h.as_ref()
    {
        match *nearest_timestamp {
            NearestTimestamp::Latest(commit) => return after_latest(t, commit, zone),
            NearestTimestamp::Earliest(commit) => {
                let commit = commit.saturating_mul(1_000);
                return DeltaTimestampEarlierThanCommitRetention {
                    user_timestamp: java_timestamp(t, zone),
                    commit_ts: java_timestamp(commit, zone),
                    timestamp_string: seconds_string(commit, zone),
                }
                .into();
            }
            _ => {}
        }
    }
    from_kernel(err, label)
}

/// `DELTA_TIMESTAMP_GREATER_THAN_COMMIT` for instant `t` (µs) past the latest commit at
/// `commit_ms`.
fn after_latest(t: i64, commit_ms: i64, zone: &ZoneRef) -> KrishivError {
    let commit = commit_ms.saturating_mul(1_000);
    DeltaTimestampGreaterThanCommit {
        provided_timestamp: java_timestamp(t, zone),
        last_commit_timestamp: java_timestamp(commit, zone),
        maximum_timestamp: seconds_string(commit, zone),
    }
    .into()
}

/// `micros` as `java.sql.Timestamp.toString` prints it in `zone`: `yyyy-MM-dd HH:mm:ss.f`, the
/// fraction without trailing zeros but at least one digit. (Java prints in the JVM's default
/// zone; Krishiv has none but the session's.)
pub(crate) fn java_timestamp(micros: i64, zone: &ZoneRef) -> String {
    let (seconds, fraction) = local_parts(micros, zone);
    let mut text = seconds;
    let digits = format!("{:06}", fraction);
    let digits = digits.trim_end_matches('0');
    text.push('.');
    text.push_str(if digits.is_empty() { "0" } else { digits });
    text
}

/// `micros` as Spark's default `TimestampFormatter` prints it in `zone`, to the second
/// (delta-spark's `maximumTimestamp` / `timestampString`).
pub(crate) fn seconds_string(micros: i64, zone: &ZoneRef) -> String {
    local_parts(micros, zone).0
}

/// `yyyy-MM-dd HH:mm:ss` of `micros` in `zone`, and the microseconds within the second.
fn local_parts(micros: i64, zone: &ZoneRef) -> (String, i64) {
    let seconds = micros.div_euclid(1_000_000);
    let fraction = micros.rem_euclid(1_000_000);
    let local = seconds.saturating_add(i64::from(zone.offset_at_utc(seconds)));
    let text = DateTime::from_timestamp(local, 0).map_or_else(
        || local.to_string(),
        |t| t.naive_utc().format("%Y-%m-%d %H:%M:%S").to_string(),
    );
    (text, fraction)
}

/// A string literal as Spark's `Literal.sql` writes it: in single quotes, backslashes and quotes
/// escaped.
fn string_literal_sql(text: &str) -> String {
    format!("'{}'", text.replace('\\', r"\\").replace('\'', "\\'"))
}
