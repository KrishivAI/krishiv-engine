// SPDX-License-Identifier: Apache-2.0
//! The version a time-travelled read opens (`design/0.4-delta-D1.md` §5): delta-spark 4.4.1's
//! `DeltaTableUtils.resolveTimeTravelVersion` over `DeltaHistoryManager` (`checkVersionExists`,
//! `getActiveCommitAtTime`, `getEarliestRecreatableCommit`) and the retention check of
//! `SnapshotManagement.getSnapshotAt`.
//!
//! Commit times are the commit files' modification times, made strictly increasing over the log
//! (`monotonizeCommitTimestamps`); the kernel's own search takes them as they are, so it is used
//! for the part of a log with in-commit timestamps only, which are increasing by the protocol.

use delta_kernel::history_manager::error::{LogHistoryError, NearestTimestamp};
use delta_kernel::history_manager::{
    CommitAt, HistoryCommitType, get_earliest_commit, latest_version_as_of,
};
use delta_kernel::{Engine as _, KernelError, Snapshot};
use krishiv_common::error::{
    DeltaNoCommitsFound, DeltaNoRecreatableHistoryFound, DeltaTimestampEarlierThanCommitRetention,
    DeltaTimestampGreaterThanCommit, DeltaUnsupportedTimeTravelBeyondDeletedFileRetentionDuration,
    DeltaVersionNotFound, InternalError, KrishivError,
};

use super::hadoop_path;
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::snapshot_error;
use crate::vacuum::commit_version;
use crate::vacuum::retention::{self, RETENTION_PROPERTY};

const HOUR_MS: i64 = 3_600_000;

/// What a read travels to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TravelTo {
    /// A version as given: one outside the log, a negative one included, is
    /// `DELTA_VERSION_NOT_FOUND`.
    Version(i64),
    /// The last commit at or before a time (milliseconds since the epoch).
    TimestampMs(i64),
}

/// The text of a time in milliseconds, in the two forms delta-spark's errors print.
#[derive(Debug, Clone, Copy)]
pub struct TimeText {
    /// `java.sql.Timestamp.toString` (at least one fraction digit: `2024-01-01 00:00:00.0`).
    pub java: fn(i64, &str) -> String,
    /// Spark's cast of a timestamp to a string (no trailing zeros: `2024-01-01 00:00:00`).
    pub spark: fn(i64, &str) -> String,
}

/// How [`resolve_version`] resolves and reports.
#[derive(Debug, Clone)]
pub struct TravelOptions {
    /// `spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration`
    /// (default true): refuse a version older than the table's deleted-file retention.
    pub enforce_retention: bool,
    /// The query's time, milliseconds since the epoch.
    pub now_ms: i64,
    /// The session time zone, for the errors' times.
    pub zone: String,
    /// How the errors print a time.
    pub text: TimeText,
    /// The table as errors name it.
    pub name: String,
}

/// The version of the table at `engine`'s root that `to` names, checked as delta-spark checks it.
///
/// # Errors
/// `DELTA_VERSION_NOT_FOUND` for a version outside the log's recreatable range;
/// `DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION` and `DELTA_TIMESTAMP_GREATER_THAN_COMMIT` for a
/// time before its first or after its last commit;
/// `DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION`;
/// `DELTA_NO_COMMITS_FOUND` / `DELTA_NO_RECREATABLE_HISTORY_FOUND` for a log without a usable
/// start; the kernel's errors otherwise, a missing table's included.
pub async fn resolve_version(
    engine: &DeltaEngine,
    to: TravelTo,
    options: TravelOptions,
) -> Result<u64, KrishivError> {
    engine
        .delta_blocking(move |e| resolve(e, to, &options))
        .await?
}

fn resolve(
    engine: &DeltaEngine,
    to: TravelTo,
    options: &TravelOptions,
) -> Result<u64, KrishivError> {
    let label = options.name.as_str();
    let kernel = |err: &KernelError| from_kernel(err, label);
    let root = engine.table_root().as_str().to_owned();
    let log_root = engine
        .table_root()
        .join("_delta_log/")
        .map_err(|e| internal(&format!("the Delta log's URL: {e}")))?;
    let log_path = || hadoop_path(&log_root);
    let latest = Snapshot::builder_for(&root)
        .with_cancellation_token(engine.kernel_cancellation())
        .build(engine)
        .map_err(|e| {
            // Without its first commit and a checkpoint the log builds no snapshot either; that
            // error is the history's. Any other (a missing table's) stays the snapshot's.
            match get_earliest_commit(engine, &log_root, None, HistoryCommitType::Recreatable) {
                Err(h)
                    if matches!(&h, KernelError::LogHistory(c)
                        if matches!(**c, LogHistoryError::NoRecreatableCommit { .. })) =>
                {
                    history_error(&h, &log_path()).unwrap_or_else(|| snapshot_error(&e, label))
                }
                _ => snapshot_error(&e, label),
            }
        })?;
    let earliest = get_earliest_commit(engine, &log_root, None, HistoryCommitType::Recreatable)
        .map_err(|e| history_error(&e, &log_path()).unwrap_or_else(|| kernel(&e)))?;
    let last = latest.version();
    let version = match to {
        TravelTo::Version(v) => u64::try_from(v)
            .ok()
            .filter(|v| (earliest..=last).contains(v))
            .ok_or_else(|| {
                KrishivError::from(DeltaVersionNotFound {
                    user_version: v.to_string(),
                    earliest: earliest.to_string(),
                    latest: last.to_string(),
                })
            })?,
        TravelTo::TimestampMs(time) => {
            let commit =
                commit_at(engine, &latest, &log_root, earliest, time, label)?.ok_or_else(|| {
                    KrishivError::from(DeltaNoCommitsFound {
                        log_path: log_path(),
                    })
                })?;
            check_commit(commit, last, time, options)?.version
        }
    };
    if options.enforce_retention && version != last {
        let retention = retention::table_ms(
            latest
                .table_configuration()
                .metadata()
                .configuration()
                .get(RETENTION_PROPERTY)
                .map(String::as_str),
        )?;
        let target = Snapshot::builder_for(&root)
            .with_cancellation_token(engine.kernel_cancellation())
            .at_version(version)
            .build(engine)
            .map_err(|e| snapshot_error(&e, label))?;
        // The snapshot's own time: the file's as it is, not the increasing one of the search.
        let at = target.get_timestamp(engine).map_err(|e| kernel(&e))?;
        check_retention(at, options.now_ms, retention)?;
    }
    Ok(version)
}

/// delta-spark's `enforceTimeTravelWithinDeletedFileRetentionDuration` for a version other than
/// the latest, committed at `at_ms`.
fn check_retention(at_ms: i64, now_ms: i64, retention_ms: i64) -> Result<(), KrishivError> {
    if at_ms < now_ms.saturating_sub(retention_ms) {
        return Err(
            DeltaUnsupportedTimeTravelBeyondDeletedFileRetentionDuration {
                // `millis.toHours`: whole hours, rounded down.
                deleted_file_retention: (retention_ms / HOUR_MS).to_string(),
            }
            .into(),
        );
    }
    Ok(())
}

/// The commit a search found, or the error for a time outside the log: before its first commit, or
/// after its last one (`canReturnLastCommit` is false for a read; the last commit's own time is in).
fn check_commit(
    commit: CommitAt,
    last: u64,
    time: i64,
    options: &TravelOptions,
) -> Result<CommitAt, KrishivError> {
    let java = |ms| (options.text.java)(ms, &options.zone);
    let spark = |ms| (options.text.spark)(ms, &options.zone);
    if commit.timestamp > time {
        return Err(DeltaTimestampEarlierThanCommitRetention {
            user_timestamp: java(time),
            commit_ts: java(commit.timestamp),
            timestamp_string: spark(commit.timestamp),
        }
        .into());
    }
    if commit.version == last && commit.timestamp < time {
        return Err(DeltaTimestampGreaterThanCommit {
            provided_timestamp: java(time),
            last_commit_timestamp: java(commit.timestamp),
            maximum_timestamp: spark(commit.timestamp),
        }
        .into());
    }
    Ok(commit)
}

/// The last commit at or before `time` among the versions from `earliest`, or the first one when
/// every commit is later; `None` for an empty range.
fn commit_at(
    engine: &DeltaEngine,
    latest: &Snapshot,
    log_root: &url::Url,
    earliest: u64,
    time: i64,
    label: &str,
) -> Result<Option<CommitAt>, KrishivError> {
    let kernel = |err: &KernelError| from_kernel(err, label);
    let properties = latest.table_properties();
    let enabled = properties.enable_in_commit_timestamps == Some(true);
    // Without the two enablement properties every version has an in-commit timestamp.
    let since = match (
        properties.in_commit_timestamp_enablement_version,
        properties.in_commit_timestamp_enablement_timestamp,
    ) {
        (Some(version), Some(timestamp)) => Some((version, timestamp)),
        _ => None,
    };
    let by_file_time = !enabled || since.is_some_and(|(v, t)| t > time && v > earliest);
    if by_file_time {
        let end = since
            .filter(|_| enabled)
            .map_or(latest.version().saturating_add(1), |(v, _)| v);
        let mut commits = commit_files(engine, log_root, earliest, end).map_err(|e| kernel(&e))?;
        make_increasing(&mut commits);
        return Ok(last_at_or_before(&commits, time));
    }
    match latest_version_as_of(latest, engine, time, HistoryCommitType::Recreatable) {
        Ok(commit) => Ok(Some(commit)),
        Err(KernelError::LogHistory(e)) => match *e {
            // Before the first commit: the caller reports that commit's time.
            LogHistoryError::TimestampOutOfRange {
                nearest_timestamp: NearestTimestamp::Earliest(timestamp),
                ..
            } => Ok(Some(CommitAt::new(earliest, timestamp))),
            LogHistoryError::NoCommitsFound { .. } => Ok(None),
            other => Err(kernel(&KernelError::LogHistory(Box::new(other)))),
        },
        Err(e) => Err(kernel(&e)),
    }
}

/// The commit files of versions `[start, end)` with their modification times, in version order.
fn commit_files(
    engine: &DeltaEngine,
    log_root: &url::Url,
    start: u64,
    end: u64,
) -> delta_kernel::KernelResult<Vec<CommitAt>> {
    let from = log_root
        .join(&format!("{start:020}"))
        .map_err(|e| KernelError::generic(format!("the Delta log listing: {e}")))?;
    let mut out = Vec::new();
    for meta in engine.storage_handler().list_from(&from)? {
        let meta = meta?;
        let Some(version) = commit_version(&meta.location) else {
            continue;
        };
        if version >= end {
            break;
        }
        if version >= start {
            out.push(CommitAt::new(version, meta.last_modified));
        }
    }
    Ok(out)
}

/// delta-spark's `monotonizeCommitTimestamps`: a commit not later than the one before it is taken
/// as one millisecond after it.
fn make_increasing(commits: &mut [CommitAt]) {
    let mut before: Option<i64> = None;
    for commit in commits {
        if let Some(before) = before
            && before >= commit.timestamp
        {
            commit.timestamp = before.saturating_add(1);
        }
        before = Some(commit.timestamp);
    }
}

/// `lastCommitBeforeTimestamp(commits, time).getOrElse(commits.head)`.
fn last_at_or_before(commits: &[CommitAt], time: i64) -> Option<CommitAt> {
    commits
        .iter()
        .rev()
        .find(|c| c.timestamp <= time)
        .or(commits.first())
        .copied()
}

/// The delta-spark error for a log without a version to start from.
fn history_error(error: &KernelError, log_path: &str) -> Option<KrishivError> {
    let KernelError::LogHistory(e) = error else {
        return None;
    };
    match **e {
        LogHistoryError::NoCommitsFound { .. } => Some(
            DeltaNoCommitsFound {
                log_path: log_path.to_owned(),
            }
            .into(),
        ),
        LogHistoryError::NoRecreatableCommit { .. } => Some(
            DeltaNoRecreatableHistoryFound {
                log_path: log_path.to_owned(),
            }
            .into(),
        ),
        _ => None,
    }
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
#[path = "travel_tests.rs"]
mod tests;
