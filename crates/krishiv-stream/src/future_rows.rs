// SPDX-License-Identifier: Apache-2.0
//! Rows dated too far in the future (0.4 stream-input-safety, step 1).
//!
//! One record with a wrong clock moves a stream's watermark past every open window, and all rows
//! after it are late. With `krishiv.stream.futureRows.maxAhead` set, a row whose event time is
//! further than that ahead of its epoch's recorded timestamp is a *future row*. The recorded
//! timestamp, not the task's clock, decides, so a replayed epoch judges its rows alike.
//!
//! An [`EventTimeGuard`] sits on the input of the chain stage where the watermark is defined. It
//! computes the event-time statistics the task acks and applies the [`FutureRowsAction`]. The
//! future rows are counted whatever the action, per watermark, in
//! [`BarrierAck::future_rows`](crate::BarrierAck::future_rows); the coordinator folds them into
//! the run's totals as it does late rows.
//!
//! Rows without an event time are never future rows.
//!
//! The policy is fixed for a run, and every epoch record of a query with a watermark holds the two
//! confs of its run ([`record_policy`]). A restart replays an epoch under the policy in its record
//! ([`recorded_policy`]), so it judges the rows as the first run did, and runs its new epochs under
//! the session's.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use arrow_array::{Array, BooleanArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{Schema, SchemaRef};
use krishiv_common::config::{STREAM_FUTURE_ROWS_ACTION, STREAM_FUTURE_ROWS_MAX_AHEAD};
use krishiv_common::error::{InternalError, KrishivError, KrishivInvalidConfigValue};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, WatermarkId};

use crate::ack::EventTimeStats;
use crate::late::{EventTimeColumn, event_times};
use crate::late_rows::{refusal, with_int64_columns, with_int64_fields};
use crate::sink::{Delivery, PreparedTxn, StreamSinkWriter};

/// The columns [`future_rows_schema`] appends, in order: the epoch, the watermark whose event time
/// the row carries, and the newest event time the epoch allowed (microseconds).
pub const FUTURE_ROWS_COLUMNS: [&str; 3] = ["_epoch", "_watermark", "_limit_us"];

/// The suffix of the future-row table's name.
pub const FUTURE_ROWS_SUFFIX: &str = "__future";

/// What happens to a future row besides counting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FutureRowsAction {
    /// It stays in the query and does not count for the watermark.
    Ignore,
    /// It stays in the query and counts for the watermark as if it were at the limit.
    Cap,
    /// It does not count for the watermark, and goes to the future-row table instead of on.
    SideOutput,
}

/// How far ahead a row may be, and what happens to one further ahead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FutureRowsPolicy {
    /// The furthest an event time may be ahead of its epoch's timestamp.
    pub max_ahead: Duration,
    /// What happens to a row further ahead.
    pub action: FutureRowsAction,
}

impl FutureRowsPolicy {
    /// The policy of a run with the fixed confs `conf`, or `None` when no limit is set.
    /// `continuous` is the longest epoch of a query in the continuous profile
    /// ([`epoch_ceiling`](crate::coordinator::adapt::epoch_ceiling)) and `None` in the others.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a value either entry does not take, and for a limit below
    /// `continuous`: an epoch's timestamp is that of its start, so rows on time at its end would
    /// be future rows.
    pub fn resolve(
        conf: &BTreeMap<String, String>,
        continuous: Option<Duration>,
    ) -> Result<Option<Self>, KrishivError> {
        // Read first: a wrong action is refused also while no limit is set.
        let action = match conf.get(STREAM_FUTURE_ROWS_ACTION.key) {
            Some(raw) => {
                let value = STREAM_FUTURE_ROWS_ACTION.parse(STREAM_FUTURE_ROWS_ACTION.key, raw)?;
                match value.as_str() {
                    Some("cap") => FutureRowsAction::Cap,
                    Some("side_output") => FutureRowsAction::SideOutput,
                    _ => FutureRowsAction::Ignore,
                }
            }
            None => FutureRowsAction::Ignore,
        };
        let entry = &STREAM_FUTURE_ROWS_MAX_AHEAD;
        let Some(raw) = conf.get(entry.key) else {
            return Ok(None);
        };
        let Some(max_ahead) = entry.parse(entry.key, raw)?.as_duration() else {
            return Ok(None);
        };
        if let Some(longest) = continuous
            && max_ahead < longest
        {
            return Err(refused(
                raw,
                entry.key,
                format!(
                    "a continuous query's epochs last up to {longest:?}, and rows that are on time \
                     at the end of one would be further ahead than this"
                ),
            ));
        }
        Ok(Some(Self { max_ahead, action }))
    }

    /// The newest event time a row of an epoch stamped `epoch_time_us` may have.
    #[must_use]
    pub fn limit_us(&self, epoch_time_us: i64) -> i64 {
        let ahead = i64::try_from(self.max_ahead.as_micros()).unwrap_or(i64::MAX);
        epoch_time_us.saturating_add(ahead)
    }
}

/// Puts the two future-row confs of `settings`, the session's, into `conf`, a record's, in place of
/// those it has from an older record. The action is there also when it is the default: it tells a
/// record without a limit from one that does not say.
pub(crate) fn record_policy(
    conf: &mut BTreeMap<String, String>,
    settings: &BTreeMap<String, String>,
) {
    let (ahead, action) = (
        STREAM_FUTURE_ROWS_MAX_AHEAD.key,
        STREAM_FUTURE_ROWS_ACTION.key,
    );
    match settings.get(ahead) {
        Some(value) => conf.insert(ahead.to_owned(), value.clone()),
        None => conf.remove(ahead),
    };
    let value = settings.get(action).map_or("ignore", String::as_str);
    conf.insert(action.to_owned(), value.to_owned());
}

/// The policy a record with the confs `conf` ran under: `None` when the record does not say, and
/// `Some(None)` for a run without a limit.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a value this build does not take.
pub(crate) fn recorded_policy(
    conf: &BTreeMap<String, String>,
) -> Result<Option<Option<FutureRowsPolicy>>, KrishivError> {
    if !conf.contains_key(STREAM_FUTURE_ROWS_ACTION.key) {
        return Ok(None);
    }
    let policy = FutureRowsPolicy::resolve(conf, None)?;
    refuse_side_output(policy.as_ref())?;
    Ok(Some(policy))
}

/// The future-row policy of each epoch of a run.
#[derive(Debug, Clone)]
pub(crate) struct EpochPolicies {
    run: Option<FutureRowsPolicy>,
    replayed: BTreeMap<EpochId, Option<FutureRowsPolicy>>,
}

impl EpochPolicies {
    /// `run` for every epoch that `replayed` does not name.
    pub(crate) fn new(
        run: Option<FutureRowsPolicy>,
        replayed: BTreeMap<EpochId, Option<FutureRowsPolicy>>,
    ) -> Self {
        Self { run, replayed }
    }

    pub(crate) fn of(&self, epoch: EpochId) -> Option<FutureRowsPolicy> {
        self.replayed.get(&epoch).copied().unwrap_or(self.run)
    }
}

/// Checks, when a query starts, that its future rows can be kept if `policy` says so: `target` is
/// the query's table, `main` and `side` are what the two sinks declare (`side` is `None` when the
/// sink has no table to put beside it), and `inputs` are the schemas the watermarks are defined on.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for `side_output` when either sink is not exactly-once or the
/// inputs do not fit one table. There is no fall-back: `side_output` is only ever set by the user.
pub fn check_future_rows(
    policy: Option<&FutureRowsPolicy>,
    target: &str,
    main: Delivery,
    side: Option<Delivery>,
    inputs: &[SchemaRef],
) -> Result<(), KrishivError> {
    if policy.is_none_or(|p| p.action != FutureRowsAction::SideOutput) {
        return Ok(());
    }
    let table = future_rows_table(target);
    match refusal(target, &table, main, side, inputs, "watermarks") {
        Some(reason) => Err(refused(
            "side_output",
            STREAM_FUTURE_ROWS_ACTION.key,
            reason,
        )),
        None => Ok(()),
    }
}

/// Refuses `side_output` for a query run by this process's session, which has no future-row table.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when `policy` is `side_output`.
pub(crate) fn refuse_side_output(policy: Option<&FutureRowsPolicy>) -> Result<(), KrishivError> {
    if policy.is_none_or(|p| p.action != FutureRowsAction::SideOutput) {
        return Ok(());
    }
    Err(refused(
        "side_output",
        STREAM_FUTURE_ROWS_ACTION.key,
        "a streaming query cannot write a future-row table yet; use 'ignore' or 'cap'".to_owned(),
    ))
}

/// The future-row table of `target`: `<target>__future`, in the target's schema.
#[must_use]
pub fn future_rows_table(target: &str) -> String {
    format!("{target}{FUTURE_ROWS_SUFFIX}")
}

/// The future-row table's schema: `input`'s columns, then [`FUTURE_ROWS_COLUMNS`] (`Int64`, not
/// null). The planner calls it when it creates the table.
///
/// # Errors
/// `COLUMN_ALREADY_EXISTS` when `input` already has one of the added names.
pub fn future_rows_schema(input: &Schema) -> Result<SchemaRef, KrishivError> {
    with_int64_fields(input, &FUTURE_ROWS_COLUMNS)
}

/// The future rows of one batch.
#[derive(Debug, Clone)]
pub struct FutureRows {
    /// The watermark whose event time they carry.
    pub watermark: WatermarkId,
    /// How many there are.
    pub rows: u64,
    /// The rows themselves, when they leave the query.
    pub batch: Option<Batch>,
    /// The newest event time their epoch allowed (microseconds).
    pub limit_us: i64,
}

/// A task's writer of the future-row table.
pub struct FutureRowsWriter {
    inner: Box<dyn StreamSinkWriter>,
}

impl fmt::Debug for FutureRowsWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FutureRowsWriter").finish_non_exhaustive()
    }
}

impl FutureRowsWriter {
    /// A writer over the table's sink writer.
    #[must_use]
    pub fn new(inner: Box<dyn StreamSinkWriter>) -> Self {
        Self { inner }
    }

    /// Stages `future`, read in `epoch`.
    ///
    /// # Errors
    /// The sink writer's errors; `COLUMN_ALREADY_EXISTS` as [`future_rows_schema`].
    pub async fn write(&mut self, future: FutureRows, epoch: EpochId) -> Result<(), KrishivError> {
        let Some(batch) = future.batch.filter(|b| b.num_rows() > 0) else {
            return Ok(());
        };
        let epoch = i64::try_from(epoch.0)
            .map_err(|_| internal(&format!("epoch {} does not fit an Int64", epoch.0)))?;
        let [e, w, l] = FUTURE_ROWS_COLUMNS;
        let watermark = i64::from(future.watermark.0);
        let values = [(e, epoch), (w, watermark), (l, future.limit_us)];
        self.inner.write(&with_int64_columns(batch, &values)?).await
    }

    /// Prepares what was staged through `epoch`, for the checkpoint barrier's ack.
    ///
    /// # Errors
    /// The sink writer's errors.
    pub async fn prepare(&mut self, epoch: EpochId) -> Result<PreparedTxn, KrishivError> {
        self.inner.prepare(epoch).await
    }
}

/// What reads one watermark's event times and judges its rows.
#[derive(Debug, Clone, Copy)]
pub struct EventTimeGuard {
    /// The watermark.
    pub watermark: WatermarkId,
    /// Its event-time column in the batches it reads.
    pub column: EventTimeColumn,
    /// The future-row limit, if one is set.
    pub policy: Option<FutureRowsPolicy>,
}

/// What [`EventTimeGuard::judge`] found in one batch.
#[derive(Debug, Clone)]
pub struct Judged {
    /// The rows that go on.
    pub rows: Batch,
    /// The statistics of the event times that count for the watermark.
    pub stats: EventTimeStats,
    /// The future rows, if there are any.
    pub future: Option<FutureRows>,
}

impl EventTimeGuard {
    /// Reads the event times of `batch`, of an epoch stamped `epoch_time_us`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the column is not an event-time column of `batch`; the filter's
    /// errors.
    pub fn judge(&self, batch: Batch, epoch_time_us: i64) -> Result<Judged, KrishivError> {
        let times = event_times(&batch, self.column)?;
        let mut stats = EventTimeStats::EMPTY;
        let Some(policy) = self.policy else {
            times.iter().flatten().for_each(|t| stats.add(t));
            return Ok(Judged {
                rows: batch,
                stats,
                future: None,
            });
        };
        let limit_us = policy.limit_us(epoch_time_us);
        let mut rows = 0u64;
        for t in times.iter().flatten() {
            if t <= limit_us {
                stats.add(t);
            } else {
                rows += 1;
                if policy.action == FutureRowsAction::Cap {
                    stats.add(limit_us);
                }
            }
        }
        if rows == 0 {
            return Ok(Judged {
                rows: batch,
                stats,
                future: None,
            });
        }
        let (kept, left) = if policy.action == FutureRowsAction::SideOutput {
            let keep = BooleanBuffer::collect_bool(times.len(), |i| {
                times.is_null(i) || times.value(i) <= limit_us
            });
            let left = batch.filter(&BooleanArray::new(!&keep, None))?;
            (batch.filter(&BooleanArray::new(keep, None))?, Some(left))
        } else {
            (batch, None)
        };
        Ok(Judged {
            rows: kept,
            stats,
            future: Some(FutureRows {
                watermark: self.watermark,
                rows,
                batch: left,
                limit_us,
            }),
        })
    }
}

fn refused(value: &str, key: &str, reason: String) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{key}\""),
        reason,
    }
    .into()
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("future rows: {what}"),
    }
    .into()
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{
        EventTimeGuard, FutureRows, FutureRowsAction, FutureRowsPolicy, FutureRowsWriter, Judged,
        check_future_rows, future_rows_schema, future_rows_table,
    };
}

#[cfg(test)]
mod tests;
