// SPDX-License-Identifier: Apache-2.0
//! The late rows' side table as a second sink of the query (`design/0.4-stream-late-rows.md`).
//!
//! A stateful operator hands its late rows over as [`LateRows`]
//! ([`StreamStateOp::take_late`](crate::StreamStateOp::take_late)). A task whose query keeps them
//! has a [`LateRowsWriter`]: it stages them through the side table's own [`StreamSinkWriter`] and
//! prepares them at the same barrier as the query's sink, so one manifest and one commit marker
//! cover both tables. [`resolve_side_output`] refuses, when the query starts, a pair of sinks that
//! cannot do that.

use std::collections::BTreeMap;
use std::fmt;

use arrow_schema::SchemaRef;
use krishiv_common::config::STREAM_LATE_ROWS;
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;

use super::{LateRowsPolicy, QuerySurface, side_output_rows, side_output_table};
use crate::propagate::StatefulOpId;
use crate::sink::{Delivery, PreparedTxn, StreamSinkWriter};

/// The late rows of one `process` call of a stateful operator.
#[derive(Debug, Clone)]
pub struct LateRows {
    /// The operator that dropped them.
    pub operator: StatefulOpId,
    /// The input rows dropped, before any partial aggregation. It is not Spark's
    /// `numRowsDroppedByWatermark`, which an aggregate counts after it.
    pub rows: u64,
    /// The rows themselves, in the operator's input schema.
    pub batch: Option<Batch>,
    /// The late-event watermark they were late against (microseconds).
    pub watermark_us: i64,
}

/// A task's writer of the side table.
pub struct LateRowsWriter {
    inner: Box<dyn StreamSinkWriter>,
}

impl fmt::Debug for LateRowsWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LateRowsWriter").finish_non_exhaustive()
    }
}

impl LateRowsWriter {
    /// A writer over the side table's sink writer.
    #[must_use]
    pub fn new(inner: Box<dyn StreamSinkWriter>) -> Self {
        Self { inner }
    }

    /// Stages `late`, dropped in `epoch`, with its epoch, operator and watermark.
    ///
    /// # Errors
    /// The sink writer's errors, and those of [`side_output_rows`].
    pub async fn write(&mut self, late: LateRows, epoch: EpochId) -> Result<(), KrishivError> {
        let Some(batch) = late.batch.filter(|b| b.num_rows() > 0) else {
            return Ok(());
        };
        let rows = side_output_rows(batch, epoch, late.operator, late.watermark_us)?;
        self.inner.write(&rows).await
    }

    /// Prepares what was staged through `epoch`, for the checkpoint barrier's ack.
    ///
    /// # Errors
    /// The sink writer's errors.
    pub async fn prepare(&mut self, epoch: EpochId) -> Result<PreparedTxn, KrishivError> {
        self.inner.prepare(epoch).await
    }
}

/// What a query does with its late rows, checked when it starts: `krishiv.stream.lateRows`
/// ([`LateRowsPolicy::resolve`]) against what its sinks and stateful operators can do. `target` is
/// the query's table, `main` and `side` are what the two sinks declare (`side` is `None` when the
/// sink has no table to put beside it), and `inputs` are the input schemas of the stateful
/// operators that can drop late rows.
///
/// An `auto` that would keep the rows falls back to [`LateRowsPolicy::Drop`] when they cannot be
/// kept: they are still counted.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a value that is not `auto`, `drop` or `side_output`, and for
/// `side_output` set by the user when either sink is not exactly-once or the operators' inputs do
/// not fit one table.
pub fn resolve_side_output(
    conf: &BTreeMap<String, String>,
    surface: QuerySurface,
    target: &str,
    main: Delivery,
    side: Option<Delivery>,
    inputs: &[SchemaRef],
) -> Result<LateRowsPolicy, KrishivError> {
    let policy = LateRowsPolicy::resolve(conf, surface)?;
    if policy == LateRowsPolicy::Drop {
        return Ok(policy);
    }
    let Some(reason) = refusal(
        target,
        &side_output_table(target),
        main,
        side,
        inputs,
        "stateful operators",
    ) else {
        return Ok(policy);
    };
    let explicit = match conf.get(STREAM_LATE_ROWS.key) {
        Some(raw) => {
            STREAM_LATE_ROWS.parse(STREAM_LATE_ROWS.key, raw)?.as_str() == Some("side_output")
        }
        None => false,
    };
    if !explicit {
        return Ok(LateRowsPolicy::Drop);
    }
    Err(KrishivInvalidConfigValue {
        value: "'side_output'".to_owned(),
        key: format!("\"{}\"", STREAM_LATE_ROWS.key),
        reason,
    }
    .into())
}

/// Why rows of a query cannot be kept in `table`, a side table of `target`, if they cannot.
/// `readers` names what reads `inputs`, for the reason.
pub(crate) fn refusal(
    target: &str,
    table: &str,
    main: Delivery,
    side: Option<Delivery>,
    inputs: &[SchemaRef],
    readers: &str,
) -> Option<String> {
    if main != Delivery::ExactlyOnce {
        return Some(format!(
            "the sink of {target} is not exactly-once, so {table} cannot be committed with it"
        ));
    }
    if side != Some(Delivery::ExactlyOnce) {
        return Some(format!(
            "{table} has no exactly-once sink, so it cannot be committed with {target}"
        ));
    }
    let mut schemas = inputs.iter();
    let first = schemas.next()?;
    if schemas.any(|s| s.fields() != first.fields()) {
        return Some(format!(
            "the query's {readers} read different columns, which do not fit one table \
             {table}"
        ));
    }
    None
}

#[cfg(test)]
mod tests;
