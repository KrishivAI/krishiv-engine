// SPDX-License-Identifier: Apache-2.0
//! Late data is never silent (0.4 S5 step C, NEW-LD).
//!
//! **Not wired yet:** no task operator calls [`late_split`](crate::late::late_split), so every ack
//! carries an empty [`BarrierAck::late_rows`](crate::BarrierAck::late_rows) and the totals stay 0.
//!
//! The design: every stateful operator counts the rows `late_split` drops and acks the count per
//! operator in `BarrierAck::late_rows`. The coordinator folds the acks of an epoch into a
//! [`LateRowsTally`]: per operator and in total (`system.streams.late_rows_dropped`), and a
//! [`LateRowsAlert`] for every epoch that dropped any. The counts come only from acks, so nothing
//! here assumes one process.
//!
//! What happens to the rows is [`LateRowsPolicy`], from `krishiv.stream.lateRows`: `drop` (Spark's
//! behaviour) or `side_output`, which also writes them, with [`side_output_rows`], to the table
//! [`side_output_table`] names beside the query's target. `auto` (the default) is `side_output`
//! for pipelines and incremental views and `drop` for Spark-API queries, so a Spark-API query
//! diverges from Spark only when the key is set explicitly (ADR 0008).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::config::{ConfigValue, STREAM_LATE_ROWS};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_common::names::column_already_exists;
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;

use crate::propagate::StatefulOpId;
use crate::tally::RowTally;

mod side;

pub(crate) use side::refusal;
pub use side::{LateRows, LateRowsWriter, resolve_side_output};

/// The columns [`side_output_rows`] appends, in order: the epoch, the operator and the late-event
/// watermark the rows were late against (microseconds).
pub const SIDE_OUTPUT_COLUMNS: [&str; 3] = ["_epoch", "_operator", "_watermark_us"];

/// The suffix of the side-output table's name.
pub const SIDE_OUTPUT_SUFFIX: &str = "__late";

/// Which surface started the query; it decides what `auto` means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuerySurface {
    /// A Spark-API query (Spark Connect or PySpark `writeStream`): Spark's drop by default.
    SparkApi,
    /// A Krishiv pipeline or incremental view: the side output by default.
    Pipeline,
}

/// What a stateful operator does with a late row besides counting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LateRowsPolicy {
    /// Drop the row (Spark).
    Drop,
    /// Also write it to the side-output table.
    SideOutput,
}

impl LateRowsPolicy {
    /// The policy of a query started from `surface` with the run's fixed confs `conf`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when `krishiv.stream.lateRows` holds a value that is not `auto`,
    /// `drop` or `side_output` (case-insensitive).
    pub fn resolve(
        conf: &BTreeMap<String, String>,
        surface: QuerySurface,
    ) -> Result<Self, KrishivError> {
        let value = match conf.get(STREAM_LATE_ROWS.key) {
            Some(raw) => STREAM_LATE_ROWS.parse(STREAM_LATE_ROWS.key, raw)?,
            None => STREAM_LATE_ROWS
                .default
                .clone()
                .unwrap_or(ConfigValue::String("auto".into())),
        };
        Ok(match value.as_str() {
            Some("drop") => Self::Drop,
            Some("side_output") => Self::SideOutput,
            _ => match surface {
                QuerySurface::SparkApi => Self::Drop,
                QuerySurface::Pipeline => Self::SideOutput,
            },
        })
    }
}

/// The side-output table of `target`: `<target>__late`, in the target's schema.
#[must_use]
pub fn side_output_table(target: &str) -> String {
    format!("{target}{SIDE_OUTPUT_SUFFIX}")
}

/// The side-output table's schema: `input`'s columns, then [`SIDE_OUTPUT_COLUMNS`] (`Int64`,
/// not null). The planner calls it when it creates the table.
///
/// # Errors
/// `COLUMN_ALREADY_EXISTS` when `input` already has one of the added names (compared
/// case-insensitively, as Spark's default resolution).
pub fn side_output_schema(input: &Schema) -> Result<SchemaRef, KrishivError> {
    with_int64_fields(input, &SIDE_OUTPUT_COLUMNS)
}

/// `input` with the not-null `Int64` fields `columns` appended, the schema of a side table.
pub(crate) fn with_int64_fields(
    input: &Schema,
    columns: &[&str],
) -> Result<SchemaRef, KrishivError> {
    for &name in columns {
        if input
            .fields()
            .iter()
            .any(|f| f.name().eq_ignore_ascii_case(name))
        {
            return Err(column_already_exists(name));
        }
    }
    let mut fields: Vec<Arc<Field>> = input.fields().iter().cloned().collect();
    fields.extend(
        columns
            .iter()
            .map(|name| Arc::new(Field::new(*name, DataType::Int64, false))),
    );
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        input.metadata().clone(),
    )))
}

/// The side-output rows for `late` (the late rows of one `process` call of `operator` in
/// `epoch`): its columns and weights, with [`SIDE_OUTPUT_COLUMNS`] appended.
///
/// # Errors
/// `COLUMN_ALREADY_EXISTS` as [`side_output_schema`]; `INTERNAL_ERROR` when the epoch does not
/// fit an `Int64`.
pub fn side_output_rows(
    late: Batch,
    epoch: EpochId,
    operator: StatefulOpId,
    watermark_us: i64,
) -> Result<Batch, KrishivError> {
    let epoch = i64::try_from(epoch.0)
        .map_err(|_| internal(&format!("epoch {} does not fit an Int64", epoch.0)))?;
    let [e, o, w] = SIDE_OUTPUT_COLUMNS;
    let values = [(e, epoch), (o, i64::from(operator)), (w, watermark_us)];
    with_int64_columns(late, &values)
}

/// `rows` with one constant column per entry of `values`, as [`with_int64_fields`] names them.
pub(crate) fn with_int64_columns(
    rows: Batch,
    values: &[(&str, i64)],
) -> Result<Batch, KrishivError> {
    let names: Vec<&str> = values.iter().map(|&(name, _)| name).collect();
    let schema = with_int64_fields(rows.schema().as_ref(), &names)?;
    let (data, weights) = rows.into_parts();
    let count = data.num_rows();
    let mut columns: Vec<ArrayRef> = data.columns().to_vec();
    for &(_, value) in values {
        columns.push(Arc::new(Int64Array::from_value(value, count)));
    }
    let data = RecordBatch::try_new(schema, columns).map_err(|e| internal(&e.to_string()))?;
    Batch::with_weights(data, weights)
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("row side output: {what}"),
    }
    .into()
}

/// One epoch's late rows, when it dropped any: the alert event (S5 design, step C).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LateRowsAlert {
    /// The epoch.
    pub epoch: EpochId,
    /// The rows each operator dropped in the epoch (only operators that dropped any).
    pub per_operator: BTreeMap<StatefulOpId, u64>,
    /// All rows dropped in the epoch.
    pub total: u64,
}

/// The coordinator's late-row counts of one query run: the acks of each open epoch, and the
/// totals of the epochs it ended.
#[derive(Debug, Clone, Default)]
pub struct LateRowsTally {
    rows: RowTally<StatefulOpId>,
}

impl LateRowsTally {
    /// An empty tally.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A tally that goes on from `totals`, those of the manifest the query restarts from: an
    /// epoch after it is run again and counts its late rows again.
    #[must_use]
    pub fn restored(totals: BTreeMap<StatefulOpId, u64>) -> Self {
        Self {
            rows: RowTally::restored(totals),
        }
    }

    /// Adds one ack's per-operator counts (`BarrierAck::late_rows`) to `epoch`. The coordinator
    /// calls it once per accepted ack (acks of another generation are dropped before).
    pub fn record(&mut self, epoch: EpochId, late_rows: &[(StatefulOpId, u64)]) {
        self.rows.record(epoch, late_rows);
    }

    /// Ends `epoch` (all its acks are in): adds its counts to the totals and returns the alert
    /// when it dropped any row. An epoch is ended once; ending it again returns `None`.
    pub fn end_epoch(&mut self, epoch: EpochId) -> Option<LateRowsAlert> {
        let (per_operator, total) = self.rows.end_epoch(epoch)?;
        Some(LateRowsAlert {
            epoch,
            per_operator,
            total,
        })
    }

    /// Drops the counts of an epoch that will not end (a restore abandons it): its rows are
    /// replayed and counted again.
    pub fn abandon_epoch(&mut self, epoch: EpochId) {
        self.rows.abandon_epoch(epoch);
    }

    /// Rows `op` dropped in the ended epochs.
    #[must_use]
    pub fn operator_total(&self, op: StatefulOpId) -> u64 {
        self.per_operator().get(&op).copied().unwrap_or(0)
    }

    /// Rows dropped in the ended epochs, per operator (operators that dropped any).
    #[must_use]
    pub fn per_operator(&self) -> &BTreeMap<StatefulOpId, u64> {
        self.rows.totals()
    }

    /// All rows dropped in the ended epochs (`system.streams.late_rows_dropped`).
    #[must_use]
    pub fn total(&self) -> u64 {
        self.rows.total()
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{
        LateRows, LateRowsAlert, LateRowsPolicy, LateRowsTally, LateRowsWriter, QuerySurface,
        resolve_side_output, side_output_rows, side_output_schema, side_output_table,
    };
}

#[cfg(test)]
mod tests;
