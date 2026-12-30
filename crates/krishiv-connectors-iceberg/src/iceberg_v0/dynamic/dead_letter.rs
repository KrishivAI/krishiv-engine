// SPDX-License-Identifier: Apache-2.0
//! The rows of the dead letter table: what could not be written elsewhere, as text.
//!
//! The table has fixed columns ([`schema`]), so a row of any shape fits and the table never has
//! to change. The row itself is in `payload`: a JSON payload as it came, a VARIANT as JSON, the
//! columns of a typed row as one JSON object. A VARIANT whose bytes are malformed is kept as
//! their hexadecimal digits, so that no row is lost.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
    UInt32Array,
};
use arrow_schema::{DataType as ArrowType, Schema};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::json::{JsonOptions, write_json};
use krishiv_kernels::variant::{self, VariantColumn};
use krishiv_types::{DataType, StructField, StructType};

use super::payload::arrow;

/// A row that goes to the dead letter table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Dead {
    /// The row's number in the batch.
    pub(crate) row: u32,
    /// Why no other table takes it.
    pub(crate) reason: String,
}

/// Where a batch holds the rows themselves.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Source<'a> {
    /// The payload column: strings or `VARIANT` values.
    Payload(&'a ArrayRef),
    /// Typed rows: a struct array of every column except the table name.
    Columns(&'a ArrayRef),
}

/// What the rows of one call have in common.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Written<'a> {
    pub(crate) epoch: u64,
    /// The epoch's fixed time, so a replay writes the same rows.
    pub(crate) at_micros: i64,
    /// How typed rows are written as JSON.
    pub(crate) json: &'a JsonOptions,
    pub(crate) zone: &'a dyn TimeZoneRules,
}

/// The columns of the dead letter table.
pub(crate) fn schema() -> StructType {
    StructType::new([
        StructField::new("table_name", DataType::String, true),
        StructField::new("reason", DataType::String, true),
        StructField::new("payload", DataType::String, true),
        StructField::new("epoch", DataType::Long, true),
        StructField::new("ts", DataType::Timestamp, true),
    ])
}

/// The rows `dead` of a batch as rows of the dead letter table. `names` is the batch's column of
/// table names as the data has it; it may hold a NULL.
///
/// # Errors
/// A typed row that cannot be written as JSON, or a fault of the engine.
pub(crate) fn rows(
    names: &ArrayRef,
    source: Source<'_>,
    dead: &[Dead],
    written: &Written<'_>,
) -> Result<RecordBatch, KrishivError> {
    let numbers = UInt32Array::from_iter_values(dead.iter().map(|d| d.row));
    let take = |column: &ArrayRef| {
        arrow_select::take::take(column.as_ref(), &numbers, None).map_err(arrow)
    };
    let payload = match source {
        Source::Payload(column) if matches!(column.data_type(), ArrowType::Struct(_)) => {
            variants(&take(column)?, written.zone)?
        }
        Source::Payload(column) => text(&take(column)?)?,
        Source::Columns(columns) => {
            text(&write_json(&take(columns)?, written.json, written.zone)?)?
        }
    };
    let epoch = i64::try_from(written.epoch).map_err(|_| InternalError {
        message: format!("dynamic sink: the epoch {} is too large", written.epoch),
    })?;
    let fields: Vec<_> = schema()
        .fields()
        .iter()
        .map(|f| f.data_type().to_arrow_field(f.name(), f.nullable()))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let at = TimestampMicrosecondArray::from(vec![written.at_micros; dead.len()]);
    // The value is UTC already: only the type's zone name is added.
    let at = match schema.field(4).data_type() {
        ArrowType::Timestamp(_, Some(zone)) => at.with_timezone(Arc::clone(zone)),
        _ => at,
    };
    let reasons = StringViewArray::from_iter_values(dead.iter().map(|d| &d.reason));
    let columns: Vec<ArrayRef> = vec![
        text(&take(names)?)?,
        Arc::new(reasons),
        payload,
        Arc::new(Int64Array::from(vec![epoch; dead.len()])),
        Arc::new(at),
    ];
    RecordBatch::try_new(schema, columns).map_err(arrow)
}

/// A string column in the storage of the table's columns.
fn text(column: &ArrayRef) -> Result<ArrayRef, KrishivError> {
    arrow_cast::cast(column, &DataType::String.to_arrow()).map_err(arrow)
}

/// `VARIANT` values as JSON, and as the digits of their bytes when they are malformed.
fn variants(column: &ArrayRef, zone: &dyn TimeZoneRules) -> Result<ArrayRef, KrishivError> {
    if let Ok(json) = variant::to_json(column, zone) {
        return text(&json);
    }
    let values = VariantColumn::new(column)?;
    let mut out: Vec<Option<String>> = Vec::with_capacity(column.len());
    for i in 0..column.len() {
        let Some((metadata, value)) = values.raw(i) else {
            out.push(None);
            continue;
        };
        let json = variant::to_json(&column.slice(i, 1), zone).and_then(|j| text(&j));
        out.push(Some(match json {
            Ok(json) => json.as_string_view().value(0).to_owned(),
            Err(_) => format!(
                r#"{{"metadata":"{}","value":"{}"}}"#,
                hex(metadata),
                hex(value)
            ),
        }));
    }
    Ok(Arc::new(StringViewArray::from(out)))
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        // Writing to a string does not fail.
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests;
