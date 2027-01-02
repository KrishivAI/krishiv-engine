// SPDX-License-Identifier: Apache-2.0
//! What the stateful operators read from a batch: a key column, where a window is read by its fields, and the event
//! times.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_select::nullif::nullif;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The column at `ordinal`, or its field `field` when it is a window. The fields of a NULL window are NULL.
pub(crate) fn key_column(
    batch: &RecordBatch,
    ordinal: usize,
    field: Option<usize>,
) -> Result<ArrayRef> {
    let column = batch.column(ordinal);
    let Some(field) = field else {
        return Ok(Arc::clone(column));
    };
    let window = column.as_struct_opt();
    let Some((window, values)) = window.and_then(|w| Some((w, w.columns().get(field)?))) else {
        return Err(internal(format!(
            "a stream operator's key is field {field} of a {}",
            column.data_type()
        )));
    };
    if window.null_count() == 0 {
        return Ok(Arc::clone(values));
    }
    let nulls: BooleanArray = (0..window.len()).map(|r| Some(window.is_null(r))).collect();
    nullif(values.as_ref(), &nulls)
        .map_err(|e| internal(format!("a stream operator's window key: {e}")))
}

/// Every row's event time: the column at `ordinal`, or the end of the window it holds.
pub(crate) fn event_times(
    batch: &RecordBatch,
    ordinal: usize,
    window: bool,
) -> Result<Vec<Option<i64>>> {
    times_of(batch.column(ordinal), window)
}

/// The event time in every row of `column`, or the end of the window it holds.
pub(crate) fn times_of(column: &ArrayRef, window: bool) -> Result<Vec<Option<i64>>> {
    let wrong = || {
        internal(format!(
            "a stream operator's event time is a {}",
            column.data_type()
        ))
    };
    let (values, window) = if window {
        let window = column.as_struct_opt().ok_or_else(wrong)?;
        let end = window.column_by_name("end").ok_or_else(wrong)?;
        (end, window.nulls())
    } else {
        (column, None)
    };
    let values = values
        .as_primitive_opt::<TimestampMicrosecondType>()
        .ok_or_else(wrong)?;
    Ok(values
        .iter()
        .enumerate()
        .map(|(row, value)| value.filter(|_| window.is_none_or(|nulls| nulls.is_valid(row))))
        .collect())
}
