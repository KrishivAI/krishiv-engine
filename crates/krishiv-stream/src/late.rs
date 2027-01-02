// SPDX-License-Identifier: Apache-2.0
//! The late-row filter every stateful operator applies in `process` (0.4 S5 step B; S0 §2.6).
//!
//! Spark 4.2.0 `WatermarkSupport.watermarkExpression` and
//! `StateStoreWriter.applyRemovingRowsOlderThanWatermark` (`statefulOperators.scala:505-513,
//! 630-652`): a row is late when its event time is `<=` the view's
//! [`for_late_events_us`](WatermarkView::for_late_events_us); for a window column the window
//! *end* (struct field 1) is compared. A null event time is never late (the predicate is null, and
//! `filterNot` keeps the row). The dropped count is in rows, as Spark's
//! `numRowsDroppedByWatermark`, counted on the rows that reach the operator (golden rule 6). A row is one
//! batch row whatever its weight: for a weighted change stream (pipelines, IVM) a late retraction is dropped
//! from state and counted as one row, not by its weight; the wiring that feeds such a stream (S2) decides
//! whether to count weights.
//!
//! The operator decides whether it filters at all: Spark's aggregate does not in complete mode
//! (golden rule 7, run `window-complete`), and an operator without an event-time column has no
//! predicate.

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, BooleanArray, PrimitiveArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, TimeUnit};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::batch::Batch;
use krishiv_types::stream::WatermarkView;

pub(crate) mod memory;

/// The event-time column a stateful operator filters late rows on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventTimeColumn {
    /// A timestamp column (microseconds, with or without a time zone), by index.
    Timestamp(usize),
    /// A window struct column (`struct<start, end>`), by index: its field named `end` is compared, wherever it is.
    WindowEnd(usize),
}

/// What [`late_filter`] kept and how many rows it dropped.
#[derive(Debug, Clone)]
pub struct LateFiltered {
    /// The rows that are not late (the input itself when nothing is late).
    pub kept: Batch,
    /// The late rows dropped (Spark's `numRowsDroppedByWatermark`).
    pub dropped: u64,
}

/// Drops the rows of `batch` whose event time is at or below `view.for_late_events_us`.
///
/// # Errors
/// `INTERNAL_ERROR` when the column is missing or not a microsecond timestamp (or a window
/// struct of them): the planner only builds the filter over such a column (Spark refuses others
/// with `EVENT_TIME_IS_NOT_ON_TIMESTAMP_TYPE` at analysis).
pub fn late_filter(
    batch: &Batch,
    view: WatermarkView,
    column: EventTimeColumn,
) -> Result<LateFiltered, KrishivError> {
    let Some(keep) = late_mask(batch, view, column)? else {
        return Ok(LateFiltered {
            kept: batch.clone(),
            dropped: 0,
        });
    };
    let dropped = keep.len() - keep.count_set_bits();
    Ok(LateFiltered {
        kept: batch.filter(&BooleanArray::new(keep, None))?,
        dropped: u64::try_from(dropped).unwrap_or(u64::MAX),
    })
}

/// What [`late_split`] kept and the late rows themselves.
#[derive(Debug, Clone)]
pub struct LateSplit {
    /// The rows that are not late (the input itself when nothing is late).
    pub kept: Batch,
    /// The late rows, with their weights; `None` when nothing is late.
    pub late: Option<Batch>,
}

impl LateSplit {
    fn none_late(batch: &Batch) -> Self {
        Self {
            kept: batch.clone(),
            late: None,
        }
    }
}

/// As [`late_filter`], and also returns the late rows, for the side output
/// (`krishiv.stream.lateRows=side_output`, [`crate::late_rows`]).
///
/// # Errors
/// As [`late_filter`].
pub fn late_split(
    batch: &Batch,
    view: WatermarkView,
    column: EventTimeColumn,
) -> Result<LateSplit, KrishivError> {
    let Some(keep) = late_mask(batch, view, column)? else {
        return Ok(LateSplit::none_late(batch));
    };
    split_by(batch, keep)
}

/// As [`late_split`], and asks `room` before it copies a row; `None` when that refuses. When no row is late, or
/// every one, nothing is copied or asked: the part with the rows shares them with `batch`.
///
/// # Errors
/// As [`late_filter`].
pub(crate) fn late_split_within(
    batch: &Batch,
    view: WatermarkView,
    column: EventTimeColumn,
    room: impl FnOnce() -> bool,
) -> Result<Option<LateSplit>, KrishivError> {
    let Some(keep) = late_mask(batch, view, column)? else {
        return Ok(Some(LateSplit::none_late(batch)));
    };
    if keep.count_set_bits() > 0 && !room() {
        return Ok(None);
    }
    split_by(batch, keep).map(Some)
}

/// The rows of `batch` in `keep`, and the others as the late ones.
fn split_by(batch: &Batch, keep: BooleanBuffer) -> Result<LateSplit, KrishivError> {
    let late = batch.filter(&BooleanArray::new(!&keep, None))?;
    let kept = batch.filter(&BooleanArray::new(keep, None))?;
    Ok(LateSplit {
        kept,
        late: Some(late),
    })
}

/// The rows of `batch` that are not late, as a mask; `None` when nothing is late.
fn late_mask(
    batch: &Batch,
    view: WatermarkView,
    column: EventTimeColumn,
) -> Result<Option<BooleanBuffer>, KrishivError> {
    let times = event_times(batch, column)?;
    let late_us = view.for_late_events_us;
    let keep = BooleanBuffer::collect_bool(times.len(), |i| {
        times.is_null(i) || times.value(i) > late_us
    });
    Ok((keep.count_set_bits() < keep.len()).then_some(keep))
}

/// The event times of `batch`'s rows, null where the row has none.
pub(crate) fn event_times(
    batch: &Batch,
    column: EventTimeColumn,
) -> Result<PrimitiveArray<TimestampMicrosecondType>, KrishivError> {
    let (index, window) = match column {
        EventTimeColumn::Timestamp(i) => (i, false),
        EventTimeColumn::WindowEnd(i) => (i, true),
    };
    let data = batch.data();
    let array = data
        .columns()
        .get(index)
        .ok_or_else(|| bad(&format!("column {index} of {}", data.num_columns())))?;
    let times = if window {
        let window = array
            .as_struct_opt()
            .ok_or_else(|| bad(&format!("{} is not a window struct", array.data_type())))?;
        let end = window
            .column_by_name("end")
            .ok_or_else(|| bad("a window struct without an end field"))?;
        // A null window has no end: keep its nulls on the end values.
        let nulls = arrow_buffer::NullBuffer::union(window.nulls(), end.nulls());
        let end = timestamps(end.as_ref())?;
        PrimitiveArray::new(end.values().clone(), nulls).with_data_type(end.data_type().clone())
    } else {
        timestamps(array.as_ref())?.clone()
    };
    Ok(times)
}

fn timestamps(
    array: &dyn Array,
) -> Result<&PrimitiveArray<TimestampMicrosecondType>, KrishivError> {
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Ok(array.as_primitive::<TimestampMicrosecondType>())
        }
        other => Err(bad(&format!("{other} is not a microsecond timestamp"))),
    }
}

fn bad(what: &str) -> KrishivError {
    InternalError {
        message: format!("late-row filter on an invalid event-time column: {what}"),
    }
    .into()
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{EventTimeColumn, LateFiltered, LateSplit, late_filter, late_split};
}

#[cfg(test)]
mod tests;
