// SPDX-License-Identifier: Apache-2.0
//! One side of a stream-stream join: which rows of a batch take part, with their key and event time.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use arrow_select::filter::filter_record_batch;
use arrow_select::nullif::nullif;
use krishiv_exec::rows::norm_key::{NormKeyEncoder, is_null_value};
use krishiv_exec::{Predicate, Result};
use krishiv_state::KeyGroup;
use krishiv_types::DataType;

use super::internal;
use crate::join::layout::NULL_TIME;

/// One column of the join key.
///
/// A window is two parts, its start and its end: the routing hash takes no struct, so the exchange in front of the
/// join is keyed by the same two columns and both put a row in the same key group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinKeyPart {
    /// The column.
    pub ordinal: usize,
    /// The field of the column that is the key, when the column is a window.
    pub field: Option<usize>,
    /// The key's Spark type.
    pub data_type: DataType,
    /// Whether NULL equals NULL (`<=>`).
    pub null_safe: bool,
}

impl JoinKeyPart {
    /// The key's values in `batch`: a field of a NULL struct is NULL.
    fn column(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let column = batch.column(self.ordinal);
        let Some(field) = self.field else {
            return Ok(Arc::clone(column));
        };
        let window = column.as_struct_opt();
        let Some((window, values)) = window.and_then(|w| Some((w, w.columns().get(field)?))) else {
            return Err(internal(format!(
                "a stream join's key is field {field} of a {}",
                column.data_type()
            )));
        };
        if window.null_count() == 0 {
            return Ok(Arc::clone(values));
        }
        let nulls: BooleanArray = (0..window.len()).map(|r| Some(window.is_null(r))).collect();
        nullif(values.as_ref(), &nulls)
            .map_err(|e| internal(format!("a stream join's window key: {e}")))
    }
}

/// What happens to a row whose event time is NULL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullTime {
    /// It is dropped: a condition of the join needs the time.
    Drop,
    /// It takes part and its state is never evicted.
    Keep,
}

/// A side's event time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SideTime {
    /// The column.
    pub ordinal: usize,
    /// Whether the column is a window, whose end is the time.
    pub window: bool,
    /// Whether the side declares a watermark, so that its late rows are dropped.
    pub late: bool,
    /// What happens to a NULL.
    pub null: NullTime,
}

/// One input of the join.
#[derive(Debug, Clone)]
pub struct JoinSideSpec {
    /// The input's columns.
    pub schema: SchemaRef,
    /// The key, in the same order on both sides.
    pub keys: Vec<JoinKeyPart>,
    /// The event time, when the side has one.
    pub time: Option<SideTime>,
    /// The join's conditions over this side alone: a row that fails them is neither stored nor joined.
    pub predicate: Option<Arc<dyn Predicate>>,
}

/// A row of the batch that takes part.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct InputRow {
    pub(super) row: u32,
    pub(super) group: KeyGroup,
    pub(super) key: Vec<u8>,
    /// [`NULL_TIME`] for none.
    pub(super) event_us: i64,
}

/// A batch of one side, sorted out.
#[derive(Debug)]
pub(super) struct Input {
    /// The rows that take part.
    pub(super) rows: Vec<InputRow>,
    /// How many rows were late.
    pub(super) late: u64,
    /// Rows of a preserved side that its own predicate refuses: they match nothing, so they are returned at once.
    pub(super) rejected: Vec<u32>,
}

impl JoinSideSpec {
    pub(super) fn key_types(&self) -> Vec<DataType> {
        self.keys.iter().map(|k| k.data_type.clone()).collect()
    }

    pub(super) fn check(&self) -> Result<()> {
        let columns = self.schema.fields().len();
        let time = self.time.iter().map(|t| t.ordinal);
        if self.keys.is_empty() {
            return Err(internal("a stream join needs an equality"));
        }
        match self.keys.iter().map(|k| k.ordinal).chain(time).max() {
            Some(last) if last >= columns => Err(internal(format!(
                "a stream join reads column {last} of {columns}"
            ))),
            _ => Ok(()),
        }
    }

    /// The rows of `batch` that take part. A row is late when its event time is at or below `late_us`. `preserved`
    /// says that the join returns this side's rows without a match too.
    pub(super) fn rows(
        &self,
        batch: &RecordBatch,
        encoder: &NormKeyEncoder,
        late_us: i64,
        preserved: bool,
    ) -> Result<Input> {
        if batch.num_columns() != self.schema.fields().len() {
            return Err(internal("a stream join's input has other columns"));
        }
        let count = batch.num_rows();
        let times = self
            .time
            .map(|time| Ok::<_, krishiv_common::error::KrishivError>((time, times(batch, time)?)))
            .transpose()?;
        // A row that is dropped for its time never reaches the predicate, which could fail on it.
        let kept = self
            .predicate
            .as_ref()
            .zip(times.as_ref())
            .map(|(_, (time, values))| {
                let keep = |v: &Option<i64>| {
                    Some(match *v {
                        Some(event) => !(time.late && event <= late_us),
                        None => time.null != NullTime::Drop,
                    })
                };
                values.iter().map(keep).collect::<BooleanArray>()
            });
        let selected = match (&self.predicate, &kept) {
            (None, _) => None,
            (Some(p), Some(kept)) if kept.false_count() > 0 => {
                let rows = filter_record_batch(batch, kept).map_err(|e| internal(e.to_string()))?;
                Some(p.evaluate(&rows)?)
            }
            (Some(p), _) => Some(p.evaluate(batch)?),
        };
        // The position of a row among those the predicate saw.
        let mut at = 0;
        let keys: Vec<ArrayRef> = self
            .keys
            .iter()
            .map(|k| k.column(batch))
            .collect::<Result<_>>()?;
        let encoded = encoder.encode(&keys, count)?;
        let groups = encoder.key_groups(&keys, count)?;
        let mut rows = Vec::with_capacity(count);
        let mut late = 0;
        let mut rejected = Vec::new();
        for (row, (key, group)) in encoded.into_iter().zip(groups).enumerate() {
            let number = u32::try_from(row).map_err(|_| internal("a batch of over 2^32 rows"))?;
            let event_us = match &times {
                None => NULL_TIME,
                Some((time, values)) => match values.get(row).copied().flatten() {
                    // No watermark yet is i64::MIN, which no real time is at or below.
                    Some(event) if time.late && event <= late_us => {
                        late += 1;
                        continue;
                    }
                    Some(event) => event,
                    None if time.null == NullTime::Drop => continue,
                    None => NULL_TIME,
                },
            };
            let seen = at;
            at += 1;
            if selected
                .as_ref()
                .is_some_and(|s| s.is_null(seen) || !s.value(seen))
            {
                if preserved {
                    rejected.push(number);
                }
                continue;
            }
            let null_key = self
                .keys
                .iter()
                .zip(&keys)
                .any(|(part, column)| !part.null_safe && is_null_value(column.as_ref(), row));
            // A preserved row with a NULL key waits for its eviction like any other. It meets a row of the other side
            // only in a full outer join, where both sides keep theirs, and Spark matches those.
            if null_key && !preserved {
                continue;
            }
            rows.push(InputRow {
                row: number,
                group: KeyGroup::new(u32::from(group))
                    .ok_or_else(|| internal(format!("key group {group} does not exist")))?,
                key,
                event_us,
            });
        }
        Ok(Input {
            rows,
            late,
            rejected,
        })
    }
}

/// Every row's event time.
fn times(batch: &RecordBatch, time: SideTime) -> Result<Vec<Option<i64>>> {
    let column = batch.column(time.ordinal);
    let wrong = || {
        internal(format!(
            "a stream join's event time is a {}",
            column.data_type()
        ))
    };
    let (values, window) = if time.window {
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
