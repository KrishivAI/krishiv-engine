// SPDX-License-Identifier: Apache-2.0
//! Which files of an MV table can hold the rows a change looks for (design `0.4-M3-lake-mvs.md`
//! §2.3's pruning rule), and the order that makes the answer narrow: [`Probes`] and [`sorted`].
//!
//! A file is skipped only when some identity column's bounds in the log leave out every value the
//! change looks for in it. A file skipped by mistake would fail the refresh with
//! `KRISHIV_MV_TABLE_STATE_MISMATCH`, so whatever a bound does not prove keeps the file:
//! - Only integers, dates, timestamps and strings prune. Floating-point columns never do (the
//!   bounds leave NaN out and hold `-0.0` and `0.0` as equal, the identity does not), nor
//!   decimals, a CHAR column (padded when read), a collated string, a partition column (it has no
//!   statistics), a nested column, or one whose type the change does not have.
//! - A missing or unreadable bound is no bound on that side.
//! - A string bound may be cut, and the log does not say so. A cut minimum is a prefix, never above
//!   the value it stands for. A maximum may be cut without delta-spark's tie-breaker by another
//!   writer, so a value above it is left out only when it does not start with it: such a value is
//!   above every string the bound can be a prefix of. This needs no truncation length, so none
//!   is kept in the catalog entry.
//! - Timestamp bounds are written in milliseconds: they are widened by one on both sides.
//! - A NULL is left out only by a NULL count of 0. A deletion vector leaves the bounds wide, never
//!   too narrow.
//!
//! The columns are tested one by one, so a file inside every column's range is read even when no
//! single row of the change is inside all of them.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_ord::sort::{SortColumn, lexsort_to_indices};
use arrow_schema::{DataType as ArrowType, SchemaRef};
use delta_kernel::SnapshotRef;
use delta_kernel::schema::{DataType, MetadataValue, PrimitiveType, StructField};
use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::MvDelta;
use krishiv_memory::Reservation;
use serde_json::Value;

use super::internal;
use crate::engine::DeltaEngine;
use crate::table::DeltaTable;
use crate::write::sink::for_each_scan_batch;

/// How a column's bounds are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Integer,
    Date,
    /// With a zone in its text.
    Timestamp,
    TimestampNtz,
    String,
}

impl Kind {
    /// The kind of the table column `field`; `None` when its bounds never prune.
    fn of(field: &StructField) -> Option<Self> {
        let char = matches!(
            field.metadata.get("__CHAR_VARCHAR_TYPE_STRING"),
            Some(MetadataValue::String(t)) if t.trim_start().to_ascii_lowercase().starts_with("char")
        );
        if char || field.metadata.contains_key("__COLLATIONS") {
            return None;
        }
        let DataType::Primitive(p) = field.data_type() else {
            return None;
        };
        Some(match p {
            PrimitiveType::Byte
            | PrimitiveType::Short
            | PrimitiveType::Integer
            | PrimitiveType::Long => Self::Integer,
            PrimitiveType::Date => Self::Date,
            PrimitiveType::Timestamp => Self::Timestamp,
            PrimitiveType::TimestampNtz => Self::TimestampNtz,
            PrimitiveType::String => Self::String,
            _ => return None,
        })
    }

    /// The bound `v` as an integer, moved by `slack` when its text is less exact than the values.
    fn integer(self, v: &Value, slack: i64) -> Option<i64> {
        match self {
            Self::Integer => v.as_i64(),
            Self::Date => {
                let d = chrono::NaiveDate::parse_from_str(v.as_str()?, "%Y-%m-%d").ok()?;
                Some((d - chrono::NaiveDate::default()).num_days())
            }
            Self::Timestamp => {
                let t = chrono::DateTime::parse_from_rfc3339(v.as_str()?).ok()?;
                t.timestamp_micros().checked_add(slack)
            }
            Self::TimestampNtz => {
                let t = chrono::NaiveDateTime::parse_from_str(v.as_str()?, "%Y-%m-%dT%H:%M:%S%.f")
                    .ok()?;
                t.and_utc().timestamp_micros().checked_add(slack)
            }
            Self::String => None,
        }
    }
}

/// One millisecond, in the microseconds of a timestamp.
const MILLISECOND: i64 = 1_000;

/// The values looked for in one column.
#[derive(Debug)]
enum Values {
    Integers(BTreeSet<i64>),
    Strings(BTreeSet<String>),
}

#[derive(Debug)]
struct Column {
    /// The name the statistics use.
    physical: String,
    kind: Kind,
    values: Values,
    /// Whether a NULL is looked for.
    null: bool,
}

impl Column {
    /// Whether a file with the statistics `stats` can hold one of the values.
    fn may_hold(&self, stats: &Value) -> bool {
        let of = |part: &str| {
            stats
                .get(part)
                .and_then(|p| p.get(&self.physical))
                .filter(|v| !v.is_null())
        };
        if self.null && of("nullCount").and_then(Value::as_u64) != Some(0) {
            return true;
        }
        let (min, max) = (of("minValues"), of("maxValues"));
        match &self.values {
            Values::Integers(set) => {
                let min = min
                    .and_then(|v| self.kind.integer(v, -MILLISECOND))
                    .unwrap_or(i64::MIN);
                let max = max
                    .and_then(|v| self.kind.integer(v, MILLISECOND))
                    .unwrap_or(i64::MAX);
                // Bounds the wrong way round prove nothing.
                min > max || set.range(min..=max).next().is_some()
            }
            Values::Strings(set) => {
                let min = min.and_then(Value::as_str).unwrap_or("");
                // The first value from the minimum on is the smallest: when it is above the
                // maximum, so is every other.
                set.range::<str, _>((std::ops::Bound::Included(min), std::ops::Bound::Unbounded))
                    .next()
                    .is_some_and(|v| match max.and_then(Value::as_str) {
                        Some(max) => v.as_str() <= max || v.starts_with(max) || min > max,
                        None => true,
                    })
            }
        }
    }
}

/// What a value costs in its set beyond its bytes.
const VALUE_OVERHEAD: usize = 48;

/// The values a change looks for in an MV table, by identity column.
#[derive(Debug)]
pub(super) struct Probes {
    columns: Vec<Column>,
}

impl Probes {
    /// Those of `change` (its retractions and its pure inserts) over `table`; `None` when no file
    /// can be skipped by them. A column whose values `held` has no room for is left out.
    pub(super) fn of(
        table: &DeltaTable,
        change: &MvDelta,
        held: &mut Reservation,
    ) -> Result<Option<Self>, KrishivError> {
        // One file is read whatever its bounds say.
        if table.units().len() < 2 {
            return Ok(None);
        }
        let mut columns = Vec::new();
        for (index, kind, physical) in prunable(table, change.schema(), &change.identity()) {
            let arrays: Vec<&ArrayRef> = change
                .retractions()
                .iter()
                .chain(change.fresh())
                .filter_map(|b| b.columns().get(index))
                .collect();
            let bytes: usize = arrays
                .iter()
                .map(|a| a.get_array_memory_size() + a.len() * VALUE_OVERHEAD)
                .sum();
            if held.try_grow(bytes).is_err() {
                continue;
            }
            let (values, null) = values(kind, &arrays)?;
            columns.push(Column {
                physical,
                kind,
                values,
                null,
            });
        }
        Ok((!columns.is_empty()).then_some(Self { columns }))
    }

    /// The files of `snapshot` (as the log names them) that hold none of the values.
    pub(super) async fn skipped(
        self,
        engine: &DeltaEngine,
        snapshot: SnapshotRef,
        name: String,
    ) -> Result<HashSet<String>, KrishivError> {
        engine
            .delta_blocking(move |e| {
                let mut out = HashSet::new();
                for_each_scan_batch(e, &snapshot, &name, |batch, selection| {
                    let (paths, stats) = (text(&batch, "path")?, text(&batch, "stats")?);
                    let (paths, stats) = (paths.as_string::<i32>(), stats.as_string::<i32>());
                    for (i, live) in selection.iter().enumerate() {
                        if *live
                            && paths.is_valid(i)
                            && stats.is_valid(i)
                            && !self.may_hold(stats.value(i))
                        {
                            out.insert(paths.value(i).to_owned());
                        }
                    }
                    Ok(())
                })?;
                Ok(out)
            })
            .await?
    }

    /// Whether a file with the statistics `stats` can hold a row the change looks for.
    fn may_hold(&self, stats: &str) -> bool {
        serde_json::from_str::<Value>(stats)
            .map_or(true, |s| self.columns.iter().all(|c| c.may_hold(&s)))
    }
}

/// The column `name` of a listing's batch, as `Utf8`.
fn text(batch: &RecordBatch, name: &str) -> Result<ArrayRef, KrishivError> {
    let column = batch
        .column_by_name(name)
        .ok_or_else(|| internal(format!("a listing of an MV table without {name}")))?;
    arrow_cast::cast(column, &ArrowType::Utf8)
        .map_err(|e| internal(format!("the {name} of an MV table's files: {e}")))
}

/// The columns of `identity` (indexes into `schema`) whose bounds prune, with their kind and
/// physical name.
fn prunable(
    table: &DeltaTable,
    schema: &SchemaRef,
    identity: &[usize],
) -> Vec<(usize, Kind, String)> {
    let snapshot = table.snapshot();
    let mode = snapshot.table_configuration().column_mapping_mode();
    let partitions = table.partition_columns();
    let (stored, read) = (snapshot.schema(), table.schema());
    identity
        .iter()
        .filter_map(|i| {
            let field = schema.fields().get(*i)?;
            let name = field.name();
            let of_table = read.field_with_name(name).ok()?;
            if partitions.contains(name) || !same_type(of_table.data_type(), field.data_type()) {
                return None;
            }
            let field = stored.field(name)?;
            Some((*i, Kind::of(field)?, field.physical_name(mode).to_owned()))
        })
        .collect()
}

/// Whether the two hold the same values (the forms of a string count as one type).
fn same_type(a: &ArrowType, b: &ArrowType) -> bool {
    let string = |t: &ArrowType| {
        matches!(
            t,
            ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View
        )
    };
    a == b || (string(a) && string(b))
}

/// The distinct values of `arrays` that are not NULL, and whether one is.
fn values(kind: Kind, arrays: &[&ArrayRef]) -> Result<(Values, bool), KrishivError> {
    let null = arrays.iter().any(|a| a.null_count() > 0);
    let cast = |a: &ArrayRef, t: &ArrowType| {
        arrow_cast::cast(a, t).map_err(|e| internal(format!("a value an MV change looks for: {e}")))
    };
    let values = if kind == Kind::String {
        let mut set = BTreeSet::new();
        for a in arrays {
            let a = cast(a, &ArrowType::Utf8View)?;
            for v in a.as_string_view().iter().flatten() {
                if !set.contains(v) {
                    set.insert(v.to_owned());
                }
            }
        }
        Values::Strings(set)
    } else {
        let mut set = BTreeSet::new();
        for a in arrays {
            // A date is 32 bits of days, which Arrow casts to 64 bits only by way of an Int32.
            let a = match kind {
                Kind::Date => cast(&cast(a, &ArrowType::Int32)?, &ArrowType::Int64)?,
                _ => cast(a, &ArrowType::Int64)?,
            };
            set.extend(a.as_primitive::<Int64Type>().iter().flatten());
        }
        Values::Integers(set)
    };
    Ok((values, null))
}

/// The most rows of one batch of [`sorted`].
const SORTED_ROWS: usize = 8192;

/// `change`'s inserts in the order of its identity columns that prune, so each file written from
/// them covers a narrow range. The order is for speed only: `None` (write them as they are) when
/// nothing prunes, `memory` has no room for the copy, or there are more rows than Arrow sorts.
///
/// The batches own their rows, so a writer that reserves memory for one batch at a time needs as
/// little as for any small batch. `memory` is left at what they hold.
pub(super) fn sorted(
    table: &DeltaTable,
    change: &MvDelta,
    memory: &mut Reservation,
) -> Option<Vec<RecordBatch>> {
    let inserts = change.inserts();
    let columns = prunable(table, change.schema(), &change.identity());
    if columns.is_empty() {
        return None;
    }
    let rows = sortable_rows(inserts)?;
    let bytes: usize = inserts.iter().map(RecordBatch::get_array_memory_size).sum();
    // The rows joined, then the rows taken in order, and the order.
    let order_bytes = rows.saturating_mul(size_of::<u32>());
    memory
        .try_grow(bytes.saturating_mul(2).saturating_add(order_bytes))
        .ok()?;
    let all = arrow_select::concat::concat_batches(change.schema(), inserts).ok()?;
    let keys: Vec<SortColumn> = columns
        .iter()
        .map(|(i, ..)| SortColumn {
            values: ArrayRef::clone(all.column(*i)),
            options: None,
        })
        .collect();
    let order = lexsort_to_indices(&keys, None).ok()?;
    let mut batches = Vec::with_capacity(rows.div_ceil(SORTED_ROWS));
    for at in (0..rows).step_by(SORTED_ROWS) {
        let part = order.slice(at, SORTED_ROWS.min(rows - at));
        let batch = arrow_select::take::take_record_batch(&all, &part).ok()?;
        batches.push(own_views(batch)?);
    }
    let held: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    memory.shrink(memory.size().saturating_sub(held));
    Some(batches)
}

/// How many rows `batches` have, if Arrow can sort them: a position in a sorted array has 32 bits.
fn sortable_rows(batches: &[RecordBatch]) -> Option<usize> {
    let rows = batches
        .iter()
        .try_fold(0_usize, |sum, b| sum.checked_add(b.num_rows()))?;
    u32::try_from(rows).is_ok().then_some(rows)
}

/// `batch` with its string and binary views copied out of the buffers they were taken from, which
/// each batch taken from the same rows would otherwise keep, and be charged for, as a whole.
fn own_views(batch: RecordBatch) -> Option<RecordBatch> {
    let (schema, mut columns, _) = batch.into_parts();
    for column in &mut columns {
        let owned: ArrayRef = match column.data_type() {
            ArrowType::Utf8View => Arc::new(column.as_string_view().gc()),
            ArrowType::BinaryView => Arc::new(column.as_binary_view().gc()),
            _ => continue,
        };
        *column = owned;
    }
    RecordBatch::try_new(schema, columns).ok()
}

#[cfg(test)]
mod tests;
