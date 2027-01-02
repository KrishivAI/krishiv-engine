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
//! The columns are tested one by one first. A file inside every column's range is then tested row by
//! row ([`Rows`]): it is read when one row of the change is inside all of them, or when
//! [`ROWS_PER_FILE`] rows did not settle it. A view without a key looks for whole rows, and this is
//! what keeps a few scattered ones from reading the files between them.
//!
//! A file that stays is read by [`Probes::predicate`]: only the row groups and pages whose own bounds
//! can hold a value looked for in every one of these columns.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, Int64Array, OffsetSizeTrait, RecordBatch, StringViewArray, UInt32Array,
};
use arrow_ord::sort::{SortColumn, lexsort_to_indices, sort_to_indices};
use arrow_schema::{DataType as ArrowType, SchemaRef, TimeUnit};
use delta_kernel::SnapshotRef;
use delta_kernel::schema::{DataType, MetadataValue, PrimitiveType, StructField};
use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::MvDelta;
use krishiv_io::{CmpOp, Collation, ColumnPath, PushdownExpr, ScalarValue};
use krishiv_memory::Reservation;
use serde_json::Value;

use super::internal;
use crate::engine::DeltaEngine;
use crate::table::DeltaTable;
use crate::write::sink::for_each_scan_batch;

/// How a column's bounds are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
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
    /// The column's name and type in the change, which are the table's.
    name: String,
    data_type: ArrowType,
    /// The name the statistics use.
    physical: String,
    kind: Kind,
    values: Values,
    /// Whether a NULL is looked for.
    null: bool,
}

impl Column {
    /// Whether a file with the bounds `bounds` can hold one of the values.
    fn may_hold(&self, bounds: &Bounds<'_>) -> bool {
        if self.null && bounds.null {
            return true;
        }
        match (&self.values, bounds.range) {
            (Values::Integers(set), Range::Integers(min, max)) => {
                set.range(min..=max).next().is_some()
            }
            // The first value from the minimum on is the smallest: when it is above the maximum, so
            // is every other.
            (Values::Strings(set), Range::Strings(min, _)) => set
                .range::<str, _>((std::ops::Bound::Included(min), std::ops::Bound::Unbounded))
                .next()
                .is_some_and(|v| bounds.range.holds_string(v)),
            // A column's values and bounds are of its one kind.
            _ => true,
        }
    }

    /// The values to name to a file's pages: all of them, or with more than [`LITERALS`] the
    /// smallest and the largest. `None` when one has no literal of the column's type.
    fn literals(&self) -> Option<Vec<ScalarValue>> {
        fn named<T: Ord>(set: &BTreeSet<T>) -> Vec<&T> {
            if set.len() > LITERALS {
                set.first().into_iter().chain(set.last()).collect()
            } else {
                set.iter().collect()
            }
        }
        match &self.values {
            Values::Integers(set) => named(set)
                .into_iter()
                .map(|v| integer_literal(&self.data_type, *v))
                .collect(),
            Values::Strings(set) => Some(
                named(set)
                    .into_iter()
                    .map(|v| ScalarValue::Utf8(v.clone()))
                    .collect(),
            ),
        }
    }

    /// The test a file's pages are read by for this column; `None` when it leaves none out.
    fn predicate(&self) -> Option<PushdownExpr> {
        let path = || ColumnPath::new(&self.name);
        let count = match &self.values {
            Values::Integers(set) => set.len(),
            Values::Strings(set) => set.len(),
        };
        let mut literals = self.literals()?;
        let mut any = Vec::new();
        if count > LITERALS {
            let (max, min) = (literals.pop()?, literals.pop()?);
            any.push(PushdownExpr::And(vec![
                PushdownExpr::cmp(path(), CmpOp::GtEq, min),
                PushdownExpr::cmp(path(), CmpOp::LtEq, max),
            ]));
        } else if count > 0 {
            any.push(PushdownExpr::In {
                column: path(),
                values: literals,
                collation: Collation::Utf8Binary,
            });
        }
        if self.null {
            any.push(PushdownExpr::IsNull(path()));
        }
        if any.len() > 1 {
            return Some(PushdownExpr::Or(any));
        }
        any.pop()
    }

    /// What the literals of [`Self::predicate`] hold, twice: a file's own request has a copy.
    fn literal_bytes(&self) -> usize {
        let text = match &self.values {
            Values::Integers(_) => 0,
            Values::Strings(set) if set.len() > LITERALS => set
                .first()
                .into_iter()
                .chain(set.last())
                .map(String::len)
                .sum(),
            Values::Strings(set) => set.iter().map(String::len).sum(),
        };
        let count = match &self.values {
            Values::Integers(set) => set.len(),
            Values::Strings(set) => set.len(),
        };
        2 * (text + count.min(LITERALS) * std::mem::size_of::<ScalarValue>())
    }

    /// What `stats` says of this column.
    fn bounds<'a>(&self, stats: &'a Value) -> Bounds<'a> {
        let of = |part: &str| {
            stats
                .get(part)
                .and_then(|p| p.get(&self.physical))
                .filter(|v| !v.is_null())
        };
        let (min, max) = (of("minValues"), of("maxValues"));
        let range = if self.kind == Kind::String {
            let min = min.and_then(Value::as_str).unwrap_or("");
            let max = max.and_then(Value::as_str);
            // Bounds the wrong way round prove nothing, neither of them.
            if max.is_some_and(|max| min > max) {
                Range::Strings("", None)
            } else {
                Range::Strings(min, max)
            }
        } else {
            let min = min
                .and_then(|v| self.kind.integer(v, -MILLISECOND))
                .unwrap_or(i64::MIN);
            let max = max
                .and_then(|v| self.kind.integer(v, MILLISECOND))
                .unwrap_or(i64::MAX);
            // Bounds the wrong way round prove nothing.
            if min > max {
                Range::Integers(i64::MIN, i64::MAX)
            } else {
                Range::Integers(min, max)
            }
        };
        Bounds {
            null: of("nullCount").and_then(Value::as_u64) != Some(0),
            range,
        }
    }
}

/// What a file's statistics say of one column.
#[derive(Debug, Clone, Copy)]
struct Bounds<'a> {
    /// Whether the file may hold a NULL.
    null: bool,
    range: Range<'a>,
}

/// The values a file may hold in one column.
#[derive(Debug, Clone, Copy)]
enum Range<'a> {
    Integers(i64, i64),
    /// From the minimum on, and up to the maximum when there is one.
    Strings(&'a str, Option<&'a str>),
}

impl Range<'_> {
    fn holds_integer(self, v: i64) -> bool {
        match self {
            Self::Integers(min, max) => (min..=max).contains(&v),
            Self::Strings(..) => true,
        }
    }

    fn holds_string(self, v: &str) -> bool {
        match self {
            Self::Strings(min, max) => {
                v >= min && max.is_none_or(|max| v <= max || v.starts_with(max))
            }
            Self::Integers(..) => true,
        }
    }
}

/// The most rows of a change tested against one file. With more in the file's range of the first
/// column, one of them is most likely in it.
const ROWS_PER_FILE: usize = 1_024;

/// The rows a change looks for, by the columns that prune.
#[derive(Debug)]
struct Rows {
    columns: Vec<Cells>,
    /// The rows in the order of the first column, those with a NULL in it first.
    order: Vec<usize>,
    /// How many of them have that NULL.
    nulls: usize,
}

/// One column of the rows, in the form its bounds are compared in.
#[derive(Debug)]
enum Cells {
    Integers(Int64Array),
    Strings(StringViewArray),
}

impl Cells {
    /// Whether a file with the bounds `bounds` may hold the value of row `row` in this column.
    fn held(&self, row: usize, bounds: &Bounds<'_>) -> bool {
        match self {
            Self::Integers(a) if a.is_valid(row) => bounds.range.holds_integer(a.value(row)),
            Self::Strings(a) if a.is_valid(row) => bounds.range.holds_string(a.value(row)),
            _ => bounds.null,
        }
    }

    /// Whether the value of row `row`, which is not NULL, is below the minimum of `range`.
    fn below(&self, row: usize, range: Range<'_>) -> bool {
        match (self, range) {
            (Self::Integers(a), Range::Integers(min, _)) => a.value(row) < min,
            (Self::Strings(a), Range::Strings(min, _)) => a.value(row) < min,
            _ => false,
        }
    }
}

impl Rows {
    fn new(columns: Vec<Cells>) -> Result<Self, KrishivError> {
        let first: Option<&dyn Array> = columns.first().map(|c| match c {
            Cells::Integers(a) => a as &dyn Array,
            Cells::Strings(a) => a,
        });
        let Some(first) = first else {
            return Err(internal("the rows of an MV change without a column".into()));
        };
        let nulls = first.null_count();
        // Ascending with the NULLs first; strings by their bytes, as the statistics.
        let order = sort_to_indices(first, None, None)
            .map_err(|e| internal(format!("the rows an MV change looks for: {e}")))?;
        let order = order.values().iter().map(|i| *i as usize).collect();
        Ok(Self {
            columns,
            order,
            nulls,
        })
    }

    /// Whether one row may be in a file with the bounds `bounds`, one per column.
    fn may_hold(&self, bounds: &[Bounds<'_>]) -> bool {
        let (Some(first), Some(b)) = (self.columns.first(), bounds.first()) else {
            return true;
        };
        let (nulls, rest) = self.order.split_at(self.nulls.min(self.order.len()));
        let nulls = if b.null { nulls } else { &[] };
        let from = rest.partition_point(|row| first.below(*row, b.range));
        // The values a file may hold are neighbours in the order: the first one it cannot hold ends
        // them.
        let in_first = rest
            .iter()
            .skip(from)
            .take_while(|row| first.held(**row, b));
        for (tested, row) in nulls.iter().chain(in_first).enumerate() {
            if tested == ROWS_PER_FILE
                || self
                    .columns
                    .iter()
                    .zip(bounds)
                    .all(|(c, b)| c.held(*row, b))
            {
                return true;
            }
        }
        false
    }
}

/// The most values of a column a file's pages are tested for one by one. With more, they are tested
/// for the range from the smallest to the largest.
const LITERALS: usize = 1_024;

/// `v`, a value of a column of type `data_type` as its bounds are compared, as a literal of it.
fn integer_literal(data_type: &ArrowType, v: i64) -> Option<ScalarValue> {
    Some(match data_type {
        ArrowType::Int8 => ScalarValue::Int8(i8::try_from(v).ok()?),
        ArrowType::Int16 => ScalarValue::Int16(i16::try_from(v).ok()?),
        ArrowType::Int32 => ScalarValue::Int32(i32::try_from(v).ok()?),
        ArrowType::Int64 => ScalarValue::Int64(v),
        ArrowType::Date32 => ScalarValue::Date32(i32::try_from(v).ok()?),
        ArrowType::Timestamp(TimeUnit::Microsecond, _) => ScalarValue::TimestampMicros(v),
        _ => return None,
    })
}

/// Whether Arrow sorts `rows` rows: it numbers them with 32 bits, and cuts the order short above.
fn sortable(rows: usize) -> bool {
    u32::try_from(rows).is_ok()
}

/// What a value costs in its set beyond its bytes.
const VALUE_OVERHEAD: usize = 48;

/// The values a change looks for in an MV table, by identity column.
#[derive(Debug)]
pub(super) struct Probes {
    columns: Vec<Column>,
    /// `None` with one column, which its values say all of, and when there was no room for them or
    /// they are too many to sort.
    rows: Option<Rows>,
}

impl Probes {
    /// Those of `change` (its retractions and its pure inserts) over `table`; `None` when no
    /// column of its identity prunes. A column whose values `held` has no room for is left out.
    pub(super) fn of(
        table: &DeltaTable,
        change: &MvDelta,
        held: &mut Reservation,
    ) -> Result<Option<Self>, KrishivError> {
        let mut columns = Vec::new();
        let mut cells = Vec::new();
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
            let column = joined(kind, &arrays)?;
            let null = match &column {
                Cells::Integers(a) => a.null_count() > 0,
                Cells::Strings(a) => a.null_count() > 0,
            };
            let values = values(&column);
            let field = change.schema().field(index);
            columns.push(Column {
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                physical,
                kind,
                values,
                null,
            });
            cells.push(column);
        }
        if columns.is_empty() {
            return Ok(None);
        }
        // The cells, and the order twice: as the sort makes it and as it is kept.
        let count = cells.first().map_or(0, |c| match c {
            Cells::Integers(a) => a.len(),
            Cells::Strings(a) => a.len(),
        });
        let bytes = cells
            .iter()
            .map(|c| match c {
                Cells::Integers(a) => a.get_array_memory_size(),
                Cells::Strings(a) => a.get_array_memory_size(),
            })
            .sum::<usize>()
            + count * 2 * std::mem::size_of::<usize>();
        let rows = if cells.len() > 1 && sortable(count) && held.try_grow(bytes).is_ok() {
            Some(Rows::new(cells)?)
        } else {
            None
        };
        Ok(Some(Self { columns, rows }))
    }

    /// The test a file's pages are read by: what a row looked for meets in each of the columns.
    /// `None` when that leaves no page out, or when `held` has no room for the literals. The columns
    /// are tested one by one, so a page may be read for the values of two different rows.
    pub(super) fn predicate(&self, held: &mut Reservation) -> Option<PushdownExpr> {
        held.try_grow(self.columns.iter().map(Column::literal_bytes).sum())
            .ok()?;
        let mut all: Vec<_> = self.columns.iter().filter_map(Column::predicate).collect();
        if all.len() > 1 {
            return Some(PushdownExpr::And(all));
        }
        all.pop()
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
        let Ok(stats) = serde_json::from_str::<Value>(stats) else {
            return true;
        };
        let bounds: Vec<Bounds<'_>> = self.columns.iter().map(|c| c.bounds(&stats)).collect();
        self.columns.iter().zip(&bounds).all(|(c, b)| c.may_hold(b))
            && self.rows.as_ref().is_none_or(|r| r.may_hold(&bounds))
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
    let read = table.schema();
    let of_one_type: Vec<usize> = identity
        .iter()
        .copied()
        .filter(|i| {
            schema.fields().get(*i).is_some_and(|field| {
                read.field_with_name(field.name())
                    .is_ok_and(|f| same_type(f.data_type(), field.data_type()))
            })
        })
        .collect();
    bounded(
        table.snapshot(),
        &table.partition_columns(),
        schema,
        &of_one_type,
    )
}

/// The columns of `identity` (indexes into `schema`, whose types are the table's) whose bounds in
/// the log of `snapshot` prune, with their kind and physical name.
pub(super) fn bounded(
    snapshot: &SnapshotRef,
    partitions: &[String],
    schema: &SchemaRef,
    identity: &[usize],
) -> Vec<(usize, Kind, String)> {
    let mode = snapshot.table_configuration().column_mapping_mode();
    let stored = snapshot.schema();
    identity
        .iter()
        .filter_map(|i| {
            let name = schema.fields().get(*i)?.name();
            if partitions.contains(name) {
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

/// `arrays`, the batches of one column, as one array in the form its bounds are compared in.
fn joined(kind: Kind, arrays: &[&ArrayRef]) -> Result<Cells, KrishivError> {
    let failed = |e| internal(format!("a value an MV change looks for: {e}"));
    let to = if kind == Kind::String {
        ArrowType::Utf8View
    } else {
        ArrowType::Int64
    };
    let mut cast = Vec::with_capacity(arrays.len());
    for a in arrays {
        // A date is 32 bits of days, which Arrow casts to 64 bits only by way of an Int32.
        let days = (kind == Kind::Date)
            .then(|| arrow_cast::cast(a, &ArrowType::Int32))
            .transpose()
            .map_err(failed)?;
        cast.push(arrow_cast::cast(days.as_ref().unwrap_or(a), &to).map_err(failed)?);
    }
    let parts: Vec<&dyn Array> = cast.iter().map(AsRef::as_ref).collect();
    let all = if parts.is_empty() {
        arrow_array::new_empty_array(&to)
    } else {
        arrow_select::concat::concat(&parts).map_err(failed)?
    };
    Ok(if kind == Kind::String {
        Cells::Strings(all.as_string_view().clone())
    } else {
        Cells::Integers(all.as_primitive::<Int64Type>().clone())
    })
}

/// The distinct values of `cells` that are not NULL.
fn values(cells: &Cells) -> Values {
    match cells {
        Cells::Integers(a) => Values::Integers(a.iter().flatten().collect()),
        Cells::Strings(a) => {
            let mut set = BTreeSet::new();
            for v in a.iter().flatten() {
                if !set.contains(v) {
                    set.insert(v.to_owned());
                }
            }
            Values::Strings(set)
        }
    }
}

/// `change`'s inserts as one batch in the order of its identity columns that prune, so each file
/// written from it covers a narrow range. The order is for speed only: `None` (write them as they
/// are) when nothing prunes, when there are too many rows to sort, or when `memory` has no room for
/// the sort and then the writer, which takes twice the batch it writes. What `memory` holds after is
/// the sorted batch, or nothing. The room is not kept for the writer (grants are rounded up, and
/// another query can take it), so the caller writes the inserts as they are if it is refused.
pub(super) fn sorted(
    table: &DeltaTable,
    change: &MvDelta,
    memory: &mut Reservation,
) -> Option<RecordBatch> {
    let inserts = change.inserts();
    let columns = prunable(table, change.schema(), &change.identity());
    if columns.is_empty() {
        return None;
    }
    let rows: usize = inserts.iter().map(RecordBatch::num_rows).sum();
    if !sortable(rows) {
        return None;
    }
    // A view's strings may share their bytes, and the writer gives every row its own.
    if joined_bytes(inserts).is_none_or(|bytes| bytes > JOINED_BYTES) {
        return None;
    }
    let bytes: usize = inserts.iter().map(RecordBatch::get_array_memory_size).sum();
    // Twice for the rows joined and then taken in order, twice for the writer: a change whose
    // batches fit one by one must not fail because they were sorted.
    memory.try_grow(bytes.saturating_mul(4)).ok()?;
    let sorted = in_order(change.schema(), inserts, &columns).filter(|b| b.num_rows() == rows);
    let kept = sorted
        .as_ref()
        .map_or(0, RecordBatch::get_array_memory_size);
    memory.shrink(memory.size().saturating_sub(kept));
    sorted
}

/// `inserts` as one batch in the order of `columns`.
fn in_order(
    schema: &SchemaRef,
    inserts: &[RecordBatch],
    columns: &[(usize, Kind, String)],
) -> Option<RecordBatch> {
    let all = arrow_select::concat::concat_batches(schema, inserts).ok()?;
    let keys = columns
        .iter()
        .map(|(i, ..)| ArrayRef::clone(all.column(*i)));
    let order = order_of(keys.collect())?;
    arrow_select::take::take_record_batch(&all, &order).ok()
}

/// The order of the rows of `keys`, the first column first.
fn order_of(keys: Vec<ArrayRef>) -> Option<UInt32Array> {
    let keys: Vec<SortColumn> = keys
        .into_iter()
        .map(|values| SortColumn {
            values,
            options: None,
        })
        .collect();
    lexsort_to_indices(&keys, None).ok()
}

/// What Arrow's sort holds per row beside the keys: the row numbers, and for one key a pair of row
/// number and value (a string's is 16 bytes), twice while they are merged.
const SORT_ROW: usize = 48;
/// The most rows of [`Ordered::pick`].
const CHUNK_ROWS: usize = 8_192;
/// The most bytes of [`Ordered::pick`], in the copy and beside it, unless one row has more.
const CHUNK_BYTES: usize = 16 << 20;
/// The most bytes [`sorted`] joins in one batch: Delta's strings have 32-bit offsets.
const JOINED_BYTES: usize = 1 << 30;
/// What the sort holds for each batch of a key, beside its bytes: the reference kept here, the one
/// Arrow is given and its own.
const KEY_PART: usize = 64;

// What Arrow's `interleave` holds while it copies, beside the copy.
/// For each buffer of each array it is given, used or not: its number in the copy.
const VIEW_BUFFER: usize = 4;
/// For each value that is not in its view: the buffer's reference, in a list that grows by doubling
/// and is copied once, and its entry in the tree of the buffers seen.
const VIEW_LONG: usize = 144;
/// For each element of a list or map: the array and the row in it.
const ELEMENT: usize = 16;
/// For each array: references to it. A type without a copy of its own is described for each array.
const SOURCE: usize = 64;
const SOURCE_DESCRIBED: usize = 512;

/// The bytes of a row in a copy of a few rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct RowCost {
    /// In the copy, which shares nothing with another row.
    bytes: usize,
    /// Beside the copy, while `interleave` makes it.
    scratch: usize,
}

impl RowCost {
    fn plus(self, other: Self) -> Self {
        Self {
            bytes: self.bytes.saturating_add(other.bytes),
            scratch: self.scratch.saturating_add(other.scratch),
        }
    }
}

/// What `interleave` holds for `array` whichever of its rows are copied.
fn source_scratch(array: &dyn Array) -> usize {
    let buffers = |n: usize| n.saturating_mul(VIEW_BUFFER).saturating_add(SOURCE);
    let inside = match array.data_type() {
        ArrowType::Utf8View => return buffers(array.as_string_view().data_buffers().len()),
        ArrowType::BinaryView => return buffers(array.as_binary_view().data_buffers().len()),
        ArrowType::Null | ArrowType::FixedSizeBinary(_) => return SOURCE_DESCRIBED,
        ArrowType::List(_) => source_scratch(array.as_list::<i32>().values()),
        ArrowType::LargeList(_) => source_scratch(array.as_list::<i64>().values()),
        ArrowType::Map(..) => source_scratch(array.as_map().entries()),
        ArrowType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .fold(0_usize, |sum, c| sum.saturating_add(source_scratch(c))),
        _ => 0,
    };
    inside.saturating_add(SOURCE)
}

/// What the row `row` of `array` takes in an array that shares nothing with another row; `None` for a
/// type whose copy is not sized here.
fn row_cost(array: &dyn Array, row: usize) -> Option<RowCost> {
    /// The rows `range` of `values`, the elements of a list whose own offset takes `offset`.
    fn elements(
        values: &dyn Array,
        range: std::ops::Range<usize>,
        offset: usize,
    ) -> Option<RowCost> {
        let own = RowCost {
            bytes: offset,
            scratch: range.len().saturating_mul(ELEMENT),
        };
        range
            .into_iter()
            .try_fold(own, |sum, i| Some(sum.plus(row_cost(values, i)?)))
    }
    fn view(views: &[u128], row: usize) -> Option<RowCost> {
        // The low 32 bits are the length; up to 12 bytes are in the view itself.
        let length = *views.get(row)? & u128::from(u32::MAX);
        Some(RowCost {
            bytes: usize::try_from(length).ok()?.saturating_add(16),
            scratch: if length > 12 { VIEW_LONG } else { 0 },
        })
    }
    fn offsets<O: OffsetSizeTrait>(offsets: &[O], row: usize) -> Option<std::ops::Range<usize>> {
        Some(offsets.get(row)?.as_usize()..offsets.get(row.checked_add(1)?)?.as_usize())
    }
    let flat = |bytes: usize| RowCost { bytes, scratch: 0 };
    let data_type = array.data_type();
    let cost = match data_type {
        ArrowType::Null => flat(0),
        ArrowType::Boolean => flat(1),
        ArrowType::Utf8View => view(array.as_string_view().views(), row)?,
        ArrowType::BinaryView => view(array.as_binary_view().views(), row)?,
        ArrowType::Utf8 => flat(offsets(array.as_string::<i32>().value_offsets(), row)?.len() + 4),
        ArrowType::LargeUtf8 => {
            flat(offsets(array.as_string::<i64>().value_offsets(), row)?.len() + 8)
        }
        ArrowType::Binary => {
            flat(offsets(array.as_binary::<i32>().value_offsets(), row)?.len() + 4)
        }
        ArrowType::LargeBinary => {
            flat(offsets(array.as_binary::<i64>().value_offsets(), row)?.len() + 8)
        }
        ArrowType::FixedSizeBinary(width) => flat(usize::try_from(*width).ok()?),
        ArrowType::List(_) => {
            let list = array.as_list::<i32>();
            elements(list.values(), offsets(list.value_offsets(), row)?, 4)?
        }
        ArrowType::LargeList(_) => {
            let list = array.as_list::<i64>();
            elements(list.values(), offsets(list.value_offsets(), row)?, 8)?
        }
        ArrowType::Map(..) => {
            let map = array.as_map();
            elements(map.entries(), offsets(map.value_offsets(), row)?, 4)?
        }
        ArrowType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .try_fold(RowCost::default(), |sum, c| {
                Some(sum.plus(row_cost(c, row)?))
            })?,
        _ => flat(data_type.primitive_width()?),
    };
    // One more for whether the value is NULL.
    Some(cost.plus(flat(1)))
}

/// The bytes of all rows of `batches` when no two share any.
fn joined_bytes(batches: &[RecordBatch]) -> Option<usize> {
    batches
        .iter()
        .flat_map(|b| b.columns().iter().map(|c| (c, b.num_rows())))
        .flat_map(|(c, rows)| (0..rows).map(move |row| row_cost(c, row)))
        .try_fold(0_usize, |sum, cost| Some(sum.saturating_add(cost?.bytes)))
}

/// The columns a full refresh is sorted by, each in the parts its batches have. The sort holds these
/// and not the batches, which are the caller's.
#[derive(Debug)]
pub(super) struct SortKeys(Vec<Vec<ArrayRef>>);

impl SortKeys {
    /// The bytes [`SortKeys::of`] and [`SortKeys::order`] need, counted without taking any; `None`
    /// when there is nothing to sort, or more rows than Arrow numbers.
    pub(super) fn room(rows: &[RecordBatch], columns: &[usize]) -> Option<usize> {
        let count: usize = rows.iter().map(RecordBatch::num_rows).sum();
        if count == 0 || columns.is_empty() || !sortable(count) {
            return None;
        }
        let mut bytes = 0_usize;
        for batch in rows {
            for column in columns {
                let part = batch.columns().get(*column)?;
                bytes = bytes.saturating_add(part.get_array_memory_size());
            }
        }
        let parts = rows.len().saturating_mul(columns.len());
        // The parts stay until they are joined: the caller may give its rows up meanwhile.
        Some(
            bytes
                .saturating_add(bytes.max(count.saturating_mul(SORT_ROW)))
                .saturating_add(parts.saturating_mul(KEY_PART)),
        )
    }

    /// The columns `columns` of `rows`, for which the caller has the [`SortKeys::room`].
    pub(super) fn of(rows: &[RecordBatch], columns: &[usize]) -> Option<Self> {
        let mut keys = Vec::with_capacity(columns.len());
        for column in columns {
            let mut parts = Vec::with_capacity(rows.len());
            for batch in rows {
                parts.push(ArrayRef::clone(batch.columns().get(*column)?));
            }
            keys.push(parts);
        }
        Some(Self(keys))
    }

    /// The order of the rows, the first column first; `None` when Arrow cannot sort them.
    pub(super) fn order(self) -> Option<UInt32Array> {
        let joined: Option<Vec<ArrayRef>> = self
            .0
            .into_iter()
            .map(|parts| {
                let parts: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
                arrow_select::concat::concat(&parts).ok()
            })
            .collect();
        order_of(joined?)
    }
}

/// The rows of a whole view in the order of some of their columns, for a full refresh. Only those
/// columns are copied to sort them: the rows stay in their batches, and [`Ordered::pick`] names a
/// few at a time to be copied.
#[derive(Debug)]
pub(super) struct Ordered<'a> {
    rows: &'a [RecordBatch],
    /// The number of rows before the end of each batch.
    ends: Vec<usize>,
    order: UInt32Array,
}

/// The next rows of an [`Ordered`], not copied yet.
#[derive(Debug)]
pub(super) struct Pick<'a> {
    /// The batches the rows are in, numbered as they are met: a string view keeps the buffers of
    /// every array it was given.
    used: Vec<&'a RecordBatch>,
    /// The batch and the row in it.
    rows: Vec<(usize, usize)>,
    /// The bytes of the copy.
    bytes: usize,
    /// What Arrow holds beside the copy for each column, which it copies one after the other.
    scratch: Vec<usize>,
}

impl<'a> Ordered<'a> {
    /// `rows` in the order `order`; `None` when it is not an order of all of them.
    pub(super) fn of(rows: &'a [RecordBatch], order: UInt32Array) -> Option<Self> {
        let mut count = 0_usize;
        let ends = rows
            .iter()
            .map(|b| {
                count += b.num_rows();
                count
            })
            .collect();
        (order.len() == count).then_some(Self { rows, ends, order })
    }

    pub(super) fn len(&self) -> usize {
        self.order.len()
    }

    /// The bytes held beside the rows, with those a [`Pick`] takes before it is copied: a number for
    /// each batch, and for each of its rows the batch and the row, in lists that grow by doubling.
    pub(super) fn held(&self) -> usize {
        let batches = self.ends.len().saturating_mul(8 + 16);
        let picked = self.len().min(CHUNK_ROWS).saturating_mul((8 + 16) * 3);
        let order = self.order.get_array_memory_size();
        order.saturating_add(batches).saturating_add(picked)
    }

    /// The rows from `start` of the order on, as many as one chunk takes. Copies nothing. `None` at
    /// the end, or when a row cannot be sized.
    pub(super) fn pick(&self, start: usize) -> Option<Pick<'a>> {
        let mut pick = Pick {
            used: Vec::new(),
            rows: Vec::new(),
            bytes: 0,
            scratch: Vec::new(),
        };
        // What the next row adds to `pick.scratch`.
        let mut more: Vec<usize> = Vec::new();
        let mut number = vec![None; self.rows.len()];
        for row in self.order.values().get(start..)?.iter().take(CHUNK_ROWS) {
            let row = usize::try_from(*row).ok()?;
            let at = self.ends.partition_point(|end| *end <= row);
            let first = at
                .checked_sub(1)
                .and_then(|b| self.ends.get(b))
                .map_or(0, |end| *end);
            let batch = self.rows.get(at)?;
            let number = number.get_mut(at)?;
            let mut bytes = pick.bytes;
            let mut scratch = 0_usize;
            more.clear();
            pick.scratch.resize(batch.num_columns(), 0);
            for (column, held) in batch.columns().iter().zip(&pick.scratch) {
                let cost = row_cost(column, row - first)?;
                bytes = bytes.saturating_add(cost.bytes);
                let mut added = cost.scratch;
                if number.is_none() {
                    added = added.saturating_add(source_scratch(column));
                }
                scratch = scratch.max(held.saturating_add(added));
                more.push(added);
            }
            if bytes.max(scratch) > CHUNK_BYTES && !pick.rows.is_empty() {
                break;
            }
            pick.bytes = bytes;
            for (held, added) in pick.scratch.iter_mut().zip(&more) {
                *held = held.saturating_add(*added);
            }
            let n = if let Some(n) = *number {
                n
            } else {
                pick.used.push(batch);
                *number.insert(pick.used.len() - 1)
            };
            pick.rows.push((n, row - first));
        }
        (!pick.rows.is_empty()).then_some(pick)
    }
}

impl Pick<'_> {
    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    /// The bytes [`Pick::batch`] needs at most: a list grows by doubling, the views are made twice,
    /// and what Arrow holds for a column goes before the next one.
    pub(super) fn room(&self) -> usize {
        let scratch = self.scratch.iter().max().copied().unwrap_or(0);
        self.bytes.saturating_mul(2).saturating_add(scratch)
    }

    /// The rows as one batch; `None` when Arrow cannot put them in one.
    pub(super) fn batch(&self) -> Option<RecordBatch> {
        let chunk =
            arrow_select::interleave::interleave_record_batch(&self.used, &self.rows).ok()?;
        // The views point into the buffers of all those batches, and a buffer counts whole.
        let columns = chunk.columns().iter().map(|c| match c.data_type() {
            ArrowType::Utf8View => Arc::new(c.as_string_view().gc()) as ArrayRef,
            ArrowType::BinaryView => Arc::new(c.as_binary_view().gc()) as ArrayRef,
            _ => ArrayRef::clone(c),
        });
        RecordBatch::try_new(chunk.schema(), columns.collect()).ok()
    }
}

#[cfg(test)]
mod tests;
