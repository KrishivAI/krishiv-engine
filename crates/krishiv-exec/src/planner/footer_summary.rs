// SPDX-License-Identifier: Apache-2.0
//! [`FooterSummary`]: exact counts and bounds of a Parquet table's data columns, merged over its
//! row groups while the footers are read (0.4 F5-MD, `krishiv.optimizer.metadataAnswers = all`).
//!
//! It is not the optimizer's [`TableStats`](krishiv_optimizer::TableStats), which may be an
//! estimate: every number here is what a scan of the table would compute, and a column the footers
//! do not prove it for has none. What makes a column unprovable:
//! - a file that lacks it, names it in another case or twice, or stores it in another type than
//!   the table's; a column found by field id;
//! - a row group without its null count;
//! - for the bounds, a row group that has values and no exact bounds, and every type but signed
//!   integers, booleans, decimals of up to 18 digits, dates and timestamps;
//! - a date or timestamp old enough for the calendars to differ: the scan may refuse it.
//!
//! A row group without a row, or without a value in the column, has no bounds and needs none.

use std::cmp::Ordering;
use std::collections::HashMap;

use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_io::{ColumnStatistics, FIELD_ID_KEY, FileMetadata, FileStatistics, ScalarValue};
use krishiv_plan::Literal;
use krishiv_types::{DataType, DecimalType};

use super::metadata_answer::compare;

/// The values of a column over the row groups so far.
#[derive(Debug, Clone, PartialEq)]
enum Range {
    Unknown,
    /// No value that is not NULL.
    Empty,
    Of(Literal, Literal),
}

#[derive(Debug, Clone)]
struct Column {
    /// Its values that are not NULL; `None`: not known.
    values: Option<u64>,
    range: Range,
}

impl Column {
    const UNKNOWN: Self = Self {
        values: None,
        range: Range::Unknown,
    };

    fn known(&self) -> bool {
        self.values.is_some() || self.range != Range::Unknown
    }
}

/// The exact counts and bounds of a table's data columns (see the module docs).
#[derive(Debug)]
pub(super) struct FooterSummary {
    /// In the order of the table's fields.
    columns: Vec<Column>,
    index: HashMap<String, usize>,
}

impl FooterSummary {
    /// No file yet.
    pub(super) fn new(table: &Schema) -> Self {
        let columns = table
            .fields()
            .iter()
            .map(|f| {
                if countable(f.data_type()) && !f.metadata().contains_key(FIELD_ID_KEY) {
                    Column {
                        values: Some(0),
                        range: Range::Empty,
                    }
                } else {
                    Column::UNKNOWN
                }
            })
            .collect();
        let index = table
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().clone(), i))
            .collect();
        Self { columns, index }
    }

    /// Adds a file of the table `table`.
    pub(super) fn file(&mut self, table: &Schema, meta: &dyn FileMetadata) {
        if !self.columns.iter().any(Column::known) {
            return;
        }
        let Some(groups) = row_groups(meta) else {
            self.columns.fill(Column::UNKNOWN);
            return;
        };
        if groups.is_empty() {
            return;
        }
        let schema = meta.schema();
        for (column, field) in self.columns.iter_mut().zip(table.fields()) {
            if !column.known() {
                continue;
            }
            if !stored_as(&schema, field) {
                *column = Column::UNKNOWN;
                continue;
            }
            let mut at = 0;
            for (rows, stats) in &groups {
                match find(stats, field.name(), &mut at) {
                    Some(s) => column.add(*rows, s, field.data_type()),
                    None => *column = Column::UNKNOWN,
                }
                if !column.known() {
                    break;
                }
            }
        }
    }

    /// `count(name)`.
    pub(super) fn count(&self, name: &str) -> Option<Literal> {
        let values = self.column(name)?.values?;
        Some(Literal::Long(i64::try_from(values).ok()?))
    }

    /// `min(name)` and `max(name)` of a column of type `t`, both NULL for one without a value.
    pub(super) fn bounds(&self, name: &str, t: &DataType) -> Option<(Literal, Literal)> {
        // A column without a value has bounds of every type: those not answered are left out here.
        if !bounded(t) {
            return None;
        }
        match &self.column(name)?.range {
            Range::Unknown => None,
            Range::Empty => {
                let null = Literal::Null(Some(t.clone()));
                Some((null.clone(), null))
            }
            Range::Of(min, max) => Some((min.clone(), max.clone())),
        }
    }

    fn column(&self, name: &str) -> Option<&Column> {
        self.columns.get(*self.index.get(name)?)
    }
}

impl Column {
    /// Adds a row group of `rows` rows with the statistics `s` of this column, of Arrow type `t`.
    fn add(&mut self, rows: u64, s: &ColumnStatistics, t: &ArrowType) {
        let Some(nulls) = s.null_count.exact().copied().filter(|n| *n <= rows) else {
            *self = Self::UNKNOWN;
            return;
        };
        self.values = self.values.and_then(|v| v.checked_add(rows - nulls));
        if nulls == rows {
            return;
        }
        let bounds = s
            .min
            .exact()
            .and_then(|v| literal(v, t))
            .zip(s.max.exact().and_then(|v| literal(v, t)));
        if bounds.is_none() && may_not_read_as_stored(t) {
            self.values = None;
        }
        self.range = bounds
            .and_then(|(min, max)| extend(&self.range, min, max))
            .unwrap_or(Range::Unknown);
    }
}

/// `range` with the bounds of one more row group.
fn extend(range: &Range, min: Literal, max: Literal) -> Option<Range> {
    if compare(&min, &max)? == Ordering::Greater {
        return None;
    }
    Some(match range {
        Range::Unknown => return None,
        Range::Empty => Range::Of(min, max),
        Range::Of(a, b) => Range::Of(
            if compare(&min, a)? == Ordering::Less {
                min
            } else {
                a.clone()
            },
            if compare(&max, b)? == Ordering::Greater {
                max
            } else {
                b.clone()
            },
        ),
    })
}

/// The row groups with rows, and their row counts; `None`: the footer does not say.
fn row_groups(meta: &dyn FileMetadata) -> Option<Vec<(u64, &FileStatistics)>> {
    let units = usize::try_from(meta.unit_count()?).ok()?;
    let mut groups = Vec::with_capacity(units);
    for i in 0..units {
        let stats = meta.unit_statistics(i)?;
        let rows = *stats.rows.exact()?;
        if rows > 0 {
            groups.push((rows, stats));
        }
    }
    Some(groups)
}

/// Whether a file of schema `file` has the table column `field` once, under its own name and in its
/// own type.
fn stored_as(file: &Schema, field: &Field) -> bool {
    let name = field.name().to_lowercase();
    let mut same = file
        .fields()
        .iter()
        .filter(|f| f.name().to_lowercase() == name);
    match (same.next(), same.next()) {
        (Some(f), None) => f.name() == field.name() && same_type(f.data_type(), field.data_type()),
        _ => false,
    }
}

/// The statistics of the top-level column `name`. `at` is where the row group before had them: the
/// row groups of a file list its columns in one order.
fn find<'a>(stats: &'a FileStatistics, name: &str, at: &mut usize) -> Option<&'a ColumnStatistics> {
    let is = |c: &ColumnStatistics| matches!(c.path.0.as_slice(), [n] if n == name);
    if !stats.columns.get(*at).is_some_and(is) {
        *at = stats.columns.iter().position(is)?;
    }
    stats.columns.get(*at)
}

fn same_type(a: &ArrowType, b: &ArrowType) -> bool {
    use ArrowType as A;
    a == b
        || matches!((a, b), (A::Utf8 | A::Utf8View, A::Utf8 | A::Utf8View))
        || matches!(
            (a, b),
            (A::Binary | A::BinaryView, A::Binary | A::BinaryView)
        )
}

/// The types whose `count` is answered.
fn countable(t: &ArrowType) -> bool {
    use ArrowType as A;
    matches!(
        t,
        A::Boolean
            | A::Int8
            | A::Int16
            | A::Int32
            | A::Int64
            | A::Float32
            | A::Float64
            | A::Decimal64(..)
            | A::Decimal128(..)
            | A::Date32
            | A::Timestamp(TimeUnit::Microsecond, _)
            | A::Utf8
            | A::Utf8View
            | A::Binary
            | A::BinaryView
    )
}

/// The types whose bounds are answered.
fn bounded(t: &DataType) -> bool {
    match t {
        DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz => true,
        DataType::Decimal(d) => {
            u32::from(d.precision()) <= u32::from(krishiv_types::arrow::DECIMAL64_MAX_PRECISION)
        }
        _ => false,
    }
}

/// Whether a stored value of this type may be refused or changed by the scan (an integer that its
/// 8 or 16 bits do not hold, an old date), so that without bounds not even the count is known.
fn may_not_read_as_stored(t: &ArrowType) -> bool {
    matches!(
        t,
        ArrowType::Int8 | ArrowType::Int16 | ArrowType::Date32 | ArrowType::Timestamp(..)
    )
}

/// A bound in the table's type `t`; `None` for a value the scan may not read as it is stored, and
/// for a type whose bounds are not answered.
fn literal(v: &ScalarValue, t: &ArrowType) -> Option<Literal> {
    use ArrowType as A;
    use ScalarValue as S;
    if !krishiv_io::calendar_switch::reads_as_stored(v) {
        return None;
    }
    Some(match (v, t) {
        (S::Boolean(x), A::Boolean) => Literal::Boolean(*x),
        (S::Int8(x), A::Int8) => Literal::Byte(*x),
        (S::Int16(x), A::Int16) => Literal::Short(*x),
        (S::Int32(x), A::Int32) => Literal::Integer(*x),
        (S::Int64(x), A::Int64) => Literal::Long(*x),
        (S::Date32(x), A::Date32) => Literal::Date(*x),
        (S::TimestampMicros(x), A::Timestamp(TimeUnit::Microsecond, Some(_))) => {
            Literal::Timestamp(*x)
        }
        (S::TimestampMicros(x), A::Timestamp(TimeUnit::Microsecond, None)) => {
            Literal::TimestampNtz(*x)
        }
        (
            S::Decimal128 {
                unscaled,
                precision,
                scale,
            },
            A::Decimal64(p, s),
        ) if precision == p
            && scale == s
            && unscaled.unsigned_abs() < 10_u128.pow(u32::from(*p)) =>
        {
            Literal::Decimal {
                unscaled: *unscaled,
                data_type: DecimalType::try_new(u32::from(*p), u32::try_from(*s).ok()?).ok()?,
            }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests;
