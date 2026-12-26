// SPDX-License-Identifier: Apache-2.0
//! The width of a row in memory (design `0.4-MEM-EST` 4.5): what a batch, a join arena or an
//! aggregate key holds of each column, from the column's Arrow carrier and, for variable-width
//! columns, the mean value length [`ColumnStats::avg_width`] gives. Not Spark's `defaultSize`,
//! which stays where it is Spark-observable (the broadcast threshold, `EXPLAIN COST` sizes).

use krishiv_types::DataType;

use crate::stats::TableStats;

/// The bytes of a string or binary view (`Utf8View`, `BinaryView`): length, prefix and the
/// buffer reference. A value's bytes past it live in a data buffer.
pub const VIEW_BYTES: f64 = 16.0;

/// The value length taken for a string column without a width statistic (Spark's
/// `StringType.defaultSize`).
pub const DEFAULT_STRING_BYTES: f64 = 20.0;

/// The value length taken for a binary column without a width statistic (Spark's
/// `BinaryType.defaultSize`).
pub const DEFAULT_BINARY_BYTES: f64 = 100.0;

/// The estimated width of a row, and what it rests on.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RowBytes {
    /// Bytes per row.
    pub bytes: f64,
    /// Some variable-width column had no width statistic: its length is a typed default.
    pub defaulted: bool,
    /// Some column holds values of unknown count (arrays, maps, variants): one element is
    /// counted, so the width can only be low.
    pub lower_bound: bool,
}

impl RowBytes {
    fn add(&mut self, other: Self) {
        self.bytes += other.bytes;
        self.defaulted |= other.defaulted;
        self.lower_bound |= other.lower_bound;
    }

    const fn fixed(bytes: f64) -> Self {
        Self {
            bytes,
            defaulted: false,
            lower_bound: false,
        }
    }
}

/// The estimated bytes of a row of `columns` (name, type) in memory, with each top-level
/// column's [`ColumnStats::avg_width`] from `stats` when it has one.
///
/// [`ColumnStats::avg_width`]: crate::ColumnStats::avg_width
#[must_use]
pub fn row_bytes<'a>(
    columns: impl IntoIterator<Item = (&'a str, &'a DataType)>,
    stats: Option<&TableStats>,
) -> RowBytes {
    row_bytes_of(columns.into_iter().map(|(name, data_type)| {
        let width = stats
            .and_then(|s| s.columns.get(name))
            .and_then(|c| c.avg_width);
        (data_type, width)
    }))
}

/// The estimated bytes of a row of `columns` (type, mean value length): as [`row_bytes`], with
/// each column's width given, for example [`AttrStats::avg_width`] of a planned relation's
/// output. A width that is negative or not finite counts as unknown.
///
/// [`AttrStats::avg_width`]: crate::AttrStats::avg_width
#[must_use]
pub fn row_bytes_of<'a>(
    columns: impl IntoIterator<Item = (&'a DataType, Option<f64>)>,
) -> RowBytes {
    let mut row = RowBytes::default();
    for (data_type, width) in columns {
        let width = width.filter(|w| w.is_finite() && *w >= 0.0);
        row.add(value_bytes(data_type, width));
    }
    row
}

/// The bytes of one value of `t`; `width` is the mean length of a variable-width value.
fn value_bytes(t: &DataType, width: Option<f64>) -> RowBytes {
    let variable = |default: f64| RowBytes {
        bytes: VIEW_BYTES + width.unwrap_or(default),
        defaulted: width.is_none(),
        lower_bound: false,
    };
    match t {
        DataType::Null => RowBytes::fixed(0.0),
        DataType::Boolean | DataType::Byte => RowBytes::fixed(1.0),
        DataType::Short => RowBytes::fixed(2.0),
        DataType::Integer
        | DataType::Float
        | DataType::Date
        | DataType::YearMonthInterval { .. } => RowBytes::fixed(4.0),
        DataType::Decimal(d) if d.precision() > 18 => RowBytes::fixed(16.0),
        DataType::CalendarInterval => RowBytes::fixed(16.0),
        DataType::String | DataType::CollatedString(_) => variable(DEFAULT_STRING_BYTES),
        DataType::Binary => variable(DEFAULT_BINARY_BYTES),
        // A spatial value: its SRID and its WKB bytes.
        DataType::Geometry { .. } | DataType::Geography { .. } => {
            let mut v = RowBytes::fixed(4.0);
            v.add(variable(DEFAULT_BINARY_BYTES));
            v
        }
        // A variant's value and metadata bytes, of unknown size.
        DataType::Variant => {
            let mut v = value_bytes(&DataType::Binary, None);
            v.add(value_bytes(&DataType::Binary, None));
            v.lower_bound = true;
            v
        }
        // An offset and one element (or entry): the count is unknown.
        DataType::Array(a) => {
            let mut v = RowBytes::fixed(4.0);
            v.add(value_bytes(a.element_type(), None));
            v.lower_bound = true;
            v
        }
        DataType::Map(m) => {
            let mut v = RowBytes::fixed(4.0);
            v.add(value_bytes(m.key_type(), None));
            v.add(value_bytes(m.value_type(), None));
            v.lower_bound = true;
            v
        }
        DataType::Struct(s) => {
            let mut v = RowBytes::default();
            for f in s.fields() {
                v.add(value_bytes(f.data_type(), None));
            }
            v
        }
        DataType::Udt(u) => value_bytes(u.sql_type(), width),
        // Long, Double, decimals of up to 18 digits, timestamps, times, day-time intervals.
        _ => RowBytes::fixed(8.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ColumnStats;
    use krishiv_types::{ArrayType, DecimalType, StructField, StructType};
    use std::sync::Arc;

    fn stats(column: &str, avg_width: Option<f64>) -> TableStats {
        let mut s = TableStats::default();
        s.columns.insert(
            column.to_owned(),
            ColumnStats {
                avg_width,
                ..ColumnStats::default()
            },
        );
        s
    }

    #[test]
    fn fixed_types_take_their_carrier_width() {
        let dec = |p| DataType::Decimal(DecimalType::try_new(p, 2).unwrap());
        let cols = [
            ("a", DataType::Integer),
            ("b", DataType::Long),
            ("c", dec(12)),
            ("d", dec(30)),
            ("e", DataType::Boolean),
            ("f", DataType::Date),
            ("g", DataType::CalendarInterval),
        ];
        let row = row_bytes(cols.iter().map(|(n, t)| (*n, t)), None);
        assert_eq!(
            row,
            RowBytes {
                bytes: 4.0 + 8.0 + 8.0 + 16.0 + 1.0 + 4.0 + 16.0,
                defaulted: false,
                lower_bound: false
            }
        );
    }

    #[test]
    fn a_string_takes_its_view_and_the_measured_length() {
        let t = DataType::String;
        let measured = row_bytes([("s", &t)], Some(&stats("s", Some(25.5))));
        assert_eq!(measured.bytes, VIEW_BYTES + 25.5);
        assert!(!measured.defaulted);
        // Without the statistic, or with another column's, the typed default.
        for s in [
            None,
            Some(stats("other", Some(3.0))),
            Some(stats("s", None)),
        ] {
            let row = row_bytes([("s", &t)], s.as_ref());
            assert_eq!(row.bytes, VIEW_BYTES + DEFAULT_STRING_BYTES);
            assert!(row.defaulted);
        }
        // A width that is no length is ignored.
        let bad = row_bytes([("s", &t)], Some(&stats("s", Some(f64::NAN))));
        assert!(bad.defaulted);
        let bin = row_bytes([("b", &DataType::Binary)], None);
        assert_eq!(bin.bytes, VIEW_BYTES + DEFAULT_BINARY_BYTES);
    }

    #[test]
    fn nested_values_are_a_lower_bound() {
        let array = DataType::Array(Arc::new(ArrayType::new(DataType::Long, true)));
        let row = row_bytes([("a", &array)], None);
        assert_eq!(row.bytes, 12.0);
        assert!(row.lower_bound && !row.defaulted);
        let st = DataType::Struct(StructType::new(vec![
            StructField::new("x", DataType::Integer, true),
            StructField::new("y", DataType::String, true),
        ]));
        let row = row_bytes([("s", &st)], Some(&stats("s", Some(1.0))));
        // A struct's string field has no statistic of its own.
        assert_eq!(row.bytes, 4.0 + VIEW_BYTES + DEFAULT_STRING_BYTES);
        assert!(row.defaulted && !row.lower_bound);
        let variant = row_bytes([("v", &DataType::Variant)], None);
        assert!(variant.lower_bound && variant.defaulted);
    }
}
