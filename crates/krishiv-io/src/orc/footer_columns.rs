// SPDX-License-Identifier: Apache-2.0
//! The column statistics and sizes of an ORC footer, for a table format that
//! lists the file in its metadata (Iceberg's `add_files`), as Iceberg's
//! `OrcMetrics` reads them. Columns inside a list, a map or a union have none.

use super::schema::{DataType, NamedColumn, RootDataType};
use super::statistics::{ColumnStatistics as OrcStatistics, TypeStatistics};
use crate::request::{ColumnPath, ScalarValue};
use crate::stats::{ColumnStatistics, Precision};

/// The bytes on disk of every column that is not inside a list, a map or a
/// union, structs included.
pub(super) fn column_sizes(root: &RootDataType, stats: &[OrcStatistics]) -> Vec<(ColumnPath, u64)> {
    let mut out = Vec::new();
    walk(root.children(), &mut Vec::new(), &mut |path, ty| {
        let bytes = stats
            .get(ty.column_index())
            .and_then(OrcStatistics::bytes_on_disk);
        if let Some(bytes) = bytes {
            out.push((ColumnPath(path.to_vec()), bytes));
        }
    });
    out
}

/// The statistics of every leaf that is not inside a list, a map or a union.
pub(super) fn footer_columns(
    root: &RootDataType,
    stats: &[OrcStatistics],
    rows: u64,
) -> Vec<ColumnStatistics> {
    let mut out = Vec::new();
    walk(root.children(), &mut Vec::new(), &mut |path, ty| {
        if matches!(
            ty,
            DataType::Struct { .. }
                | DataType::List { .. }
                | DataType::Map { .. }
                | DataType::Union { .. }
        ) {
            return;
        }
        let Some(s) = stats.get(ty.column_index()) else {
            return;
        };
        let mut column = ColumnStatistics::new(ColumnPath(path.to_vec()));
        // The rows the column has no value for, whatever `has_null` says: a
        // null struct also leaves its fields without a value.
        if let Some(n) = s.number_of_values().and_then(|n| rows.checked_sub(n)) {
            column.null_count = Precision::Exact(n);
        }
        if s.number_of_values().is_some_and(|n| n > 0)
            && let Some((min, max)) = s.type_statistics().map(|t| bounds(t, ty, s))
        {
            column.min = min.map_or(Precision::Absent, Precision::Exact);
            column.max = max.map_or(Precision::Absent, Precision::Exact);
        }
        out.push(column);
    });
    out
}

/// Calls `f` with every column not inside a list, a map or a union.
fn walk(columns: &[NamedColumn], path: &mut Vec<String>, f: &mut impl FnMut(&[String], &DataType)) {
    for column in columns {
        path.push(column.name().to_owned());
        f(path, column.data_type());
        if let DataType::Struct { children, .. } = column.data_type() {
            walk(children, path, f);
        }
        path.pop();
    }
}

type Bounds = (Option<ScalarValue>, Option<ScalarValue>);

fn bounds(stats: &TypeStatistics, ty: &DataType, column: &OrcStatistics) -> Bounds {
    match stats {
        // The footer keeps every integer as 64 bits and every float as a double: a bound takes
        // the column's type, which the table's `int` and `float` bounds need.
        TypeStatistics::Integer { min, max, .. } => {
            let value = |v: i64| match ty {
                DataType::Byte { .. } | DataType::Short { .. } | DataType::Int { .. } => {
                    i32::try_from(v).ok().map(ScalarValue::Int32)
                }
                _ => Some(ScalarValue::Int64(v)),
            };
            (min.and_then(value), max.and_then(value))
        }
        // ORC writers disagree on NaN: a NaN bound says nothing.
        TypeStatistics::Double { min, max, .. } => {
            let value = |v: f64| match ty {
                #[expect(clippy::cast_possible_truncation, reason = "the double of a float")]
                DataType::Float { .. } => ScalarValue::Float32(v as f32),
                _ => ScalarValue::Float64(v),
            };
            (
                min.map(|v| value(if v.is_nan() { f64::NEG_INFINITY } else { v })),
                max.map(|v| value(if v.is_nan() { f64::INFINITY } else { v })),
            )
        }
        TypeStatistics::String {
            lower_bound,
            upper_bound,
            is_exact_min,
            is_exact_max,
            ..
        } => (
            lower_bound
                .clone()
                .filter(|_| *is_exact_min)
                .map(ScalarValue::Utf8),
            upper_bound
                .clone()
                .filter(|_| *is_exact_max)
                .map(ScalarValue::Utf8),
        ),
        TypeStatistics::Bucket { true_count } => {
            let all_true = column.number_of_values() == Some(*true_count);
            (
                Some(ScalarValue::Boolean(all_true)),
                Some(ScalarValue::Boolean(*true_count > 0)),
            )
        }
        TypeStatistics::Decimal { min, max, .. } => {
            let DataType::Decimal {
                precision, scale, ..
            } = ty
            else {
                return (None, None);
            };
            let value = |text: &str| {
                Some(ScalarValue::Decimal128 {
                    unscaled: unscaled(text, *scale)?,
                    precision: *precision,
                    scale: *scale,
                })
            };
            (value(min), value(max))
        }
        TypeStatistics::Date { min, max } => {
            (min.map(ScalarValue::Date32), max.map(ScalarValue::Date32))
        }
        TypeStatistics::Timestamp {
            min_utc,
            max_utc,
            min_nanos,
            max_nanos,
            ..
        } => (micros(*min_utc, *min_nanos), micros(*max_utc, *max_nanos)),
        TypeStatistics::Binary { .. } | TypeStatistics::Collection { .. } => (None, None),
    }
}

fn micros(ms: Option<i64>, nanos: i32) -> Option<ScalarValue> {
    let micros = ms?
        .checked_mul(1000)?
        .checked_add(i64::from(nanos.clamp(0, 999_999) / 1000))?;
    Some(ScalarValue::TimestampMicros(micros))
}

/// The unscaled value at `scale` of a plain decimal number; `None` when it has
/// more digits after the point than `scale`, or is no such number.
fn unscaled(text: &str, scale: i8) -> Option<i128> {
    let scale = usize::try_from(scale).ok()?;
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let fraction = fraction.trim_end_matches('0');
    let all_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if (whole.is_empty() && fraction.is_empty())
        || fraction.len() > scale
        || !all_digits(whole)
        || !all_digits(fraction)
    {
        return None;
    }
    let value: i128 = format!("0{whole}{fraction:0<scale$}").parse().ok()?;
    Some(if negative { -value } else { value })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orc::proto;

    fn stats(p: &proto::ColumnStatistics) -> OrcStatistics {
        OrcStatistics::try_from(p).unwrap()
    }

    #[test]
    fn decimals_take_the_columns_scale() {
        assert_eq!(unscaled("1.5", 2), Some(150));
        assert_eq!(unscaled("-0.05", 2), Some(-5));
        assert_eq!(unscaled("12", 0), Some(12));
        assert_eq!(unscaled("12.300", 1), Some(123));
        assert_eq!(unscaled(".5", 1), Some(5));
        assert_eq!(unscaled("1.55", 1), None);
        assert_eq!(unscaled("", 1), None);
        assert_eq!(unscaled("1e3", 1), None);
    }

    #[test]
    fn timestamps_use_the_utc_values_and_the_nanoseconds() {
        let ty = DataType::Timestamp { column_index: 1 };
        let mut p = proto::ColumnStatistics {
            number_of_values: Some(2),
            timestamp_statistics: Some(proto::TimestampStatistics {
                minimum: Some(7),
                maximum: Some(8),
                minimum_utc: Some(-1),
                maximum_utc: Some(2),
                minimum_nanos: Some(456_001),
                maximum_nanos: Some(1),
            }),
            ..Default::default()
        };
        let micros = |v| Some(ScalarValue::TimestampMicros(v));
        let s = stats(&p);
        let got = bounds(s.type_statistics().unwrap(), &ty, &s);
        assert_eq!(got, (micros(-544), micros(2000)));
        // Absent nanoseconds are ORC's defaults: 0 and 999,999.
        if let Some(t) = &mut p.timestamp_statistics {
            t.minimum_nanos = None;
            t.maximum_nanos = None;
        }
        let s = stats(&p);
        let got = bounds(s.type_statistics().unwrap(), &ty, &s);
        assert_eq!(got, (micros(-1000), micros(2999)));
    }

    #[test]
    fn int_and_float_bounds_take_the_columns_type() {
        let s = stats(&proto::ColumnStatistics {
            number_of_values: Some(2),
            int_statistics: Some(proto::IntegerStatistics {
                minimum: Some(-3),
                maximum: Some(7),
                sum: None,
            }),
            ..Default::default()
        });
        let t = s.type_statistics().unwrap();
        let int = |v| Some(ScalarValue::Int32(v));
        let long = |v| Some(ScalarValue::Int64(v));
        let ty = DataType::Short { column_index: 1 };
        assert_eq!(bounds(t, &ty, &s), (int(-3), int(7)));
        let ty = DataType::Long { column_index: 1 };
        assert_eq!(bounds(t, &ty, &s), (long(-3), long(7)));

        let s = stats(&proto::ColumnStatistics {
            number_of_values: Some(2),
            double_statistics: Some(proto::DoubleStatistics {
                minimum: Some(-1.5),
                maximum: Some(2.5),
                sum: None,
            }),
            ..Default::default()
        });
        let ty = DataType::Float { column_index: 1 };
        assert_eq!(
            bounds(s.type_statistics().unwrap(), &ty, &s),
            (
                Some(ScalarValue::Float32(-1.5)),
                Some(ScalarValue::Float32(2.5))
            )
        );
    }

    #[test]
    fn booleans_come_from_the_true_count() {
        let ty = DataType::Boolean { column_index: 1 };
        for (trues, min, max) in [(0, false, false), (1, false, true), (2, true, true)] {
            let s = stats(&proto::ColumnStatistics {
                number_of_values: Some(2),
                bucket_statistics: Some(proto::BucketStatistics { count: vec![trues] }),
                ..Default::default()
            });
            assert_eq!(
                bounds(s.type_statistics().unwrap(), &ty, &s),
                (
                    Some(ScalarValue::Boolean(min)),
                    Some(ScalarValue::Boolean(max))
                )
            );
        }
    }
}
