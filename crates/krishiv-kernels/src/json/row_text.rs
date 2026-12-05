// SPDX-License-Identifier: Apache-2.0
//! The `badRecord` text of a `FAILFAST` `from_json` error: the partial row as Spark's
//! `InternalRow.toString` prints it (`[1,null]`), with values in their internal form (a date as its days, a
//! timestamp as its microseconds, a map as `keys: [..], values: [..]`).

use std::fmt::Write as _;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, DurationMicrosecondType, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, IntervalYearMonthType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, IntervalUnit, TimeUnit};

use crate::text::{java_decimal_string, java_double_string, java_float_string32};

/// The row `toString` of the one-record read `result`: a struct's fields are the row's columns (all
/// `null` when the struct is), any other value is the row's only column.
pub(super) fn partial_row(result: &ArrayRef) -> String {
    let mut out = String::new();
    match result.as_struct_opt() {
        Some(row) => list(
            &mut out,
            row.columns()
                .iter()
                .map(|c| (c, if row.is_null(0) { None } else { Some(0) })),
        ),
        None => list(&mut out, [(result, Some(0))]),
    }
    out
}

/// `[v1,v2]`; a `None` index is a `null`.
fn list<'a>(out: &mut String, values: impl IntoIterator<Item = (&'a ArrayRef, Option<usize>)>) {
    out.push('[');
    for (i, (array, index)) in values.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match index {
            Some(index) => value(out, array, index),
            None => out.push_str("null"),
        }
    }
    out.push(']');
}

fn elements(out: &mut String, array: &ArrayRef) {
    list(out, (0..array.len()).map(|i| (array, Some(i))));
}

/// Row `i` of `array`.
fn value(out: &mut String, array: &ArrayRef, i: usize) {
    if array.is_null(i) || array.data_type() == &DataType::Null {
        out.push_str("null");
        return;
    }
    macro_rules! raw {
        ($t:ty) => {{
            let _ = write!(out, "{}", array.as_primitive::<$t>().value(i));
        }};
    }
    match array.data_type() {
        DataType::Boolean => {
            let _ = write!(out, "{}", array.as_boolean().value(i));
        }
        DataType::Int8 => raw!(Int8Type),
        DataType::Int16 => raw!(Int16Type),
        DataType::Int32 => raw!(Int32Type),
        DataType::Int64 => raw!(Int64Type),
        DataType::Date32 => raw!(Date32Type),
        DataType::Timestamp(TimeUnit::Microsecond, _) => raw!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => raw!(TimestampNanosecondType),
        DataType::Time64(TimeUnit::Microsecond) => raw!(Time64MicrosecondType),
        DataType::Time64(TimeUnit::Nanosecond) => raw!(Time64NanosecondType),
        DataType::Duration(TimeUnit::Microsecond) => raw!(DurationMicrosecondType),
        DataType::Interval(IntervalUnit::YearMonth) => raw!(IntervalYearMonthType),
        DataType::Float32 => {
            out.push_str(&java_float_string32(
                array.as_primitive::<Float32Type>().value(i),
            ));
        }
        DataType::Float64 => {
            out.push_str(&java_double_string(
                array.as_primitive::<Float64Type>().value(i),
            ));
        }
        DataType::Decimal128(_, scale) => out.push_str(&java_decimal_string(
            array.as_primitive::<Decimal128Type>().value(i),
            *scale,
        )),
        DataType::Utf8View => out.push_str(array.as_string_view().value(i)),
        DataType::Utf8 => out.push_str(array.as_string::<i32>().value(i)),
        // Java prints a byte array's identity hash (`[B@1a6b7add`), which differs on every run.
        DataType::Binary | DataType::BinaryView => out.push_str("[B@0"),
        DataType::Struct(_) => {
            let columns = array.as_struct().columns();
            list(out, columns.iter().map(|c| (c, Some(i))));
        }
        DataType::List(_) => elements(out, &array.as_list::<i32>().value(i)),
        DataType::Map(..) => {
            let entries = array.as_map().value(i);
            out.push_str("keys: ");
            elements(out, entries.column(0));
            out.push_str(", values: ");
            elements(out, entries.column(1));
        }
        // No other type is a `from_json` target.
        _ => out.push('?'),
    }
}
