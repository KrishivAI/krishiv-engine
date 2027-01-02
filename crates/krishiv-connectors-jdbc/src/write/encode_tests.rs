// SPDX-License-Identifier: Apache-2.0
//! The declared types and the bytes of parameters.

use super::*;
use crate::clock::SparkLine;
use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::{
    Array, BinaryArray, Date32Array, Decimal32Array, Decimal64Array, Decimal128Array, Int8Array,
    Int64Array, ListArray, StringArray, StringViewArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{Format, IsNull, ToSql, Type};

use crate::write::postgres::wire::declared;

fn berlin() -> ZoneRef {
    resolve_zone("Europe/Berlin").unwrap()
}

fn encoded<'a>(
    array: &'a dyn Array,
    column: &ColumnType,
    row: usize,
) -> Result<Parameter<'a>, EncodeError> {
    let zone = berlin();
    parameter(
        array,
        Some(column),
        row,
        3,
        &Clock::new(&zone, SparkLine::V4),
        DateText::WithOffset,
    )
}

fn text(value: &str) -> Parameter<'static> {
    Parameter::Text(value.to_owned())
}

fn sent(parameter: &Parameter<'_>) -> Vec<u8> {
    let mut out = BytesMut::new();
    assert!(matches!(
        parameter.to_sql_checked(&Type::UNKNOWN, &mut out),
        Ok(IsNull::No)
    ));
    assert_eq!(out.len(), parameter.size());
    out.to_vec()
}

#[test]
fn small_integers_are_sent_as_int4() {
    let array = Int8Array::from(vec![Some(-2), None]);
    let value = encoded(&array, &ColumnType::Byte, 0).unwrap();
    assert_eq!(value, Parameter::Int(-2));
    assert_eq!(sent(&value), (-2_i32).to_be_bytes());
    assert_eq!(declared(Some(&ColumnType::Byte)), Type::INT4);
    assert_eq!(declared(Some(&ColumnType::Short)), Type::INT4);
    assert_eq!(encoded(&array, &ColumnType::Byte, 1), Ok(Parameter::Null));
}

#[test]
fn text_and_bytes_are_borrowed() {
    let utf8 = StringArray::from(vec!["a\"b"]);
    let view = StringViewArray::from(vec!["a long string that is not inlined"]);
    let binary = BinaryArray::from(vec![&b"\x00\xff"[..]]);
    assert_eq!(
        encoded(&utf8, &ColumnType::Varchar(5), 0),
        Ok(Parameter::Str("a\"b"))
    );
    assert_eq!(
        encoded(&view, &ColumnType::String, 0),
        Ok(Parameter::Str("a long string that is not inlined"))
    );
    let bytes = encoded(&binary, &ColumnType::Binary, 0).unwrap();
    assert_eq!(sent(&bytes), b"\x00\xff");
    assert!(matches!(bytes.encode_format(&Type::BYTEA), Format::Binary));
}

#[test]
fn decimals_dates_and_times_are_text() {
    let decimals = Decimal128Array::from(vec![-12_345])
        .with_precision_and_scale(10, 3)
        .unwrap();
    let value = encoded(&decimals, &ColumnType::Decimal(10, 3), 0).unwrap();
    assert_eq!(value, text("-12.345"));
    assert!(matches!(value.encode_format(&Type::NUMERIC), Format::Text));
    // `to_arrow` gives the narrow carriers up to precision 18.
    let medium = Decimal64Array::from(vec![-12_345])
        .with_precision_and_scale(10, 3)
        .unwrap();
    let small = Decimal32Array::from(vec![-12_345])
        .with_precision_and_scale(9, 3)
        .unwrap();
    for (array, precision) in [(&medium as &dyn Array, 10), (&small, 9)] {
        let value = encoded(array, &ColumnType::Decimal(precision, 3), 0);
        assert_eq!(value, Ok(text("-12.345")));
    }

    let dates = Date32Array::from(vec![0]);
    assert_eq!(
        encoded(&dates, &ColumnType::Date, 0),
        Ok(text("1970-01-01"))
    );
    let times = TimestampMicrosecondArray::from(vec![0]);
    assert_eq!(
        encoded(&times, &ColumnType::Timestamp, 0),
        Ok(text("1970-01-01 01:00:00+01"))
    );
    assert_eq!(
        encoded(&times, &ColumnType::TimestampNtz, 0),
        Ok(text("1970-01-01 00:00:00"))
    );
    assert_eq!(declared(Some(&ColumnType::Timestamp)), Type::UNKNOWN);
}

#[test]
fn arrays_are_quoted_text_of_the_element_type() {
    let mut lists = ListBuilder::new(ListBuilder::new(Int32Builder::new()));
    lists.values().values().append_value(1);
    lists.values().values().append_null();
    lists.values().append(true);
    lists.values().append(true);
    lists.append(true);
    let lists: ListArray = lists.finish();
    let nested = ColumnType::Array(Box::new(ColumnType::Array(Box::new(ColumnType::Int))));
    assert_eq!(encoded(&lists, &nested, 0), Ok(text("{{\"1\",NULL},{}}")));
    assert_eq!(declared(Some(&nested)), Type::INT4_ARRAY);

    let mut quoted = String::new();
    push_quoted(&mut quoted, "a\\\"NULL");
    assert_eq!(quoted, "\"a\\\\\\\"NULL\"");
}

#[test]
fn unwritable_types_fail_only_for_values() {
    let array = Int64Array::from(vec![Some(1), None]);
    let zone = berlin();
    let clock = Clock::new(&zone, SparkLine::V4);
    let unsupported = EncodeError::Unsupported { position: 3 };
    assert_eq!(
        parameter(&array, None, 0, 3, &clock, DateText::WithOffset),
        Err(unsupported)
    );
    assert_eq!(
        parameter(&array, None, 1, 3, &clock, DateText::WithOffset),
        Ok(Parameter::Null)
    );
    assert_eq!(
        encoded(&array, &ColumnType::Int, 0),
        Err(EncodeError::Mismatch { position: 3 })
    );
}

#[test]
fn times_and_nanoseconds_are_rounded_to_microseconds() {
    let time = ColumnType::Time(9);
    let times = Time64NanosecondArray::from(vec![3_723_120_000_499, 86_399_999_999_500]);
    assert_eq!(encoded(&times, &time, 0), Ok(text("01:02:03.12")));
    assert_eq!(encoded(&times, &time, 1), Ok(text("24:00:00")));

    // Half a microsecond before 1970, a wall time or an instant.
    let nanos = ColumnType::TimestampNanos(9);
    let wall = TimestampNanosecondArray::from(vec![-500, -501]);
    assert_eq!(encoded(&wall, &nanos, 0), Ok(text("1970-01-01 00:00:00")));
    assert_eq!(
        encoded(&wall, &nanos, 1),
        Ok(text("1969-12-31 23:59:59.999999"))
    );
    let instant = wall.with_timezone("UTC");
    assert_eq!(
        encoded(&instant, &nanos, 0),
        Ok(text("1970-01-01 01:00:00"))
    );
    assert_eq!(
        encoded(&times, &nanos, 0),
        Err(EncodeError::Mismatch { position: 3 })
    );
}
