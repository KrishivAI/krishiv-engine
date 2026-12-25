// SPDX-License-Identifier: Apache-2.0
//! The declared types and the bytes of parameters.

use super::*;
use crate::clock::SparkLine;
use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::{
    BinaryArray, Date32Array, Decimal128Array, Int8Array, Int64Array, ListArray, StringArray,
    StringViewArray, TimestampMicrosecondArray,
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

    let dates = Date32Array::from(vec![0]);
    assert_eq!(
        encoded(&dates, &ColumnType::Date, 0),
        Ok(text("1970-01-01 +01"))
    );
    let times = TimestampMicrosecondArray::from(vec![0]);
    assert_eq!(
        encoded(&times, &ColumnType::Timestamp, 0),
        Ok(text("1970-01-01 01:00:00+01"))
    );
    assert_eq!(
        encoded(&times, &ColumnType::TimestampNtz, 0),
        Ok(text("1970-01-01 00:00:00+01"))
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
    let time = ColumnType::Time(6);
    let unsupported = EncodeError::Unsupported { position: 3 };
    assert_eq!(encoded(&array, &time, 0), Err(unsupported));
    assert_eq!(encoded(&array, &time, 1), Ok(Parameter::Null));
    assert_eq!(
        encoded(&array, &ColumnType::Int, 0),
        Err(EncodeError::Mismatch { position: 3 })
    );
}
