// SPDX-License-Identifier: Apache-2.0
//! JSON rows of a small result (ADR 0067 §4 "JSON values"): an array of arrays in schema order;
//! 64-bit integers and decimals as strings (a browser's numbers lose them), NaN and infinities as
//! strings, timestamps in ISO 8601 (UTC with `Z` for `timestamp`, no offset for `timestamp_ntz`),
//! binary as base64, arrays and maps (`[[k, v], ...]`) and structs (objects) by the same rules, and
//! any other type as its display string. Batches are in the shapes the Arrow answer has
//! (`execute::arrow::spark_batch`).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, TimeUnit};
use krishiv_common::error::{InternalError, KrishivError};
use serde_json::{Map, Number, Value};

/// The most rows a JSON answer carries (HQ8, LR14).
pub(crate) const MAX_JSON_ROWS: u64 = 10_000;

/// The most Arrow bytes a result answered as JSON may take (HQ8, LR14: 10 MB).
pub(crate) const MAX_JSON_BYTES: u64 = 10 * 1024 * 1024;

fn internal(e: &dyn std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("a JSON result value: {e}"),
    }
    .into()
}

/// The rows of `batches` as JSON arrays.
///
/// # Errors
/// `INTERNAL_ERROR` when a value cannot be shown (an engine bug).
pub(crate) fn rows(batches: &[RecordBatch]) -> Result<Vec<Value>, KrishivError> {
    let mut out = Vec::with_capacity(batches.iter().map(RecordBatch::num_rows).sum());
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells = batch
                .columns()
                .iter()
                .map(|c| cell(c, row))
                .collect::<Result<Vec<_>, _>>()?;
            out.push(Value::Array(cells));
        }
    }
    Ok(out)
}

fn float(v: f64) -> Value {
    if v.is_nan() {
        Value::String("NaN".to_owned())
    } else if v.is_infinite() {
        Value::String(if v > 0.0 { "Infinity" } else { "-Infinity" }.to_owned())
    } else {
        Number::from_f64(v).map_or(Value::Null, Value::Number)
    }
}

/// Standard base64 with padding.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for group in bytes.chunks(3) {
        let b = [
            group[0],
            *group.get(1).unwrap_or(&0),
            *group.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (i, shift) in [18u32, 12, 6, 0].into_iter().enumerate() {
            if i <= group.len() {
                out.push(char::from(ALPHABET[((n >> shift) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// A microsecond timestamp as `YYYY-MM-DDTHH:MM:SS[.ffffff]`, proleptic Gregorian, UTC.
pub(super) fn iso_micros(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let mut s = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        tod / 3600,
        (tod / 60) % 60,
        tod % 60
    );
    if frac != 0 {
        s.push_str(&format!(".{frac:06}"));
    }
    s
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 to (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a month is 1 to 12 and a day 1 to 31"
    )]
    (y, m as u32, d as u32)
}

fn cell(column: &ArrayRef, row: usize) -> Result<Value, KrishivError> {
    if column.is_null(row) {
        return Ok(Value::Null);
    }
    Ok(match column.data_type() {
        DataType::Null => Value::Null,
        DataType::Boolean => Value::Bool(column.as_boolean().value(row)),
        DataType::Int8 => Value::from(column.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => Value::from(column.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => Value::from(column.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => Value::String(column.as_primitive::<Int64Type>().value(row).to_string()),
        DataType::Float32 => float(f64::from(column.as_primitive::<Float32Type>().value(row))),
        DataType::Float64 => float(column.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => Value::String(column.as_string::<i32>().value(row).to_owned()),
        DataType::LargeUtf8 => Value::String(column.as_string::<i64>().value(row).to_owned()),
        DataType::Utf8View => Value::String(column.as_string_view().value(row).to_owned()),
        DataType::Binary => Value::String(base64(column.as_binary::<i32>().value(row))),
        DataType::LargeBinary => Value::String(base64(column.as_binary::<i64>().value(row))),
        DataType::BinaryView => Value::String(base64(column.as_binary_view().value(row))),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let micros = column.as_primitive::<TimestampMicrosecondType>().value(row);
            let mut s = iso_micros(micros);
            if tz.is_some() {
                s.push('Z');
            }
            Value::String(s)
        }
        DataType::List(_) => list(&column.as_list::<i32>().value(row))?,
        DataType::LargeList(_) => list(&column.as_list::<i64>().value(row))?,
        DataType::FixedSizeList(_, _) => list(&column.as_fixed_size_list().value(row))?,
        DataType::Map(_, _) => {
            let entries = column.as_map().value(row);
            let keys = entries.column(0);
            let values = entries.column(1);
            Value::Array(
                (0..entries.len())
                    .map(|i| Ok(Value::Array(vec![cell(keys, i)?, cell(values, i)?])))
                    .collect::<Result<_, KrishivError>>()?,
            )
        }
        DataType::Struct(fields) => {
            let s = column.as_struct();
            let mut object = Map::with_capacity(fields.len());
            for (field, child) in fields.iter().zip(s.columns()) {
                object.insert(field.name().clone(), cell(child, row)?);
            }
            Value::Object(object)
        }
        _ => Value::String(array_value_to_string(column, row).map_err(|e| internal(&e))?),
    })
}

fn list(values: &ArrayRef) -> Result<Value, KrishivError> {
    let values = Arc::clone(values);
    Ok(Value::Array(
        (0..values.len())
            .map(|i| cell(&values, i))
            .collect::<Result<_, _>>()?,
    ))
}

#[cfg(test)]
mod tests {
    use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array,
        Int64Array, StringArray, StructArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{Field, Schema};
    use serde_json::json;

    use super::*;

    fn one(column: ArrayRef) -> Vec<Value> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            column.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![column]).unwrap();
        rows(&[batch])
            .unwrap()
            .into_iter()
            .map(|r| r[0].clone())
            .collect()
    }

    #[test]
    fn scalars_follow_the_adr_rules() {
        assert_eq!(
            one(Arc::new(BooleanArray::from(vec![Some(true), None]))),
            [json!(true), Value::Null]
        );
        assert_eq!(one(Arc::new(Int32Array::from(vec![-7]))), [json!(-7)]);
        assert_eq!(
            one(Arc::new(Int64Array::from(vec![i64::MAX]))),
            [json!("9223372036854775807")]
        );
        assert_eq!(
            one(Arc::new(Float64Array::from(vec![
                1.5,
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY
            ]))),
            [
                json!(1.5),
                json!("NaN"),
                json!("Infinity"),
                json!("-Infinity")
            ]
        );
        assert_eq!(
            one(Arc::new(StringArray::from(vec!["héllo"]))),
            [json!("héllo")]
        );
        assert_eq!(
            one(Arc::new(BinaryArray::from(vec![
                &b"Ma"[..],
                b"Man",
                b"M",
                b""
            ]))),
            [json!("TWE="), json!("TWFu"), json!("TQ=="), json!("")]
        );
        let dec = Decimal128Array::from(vec![12_345])
            .with_precision_and_scale(10, 2)
            .unwrap();
        assert_eq!(one(Arc::new(dec)), [json!("123.45")]);
        assert_eq!(
            one(Arc::new(Date32Array::from(vec![20_000]))),
            [json!("2024-10-04")]
        );
    }

    #[test]
    fn timestamps_are_iso_8601_utc_or_local() {
        let micros = vec![1_734_000_000_123_456, 0, -1];
        let ltz = TimestampMicrosecondArray::from(micros).with_timezone("UTC");
        assert_eq!(
            one(Arc::new(ltz)),
            [
                json!("2024-12-12T10:40:00.123456Z"),
                json!("1970-01-01T00:00:00Z"),
                json!("1969-12-31T23:59:59.999999Z")
            ]
        );
        let ntz = TimestampMicrosecondArray::from(vec![0]);
        assert_eq!(one(Arc::new(ntz)), [json!("1970-01-01T00:00:00")]);
    }

    #[test]
    fn nested_values_use_the_same_rules() {
        let mut list = ListBuilder::new(Int32Builder::new());
        list.values().append_value(1);
        list.values().append_null();
        list.append(true);
        assert_eq!(one(Arc::new(list.finish())), [json!([1, null])]);

        let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        map.keys().append_value("a");
        map.values().append_value(1);
        map.append(true).unwrap();
        assert_eq!(one(Arc::new(map.finish())), [json!([["a", 1]])]);

        let s = StructArray::from(vec![
            (
                Arc::new(Field::new("x", arrow_schema::DataType::Int64, false)),
                Arc::new(Int64Array::from(vec![5])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("y", arrow_schema::DataType::Utf8, true)),
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
        ]);
        assert_eq!(one(Arc::new(s)), [json!({"x": "5", "y": null})]);
    }

    #[test]
    fn civil_dates_cover_leap_years_and_negative_days() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(-719_468), (0, 3, 1));
    }
}
