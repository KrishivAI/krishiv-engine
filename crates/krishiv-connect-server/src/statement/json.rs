// SPDX-License-Identifier: Apache-2.0
//! JSON rows of a small result (ADR 0067 §4 "JSON values"): an array of arrays in schema order;
//! 64-bit integers and decimals as strings (a browser's numbers lose them), NaN and infinities as
//! strings, a `float` in its shortest form, dates `YYYY-MM-DD` and timestamps in ISO 8601 (UTC
//! with `Z` for `timestamp`, no offset for `timestamp_ntz`; a year past 9999 written `+10000` and
//! one before year 0 `-0001`, as Spark's string cast), binary as base64, arrays and maps
//! (`[[k, v], ...]`) and structs (objects; a struct whose field names repeat is an array of its
//! values) by the same rules, intervals and `time` as Spark's string cast, a `variant` column as
//! Spark's string cast (an object or array as JSON text, a string as itself, a JSON `null` as
//! `null`) and a variant nested in a struct, array or map as its JSON text (as Spark's string cast
//! of the container), timestamps inside a variant in UTC, and `geometry` / `geography` as
//! `{"srid": n, "wkb": "<base64>"}` (Spark has no string cast of them). Batches are in the
//! shapes the Arrow answer has (`execute::arrow::spark_batch`, which drops the interval fields'
//! metadata), so each column's Spark type is passed in from the statement's schema.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, DurationMicrosecondType, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, IntervalYearMonthType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::DataType as SparkType;
use krishiv_types::{DayTimeField, YearMonthField};
use serde_json::{Map, Number, Value};

/// The most rows a JSON answer carries (HQ8, LR14).
pub(crate) const MAX_JSON_ROWS: u64 = 10_000;

/// The most Arrow bytes a result answered as JSON may take (HQ8, LR14: 10 MB).
pub(crate) const MAX_JSON_BYTES: u64 = 10 * 1024 * 1024;

/// The most cells, struct fields, list and map elements one JSON answer may hold. Rows and Arrow bytes alone do not
/// bound it: a list of `NULL`s (`array_repeat(NULL, n)`) has a child with no buffers.
pub(crate) const MAX_JSON_ELEMENTS: u64 = 1_000_000;

/// The most bytes of struct field names one JSON answer may clone (every row clones its struct's names, which the
/// schema holds once); the same size as the Arrow bytes a JSON answer may take.
pub(crate) const MAX_JSON_NAME_BYTES: u64 = MAX_JSON_BYTES;

thread_local! {
    /// Elements still allowed in the answer being built on this thread, and whether it ran out.
    static ELEMENTS_LEFT: std::cell::Cell<u64> = const { std::cell::Cell::new(MAX_JSON_ELEMENTS) };
    static ELEMENTS_EXCEEDED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Struct field name bytes still allowed in the answer being built on this thread.
    static NAME_BYTES_LEFT: std::cell::Cell<u64> = const { std::cell::Cell::new(MAX_JSON_NAME_BYTES) };
}

/// Spends `n` bytes of cloned struct field names; `false` once over (the answer then counts as exceeded).
fn spend_name_bytes(n: usize) -> bool {
    let n = u64::try_from(n).unwrap_or(u64::MAX);
    NAME_BYTES_LEFT.with(|left| {
        if n > left.get() {
            ELEMENTS_EXCEEDED.with(|e| e.set(true));
            false
        } else {
            left.set(left.get() - n);
            true
        }
    })
}

/// Spends `n` elements of the answer's budget; `false` once it is over.
fn spend(n: usize) -> bool {
    let n = u64::try_from(n).unwrap_or(u64::MAX);
    ELEMENTS_LEFT.with(|left| {
        if n > left.get() {
            ELEMENTS_EXCEEDED.with(|e| e.set(true));
            false
        } else {
            left.set(left.get() - n);
            true
        }
    })
}

/// Why the rows could not be built.
#[derive(Debug)]
pub(crate) enum RowsError {
    /// The answer holds more than [`MAX_JSON_ELEMENTS`] cells, struct fields, list or map elements: Arrow serves it.
    TooManyElements,
    /// A value could not be shown (an engine bug).
    Internal(KrishivError),
}

fn internal(e: &dyn std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("a JSON result value: {e}"),
    }
    .into()
}

/// The rows of `batches` as JSON arrays; `types` is each column's Spark type, when known.
///
/// # Errors
/// `INTERNAL_ERROR` when a value cannot be shown (an engine bug).
pub(crate) fn rows(
    batches: &[RecordBatch],
    types: &[Option<SparkType>],
) -> Result<Vec<Value>, RowsError> {
    ELEMENTS_LEFT.with(|left| left.set(MAX_JSON_ELEMENTS));
    ELEMENTS_EXCEEDED.with(|e| e.set(false));
    NAME_BYTES_LEFT.with(|left| left.set(MAX_JSON_NAME_BYTES));
    rows_within_budget(batches, types).map_err(|e| {
        if ELEMENTS_EXCEEDED.with(std::cell::Cell::get) {
            RowsError::TooManyElements
        } else {
            RowsError::Internal(e)
        }
    })
}

fn rows_within_budget(
    batches: &[RecordBatch],
    types: &[Option<SparkType>],
) -> Result<Vec<Value>, KrishivError> {
    let mut out = Vec::with_capacity(batches.iter().map(RecordBatch::num_rows).sum());
    for batch in batches {
        for row in 0..batch.num_rows() {
            // Every cell counts, whatever its type: a `NULL` column has no Arrow bytes.
            if !spend(batch.num_columns()) {
                return Err(internal(&"the answer holds too many cells"));
            }
            let cells = batch
                .columns()
                .iter()
                .enumerate()
                .map(|(i, c)| top_cell(c, row, types.get(i).and_then(Option::as_ref)))
                .collect::<Result<Vec<_>, _>>()?;
            out.push(Value::Array(cells));
        }
    }
    Ok(out)
}

/// A column's value: a `variant` column as Spark's `cast(v AS STRING)` (a JSON `null` inside it
/// is SQL `NULL`), anything else by [`cell`].
fn top_cell(
    column: &ArrayRef,
    row: usize,
    spark: Option<&SparkType>,
) -> Result<Value, KrishivError> {
    if let Some(SparkType::Variant) = spark
        && !column.is_null(row)
    {
        return Ok(
            krishiv_connect::arrow::variant_text(column.as_ref(), row, true)?
                .map_or(Value::Null, Value::String),
        );
    }
    cell(column, row, spark)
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

/// A `float` as a JSON number in its shortest form (`0.1`, not the `f64` widening's digits).
fn float32(v: f32) -> Value {
    if !v.is_finite() {
        return float(f64::from(v));
    }
    v.to_string()
        .parse::<Number>()
        .map_or_else(|_| float(f64::from(v)), Value::Number)
}

/// Days since 1970-01-01 as `YYYY-MM-DD`, the year as Spark's string cast writes it: four digits
/// from 0 to 9999, `+` and its digits past 9999, `-` and four or more digits before 0.
fn iso_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    let year = if y > 9999 {
        format!("+{y}")
    } else if y < 0 {
        format!("-{:04}", y.unsigned_abs())
    } else {
        format!("{y:04}")
    };
    format!("{year}-{m:02}-{d:02}")
}

/// Nanoseconds since midnight as `HH:MM:SS[.f]`, the fraction without trailing zeros (Spark's
/// `TIME` to string cast).
fn time_of_day(nanos: i64) -> String {
    let secs = nanos.div_euclid(1_000_000_000);
    let frac = nanos.rem_euclid(1_000_000_000);
    let mut s = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs / 60) % 60,
        secs % 60
    );
    if frac != 0 {
        let digits = format!("{frac:09}");
        s.push('.');
        s.push_str(digits.trim_end_matches('0'));
    }
    s
}

/// A microsecond timestamp as `YYYY-MM-DDTHH:MM:SS[.ffffff]`, proleptic Gregorian, UTC.
pub(super) fn iso_micros(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let mut s = format!(
        "{}T{:02}:{:02}:{:02}",
        iso_date(days),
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

fn cell(column: &ArrayRef, row: usize, spark: Option<&SparkType>) -> Result<Value, KrishivError> {
    if column.is_null(row) {
        return Ok(Value::Null);
    }
    if let Some(SparkType::Variant) = spark {
        // Nested in a struct, array or map: its JSON text, as Spark's string cast of the
        // container writes it; never its value/metadata bytes.
        return Ok(
            krishiv_connect::arrow::variant_text(column.as_ref(), row, false)?
                .map_or(Value::Null, Value::String),
        );
    }
    Ok(match column.data_type() {
        DataType::Null => Value::Null,
        DataType::Boolean => Value::Bool(column.as_boolean().value(row)),
        DataType::Int8 => Value::from(column.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => Value::from(column.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => Value::from(column.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => Value::String(column.as_primitive::<Int64Type>().value(row).to_string()),
        DataType::Float32 => float32(column.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => float(column.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => Value::String(column.as_string::<i32>().value(row).to_owned()),
        DataType::LargeUtf8 => Value::String(column.as_string::<i64>().value(row).to_owned()),
        DataType::Utf8View => Value::String(column.as_string_view().value(row).to_owned()),
        DataType::Binary => Value::String(base64(column.as_binary::<i32>().value(row))),
        DataType::LargeBinary => Value::String(base64(column.as_binary::<i64>().value(row))),
        DataType::BinaryView => Value::String(base64(column.as_binary_view().value(row))),
        DataType::Date32 => Value::String(iso_date(i64::from(
            column.as_primitive::<Date32Type>().value(row),
        ))),
        DataType::Date64 => Value::String(iso_date(
            column
                .as_primitive::<Date64Type>()
                .value(row)
                .div_euclid(86_400_000),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let micros = column.as_primitive::<TimestampMicrosecondType>().value(row);
            let mut s = iso_micros(micros);
            if tz.is_some() {
                s.push('Z');
            }
            Value::String(s)
        }
        DataType::Time64(TimeUnit::Nanosecond) => Value::String(time_of_day(
            column.as_primitive::<Time64NanosecondType>().value(row),
        )),
        DataType::Time64(TimeUnit::Microsecond) => Value::String(time_of_day(
            column
                .as_primitive::<Time64MicrosecondType>()
                .value(row)
                .saturating_mul(1000),
        )),
        DataType::Interval(IntervalUnit::YearMonth) => {
            let (start, end) = match spark {
                Some(SparkType::YearMonthInterval { start, end }) => (*start, *end),
                _ => (YearMonthField::Year, YearMonthField::Month),
            };
            Value::String(krishiv_types::interval::year_month_string(
                column.as_primitive::<IntervalYearMonthType>().value(row),
                start,
                end,
            ))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let (start, end) = match spark {
                Some(SparkType::DayTimeInterval { start, end }) => (*start, *end),
                _ => (DayTimeField::Day, DayTimeField::Second),
            };
            Value::String(krishiv_types::interval::day_time_string(
                column.as_primitive::<DurationMicrosecondType>().value(row),
                start,
                end,
            ))
        }
        DataType::List(_) => list(&column.as_list::<i32>().value(row), element(spark))?,
        DataType::LargeList(_) => list(&column.as_list::<i64>().value(row), element(spark))?,
        DataType::FixedSizeList(_, _) => {
            list(&column.as_fixed_size_list().value(row), element(spark))?
        }
        DataType::Map(_, _) => {
            let entries = column.as_map().value(row);
            let keys = entries.column(0);
            let values = entries.column(1);
            let (kt, vt) = match spark {
                Some(SparkType::Map(m)) => (Some(m.key_type()), Some(m.value_type())),
                _ => (None, None),
            };
            if !spend(entries.len()) {
                return Err(internal(&"too many map entries"));
            }
            Value::Array(
                (0..entries.len())
                    .map(|i| Ok(Value::Array(vec![cell(keys, i, kt)?, cell(values, i, vt)?])))
                    .collect::<Result<_, KrishivError>>()?,
            )
        }
        DataType::Struct(fields) => {
            let s = column.as_struct();
            let types: Vec<Option<&SparkType>> = match spark {
                Some(SparkType::Struct(t)) if t.fields().len() == fields.len() => {
                    t.fields().iter().map(|f| Some(f.data_type())).collect()
                }
                _ => vec![None; fields.len()],
            };
            let name_bytes = fields
                .iter()
                .fold(0usize, |sum, f| sum.saturating_add(f.name().len()));
            if !spend(fields.len()) || !spend_name_bytes(name_bytes) {
                return Err(internal(&"the answer holds too many struct fields"));
            }
            let mut values = Vec::with_capacity(fields.len());
            for (child, t) in s.columns().iter().zip(&types) {
                values.push(cell(child, row, *t)?);
            }
            let mut names: Vec<&String> = fields.iter().map(|f| f.name()).collect();
            names.sort_unstable();
            if names.windows(2).any(|w| w[0] == w[1]) {
                // An object would keep one of two fields of one name: the values in field order.
                Value::Array(values)
            } else {
                let mut object = Map::with_capacity(fields.len());
                for (field, value) in fields.iter().zip(values) {
                    object.insert(field.name().clone(), value);
                }
                Value::Object(object)
            }
        }
        _ => Value::String(array_value_to_string(column, row).map_err(|e| internal(&e))?),
    })
}

/// The element type of an array type.
fn element(spark: Option<&SparkType>) -> Option<&SparkType> {
    match spark {
        Some(SparkType::Array(a)) => Some(a.element_type()),
        _ => None,
    }
}

fn list(values: &ArrayRef, element: Option<&SparkType>) -> Result<Value, KrishivError> {
    if !spend(values.len()) {
        return Err(internal(&"too many list elements"));
    }
    let values = Arc::clone(values);
    Ok(Value::Array(
        (0..values.len())
            .map(|i| cell(&values, i, element))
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
        rows(&[batch], &[None])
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
    fn a_list_of_a_million_nulls_is_refused_before_it_is_built() {
        use arrow_array::builder::NullBuilder;
        let n = usize::try_from(MAX_JSON_ELEMENTS).unwrap() + 1;
        let mut builder = ListBuilder::new(NullBuilder::new());
        for _ in 0..n {
            builder.values().append_null();
        }
        builder.append(true);
        let list = builder.finish();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            list.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap();
        assert!(matches!(
            rows(&[batch], &[None]),
            Err(RowsError::TooManyElements)
        ));
    }

    #[test]
    fn many_null_columns_are_refused_before_they_are_built() {
        use arrow_array::NullArray;
        use arrow_schema::{Field, Schema};
        // 1,001 rows x 1,000 columns = 1,001,000 cells, none with a buffer.
        let fields: Vec<Field> = (0..1000)
            .map(|i| Field::new(format!("c{i}"), DataType::Null, true))
            .collect();
        let cols: Vec<ArrayRef> = (0..1000)
            .map(|_| Arc::new(NullArray::new(1001)) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
        assert!(matches!(
            rows(&[batch], &vec![None; 1000]),
            Err(RowsError::TooManyElements)
        ));
    }

    #[test]
    fn a_wide_struct_is_refused_before_it_is_built() {
        use arrow_array::NullArray;
        use arrow_schema::{Field, Fields, Schema};
        let n = usize::try_from(MAX_JSON_ELEMENTS).unwrap() + 1;
        let fields: Fields = (0..n)
            .map(|i| Field::new(format!("f{i}"), DataType::Null, true))
            .collect();
        let children: Vec<ArrayRef> = (0..n)
            .map(|_| Arc::new(NullArray::new(1)) as ArrayRef)
            .collect();
        let st = StructArray::new(fields, children, None);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            st.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(st)]).unwrap();
        assert!(matches!(
            rows(&[batch], &[None]),
            Err(RowsError::TooManyElements)
        ));
    }

    #[test]
    fn a_long_struct_field_name_is_charged_once_per_row() {
        use arrow_array::Int32Array;
        use arrow_schema::{Field, Fields, Schema};
        // One field with a 1 MiB name over 11 rows: 11 MiB of names to clone, past the 10 MiB name budget.
        let rows_n = 11;
        let name = "n".repeat(1024 * 1024);
        let fields: Fields = vec![Field::new(name, DataType::Int32, false)].into();
        let child: ArrayRef = Arc::new(Int32Array::from(vec![1; rows_n]));
        let st = StructArray::new(fields, vec![child], None);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            st.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(st)]).unwrap();
        assert!(matches!(
            rows(&[batch], &[None]),
            Err(RowsError::TooManyElements)
        ));
    }

    #[test]
    fn an_ordinary_wide_struct_over_the_row_cap_is_served() {
        use arrow_array::Int32Array;
        use arrow_schema::{Field, Fields, Schema};
        // 10,000 rows of a struct with 20 fields named `field_name_NN`: 210,000 elements and 2.6 MB of names.
        let rows_n = 10_000;
        let fields: Fields = (0..20)
            .map(|i| Field::new(format!("field_name_{i:02}"), DataType::Int32, false))
            .collect::<Vec<_>>()
            .into();
        let children: Vec<ArrayRef> = (0..20)
            .map(|_| Arc::new(Int32Array::from(vec![1; rows_n])) as ArrayRef)
            .collect();
        let st = StructArray::new(fields, children, None);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            st.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(st)]).unwrap();
        assert_eq!(rows(&[batch], &[None]).unwrap().len(), rows_n);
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

    fn typed(column: ArrayRef, spark: SparkType) -> Value {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            column.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![column]).unwrap();
        rows(&[batch], &[Some(spark)]).unwrap()[0][0].clone()
    }

    /// Expected texts from a Spark 4.3.0 run of `cast(<value> as string)`.
    #[test]
    fn intervals_and_times_are_spark_string_casts() {
        use arrow_array::{
            DurationMicrosecondArray, IntervalYearMonthArray, Time64NanosecondArray,
        };
        let ym = |months: i32, start, end| {
            typed(
                Arc::new(IntervalYearMonthArray::from(vec![months])),
                SparkType::YearMonthInterval { start, end },
            )
        };
        assert_eq!(
            ym(14, YearMonthField::Year, YearMonthField::Month),
            json!("INTERVAL '1-2' YEAR TO MONTH")
        );
        assert_eq!(
            ym(-14, YearMonthField::Year, YearMonthField::Month),
            json!("INTERVAL '-1-2' YEAR TO MONTH")
        );
        assert_eq!(
            ym(3, YearMonthField::Month, YearMonthField::Month),
            json!("INTERVAL '3' MONTH")
        );
        assert_eq!(
            ym(60, YearMonthField::Year, YearMonthField::Year),
            json!("INTERVAL '5' YEAR")
        );
        let dt = |micros: i64, start, end| {
            typed(
                Arc::new(DurationMicrosecondArray::from(vec![micros])),
                SparkType::DayTimeInterval { start, end },
            )
        };
        assert_eq!(
            dt(93_784_500_000, DayTimeField::Day, DayTimeField::Second),
            json!("INTERVAL '1 02:03:04.5' DAY TO SECOND")
        );
        assert_eq!(
            dt(7 * 86_400_000_000, DayTimeField::Day, DayTimeField::Day),
            json!("INTERVAL '7' DAY")
        );
        assert_eq!(
            dt(5_400_000_000, DayTimeField::Minute, DayTimeField::Minute),
            json!("INTERVAL '90' MINUTE")
        );
        assert_eq!(
            dt(93_600_000_000, DayTimeField::Day, DayTimeField::Hour),
            json!("INTERVAL '1 02' DAY TO HOUR")
        );
        let time = |nanos: i64| {
            typed(
                Arc::new(Time64NanosecondArray::from(vec![nanos])),
                SparkType::Time { precision: 6 },
            )
        };
        assert_eq!(time(45_296_000_000_000), json!("12:34:56"));
        assert_eq!(time(45_296_500_000_000), json!("12:34:56.5"));
        assert_eq!(time(1_000), json!("00:00:00.000001"));
    }

    /// Expected texts from a Spark 4.3.0 run: `make_date(262142, 1, 1)` is `+262142-01-01`,
    /// `date_add(date'0001-01-01', -1)` is `0000-12-31`; a date past chrono's range is no error.
    #[test]
    fn dates_outside_four_digit_years_are_written_as_spark_writes_them() {
        let day = |y_days: i32| one(Arc::new(Date32Array::from(vec![y_days])))[0].clone();
        assert_eq!(day(-719_162), json!("0001-01-01"));
        assert_eq!(day(-719_163), json!("0000-12-31"));
        assert_eq!(day(-719_529), json!("-0001-12-31"));
        assert_eq!(day(2_932_897), json!("+10000-01-01"));
        assert_eq!(day(95_025_872), json!("+262142-01-01"));
        assert_eq!(
            day(i32::MAX).as_str().map(|s| s.starts_with('+')),
            Some(true)
        );
        let ts = TimestampMicrosecondArray::from(vec![2_932_897 * 86_400_000_000]);
        assert_eq!(one(Arc::new(ts)), [json!("+10000-01-01T00:00:00")]);
    }

    #[test]
    fn a_float_is_its_shortest_form() {
        use arrow_array::Float32Array;
        assert_eq!(
            one(Arc::new(Float32Array::from(vec![0.1, 1.5, f32::NAN]))),
            [json!(0.1), json!(1.5), json!("NaN")]
        );
    }

    /// `geometry` / `geography` arrive as a struct of `srid` and `wkb` (Spark's result shape):
    /// `{"srid": n, "wkb": "<base64>"}`.
    #[test]
    fn geometry_is_its_srid_and_base64_wkb() {
        let g = StructArray::from(vec![
            (
                Arc::new(Field::new("srid", arrow_schema::DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![4326])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("wkb", arrow_schema::DataType::Binary, true)),
                Arc::new(BinaryArray::from_vec(vec![&[1u8, 2, 3][..]])) as ArrayRef,
            ),
        ]);
        assert_eq!(one(Arc::new(g)), [json!({"srid": 4326, "wkb": "AQID"})]);
    }

    #[test]
    fn a_struct_with_repeated_names_keeps_every_value() {
        let s = StructArray::from(vec![
            (
                Arc::new(Field::new("a", arrow_schema::DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("a", arrow_schema::DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            ),
        ]);
        assert_eq!(one(Arc::new(s)), [json!([1, 2])]);
    }

    #[test]
    fn civil_dates_cover_leap_years_and_negative_days() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(-719_468), (0, 3, 1));
    }
}
