// SPDX-License-Identifier: Apache-2.0
//! The ORC reader against Apache ORC's example files and the rows Apache ORC's own tools print
//! for them (`tests/fixtures/orc/apache-orc/`, `expected/*.jsn.gz`, one JSON object per row).
//! Spark 4.2.0 on a UTC JVM reads these files to the same values (README): a timestamp is the
//! writer's wall clock (America/Los_Angeles in the examples that record a zone) read in UTC.

use std::io::Read as _;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use serde_json::Value;

use super::format_tests::Env;
use crate::request::ScanRequest;

macro_rules! fixture {
    ($name:literal) => {
        include_bytes!(concat!("../../../../tests/fixtures/orc/apache-orc/", $name))
    };
}

/// Each file with its expected rows.
const FILES: [(&str, &[u8], &[u8]); 8] = [
    (
        "over1k_bloom",
        fixture!("over1k_bloom.orc"),
        fixture!("expected/over1k_bloom.jsn.gz"),
    ),
    (
        "testPredicatePushdown",
        fixture!("TestOrcFile.testPredicatePushdown.orc"),
        fixture!("expected/TestOrcFile.testPredicatePushdown.jsn.gz"),
    ),
    (
        "orc_index_int_string",
        fixture!("orc_index_int_string.orc"),
        fixture!("expected/orc_index_int_string.jsn.gz"),
    ),
    (
        "decimal",
        fixture!("decimal.orc"),
        fixture!("expected/decimal.jsn.gz"),
    ),
    (
        "testDate1900",
        fixture!("TestOrcFile.testDate1900.orc"),
        fixture!("expected/TestOrcFile.testDate1900.jsn.gz"),
    ),
    (
        "testRowIndex",
        fixture!("TestStringDictionary.testRowIndex.orc"),
        fixture!("expected/TestStringDictionary.testRowIndex.jsn.gz"),
    ),
    (
        "testStringAndBinaryStatistics",
        fixture!("TestOrcFile.testStringAndBinaryStatistics.orc"),
        fixture!("expected/TestOrcFile.testStringAndBinaryStatistics.jsn.gz"),
    ),
    (
        "orc_split_elim_new",
        fixture!("orc_split_elim_new.orc"),
        fixture!("expected/orc_split_elim_new.jsn.gz"),
    ),
];

fn expected(gz: &[u8]) -> Vec<serde_json::Map<String, Value>> {
    let mut text = String::new();
    flate2::read::GzDecoder::new(gz)
        .read_to_string(&mut text)
        .unwrap();
    text.lines()
        .map(|l| match serde_json::from_str(l).unwrap() {
            Value::Object(m) => m,
            other => panic!("not a row: {other}"),
        })
        .collect()
}

fn read_all(env: &Env, name: &str, bytes: &[u8]) -> RecordBatch {
    let file = env.put(name, bytes);
    let schema = env.metadata(&file).unwrap().schema();
    let batches = env.scan(&file, &ScanRequest::all(Arc::clone(&schema)));
    arrow_select::concat::concat_batches(&schema, &batches).unwrap()
}

/// `yyyy-mm-dd` of days since 1970-01-01 (proleptic Gregorian).
fn civil(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// The UTC wall clock of `utc_micros`: `yyyy-mm-dd hh:mm:ss` and the microseconds.
fn wall_clock(utc_micros: i64) -> (String, i64) {
    let local = utc_micros;
    let (days, of_day) = (
        local.div_euclid(86_400_000_000),
        local.rem_euclid(86_400_000_000),
    );
    let secs = of_day / 1_000_000;
    (
        format!(
            "{} {:02}:{:02}:{:02}",
            civil(days),
            secs / 3600,
            secs / 60 % 60,
            secs % 60
        ),
        of_day % 1_000_000,
    )
}

/// Apache ORC's `yyyy-mm-dd hh:mm:ss.f...` (nanoseconds) as the text before the point and the
/// microseconds the reader keeps.
fn printed_timestamp(text: &str) -> (String, i64) {
    let (base, fraction) = text.split_once('.').unwrap();
    let digits: String = fraction.chars().chain("000000".chars()).take(6).collect();
    (base.to_owned(), digits.parse().unwrap())
}

fn decimal_text(v: i128, scale: i8) -> String {
    let s = u32::try_from(scale).unwrap();
    let p = 10_i128.pow(s);
    let sign = if v < 0 { "-" } else { "" };
    format!("{sign}{}.{:0w$}", v.abs() / p, v.abs() % p, w = s as usize)
}

/// Whether value `i` of `a` is the value Apache ORC printed.
fn same(a: &ArrayRef, i: usize, want: &Value) -> bool {
    if want.is_null() || a.is_null(i) {
        return want.is_null() && a.is_null(i);
    }
    match a.data_type() {
        DataType::Int8 => Some(i64::from(a.as_primitive::<Int8Type>().value(i))) == want.as_i64(),
        DataType::Int16 => Some(i64::from(a.as_primitive::<Int16Type>().value(i))) == want.as_i64(),
        DataType::Int32 => Some(i64::from(a.as_primitive::<Int32Type>().value(i))) == want.as_i64(),
        DataType::Int64 => Some(a.as_primitive::<Int64Type>().value(i)) == want.as_i64(),
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the printed float is the f32's shortest text"
        )]
        DataType::Float32 => {
            Some(a.as_primitive::<Float32Type>().value(i)) == want.as_f64().map(|v| v as f32)
        }
        DataType::Float64 => Some(a.as_primitive::<Float64Type>().value(i)) == want.as_f64(),
        DataType::Boolean => Some(a.as_boolean().value(i)) == want.as_bool(),
        DataType::Utf8View => Some(a.as_string_view().value(i)) == want.as_str(),
        DataType::BinaryView => {
            let got: Vec<Value> = a
                .as_binary_view()
                .value(i)
                .iter()
                .map(|b| Value::from(*b))
                .collect();
            want.as_array() == Some(&got)
        }
        // The printed decimal has the column's scale; fewer than 17 digits, so equal values
        // parse to the same double.
        DataType::Decimal64(_, s) => {
            let got = decimal_text(i128::from(a.as_primitive::<Decimal64Type>().value(i)), *s);
            got.parse::<f64>().ok() == want.as_f64()
        }
        DataType::Date32 => {
            Some(civil(i64::from(a.as_primitive::<Date32Type>().value(i))).as_str())
                == want.as_str()
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            let got = wall_clock(a.as_primitive::<TimestampMicrosecondType>().value(i));
            want.as_str().map(printed_timestamp) == Some(got)
        }
        other => panic!("no Apache ORC rendering for {other}"),
    }
}

#[test]
fn apache_examples_read_as_apache_orc_prints_them() {
    let env = Env::new();
    for (name, orc, gz) in FILES {
        let b = read_all(&env, name, orc);
        let rows = expected(gz);
        assert_eq!(b.num_rows(), rows.len(), "{name}");
        for (field, col) in b.schema_ref().fields().iter().zip(b.columns()) {
            for (i, row) in rows.iter().enumerate() {
                let want = &row[field.name()];
                assert!(
                    same(col, i, want),
                    "{name}.{}[{i}]: Apache ORC prints {want}, we read {:?}",
                    field.name(),
                    col.slice(i, 1)
                );
            }
        }
    }
}

#[test]
fn spark_types_of_the_examples() {
    let env = Env::new();
    let file = env.put("over1k_bloom", fixture!("over1k_bloom.orc"));
    let schema = env.metadata(&file).unwrap().schema();
    let types: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    // Spark 4.2.0: tinyint, smallint, int, bigint, float, double, boolean, string, timestamp,
    // decimal(4,2), binary.
    assert_eq!(
        types,
        [
            "Int8",
            "Int16",
            "Int32",
            "Int64",
            "Float32",
            "Float64",
            "Boolean",
            "Utf8View",
            "Timestamp(µs, \"UTC\")",
            "Decimal64(4, 2)",
            "BinaryView"
        ]
    );
}

#[test]
fn a_file_without_rows_has_its_schema_and_no_rows() {
    // Spark 4.2.0 reads the schema (12 columns, nested ones too) and no rows.
    let env = Env::new();
    let b = read_all(&env, "emptyFile", fixture!("TestOrcFile.emptyFile.orc"));
    assert_eq!(b.num_columns(), 12);
    assert_eq!(b.num_rows(), 0);
}

#[test]
fn a_union_column_is_refused() {
    // Spark 4.2.0 fails to parse `uniontype<int,string>` (PARSE_SYNTAX_ERROR): no union type.
    let env = Env::new();
    let file = env.put("union", fixture!("TestOrcFile.testUnionAndTimestamp.orc"));
    let err = env.metadata(&file).unwrap_err().to_string();
    assert!(err.contains("uniontype"), "{err}");
}

#[test]
fn a_file_whose_root_is_not_a_struct_is_refused() {
    // The root of TestOrcFile.testTimestamp.orc is a timestamp; Spark 4.2.0 fails on it too.
    let env = Env::new();
    let file = env.put("ts", fixture!("TestOrcFile.testTimestamp.orc"));
    assert!(env.metadata(&file).is_err());
}
