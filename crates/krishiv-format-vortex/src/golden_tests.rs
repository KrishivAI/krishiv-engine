// SPDX-License-Identifier: Apache-2.0
//! Files vortex-spark wrote, one per Spark type, against what Spark reads from
//! them (`tests/scripts/gen_vortex_spark.py`): the type of the column and every
//! value, as the text Spark shows for it.
#![cfg(feature = "vortex")]

use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, StructArray};
use arrow_schema::{DataType, TimeUnit};
use krishiv_io::FileMetadata;
use krishiv_types::DataType as SparkType;
use serde_json::{Map, Value};

use crate::metadata::check_readable;
use crate::reader::VortexDecoder;
use crate::reader_tests::Opened;

const DAY_US: i64 = 86_400_000_000;

fn fixtures(set: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(set)
}

fn golden(path: PathBuf) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// `days` since 1970 as `yyyy-MM-dd` (the civil-from-days algorithm).
fn date(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Microseconds since 1970 as Spark casts them to a string, in UTC.
fn timestamp(us: i64) -> String {
    let (days, rest) = (us.div_euclid(DAY_US), us.rem_euclid(DAY_US));
    let (s, fraction) = (rest / 1_000_000, rest % 1_000_000);
    let whole = format!(
        "{} {:02}:{:02}:{:02}",
        date(days),
        s / 3_600,
        s / 60 % 60,
        s % 60
    );
    if fraction == 0 {
        whole
    } else {
        let digits = format!("{fraction:06}");
        format!("{whole}.{}", digits.trim_end_matches('0'))
    }
}

fn decimal(unscaled: i128, scale: i8) -> String {
    let scale = usize::try_from(scale).unwrap();
    let digits = format!("{:0>1$}", unscaled.unsigned_abs(), scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let sign = if unscaled < 0 { "-" } else { "" };
    format!("{sign}{whole}.{fraction}")
}

/// A float as Java shows it, for the magnitudes the files hold.
fn float(shortest: String) -> String {
    match shortest.as_str() {
        "inf" => "Infinity".into(),
        "-inf" => "-Infinity".into(),
        _ => shortest,
    }
}

/// Row `i` of `array` as the text of Spark's cast to a string (`hex` for
/// binary); `None` for a type this test cannot show.
fn text(array: &dyn Array, i: usize) -> Option<String> {
    Some(match array.data_type() {
        DataType::Boolean => array.as_boolean().value(i).to_string(),
        DataType::Int8 => array.as_primitive::<Int8Type>().value(i).to_string(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(i).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(i).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(i).to_string(),
        DataType::Float32 => float(format!(
            "{:?}",
            array.as_primitive::<Float32Type>().value(i)
        )),
        DataType::Float64 => float(format!(
            "{:?}",
            array.as_primitive::<Float64Type>().value(i)
        )),
        DataType::Decimal64(_, scale) => decimal(
            array.as_primitive::<Decimal64Type>().value(i).into(),
            *scale,
        ),
        DataType::Decimal128(_, scale) => {
            decimal(array.as_primitive::<Decimal128Type>().value(i), *scale)
        }
        DataType::Utf8 => array.as_string::<i32>().value(i).into(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(i).into(),
        DataType::Utf8View => array.as_string_view().value(i).into(),
        DataType::Binary => hex(array.as_binary::<i32>().value(i)),
        DataType::LargeBinary => hex(array.as_binary::<i64>().value(i)),
        DataType::BinaryView => hex(array.as_binary_view().value(i)),
        DataType::Date32 => date(array.as_primitive::<Date32Type>().value(i).into()),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            timestamp(array.as_primitive::<TimestampMicrosecondType>().value(i))
        }
        _ => return None,
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// Row `i` of `array` as `to_json` nests it; NULL as `null`.
fn json(array: &dyn Array, i: usize) -> Option<Value> {
    if array.is_null(i) {
        return Some(Value::Null);
    }
    let list = |values: &dyn Array| -> Option<Value> {
        (0..values.len()).map(|j| json(values, j)).collect()
    };
    Some(match array.data_type() {
        DataType::List(_) => list(&array.as_list::<i32>().value(i))?,
        DataType::LargeList(_) => list(&array.as_list::<i64>().value(i))?,
        DataType::Struct(_) => object(array.as_struct(), i)?,
        DataType::Map(..) => {
            let entries = array.as_map().value(i);
            let (keys, values) = (entries.column(0), entries.column(1));
            let entry = |j| Some((text(keys, j)?, json(values, j)?));
            Value::Object((0..entries.len()).map(entry).collect::<Option<_>>()?)
        }
        DataType::Boolean => array.as_boolean().value(i).into(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(i).into(),
        // `to_json`'s default format has three digits of the second.
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            let us = array.as_primitive::<TimestampMicrosecondType>().value(i);
            let shown = timestamp(us.div_euclid(1_000) * 1_000);
            let (whole, millis) = shown.split_once('.').unwrap_or((&shown, ""));
            format!("{}.{millis:0<3}", whole.replace(' ', "T")).into()
        }
        _ => text(array, i)?.into(),
    })
}

/// `to_json` leaves out the NULL fields of a struct.
fn object(array: &StructArray, i: usize) -> Option<Value> {
    let mut out = Map::new();
    for (name, column) in array.column_names().into_iter().zip(array.columns()) {
        let value = json(column, i)?;
        if !value.is_null() {
            out.insert(name.into(), value);
        }
    }
    Some(out.into())
}

fn open(files: &Path, name: &str) -> Opened {
    Opened::new(std::fs::read(files.join(format!("{name}.vortex"))).unwrap())
}

/// What differs from Spark for one file; empty when nothing does.
fn differences(file: &Opened, name: &str, case: &Value) -> Vec<String> {
    let mut out = Vec::new();

    let schema = file.meta.schema();
    let field = schema.field_with_name("v").unwrap();
    let ours = SparkType::from_arrow_field(field).unwrap();
    let theirs = SparkType::from_json(&case["schema"]["fields"][1]["type"].to_string()).unwrap();
    if ours != theirs {
        out.push(format!("{name}: type {ours:?}, Spark {theirs:?}"));
    }

    let rows = file.rows(&file.request(&["id", "v"]));
    let ids = rows.column(0).as_primitive::<Int64Type>();
    let expected = case["values"].as_array().unwrap();
    assert_eq!(rows.num_rows(), expected.len(), "{name}");
    let v = rows.column(1);
    let nested = matches!(
        v.data_type(),
        DataType::List(_) | DataType::LargeList(_) | DataType::Struct(_) | DataType::Map(..)
    );
    for (i, expected) in expected.iter().enumerate() {
        assert_eq!(usize::try_from(ids.value(i)).unwrap(), i, "{name}");
        let (got, want) = if nested {
            // `to_json(named_struct('v', v))`, which is `{}` for a NULL.
            let want: Value = serde_json::from_str(expected.as_str().unwrap()).unwrap();
            (json(v, i), want.get("v").cloned().unwrap_or(Value::Null))
        } else if v.is_null(i) {
            (Some(Value::Null), expected.clone())
        } else {
            (text(v, i).map(Value::from), expected.clone())
        };
        if got.as_ref() != Some(&want) {
            out.push(format!("{name}, row {i}: {got:?}, Spark {want}"));
            break;
        }
    }
    out
}

#[test]
fn files_of_vortex_spark_read_as_spark_reads_them() {
    for spark in ["4.2.0", "4.3.0"] {
        let files = fixtures(&format!("vortex-spark-0.97.0/spark-{spark}"));
        let golden = golden(files.join("spark.json"));
        let (mut refused, mut wrong) = (Vec::new(), Vec::new());
        for (name, case) in golden["cases"].as_object().unwrap() {
            if case.get("values").is_some() {
                wrong.extend(differences(&open(&files, name), name, case));
            } else {
                refused.push(name.as_str());
            }
        }
        assert!(wrong.is_empty(), "Spark {spark}:\n{}", wrong.join("\n"));
        // vortex-spark writes none of these: UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE.
        refused.sort_unstable();
        assert_eq!(
            refused,
            ["interval_dt", "interval_ym", "time", "variant", "void"],
            "Spark {spark}"
        );
    }
}

/// Files DuckDB's `vortex` extension wrote (`tests/scripts/gen_vortex_duckdb.py`), against what
/// Spark reads from them; the types Spark cannot read are refused, and only when they are asked for.
#[test]
fn files_of_duckdb_read_as_spark_reads_them() {
    let files = fixtures("vortex-duckdb-2.0.1");
    for spark in ["4.2.0", "4.3.0"] {
        let golden = golden(files.join(format!("spark-{spark}.json")));
        let (mut refused, mut wrong) = (Vec::new(), Vec::new());
        for (name, case) in golden["cases"].as_object().unwrap() {
            let file = open(&files, name);
            if case.get("values").is_some() {
                wrong.extend(differences(&file, name, case));
                continue;
            }
            refused.push(name.as_str());
            let schema = file.meta.schema();
            assert!(
                check_readable(schema.field_with_name("v").unwrap()).is_err(),
                "{name}"
            );
            let (plan, req) = file.planned(&["id", "v"]);
            assert!(
                VortexDecoder::new(&file.meta, plan, &req).is_err(),
                "{name}"
            );
            assert_eq!(file.rows(&file.request(&["id"])).num_rows(), 40, "{name}");
            assert!(
                case["declared"]["id BIGINT"].get("values").is_some(),
                "{name}"
            );
        }
        assert!(wrong.is_empty(), "Spark {spark}:\n{}", wrong.join("\n"));
        refused.sort_unstable();
        assert_eq!(
            refused,
            [
                "array",
                "list_unsigned",
                "struct_time",
                "time",
                "ubigint",
                "uinteger",
                "usmallint",
                "utinyint",
                "uuid"
            ],
            "Spark {spark}"
        );
    }
}
