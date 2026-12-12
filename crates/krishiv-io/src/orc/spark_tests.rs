// SPDX-License-Identifier: Apache-2.0
//! The ORC reader against Spark 4.2.0's own files and reads (`tests/fixtures/orc/spark-4.2.0/`,
//! written by `tests/scripts/gen_orc_spark.py` with writer zone America/Los_Angeles, read by Spark
//! on a UTC JVM): every codec Spark writes reads to the values Spark reads, TIMESTAMP as the
//! writer's wall clock in UTC (Krishiv's stand-in for Spark's JVM default zone), TIMESTAMP_NTZ
//! (the `spark.sql.catalyst.type` attribute) as the wall clock, CHAR/VARCHAR as stored strings.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use serde_json::Value;

use super::format_tests::Env;
use crate::request::ScanRequest;

macro_rules! fixture {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../tests/fixtures/orc/spark-4.2.0/",
            $name
        ))
    };
}

const CODECS: [(&str, &[u8]); 6] = [
    ("none", fixture!("none.orc")),
    ("zlib", fixture!("zlib.orc")),
    ("snappy", fixture!("snappy.orc")),
    ("lzo", fixture!("lzo.orc")),
    ("lz4", fixture!("lz4.orc")),
    ("zstd", fixture!("zstd.orc")),
];

fn golden() -> Value {
    serde_json::from_slice(fixture!("spark.json")).unwrap()
}

/// Days since 1970-01-01 of a proleptic Gregorian `yyyy-mm-dd`.
fn days(text: &str) -> i32 {
    let mut it = text.split('-').map(|p| p.parse::<i64>().unwrap());
    let (y, m, d) = (it.next().unwrap(), it.next().unwrap(), it.next().unwrap());
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    i32::try_from(era * 146_097 + doe - 719_468).unwrap()
}

fn decimal(v: i128, scale: i8) -> String {
    let s = u32::try_from(scale).unwrap();
    let p = 10_i128.pow(s);
    let sign = if v < 0 { "-" } else { "" };
    let (i, f) = (v.abs() / p, v.abs() % p);
    if s == 0 {
        format!("{sign}{i}")
    } else {
        format!("{sign}{i}.{f:0w$}", w = s as usize)
    }
}

/// Spark's `to_json` of a value, for the nested shapes the fixture has.
fn json(a: &ArrayRef, i: usize, out: &mut String) {
    if a.is_null(i) {
        out.push_str("null");
        return;
    }
    match a.data_type() {
        DataType::Int16 => write!(out, "{}", a.as_primitive::<Int16Type>().value(i)).unwrap(),
        DataType::Int32 => write!(out, "{}", a.as_primitive::<Int32Type>().value(i)).unwrap(),
        DataType::Int64 => write!(out, "{}", a.as_primitive::<Int64Type>().value(i)).unwrap(),
        DataType::Utf8View => write!(out, "\"{}\"", a.as_string_view().value(i)).unwrap(),
        DataType::List(_) => {
            let v = a.as_list::<i32>().value(i);
            out.push('[');
            for j in 0..v.len() {
                if j > 0 {
                    out.push(',');
                }
                json(&v, j, out);
            }
            out.push(']');
        }
        DataType::Map(..) => {
            let m = a.as_map();
            let e = m.value(i);
            out.push('{');
            for j in 0..e.len() {
                if j > 0 {
                    out.push(',');
                }
                json(e.column(0), j, out);
                out.push(':');
                json(e.column(1), j, out);
            }
            out.push('}');
        }
        DataType::Struct(fields) => {
            let s = a.as_struct();
            out.push('{');
            for (j, f) in fields.iter().enumerate() {
                if j > 0 {
                    out.push(',');
                }
                write!(out, "\"{}\":", f.name()).unwrap();
                json(s.column(j), i, out);
            }
            out.push('}');
        }
        other => panic!("no JSON rendering for {other}"),
    }
}

/// Whether value `i` of `a` equals Spark's text `want` (`gen_orc_spark.py` renders it).
fn same(a: &ArrayRef, i: usize, want: &Value) -> bool {
    let Some(want) = want.as_str() else {
        return want.is_null() && a.is_null(i);
    };
    if a.is_null(i) {
        return false;
    }
    match a.data_type() {
        DataType::Int8 => a.as_primitive::<Int8Type>().value(i).to_string() == want,
        DataType::Int16 => a.as_primitive::<Int16Type>().value(i).to_string() == want,
        DataType::Int32 => a.as_primitive::<Int32Type>().value(i).to_string() == want,
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_string() == want,
        DataType::Float64 => {
            a.as_primitive::<Float64Type>().value(i) == want.parse::<f64>().unwrap()
        }
        DataType::Float32 => {
            a.as_primitive::<Float32Type>().value(i) == want.parse::<f32>().unwrap()
        }
        DataType::Decimal64(_, s) => {
            decimal(i128::from(a.as_primitive::<Decimal64Type>().value(i)), *s) == want
        }
        DataType::Decimal128(_, s) => {
            decimal(a.as_primitive::<Decimal128Type>().value(i), *s) == want
        }
        DataType::Utf8View => a.as_string_view().value(i) == want,
        DataType::BinaryView => {
            let hex: String = a
                .as_binary_view()
                .value(i)
                .iter()
                .map(|b| format!("{b:02X}"))
                .collect();
            hex == want
        }
        DataType::Boolean => a.as_boolean().value(i).to_string() == want,
        DataType::Date32 => a.as_primitive::<Date32Type>().value(i) == days(want),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            a.as_primitive::<TimestampMicrosecondType>()
                .value(i)
                .to_string()
                == want
        }
        DataType::List(_) | DataType::Map(..) | DataType::Struct(_) => {
            let mut s = String::new();
            json(a, i, &mut s);
            s == want
        }
        other => panic!("no Spark rendering for {other}"),
    }
}

/// Value `i` of `a` for a failure message.
fn shown(a: &ArrayRef, i: usize) -> String {
    match a.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => a
            .as_primitive::<TimestampMicrosecondType>()
            .value(i)
            .to_string(),
        _ => format!("{:?}", a.slice(i, 1)),
    }
}

fn read_all(env: &Env, name: &str, bytes: &[u8]) -> RecordBatch {
    let file = env.put(name, bytes);
    let schema = env.metadata(&file).unwrap().schema();
    let batches = env.scan(&file, &ScanRequest::all(Arc::clone(&schema)));
    arrow_select::concat::concat_batches(&schema, &batches).unwrap()
}

#[test]
fn every_codec_reads_what_spark_reads() {
    let g = golden();
    assert_eq!(g["spark"], "4.2.0");
    let want = g["columns"].as_object().unwrap();
    let env = Env::new();
    for (codec, bytes) in CODECS {
        let b = read_all(&env, codec, bytes);
        assert_eq!(b.num_rows(), 64, "{codec}");
        let names: Vec<&str> = b
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names.len(), want.len(), "{codec}: columns {names:?}");
        for (name, values) in want {
            let col = b.column_by_name(name).unwrap();
            for (i, v) in values.as_array().unwrap().iter().enumerate() {
                assert!(
                    same(col, i, v),
                    "{codec}.{name}[{i}]: Spark reads {v}, we read {}",
                    shown(col, i)
                );
            }
        }
    }
}

const NESTED: &[u8] = fixture!("nested.orc");

/// Rows `rows` of Spark's columns `want` against `b` (its rows in that order).
fn check(b: &RecordBatch, want: &serde_json::Map<String, Value>, rows: &[usize]) {
    assert_eq!(b.num_rows(), rows.len());
    assert_eq!(b.num_columns(), want.len());
    for (name, values) in want {
        let col = b.column_by_name(name).unwrap();
        for (k, &r) in rows.iter().enumerate() {
            let v = &values[r];
            assert!(
                same(col, k, v),
                "{name}[{r}]: Spark reads {v}, we read {}",
                shown(col, k)
            );
        }
    }
}

#[test]
fn nulls_at_every_level_read_as_spark_reads_them() {
    // A null struct, list or map over children with nulls of their own: each child's present
    // stream is read under its parent's.
    let g = golden();
    let want = g["nested"]["columns"].as_object().unwrap();
    let b = read_all(&Env::new(), "nested", NESTED);
    check(&b, want, &(0..64).collect::<Vec<_>>());
}

#[test]
fn a_selection_over_nested_nulls_reads_the_selected_rows() {
    // Skipped runs make every decoder skip values under its parent's nulls.
    let g = golden();
    let want = g["nested"]["columns"].as_object().unwrap();
    let env = Env::new();
    let file = env.put("nested", NESTED);
    let schema = env.metadata(&file).unwrap().schema();
    let ranges = [1_u64..4, 9..10, 20..41, 63..64];
    let mut req = ScanRequest::all(Arc::clone(&schema));
    req.selection = Some(crate::RowSelection::from_ranges(ranges.clone()));
    let batches = env.scan(&file, &req);
    let b = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
    let rows: Vec<usize> = ranges
        .into_iter()
        .flatten()
        .map(|r| usize::try_from(r).unwrap())
        .collect();
    check(&b, want, &rows);
}

#[test]
fn spark_types_of_the_file() {
    let env = Env::new();
    let file = env.put("zstd", fixture!("zstd.orc"));
    let schema = env.metadata(&file).unwrap().schema();
    let ty = |n: &str| schema.field_with_name(n).unwrap().data_type().clone();
    // TIMESTAMP is an instant; TIMESTAMP_NTZ (attribute spark.sql.catalyst.type) has no zone.
    assert_eq!(
        ty("ts"),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        ty("ts_ntz"),
        DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    // CHAR(5) and VARCHAR(4) read as strings (Spark's schema: string).
    assert_eq!(ty("ch"), DataType::Utf8View);
    assert_eq!(ty("vc"), DataType::Utf8View);
    assert_eq!(ty("dec_s"), DataType::Decimal64(10, 3));
    assert_eq!(ty("dec_l"), DataType::Decimal128(38, 2));
}

#[test]
fn an_unknown_writer_zone_reads_as_gmt() {
    // ORC Java's `TimeZone.getTimeZone` gives GMT for an unknown id; Spark reads on.
    let g = golden();
    let want = g["probes"]["bad_writer_tz"]["rows"].as_array().unwrap();
    let env = Env::new();
    let b = read_all(&env, "bad_writer_tz", fixture!("bad_writer_tz.orc"));
    let ts = b
        .column_by_name("ts")
        .unwrap()
        .as_primitive::<TimestampMicrosecondType>();
    for row in want {
        let i = usize::try_from(row[0].as_i64().unwrap()).unwrap();
        let micros: i64 = row[1].as_str().unwrap().parse().unwrap();
        assert_eq!(ts.value(i), micros, "row {i}");
    }
    assert_eq!(want.len(), 2);
}

#[test]
fn a_zero_byte_file_has_no_rows() {
    // Spark skips a zero-byte file next to others (probe `empty_next_to_good`: 64 rows of the
    // good file); alone it cannot infer a schema (UNABLE_TO_INFER_SCHEMA, raised by the caller).
    assert_eq!(golden()["probes"]["empty_next_to_good"], 64);
    let env = Env::new();
    let file = env.put("empty", fixture!("empty.orc"));
    assert!(env.metadata(&file).is_err());
}

#[test]
fn a_truncated_file_is_an_error() {
    let env = Env::new();
    let file = env.put("truncated", fixture!("truncated.orc"));
    assert!(env.metadata(&file).is_err());
}
