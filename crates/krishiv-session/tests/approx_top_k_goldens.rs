// SPDX-License-Identifier: Apache-2.0
//! The `approx_top_k` family through SQL against the Spark 4.2.0 run in
//! `tests/spark-golden/functions/approx_top_k/fixture.json`: every row (as PySpark prints it) and every error class
//! with its SQLSTATE.
#![forbid(unsafe_code)]

use std::fmt::Write as _;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FIXTURE: &str =
    include_str!("../../../tests/spark-golden/functions/approx_top_k/fixture.json");

/// Python's `repr` of a `str`.
fn py_str(s: &str) -> String {
    let quote = if s.contains('\'') && !s.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// Python's `repr` of a `bytes`.
fn py_bytes(b: &[u8]) -> String {
    let quote = if b.contains(&b'\'') && !b.contains(&b'"') {
        '"'
    } else {
        '\''
    };
    let mut out = format!("b{quote}");
    for &c in b {
        match c {
            b'\\' => out.push_str("\\\\"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            c if char::from(c) == quote => {
                out.push('\\');
                out.push(char::from(c));
            }
            0x20..=0x7e => out.push(char::from(c)),
            c => {
                let _ = write!(out, "\\x{c:02x}");
            }
        }
    }
    out.push(quote);
    out
}

/// Python's `repr` of a `float`.
fn py_float(v: f64) -> String {
    if v.is_nan() {
        "nan".into()
    } else if v.is_infinite() {
        if v > 0.0 { "inf".into() } else { "-inf".into() }
    } else {
        format!("{v:?}")
    }
}

/// Python's `repr` of a `datetime.datetime` from microseconds since the epoch (the session zone is UTC).
fn py_datetime(micros: i64) -> String {
    let days = micros.div_euclid(86_400_000_000);
    let rest = micros.rem_euclid(86_400_000_000);
    let (y, m, d) = civil(days);
    let (h, mi, s, us) = (
        rest / 3_600_000_000,
        rest / 60_000_000 % 60,
        rest / 1_000_000 % 60,
        rest % 1_000_000,
    );
    let mut out = format!("datetime.datetime({y}, {m}, {d}, {h}, {mi}");
    if s != 0 || us != 0 {
        let _ = write!(out, ", {s}");
    }
    if us != 0 {
        let _ = write!(out, ", {us}");
    }
    out.push(')');
    out
}

/// The proleptic Gregorian date of a day count since 1970-01-01.
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// PySpark's printing of the value at `row`.
fn py(a: &dyn Array, row: usize) -> String {
    if a.is_null(row) {
        return "None".into();
    }
    match a.data_type() {
        DataType::Boolean => if a.as_boolean().value(row) {
            "True"
        } else {
            "False"
        }
        .into(),
        DataType::Int8 => a.as_primitive::<Int8Type>().value(row).to_string(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float32 => py_float(f64::from(a.as_primitive::<Float32Type>().value(row))),
        DataType::Float64 => py_float(a.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(..) => {
            format!(
                "Decimal('{}')",
                a.as_primitive::<Decimal128Type>().value_as_string(row)
            )
        }
        DataType::Date32 => {
            let (y, m, d) = civil(i64::from(a.as_primitive::<Date32Type>().value(row)));
            format!("datetime.date({y}, {m}, {d})")
        }
        DataType::Timestamp(..) => {
            py_datetime(a.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        DataType::Utf8 => py_str(a.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => py_str(a.as_string::<i64>().value(row)),
        DataType::Utf8View => py_str(a.as_string_view().value(row)),
        DataType::Binary => py_bytes(a.as_binary::<i32>().value(row)),
        DataType::LargeBinary => py_bytes(a.as_binary::<i64>().value(row)),
        DataType::BinaryView => py_bytes(a.as_binary_view().value(row)),
        DataType::List(_) => {
            let l = a.as_list::<i32>().value(row);
            let items: Vec<String> = (0..l.len()).map(|i| py(l.as_ref(), i)).collect();
            format!("[{}]", items.join(", "))
        }
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let items: Vec<String> = fields
                .iter()
                .zip(s.columns())
                .map(|(f, c)| format!("{}={}", f.name(), py(c.as_ref(), row)))
                .collect();
            format!("Row({})", items.join(", "))
        }
        t => format!("<{t}>"),
    }
}

/// A result column's value as the fixture writes it: `str()` of a top-level string, `repr()` of anything else.
fn top(a: &dyn Array, row: usize) -> String {
    if a.is_null(row) {
        return "None".into();
    }
    match a.data_type() {
        DataType::Utf8 => a.as_string::<i32>().value(row).to_owned(),
        DataType::LargeUtf8 => a.as_string::<i64>().value(row).to_owned(),
        DataType::Utf8View => a.as_string_view().value(row).to_owned(),
        _ => py(a, row),
    }
}

/// The rows (PySpark's printing, columns joined by `|`, sorted), or the error's text.
fn run(s: &Session, sql: &str) -> Result<Vec<String>, String> {
    block_on(async {
        let frame = s.sql(sql).await.map_err(|e| e.to_string())?;
        let batches: Vec<RecordBatch> = frame.collect().await.map_err(|e| e.to_string())?;
        let mut rows = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                rows.push(
                    b.columns()
                        .iter()
                        .map(|c| top(c.as_ref(), r))
                        .collect::<Vec<_>>()
                        .join("|"),
                );
            }
        }
        rows.sort();
        Ok(rows)
    })
}

/// Statements whose answer depends on how Spark 4.2.0 (`local[2]`) splits the `VALUES`: two slices, each a partial
/// buffer merged in turn by the final aggregate, so tied items take the order of that split (a Spark 4.2.0 run of
/// the same merges on its own `ApproxTopKAccumulate` gives the fixture's bytes). Krishiv folds one scan, as Spark
/// does for a one-partition input. `two_slice_values_match_spark` in `krishiv_functions::sketch::approx_top_k`
/// checks these answers over the two slices.
const SPLIT_BY_SPARK: &[&str] = &[
    "SELECT hex(s.sketch), s.maxItemsTracked, s.itemDataType FROM (SELECT approx_top_k_accumulate(c, 10) AS s FROM VALUES (CAST(1 AS TINYINT)),(CAST(1 AS TINYINT)),(CAST(-128 AS TINYINT)),(CAST(127 AS TINYINT)) t(c))",
    "SELECT approx_top_k(c) FROM VALUES (1.5d),(1.5d),(CAST('NaN' AS DOUBLE)),(0.0d),(-0.0d),(CAST('Infinity' AS DOUBLE)) t(c)",
    "SELECT hex(s.sketch), s.maxItemsTracked, s.itemDataType FROM (SELECT approx_top_k_accumulate(c, 10) AS s FROM VALUES (1.5d),(1.5d),(CAST('NaN' AS DOUBLE)),(0.0d),(-0.0d),(CAST('Infinity' AS DOUBLE)) t(c))",
    "SELECT approx_top_k_estimate(approx_top_k_accumulate(c)) FROM VALUES (1.5d),(1.5d),(CAST('NaN' AS DOUBLE)),(0.0d),(-0.0d),(CAST('Infinity' AS DOUBLE)) t(c)",
    "SELECT approx_top_k(c) FROM VALUES ('a'),('b'),('c'),('c'),('c'),('c'),('d'),('d'),(''),('héllo wörld'),(CAST(NULL AS STRING)) t(c)",
    "SELECT hex(s.sketch), s.maxItemsTracked, s.itemDataType FROM (SELECT approx_top_k_accumulate(c, 10) AS s FROM VALUES ('a'),('b'),('c'),('c'),('c'),('c'),('d'),('d'),(''),('héllo wörld'),(CAST(NULL AS STRING)) t(c))",
    "SELECT approx_top_k_estimate(approx_top_k_accumulate(c)) FROM VALUES ('a'),('b'),('c'),('c'),('c'),('c'),('d'),('d'),(''),('héllo wörld'),(CAST(NULL AS STRING)) t(c)",
];

#[test]
fn every_statement_answers_as_spark() -> R {
    let s = Session::new()?;
    block_on(s.sql("SET spark.sql.session.timeZone = UTC"))?;
    let fixture: Value = serde_json::from_str(FIXTURE)?;
    let cases = fixture["cases"].as_array().ok_or("no cases")?;
    let mut wrong = String::new();
    let mut checked = 0;
    let mut split = 0;
    for case in cases {
        let sql = case["sql"].as_str().ok_or("no sql")?;
        let got = run(&s, sql);
        if SPLIT_BY_SPARK.contains(&sql) {
            split += 1;
            continue;
        }
        if let Some(class) = case["error"].as_str() {
            // Spark's own failures (a JVM exception, no error class) are not behaviour to match.
            let Some(state) = case["sqlstate"].as_str() else {
                continue;
            };
            match got {
                Err(e)
                    if e.contains(&format!("[{class}]"))
                        && e.contains(&format!("SQLSTATE: {state}")) => {}
                other => writeln!(wrong, "{sql}\n  want {class} {state}\n  got {other:?}")?,
            }
        } else {
            let mut want: Vec<String> = case["rows"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|r| r.as_str().map(str::to_owned))
                .collect();
            want.sort();
            if got.as_ref() != Ok(&want) {
                writeln!(wrong, "{sql}\n  want {want:?}\n  got  {got:?}")?;
            }
        }
        checked += 1;
    }
    assert!(checked > 100, "only {checked} cases checked");
    assert_eq!(
        split,
        SPLIT_BY_SPARK.len(),
        "a split-dependent statement left the fixture"
    );
    assert!(wrong.is_empty(), "{wrong}");
    Ok(())
}
