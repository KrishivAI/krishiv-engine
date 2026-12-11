// SPDX-License-Identifier: Apache-2.0
//! Sharp edges against Spark (launch feedback A3): signed zero, NaN, rounding modes, ORDER BY ties, Unicode
//! case and collation, decimal overflow. Each case of `tests/fixtures/spark-<v>/sharp-edges.json` (generated
//! by `tests/scripts/gen_sharp_edge_goldens.py` from a real Spark run) runs as written, and its output is
//! compared as Spark's `CAST(col AS STRING)` of each column, with Spark's names, types and nullability, or
//! Spark's error class. `GAPS` lists the cases that differ today; the test requires the list to match the
//! actual mismatches exactly, so a fix shrinks it and a regression fails.
#![cfg(test)]

use std::fmt::Write as _;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use serde_json::Value;

/// Differences found by this suite (the same under both profiles), each a bug to fix:
/// `zero_15`: `map_keys(map(-0.0, 1))` keeps -0.0 (Spark normalises a map key to 0.0);
/// `zero_16`: `format_number(-0.0, 2)` gives `0.00` (Spark `-0.00`);
/// `decimal_sum_overflow`, `decimal_avg_large`: the overflow error class is `ARITHMETIC_OVERFLOW` (Spark
/// `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION`). Not a runtime bug: Spark folds a `VALUES` literal table
/// and raises the plain decimal error, while a grouped or table-backed sum raises `ARITHMETIC_OVERFLOW`
/// (pinned in the `krishiv-exec` aggregate tests, part1.rs); closing it means emulating the fold.
/// `decimal_sum_returns`: a decimal sum that leaves the range
/// and comes back (`99..9 + 1 - 5`) fails here (Spark returns `99..95`; a documented divergence, ADR 0023);
/// `collate_*`: `'x' COLLATE UTF8_LCASE = 'y'` names its right operand without `collate` and a `replace` result
/// has type `string` where Spark has `string collate UTF8_LCASE`.
const GAPS: [&str; 11] = [
    "zero_15",
    "zero_16",
    "decimal_sum_overflow",
    "decimal_sum_returns",
    "decimal_avg_large",
    "collate_00",
    "collate_02",
    "collate_04",
    "collate_06",
    "collate_08",
    "collate_10",
];

fn fixture(version: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/fixtures/spark-{version}/sharp-edges.json"
    ));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn cell(a: &ArrayRef, i: usize) -> Value {
    if a.is_null(i) || a.data_type() == &DataType::Null {
        return Value::Null;
    }
    Value::String(match a.data_type() {
        DataType::Utf8View => a.as_string_view().value(i).to_owned(),
        DataType::LargeUtf8 => a.as_string::<i64>().value(i).to_owned(),
        DataType::Utf8 => a.as_string::<i32>().value(i).to_owned(),
        t => panic!("not a string column: {t}"),
    })
}

/// The mismatches of one case, as text (empty when it matches).
/// Cases this build skips (UNICODE_CI functions it cannot run); exact, so a regression cannot hide here.
#[cfg(feature = "collations-icu")]
const SKIPS: [&str; 6] = [
    "collate_01",
    "collate_03",
    "collate_05",
    "collate_07",
    "collate_09",
    "collate_11",
];
#[cfg(not(feature = "collations-icu"))]
const SKIPS: [&str; 12] = [
    "collate_order_unicode",
    "collate_order_unicode_ci",
    "collate_order_unicode_ci_ai",
    "collate_group_unicode",
    "collate_group_unicode_ci",
    "collate_group_unicode_ci_ai",
    "collate_01",
    "collate_03",
    "collate_05",
    "collate_07",
    "collate_09",
    "collate_11",
];

fn check(s: &Session, case: &Value, skipped: &mut Vec<String>) -> String {
    let id = case["id"].as_str().unwrap();
    let sql = case["sql"].as_str().unwrap();
    let conf = s.conf();
    let settings = case["conf"].as_object().unwrap();
    for (k, v) in settings {
        conf.set(k, v.as_str().unwrap()).unwrap();
    }
    let result = block_on(async {
        let schema = s.sql(sql).await?.schema().await?;
        let n = schema.fields().len();
        let names = (0..n)
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let casts = (0..n)
            .map(|i| format!("CAST(c{i} AS STRING)"))
            .collect::<Vec<_>>()
            .join(", ");
        let wrapped = format!("SELECT {casts} FROM ({sql}) AS _w({names})");
        let batches = s.sql(&wrapped).await?.collect().await?;
        Ok::<_, krishiv_common::error::KrishivError>((schema, batches))
    });
    for k in settings.keys() {
        conf.unset(k).unwrap();
    }
    let mut out = String::new();
    match (case.get("result"), result) {
        (Some(want), Ok((schema, batches))) => {
            let want_cols = want["columns"].as_array().unwrap();
            let got_cols: Vec<String> = schema
                .fields()
                .iter()
                .map(|f| {
                    let ty = krishiv_types::DataType::from_arrow(f.data_type())
                        .map(|t| t.simple_string())
                        .unwrap_or_default();
                    format!("{}:{ty}:{}", f.name(), f.is_nullable())
                })
                .collect();
            let want_cols: Vec<String> = want_cols
                .iter()
                .map(|c| {
                    format!(
                        "{}:{}:{}",
                        c["name"].as_str().unwrap(),
                        c["type"].as_str().unwrap(),
                        c["nullable"]
                    )
                })
                .collect();
            if got_cols != want_cols {
                let _ = writeln!(
                    out,
                    "{id}: columns\n  got  {got_cols:?}\n  want {want_cols:?}"
                );
            }
            let mut got: Vec<Vec<Value>> = Vec::new();
            for b in &batches {
                for i in 0..b.num_rows() {
                    got.push(b.columns().iter().map(|c| cell(c, i)).collect());
                }
            }
            let mut want_rows: Vec<Vec<Value>> = want["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_array().unwrap().clone())
                .collect();
            if !case["ordered"].as_bool().unwrap() {
                let key = |r: &Vec<Value>| serde_json::to_string(r).unwrap();
                got.sort_by_key(key);
                want_rows.sort_by_key(key);
            }
            if got != want_rows {
                let _ = writeln!(
                    out,
                    "{id}: rows\n  sql  {sql}\n  got  {got:?}\n  want {want_rows:?}"
                );
            }
        }
        (None, Err(e)) => {
            let want = case["error"]["class"].as_str().unwrap();
            let got = e.error_class().name();
            if got != want {
                let _ = writeln!(out, "{id}: error class {got}, Spark {want}\n  sql  {sql}");
            }
            let want_state = case["error"]["sqlstate"].as_str();
            if e.sql_state() != want_state {
                let got_state = e.sql_state();
                let _ = writeln!(
                    out,
                    "{id}: SQLSTATE {got_state:?}, Spark {want_state:?}\n  sql  {sql}"
                );
            }
        }
        // A UNICODE_CI string function this build cannot run (no ICU, or `startswith`/`instr` over a
        // collated string): not a mismatch, but recorded, and `SKIPS` must list exactly these ids.
        (Some(_), Err(e))
            if e.to_string().contains("no ICU collations")
                || e.to_string()
                    .contains("over a collated string is not supported") =>
        {
            skipped.push(id.to_owned());
        }
        (Some(_), Err(e)) => {
            let _ = writeln!(
                out,
                "{id}: failed with {} {e}, Spark ran it\n  sql  {sql}",
                e.error_class().name()
            );
        }
        (None, Ok(_)) => {
            let _ = writeln!(
                out,
                "{id}: ran, Spark raised {}\n  sql  {sql}",
                case["error"]["class"]
            );
        }
    }
    out
}

fn run(version: &str, profile: SparkProfile, gaps: &[&str]) {
    let fixture = fixture(version);
    assert_eq!(fixture["spark_version"], version);
    let s = Session::builder().profile(profile).build().unwrap();
    let mut failing = Vec::new();
    let mut skipped = Vec::new();
    let mut report = String::new();
    for case in fixture["cases"].as_array().unwrap() {
        let r = check(&s, case, &mut skipped);
        if !r.is_empty() {
            failing.push(case["id"].as_str().unwrap().to_owned());
            report.push_str(&r);
        }
    }
    assert_eq!(
        skipped, SKIPS,
        "cases this build skips (update SKIPS when a list changes)"
    );
    let want: Vec<String> = gaps.iter().map(|g| (*g).to_owned()).collect();
    assert_eq!(
        failing, want,
        "sharp-edge cases that differ from Spark {version} (update GAPS when a list changes):\n{report}"
    );
}

#[test]
fn sharp_edges_match_spark_4_2() {
    run("4.2.0", SparkProfile::V4_2, &GAPS);
}

#[test]
fn sharp_edges_match_spark_4_3() {
    run("4.3.0", SparkProfile::V4_3, &GAPS);
}
