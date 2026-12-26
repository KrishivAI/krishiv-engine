// SPDX-License-Identifier: Apache-2.0
//! Every BOOLEAN, TINYINT and SMALLINT value cast to every accepted target, against Spark
//! 4.2.0 (`tests/fixtures/spark-4.2.0/cast-exhaustive.json`, written by
//! `tests/scripts/gen_cast_exhaustive.py`): a digest of the rendered results per chunk of
//! values, and under ANSI on the ranges that raise with the error at both ends.
//!
//! `KRISHIV_CAST_EXHAUSTIVE_REPORT=<path>` writes every difference.
#![cfg(test)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::cast_matrix_replay::{first_row, render, same_error, session};

fn bounds(src: &str) -> (i64, i64) {
    match src {
        "boolean" => (0, 2),
        "tinyint" => (-128, 128),
        "smallint" => (-32768, 32768),
        other => panic!("no range for {other}"),
    }
}

fn query(mode: &str, src: &str, tgt: &str, lo: i64, hi: i64, excluded: &[(i64, i64)]) -> String {
    let inner = render(mode, &format!("CAST(id AS {src})"), src, tgt);
    let mut sql = format!("SELECT id, {inner} AS v FROM range({lo}, {hi}) WHERE true");
    for (a, b) in excluded {
        write!(sql, " AND NOT (id BETWEEN {a} AND {b})").expect("write to a string");
    }
    sql
}

/// All `(id, v)` rows in `id` order, or what stopped the query.
fn rows(s: &Session, sql: &str) -> Result<BTreeMap<i64, Option<String>>, String> {
    let run = || {
        let df = block_on(s.sql(sql)).map_err(|e| e.to_string())?;
        let batches = block_on(df.collect()).map_err(|e| e.to_string())?;
        let mut out = BTreeMap::new();
        for b in &batches {
            let ids = b.column(0).as_primitive::<Int64Type>();
            let v = b.column(1);
            for i in 0..b.num_rows() {
                let text = if v.is_null(i) {
                    None
                } else if let Some(a) = v.as_string_view_opt() {
                    Some(a.value(i).to_owned())
                } else if let Some(a) = v.as_string_opt::<i32>() {
                    Some(a.value(i).to_owned())
                } else {
                    return Err(format!("a {} column", v.data_type()));
                };
                out.insert(ids.value(i), text);
            }
        }
        Ok(out)
    };
    catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|_| Err("PANIC".to_owned()))
}

fn digests(data: &BTreeMap<i64, Option<String>>, lo: i64, chunk: i64) -> BTreeMap<String, String> {
    let mut chunks: BTreeMap<i64, Sha256> = BTreeMap::new();
    for (id, v) in data {
        let line = format!("{id}|{}\n", v.as_deref().unwrap_or("\\N"));
        chunks
            .entry((id - lo) / chunk)
            .or_default()
            .update(line.as_bytes());
    }
    chunks
        .into_iter()
        .map(|(i, h)| {
            let hex = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
            (i.to_string(), hex)
        })
        .collect()
}

/// The differences of one (source, target, mode, zone) against its record.
fn check(src: &str, tgt: &str, mode: &str, tz: &str, chunk: i64, want: &Value) -> Vec<String> {
    let id = format!("{src}|{tgt}|{mode}|{tz}");
    let s = match session(mode, tz, None) {
        Ok(s) => s,
        Err(e) => return vec![format!("{id}|{e}")],
    };
    let (lo, hi) = bounds(src);
    let mut wrong = Vec::new();
    let mut excluded = Vec::new();
    for e in want["errors"].as_array().map_or(&[][..], Vec::as_slice) {
        let end = |i: usize| e["range"][i].as_i64().expect("range end");
        let (a, b) = (end(0), end(1));
        excluded.push((a, b));
        for (v, key) in [(a, "at_lo"), (b, "at_hi")] {
            // The error's own parameters only: one row, one column.
            let sql = query(mode, src, tgt, v, v + 1, &[]);
            let column = sql.replacen("SELECT id, ", "SELECT ", 1);
            match first_row(&s, &column) {
                Err(got) if same_error(&e[key], &got) => {}
                got => wrong.push(format!("{id}|value {v}|want {}|got {got:?}", e[key])),
            }
        }
    }
    match rows(&s, &query(mode, src, tgt, lo, hi, &excluded)) {
        Err(e) => wrong.push(format!("{id}|query|{e}")),
        Ok(data) => {
            let got = digests(&data, lo, chunk);
            let want = want["digests"].as_object().expect("digests");
            for (i, d) in want {
                if got.get(i).map(String::as_str) != d.as_str() {
                    let n: i64 = i.parse().expect("chunk index");
                    let from = lo + n * chunk;
                    let first: Vec<_> = data.range(from..from + chunk).take(3).collect();
                    wrong.push(format!("{id}|chunk {i} from {from}|starts {first:?}"));
                }
            }
        }
    }
    wrong
}

#[test]
fn every_small_integer_cast_agrees() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/spark-4.2.0/cast-exhaustive.json"
    );
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let doc: Value = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}"));
    let chunk = doc["chunk"].as_i64().expect("chunk");
    let mut wrong = Vec::new();
    for (pair, modes) in doc["cases"].as_object().expect("cases") {
        let (src, tgt) = pair.split_once(" -> ").expect("pair");
        for (mode, zones) in modes.as_object().expect("modes") {
            for (tz, want) in zones.as_object().expect("zones") {
                wrong.extend(check(src, tgt, mode, tz, chunk, want));
            }
        }
    }
    if let Ok(path) = std::env::var("KRISHIV_CAST_EXHAUSTIVE_REPORT") {
        std::fs::write(&path, wrong.join("\n")).unwrap_or_else(|e| panic!("{path}: {e}"));
    }
    assert!(
        wrong.is_empty(),
        "{} differences, first: {:#?}",
        wrong.len(),
        &wrong[..wrong.len().min(20)]
    );
}
