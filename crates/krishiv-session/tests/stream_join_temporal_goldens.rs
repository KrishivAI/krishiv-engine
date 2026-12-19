// SPDX-License-Identifier: Apache-2.0
//! The batch cases of `tests/spark-golden/stream-join-temporal/spark-4.2.0.json` (S18 part A,
//! step 0) with the temporal and lookup join flags off: `FOR SYSTEM_TIME AS OF` on a joined
//! relation fails as in Spark 4.2.0, and the `LOOKUP` hint changes nothing.
//!
//! Not checked here: the cases with `mode == "stream"` (this harness has no streaming source and
//! sink; they come with the stream-static join's tests in parts B and C) and every case's
//! `warnings` (the JVM's `Unrecognized hint: LOOKUP(r)` log line: Krishiv has no hint warning
//! surface yet). Rows and errors of the batch cases are checked in full.
#![cfg(test)]

use arrow_array::{Array, RecordBatch, StringArray};
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;
use tempfile::TempDir;

fn golden() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/spark-golden/stream-join-temporal/spark-4.2.0.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).expect("golden file")).expect("json")
}

/// `l` and `r` as temp views over the golden rows, and `rt`, a parquet table of `r`'s rows.
fn session(g: &Value) -> (Session, TempDir) {
    let dir = TempDir::new().expect("temp dir");
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().expect("utf-8 path"),
        )
        .config("spark.sql.session.timeZone", "UTC")
        .build()
        .expect("session");
    let values = |rows: &Value, last: &str| -> String {
        rows.as_array()
            .expect("rows")
            .iter()
            .map(|r| {
                format!(
                    "('{}', TIMESTAMP'{}', '{}')",
                    r["k"].as_str().expect("k"),
                    r["t"].as_str().expect("t"),
                    r[last].as_str().expect("value"),
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let left = values(&g["left"], "v");
    let right = values(&g["right"], "w");
    for sql in [
        format!("CREATE TEMPORARY VIEW l AS SELECT * FROM VALUES {left} AS x(k, t, v)"),
        format!("CREATE TEMPORARY VIEW r AS SELECT * FROM VALUES {right} AS x(k, t, w)"),
        "CREATE TABLE rt (k STRING, t TIMESTAMP, w STRING) USING parquet".to_owned(),
        format!("INSERT INTO rt VALUES {right}"),
    ] {
        block_on(async { s.sql(&sql).await?.collect().await }).expect(&sql);
    }
    (s, dir)
}

fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for b in batches {
        let cols: Vec<_> = (0..b.num_columns())
            .map(|i| {
                arrow_cast::cast(b.column(i), &arrow_schema::DataType::Utf8).expect("cast to text")
            })
            .collect();
        for row in 0..b.num_rows() {
            out.push(
                cols.iter()
                    .map(|c| {
                        let c = c.as_any().downcast_ref::<StringArray>().expect("text");
                        if c.is_null(row) {
                            "NULL".to_owned()
                        } else {
                            c.value(row).to_owned()
                        }
                    })
                    .collect(),
            );
        }
    }
    out.sort();
    out
}

fn expected_rows(case: &Value) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = case["rows"]
        .as_array()
        .expect("rows")
        .iter()
        .map(|r| {
            r.as_array()
                .expect("row")
                .iter()
                .map(|v| v.as_str().map_or_else(|| "NULL".to_owned(), str::to_owned))
                .collect()
        })
        .collect();
    out.sort();
    out
}

/// The case's outcome as the golden spells it: its error class and parameters, or its rows.
fn check(s: &Session, case: &Value) -> Result<(), String> {
    let sql = case["sql"].as_str().expect("sql");
    let got = block_on(async { s.sql(sql).await?.collect().await });
    match (&case["error"], got) {
        (Value::Null, Ok(batches)) => {
            let (got, want) = (rows(&batches), expected_rows(case));
            if got == want {
                Ok(())
            } else {
                Err(format!("rows {got:?}, Spark {want:?}"))
            }
        }
        (Value::Null, Err(e)) => Err(format!(
            "error {} ({e}), Spark returns rows",
            e.error_class().name()
        )),
        (want, Ok(_)) => Err(format!("rows, Spark fails with {}", want["condition"])),
        (want, Err(e)) => {
            let condition = want["condition"].as_str().expect("condition");
            if e.error_class().name() != condition {
                return Err(format!(
                    "{} ({e}), Spark {condition}",
                    e.error_class().name()
                ));
            }
            for (name, value) in want["parameters"].as_object().expect("parameters") {
                let value = value.as_str().expect("parameter text");
                if !e.to_string().contains(value) {
                    return Err(format!("{e}: no {name} {value}"));
                }
            }
            Ok(())
        }
    }
}

fn run_section(section: &str) {
    let g = golden();
    let (s, _dir) = session(&g);
    let failures: Vec<String> = g[section]
        .as_array()
        .expect("cases")
        .iter()
        .filter(|c| c["mode"] == "batch")
        .filter_map(|c| check(&s, c).err().map(|e| format!("{}: {e}", c["id"])))
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `FOR SYSTEM_TIME AS OF` / `TIMESTAMP AS OF` on the joined side: a column reference is
/// `_LEGACY_ERROR_TEMP_0056`, a constant or the clock `UNSUPPORTED_FEATURE.TIME_TRAVEL`.
#[test]
fn temporal_clause_on_a_join_fails_as_spark() {
    run_section("cases");
}

/// `LOOKUP(...)` is an unknown hint: the join returns the same rows, beside `BROADCAST` too; a
/// `'key'='value'` argument is a syntax error.
#[test]
fn lookup_hint_changes_nothing() {
    run_section("lookup_hint");
}
