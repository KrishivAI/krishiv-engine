// SPDX-License-Identifier: Apache-2.0
//! The write statements of `tests/fixtures/spark-4.3.0/write-semantics/` (audit F-37):
//! `REPLACE WHERE`, DML `WITH (options)` and time travel on a write target. A case that does not match yet is
//! named in `KNOWN_GAPS` with its reason, and must still fail (a fixed one leaves the list).
//!
//! The Spark run skipped the cases that need a v2 test catalog; their counts are pinned, so a re-recorded
//! fixture has to be replayed. The run skipped every time-travel case: the ones replayed here compare with
//! `expect`, which is read from the Spark source and not from a run.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;

use crate::write_modes_oracle::compare_params;

/// Cases whose Krishiv result differs from Spark's, with the reason; each must still differ.
const KNOWN_GAPS: &[(&str, &str)] = &[];

fn fixture(name: &str) -> Value {
    let path = format!(
        "{}/../../tests/fixtures/spark-4.3.0/write-semantics/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Runs `setup`, then `stmt`, and compares the outcome with `want` (`kind`, `class`, `params`).
fn run(case: &Value, setup: &[&str], stmt: &str, want: &Value) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .map_err(|e| e.to_string())?;
    if let Some(conf) = case.get("conf").and_then(Value::as_object) {
        for (k, v) in conf {
            s.conf()
                .set(k, v.as_str().unwrap())
                .map_err(|e| e.to_string())?;
        }
    }
    let sql = |text: &str| block_on(async { s.sql(text).await?.collect().await }).map(drop);
    for text in setup {
        sql(text).map_err(|e| format!("setup `{text}`: {e}"))?;
    }
    match (want["kind"].as_str().unwrap(), sql(stmt)) {
        ("ok", Ok(())) => Ok(()),
        ("ok", Err(e)) => Err(format!("the statement failed: {e}")),
        ("error", Ok(())) => Err(format!("expected {}, it succeeded", want["class"])),
        ("error", Err(e)) => {
            if want["class"].as_str() == Some(e.error_class().name()) {
                compare_params(want, &e)
            } else {
                Err(format!("expected {}, got {e}", want["class"]))
            }
        }
        (other, _) => Err(format!("unreplayable kind {other}")),
    }
}

/// Records `result` against `KNOWN_GAPS`.
fn check(failures: &mut Vec<String>, id: &str, result: Result<(), String>) {
    match (result, KNOWN_GAPS.iter().find(|(g, _)| *g == id)) {
        (Ok(()), Some((_, why))) => failures.push(format!(
            "{id}: now matches; remove it from KNOWN_GAPS ({why})"
        )),
        (Err(e), None) => failures.push(format!("{id}: {e}")),
        _ => {}
    }
}

/// Replays every case the Spark run executed; `skipped` is the number it did not.
fn replay(name: &str, executed: usize, skipped: usize) {
    let doc = fixture(name);
    let mut failures = Vec::new();
    let (mut ran, mut left) = (0, 0);
    for case in doc["cases"].as_array().unwrap() {
        let observed = &case["observed"];
        if observed["kind"] == "skipped" {
            left += 1;
            continue;
        }
        ran += 1;
        let setup: Vec<&str> = case["setup"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_str().unwrap())
            .collect();
        let result = run(case, &setup, case["stmt"].as_str().unwrap(), observed);
        check(&mut failures, case["id"].as_str().unwrap(), result);
    }
    assert_eq!((ran, left), (executed, skipped), "{name}: cases");
    assert!(
        failures.is_empty(),
        "{} of {ran} differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn replace_where_matches_the_spark_run() {
    replay("replace_where", 23, 17);
}

#[test]
fn dml_with_options_matches_the_spark_run() {
    replay("dml_with_options", 25, 1);
}

/// The time-travel cases that need no v2 test catalog, as SQL.
#[test]
fn time_travel_writes_match_the_spark_source() {
    const CASES: &[(&str, &[&str], &str)] = &[
        (
            "TT-v1-spark-catalog-sql",
            &["CREATE TABLE t (a INT) USING parquet"],
            "INSERT INTO t WITH ('versionAsOf' = '1') VALUES (1)",
        ),
        (
            "TT-read-syntax-on-write-not-grammar",
            &["CREATE TABLE t (a INT) USING parquet"],
            "INSERT INTO t VERSION AS OF 1 VALUES (1)",
        ),
    ];
    let doc = fixture("time_travel_writes");
    let mut failures = Vec::new();
    for (id, setup, stmt) in CASES {
        let case = doc["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["id"] == *id)
            .unwrap();
        check(&mut failures, id, run(case, setup, stmt, &case["expect"]));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Every file of the two golden directories audit F-37 names has a reader, or is listed as not yet read.
#[test]
fn every_write_golden_has_a_reader() {
    const READ: &[&str] = &[
        "write-semantics/dml_with_options.json",
        "write-semantics/replace_where.json",
        "write-semantics/save_as_table_modes.json",
        "write-semantics/time_travel_writes.json",
        "iceberg-oracle/summaries.json",
    ];
    const NOT_YET: &[&str] = &[
        "iceberg-oracle/metadata-tables.json",
        "iceberg-oracle/w1a-insert.json",
        "iceberg-oracle/w1b-rowlevel.json",
        "iceberg-oracle/w1c-dfwriter.json",
        "iceberg-oracle/w1d-ddl.json",
        "iceberg-oracle/w1e-commit-errors.json",
        "iceberg-oracle/w1f-zero-row.json",
    ];
    for dir in [
        "fixtures/spark-4.3.0/write-semantics",
        "spark-golden/iceberg-oracle",
    ] {
        let path = format!("{}/../../tests/{dir}", env!("CARGO_MANIFEST_DIR"));
        for entry in std::fs::read_dir(path).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if !name.ends_with(".json") {
                continue;
            }
            let file = format!("{}/{name}", dir.rsplit('/').next().unwrap());
            assert!(
                READ.contains(&file.as_str()) || NOT_YET.contains(&file.as_str()),
                "{file}: add a reader"
            );
        }
    }
}
