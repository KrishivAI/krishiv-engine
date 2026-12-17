// SPDX-License-Identifier: Apache-2.0
//! When a strict `variant_get` raises (VS1a review finding 2): with
//! `spark.sql.variant.pushVariantIntoScan` on, Spark evaluates the cast in the
//! Parquet reader on every row it reads, so a row a later filter or join drops
//! still raises (wrapped in `FAILED_READ_FILE.NO_HINT`); with it off, only the
//! rows the plan evaluates the projection on do. Fixtures and Spark 4.2.0's
//! answers: `tests/fixtures/parquet/variant-error-timing/`, written by
//! `tests/scripts/variant_error_timing.scala`.
#![cfg(test)]

use std::path::{Path, PathBuf};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{Session, mermaid_of_profile};
use serde_json::Value;

const TABLES: &[&str] = &["t1", "t2", "t3", "t4", "u"];

/// Cases where Krishiv differs from Spark on purpose, with Krishiv's answer
/// (`docs/concepts/known-differences.md`, "Variant fields read in the scan,
/// and which partitions raise"): Spark broadcasts `u` here by its size
/// estimate and prunes t3's partitions by it; Krishiv prunes dynamically
/// only under a `BROADCAST` hint, so it reads, and raises on, partition 7.
const DIVERGENT: &[(bool, &str, &str)] = &[(
    true,
    "select x.a from (select p, variant_get(v, '$.a', 'int') a from t3) x join u on x.p = u.p where u.x = 1",
    r#"error ["FAILED_READ_FILE.NO_HINT","INVALID_VARIANT_CAST"]"#,
)];

/// Errors of the same class that name another value than Spark's
/// (`docs/concepts/known-differences.md`, same section): with the rewrite
/// off, Spark projects row by row and fails on `v2` at k = 10, while Krishiv
/// evaluates one expression over the batch at a time and fails on the first
/// selected one, `v1` at k = 900.
const DIVERGENT_VALUES: &[(bool, &str, &str)] = &[(
    false,
    "select variant_get(v1, '$.a', 'int') a, variant_get(v2, '$.a', 'int') b from t4",
    "3000000900",
)];

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/parquet/variant-error-timing")
}

fn session() -> Session {
    let s = Session::new().unwrap();
    for t in TABLES {
        let path = fixtures().join(t);
        let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
        block_on(df.create_or_replace_temp_view(t)).unwrap();
    }
    s
}

/// The last column of every row as Spark's `toString` prints it, sorted.
fn last_column(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("null");
    let mut out = vec![];
    for b in batches {
        let column = b.column(b.num_columns() - 1);
        let f = ArrayFormatter::try_new(column.as_ref(), &options).unwrap();
        out.extend((0..b.num_rows()).map(|i| f.value(i).to_string()));
    }
    out.sort();
    out
}

/// The error's class and its causes' classes, outermost first.
fn chain(e: &KrishivError) -> Vec<String> {
    std::iter::once(e)
        .chain(e.causes())
        .map(|e| e.error_class().name().to_owned())
        .collect()
}

#[test]
fn strict_variant_get_raises_where_spark_raises() {
    let text = std::fs::read_to_string(fixtures().join("expected-4.2.0.json")).unwrap();
    let golden: Value = serde_json::from_str(&text).unwrap();
    let s = session();
    let mut failures = vec![];
    for case in golden["cases"].as_array().unwrap() {
        let push = case["push"].as_bool().unwrap();
        let sql = case["sql"].as_str().unwrap();
        block_on(s.sql(&format!(
            "SET spark.sql.variant.pushVariantIntoScan = {push}"
        )))
        .unwrap();
        let got = block_on(async { s.sql(sql).await?.collect().await });
        let want = case.get("error").map_or_else(
            || {
                let rows: Vec<String> = case["last_column"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_owned())
                    .collect();
                format!("rows {rows:?}")
            },
            |e| format!("error {e}"),
        );
        let want = DIVERGENT
            .iter()
            .find(|d| d.0 == push && d.1 == sql)
            .map_or(want, |d| d.2.to_owned());
        // Which value the error names, where the golden records it: the
        // column (push on) or the row (push off) that fails first.
        if let (Some(value), Err(e)) = (case.get("value").and_then(Value::as_str), &got) {
            let value = DIVERGENT_VALUES
                .iter()
                .find(|d| d.0 == push && d.1 == sql)
                .map_or(value, |d| d.2);
            let text: String = std::iter::once(e)
                .chain(e.causes())
                .map(ToString::to_string)
                .collect();
            if !text.contains(&format!("`{value}`")) {
                failures.push(format!(
                    "push={push} {sql}\n  want value {value}\n  got  {text}"
                ));
            }
        }
        let got = match got {
            Ok(b) => format!("rows {:?}", last_column(&b)),
            Err(e) => format!("error {}", serde_json::json!(chain(&e))),
        };
        if got != want {
            failures.push(format!("push={push} {sql}\n  want {want}\n  got  {got}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The variant scan's strict field leaves its rows to the marked DPP filter
/// alone (design 0.4-VS1 §4 item 2): under a `BROADCAST` hint partition 7,
/// whose row fails the cast, is never read, and the scan waits for the
/// filter's publisher under both schedulers.
#[test]
fn a_hinted_broadcast_prunes_the_partition_whose_variant_would_raise() {
    let sql = "select /*+ BROADCAST(u) */ x.a from (select p, variant_get(v, '$.a', 'int') a \
               from t3) x join u on x.p = u.p where u.x = 1";
    let mut want: Vec<String> = (0..200)
        .filter(|k| matches!(k % 10, 1 | 2))
        .map(|k| k.to_string())
        .collect();
    want.sort();
    let s = session();
    block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = true")).unwrap();
    for dataflow in ["false", "true"] {
        s.conf()
            .set("krishiv.exec.dataflowScheduling", dataflow)
            .unwrap();
        let rows = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
        assert_eq!(last_column(&rows), want, "{dataflow}");
        let df = block_on(s.sql(sql)).unwrap();
        let text = mermaid_of_profile(&block_on(df.explain_analyze()).unwrap());
        assert!(text.contains("runtime_filter_splits_skipped="), "{text}");
        // The counter is printed only when it is above 0.
        assert!(!text.contains("dpp_filters_unready"), "{dataflow}: {text}");
    }
}
