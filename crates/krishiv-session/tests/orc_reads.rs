// SPDX-License-Identifier: Apache-2.0
//! ORC files read through the session (`orc.`path``, `USING orc`, `format("orc")`), against the
//! Spark 4.2.0 run in `tests/fixtures/orc/spark-4.2.0/spark.json`.
#![cfg(test)]

use std::path::PathBuf;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_session::Session;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/orc/spark-4.2.0")
}

fn spark() -> serde_json::Value {
    let text = std::fs::read_to_string(fixtures().join("spark.json")).expect("spark.json");
    serde_json::from_str(&text).expect("spark.json parses")
}

/// `(id, value as string)` rows of a two-column query, `NULL` as `None`.
fn pairs(s: &Session, sql: &str) -> Vec<(i64, Option<String>)> {
    let batches = block_on(async { s.sql(sql).await?.collect().await }).expect(sql);
    let mut out = Vec::new();
    for b in &batches {
        let ids = b.column(0).as_primitive::<Int64Type>();
        let values = arrow_cast::cast(b.column(1), &arrow_schema::DataType::Utf8).expect("utf8");
        let values = values.as_string::<i32>();
        for r in 0..b.num_rows() {
            let v = (!values.is_null(r)).then(|| values.value(r).to_owned());
            out.push((ids.value(r), v));
        }
    }
    out
}

#[test]
fn every_way_of_naming_orc_reads_the_file() {
    let s = Session::builder().build().expect("session");
    let path = fixtures().join("zstd.orc");
    let path = path.display();
    let by_path = pairs(&s, &format!("SELECT id, str FROM orc.`{path}` ORDER BY id"));
    assert_eq!(by_path.len(), 64);
    block_on(async {
        s.sql(&format!(
            "CREATE TEMPORARY VIEW v USING orc OPTIONS (path '{path}')"
        ))
        .await?
        .collect()
        .await
    })
    .expect("view");
    assert_eq!(pairs(&s, "SELECT id, str FROM v ORDER BY id"), by_path);
    let frame = s.read().format("orc").load([path.to_string()]);
    let reader = block_on(frame.collect());
    let rows: usize = reader
        .expect("read")
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 64);
}

/// A `DECIMAL(4,1)` read schema over the file's `DECIMAL(10,3)`: Spark 4.2.0 rounds HALF_UP (probe
/// `decimal_narrowing`); Krishiv still refuses it with Spark's type-mismatch class, as for
/// Parquet. A known gap (decimal narrowing is a per-format rule the shared `SchemaMapper` does not
/// have yet): when it is matched this test must change to compare with the probe.
#[test]
fn a_narrower_decimal_read_schema_is_a_known_gap() {
    let s = Session::builder().build().expect("session");
    let path = fixtures().join("none.orc");
    block_on(async {
        s.sql(&format!(
            "CREATE TEMPORARY VIEW n (id BIGINT, dec_s DECIMAL(4,1)) USING orc OPTIONS (path '{}')",
            path.display()
        ))
        .await?
        .collect()
        .await
    })
    .expect("view");
    let probe = &spark()["probes"]["decimal_narrowing"];
    assert!(probe.as_array().is_some_and(|rows| !rows.is_empty()));
    let err = block_on(async {
        s.sql("SELECT id, CAST(dec_s AS STRING) FROM n ORDER BY id")
            .await?
            .collect()
            .await
    })
    .unwrap_err();
    assert_eq!(
        err.error_class().name(),
        "FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH",
        "{err}"
    );
}
