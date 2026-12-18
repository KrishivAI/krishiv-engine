// SPDX-License-Identifier: Apache-2.0
//! A temporary table with a stored table's name: each name reads its own rows, with or without
//! the relation cache.

#![expect(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_session::Session;

fn keys(s: &Session, sql: &str) -> Vec<i32> {
    let batches = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    let mut keys: Vec<i32> = batches
        .iter()
        .flat_map(|b| {
            let column = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            column.values().to_vec()
        })
        .collect();
    keys.sort_unstable();
    keys
}

/// A session with a stored `t` holding 1 and a temporary `t` holding 7.
fn shadowed(dir: &std::path::Path) -> Session {
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .build()
        .unwrap();
    keys(&s, "CREATE TABLE t (k INT) USING parquet");
    keys(&s, "INSERT INTO t VALUES (1)");
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let seven = Arc::new(Int32Array::from(vec![7]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![seven]).unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    s
}

#[test]
fn one_query_reads_both_tables() {
    let dir = tempfile::tempdir().unwrap();
    let s = shadowed(dir.path());
    assert_eq!(keys(&s, "SELECT k FROM t"), [7]);
    assert_eq!(keys(&s, "SELECT k FROM default.t"), [1]);
    assert_eq!(
        keys(&s, "SELECT k FROM t UNION ALL SELECT k FROM default.t"),
        [1, 7]
    );
    assert_eq!(
        keys(&s, "SELECT k FROM default.t UNION ALL SELECT k FROM t"),
        [1, 7]
    );
}

#[test]
fn a_qualified_name_does_not_reach_the_temporary_table() {
    let dir = tempfile::tempdir().unwrap();
    let s = shadowed(dir.path());
    let marker = format!("`{}`.t", krishiv_plan::SHADOWING_TEMPORARY_NAMESPACE);
    for name in [
        "__krishiv_temporary.t",
        "spark_catalog.__krishiv_temporary.t",
        marker.as_str(),
        &format!("spark_catalog.{marker}"),
    ] {
        let read = block_on(async {
            s.sql(&format!("SELECT k FROM {name}"))
                .await?
                .collect()
                .await
        });
        let error = read.unwrap_err().to_string();
        assert!(error.contains("TABLE_OR_VIEW_NOT_FOUND"), "{name}: {error}");
    }
}

#[test]
fn a_cache_of_one_does_not_answer_the_other() {
    let dir = tempfile::tempdir().unwrap();
    let s = shadowed(dir.path());
    let frame = block_on(s.sql("SELECT k FROM t")).unwrap().cache();
    block_on(frame.collect()).unwrap();
    assert_eq!(keys(&s, "SELECT k FROM default.t"), [1]);
    assert_eq!(keys(&s, "SELECT k FROM t"), [7]);
}

#[test]
fn a_temporary_view_over_the_temporary_table_keeps_reading_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = shadowed(dir.path());
    keys(&s, "CREATE TEMPORARY VIEW v AS SELECT k FROM t");
    let frame = block_on(s.sql("SELECT k FROM t")).unwrap();
    block_on(frame.create_or_replace_temp_view("frame_view")).unwrap();
    assert_eq!(keys(&s, "SELECT k FROM v"), [7]);
    assert_eq!(keys(&s, "SELECT k FROM frame_view"), [7]);
    assert_eq!(keys(&s, "SELECT k FROM default.t"), [1]);
}
