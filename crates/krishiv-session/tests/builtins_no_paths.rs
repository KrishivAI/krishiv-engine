// SPDX-License-Identifier: Apache-2.0
//! A session that may write but is limited to built-in functions and to tables by name
//! (`Session::new_built_ins_only_no_paths_session_as_with_profile`), as the MCP write tool uses.
#![cfg(test)]

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{AllowAll, EngineRuntime, Principal, PrincipalKind, Session};

/// A server's session and the caller's, on one runtime with a warehouse of its own.
fn sessions() -> (Session, Session, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("wh");
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", warehouse.to_str().unwrap())
        .build()
        .unwrap();
    let base = Session::builder().runtime(rt).build().unwrap();
    let caller = limited(&base);
    (base, caller, dir)
}

fn limited(base: &Session) -> Session {
    base.new_built_ins_only_no_paths_session_as_with_profile(
        Principal::new("mia", PrincipalKind::User),
        Arc::new(AllowAll),
        base.spark_profile(),
    )
}

fn run(s: &Session, sql: &str) -> Result<usize, KrishivError> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
    })
}

#[test]
fn a_table_is_written_by_name() {
    let (_base, caller, _dir) = sessions();
    run(
        &caller,
        "CREATE TABLE t USING parquet AS SELECT id FROM range(3)",
    )
    .unwrap();
    run(&caller, "INSERT INTO t SELECT abs(9)").unwrap();
    assert_eq!(run(&caller, "SELECT * FROM t").unwrap(), 4);
}

#[test]
fn paths_and_user_functions_are_refused() {
    let (base, caller, dir) = sessions();
    run(
        &base,
        "CREATE TABLE t USING parquet AS SELECT id FROM range(3)",
    )
    .unwrap();
    run(
        &base,
        "CREATE FUNCTION f(x BIGINT) RETURNS BIGINT RETURN x + 1",
    )
    .unwrap();
    let out = dir.path().join("out");
    let path = out.display();
    for sql in [
        "INSERT INTO t SELECT f(id) FROM t".to_owned(),
        format!("INSERT INTO parquet.`{path}` SELECT 1"),
        format!("CREATE TABLE u USING parquet LOCATION '{path}' AS SELECT 1 AS a"),
        format!("CREATE TABLE u USING parquet OPTIONS (path '{path}') AS SELECT 1 AS a"),
        format!("INSERT INTO t SELECT * FROM parquet.`{path}`"),
    ] {
        run(&caller, &sql).expect_err(&sql);
    }
    assert!(!out.exists());
    assert_eq!(run(&caller, "SELECT * FROM t").unwrap(), 3);
}

#[test]
fn an_estimate_of_a_write_writes_nothing() {
    let (base, caller, _dir) = sessions();
    run(
        &base,
        "CREATE TABLE t USING parquet AS SELECT id FROM range(3)",
    )
    .unwrap();
    for sql in [
        "INSERT INTO t SELECT id FROM range(2)",
        "INSERT INTO t VALUES (7)",
        "CREATE TABLE u AS SELECT 1 AS a",
    ] {
        let estimate = block_on(caller.estimate_sql(sql)).unwrap();
        assert!(estimate.is_some_and(|e| !e.plan.is_empty()), "{sql}");
    }
    assert_eq!(run(&base, "SELECT * FROM t").unwrap(), 3);
    run(&base, "SELECT * FROM u").expect_err("no table");
}

#[test]
fn the_scan_of_a_create_table_as_select_is_estimated() {
    let (base, caller, _dir) = sessions();
    run(
        &base,
        "CREATE TABLE t USING parquet AS SELECT id FROM range(1000)",
    )
    .unwrap();
    let bytes = |sql: &str| {
        let estimate = block_on(caller.estimate_sql(sql)).unwrap();
        estimate.and_then(|e| e.scan_bytes)
    };
    let read = bytes("SELECT id FROM t");
    assert!(read.is_some_and(|b| b > 0), "{read:?}");
    assert_eq!(bytes("CREATE TABLE u AS SELECT id FROM t"), read);
    assert_eq!(bytes("INSERT INTO t SELECT id FROM t"), read);
}

#[test]
fn a_read_only_session_stays_one() {
    let (base, _caller, _dir) = sessions();
    run(
        &base,
        "CREATE TABLE t USING parquet AS SELECT id FROM range(3)",
    )
    .unwrap();
    let reader = base.new_read_only_session_as_with_profile(
        Principal::new("mia", PrincipalKind::User),
        Arc::new(AllowAll),
        base.spark_profile(),
    );
    run(&limited(&reader), "INSERT INTO t SELECT 1").expect_err("read-only");
}
