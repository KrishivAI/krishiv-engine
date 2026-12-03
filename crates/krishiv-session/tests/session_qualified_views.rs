// SPDX-License-Identifier: Apache-2.0
//! Queries that name a temporary view `session.view` or `system.session.view`. Every expected
//! outcome is what `spark-sql` 4.3.0 answered (2026-12-03; 4.1 refuses the qualifier).

#![cfg(test)]

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use tempfile::TempDir;

fn session(profile: SparkProfile) -> (Session, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .profile(profile)
        .build()
        .unwrap();
    (s, dir)
}

fn rows(s: &Session, sql: &str) -> Result<Vec<i32>, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    Ok(batches
        .iter()
        .flat_map(|b| b.columns()[0].as_primitive::<Int32Type>().values().to_vec())
        .collect())
}

fn class(s: &Session, sql: &str) -> String {
    rows(s, sql).expect_err(sql).error_class().name().to_owned()
}

/// A database `session` with a table `t` holding 1.
fn database_session(s: &Session) {
    rows(s, "CREATE SCHEMA session").unwrap();
    rows(s, "CREATE TABLE session.t USING parquet AS SELECT 1 AS x").unwrap();
}

#[test]
fn a_session_qualified_name_reads_the_temporary_view() {
    for profile in [SparkProfile::V4_2, SparkProfile::V4_3] {
        let (s, _dir) = session(profile);
        rows(&s, "CREATE TEMPORARY VIEW vv AS SELECT 7 AS c").unwrap();
        for sql in [
            "SELECT * FROM session.vv",
            "SELECT * FROM SYSTEM.Session.VV",
            "SELECT vv.c FROM system.session.vv",
            "SELECT (SELECT c FROM session.vv)",
        ] {
            assert_eq!(rows(&s, sql).unwrap(), [7], "{sql}");
        }
    }
}

#[test]
fn the_temporary_view_comes_before_a_database_named_session() {
    let (s, _dir) = session(SparkProfile::V4_3);
    database_session(&s);
    assert_eq!(rows(&s, "SELECT * FROM session.t").unwrap(), [1]);
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
    assert_eq!(rows(&s, "SELECT * FROM session.t").unwrap(), [99]);
    assert_eq!(
        rows(&s, "SELECT * FROM spark_catalog.session.t").unwrap(),
        [1]
    );
    // A `WITH` name does not shadow the qualified name.
    assert_eq!(
        rows(&s, "WITH t AS (SELECT 5 AS x) SELECT * FROM session.t").unwrap(),
        [99]
    );
}

#[test]
fn a_stored_view_never_reads_the_readers_temporary_view() {
    let (s, _dir) = session(SparkProfile::V4_3);
    database_session(&s);
    rows(&s, "CREATE VIEW default.pv AS SELECT * FROM session.t").unwrap();
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
    assert_eq!(rows(&s, "SELECT * FROM default.pv").unwrap(), [1]);
    for sql in [
        "CREATE VIEW default.pv2 AS SELECT * FROM session.t",
        "CREATE VIEW default.pv3 AS SELECT * FROM system.session.t",
        "ALTER VIEW default.pv AS SELECT * FROM session.t",
        "CREATE FUNCTION default.f() RETURNS TABLE(x INT) RETURN SELECT * FROM session.t",
    ] {
        assert_eq!(class(&s, sql), "INVALID_TEMP_OBJ_REFERENCE", "{sql}");
    }
}

#[test]
fn before_4_2_session_is_only_a_database_name() {
    let (s, _dir) = session(SparkProfile::V4_1);
    database_session(&s);
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
    rows(&s, "CREATE VIEW default.pv AS SELECT * FROM session.t").unwrap();
    assert_eq!(rows(&s, "SELECT * FROM default.pv").unwrap(), [1]);
    rows(&s, "CREATE TEMPORARY VIEW vv AS SELECT 7 AS c").unwrap();
    assert_eq!(
        class(&s, "SELECT * FROM session.vv"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
}
