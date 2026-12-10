// SPDX-License-Identifier: Apache-2.0
//! A temporary view's table reads are bound when it is created: a name that was no temporary view
//! then never becomes one, and the current database is the one of the creation. The expected rows are
//! what Spark 4.2.0 answered (2026-12-05).

#![cfg(test)]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use tempfile::TempDir;

fn session() -> (Session, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .profile(SparkProfile::V4_2)
        .build()
        .unwrap();
    (s, dir)
}

fn rows(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut out = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| {
                    let text = arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap();
                    text.as_string::<i32>().value(row).to_owned()
                })
                .collect();
            out.push(cells.join(","));
        }
    }
    Ok(out)
}

fn ok(s: &Session, sql: &str) -> Vec<String> {
    rows(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

#[test]
fn a_temporary_view_created_later_does_not_take_over_a_table_the_view_reads() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE TABLE default.k USING parquet AS SELECT 'table' AS src",
    );
    ok(&s, "CREATE TEMPORARY VIEW a AS SELECT * FROM k");
    ok(
        &s,
        "CREATE TEMPORARY VIEW sub AS SELECT (SELECT max(src) FROM k) AS s, * \
         FROM (WITH k AS (SELECT 'cte' AS src) SELECT * FROM k)",
    );
    ok(&s, "CREATE TEMPORARY VIEW k AS SELECT 'temp' AS src");
    assert_eq!(ok(&s, "SELECT * FROM a"), ["table"]);
    assert_eq!(ok(&s, "SELECT * FROM session.a"), ["table"]);
    assert_eq!(ok(&s, "SELECT * FROM sub"), ["table,cte"]);
    assert_eq!(ok(&s, "SELECT * FROM k"), ["temp"]);
    ok(&s, "DROP VIEW k");
    ok(&s, "DROP TABLE default.k");
    ok(&s, "CREATE TEMPORARY VIEW k AS SELECT 'temp2' AS src");
    let error = rows(&s, "SELECT * FROM a").unwrap_err();
    assert!(
        error.to_string().contains("TABLE_OR_VIEW_NOT_FOUND"),
        "{error}"
    );
}

#[test]
fn a_temporary_view_name_the_view_read_is_looked_up_again_and_falls_back_to_a_table() {
    let (s, _dir) = session();
    ok(&s, "CREATE TEMPORARY VIEW i AS SELECT 1 AS v");
    ok(&s, "CREATE TEMPORARY VIEW o AS SELECT * FROM i");
    ok(&s, "CREATE OR REPLACE TEMPORARY VIEW i AS SELECT 2 AS v");
    assert_eq!(ok(&s, "SELECT * FROM o"), ["2"]);
    ok(&s, "DROP VIEW i");
    ok(&s, "CREATE TABLE default.i USING parquet AS SELECT 3 AS v");
    ok(&s, "CREATE DATABASE other");
    ok(&s, "CREATE TABLE other.i USING parquet AS SELECT 4 AS v");
    ok(&s, "USE other");
    assert_eq!(ok(&s, "SELECT * FROM o"), ["3"]);
}

#[test]
fn a_temporary_view_keeps_reading_the_database_it_was_created_in() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE TABLE default.n USING parquet AS SELECT 'default' AS src",
    );
    ok(&s, "CREATE TEMPORARY VIEW nv AS SELECT * FROM n");
    ok(&s, "CREATE GLOBAL TEMPORARY VIEW gv AS SELECT * FROM n");
    ok(&s, "CREATE DATABASE other");
    ok(&s, "USE other");
    assert_eq!(ok(&s, "SELECT * FROM nv"), ["default"]);
    assert_eq!(ok(&s, "SELECT * FROM global_temp.gv"), ["default"]);
    ok(
        &s,
        "CREATE TABLE other.n USING parquet AS SELECT 'other' AS src",
    );
    assert_eq!(ok(&s, "SELECT * FROM nv"), ["default"]);
}

#[test]
fn a_dataframe_view_binds_its_table_reads_too() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE TABLE default.k USING parquet AS SELECT 'table' AS src",
    );
    for (view, frame) in [("dfv", "SELECT * FROM k"), ("dft", "TABLE k")] {
        block_on(async { s.sql(frame).await?.create_or_replace_temp_view(view).await }).unwrap();
    }
    ok(&s, "CREATE DATABASE other");
    ok(&s, "CREATE TEMPORARY VIEW k AS SELECT 'temp' AS src");
    assert_eq!(ok(&s, "SELECT * FROM dfv"), ["table"]);
    assert_eq!(ok(&s, "SELECT * FROM dft"), ["table"]);
    ok(&s, "DROP VIEW k");
    ok(&s, "USE other");
    assert_eq!(ok(&s, "SELECT * FROM dfv"), ["table"]);
}

#[test]
fn a_table_read_bound_by_a_view_is_no_recursive_reference_to_a_later_temporary_view() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE TABLE default.k USING parquet AS SELECT 'table' AS src",
    );
    ok(&s, "CREATE TEMPORARY VIEW a AS SELECT * FROM k");
    ok(&s, "CREATE TEMPORARY VIEW k AS SELECT 'temp' AS src");
    ok(&s, "CREATE OR REPLACE TEMPORARY VIEW k AS SELECT * FROM a");
    assert_eq!(ok(&s, "SELECT * FROM k"), ["table"]);
    // A temporary view the text did read still closes a cycle.
    ok(&s, "CREATE TEMPORARY VIEW b AS SELECT * FROM k");
    let error = rows(&s, "CREATE OR REPLACE TEMPORARY VIEW k AS SELECT * FROM b").unwrap_err();
    assert!(error.to_string().contains("RECURSIVE_VIEW"), "{error}");
}

#[test]
fn a_temporary_function_created_later_does_not_take_over_a_call_of_the_view() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE FUNCTION default.f() RETURNS STRING RETURN 'perm'",
    );
    ok(
        &s,
        "CREATE TEMPORARY VIEW qv AS SELECT f() AS v, upper('a') AS u",
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION f() RETURNS STRING RETURN 'temp'",
    );
    assert_eq!(ok(&s, "SELECT * FROM qv"), ["perm,A"]);
    ok(&s, "CREATE TEMPORARY VIEW qv2 AS SELECT f() AS v");
    ok(
        &s,
        "CREATE OR REPLACE TEMPORARY FUNCTION f() RETURNS STRING RETURN 'temp2'",
    );
    assert_eq!(ok(&s, "SELECT * FROM qv2"), ["temp2"]);
    ok(&s, "DROP TEMPORARY FUNCTION f");
    assert_eq!(ok(&s, "SELECT * FROM qv2"), ["perm"]);
}

#[test]
fn a_temporary_function_the_view_called_falls_back_in_the_creation_database() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE FUNCTION default.g() RETURNS STRING RETURN 'default'",
    );
    ok(&s, "CREATE DATABASE other");
    ok(
        &s,
        "CREATE FUNCTION other.g() RETURNS STRING RETURN 'other'",
    );
    ok(&s, "CREATE TEMPORARY VIEW plain AS SELECT g() AS v");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION g() RETURNS STRING RETURN 'temp'",
    );
    ok(&s, "CREATE TEMPORARY VIEW over_temp AS SELECT g() AS v");
    ok(&s, "USE other");
    assert_eq!(ok(&s, "SELECT * FROM plain"), ["default"]);
    assert_eq!(ok(&s, "SELECT * FROM over_temp"), ["temp"]);
    ok(&s, "DROP TEMPORARY FUNCTION g");
    assert_eq!(ok(&s, "SELECT * FROM over_temp"), ["default"]);
}

#[test]
fn a_temporary_table_function_created_later_does_not_take_over_a_call_of_the_view() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE FUNCTION default.tf() RETURNS TABLE(v STRING) RETURN SELECT 'perm'",
    );
    ok(&s, "CREATE TEMPORARY VIEW tv AS SELECT * FROM tf()");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tf() RETURNS TABLE(v STRING) RETURN SELECT 'temp'",
    );
    assert_eq!(ok(&s, "SELECT * FROM tv"), ["perm"]);
    assert_eq!(ok(&s, "SELECT * FROM tf()"), ["temp"]);
}

#[test]
fn a_data_frame_view_keeps_the_function_it_found() {
    let (s, _dir) = session();
    ok(
        &s,
        "CREATE FUNCTION default.g() RETURNS STRING RETURN 'default'",
    );
    let view = |name: &str| {
        block_on(async {
            s.sql("SELECT g() AS v")
                .await
                .unwrap()
                .create_or_replace_temp_view(name)
                .await
                .unwrap();
        });
    };
    view("dfplain");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION g() RETURNS STRING RETURN 'temp'",
    );
    assert_eq!(ok(&s, "SELECT * FROM dfplain"), ["default"]);
    view("dftemp");
    ok(&s, "DROP TEMPORARY FUNCTION g");
    assert_eq!(ok(&s, "SELECT * FROM dfplain"), ["default"]);
    assert_eq!(ok(&s, "SELECT * FROM dftemp"), ["temp"]);
}
