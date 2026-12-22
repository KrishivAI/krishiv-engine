// SPDX-License-Identifier: Apache-2.0
//! A view-level `COMMENT` on a temporary view, and how `INVALID_TEMP_OBJ_REFERENCE` names the
//! temporary object. The expected outcomes are what Spark 4.2.0 answered (2026-12-05).

#![cfg(test)]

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

fn run(s: &Session, sql: &str) -> Result<usize, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

fn ok(s: &Session, sql: &str) -> usize {
    run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

#[test]
fn a_view_comment_is_accepted_on_a_temporary_view_under_any_name() {
    let (s, _dir) = session();
    for sql in [
        "CREATE TEMPORARY VIEW q COMMENT 'the view' AS SELECT 9 AS a",
        "CREATE TEMPORARY VIEW session.q2 COMMENT 'c' AS SELECT 1 AS a",
        "CREATE OR REPLACE TEMPORARY VIEW system.session.q2 (b COMMENT 'col') COMMENT 'c' AS SELECT 2",
        "CREATE OR REPLACE TEMPORARY VIEW `q` COMMENT 'v' AS SELECT 3 AS z",
        "CREATE GLOBAL TEMPORARY VIEW gq COMMENT 'g' AS SELECT 1 AS a",
        "CREATE TEMPORARY VIEW qc DEFAULT COLLATION UTF8_BINARY COMMENT 'c' AS SELECT 'a' AS a",
    ] {
        ok(&s, sql);
    }
    assert_eq!(ok(&s, "SELECT z FROM q WHERE z = 3"), 1);
    assert_eq!(ok(&s, "SELECT b FROM q2 WHERE b = 2"), 1);
    assert_eq!(ok(&s, "SELECT * FROM qc WHERE a = 'a'"), 1);
    for (sql, class) in [
        (
            "CREATE TEMPORARY VIEW q COMMENT 'v' AS SELECT 2",
            "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS",
        ),
        (
            "CREATE TEMPORARY VIEW t1 COMMENT 'c' TBLPROPERTIES ('a'='b') AS SELECT 1",
            "_LEGACY_ERROR_TEMP_0035",
        ),
        (
            "CREATE TEMPORARY VIEW t2 COMMENT 'a' COMMENT 'b' AS SELECT 1",
            "DUPLICATE_CLAUSES",
        ),
        (
            "CREATE TEMPORARY VIEW IF NOT EXISTS t3 COMMENT 'a' AS SELECT 1",
            "_LEGACY_ERROR_TEMP_0053",
        ),
        (
            "CREATE TEMPORARY VIEW t4 COMMENT 'a' WITH SCHEMA BINDING AS SELECT 1",
            "UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE",
        ),
        (
            "CREATE TEMPORARY VIEW t5 COMMENT 'a' PARTITIONED ON (a) AS SELECT 1 AS a",
            "INVALID_STATEMENT_OR_CLAUSE",
        ),
    ] {
        assert_eq!(
            run(&s, sql).expect_err(sql).error_class().name(),
            class,
            "{sql}"
        );
    }
}

/// The temporary object a refusal of `sql` names.
fn named(s: &Session, sql: &str) -> String {
    let e = run(s, sql).expect_err(sql);
    assert_eq!(
        e.error_class().name(),
        "INVALID_TEMP_OBJ_REFERENCE",
        "{sql}: {e}"
    );
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == "tempObjName")
        .map(|(_, v)| v.clone())
        .unwrap()
}

#[test]
fn a_view_names_a_temporary_view_as_registered_and_a_function_as_written() {
    let (s, _dir) = session();
    ok(&s, "CREATE TEMPORARY VIEW MyView AS SELECT 1 AS x");
    ok(&s, "CREATE GLOBAL TEMPORARY VIEW MyG AS SELECT 1 AS x");
    ok(&s, "CREATE VIEW default.av AS SELECT 1 AS x");
    for (read, in_view, in_function) in [
        ("myview", "`MyView`", "`myview`"),
        ("`MYVIEW`", "`MyView`", "`MYVIEW`"),
        ("SESSION.MYVIEW", "`MyView`", "`SESSION`.`MYVIEW`"),
        (
            "System.Session.myView",
            "`MyView`",
            "`System`.`Session`.`myView`",
        ),
        (
            "GLOBAL_TEMP.MYG",
            "`global_temp`.`MyG`",
            "`GLOBAL_TEMP`.`MYG`",
        ),
    ] {
        let view = format!("CREATE VIEW default.pv AS SELECT * FROM {read}");
        assert_eq!(named(&s, &view), in_view, "{view}");
        let alter = format!("ALTER VIEW default.av AS SELECT * FROM {read}");
        assert_eq!(named(&s, &alter), in_view, "{alter}");
        let function =
            format!("CREATE FUNCTION default.pf() RETURNS INT RETURN (SELECT max(x) FROM {read})");
        assert_eq!(named(&s, &function), in_function, "{function}");
    }
}

#[test]
fn a_temporary_function_is_named_as_the_call_wrote_it() {
    let (s, _dir) = session();
    ok(&s, "CREATE TEMPORARY FUNCTION MyFn() RETURNS INT RETURN 1");
    for sql in [
        "CREATE VIEW default.pv AS SELECT MYFN()",
        "CREATE VIEW default.pv AS SELECT session.MYFN()",
        "CREATE FUNCTION default.pf() RETURNS INT RETURN MYFN()",
    ] {
        assert_eq!(named(&s, sql), "`MYFN`", "{sql}");
    }
    let session_call = "CREATE FUNCTION default.pf() RETURNS INT RETURN Session.MyFn()";
    let three = "CREATE FUNCTION default.pf() RETURNS INT RETURN system.session.MyFn()";
    let refused = |sql: &str| {
        let e = run(&s, sql).expect_err(sql);
        let params = e.message_parameters().iter().map(|(_, v)| v.clone());
        (
            e.error_class().name().to_owned(),
            params.collect::<Vec<_>>(),
        )
    };
    assert_eq!(
        refused(session_call),
        (
            "SCHEMA_NOT_FOUND".to_owned(),
            vec!["`spark_catalog`.`session`".to_owned()]
        )
    );
    assert_eq!(refused(three).0, "IDENTIFIER_TOO_MANY_NAME_PARTS");
    ok(&s, "CREATE SCHEMA session");
    assert_eq!(refused(session_call).0, "ROUTINE_NOT_FOUND");
}
