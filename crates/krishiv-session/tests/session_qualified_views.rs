// SPDX-License-Identifier: Apache-2.0
//! Queries that name a temporary view `session.view` or `system.session.view`. The expected
//! outcomes are what `spark-sql` 4.3.0 answered (2026-12-03 and 12-04; 4.1 refuses the qualifier),
//! except `KRISHIV_RESERVED_NAME` for a drop of or write to a name of the `system` catalog that is
//! no temporary view, which is Krishiv's own.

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

/// The first column of the result, as text.
fn first_text(s: &Session, sql: &str) -> Vec<String> {
    let batches = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let column = arrow_cast::cast(&b.columns()[0], &arrow_schema::DataType::Utf8).unwrap();
            let column = column.as_string::<i32>().clone();
            (0..b.num_rows()).map(move |i| column.value(i).to_owned())
        })
        .collect()
}

fn class(s: &Session, sql: &str) -> String {
    rows(s, sql).expect_err(sql).error_class().name().to_owned()
}

/// `RECURSIVE_VIEW`'s parameters for the view `v` and the cycle `path`.
fn cycle(path: &str) -> [(&'static str, String); 2] {
    [
        ("viewIdent", "`v`".to_owned()),
        ("newPath", path.to_owned()),
    ]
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

#[test]
fn an_insert_into_a_session_qualified_temporary_view_is_refused() {
    let (s, _dir) = session(SparkProfile::V4_3);
    database_session(&s);
    // With no temporary view the name is the database table.
    rows(&s, "INSERT INTO session.t VALUES (2)").unwrap();
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
    for sql in [
        "INSERT INTO session.t VALUES (3)",
        "INSERT OVERWRITE session.t VALUES (3)",
        "INSERT INTO system.session.t VALUES (3)",
        "INSERT INTO t VALUES (3)",
    ] {
        assert_eq!(
            class(&s, sql),
            "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
            "{sql}"
        );
    }
    let frame = block_on(s.sql("SELECT 3 AS x")).unwrap();
    let e = block_on(frame.write().insert_into("session.t")).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE"
    );
    rows(&s, "INSERT INTO spark_catalog.session.t VALUES (7)").unwrap();
    assert_eq!(
        rows(&s, "SELECT x FROM spark_catalog.session.t ORDER BY x").unwrap(),
        [1, 2, 7]
    );
}

#[test]
fn describe_and_show_columns_take_the_session_qualified_temporary_view() {
    let (s, _dir) = session(SparkProfile::V4_2);
    database_session(&s);
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS a").unwrap();
    for (sql, column) in [
        ("DESCRIBE TABLE session.t", "a"),
        ("DESCRIBE TABLE system.session.t", "a"),
        ("DESCRIBE TABLE spark_catalog.session.t", "x"),
        ("SHOW COLUMNS IN session.t", "a"),
        ("SHOW COLUMNS IN system.session.t", "a"),
        ("SHOW COLUMNS IN t IN session", "a"),
        ("SHOW COLUMNS IN spark_catalog.session.t", "x"),
    ] {
        assert_eq!(first_text(&s, sql), [column], "{sql}");
    }
}

#[test]
fn only_insert_and_drop_pass_the_system_guard_for_a_temporary_view() {
    let (s, _dir) = session(SparkProfile::V4_3);
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
    assert_eq!(
        class(&s, "TRUNCATE TABLE system.session.t"),
        "KRISHIV_RESERVED_NAME"
    );
    assert_eq!(
        class(&s, "INSERT INTO system.session.t VALUES (3)"),
        "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE"
    );
}

#[test]
fn a_view_never_reads_itself_through_the_session_qualifier() {
    for profile in [SparkProfile::V4_2, SparkProfile::V4_3] {
        let (s, _dir) = session(profile);
        rows(&s, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
        for (sql, path) in [
            (
                "CREATE OR REPLACE TEMPORARY VIEW v AS SELECT * FROM session.v",
                "`v` -> `v`",
            ),
            (
                "CREATE OR REPLACE TEMPORARY VIEW v AS \
                 WITH v AS (SELECT 2 AS a) SELECT * FROM system.session.v",
                "`v` -> `v`",
            ),
        ] {
            let e = rows(&s, sql).expect_err(sql);
            assert_eq!(e.error_class().name(), "RECURSIVE_VIEW", "{sql}");
            assert_eq!(e.message_parameters(), cycle(path), "{sql}");
        }
        rows(&s, "CREATE TEMPORARY VIEW w AS SELECT * FROM session.v").unwrap();
        let e = rows(&s, "CREATE OR REPLACE TEMPORARY VIEW v AS SELECT * FROM w").unwrap_err();
        assert_eq!(e.error_class().name(), "RECURSIVE_VIEW");
        assert_eq!(e.message_parameters(), cycle("`v` -> `w` -> `v`"));
        assert_eq!(rows(&s, "SELECT * FROM v").unwrap(), [1]);
    }
}

#[test]
fn a_temporary_functions_body_reads_the_session_qualified_temporary_view() {
    let (s, _dir) = session(SparkProfile::V4_3);
    database_session(&s);
    // Created before the view exists, and after: the call reads the view that is there.
    rows(
        &s,
        "CREATE TEMPORARY FUNCTION early() RETURNS INT RETURN (SELECT max(x) FROM session.t)",
    )
    .unwrap();
    assert_eq!(rows(&s, "SELECT early()").unwrap(), [1]);
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
    rows(
        &s,
        "CREATE TEMPORARY FUNCTION f() RETURNS TABLE(x INT) RETURN SELECT * FROM session.t",
    )
    .unwrap();
    rows(
        &s,
        "CREATE TEMPORARY FUNCTION g() RETURNS INT RETURN (SELECT max(x) FROM system.session.t)",
    )
    .unwrap();
    for sql in ["SELECT * FROM f()", "SELECT g()", "SELECT early()"] {
        assert_eq!(rows(&s, sql).unwrap(), [99], "{sql}");
    }
}

#[test]
fn time_travel_on_a_session_qualified_temporary_relation_is_refused() {
    let (s, dir) = session(SparkProfile::V4_3);
    let file = dir.path().join("d.csv");
    std::fs::write(&file, "5\n").unwrap();
    rows(&s, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
    rows(
        &s,
        &format!(
            "CREATE TEMPORARY VIEW d (x INT) USING csv OPTIONS (path '{}')",
            file.display()
        ),
    )
    .unwrap();
    for (sql, relation) in [
        ("SELECT * FROM session.v VERSION AS OF 1", "`v`"),
        (
            "WITH v AS (SELECT 2 AS a) SELECT * FROM session.v VERSION AS OF 1",
            "`v`",
        ),
        ("SELECT * FROM session.d VERSION AS OF 1", "`d`"),
        (
            "WITH d AS (SELECT 2 AS x) SELECT * FROM system.session.d VERSION AS OF 1",
            "`d`",
        ),
    ] {
        let e = rows(&s, sql).expect_err(sql);
        assert_eq!(
            e.error_class().name(),
            "UNSUPPORTED_FEATURE.TIME_TRAVEL",
            "{sql}"
        );
        assert_eq!(
            e.message_parameters(),
            [("relationId", relation.to_owned())],
            "{sql}"
        );
    }
}

#[test]
fn drop_takes_the_session_qualified_temporary_view_before_the_table() {
    let (s, _dir) = session(SparkProfile::V4_3);
    database_session(&s);
    for drop in [
        "DROP TABLE session.t",
        "DROP VIEW session.t",
        "DROP VIEW system.session.t",
    ] {
        rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
        rows(&s, drop).unwrap();
        assert_eq!(
            class(&s, "SELECT * FROM t"),
            "TABLE_OR_VIEW_NOT_FOUND",
            "{drop}"
        );
        assert_eq!(rows(&s, "SELECT * FROM session.t").unwrap(), [1], "{drop}");
    }
    assert_eq!(
        class(&s, "DROP VIEW session.t"),
        "WRONG_COMMAND_FOR_OBJECT_TYPE"
    );
    // With no temporary view the name is one of the reserved `system` catalog.
    assert_eq!(
        class(&s, "DROP TABLE system.session.t"),
        "KRISHIV_RESERVED_NAME"
    );
    rows(&s, "CREATE TEMPORARY VIEW u AS SELECT 5 AS x").unwrap();
    rows(&s, "DROP TABLE system.session.u").unwrap();
    assert_eq!(class(&s, "SELECT * FROM u"), "TABLE_OR_VIEW_NOT_FOUND");
}

#[test]
fn a_temporary_view_is_created_under_a_session_qualified_name() {
    let (s, _dir) = session(SparkProfile::V4_3);
    rows(&s, "CREATE TEMPORARY VIEW session.v AS SELECT 1 AS a").unwrap();
    rows(
        &s,
        "CREATE TEMPORARY VIEW system.session.w AS SELECT 2 AS a",
    )
    .unwrap();
    rows(
        &s,
        "CREATE OR REPLACE TEMPORARY VIEW Session.v AS SELECT 3 AS a",
    )
    .unwrap();
    assert_eq!(rows(&s, "SELECT * FROM v").unwrap(), [3]);
    assert_eq!(rows(&s, "SELECT * FROM w").unwrap(), [2]);
    // Quoted, and written as `IDENTIFIER(..)`.
    for (sql, view, expected) in [
        (
            "CREATE TEMPORARY VIEW `session`.q1 AS SELECT 4 AS a",
            "q1",
            4,
        ),
        (
            "CREATE TEMPORARY VIEW system.`session`.q2 AS SELECT 5 AS a",
            "q2",
            5,
        ),
        (
            "CREATE TEMPORARY VIEW IDENTIFIER('session.q3') AS SELECT 6 AS a",
            "q3",
            6,
        ),
        (
            "CREATE OR REPLACE TEMPORARY VIEW `session`.q1 (b) AS SELECT 7 AS a",
            "q1",
            7,
        ),
    ] {
        rows(&s, sql).expect(sql);
        assert_eq!(
            rows(&s, &format!("SELECT * FROM {view}")).unwrap(),
            [expected],
            "{sql}"
        );
    }
    for sql in [
        "CREATE TEMPORARY VIEW spark_catalog.session.z AS SELECT 1 AS a",
        "CREATE TEMPORARY VIEW default.z AS SELECT 1 AS a",
        "CREATE TEMPORARY VIEW system.z AS SELECT 1 AS a",
    ] {
        assert_eq!(class(&s, sql), "INVALID_TEMP_OBJ_QUALIFIER", "{sql}");
    }
    let (old, _dir) = session(SparkProfile::V4_1);
    for (name, class_name) in [
        ("session.v", "TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS"),
        ("default.v", "TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS"),
        ("system.session.v", "IDENTIFIER_TOO_MANY_NAME_PARTS"),
    ] {
        let sql = format!("CREATE TEMPORARY VIEW {name} AS SELECT 1 AS a");
        assert_eq!(class(&old, &sql), class_name, "{sql}");
    }
}

#[test]
fn a_datasource_temporary_view_is_created_under_a_session_qualified_name() {
    let (s, dir) = session(SparkProfile::V4_3);
    let file = dir.path().join("one.csv");
    std::fs::write(&file, "7\n").unwrap();
    let path = file.to_str().unwrap();
    rows(
        &s,
        &format!("CREATE TEMPORARY VIEW session.v (id INT) USING csv OPTIONS (path '{path}')"),
    )
    .unwrap();
    assert_eq!(rows(&s, "SELECT * FROM v").unwrap(), [7]);
    assert_eq!(rows(&s, "SELECT * FROM session.v").unwrap(), [7]);
}

#[test]
fn a_global_temporary_view_is_created_under_a_session_qualified_name() {
    let (s, _dir) = session(SparkProfile::V4_2);
    rows(
        &s,
        "CREATE GLOBAL TEMPORARY VIEW session.g AS SELECT 1 AS a",
    )
    .unwrap();
    rows(
        &s,
        "CREATE GLOBAL TEMPORARY VIEW system.session.h AS SELECT 2 AS a",
    )
    .unwrap();
    assert_eq!(rows(&s, "SELECT * FROM global_temp.g").unwrap(), [1]);
    assert_eq!(rows(&s, "SELECT * FROM global_temp.h").unwrap(), [2]);
    // No session temporary view of the name is made.
    assert_eq!(class(&s, "SELECT * FROM g"), "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(
        class(
            &s,
            "CREATE GLOBAL TEMPORARY VIEW global_temp.i AS SELECT 3 AS a"
        ),
        "INVALID_TEMP_OBJ_QUALIFIER"
    );
}

#[test]
fn before_4_2_a_datasource_temporary_view_takes_no_database() {
    let (s, _dir) = session(SparkProfile::V4_1);
    for sql in [
        "CREATE TEMPORARY VIEW session.v (id INT) USING csv OPTIONS (path '/none')",
        "CREATE TEMPORARY VIEW default.v (id INT) USING csv OPTIONS (path '/none')",
        "CREATE OR REPLACE TEMPORARY VIEW session.v USING csv OPTIONS (path '/none')",
    ] {
        assert_eq!(class(&s, sql), "_LEGACY_ERROR_TEMP_1292", "{sql}");
    }
}

#[test]
fn a_with_of_the_same_name_does_not_capture_a_temporary_table() {
    for profile in [SparkProfile::V4_2, SparkProfile::V4_3] {
        let (s, dir) = session(profile);
        database_session(&s);
        let file = dir.path().join("t.csv");
        std::fs::write(&file, "5\n").unwrap();
        rows(
            &s,
            &format!(
                "CREATE TEMPORARY VIEW t (x INT) USING csv OPTIONS (path '{}')",
                file.display()
            ),
        )
        .unwrap();
        let batch = block_on(async { s.sql("SELECT 6 AS x").await?.collect().await })
            .unwrap()
            .remove(0);
        s.register_batches("m", batch.schema(), vec![batch])
            .unwrap();
        for (sql, expected) in [
            ("WITH t AS (SELECT 100 AS x) SELECT * FROM session.t", [5]),
            (
                "WITH t AS (SELECT 100 AS x) SELECT t.x FROM system.session.t",
                [5],
            ),
            ("WITH m AS (SELECT 100 AS x) SELECT m.x FROM session.m", [6]),
            ("WITH t AS (SELECT 100 AS x) SELECT * FROM t", [100]),
        ] {
            assert_eq!(rows(&s, sql).unwrap(), expected, "{sql}");
        }
        assert_eq!(
            rows(
                &s,
                "WITH t AS (SELECT 100 AS x) SELECT a.x + b.x FROM session.t a, t b"
            )
            .unwrap(),
            [105]
        );
    }
}

#[test]
fn the_part_that_marks_a_temporary_table_cannot_be_written() {
    let (s, _dir) = session(SparkProfile::V4_3);
    let batch = block_on(async { s.sql("SELECT 6 AS x").await?.collect().await })
        .unwrap()
        .remove(0);
    s.register_batches("m", batch.schema(), vec![batch])
        .unwrap();
    let sql = format!("SELECT * FROM `{}`.m", krishiv_plan::TEMPORARY_TABLE_PART);
    assert_eq!(class(&s, &sql), "TABLE_OR_VIEW_NOT_FOUND");
}

#[test]
fn a_reserved_name_is_a_missing_table_behind_the_session_qualifier() {
    let (s, _dir) = session(SparkProfile::V4_3);
    rows(&s, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 5 AS a").unwrap();
    for qualifier in ["session", "system.session"] {
        // The catalog key of the global view, which a user may not spell.
        let sql = format!("SELECT * FROM {qualifier}.`\u{1}global_temp\u{1}g`");
        assert_eq!(class(&s, &sql), "TABLE_OR_VIEW_NOT_FOUND", "{qualifier}");
    }
    // A command takes such a name for no temporary view either: nothing is dropped.
    let pin = "__krishiv_snapshot_1";
    for name in ["\u{1}global_temp\u{1}g", pin] {
        for if_exists in ["", "IF EXISTS "] {
            let sql = format!("DROP VIEW {if_exists}session.`{name}`");
            if if_exists.is_empty() {
                assert_eq!(class(&s, &sql), "TABLE_OR_VIEW_NOT_FOUND", "{sql}");
            } else {
                rows(&s, &sql).unwrap();
            }
            let sql = format!("DROP VIEW {if_exists}system.session.`{name}`");
            assert_eq!(class(&s, &sql), "KRISHIV_RESERVED_NAME", "{sql}");
        }
    }
    assert_eq!(rows(&s, "SELECT * FROM global_temp.g").unwrap(), [5]);
}

#[test]
fn a_temporary_functions_body_may_not_time_travel_on_the_temporary_view() {
    let (s, _dir) = session(SparkProfile::V4_3);
    database_session(&s);
    rows(&s, "CREATE TEMPORARY VIEW t AS SELECT 99 AS x").unwrap();
    let made = rows(
        &s,
        "CREATE TEMPORARY FUNCTION h() RETURNS INT \
         RETURN (SELECT max(x) FROM session.t VERSION AS OF 0)",
    );
    let e = made.and_then(|_| rows(&s, "SELECT h()")).unwrap_err();
    assert_eq!(e.error_class().name(), "UNSUPPORTED_FEATURE.TIME_TRAVEL");
    // The temporary view's refusal, not the database table's.
    assert_eq!(e.message_parameters(), [("relationId", "`t`".to_owned())]);
}

/// Spark 4.2.0: the full view statement (a view-level `COMMENT`, a qualified name) keeps its
/// `DEFAULT COLLATION`.
#[test]
fn the_full_form_of_a_temporary_view_keeps_its_default_collation() {
    let (s, _dir) = session(SparkProfile::V4_2);
    for (name, clause) in [
        ("v", "DEFAULT COLLATION UTF8_LCASE COMMENT 'c'"),
        ("system.session.q", "DEFAULT COLLATION UTF8_LCASE"),
    ] {
        let create = format!("CREATE TEMPORARY VIEW {name} {clause} AS SELECT 'A' = 'a' AS eq");
        block_on(s.sql(&create)).unwrap();
        assert_eq!(
            first_text(&s, &format!("SELECT * FROM {name}")),
            ["true"],
            "{name}"
        );
    }
    let bad = "CREATE TEMPORARY VIEW w DEFAULT COLLATION nope COMMENT 'c' AS SELECT 1";
    assert_eq!(class(&s, bad), "COLLATION_INVALID_NAME");
}
