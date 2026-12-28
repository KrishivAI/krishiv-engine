// SPDX-License-Identifier: Apache-2.0
//! The function commands over built-in, temporary and session-qualified functions, and `CACHE` /
//! `REFRESH` of a temporary view named with the `session` qualifier. Every expected outcome is what
//! `spark-sql` 4.1.4, 4.2.0 and 4.3.0 answered for the statement (2026-12-01; 3.5.9 agrees with
//! 4.1.4 on the ones it parses).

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

fn run(s: &Session, sql: &str) -> Result<Vec<i32>, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut row = Vec::new();
    if sql.starts_with("SELECT") {
        for batch in &batches {
            for column in batch.columns() {
                row.extend(column.as_primitive::<Int32Type>().values().iter().copied());
            }
        }
    }
    Ok(row)
}

/// Runs the statements in order. `""` expects success, anything else the error class.
fn check(s: &Session, cases: &[(&str, &str)]) {
    for (sql, expected) in cases {
        let got = match run(s, sql) {
            Ok(_) => String::new(),
            Err(e) => e.error_class().name().to_owned(),
        };
        assert_eq!(&got, expected, "{sql}");
    }
}

fn parameter(s: &Session, sql: &str, name: &str) -> String {
    let e = run(s, sql).expect_err(sql);
    let value = e
        .message_parameters()
        .iter()
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v.clone());
    value.unwrap_or_else(|| panic!("{sql}: no parameter {name} in {e}"))
}

const NEW: [SparkProfile; 2] = [SparkProfile::V4_2, SparkProfile::V4_3];
const OLD: [SparkProfile; 3] = [SparkProfile::V3_5, SparkProfile::V4_0, SparkProfile::V4_1];

#[test]
fn a_temporary_function_takes_the_session_qualifier_from_4_2() {
    for profile in NEW {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[(
                "CREATE TEMPORARY FUNCTION session.h() RETURNS INT RETURN 1",
                "",
            )],
        );
        assert_eq!(run(&s, "SELECT h()").unwrap(), [1]);
        check(
            &s,
            &[(
                "CREATE OR REPLACE TEMPORARY FUNCTION SYSTEM.Session.h() RETURNS INT RETURN 2",
                "",
            )],
        );
        assert_eq!(
            run(&s, "SELECT session.h(), system.session.h()").unwrap(),
            [2, 2]
        );
        check(
            &s,
            &[
                ("DROP TEMPORARY FUNCTION SYSTEM.Session.H", ""),
                ("SELECT h()", "UNRESOLVED_ROUTINE"),
                ("DROP TEMPORARY FUNCTION IF EXISTS session.h", ""),
                ("DROP TEMPORARY FUNCTION session.h", "ROUTINE_NOT_FOUND"),
                (
                    "CREATE TEMPORARY FUNCTION builtin.h() RETURNS INT RETURN 1",
                    "INVALID_TEMP_OBJ_QUALIFIER",
                ),
                (
                    "CREATE TEMPORARY FUNCTION IF NOT EXISTS a.f() RETURNS INT RETURN 1",
                    "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS",
                ),
                (
                    "CREATE TEMPORARY FUNCTION a.f AS 'x.Y'",
                    "INVALID_TEMP_OBJ_QUALIFIER",
                ),
                ("DROP TEMPORARY FUNCTION a.f", "INVALID_TEMP_OBJ_QUALIFIER"),
                (
                    "DROP TEMPORARY FUNCTION IF EXISTS a.f",
                    "INVALID_TEMP_OBJ_QUALIFIER",
                ),
                (
                    "DROP TEMPORARY FUNCTION system.builtin.abs",
                    "INVALID_TEMP_OBJ_QUALIFIER",
                ),
            ],
        );
        assert_eq!(
            parameter(
                &s,
                "DROP TEMPORARY FUNCTION system.session.nofn",
                "routineName"
            ),
            "`nofn`"
        );
        assert_eq!(
            parameter(
                &s,
                "CREATE TEMPORARY FUNCTION a.b.f() RETURNS INT RETURN 1",
                "qualifier"
            ),
            "`a`.`b`"
        );
    }
}

#[test]
fn a_temporary_function_takes_no_qualifier_before_4_2() {
    for profile in OLD {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                (
                    "CREATE TEMPORARY FUNCTION session.h() RETURNS INT RETURN 1",
                    "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE",
                ),
                (
                    "CREATE TEMPORARY FUNCTION a.b.f() RETURNS INT RETURN 1",
                    "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
                ),
                (
                    "CREATE TEMPORARY FUNCTION IF NOT EXISTS a.f() RETURNS INT RETURN 1",
                    "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS",
                ),
                (
                    "CREATE TEMPORARY FUNCTION a.f AS 'x.Y'",
                    "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE",
                ),
                (
                    "CREATE TEMPORARY FUNCTION a.b.f AS 'x.Y'",
                    "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
                ),
                (
                    "DROP TEMPORARY FUNCTION session.h",
                    "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
                ),
                (
                    "DROP TEMPORARY FUNCTION IF EXISTS a.f",
                    "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
                ),
            ],
        );
        assert_eq!(
            parameter(
                &s,
                "CREATE TEMPORARY FUNCTION session.h() RETURNS INT RETURN 1",
                "database"
            ),
            "`session`"
        );
    }
}

#[test]
fn a_built_in_function_is_not_dropped_or_refreshed_from_4_2() {
    for profile in NEW {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                ("DROP TEMPORARY FUNCTION abs", "FORBIDDEN_OPERATION"),
                ("DROP TEMPORARY FUNCTION IF EXISTS abs", ""),
                ("DROP TEMPORARY FUNCTION session.abs", "FORBIDDEN_OPERATION"),
                ("DROP TEMPORARY FUNCTION range", "FORBIDDEN_OPERATION"),
                ("DROP FUNCTION abs", "FORBIDDEN_OPERATION"),
                ("DROP FUNCTION IF EXISTS abs", "FORBIDDEN_OPERATION"),
                ("DROP FUNCTION explode", "FORBIDDEN_OPERATION"),
                ("DROP FUNCTION range", "FORBIDDEN_OPERATION"),
                ("DROP FUNCTION system.builtin.ABS", "FORBIDDEN_OPERATION"),
                (
                    "DROP FUNCTION IF EXISTS system.builtin.nofn",
                    "FORBIDDEN_OPERATION",
                ),
                (
                    "DROP FUNCTION system.session.nofn",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                (
                    "DROP FUNCTION IF EXISTS system.session.nofn",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                ("DROP FUNCTION builtin.abs", "SCHEMA_NOT_FOUND"),
                ("DROP FUNCTION IF EXISTS BUILTIN.ABS", ""),
                ("DROP FUNCTION IF EXISTS nodb.f", ""),
                ("DROP FUNCTION nodb.f", "SCHEMA_NOT_FOUND"),
                ("REFRESH FUNCTION ABS", "_LEGACY_ERROR_TEMP_1256"),
                ("REFRESH FUNCTION range", "_LEGACY_ERROR_TEMP_1256"),
                ("REFRESH FUNCTION system.builtin.abs", "FORBIDDEN_OPERATION"),
                (
                    "REFRESH FUNCTION system.session.g",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                ("REFRESH FUNCTION builtin.abs", "ROUTINE_NOT_FOUND"),
                ("REFRESH FUNCTION session.nofn", "ROUTINE_NOT_FOUND"),
            ],
        );
        for (sql, name) in [
            ("DROP FUNCTION nofn", "`default`.`nofn`"),
            ("DROP FUNCTION default.nofn", "`default`.`nofn`"),
            ("REFRESH FUNCTION nofn", "`default`.`nofn`"),
            (
                "REFRESH FUNCTION spark_catalog.default.nofn",
                "`default`.`nofn`",
            ),
            ("REFRESH FUNCTION nodb.f", "`nodb`.`f`"),
        ] {
            assert_eq!(parameter(&s, sql, "routineName"), name, "{sql}");
        }
        assert_eq!(
            parameter(&s, "DROP FUNCTION system.builtin.ABS", "objectName"),
            "`ABS`"
        );
    }
}

#[test]
fn a_built_in_function_is_not_dropped_or_refreshed_before_4_2() {
    for profile in OLD {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                ("DROP TEMPORARY FUNCTION abs", "_LEGACY_ERROR_TEMP_1255"),
                (
                    "DROP TEMPORARY FUNCTION IF EXISTS abs",
                    "_LEGACY_ERROR_TEMP_1255",
                ),
                ("DROP FUNCTION abs", "_LEGACY_ERROR_TEMP_1017"),
                ("DROP FUNCTION IF EXISTS abs", "_LEGACY_ERROR_TEMP_1017"),
                ("DROP FUNCTION explode", "_LEGACY_ERROR_TEMP_1017"),
                ("DROP FUNCTION range", "_LEGACY_ERROR_TEMP_1017"),
                (
                    "DROP FUNCTION system.builtin.abs",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                (
                    "DROP FUNCTION IF EXISTS system.session.g",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                ("DROP FUNCTION builtin.abs", "UNRESOLVED_ROUTINE"),
                ("DROP FUNCTION IF EXISTS builtin.abs", ""),
                ("DROP FUNCTION nodb.f", "UNRESOLVED_ROUTINE"),
                ("DROP FUNCTION nofn", "UNRESOLVED_ROUTINE"),
                ("DROP FUNCTION IF EXISTS nofn", ""),
                ("REFRESH FUNCTION abs", "_LEGACY_ERROR_TEMP_1017"),
                ("REFRESH FUNCTION range", "UNRESOLVED_ROUTINE"),
                ("REFRESH FUNCTION nofn", "UNRESOLVED_ROUTINE"),
                (
                    "REFRESH FUNCTION spark_catalog.default.nofn",
                    "UNRESOLVED_ROUTINE",
                ),
                (
                    "REFRESH FUNCTION system.builtin.nofn",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
            ],
        );
    }
}

/// Spark 3.5.9 and 4.1.4 (2026-12-01): before 4.2 `DROP TEMPORARY FUNCTION` takes a built-in
/// table function out of the session.
#[test]
fn a_dropped_table_function_leaves_the_session_before_4_2() {
    const RANGE: &str = "SELECT CAST(count(*) AS INT) FROM range(2)";
    const KEYWORDS: &str = "SELECT CAST(count(*) > 0 AS INT) FROM sql_keywords()";
    const GONE: &str = "UNRESOLVABLE_TABLE_VALUED_FUNCTION";
    for profile in OLD {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                ("CREATE TEMPORARY VIEW tv AS SELECT * FROM range(2)", ""),
                ("CREATE VIEW pv AS SELECT * FROM range(2)", ""),
                (RANGE, ""),
            ],
        );
        let earlier = s.clone_session().unwrap();
        check(
            &s,
            &[
                ("DROP TEMPORARY FUNCTION RaNgE", ""),
                (RANGE, GONE),
                ("SELECT count(*) FROM RANGE(0, 6, 2)", GONE),
                ("SELECT * FROM tv", GONE),
                ("SELECT * FROM pv", GONE),
                ("DROP TEMPORARY FUNCTION range", "ROUTINE_NOT_FOUND"),
                ("DROP TEMPORARY FUNCTION IF EXISTS range", ""),
                ("DROP FUNCTION range", "UNRESOLVED_ROUTINE"),
                ("DROP FUNCTION IF EXISTS range", ""),
                ("REFRESH FUNCTION range", "UNRESOLVED_ROUTINE"),
                ("DESCRIBE FUNCTION range", "UNRESOLVED_ROUTINE"),
                (KEYWORDS, ""),
                ("DESCRIBE FUNCTION sql_keywords", ""),
                ("DROP TEMPORARY FUNCTION IF EXISTS sql_keywords", ""),
                (KEYWORDS, GONE),
                ("DROP TEMPORARY FUNCTION sql_keywords", "ROUTINE_NOT_FOUND"),
            ],
        );
        // The DataFrame `range` is a plan node, not a call of the function.
        let rows: usize = block_on(s.range(0, 4, 1, None).collect())
            .unwrap()
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 4);
        // A clone takes the drop along; an earlier clone and a new session keep the function.
        check(&s.clone_session().unwrap(), &[(RANGE, GONE)]);
        for other in [earlier, s.new_session()] {
            assert_eq!(run(&other, RANGE).unwrap(), [2]);
            assert_eq!(run(&other, KEYWORDS).unwrap(), [1]);
        }
    }
}

/// Spark 4.1.4: a temporary SQL table function may take a dropped function's name. Unlike Spark,
/// which resolves it in a permanent view too, Krishiv keeps its rule that no permanent view calls
/// a temporary function.
#[test]
fn a_temporary_table_function_may_take_a_dropped_name() {
    const CALL: &str = "SELECT * FROM range(2)";
    for profile in [SparkProfile::V4_0, SparkProfile::V4_1] {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                ("CREATE VIEW pv AS SELECT * FROM range(2)", ""),
                ("DROP TEMPORARY FUNCTION range", ""),
                (
                    "CREATE TEMPORARY FUNCTION range(n INT) RETURNS TABLE(a INT) RETURN SELECT n + 40",
                    "",
                ),
            ],
        );
        assert_eq!(run(&s, CALL).unwrap(), [42]);
        check(
            &s,
            &[
                ("SELECT * FROM pv", "UNRESOLVABLE_TABLE_VALUED_FUNCTION"),
                (
                    "CREATE VIEW pv2 AS SELECT * FROM range(2)",
                    "INVALID_TEMP_OBJ_REFERENCE",
                ),
                ("DROP TEMPORARY FUNCTION range", ""),
                (CALL, "UNRESOLVABLE_TABLE_VALUED_FUNCTION"),
            ],
        );
    }
}

#[test]
fn drop_and_refresh_tell_temporary_and_stored_functions_apart() {
    for (profile, dropped, refreshed) in [
        (
            SparkProfile::V4_1,
            "_LEGACY_ERROR_TEMP_1017",
            "_LEGACY_ERROR_TEMP_1017",
        ),
        (
            SparkProfile::V4_2,
            "_LEGACY_ERROR_TEMP_1017",
            "_LEGACY_ERROR_TEMP_1257",
        ),
        (
            SparkProfile::V4_3,
            "EXPECT_PERSISTENT_FUNCTION_NOT_TEMP",
            "_LEGACY_ERROR_TEMP_1257",
        ),
    ] {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                ("CREATE FUNCTION g() RETURNS INT RETURN 2", ""),
                ("CREATE TEMPORARY FUNCTION g() RETURNS INT RETURN 1", ""),
                ("DROP FUNCTION g", dropped),
                ("DROP FUNCTION IF EXISTS g", dropped),
                ("REFRESH FUNCTION g", refreshed),
                // Spark loads a stored SQL function's class on refresh, and there is none.
                ("REFRESH FUNCTION default.g", "CANNOT_LOAD_FUNCTION_CLASS"),
                ("DROP TEMPORARY FUNCTION g", ""),
                ("REFRESH FUNCTION g", "CANNOT_LOAD_FUNCTION_CLASS"),
            ],
        );
        assert_eq!(
            parameter(&s, "REFRESH FUNCTION g", "functionName"),
            "`spark_catalog`.`default`.`g`"
        );
        check(&s, &[("DROP FUNCTION g", "")]);
    }
}

#[test]
fn cache_commands_name_a_temporary_view_with_the_session_qualifier_from_4_2() {
    for profile in NEW {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                ("CREATE TEMPORARY VIEW vv AS SELECT 1 AS c", ""),
                ("CACHE TABLE vv", ""),
                ("REFRESH TABLE system.session.vv", ""),
                ("REFRESH TABLE Session.Vv", ""),
                ("UNCACHE TABLE SYSTEM.Session.VV", ""),
                ("UNCACHE TABLE session.nov", "TABLE_OR_VIEW_NOT_FOUND"),
                ("UNCACHE TABLE IF EXISTS system.session.nov", ""),
                (
                    "UNCACHE TABLE system.session.nov",
                    "TABLE_OR_VIEW_NOT_FOUND",
                ),
                (
                    "REFRESH TABLE system.session.nov",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                (
                    "UNCACHE TABLE system.builtin.vv",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
            ],
        );
        check(&s, &[("CACHE TABLE vv", "")]);
        assert!(block_on(s.table("vv").is_cached()).unwrap());
        // The temporary view comes before a database named `session`.
        check(
            &s,
            &[
                ("CREATE SCHEMA session", ""),
                ("CREATE TABLE session.vv (x INT) USING parquet", ""),
                ("CREATE TABLE session.tt (x INT) USING parquet", ""),
                ("UNCACHE TABLE session.vv", ""),
            ],
        );
        assert!(!block_on(s.table("vv").is_cached()).unwrap());
        check(
            &s,
            &[
                ("UNCACHE TABLE session.tt", ""),
                ("REFRESH TABLE session.tt", ""),
                // `system.session` is never the database.
                ("UNCACHE TABLE system.session.tt", "TABLE_OR_VIEW_NOT_FOUND"),
            ],
        );
    }
}

#[test]
fn cache_commands_read_session_as_a_database_before_4_2() {
    for profile in OLD {
        let (s, _dir) = session(profile);
        check(
            &s,
            &[
                ("CREATE TEMPORARY VIEW vv AS SELECT 1 AS c", ""),
                ("UNCACHE TABLE session.vv", "TABLE_OR_VIEW_NOT_FOUND"),
                ("REFRESH TABLE Session.Vv", "TABLE_OR_VIEW_NOT_FOUND"),
                (
                    "UNCACHE TABLE system.session.vv",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                (
                    "REFRESH TABLE system.session.vv",
                    "REQUIRES_SINGLE_PART_NAMESPACE",
                ),
                ("CREATE SCHEMA session", ""),
                ("CREATE TABLE session.vv (x INT) USING parquet", ""),
                ("UNCACHE TABLE session.vv", ""),
            ],
        );
    }
}

/// Krishiv's own `vector_search` gives way to a temporary table function of its name, so a
/// permanent view may not call that name while the session has one. With Lance, its
/// `VECTOR_SEARCH` takes the bare name before any function of the session.
#[cfg(not(feature = "lance"))]
#[test]
fn a_temporary_vector_search_is_not_taken_for_krishivs() {
    let (s, _dir) = session(SparkProfile::V4_2);
    check(
        &s,
        &[
            (
                "CREATE TEMPORARY FUNCTION vector_search(n INT) RETURNS TABLE(a INT) RETURN SELECT n",
                "",
            ),
            (
                "CREATE VIEW pv AS SELECT * FROM vector_search(1)",
                "INVALID_TEMP_OBJ_REFERENCE",
            ),
        ],
    );
}
