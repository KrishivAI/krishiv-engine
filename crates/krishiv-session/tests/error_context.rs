// SPDX-License-Identifier: Apache-2.0
//! Errors with their SQL query context rendered (`render_with_context`):
//! a snapshot per error class, and the contexts the renderer receives.
//! The attached spans are checked against Spark 4.2.0's goldens
//! (`tests/spark-golden/v4.2.0/results/*.sql.out`); the summary text itself
//! is engine-defined (see `krishiv-common/src/error/render.rs`).
//!
//! The goldens' JSON shows `startIndex` and `stopIndex` one higher than
//! `QueryContext.startIndex()` (Spark's JSON writer adds one), so a golden's
//! `startIndex` 8 is the offset 7 here.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError, render_with_context};
use krishiv_session::Session;

/// The error `sql` raises.
fn fails(sql: &str) -> KrishivError {
    let s = Session::new().unwrap();
    match block_on(s.sql(sql)) {
        Err(e) => e,
        Ok(df) => block_on(df.collect()).expect_err("the query fails"),
    }
}

/// The first context of `e` as `(start, stop, fragment)`.
fn span(e: &KrishivError) -> (usize, usize, &str) {
    let c = &e.query_contexts()[0];
    (c.start, c.stop, c.fragment.as_str())
}

#[test]
fn unresolved_column_with_suggestion() {
    let sql = "SELECT nme FROM (SELECT 1 AS name, 2 AS id) t";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
    insta::assert_snapshot!(render_with_context(&e, sql));
}

#[test]
fn unresolved_column_without_suggestion() {
    let sql = "SELECT a";
    let e = fails(sql);
    assert_eq!(
        e.error_class(),
        ErrorClass::UnresolvedColumnWithoutSuggestion
    );
    insta::assert_snapshot!(render_with_context(&e, sql));
}

#[test]
fn qualified_unresolved_column_marks_the_whole_name() {
    let sql = "SELECT t.nme\nFROM (SELECT 1 AS name) t";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
    assert_eq!(span(&e), (7, 11, "t.nme"));
    insta::assert_snapshot!(render_with_context(&e, sql));
}

#[test]
fn unresolved_routine_on_a_later_line() {
    // Spark's golden (`double-quoted-identifiers`) for "SELECT `not_exist`()":
    // startIndex 8, stopIndex 20, fragment "`not_exist`()".
    assert_eq!(
        span(&fails("SELECT `not_exist`()")),
        (7, 19, "`not_exist`()")
    );
    let sql = "SELECT 1,\n  not_exist(2)\nFROM (SELECT 1 AS a) t";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::UnresolvedRoutine);
    insta::assert_snapshot!(render_with_context(&e, sql));
}

#[test]
fn table_or_view_not_found() {
    // Golden `double-quoted-identifiers`: startIndex 15, stopIndex 23, "not_exist".
    let sql = "SELECT 1 FROM not_exist AS X(`hello`)";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
    assert_eq!(span(&e), (14, 22, "not_exist"));
    insta::assert_snapshot!(render_with_context(&e, sql));
}

/// An uncorrelated scalar subquery of several rows points at the subquery, parentheses
/// included, with ANSI on or off (Spark 4.2.0, executed).
#[test]
fn a_scalar_subquery_of_two_rows_points_at_the_subquery() {
    const T: &str = "(VALUES (1), (2) t(a))";
    for ansi in ["true", "false"] {
        let s = Session::new().unwrap();
        block_on(s.sql(&format!("SET spark.sql.ansi.enabled = {ansi}"))).unwrap();
        for (head, tail) in [
            ("SELECT ", " AS x"),
            ("SELECT 1 + ", ""),
            ("SELECT * FROM VALUES (1) u(b) WHERE b = ", ""),
            ("SELECT 1,\n  ", ""),
        ] {
            let subquery = format!("(SELECT a\n FROM {T})");
            let sql = format!("{head}{subquery}{tail}");
            let e = block_on(async { s.sql(&sql).await?.collect().await }).expect_err(&sql);
            assert_eq!(e.error_class(), ErrorClass::ScalarSubqueryTooManyRows);
            let stop = head.len() + subquery.len() - 1;
            assert_eq!(span(&e), (head.len(), stop, subquery.as_str()), "{sql}");
        }
    }
}

/// `SET VAR` points at the subquery too (Spark 4.2.0, executed).
#[test]
fn set_variable_points_at_the_scalar_subquery() {
    let s = Session::new().unwrap();
    block_on(s.sql("DECLARE VARIABLE x INT")).unwrap();
    let sql = "SET VAR x = (SELECT a FROM VALUES (1), (2) t(a))";
    let e = block_on(async { s.sql(sql).await?.collect().await }).expect_err(sql);
    assert_eq!(e.error_class(), ErrorClass::ScalarSubqueryTooManyRows);
    assert_eq!(span(&e), (12, sql.len() - 1, &sql[12..]));
}

/// In a script the span is in the script's own text, in a statement and in a condition (Spark
/// 4.2.0, executed).
#[test]
fn a_script_points_at_the_scalar_subquery() {
    const T: &str = "VALUES (1), (2) t(a)";
    let two = format!("(SELECT a FROM {T})");
    let flags = format!("(SELECT a > 0 FROM {T})");
    for (sql, subquery) in [
        (format!("BEGIN\n  SELECT 2;\n  SELECT {two};\nEND"), &two),
        (
            format!("BEGIN\n  IF {flags} THEN\n    SELECT 1;\n  END IF;\nEND"),
            &flags,
        ),
    ] {
        let s = Session::new().unwrap();
        block_on(s.sql("SET spark.sql.scripting.enabled = true")).unwrap();
        let e = block_on(async { s.sql(&sql).await?.collect().await }).expect_err(&sql);
        assert_eq!(e.error_class(), ErrorClass::ScalarSubqueryTooManyRows);
        assert!(!e.query_contexts().is_empty(), "{sql}: {e}");
        let start = sql.find(subquery.as_str()).unwrap();
        let stop = start + subquery.len() - 1;
        assert_eq!(span(&e), (start, stop, subquery.as_str()), "{sql}");
    }
}

/// A correlated scalar subquery carries no context, as in Spark 4.2.0.
#[test]
fn a_correlated_scalar_subquery_of_two_rows_has_no_context() {
    let sql = "SELECT (SELECT b FROM VALUES (1, 10), (1, 11) u(k, b) WHERE k = a) \
               FROM VALUES (1) t(a)";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::ScalarSubqueryTooManyRows);
    assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
}

#[test]
fn parse_error() {
    let sql = "SELECT *\nFORM t";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::ParseSyntaxError);
    insta::assert_snapshot!(render_with_context(&e, sql));
}

#[test]
fn multi_byte_text_counts_characters() {
    let sql = "SELECT 'é' AS a, nope";
    let e = fails(sql);
    insta::assert_snapshot!(render_with_context(&e, sql));
}

#[test]
fn a_constant_division_by_zero_has_the_division_span() {
    // Spark 4.2.0 (`SELECT 1/0`): fragment `1/0`, start 7, stop 9.
    let e = fails("SELECT 1/0");
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    assert_eq!(span(&e), (7, 9, "1/0"));
}

#[test]
fn a_runtime_error_in_a_projection_has_its_span() {
    let e = fails("SELECT x / 0 FROM VALUES (1) AS t(x)");
    assert_eq!(span(&e), (7, 11, "x / 0"));
}

/// `Display` and the message parameters stay Spark's: the unknown function
/// and the unknown table carry no proposal (golden `double-quoted-identifiers`).
#[test]
fn not_found_errors_keep_spark_messages_and_parameters() {
    const SEARCH_PATH: &str = "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]";
    let routine = fails("SELECT `not_exist`()");
    assert_eq!(
        routine.to_string(),
        format!(
            "[UNRESOLVED_ROUTINE] Cannot resolve routine `not_exist` on search path \
             {SEARCH_PATH}. SQLSTATE: 42883"
        )
    );
    assert_eq!(
        routine.message_parameters(),
        [
            ("routineName", "`not_exist`".to_owned()),
            ("searchPath", SEARCH_PATH.to_owned())
        ]
    );
    let table = fails("SELECT 1 FROM not_exist AS X(`hello`)");
    assert_eq!(
        table.message_parameters(),
        [
            ("relationName", "`not_exist`".to_owned()),
            ("searchPath", SEARCH_PATH.to_owned())
        ]
    );
    assert!(!table.to_string().contains("Did you mean"), "{table}");
    // The rendering only appends the context.
    let sql = "SELECT `not_exist`()";
    assert!(render_with_context(&routine, sql).starts_with(&routine.to_string()));
}

/// The column proposals of the goldens' ranking: closest first, ties by name.
#[test]
fn column_proposals_are_ranked_by_edit_distance() {
    let e = fails("SELECT nme FROM (SELECT 1 AS id, 2 AS name, 3 AS age) t");
    assert_eq!(
        e.message_parameters(),
        [
            ("objectName", "`nme`".to_owned()),
            ("proposal", "`name`, `age`, `id`".to_owned())
        ]
    );
}

// Run-time errors carry the span of the expression that raised them (P3 design
// P2-runtime-error-context, unit 1).
#[test]
fn runtime_divide_by_zero_has_the_division_span() {
    let sql = "SELECT a / b FROM VALUES (1, 0) AS t(a, b)";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    assert_eq!(span(&e), (7, 11, "a / b"));
}

#[test]
fn runtime_cast_invalid_input_has_the_cast_span() {
    let sql = "SELECT CAST(a AS INT) FROM VALUES ('x') AS t(a)";
    let e = fails(sql);
    assert_eq!(e.error_class(), ErrorClass::CastInvalidInput);
    assert_eq!(span(&e), (7, 20, "CAST(a AS INT)"));
}

/// Spark 4.2.0 (`cast.sql.out`): `CAST_OVERFLOW` carries no query context.
#[test]
fn runtime_cast_overflow_has_no_context() {
    let e = fails("SELECT CAST(a AS TINYINT) FROM VALUES (1000) AS t(a)");
    assert!(e.query_contexts().is_empty());
    assert!(e.pending_site().is_none());
}

#[test]
fn runtime_error_innermost_span_wins() {
    let sql = "SELECT 1 + (a / b) FROM VALUES (1, 0) AS t(a, b)";
    let e = fails(sql);
    assert_eq!(e.query_contexts().len(), 1);
    assert_eq!(span(&e), (12, 16, "a / b"));
}

/// The error `sql` raises when the physical plan is encoded and decoded before it
/// runs, as a worker receives it (`krishiv.exec.debug.planRoundTrip`).
fn fails_round_tripped(sql: &str) -> KrishivError {
    let s = Session::new().unwrap();
    s.conf()
        .set("krishiv.exec.debug.planRoundTrip", "true")
        .unwrap();
    match block_on(s.sql(sql)) {
        Err(e) => e,
        Ok(df) => block_on(df.collect()).expect_err("the query fails"),
    }
}

/// A plan that crossed the codec keeps the spans of its expressions, so a worker's
/// run-time error renders the same context as in-process.
#[test]
fn a_plan_through_the_codec_renders_the_same_runtime_contexts() {
    for sql in [
        "SELECT a / b FROM VALUES (1, 0) AS t(a, b)",
        "SELECT CAST(a AS INT) FROM VALUES ('x') AS t(a)",
        "SELECT 1 + (a / b) FROM VALUES (1, 0) AS t(a, b)",
    ] {
        let direct = fails(sql);
        let shipped = fails_round_tripped(sql);
        assert_eq!(shipped.error_class(), direct.error_class(), "{sql}");
        assert_eq!(span(&shipped), span(&direct), "{sql}");
    }
}

/// A DataFrame expression has a source of its own, not the statement's; a view made from it and read by
/// SQL must not render its span against the reading statement's text.
#[test]
fn a_dataframe_expression_span_is_not_rendered_against_another_statement() {
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT * FROM VALUES (1, 0) AS t(a, b)")).unwrap();
    let df = df.select_expr(["a / b AS q"]).unwrap();
    block_on(df.create_or_replace_temp_view("v_ctx")).unwrap();
    let sql = "SELECT q FROM v_ctx";
    let e = match block_on(s.sql(sql)) {
        Err(e) => e,
        Ok(df) => block_on(df.collect()).expect_err("the query fails"),
    };
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    // No statement's text holds `a / b`, so the error has no context (a wrong span would cut the reading statement).
    assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
}

/// A view made from a SQL DataFrame was lowered from another text than the statement reading it.
#[test]
fn a_sql_view_expression_span_is_not_rendered_against_the_reading_statement() {
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT a / b AS q FROM VALUES (1, 0) t(a, b)")).unwrap();
    block_on(df.create_or_replace_temp_view("v_sql_ctx")).unwrap();
    let e = match block_on(s.sql("SELECT q FROM v_sql_ctx")) {
        Err(e) => e,
        Ok(df) => block_on(df.collect()).expect_err("the query fails"),
    };
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
}

/// A scalar subquery in a stored view keeps no span of the view's text either.
#[test]
fn a_view_subquery_expression_span_is_not_rendered_against_the_reading_statement() {
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT (SELECT a / b FROM VALUES (1, 0) t(a, b)) AS q")).unwrap();
    block_on(df.create_or_replace_temp_view("v_sub_ctx")).unwrap();
    let e = match block_on(s.sql("SELECT q FROM v_sub_ctx")) {
        Err(e) => e,
        Ok(df) => block_on(df.collect()).expect_err("the query fails"),
    };
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
}

/// Element access: Spark 4.2.0 `array.sql.out` (golden indexes are one higher).
#[test]
fn element_access_errors_carry_the_call_span() {
    let e = fails("select element_at(array(1, 2, 3), 5)");
    assert_eq!(e.error_class(), ErrorClass::InvalidArrayIndexInElementAt);
    assert_eq!(span(&e), (7, 35, "element_at(array(1, 2, 3), 5)"));
    let e = fails("select elt(4, '123', '456')");
    assert_eq!(e.error_class(), ErrorClass::InvalidArrayIndex);
    assert_eq!(span(&e), (7, 26, "elt(4, '123', '456')"));
    let e = fails("select array(1, 2, 3)[5]");
    assert_eq!(e.error_class(), ErrorClass::InvalidArrayIndex);
    assert_eq!(span(&e), (7, 23, "array(1, 2, 3)[5]"));
}

/// Spark 4.2.0 gives these errors no context (`try_element_at.sql.out`,
/// `string-functions.sql.out`, `interval.sql.out`).
#[test]
fn context_free_errors_stay_context_free() {
    for sql in [
        "SELECT try_element_at(array(1, 2, 3), 0)",
        "SELECT split_part('11.12.13', '.', 0)",
        // An enclosing call must not give the context-free error its own span.
        "SELECT abs(try_element_at(array(1, 2, 3), 0))",
        "select b + interval '1 month' from values (interval '-2147483648 months', interval '2147483647 months') t(a, b)",
    ] {
        let e = fails(sql);
        assert!(
            e.query_contexts().is_empty(),
            "{sql}: {:?}",
            e.query_contexts()
        );
    }
}

// A DataFrame write runs through `write_files`, not `run_on_query`: its run-time errors resolve too.
// (An `INSERT` statement plans its query apart from the statement text and shows no span yet.)
#[test]
fn a_run_time_error_in_a_dataframe_write_has_its_span() {
    let dir = std::env::temp_dir().join(format!("krishiv-ctx-write-{}", std::process::id()));
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT a / b FROM VALUES (1, 0) AS t(a, b)")).unwrap();
    let e = block_on(df.write().parquet(dir.to_str().unwrap())).expect_err("the write fails");
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    assert_eq!(span(&e), (7, 11, "a / b"));
    drop(std::fs::remove_dir_all(&dir));
}

// With ANSI mode off, Spark 4.2.0 gives a cast's range error and `element_at`'s zero index no
// context (`results/nonansi/cast.sql.out`, `array.sql.out`); with it on they carry one.
#[test]
fn non_ansi_mode_drops_the_context_of_a_cast_and_element_at() {
    for (sql, with_context) in [
        (
            "select cast(interval '10.123' second as decimal(1, 0))",
            true,
        ),
        ("select element_at(array(1, 2, 3), 0)", true),
    ] {
        for ansi in [false, true] {
            let s = Session::new().unwrap();
            block_on(s.sql(&format!("SET spark.sql.ansi.enabled = {ansi}"))).unwrap();
            let e = match block_on(s.sql(sql)) {
                Err(e) => e,
                Ok(df) => block_on(df.collect()).expect_err("the query fails"),
            };
            assert_eq!(
                !e.query_contexts().is_empty(),
                ansi && with_context,
                "{sql} (ansi {ansi}): {:?}",
                e.query_contexts()
            );
        }
    }
}

/// A run-time error's context carries Spark's summary, the `== SQL ==` block
/// (`SQLQueryContext.summary`), so a surface without the statement's text
/// (a Python DataFrame action) can show it (RS-14).
#[test]
fn runtime_error_context_carries_its_summary() {
    // Spark's layout: the header, the statement's line, then carets under the
    // failing expression (`a / b`, `CAST(a AS INT)`, `1/0`) from position 8.
    for (sql, want) in [
        (
            "SELECT a / b FROM VALUES (1, 0) AS t(a, b)",
            "== SQL (line 1, position 8) ==\nSELECT a / b FROM VALUES (1, 0) AS t(a, b)\n       ^^^^^",
        ),
        (
            "SELECT CAST(a AS INT) FROM VALUES ('x') AS t(a)",
            "== SQL (line 1, position 8) ==\nSELECT CAST(a AS INT) FROM VALUES ('x') AS t(a)\n       ^^^^^^^^^^^^^^",
        ),
        (
            "SELECT 1/0",
            "== SQL (line 1, position 8) ==\nSELECT 1/0\n       ^^^",
        ),
    ] {
        let e = fails(sql);
        // Spark's summary ends with a newline after the caret line; the
        // rendered text does not.
        assert_eq!(e.query_contexts()[0].summary, format!("{want}\n"), "{sql}");
        assert_eq!(
            render_with_context(&e, sql),
            format!("{e}\n{want}"),
            "{sql}"
        );
    }
}

/// `sql(q).count()` is `q`'s statement (Spark's `groupBy().count()` keeps the
/// expressions' origins): a run-time error under it carries the SQL span.
#[test]
fn runtime_error_under_count_keeps_the_span() {
    let sql = "SELECT a FROM VALUES (1, 0) AS t(a, b) WHERE a / b > 0";
    let s = Session::new().unwrap();
    let df = block_on(s.sql(sql)).unwrap();
    let e = block_on(df.count()).expect_err("the count fails");
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    assert_eq!(span(&e), (45, 49, "a / b"));
}

/// A frame derived from a `sql` frame inherits that statement for `system.queries`, but its own
/// expressions are not part of the statement's text: their analysis errors never cut a fragment of
/// it (the review of fbd78acf9).
mod derived_from_sql {
    use super::*;
    use krishiv_session::functions::{col, lit};

    fn source(s: &Session) -> krishiv_session::DataFrame {
        block_on(s.sql("SELECT a, b FROM VALUES (1, 0) AS t(a, b)")).unwrap()
    }

    #[test]
    fn a_filter_expression_error_carries_no_sql_fragment() {
        let s = Session::new().unwrap();
        let e = block_on(source(&s).filter_expr("nope > 1").unwrap().collect()).expect_err("nope");
        assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
        assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
    }

    #[test]
    fn a_select_expression_error_carries_no_sql_fragment() {
        let s = Session::new().unwrap();
        let e = block_on(source(&s).select_expr(["a", "nope + 1"]).unwrap().collect())
            .expect_err("nope");
        assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
        assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
    }

    #[test]
    fn a_column_filter_error_has_the_dataframe_context() {
        let s = Session::new().unwrap();
        let e = block_on(source(&s).filter(col("nope").gt(lit(1))).collect()).expect_err("nope");
        assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
        assert!(
            e.query_contexts().iter().all(|c| c.fragment.is_empty()),
            "{:?}",
            e.query_contexts()
        );
        assert_eq!(e.query_contexts().len(), 1, "{:?}", e.query_contexts());
    }

    #[test]
    fn counting_a_derived_frame_carries_no_sql_fragment() {
        let s = Session::new().unwrap();
        let e = block_on(source(&s).filter_expr("nope > 1").unwrap().count()).expect_err("nope");
        assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
        assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
        let e =
            block_on(source(&s).select_expr(["a", "nope + 1"]).unwrap().count()).expect_err("nope");
        assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
        assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
        let e = block_on(source(&s).filter(col("nope").gt(lit(1))).count()).expect_err("nope");
        assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
        assert!(
            e.query_contexts().iter().all(|c| c.fragment.is_empty()),
            "{:?}",
            e.query_contexts()
        );
        assert_eq!(e.query_contexts().len(), 1, "{:?}", e.query_contexts());
    }

    #[test]
    fn counting_a_derived_frame_after_collecting_it_carries_no_sql_fragment() {
        let s = Session::new().unwrap();
        let df = source(&s).filter_expr("nope > 1").unwrap();
        let first = block_on(df.collect()).expect_err("nope");
        assert_eq!(
            first.error_class(),
            ErrorClass::UnresolvedColumnWithSuggestion
        );
        let e = block_on(df.count()).expect_err("nope");
        assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
        assert!(e.query_contexts().is_empty(), "{:?}", e.query_contexts());
    }
}
