// SPDX-License-Identifier: Apache-2.0
//! The embedding host's `spark.sql(text, args=.., t=df)`: parameter binding over columns and SQL
//! text over DataFrames. Expected behaviour is Spark 4.2.0's.

#![cfg(feature = "unstable-ir")]
#![expect(clippy::unwrap_used, reason = "a failed step fails the test")]

use futures::executor::block_on;
use krishiv_session::functions::{call_function, col, expr, lit};
use krishiv_session::{Column, DataFrame, Session};

fn shown(df: &DataFrame) -> Vec<String> {
    let batches = block_on(df.collect()).unwrap();
    let options = arrow_cast::display::FormatOptions::default();
    let mut rows = Vec::new();
    for batch in &batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| arrow_cast::display::ArrayFormatter::try_new(c, &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<_> = columns.iter().map(|c| c.value(row).to_string()).collect();
            rows.push(cells.join("|"));
        }
    }
    rows
}

fn run(session: &Session, sql: &str) -> DataFrame {
    block_on(session.sql(sql)).unwrap()
}

#[test]
fn columns_bind_by_position_and_by_name() {
    let s = Session::new().unwrap();
    let text = s
        .bind_sql_columns("SELECT ? + ?", vec![lit(1), lit(2)], Vec::new())
        .unwrap();
    assert_eq!(shown(&run(&s, &text)), ["3"]);
    let named = vec![
        ("d".to_owned(), expr("DATE '2020-01-02'").unwrap()),
        (
            "t".to_owned(),
            expr("TIMESTAMP_NTZ '2020-01-02 03:04:05'").unwrap(),
        ),
        (
            "l".to_owned(),
            expr("TIMESTAMP_LTZ '2020-01-02 03:04:05+00:00'").unwrap(),
        ),
        ("a".to_owned(), call_function("array", [lit("${k}")])),
    ];
    let text = s
        .bind_sql_columns(
            "SELECT typeof(:d), typeof(:t), typeof(:l), :a",
            Vec::new(),
            named,
        )
        .unwrap();
    assert_eq!(
        shown(&run(&s, &text)),
        ["date|timestamp_ntz|timestamp|[${k}]"]
    );
    let values = vec![
        expr("TIMESTAMP '2020-01-02 03:04:05'").unwrap(),
        expr("TIME '03:04:05'").unwrap(),
    ];
    let text = s
        .bind_sql_columns("SELECT typeof(?), typeof(?)", values, Vec::new())
        .unwrap();
    assert_eq!(shown(&run(&s, &text)), ["timestamp|time(6)"]);
    let refused = s.bind_sql_columns("SELECT ?", vec![col("x")], Vec::new());
    assert_eq!(refused.unwrap_err().error_class().name(), "INVALID_SQL_ARG");
}

#[test]
fn the_text_is_substituted_before_binding_and_a_value_never() {
    let s = Session::new().unwrap();
    s.conf().set("my.marker", ":a").unwrap();
    let named = vec![("a".to_owned(), lit("${my.marker}"))];
    let text = s
        .bind_sql_columns("SELECT ${my.marker}", Vec::new(), named.clone())
        .unwrap();
    assert_eq!(shown(&run(&s, &text)), ["${my.marker}"]);
    s.conf()
        .set("spark.sql.parser.escapedStringLiterals", "true")
        .unwrap();
    let refused = s.bind_sql_columns("SELECT :a", Vec::new(), named);
    assert_eq!(
        refused.unwrap_err().error_class().name(),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
}

#[test]
fn a_query_over_frames_outlives_their_views_and_a_command_runs_on_them() {
    let s = Session::new().unwrap();
    let frame = run(&s, "SELECT * FROM VALUES (1), (2) t(id)");
    let frames = vec![("f".to_owned(), frame.clone())];
    block_on(frame.create_or_replace_temp_view("f")).unwrap();
    let query = block_on(s.sql_over("SELECT id FROM f ORDER BY id DESC", &frames)).unwrap();
    // A command runs against the view the host holds.
    block_on(s.sql_over("CACHE TABLE kept AS SELECT id FROM f", &frames)).unwrap();
    assert_eq!(shown(&run(&s, "SELECT count(*) FROM kept")), ["2"]);
    // The query's DataFrame holds the frame's plan as its `WITH` definition: no view is needed.
    run(&s, "DROP VIEW f");
    assert_eq!(shown(&query), ["2", "1"]);
    let missing = block_on(s.sql_over("SELECT * FROM nowhere", &frames));
    assert_eq!(
        missing.unwrap_err().error_class().name(),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
}

#[test]
fn only_a_plain_reference_has_a_name_in_sql_text() {
    assert_eq!(col("a").plain_reference_sql().as_deref(), Some("a"));
    assert_eq!(
        col("t.`a b`").plain_reference_sql().as_deref(),
        Some("t.`a b`")
    );
    let others: [Column; 4] = [col("*"), col("a").alias("b"), col("a") + 1, col("a").desc()];
    for other in others {
        assert_eq!(other.plain_reference_sql(), None, "{other:?}");
    }
}

#[test]
fn text_substituted_by_the_host_is_not_substituted_again() {
    let s = Session::new().unwrap();
    s.conf().set("my.a", "$").unwrap();
    s.conf().set("my.b", "expanded").unwrap();
    let text = "SELECT '${my.a}{my.b}' x";
    let frames: Vec<(String, DataFrame)> = Vec::new();
    // Text as written is substituted once: `${my.a}` is `$`, then `{my.b}` is not a reference.
    assert_eq!(shown(&run(&s, text)), ["${my.b}"]);
    // Substituted text is left as it is, by `sql` and by `sql_over` alike.
    let (a, b) = (s.substitute_variables(text).unwrap(), "SELECT '${my.b}' y");
    assert_eq!(
        shown(&block_on(s.sql_substituted_boxed(&a)).unwrap()),
        ["${my.b}"]
    );
    assert_eq!(
        shown(&block_on(s.sql_over_substituted(b, &frames)).unwrap()),
        ["${my.b}"]
    );
    assert_eq!(
        shown(&block_on(s.sql_over(b, &frames)).unwrap()),
        ["expanded"]
    );
}

#[test]
fn a_query_over_frames_keeps_the_request_tags_and_its_statement() {
    let s = Session::new().unwrap();
    let frame = run(&s, "SELECT * FROM VALUES (1), (2) t(id)");
    let frames = vec![("f".to_owned(), frame.clone())];
    block_on(frame.create_or_replace_temp_view("f")).unwrap();
    let tagged = s.with_request_tags(["over-job"]).unwrap();
    let query = block_on(tagged.sql_over("SELECT id FROM f", &frames)).unwrap();
    assert_eq!(shown(&query), ["1", "2"]);
    let rows = shown(&run(
        &s,
        "SELECT CAST(query_text AS STRING) FROM system.queries WHERE tags['over-job'] IS NOT NULL",
    ));
    assert_eq!(
        rows,
        ["SELECT id FROM f"],
        "the run lists exactly the statement under the request tag"
    );
}

/// A frame whose own plan reads a table of the same name as its key is inserted once: the
/// replacement does not descend into the inserted plan (review of #1220).
#[test]
fn a_frame_reading_its_own_name_is_inserted_once() {
    let s = Session::new().unwrap();
    block_on(
        run(&s, "SELECT * FROM VALUES (1, 'a'), (2, 'b') t(id, x)")
            .create_or_replace_temp_view("f"),
    )
    .unwrap();
    let frame = run(&s, "SELECT id FROM f");
    let frames = vec![("f".to_owned(), frame)];
    let query = block_on(s.sql_over("SELECT * FROM f", &frames)).unwrap();
    assert_eq!(shown(&query), ["1", "2"]);
}

#[test]
fn a_mixed_collated_comparison_that_casts_to_null_is_nullable() {
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.ansi.enabled", "false").unwrap();
    for text in [
        "SELECT (concat('bad', CAST(id AS STRING)) COLLATE UTF8_LCASE = 1) IS NULL FROM range(1)",
        "SELECT (concat('bad', CAST(id AS STRING)) = 1) IS NULL FROM range(1)",
    ] {
        assert_eq!(shown(&run(&s, text)), ["true"], "{text}");
    }
}

#[test]
fn a_variable_substituter_reads_one_configuration_snapshot() {
    let s = Session::new().unwrap();
    s.conf().set("my.snap", "first").unwrap();
    let substitute = s.variable_substituter();
    s.conf().set("my.snap", "second").unwrap();
    assert_eq!(substitute("'${my.snap}'").unwrap(), "'first'");
    assert_eq!(s.substitute_variables("'${my.snap}'").unwrap(), "'second'");
}

#[test]
fn generated_expressions_are_not_substituted() {
    let s = Session::new().unwrap();
    // With substitution off `${my.x}` stays as written (an unset key reads as the empty string
    // otherwise): the struct has a field of that name.
    s.conf()
        .set("spark.sql.variable.substitute", "false")
        .unwrap();
    let df = run(&s, "SELECT named_struct('${my.x}', 1, 'other', 2) AS s");
    s.conf()
        .set("spark.sql.variable.substitute", "true")
        .unwrap();
    s.conf().set("my.x", "other").unwrap();
    let text = "s.`${my.x}`";
    assert_eq!(
        shown(&df.select_generated_expr([text]).unwrap()),
        ["1"],
        "the field named ${{my.x}} stays that field"
    );
    // A user's expression string is substituted, as Spark's `selectExpr` is.
    assert_eq!(shown(&df.select_expr([text]).unwrap()), ["2"]);
}

#[test]
fn cache_table_as_select_substitutes_once() {
    let s = Session::new().unwrap();
    s.conf().set("my.a", "$").unwrap();
    s.conf().set("my.b", "other").unwrap();
    // `${my.a}` is `$`, which the text then follows with `{my.b}`: Spark substitutes once, so
    // the value stays `${my.b}`.
    block_on(s.sql("CACHE TABLE cached AS SELECT '${my.a}{my.b}' AS v")).unwrap();
    assert_eq!(
        shown(&run(&s, "SELECT v FROM cached")),
        ["${my.b}"],
        "the cached view holds the text substituted once"
    );
}
