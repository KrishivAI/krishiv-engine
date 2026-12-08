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
