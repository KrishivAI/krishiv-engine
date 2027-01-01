// SPDX-License-Identifier: Apache-2.0
//! `AUTO CDC` statements and `STREAM t` reads against what Spark's own parser answers
//! (`tests/fixtures/spark-<ver>/auto-cdc-parser.json`, from
//! `tests/scripts/gen_auto_cdc_parser_goldens.py`): the same statements parse in each release, and
//! the ones that fail have Spark's class, message and position.

use super::*;
use crate::{lower, lower_definition};
use krishiv_plan::SourceId;

/// The grammar of one Spark release.
fn options(version: &str) -> ParserOptions {
    let d = ParserOptions::default();
    let v4_3 = version == "4.3.0";
    ParserOptions {
        spark_4_3: v4_3,
        spark_4_3_grammar: v4_3,
        qualified_temp_functions: version >= "4.2",
        stream_relations: version >= "4.1",
        ..d
    }
}

/// The character the message points at, from 0: a syntax error counts from 0, an error of
/// Spark's `AstBuilder` from 1.
fn position(message: &str) -> Option<usize> {
    let number = |after: &str| -> Option<usize> {
        let rest = message.split(after).nth(1)?;
        rest.split(')').next()?.parse().ok()
    };
    number("(line 1, pos ").or_else(|| number("(line 1, position ")?.checked_sub(1))
}

/// Spark's message without the class before it and the SQLSTATE or the quoted statement after it.
fn text(message: &str) -> &str {
    let line = message.trim_start().lines().next().unwrap_or_default();
    let line = match line.strip_prefix('[') {
        Some(rest) => rest.split_once("] ").map_or(line, |(_, text)| text),
        None => line,
    };
    line.split(" SQLSTATE: ").next().unwrap_or(line)
}

/// The only message that differs from Spark's on purpose: the text of a string literal is never
/// echoed in an error (it may be a secret). `(release, statement, Spark's token, ours)`.
const LITERAL_NOT_ECHOED: (&str, &str, &str, &str) = (
    "4.0.5",
    "SELECT * FROM STREAM IDENTIFIER('t')",
    "''t''",
    "a string literal",
);

#[test]
fn statements_agree_with_spark() {
    let mut failures = vec![];
    for version in ["4.0.5", "4.1.4", "4.2.0", "4.2.1", "4.3.0"] {
        let path = format!(
            "{}/../../tests/fixtures/spark-{version}/auto-cdc-parser.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let doc: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let cases = doc["statements"].as_array().unwrap();
        assert!(cases.len() > 60, "{version}: {} statements", cases.len());
        for case in cases {
            let sql = case["sql"].as_str().unwrap();
            let ours = parse_statement(sql, &options(version));
            let spark = case["class"].as_str();
            match (ours, spark) {
                (Ok(_), None) => {}
                (Ok(_), Some(class)) => {
                    failures.push(format!("{version}: {sql}\n  parses; Spark: {class}"));
                }
                (Err(e), None) => {
                    failures.push(format!("{version}: {sql}\n  {}; Spark parses it", e.error));
                }
                (Err(e), Some(class)) => {
                    let message = case["message"].as_str().unwrap();
                    let got = (
                        e.error.error_class().name().to_owned(),
                        text(e.error.message()).to_owned(),
                        Some(e.span.start),
                    );
                    let mut want = (
                        class.to_owned(),
                        text(message).to_owned(),
                        position(message),
                    );
                    let (release, statement, theirs, ours) = LITERAL_NOT_ECHOED;
                    if (version, sql) == (release, statement) {
                        assert!(want.1.contains(theirs), "{version}: {sql}: {}", want.1);
                        want.1 = want.1.replace(theirs, ours);
                    }
                    if got != want {
                        failures.push(format!("{version}: {sql}\n  {got:?}\n  {want:?}"));
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

fn query(sql: &str) -> crate::ast::Query {
    match parse_statement(sql, &ParserOptions::default()) {
        Ok(Statement::Query(q)) => *q,
        other => panic!("{sql}: {other:?}"),
    }
}

/// A plan's debug text without the places in the SQL text, which differ
/// between the two spellings.
fn without_spans(plan: &str) -> String {
    let mut parts = plan.split("Span {");
    let mut out = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        out.push_str(part.split_once('}').map_or(part, |(_, rest)| rest));
    }
    out
}

#[test]
fn a_stream_in_a_definition_reads_its_table() {
    for (stream, table) in [
        ("SELECT id FROM STREAM a.t", "SELECT id FROM a.t"),
        ("SELECT s.id FROM STREAM(t) AS s", "SELECT s.id FROM t AS s"),
        (
            "SELECT * FROM STREAM t JOIN u ON t.id = u.id",
            "SELECT * FROM t JOIN u ON t.id = u.id",
        ),
    ] {
        let streamed = lower_definition(&query(stream), SourceId(0)).unwrap();
        let read = lower_definition(&query(table), SourceId(0)).unwrap();
        let (streamed, read) = (
            format!("{:?}", streamed.root()),
            format!("{:?}", read.root()),
        );
        assert_eq!(without_spans(&streamed), without_spans(&read), "{stream}");
    }
}

#[test]
fn a_stream_outside_a_definition_is_refused() {
    let e = lower(&query("SELECT * FROM STREAM t"), SourceId(0)).unwrap_err();
    assert!(
        e.error
            .message()
            .contains("STREAM reads outside a pipeline")
    );
    let sql = "SELECT * FROM STREAM t WATERMARK ts DELAY OF INTERVAL 1 MINUTE";
    let e = lower_definition(&query(sql), SourceId(0)).unwrap_err();
    assert!(e.error.message().contains("WATERMARK"));
}

/// A token in the way of a table function's `)`: which one Spark names, and whether it calls it
/// `extra input`. From runs of Spark 4.2.0 and 4.3.0, which agree.
#[test]
fn a_token_in_a_table_function_call_is_reported_as_spark_does() {
    for (call, token, extra) in [
        ("f(1 2)", "'2'", true),
        ("f(a b)", "'b'", true),
        ("f(1 2, 3)", "'2'", true),
        ("f(a b c)", "'b'", false),
        ("f(1 2", "'2'", false),
        ("f(a, b c)", "'c'", true),
        ("f(a, b c d)", "'c'", true),
        ("f(a", "end of input", false),
        ("f(a, b", "end of input", true),
        ("f(g(a) b)", "'b'", true),
        ("f(,)", "','", false),
        ("f(TABLE(t) x)", "'x'", true),
        ("f(SELECT 1)", "'1'", true),
        ("f(SELECT 1, 2)", "'1'", true),
        ("f(a, SELECT 1)", "'1'", true),
        ("STREAM(a b)", "'b'", false),
        ("STREAM(a.b c)", "'c'", false),
        ("STREAM(g(1) 2)", "'2'", false),
        ("STREAM(SELECT 1)", "'1'", false),
        ("STREAM(SELECT 1, 2)", "'1'", false),
        ("STREAM(a, SELECT 1)", "'1'", true),
        ("STREAM(a, b c)", "'c'", true),
        ("STREAM(1 2)", "'2'", true),
        ("STREAM(a + 1 b)", "'b'", true),
    ] {
        let sql = format!("SELECT * FROM {call}");
        for version in ["4.2.0", "4.3.0"] {
            let message = parse_statement(&sql, &options(version))
                .expect_err(&sql)
                .error
                .message()
                .to_owned();
            assert!(
                message.contains(&format!("at or near {token}")),
                "{version} {sql}: {message}"
            );
            assert_eq!(
                message.contains("extra input"),
                extra,
                "{version} {sql}: {message}"
            );
        }
    }
    for sql in [
        "SELECT * FROM f(SELECT -1)",
        "SELECT * FROM STREAM(SELECT)",
        "SELECT * FROM STREAM IDENTIFIER('t')",
    ] {
        parse_statement(sql, &options("4.3.0")).expect(sql);
    }
}

/// A wrong column list after a table alias: Spark 4.3 points at its `(`, 4.2 at the token inside,
/// and both do the latter after `VALUES`, `UNNEST`, `IDENTIFIER(..)` and `STREAM(..)`. From runs
/// of Spark 4.2.0 and 4.3.0.
#[test]
fn a_wrong_alias_column_list_is_reported_where_spark_does() {
    let start = |sql: &str, version: &str| {
        parse_statement(sql, &options(version))
            .expect_err(sql)
            .span
            .start
    };
    for (relation, paren, inner) in [
        ("range(1) TABLESAMPLE (1 ROWS)", 35, 36),
        ("range(1) x (1)", 25, 26),
        ("range(1) AS (1)", 26, 27),
        ("t x (1)", 18, 19),
        ("t x (1) WHERE a", 18, 19),
        ("t x (a, 1)", 18, 22),
        ("t AS (1)", 19, 20),
        ("t VERSION AS OF 1 x (1)", 34, 35),
        ("t TABLESAMPLE (1 ROWS) x (1)", 39, 40),
        ("t JOIN u x (1)", 25, 26),
        ("(t JOIN u) x (1)", 27, 28),
        ("(t) x (a, 1)", 20, 24),
        ("(SELECT 1) AS (1)", 28, 29),
        ("(SELECT * FROM t x (1))", 33, 34),
        ("t, LATERAL (SELECT 1) x (1)", 38, 39),
        ("STREAM src TABLESAMPLE (1 ROWS)", 37, 38),
        ("STREAM src AS (1)", 28, 29),
        // The same place in both.
        ("VALUES (1) AS (1)", 29, 29),
        ("(VALUES (1)) x (1)", 30, 30),
        ("(VALUES (1) x (1))", 29, 29),
        ("IDENTIFIER('t') x (1)", 33, 33),
        ("STREAM(src) AS (1)", 30, 30),
        ("STREAM(range(1)) x (1)", 34, 34),
    ] {
        let sql = format!("SELECT * FROM {relation}");
        assert_eq!(start(&sql, "4.3.0"), paren, "4.3.0: {sql}");
        assert_eq!(start(&sql, "4.2.0"), inner, "4.2.0: {sql}");
    }
    assert_eq!(
        start("SELECT * FROM UNNEST(array(1)) x (a, 1)", "4.3.0"),
        37
    );
}
