// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE HISTORY table [LIMIT n]` (Delta Lake's SQL; a Krishiv extension: open Spark reads
//! `HISTORY` as a table name, so these are Krishiv-authored goldens of the syntax). A table named
//! `history` still describes a table.
#![expect(clippy::panic, reason = "test code")]

use krishiv_sql::ast::{DdlName, DescribeKind, Expr, ExprKind, Literal, Statement};
use krishiv_sql::{ParserOptions, parse_statement};

fn kind(sql: &str) -> DescribeKind {
    match parse_statement(sql, &ParserOptions::default())
        .unwrap_or_else(|e| panic!("{sql}: {}", e.error))
    {
        Statement::Describe(d) => d.kind,
        other => panic!("{sql}: {other:?}"),
    }
}

fn name(n: &DdlName) -> Vec<String> {
    match n {
        DdlName::Parts(n) => n.parts.iter().map(|p| p.value.clone()).collect(),
        other => panic!("{other:?}"),
    }
}

/// The text of an integer `LIMIT` expression.
fn number(e: &Expr) -> String {
    match &e.kind {
        ExprKind::Literal(Literal::Number { text, .. }) => text.clone(),
        other => panic!("not a number literal: {other:?}"),
    }
}

#[test]
fn history_names_a_table_and_an_optional_limit() {
    for (sql, parts, limit) in [
        ("DESCRIBE HISTORY t", vec!["t"], None),
        (
            "describe history c.s.t limit 5",
            vec!["c", "s", "t"],
            Some("5"),
        ),
        ("DESC HISTORY `a b`;", vec!["a b"], None),
        ("DESCRIBE history c", vec!["c"], None),
    ] {
        let DescribeKind::History {
            table, limit: l, ..
        } = kind(sql)
        else {
            panic!("{sql}: not a history");
        };
        assert_eq!(name(&table), parts, "{sql}");
        assert_eq!(l.as_deref().map(number).as_deref(), limit, "{sql}");
    }
}

#[test]
fn history_takes_a_double_quoted_name_only_when_the_option_is_on() {
    let on = ParserOptions {
        double_quoted_identifiers: true,
        ..ParserOptions::default()
    };
    let Statement::Describe(d) = parse_statement("DESCRIBE HISTORY \"t\" LIMIT 3", &on).unwrap()
    else {
        panic!("not a DESCRIBE");
    };
    let DescribeKind::History { table, limit, .. } = d.kind else {
        panic!("not a history");
    };
    assert_eq!(name(&table), vec!["t"]);
    assert_eq!(limit.as_deref().map(number).as_deref(), Some("3"));
}

#[test]
fn a_table_named_history_is_still_a_table() {
    for sql in [
        "DESCRIBE history",
        "DESCRIBE history.t",
        "DESCRIBE TABLE history",
        "DESCRIBE EXTENDED history",
        // Words after the name that make it no history statement (review F6).
        "DESCRIBE history PARTITION (p = 1)",
        "DESCRIBE EXTENDED history AS JSON",
    ] {
        assert!(
            matches!(kind(sql), DescribeKind::Table { .. }),
            "{sql}: expected a table, got {:?}",
            kind(sql)
        );
    }
}

/// As in Delta's grammar, `DESCRIBE history c` is the history of `c` (Spark: the column `c` of the
/// table `history`; known-differences.md).
#[test]
fn describe_history_name_is_the_history_of_the_name() {
    for sql in ["DESCRIBE history c", "DESCRIBE HISTORY c LIMIT 5"] {
        let DescribeKind::History { table, .. } = kind(sql) else {
            panic!("{sql}: not a history");
        };
        assert_eq!(name(&table), vec!["c"], "{sql}");
    }
}

/// A `history` statement that is no history reading is read again as a table: its error is the
/// table reading's, at the table reading's position (a rewind to the start of the name keeps the
/// parser's full state, review F5), and a depth error of the first attempt is not swallowed.
#[test]
fn a_fallback_reports_the_table_reading_error_and_a_depth_error_stays() {
    let sql = "DESCRIBE history a.b.c LIMIT";
    let first = parse_statement(sql, &ParserOptions::default()).unwrap_err();
    assert_eq!(first.error.error_class().name(), "PARSE_SYNTAX_ERROR");
    assert_eq!(&sql[first.span.start..first.span.end], "LIMIT");

    let deep = format!(
        "DESCRIBE HISTORY t LIMIT {}1{}",
        "(".repeat(5000),
        ")".repeat(5000)
    );
    let e = parse_statement(&deep, &ParserOptions::default()).unwrap_err();
    assert_eq!(e.error.error_class().name(), "FAILED_TO_PARSE_TOO_COMPLEX");
}
