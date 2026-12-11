// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE HISTORY table [LIMIT n]` (Delta Lake's SQL; a Krishiv extension: open Spark reads
//! `HISTORY` as a table name, so these are Krishiv-authored goldens of the syntax). A table named
//! `history` still describes a table.
#![expect(clippy::panic, reason = "test code")]

use krishiv_sql::ast::{DdlName, DescribeKind, Statement};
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

#[test]
fn history_names_a_table_and_an_optional_limit() {
    for (sql, parts, limit) in [
        ("DESCRIBE HISTORY t", vec!["t"], false),
        ("describe history c.s.t limit 5", vec!["c", "s", "t"], true),
        ("DESC HISTORY `a b`;", vec!["a b"], false),
    ] {
        let DescribeKind::History {
            table, limit: l, ..
        } = kind(sql)
        else {
            panic!("{sql}: not a history");
        };
        assert_eq!(name(&table), parts, "{sql}");
        assert_eq!(l.is_some(), limit, "{sql}");
    }
}

#[test]
fn a_table_named_history_is_still_a_table() {
    for sql in [
        "DESCRIBE history",
        "DESCRIBE history.t",
        "DESCRIBE TABLE history",
        "DESCRIBE EXTENDED history",
    ] {
        assert!(
            matches!(kind(sql), DescribeKind::Table { .. }),
            "{sql}: expected a table"
        );
    }
}
