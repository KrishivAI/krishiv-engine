// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE` and `REORG TABLE .. APPLY (PURGE)` (Delta Lake's grammar; what each form does is in
//! `tests/fixtures/delta-4.4.1/OPTIMIZE.json`). Statements Spark parses are unchanged.
#![expect(clippy::panic, reason = "test code")]

use krishiv_common::error::ErrorClass;
use krishiv_sql::ast::{DdlName, Statement};
use krishiv_sql::{ParserOptions, StatementClass, classify, parse_statement};

fn parse(sql: &str) -> Statement {
    parse_statement(sql, &ParserOptions::default()).unwrap_or_else(|e| panic!("{sql}: {}", e.error))
}

fn parts(name: &DdlName) -> String {
    match name {
        DdlName::Parts(n) => join(n),
        other => panic!("{other:?}"),
    }
}

fn join(n: &krishiv_sql::ast::ObjectName) -> String {
    let parts: Vec<&str> = n.parts.iter().map(|p| p.value.as_str()).collect();
    parts.join("|")
}

#[test]
fn optimize_forms() {
    for (sql, table, full, filter, zorder) in [
        ("OPTIMIZE t", "t", false, None, vec![]),
        ("optimize c.s.t;", "c|s|t", false, None, vec![]),
        ("OPTIMIZE delta.`/a/b`", "delta|/a/b", false, None, vec![]),
        ("OPTIMIZE '/a/b'", "delta|/a/b", false, None, vec![]),
        ("OPTIMIZE t FULL", "t", true, None, vec![]),
        (
            "OPTIMIZE t WHERE p = 1 AND q > 'a'",
            "t",
            false,
            Some("p = 1 AND q > 'a'"),
            vec![],
        ),
        (
            "OPTIMIZE t ZORDER BY (a, s.b)",
            "t",
            false,
            None,
            vec!["a", "s|b"],
        ),
        (
            "OPTIMIZE t ZORDER BY a, b",
            "t",
            false,
            None,
            vec!["a", "b"],
        ),
        (
            "OPTIMIZE t FULL WHERE p = 1 ZORDER BY (a)",
            "t",
            true,
            Some("p = 1"),
            vec!["a"],
        ),
        ("OPTIMIZE optimize", "optimize", false, None, vec![]),
    ] {
        let Statement::Optimize(o) = parse(sql) else {
            panic!("{sql}")
        };
        assert_eq!(parts(&o.table), table, "{sql}");
        assert_eq!(o.full, full, "{sql}");
        assert_eq!(
            o.where_clause.as_ref().map(|e| e.span.text(sql)),
            filter,
            "{sql}"
        );
        assert_eq!(
            o.zorder_by.iter().map(join).collect::<Vec<_>>(),
            zorder,
            "{sql}"
        );
        assert_eq!(o.span.text(sql), sql.trim_end_matches(';'), "{sql}");
        assert_eq!(
            classify(&Statement::Optimize(o)),
            StatementClass::Write,
            "{sql}"
        );
    }
}

#[test]
fn reorg_forms() {
    for (sql, table, filter) in [
        ("REORG TABLE t APPLY (PURGE)", "t", None),
        ("REORG TABLE '/a' APPLY (PURGE)", "delta|/a", None),
        (
            "reorg table s.t where p = 1 apply (purge);",
            "s|t",
            Some("p = 1"),
        ),
    ] {
        let Statement::Reorg(r) = parse(sql) else {
            panic!("{sql}")
        };
        assert_eq!(parts(&r.table), table, "{sql}");
        assert_eq!(
            r.where_clause.as_ref().map(|e| e.span.text(sql)),
            filter,
            "{sql}"
        );
        assert_eq!(
            classify(&Statement::Reorg(r)),
            StatementClass::Write,
            "{sql}"
        );
    }
}

#[test]
fn malformed_forms_are_syntax_errors() {
    for sql in [
        "OPTIMIZE",
        "OPTIMIZE TABLE t",
        "OPTIMIZE t VERSION AS OF 1",
        "OPTIMIZE t WHERE",
        "OPTIMIZE t ZORDER",
        "OPTIMIZE t ZORDER BY",
        "OPTIMIZE t ZORDER BY ()",
        "OPTIMIZE t ZORDER BY (a) WHERE p = 1",
        "REORG t APPLY (PURGE)",
        "REORG TABLE t",
        "REORG TABLE t APPLY",
        "REORG TABLE t APPLY PURGE",
        "REORG TABLE t APPLY ()",
        "EXPLAIN OPTIMIZE t",
        "EXPLAIN REORG TABLE t APPLY (PURGE)",
    ] {
        let e = parse_statement(sql, &ParserOptions::default())
            .map(|s| panic!("{sql} parsed: {s:?}"))
            .unwrap_err();
        assert_eq!(
            e.error.error_class(),
            ErrorClass::ParseSyntaxError,
            "{sql}: {}",
            e.error
        );
    }
}

/// Delta leaves a statement its grammar does not match to Spark's parser, which stops at the first
/// word (delta-spark 4.4.1 run: `OPTIMIZE.json`, `syntax_forms` and `reorg_purge`).
#[test]
fn a_malformed_form_is_refused_at_its_first_word() {
    for (sql, near) in [
        ("OPTIMIZE", "'OPTIMIZE'"),
        ("OPTIMIZE TABLE t", "'OPTIMIZE'"),
        ("OPTIMIZE t VERSION AS OF 1", "'OPTIMIZE'"),
        ("REORG TABLE t", "'REORG'"),
    ] {
        let e = parse_statement(sql, &ParserOptions::default())
            .map(|s| panic!("{sql} parsed: {s:?}"))
            .unwrap_err();
        let parameters = e.error.message_parameters();
        let of = |name: &str| {
            let found = parameters.iter().find(|(k, _)| *k == name);
            found.map(|(_, v)| v.clone())
        };
        assert_eq!(of("error").as_deref(), Some(near), "{sql}");
        assert_eq!(of("hint").as_deref(), Some(""), "{sql}");
    }
}

#[test]
fn spark_statements_are_unchanged() {
    for sql in [
        "SELECT 1 AS optimize, 2 AS reorg, 3 AS zorder",
        "SELECT * FROM optimize zorder",
        "SELECT * FROM reorg",
    ] {
        let s = parse(sql);
        assert!(matches!(s, Statement::Query(_)), "{sql}: {s:?}");
    }
}
