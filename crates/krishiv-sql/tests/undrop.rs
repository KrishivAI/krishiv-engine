// SPDX-License-Identifier: Apache-2.0
//! `UNDROP TABLE|SCHEMA|CATALOG` and `SHOW TABLES|SCHEMAS|CATALOGS DROPPED` (Databricks SQL; a
//! Krishiv extension: open Spark has no such grammar, so these are Krishiv-authored goldens of
//! the syntax and the classes). Statements Spark parses are unchanged.
#![expect(clippy::panic, reason = "test code")]

use krishiv_common::error::ErrorClass;
use krishiv_sql::ast::{DdlName, DroppedKind, ShowKind, Statement};
use krishiv_sql::{ParserOptions, StatementClass, classify, parse_statement};

fn parse(sql: &str) -> Statement {
    parse_statement(sql, &ParserOptions::default()).unwrap_or_else(|e| panic!("{sql}: {}", e.error))
}

fn parts(name: &DdlName) -> Vec<String> {
    match name {
        DdlName::Parts(n) => n.parts.iter().map(|p| p.value.clone()).collect(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn undrop_names_the_object_and_an_optional_id() {
    for (sql, kind, name, id) in [
        ("UNDROP TABLE t", DroppedKind::Table, vec!["t"], None),
        (
            "undrop table c.s.t with id 'a-1';",
            DroppedKind::Table,
            vec!["c", "s", "t"],
            Some("a-1"),
        ),
        (
            "UNDROP SCHEMA c.s",
            DroppedKind::Schema,
            vec!["c", "s"],
            None,
        ),
        (
            "UNDROP TABLE WITH ID 'a-1'",
            DroppedKind::Table,
            vec![],
            Some("a-1"),
        ),
        (
            "UNDROP CATALOG main WITH ID 'x'",
            DroppedKind::Catalog,
            vec!["main"],
            Some("x"),
        ),
    ] {
        let Statement::Undrop(u) = parse(sql) else {
            panic!("{sql}")
        };
        assert_eq!(u.kind, kind, "{sql}");
        assert_eq!(
            u.name.as_ref().map(parts).unwrap_or_default(),
            name,
            "{sql}"
        );
        assert_eq!(u.id.as_deref(), id, "{sql}");
        assert_eq!(
            classify(&Statement::Undrop(u)),
            StatementClass::Ddl,
            "{sql}"
        );
    }
}

#[test]
fn show_dropped_lists_with_an_optional_scope() {
    for (sql, kind, scope, limit) in [
        ("SHOW TABLES DROPPED", DroppedKind::Table, None, None),
        (
            "SHOW TABLES DROPPED IN c.s",
            DroppedKind::Table,
            Some(vec!["c", "s"]),
            None,
        ),
        (
            "SHOW SCHEMAS DROPPED IN c",
            DroppedKind::Schema,
            Some(vec!["c"]),
            None,
        ),
        ("SHOW CATALOGS DROPPED", DroppedKind::Catalog, None, None),
        (
            "SHOW TABLES DROPPED FROM c.s LIMIT 5",
            DroppedKind::Table,
            Some(vec!["c", "s"]),
            Some(5),
        ),
        (
            "SHOW TABLES DROPPED LIMIT 2",
            DroppedKind::Table,
            None,
            Some(2),
        ),
    ] {
        let Statement::ShowDropped(s) = parse(sql) else {
            panic!("{sql}")
        };
        assert_eq!(s.kind, kind, "{sql}");
        assert_eq!(s.limit, limit, "{sql}");
        assert_eq!(
            s.scope.as_ref().map(parts),
            scope.map(|v| v.into_iter().map(str::to_owned).collect()),
            "{sql}"
        );
        assert_eq!(
            classify(&Statement::ShowDropped(s)),
            StatementClass::Read,
            "{sql}"
        );
    }
}

#[test]
fn malformed_forms_are_syntax_errors() {
    for sql in [
        "UNDROP",
        "UNDROP VIEW v",
        "UNDROP TABLE",
        "SHOW TABLES DROPPED LIMIT",
        "SHOW TABLES DROPPED LIMIT x",
        "UNDROP TABLE t WITH ID",
        "UNDROP TABLE t WITH ID 5",
        "UNDROP TABLE t WITH 'a'",
        "SHOW CATALOGS DROPPED IN c",
        "EXPLAIN UNDROP TABLE t",
        "EXPLAIN SHOW TABLES DROPPED",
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

#[test]
fn spark_statements_are_unchanged() {
    for sql in ["SELECT 1 AS undrop, 2 AS dropped", "SELECT * FROM dropped"] {
        let s = parse(sql);
        assert!(matches!(s, Statement::Query(_)), "{sql}: {s:?}");
    }
    for (sql, expect) in [
        ("SHOW TABLES", "tables"),
        ("SHOW SCHEMAS LIKE 'x'", "namespaces"),
        ("SHOW CATALOGS", "catalogs"),
    ] {
        let Statement::Show(show) = parse(sql) else {
            panic!("{sql}: not a SHOW");
        };
        match (&show.kind, expect) {
            (
                ShowKind::Tables {
                    namespace: None,
                    pattern: None,
                    as_json: false,
                    ..
                },
                "tables",
            )
            | (ShowKind::Namespaces { .. }, "namespaces")
            | (ShowKind::Catalogs { pattern: None, .. }, "catalogs") => {}
            _ => panic!("{sql}: {show:?}"),
        }
    }
    // A namespace called `dropped` stays a namespace.
    let Statement::Show(show) = parse("SHOW TABLES IN dropped") else {
        panic!("SHOW TABLES IN dropped is not a SHOW");
    };
    let ShowKind::Tables {
        namespace: Some(namespace),
        pattern: None,
        as_json: false,
        ..
    } = &show.kind
    else {
        panic!("{show:?}");
    };
    assert_eq!(parts(namespace), vec!["dropped".to_owned()], "{show:?}");
}
