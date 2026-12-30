// SPDX-License-Identifier: Apache-2.0
//! The statement classifier against its goldens
//! (`tests/fixtures/statement-classes.tsv`): every line's statement parses,
//! has the branch its label names and the class it expects; and every
//! `Statement` variant and every parser branch the classifier
//! distinguishes (the variants of the sub-kinds it looks at, and the
//! `TEMPORARY`/`GLOBAL` flags) has at least one golden, read from
//! `src/ast.rs` so a new variant fails here until it has one.
#![expect(clippy::panic, reason = "test code")]

use std::collections::BTreeSet;

use krishiv_sql::ast::Statement;
use krishiv_sql::{
    ExplainKind, ParserOptions, StatementClass, classify, explain_kind, needs_cluster_manage,
    parse_statement, statement_queries, statement_reads,
};

const GOLDENS: &str = include_str!("fixtures/statement-classes.tsv");
const AST: &str = concat!(
    include_str!("../src/ast.rs"),
    include_str!("../src/ast/ddl_nodes.rs"),
    include_str!("../src/ast/query_nodes.rs"),
    include_str!("../src/ast/delta_nodes.rs"),
);

/// The sub-enums the classifier (or the read listing) branches on, by the
/// statement variant that holds them.
const BRANCHES: &[(&str, &str)] = &[
    ("Explain", "ExplainMode"),
    ("Set", "SetKind"),
    ("SetVariable", "SetVariableKind"),
    ("Show", "ShowKind"),
    ("Describe", "DescribeKind"),
    ("Cache", "CacheKind"),
    ("Refresh", "RefreshKind"),
    ("AlterTable", "AlterTableAction"),
    ("AlterView", "AlterViewAction"),
    ("AlterNamespace", "AlterNamespaceAction"),
    ("Merge", "MergeSource"),
    ("DeltaCommand", "DeltaCommand"),
];

/// Flag branches: the label and the field that must be `true`.
const FLAGS: &[&str] = &[
    "CreateTable::temporary",
    "CreatePermanentView::temporary",
    "CreatePermanentView::global",
];

/// Branches `parse_statement` never returns, with the statement that
/// reaches them and the error class it fails with instead: they stay
/// classified (the match is exhaustive), and the test checks they are still
/// rejected, so one that becomes reachable needs a golden.
const UNREACHABLE: &[(&str, &str, &str)] = &[(
    "AlterNamespace::DefaultCollation",
    "ALTER SCHEMA d DEFAULT COLLATION UTF8_LCASE",
    "UNSUPPORTED_FEATURE.SCHEMA_LEVEL_COLLATIONS",
)];

/// The variant names of `pub enum name` in `src/ast.rs`.
fn variants(name: &str) -> Vec<String> {
    let head = format!("pub enum {name} {{");
    let start = AST.find(&head).unwrap_or_else(|| panic!("no enum {name}"));
    let mut out = Vec::new();
    for line in AST[start + head.len()..].lines() {
        if line == "}" {
            break;
        }
        // Variants sit at one indent level; fields and docs do not start
        // with a capital at that level.
        let Some(rest) = line.strip_prefix("    ") else {
            continue;
        };
        if rest.starts_with(' ') {
            continue;
        }
        let ident: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if ident.starts_with(|c: char| c.is_ascii_uppercase()) {
            out.push(ident);
        }
    }
    assert!(!out.is_empty(), "enum {name} has no variants");
    out
}

fn parse_class(name: &str) -> StatementClass {
    const ALL: [StatementClass; 5] = [
        StatementClass::Read,
        StatementClass::Write,
        StatementClass::Ddl,
        StatementClass::Session,
        StatementClass::Admin,
    ];
    ALL.into_iter()
        .find(|c| c.name() == name)
        .unwrap_or_else(|| panic!("unknown class {name}"))
}

/// Whether the parsed `debug` text has the branch `label` names.
fn has_branch(debug: &str, label: &str) -> bool {
    let (top, sub) = label
        .split_once("::")
        .map_or((label, None), |(t, s)| (t, Some(s)));
    if !debug.starts_with(&format!("{top}(")) {
        return false;
    }
    let Some(sub) = sub else {
        return true;
    };
    // A Delta command's sub-kind is the variant inside it.
    if top == "DeltaCommand" {
        return debug.starts_with(&format!("{top}({sub}"));
    }
    if FLAGS.contains(&label) {
        return debug.contains(&format!("{sub}: true"));
    }
    // The sub-kind is the value of the statement's field that holds it.
    let field = match top {
        "Explain" => "mode: ",
        "Merge" => "source: ",
        "AlterTable" | "AlterView" | "AlterNamespace" => "action: ",
        _ => "kind: ",
    };
    let at = debug
        .find(field)
        .unwrap_or_else(|| panic!("{label}: no {field} in {debug}"));
    let rest = &debug[at + field.len()..];
    rest.starts_with(sub)
        && !rest[sub.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
}

fn goldens() -> Vec<(&'static str, StatementClass, &'static str)> {
    GOLDENS
        .lines()
        .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
        .map(|l| {
            let mut f = l.split('\t');
            let (Some(label), Some(class), Some(sql), None) =
                (f.next(), f.next(), f.next(), f.next())
            else {
                panic!("bad golden line: {l}");
            };
            (label, parse_class(class), sql)
        })
        .collect()
}

#[test]
fn every_golden_has_its_branch_and_class() {
    let default = ParserOptions::default();
    let spark_4_3 = ParserOptions {
        spark_4_3_grammar: true,
        ..ParserOptions::default()
    };
    let mut failures = Vec::new();
    for (label, class, sql) in goldens() {
        // Auto CDC is Spark 4.3 syntax.
        let options = if sql.contains("AUTO CDC") {
            &spark_4_3
        } else {
            &default
        };
        // delta-spark's statements parse only with its grammar on.
        let delta = ParserOptions {
            delta_grammar: true,
            ..*options
        };
        let opts = if label.starts_with("DeltaCommand") {
            &delta
        } else {
            options
        };
        let statement = match parse_statement(sql, opts) {
            Ok(s) => s,
            Err(e) => {
                failures.push(format!("{label}: {sql}: {}", e.error));
                continue;
            }
        };
        let debug = format!("{statement:?}");
        if !has_branch(&debug, label) {
            failures.push(format!("{label}: {sql} parsed as {debug}"));
        }
        let got = classify(&statement);
        if got != class {
            failures.push(format!("{label}: {sql}: {got}, expected {class}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn every_statement_variant_and_branch_has_a_golden() {
    let labels: BTreeSet<&str> = goldens().iter().map(|(l, _, _)| *l).collect();
    let tops: BTreeSet<&str> = labels
        .iter()
        .map(|l| l.split_once("::").map_or(*l, |(t, _)| t))
        .collect();
    let mut missing = Vec::new();
    for v in variants("Statement") {
        if !tops.contains(v.as_str()) {
            missing.push(v);
        }
    }
    for (top, sub_enum) in BRANCHES {
        for v in variants(sub_enum) {
            let label = format!("{top}::{v}");
            if !labels.contains(label.as_str()) {
                missing.push(label);
            }
        }
    }
    let options = ParserOptions::default();
    for (label, sql, class) in UNREACHABLE {
        let e = parse_statement(sql, &options).unwrap_err();
        assert_eq!(e.error.error_class().name(), *class, "{label}: {sql}");
        assert!(
            !labels.contains(label),
            "{label} has a golden: drop it from UNREACHABLE"
        );
    }
    let unreachable: BTreeSet<&str> = UNREACHABLE.iter().map(|(l, _, _)| *l).collect();
    missing.retain(|l| !unreachable.contains(l.as_str()));
    for flag in FLAGS {
        if !labels.contains(flag) {
            missing.push((*flag).to_owned());
        }
    }
    assert!(missing.is_empty(), "branches without a golden: {missing:?}");
}

#[test]
fn every_class_is_reachable_and_named() {
    let classes: BTreeSet<StatementClass> = goldens().iter().map(|(_, c, _)| *c).collect();
    assert_eq!(classes.len(), 5);
    for c in classes {
        assert_eq!(parse_class(c.name()), c);
        assert_eq!(c.to_string(), c.name());
    }
}

#[test]
fn several_statements_are_a_parse_error_never_a_partial_run() {
    let options = ParserOptions::default();
    for sql in [
        "SELECT 1; DROP TABLE t",
        "SELECT 1 ; INSERT INTO t SELECT 1",
        "SET a = b; DROP DATABASE d",
    ] {
        let e = parse_statement(sql, &options).unwrap_err();
        assert_eq!(e.error.error_class().name(), "PARSE_SYNTAX_ERROR", "{sql}");
    }
}

#[test]
fn explain_kind_and_statement_queries() {
    let options = ParserOptions::default();
    let parse = |sql: &str| parse_statement(sql, &options).unwrap();
    assert_eq!(explain_kind(&parse("SELECT 1")), None);
    assert_eq!(
        explain_kind(&parse("EXPLAIN SELECT 1")),
        Some(ExplainKind::Plan)
    );
    assert_eq!(
        explain_kind(&parse("EXPLAIN ANALYZE SELECT 1")),
        Some(ExplainKind::Analyze)
    );
    // `EXPLAIN FORMAT JSON` shows the analysis without running anything.
    assert_eq!(
        explain_kind(&parse("EXPLAIN FORMAT JSON INSERT INTO t SELECT 1")),
        Some(ExplainKind::Plan)
    );
    let count = |sql: &str| statement_queries(&parse(sql)).map(|q| q.len());
    for (sql, n) in [
        ("SELECT 1", Some(1)),
        ("EXPLAIN SELECT 1", Some(1)),
        ("CREATE TEMPORARY VIEW v AS SELECT 1", Some(1)),
        ("CREATE TABLE t AS SELECT 1", Some(1)),
        ("CREATE TABLE t (a INT)", Some(0)),
        ("CREATE VIEW db.v AS SELECT 1", Some(1)),
        ("SET VAR (v) = (SELECT 1)", Some(1)),
        ("SET VAR v = 1", None),
        ("DECLARE v INT", Some(0)),
        ("DECLARE v INT DEFAULT 1", None),
        ("INSERT INTO t SELECT 1", Some(1)),
        ("FROM s INSERT INTO t SELECT a", None),
        (
            "MERGE INTO t USING (SELECT 1 k) s ON t.k = s.k WHEN MATCHED THEN DELETE",
            Some(1),
        ),
        (
            "MERGE INTO t USING s ON t.k = s.k WHEN MATCHED THEN DELETE",
            Some(0),
        ),
        // A subquery in a MERGE expression fails closed (review m1).
        (
            "MERGE INTO t USING s ON t.k = s.k AND s.k IN (SELECT k FROM x) \
             WHEN MATCHED THEN DELETE",
            None,
        ),
        ("CACHE TABLE c AS SELECT 1", Some(1)),
        ("CACHE TABLE c", Some(0)),
        ("UNCACHE TABLE c", Some(0)),
        ("CLEAR CACHE", Some(0)),
        ("DESCRIBE QUERY SELECT 1", Some(1)),
        ("DESCRIBE TABLE t", Some(0)),
        ("DESCRIBE FUNCTION abs", Some(0)),
        ("DESCRIBE DATABASE d", Some(0)),
        ("ALTER VIEW v AS SELECT 1", Some(1)),
        ("ALTER VIEW v RENAME TO w", Some(0)),
        ("DELETE FROM t", Some(0)),
        ("DELETE FROM t WHERE a = 1", None),
        ("UPDATE t SET a = 1", None),
        ("DROP TABLE t", Some(0)),
    ] {
        assert_eq!(count(sql), n, "{sql}");
    }
    // `EXPLAIN` lists the queries of the statement it explains.
    let Statement::Explain(e) = parse("EXPLAIN INSERT INTO t SELECT 1") else {
        panic!("not an EXPLAIN");
    };
    assert_eq!(statement_queries(&e.statement).map(|q| q.len()), Some(1));
}

/// A subquery anywhere in a MERGE's expressions leaves its reads unknown (`None`), in both entry
/// points: `ON`, a clause condition, an `UPDATE SET` value and an inserted value (review m1).
#[test]
fn merge_subquery_condition_is_partial() {
    let options = ParserOptions::default();
    let parse = |sql: &str| parse_statement(sql, &options).unwrap();
    let head = "MERGE INTO t USING s ON t.k = s.k";
    for sql in [
        "MERGE INTO t USING s ON t.k = (SELECT max(k) FROM x) WHEN MATCHED THEN DELETE".to_owned(),
        format!("{head} WHEN MATCHED AND EXISTS (SELECT 1 FROM x) THEN DELETE"),
        format!("{head} WHEN MATCHED THEN UPDATE SET v = (SELECT max(v) FROM x)"),
        format!("{head} WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, (SELECT 1 FROM x))"),
        format!("{head} WHEN NOT MATCHED BY SOURCE AND t.k IN (SELECT k FROM x) THEN DELETE"),
        format!("EXPLAIN {head} WHEN MATCHED AND EXISTS (SELECT 1 FROM x) THEN DELETE"),
    ] {
        let statement = parse(&sql);
        assert!(statement_queries(&statement).is_none(), "{sql}");
        assert!(statement_reads(&statement).is_none(), "{sql}");
    }
    // `INSERT ... REPLACE WHERE|ON` with a subquery fails closed in both entry points too (review m3);
    // without one, both list the inserted query.
    for (sql, n) in [
        (
            "INSERT INTO t REPLACE WHERE k IN (SELECT k FROM x) SELECT * FROM s",
            None,
        ),
        (
            "INSERT INTO t REPLACE ON t.k = (SELECT max(k) FROM x) SELECT * FROM s",
            None,
        ),
        ("INSERT INTO t REPLACE WHERE k > 0 SELECT * FROM s", Some(1)),
    ] {
        let statement = parse(sql);
        assert_eq!(statement_queries(&statement).map(|q| q.len()), n, "{sql}");
        assert_eq!(statement_reads(&statement).map(|q| q.len()), n, "{sql}");
    }
    // A valid MERGE without subqueries keeps its source query.
    let plain = parse(&format!(
        "{head} WHEN MATCHED AND s.v > 0 THEN UPDATE SET v = s.v + 1 \
         WHEN NOT MATCHED THEN INSERT *"
    ));
    assert_eq!(statement_reads(&plain).map(|r| r.len()), Some(0));
}

/// The reads of a statement whose reads are not whole queries but are local (design §3.2): the
/// queries are built from the statement's own expressions.
#[test]
fn statement_reads_cover_the_local_shapes() {
    let options = ParserOptions::default();
    let count =
        |sql: &str| statement_reads(&parse_statement(sql, &options).unwrap()).map(|r| r.len());
    for (sql, n) in [
        ("SELECT 1", Some(1)),
        (
            "FROM s INSERT INTO t SELECT a INSERT INTO u SELECT b WHERE a > 0",
            Some(2),
        ),
        ("UPDATE t SET a = 1", Some(2)),
        (
            "UPDATE t AS x SET a = (SELECT max(b) FROM s), b = DEFAULT WHERE x.k IN (SELECT k FROM s)",
            Some(3),
        ),
        // A run analyzes `SELECT 1 FROM t` (review m1).
        ("DELETE FROM t", Some(1)),
        ("DELETE FROM t WHERE k IN (SELECT k FROM s)", Some(1)),
        (
            "EXPLAIN DELETE FROM t WHERE k IN (SELECT k FROM s)",
            Some(1),
        ),
        (
            "INSERT INTO t REPLACE WHERE k IN (SELECT k FROM s) SELECT * FROM s",
            None,
        ),
        ("EXECUTE IMMEDIATE 'SELECT 1'", None),
        ("SET VAR v = (SELECT 1)", None),
        ("DECLARE v INT DEFAULT (SELECT 1)", None),
    ] {
        assert_eq!(count(sql), n, "{sql}");
    }
}

/// Dynamic SQL needs no `Manage` on the cluster wherever it stands (review B1, design §4 N3 decisions),
/// though its reported class is `ADMIN`; literal text needs what the statement it holds needs.
#[test]
fn dynamic_sql_needs_no_cluster_manage() {
    let options = ParserOptions::default();
    let parse = |sql: &str| parse_statement(sql, &options).unwrap();
    for (sql, manage) in [
        ("EXECUTE IMMEDIATE stmt", false),
        (
            "BEGIN DECLARE s STRING DEFAULT 'SELECT 1'; EXECUTE IMMEDIATE s; END",
            false,
        ),
        ("EXPLAIN ANALYZE EXECUTE IMMEDIATE stmt", false),
        (
            "EXECUTE IMMEDIATE 'SELECT 1 AS IDENTIFIER(:s ''.'' :c)' USING 'd' AS s, 'c' AS c",
            false,
        ),
        ("EXECUTE IMMEDIATE 'SELEC 1'", false),
        ("EXECUTE IMMEDIATE 'CLEAR CACHE'", true),
        ("BEGIN EXECUTE IMMEDIATE 'CLEAR CACHE'; END", true),
        (
            "BEGIN EXECUTE IMMEDIATE stmt; ADD JAR '/tmp/a.jar'; END",
            true,
        ),
        ("CLEAR CACHE", true),
        ("SELECT 1", false),
    ] {
        let statement = parse(sql);
        assert_eq!(needs_cluster_manage(&statement, &options), manage, "{sql}");
        // Each statement here but the plain query is reported `ADMIN`.
        if sql != "SELECT 1" {
            assert_eq!(
                krishiv_sql::classify_with(&statement, &options),
                StatementClass::Admin,
                "{sql}"
            );
        }
    }
}

#[test]
fn replacing_a_materialized_view_asks_for_drop() {
    let privileges = |sql: &str| {
        let statement = parse_statement(sql, &krishiv_sql::ParserOptions::default()).expect(sql);
        format!("{:?}", krishiv_sql::statement_targets(&statement))
    };
    assert!(privileges("CREATE OR REPLACE MATERIALIZED VIEW mv AS SELECT 1").contains("Drop"));
    assert!(!privileges("CREATE MATERIALIZED VIEW mv AS SELECT 1").contains("Drop"));
}

/// A bare `DEFAULT` in the select list of an `INSERT` reads nothing: the reads see a `NULL`.
#[test]
fn an_insert_select_default_reads_as_null() {
    use krishiv_sql::ast::{ExprKind, Literal, SetExprKind};
    let statement =
        parse_statement("INSERT INTO t SELECT 5, DEFAULT", &ParserOptions::default()).unwrap();
    let reads = statement_reads(&statement).expect("reads");
    let SetExprKind::Select(select) = &reads[0].body.kind else {
        panic!("a select");
    };
    assert!(matches!(
        select.projection[1].expr.kind,
        ExprKind::Literal(Literal::Null)
    ));
}

/// An Auto CDC flow reads its keys and every column its target keeps, not only the columns of its
/// expressions: a grant on a few columns must not let a flow copy the others.
#[test]
fn an_auto_cdc_flow_reads_its_keys_and_the_columns_it_copies() {
    use krishiv_sql::ast::{ExprKind, SetExprKind};
    let options = ParserOptions {
        spark_4_3_grammar: true,
        ..ParserOptions::default()
    };
    for (clauses, expected) in [
        ("SEQUENCE BY ts", "ts, id, *"),
        (
            "APPLY AS DELETE WHEN gone SEQUENCE BY ts COLUMNS (id, v)",
            "gone, ts, id, id, v",
        ),
        (
            "SEQUENCE BY ts COLUMNS * EXCEPT (w)",
            "ts, id, * EXCEPT (w)",
        ),
        (
            "SEQUENCE BY ts COLUMNS (id, v) STORED AS SCD TYPE 2 TRACK HISTORY ON (h)",
            "ts, id, id, v, h",
        ),
    ] {
        for head in [
            "CREATE FLOW f AS AUTO CDC INTO t",
            "CREATE STREAMING TABLE t FLOW AUTO CDC",
        ] {
            let sql = format!("{head} FROM STREAM src KEYS (id) {clauses}");
            let statement = parse_statement(&sql, &options).expect(&sql);
            let reads = statement_reads(&statement).expect("reads");
            let [read] = reads.as_slice() else {
                panic!("one read: {sql}");
            };
            let SetExprKind::Select(select) = &read.body.kind else {
                panic!("a select: {sql}");
            };
            let items: Vec<String> = select
                .projection
                .iter()
                .map(|item| match &item.expr.kind {
                    ExprKind::Column(parts) => parts[0].value.clone(),
                    ExprKind::Wildcard { except, .. } if except.is_empty() => "*".to_owned(),
                    ExprKind::Wildcard { except, .. } => {
                        let names: Vec<&str> =
                            except.iter().map(|n| n.parts[0].value.as_str()).collect();
                        format!("* EXCEPT ({})", names.join(", "))
                    }
                    other => panic!("{sql}: {other:?}"),
                })
                .collect();
            assert_eq!(items.join(", "), expected, "{sql}");
        }
    }
}

/// `MERGE WITH SCHEMA EVOLUTION INTO` parses, and only it sets the flag.
#[test]
fn merge_with_schema_evolution_sets_the_flag() {
    for (head, expected) in [
        ("MERGE INTO", false),
        ("MERGE WITH SCHEMA EVOLUTION INTO", true),
    ] {
        let sql = format!("{head} t USING s ON t.k = s.k WHEN MATCHED THEN UPDATE SET *");
        let parsed = krishiv_sql::parse_statement(&sql, &krishiv_sql::ParserOptions::default());
        match parsed {
            Ok(krishiv_sql::ast::Statement::Merge(m)) => {
                assert_eq!(m.with_schema_evolution, expected, "{sql}");
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
}
