// SPDX-License-Identifier: Apache-2.0
//! Parser unit tests for the command statements: `ALTER`, `SHOW`,
//! `DESCRIBE`, `INSERT`, `DELETE`, `UPDATE`, `MERGE`, `TRUNCATE`, `CACHE`,
//! `REFRESH`, `ANALYZE`, `REPAIR`, `ADD`/`LIST` and the full `CREATE`/`DROP
//! VIEW` grammar. Tree shapes (spans included) are `insta` snapshots, one
//! per statement family; errors, spans and re-spacing equality are asserted
//! directly.

use super::*;
use krishiv_common::error::ErrorClass;

mod alter_paths;
mod analyze;
mod namespace_and_row_format;
mod property_keys;

/// The options of a Spark 4.3 session (the grammar of `UNNEST` in `FROM` and `REPLACE` column lists).
fn v43() -> ParserOptions {
    ParserOptions {
        spark_4_3_grammar: true,
        ..ParserOptions::default()
    }
}

/// The tree of `sql`, without Spark's post-parse checks (tree shapes).
fn tree(sql: &str) -> ast::Statement {
    match crate::parser::parse_statement_unchecked(sql, v43()) {
        Ok(s) => s,
        Err(e) => panic!("{sql}: {}", e.error),
    }
}

/// The tree of `sql`, with Spark's post-parse checks.
fn checked(sql: &str) -> ast::Statement {
    match parse_statement(sql, &v43()) {
        Ok(s) => s,
        Err(e) => panic!("{sql}: {}", e.error),
    }
}

/// The written column names of an `INSERT` column list.
fn column_texts(sql: &str, columns: &[ast::ColumnName]) -> Vec<String> {
    columns
        .iter()
        .map(|c| match c {
            ast::ColumnName::Ident(i) => i.span.text(sql).to_owned(),
            other => panic!("{sql}: not a plain column: {other:?}"),
        })
        .collect()
}

/// The written `key = value` pairs of table options.
fn option_texts(sql: &str, options: &[ast::TableOption]) -> Vec<(String, String)> {
    options
        .iter()
        .map(|o| {
            (
                o.key.span.text(sql).to_owned(),
                o.value
                    .as_ref()
                    .map(|v| v.span.text(sql).to_owned())
                    .unwrap_or_default(),
            )
        })
        .collect()
}

fn s(texts: &[&str]) -> Vec<String> {
    texts.iter().map(|t| (*t).to_owned()).collect()
}

fn pairs(texts: &[(&str, &str)]) -> Vec<(String, String)> {
    texts
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn err(sql: &str) -> ParseError {
    parse_statement(sql, &ParserOptions::default()).unwrap_err()
}

/// `sql`'s tokens (comments dropped) joined by a comment and a newline.
fn respaced(sql: &str) -> String {
    tokenize(sql)
        .iter()
        .filter(|t| !t.kind.is_trivia())
        .map(|t| t.span.text(sql))
        .collect::<Vec<_>>()
        .join(" /* x */\n")
}

/// Snapshots of `statements`: each parses, re-parses to an `==` tree with
/// other whitespace and comments, and renders with spans.
fn snapshot_stmts(statements: &[&str]) -> String {
    let mut out = String::new();
    for sql in statements {
        let parsed = tree(sql);
        let again = tree(&respaced(sql));
        assert_eq!(parsed, again, "{sql}");
        use std::fmt::Write as _;
        writeln!(out, "-- {sql}\n{parsed:#?}").unwrap();
    }
    out
}

/// `ALTER TABLE` statements: every action.
#[test]
fn alter_table_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "ALTER TABLE t ADD COLUMN c INT",
        "ALTER TABLE t ADD COLUMNS (a INT COMMENT 'the a', b STRING)",
        "ALTER TABLE t DROP COLUMN c",
        "ALTER TABLE t DROP COLUMNS (a, b)",
        "ALTER TABLE t RENAME COLUMN a TO b",
        "ALTER TABLE t RENAME TO t2",
        "ALTER TABLE t CHANGE a TYPE STRING",
        "ALTER TABLE t CHANGE COLUMN a COMMENT 'the a'",
        "ALTER TABLE t CHANGE a FIRST",
        "ALTER TABLE t CHANGE a AFTER b",
        "ALTER TABLE t CHANGE a SET NOT NULL",
        "ALTER TABLE t CHANGE a DROP NOT NULL",
        "ALTER TABLE t CHANGE COLUMN a a BIGINT",
        "ALTER TABLE t CHANGE a A BIGINT COMMENT 'c' AFTER b",
        "ALTER TABLE t CHANGE comment comment STRING",
        "ALTER TABLE t CHANGE type type STRING FIRST",
        "ALTER TABLE t CHANGE a.b b INT FIRST",
        "ALTER TABLE t ALTER COLUMN a TYPE BIGINT",
        "ALTER TABLE t ALTER a FIRST",
        "ALTER TABLE t ALTER a AFTER b",
        "ALTER TABLE t ALTER COLUMN a COMMENT 'the a'",
        "ALTER TABLE t ALTER a SET NOT NULL",
        "ALTER TABLE t ALTER a DROP NOT NULL",
        "ALTER TABLE t ALTER a SET DEFAULT 1",
        "ALTER TABLE t ALTER a DROP DEFAULT",
        "ALTER TABLE t SET TBLPROPERTIES ('yes' = 'no')",
        "ALTER TABLE t UNSET TBLPROPERTIES ('yes')",
        "ALTER TABLE t UNSET TBLPROPERTIES IF EXISTS ('a', 'b')",
        "ALTER TABLE t SET SERDEPROPERTIES ('yes' = 'no')",
        "ALTER TABLE t SET LOCATION 'loc'",
        "ALTER TABLE t ADD PARTITION (c = 'Us', d = 1)",
        "ALTER TABLE t ADD IF NOT EXISTS PARTITION (c = 'Us') LOCATION 'loc1' PARTITION (d = 2)",
        "ALTER TABLE t DROP PARTITION (c = 'Us')",
        "ALTER TABLE t DROP IF EXISTS PARTITION (c = 'Us'), PARTITION (d = 2) PURGE",
        "ALTER TABLE t PARTITION (c = 'Us') SET SERDEPROPERTIES ('yes' = 'no')",
        "ALTER TABLE t PARTITION (c = 'Us') RENAME TO PARTITION (c = 'Them')",
        "ALTER TABLE t PARTITION (c = 'Us', d = 1) SET LOCATION 'loc2'",
        "ALTER TABLE t RECOVER PARTITIONS",
        "ALTER TABLE IDENTIFIER('ta' || 'b') ADD COLUMN c2 INT",
        "ALTER TABLE IDENTIFIER('tab') RENAME TO IDENTIFIER('tab_renamed')",
    ]));
}

/// `ALTER TABLE` errors, positions and precedence as Spark 4.2 raises them.
#[test]
fn alter_table_errors() {
    let d = ParserOptions::default();
    // A bare `CHANGE` names what the change needs, over the statement.
    let sql = "ALTER TABLE test_change CHANGE a";
    let e = err(sql);
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0035);
    assert_eq!(
        e.error.message_parameters(),
        [(
            "message",
            "ALTER TABLE table CHANGE COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER"
                .to_owned()
        )]
    );
    assert_eq!(e.span.range(), 0..sql.len());
    // A computed column name is rejected at the `(` in the legacy
    // identifier mode, as in Spark.
    let legacy = ParserOptions {
        legacy_identifier_clause: true,
        ..d
    };
    for (sql, at) in [
        ("ALTER TABLE t ADD COLUMN IDENTIFIER('c') INT", 35..36),
        ("ALTER TABLE t DROP COLUMN IDENTIFIER('c')", 36..37),
        ("ALTER TABLE t RENAME COLUMN IDENTIFIER('a') TO b", 38..39),
        (
            "ALTER TABLE t ALTER COLUMN IDENTIFIER('c') COMMENT 'x'",
            37..38,
        ),
    ] {
        let e = parse_statement(sql, &legacy).unwrap_err();
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
        assert_eq!(e.span.range(), at, "{sql}");
    }
    // So is a computed rename target.
    let e = parse_statement("ALTER TABLE t RENAME TO IDENTIFIER('u')", &legacy).unwrap_err();
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    // The same statements parse outside the legacy mode.
    for sql in [
        "ALTER TABLE t ADD COLUMN IDENTIFIER('c') INT",
        "ALTER TABLE t RENAME TO IDENTIFIER('u')",
    ] {
        assert!(parse_statement(sql, &d).is_ok(), "{sql}");
    }
    // Unknown actions fail where they stand (positions from Spark 4.2.0).
    let e = err("ALTER TABLE t SET FOO 'x'");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 18..21);
    let e = err("ALTER TABLE t PARTITION (c = 1) SET FOO 'x'");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 36..39);
    // `RENAME` needs `COLUMN` or `TO`: Spark fails at the column.
    let e = err("ALTER TABLE t RENAME a TO b");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 21..22);
    // Partition specs to drop are comma-separated.
    let e = err("ALTER TABLE t DROP IF EXISTS PARTITION (c = 'Us') PARTITION (d = 2) PURGE");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 50..59);
}

/// What Spark 4.2.0 refuses in `ALTER COLUMN` and in Hive's `CHANGE COLUMN`, over the statement.
#[test]
fn alter_column_refusals() {
    let rename = "Renaming column is not supported in Hive-style ALTER COLUMN, please run RENAME \
                  COLUMN instead.";
    let not_null = "NOT NULL is not supported in Hive-style ALTER COLUMN, please run ALTER \
                    COLUMN ... SET/DROP NOT NULL instead.";
    for (sql, class, message) in [
        (
            "ALTER TABLE t ALTER COLUMN a",
            ErrorClass::LegacyErrorTemp0035,
            "ALTER TABLE table ALTER COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER",
        ),
        (
            "ALTER TABLE t CHANGE COLUMN a b INT",
            ErrorClass::LegacyErrorTemp0034,
            rename,
        ),
        // The rename is refused before `NOT NULL` and before the type is checked.
        (
            "ALTER TABLE t CHANGE a b INT NOT NULL",
            ErrorClass::LegacyErrorTemp0034,
            rename,
        ),
        (
            "ALTER TABLE t CHANGE a b DECIMAL(50, 2)",
            ErrorClass::LegacyErrorTemp0034,
            rename,
        ),
        // The last part of a nested name is what the new name is compared with.
        (
            "ALTER TABLE t CHANGE a.b a INT",
            ErrorClass::LegacyErrorTemp0034,
            rename,
        ),
        (
            "ALTER TABLE t CHANGE a a INT NOT NULL",
            ErrorClass::LegacyErrorTemp0034,
            not_null,
        ),
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), class, "{sql}");
        assert!(e.error.to_string().contains(message), "{sql}: {}", e.error);
        assert_eq!(e.span.range(), 0..sql.len(), "{sql}");
    }
    let sql = "ALTER TABLE t PARTITION (c = 1) CHANGE COLUMN a a INT";
    let e = err(sql);
    assert_eq!(
        e.error.error_class(),
        ErrorClass::InvalidStatementOrClause,
        "{}",
        e.error
    );
    assert_eq!(e.span.range(), 0..sql.len());
    // A name of another case is the same column only for the case-insensitive resolver.
    let sql = "ALTER TABLE t CHANGE a A INT";
    assert!(parse_statement(sql, &ParserOptions::default()).is_ok());
    let sensitive = ParserOptions {
        case_sensitive: true,
        ..ParserOptions::default()
    };
    let e = parse_statement(sql, &sensitive).unwrap_err();
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0034);
}

/// Spark 4.0's list of columns in one `ALTER COLUMN` is not read yet: it is an error, never a change of the first
/// column alone (docs/connectors/iceberg.md says so).
#[test]
fn alter_column_of_several_columns_is_a_syntax_error() {
    for sql in [
        "ALTER TABLE t ALTER COLUMN a TYPE BIGINT, b COMMENT 'x'",
        "ALTER TABLE t ALTER COLUMN a COMMENT 'x', b DROP NOT NULL",
        "ALTER TABLE t ALTER COLUMN a FIRST, b AFTER c",
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
    }
}

/// Property lists: `SET` needs a value for every key and `UNSET` takes
/// none, with Spark 4.2.0's `_LEGACY_ERROR_TEMP_0035` over the statement.
#[test]
fn property_list_shapes() {
    for (sql, message) in [
        (
            "ALTER TABLE t SET TBLPROPERTIES ('a')",
            "Values must be specified for key(s): [a]",
        ),
        (
            "ALTER TABLE t SET TBLPROPERTIES ('a', 'b')",
            "Values must be specified for key(s): [a,b]",
        ),
        (
            "ALTER TABLE t SET TBLPROPERTIES (a.b)",
            "Values must be specified for key(s): [a.b]",
        ),
        (
            "ALTER TABLE t UNSET TBLPROPERTIES ('a', 'b' = 'c')",
            "Values should not be specified for key(s): [b]",
        ),
        (
            "ALTER TABLE t UNSET TBLPROPERTIES IF EXISTS ('a' = '1')",
            "Values should not be specified for key(s): [a]",
        ),
        (
            "ALTER TABLE t SET SERDEPROPERTIES ('a')",
            "Values must be specified for key(s): [a]",
        ),
        (
            "ALTER TABLE t PARTITION (p = 1) SET SERDEPROPERTIES ('a')",
            "Values must be specified for key(s): [a]",
        ),
        (
            "ALTER VIEW v SET TBLPROPERTIES ('a')",
            "Values must be specified for key(s): [a]",
        ),
        (
            "ALTER VIEW v UNSET TBLPROPERTIES ('a' = 'b')",
            "Values should not be specified for key(s): [a]",
        ),
        (
            "ALTER NAMESPACE n SET PROPERTIES ('a')",
            "Values must be specified for key(s): [a]",
        ),
        (
            "CREATE VIEW v TBLPROPERTIES ('a') AS SELECT 1",
            "Values must be specified for key(s): [a]",
        ),
        (
            "CREATE TEMPORARY VIEW v USING parquet OPTIONS ('a')",
            "Values must be specified for key(s): [a]",
        ),
        (
            "CACHE TABLE t OPTIONS ('a') AS SELECT 1",
            "Values must be specified for key(s): [a]",
        ),
    ] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::LegacyErrorTemp0035,
            "{sql}"
        );
        assert_eq!(
            e.error.message_parameters(),
            [("message", message.to_owned())],
            "{sql}"
        );
        assert_eq!(e.span.range(), 0..sql.len(), "{sql}");
    }
    // `INSERT` target options: Spark 4.2.0 spans the target name.
    let sql = "INSERT INTO t WITH ('a') SELECT 1";
    let e = err(sql);
    assert_eq!(
        e.error.error_class(),
        ErrorClass::LegacyErrorTemp0035,
        "{sql}"
    );
    assert_eq!(
        e.error.message_parameters(),
        [(
            "message",
            "Values must be specified for key(s): [a]".to_owned()
        )],
        "{sql}"
    );
    assert_eq!(e.span.range(), 12..13, "{sql}");
    // Schema-level collations are off in Spark 4.2.
    let sql = "ALTER SCHEMA s DEFAULT COLLATION UTF8_LCASE";
    let e = err(sql);
    assert_eq!(
        e.error.error_class(),
        ErrorClass::UnsupportedFeatureSchemaLevelCollations
    );
}

/// `ALTER VIEW` and `ALTER DATABASE|SCHEMA|NAMESPACE` statements.
#[test]
fn alter_view_and_namespace_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "ALTER VIEW v AS SELECT * FROM t",
        "ALTER VIEW v WITH SCHEMA BINDING",
        "ALTER VIEW v WITH SCHEMA EVOLUTION",
        "ALTER VIEW v WITH SCHEMA COMPENSATION",
        "ALTER VIEW v WITH SCHEMA TYPE EVOLUTION",
        "ALTER VIEW v SET TBLPROPERTIES ('yes' = 'no')",
        "ALTER VIEW v UNSET TBLPROPERTIES IF EXISTS ('yes')",
        "ALTER VIEW v RENAME TO v2",
        "ALTER VIEW IDENTIFIER('v') AS VALUES (2)",
        "ALTER SCHEMA s SET PROPERTIES (k = 'v')",
        "ALTER SCHEMA s SET LOCATION 'loc'",
        "ALTER SCHEMA s DEFAULT COLLATION UTF8_LCASE",
        "ALTER DATABASE d SET PROPERTIES (k = 'v')",
        "ALTER NAMESPACE n SET LOCATION 'loc'",
    ]));
    // Unknown actions fail where they stand.
    let e = err("ALTER VIEW v SET FOO 'x'");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    let e = err("ALTER SCHEMA s SET FOO 'x'");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
}

/// `ALTER VIEW v AS? query` (Spark's `alterViewQuery`): without `AS` a query still follows, so
/// `WITH METRICS` starts a CTE and fails at `LANGUAGE` (metric-view golden
/// `parse_alter_view_with_metrics`).
#[test]
fn alter_view_query_without_as() {
    for sql in [
        "ALTER VIEW v SELECT 1",
        "ALTER VIEW v WITH c AS (SELECT 1) SELECT * FROM c",
        // A CTE named `SCHEMA`, and `TABLE t` (Spark 4.2.1, 2026-11-21).
        "ALTER VIEW v WITH SCHEMA AS (SELECT 2 AS x) SELECT x FROM SCHEMA",
        "ALTER VIEW v TABLE t",
    ] {
        let ast::Statement::AlterView(a) = checked(sql) else {
            panic!("{sql}: not an ALTER VIEW");
        };
        assert!(
            matches!(a.action, ast::AlterViewAction::SetQuery { .. }),
            "{sql}"
        );
    }
    let ast::Statement::AlterView(a) = checked("ALTER VIEW v WITH SCHEMA EVOLUTION") else {
        panic!("not an ALTER VIEW");
    };
    assert!(matches!(
        a.action,
        ast::AlterViewAction::SetSchemaBinding(_)
    ));
    let e = err("ALTER VIEW mv WITH METRICS LANGUAGE YAML AS $$version: 0.1$$");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert!(e.error.to_string().contains("'LANGUAGE'"), "{}", e.error);
}

/// The full `CREATE VIEW` grammar: permanent views, and the temporary
/// views the legacy node cannot express.
#[test]
fn create_full_view_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "CREATE VIEW v AS SELECT * FROM t",
        "CREATE OR REPLACE VIEW v AS SELECT 1",
        "CREATE VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE VIEW v (a COMMENT 'the a', b) AS SELECT 1, 2",
        "CREATE VIEW v COMMENT 'the view' TBLPROPERTIES ('p' = 'v') AS SELECT 1",
        "CREATE VIEW v WITH SCHEMA BINDING AS SELECT 1",
        "CREATE VIEW v WITH SCHEMA EVOLUTION AS SELECT 1",
        "CREATE VIEW v WITH SCHEMA COMPENSATION AS SELECT 1",
        "CREATE VIEW v WITH SCHEMA TYPE EVOLUTION AS SELECT 1",
        "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1",
        "CREATE OR REPLACE GLOBAL TEMP VIEW v AS SELECT 1",
        "CREATE TEMPORARY VIEW v USING parquet",
        "CREATE TEMPORARY VIEW v (a INT) USING parquet OPTIONS (k = 'v')",
        "CREATE TEMPORARY VIEW v (e INT) USING parquet",
        "CREATE OR REPLACE TEMPORARY VIEW v (a INT NOT NULL) USING parquet",
        "CREATE VIEW v TBLPROPERTIES ('a' = 'b') COMMENT 'c' AS SELECT 1",
        "CREATE TEMPORARY VIEW v USING org.apache.spark.sql.sources.DDLScanSource OPTIONS (From '1', To '10', Table 'test1')",
        "CREATE TEMPORARY VIEW v DEFAULT COLLATION UNICODE AS SELECT CAST(c1 AS STRING)",
        "CREATE VIEW IDENTIFIER('v') (c1) AS VALUES (1)",
        "CREATE OR REPLACE VIEW IDENTIFIER('v') (c1) AS VALUES (1)",
        "CREATE TEMPORARY VIEW IDENTIFIER('v') (c1) AS VALUES (1)",
        "CREATE VIEW v (IDENTIFIER('c1')) AS VALUES (1)",
        "CREATE VIEW db.v AS SELECT * FROM t",
    ]));
    // Flags and spans.
    let ast::Statement::CreatePermanentView(v) = checked("CREATE VIEW v AS SELECT 1") else {
        panic!("not a full view")
    };
    assert!(!v.or_replace && !v.temporary && !v.global && !v.if_not_exists);
    assert_eq!(
        v.span.text("CREATE VIEW v AS SELECT 1"),
        "CREATE VIEW v AS SELECT 1"
    );
    let ast::Statement::CreatePermanentView(v) =
        checked("CREATE OR REPLACE GLOBAL TEMPORARY VIEW v AS SELECT 1")
    else {
        panic!("not a full view")
    };
    assert!(v.or_replace && v.temporary && v.global);
}

/// `SQL SECURITY INVOKER | DEFINER` on a permanent view (Krishiv's extension, P3-T062 §2.4):
/// among the other clauses in any order; absent (as in every statement Spark parses: the
/// snapshot above has `security: None` throughout) it is `None`. A temporary view has no such
/// clause: there `SQL` is the syntax error it is in Spark.
#[test]
fn view_sql_security() {
    let security = |sql: &str| {
        let ast::Statement::CreatePermanentView(v) = checked(sql) else {
            panic!("not a full view: {sql}")
        };
        v.security
    };
    assert_eq!(security("CREATE VIEW v AS SELECT 1"), None);
    assert_eq!(
        security("CREATE VIEW v SQL SECURITY DEFINER AS SELECT 1"),
        Some(ast::SqlSecurity::Definer)
    );
    assert_eq!(
        security("CREATE OR REPLACE VIEW v (a) COMMENT 'c' SQL SECURITY INVOKER AS SELECT 1"),
        Some(ast::SqlSecurity::Invoker)
    );
    assert_eq!(
        security("CREATE VIEW v sql security definer WITH SCHEMA BINDING AS SELECT 1"),
        Some(ast::SqlSecurity::Definer)
    );
    for sql in [
        "CREATE TEMPORARY VIEW v SQL SECURITY DEFINER AS SELECT 1",
        "CREATE GLOBAL TEMPORARY VIEW v SQL SECURITY INVOKER AS SELECT 1",
        "CREATE VIEW v SQL SECURITY OWNER AS SELECT 1",
        "CREATE VIEW v SQL AS SELECT 1",
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
    }
}

/// Full `CREATE VIEW` errors as Spark 4.2.0 raises them (positions and
/// messages from a Spark 4.2.0 run).
#[test]
fn create_full_view_errors() {
    // Syntax errors: (statement, error text, hint, position).
    for (sql, near, hint, at) in [
        // A datasource view is always temporary.
        (
            "CREATE VIEW v USING parquet AS SELECT 1",
            "'USING'",
            "",
            14..19,
        ),
        ("CREATE VIEW v USING parquet", "'USING'", "", 14..19),
        // `GLOBAL` needs `TEMPORARY`.
        ("CREATE GLOBAL VIEW v AS SELECT 1", "'VIEW'", "", 14..18),
        // A datasource view's name has at most two parts.
        (
            "CREATE TEMPORARY VIEW system.session.v USING parquet",
            "'USING'",
            "",
            39..44,
        ),
        // No query and no provider.
        ("CREATE VIEW v", "end of input", "", 13..13),
        // A column type reads only in a temporary view's typed list: at
        // the type in a permanent view, and as "extra input" in a
        // temporary view whose first column has none.
        ("CREATE VIEW v (a INT) AS SELECT 1", "'INT'", "", 17..20),
        (
            "CREATE VIEW v (a DECIMAL(10, 2)) AS SELECT 1",
            "'DECIMAL'",
            "",
            17..24,
        ),
        (
            "CREATE VIEW v (b, a INT COMMENT 'x') AS SELECT 1, 2",
            "'INT'",
            "",
            20..23,
        ),
        (
            "CREATE TEMPORARY VIEW v (a, b INT) USING parquet",
            "'INT'",
            ": extra input 'INT'",
            30..33,
        ),
        (
            "CREATE TEMPORARY VIEW v (a, b DECIMAL(10, 2)) USING parquet",
            "'DECIMAL'",
            ": extra input 'DECIMAL'",
            30..37,
        ),
        // A typed list needs a type on every column and then `USING`.
        (
            "CREATE TEMPORARY VIEW v (a INT, b) USING parquet",
            "')'",
            "",
            33..34,
        ),
        (
            "CREATE TEMPORARY VIEW v (a INT, b, c INT) USING parquet",
            "','",
            "",
            33..34,
        ),
        (
            "CREATE TEMPORARY VIEW v (a INT) AS SELECT 1",
            "'AS'",
            ": missing 'USING'",
            32..34,
        ),
        (
            "CREATE TEMPORARY VIEW v (a INT) COMMENT 'x' AS SELECT 1",
            "'COMMENT'",
            ": missing 'USING'",
            32..39,
        ),
        // An untyped list is `createView`'s: no `USING`.
        (
            "CREATE TEMPORARY VIEW v (a) USING parquet OPTIONS (path 'x')",
            "'USING'",
            "",
            28..33,
        ),
        // A datasource view takes only `OPTIONS` after its provider.
        (
            "CREATE TEMPORARY VIEW v USING parquet OPTIONS (path 'x') AS SELECT 1",
            "'AS'",
            "",
            57..59,
        ),
        (
            "CREATE TEMPORARY VIEW v USING parquet COMMENT 'c'",
            "'COMMENT'",
            "",
            38..45,
        ),
        (
            "CREATE TEMPORARY VIEW v USING parquet TBLPROPERTIES ('a' = 'b')",
            "'TBLPROPERTIES'",
            "",
            38..51,
        ),
        (
            "CREATE TEMPORARY VIEW v USING parquet WITH SCHEMA BINDING",
            "'WITH'",
            "",
            38..42,
        ),
        (
            "CREATE TEMPORARY VIEW IF NOT EXISTS v USING parquet",
            "'USING'",
            "",
            38..43,
        ),
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
        assert_eq!(
            e.error.message_parameters(),
            [("error", near.to_owned()), ("hint", hint.to_owned())],
            "{sql}"
        );
        assert_eq!(e.span.range(), at, "{sql}");
    }
    // Checks after parsing, over the statement, in Spark's order: a
    // qualified temporary name names its last part and its qualifier.
    let e = err("CREATE TEMPORARY VIEW a.b AS SELECT 1");
    assert_eq!(e.error.error_class(), ErrorClass::InvalidTempObjQualifier);
    assert_eq!(
        e.error.message_parameters(),
        [
            ("objectType", "VIEW".to_owned()),
            ("objectName", "`b`".to_owned()),
            ("qualifier", "`a`".to_owned()),
        ]
    );
    let e = err("CREATE TEMPORARY VIEW db.v USING parquet");
    assert_eq!(e.error.error_class(), ErrorClass::InvalidTempObjQualifier);
    // A global datasource view keeps its database, which Spark rejects.
    let e = err("CREATE GLOBAL TEMPORARY VIEW db.v USING parquet");
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp1292);
    assert_eq!(
        e.error.message_parameters(),
        [("tableIdent", "`db`.`v`".to_owned())]
    );
    // `session` and `system.session` are a temporary view's own: it reads as the one-part view.
    for sql in [
        "CREATE TEMPORARY VIEW session.v AS SELECT 1",
        "CREATE TEMPORARY VIEW system.session.v AS SELECT 1",
    ] {
        assert!(
            matches!(checked(sql), ast::Statement::CreateView(v) if v.name.value == "v"),
            "{sql}"
        );
    }
    checked("CREATE TEMPORARY VIEW session.v USING parquet");
    // `OR REPLACE` with `IF NOT EXISTS` fails on every view, naming the
    // view as written, before the query is checked.
    for (sql, name) in [
        ("CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1", "v"),
        (
            "CREATE OR REPLACE TEMPORARY VIEW IF NOT EXISTS db.v AS SELECT 1",
            "db.v",
        ),
        (
            "CREATE OR REPLACE VIEW IF NOT EXISTS `a b` . v AS SELECT 1",
            "a b.v",
        ),
        (
            "CREATE OR REPLACE VIEW IF NOT EXISTS IDENTIFIER('v') AS SELECT 1",
            "IDENTIFIER('v')",
        ),
        (
            "CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT DATE '2020-02-30'",
            "v",
        ),
        (
            "CREATE OR REPLACE TEMPORARY VIEW IF NOT EXISTS v TBLPROPERTIES ('a' = 'b') AS SELECT 1",
            "v",
        ),
    ] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::CreateViewWithIfNotExistsAndReplace,
            "{sql}"
        );
        assert_eq!(
            e.error.message_parameters(),
            [("viewName", name.to_owned())],
            "{sql}"
        );
        assert_eq!(e.span.range(), 0..sql.len(), "{sql}");
    }
    // `IF NOT EXISTS` on a temporary view, and a temporary qualifier, fail
    // after the query's own checks.
    let e = err("CREATE TEMPORARY VIEW IF NOT EXISTS v AS SELECT 1");
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0053);
    for sql in [
        "CREATE TEMPORARY VIEW IF NOT EXISTS v AS SELECT DATE '2020-02-30'",
        "CREATE TEMPORARY VIEW db.v AS SELECT DATE '2020-02-30'",
    ] {
        assert_eq!(
            err(sql).error.error_class(),
            ErrorClass::InvalidTypedLiteral,
            "{sql}"
        );
    }
    // The other builder checks, over the statement.
    for (sql, class) in [
        (
            "CREATE VIEW v PARTITIONED ON (a) COMMENT 'x' COMMENT 'y' AS SELECT 1",
            ErrorClass::InvalidStatementOrClause,
        ),
        (
            "CREATE OR REPLACE VIEW IF NOT EXISTS v COMMENT 'x' COMMENT 'y' AS SELECT 1",
            ErrorClass::DuplicateClauses,
        ),
        (
            "CREATE VIEW v WITH SCHEMA BINDING WITH SCHEMA EVOLUTION AS SELECT 1",
            ErrorClass::DuplicateClauses,
        ),
        (
            "CREATE TEMPORARY VIEW v TBLPROPERTIES ('a' = 'b') AS SELECT 1",
            ErrorClass::LegacyErrorTemp0035,
        ),
        (
            "CREATE TEMPORARY VIEW v WITH SCHEMA BINDING AS SELECT 1",
            ErrorClass::UnsupportedFeatureTemporaryViewWithSchemaBindingMode,
        ),
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), class, "{sql}");
        assert_eq!(e.span.range(), 0..sql.len(), "{sql}");
    }
    let e = err(
        "CREATE VIEW v DEFAULT COLLATION UTF8_BINARY DEFAULT COLLATION UTF8_BINARY AS SELECT 1",
    );
    assert_eq!(
        e.error.message_parameters(),
        [("clauseName", "DEFAULT COLLATION".to_owned())]
    );
}

/// `WITH SCHEMA ...` with `spark.sql.legacy.viewSchemaBindingMode` off: `FEATURE_NOT_ENABLED` at the clause
/// (golden `view-schema-binding-config`), on `CREATE VIEW` after the query and on `ALTER VIEW`; a temporary view
/// fails on its own check first, and a view without the clause parses.
#[test]
fn schema_binding_needs_the_binding_mode_config() {
    let off = ParserOptions {
        view_schema_binding: false,
        ..ParserOptions::default()
    };
    for (sql, fragment) in [
        (
            "CREATE OR REPLACE VIEW v WITH SCHEMA BINDING AS SELECT 1",
            "WITH SCHEMA BINDING",
        ),
        (
            "CREATE VIEW v WITH SCHEMA TYPE EVOLUTION AS SELECT 1",
            "WITH SCHEMA TYPE EVOLUTION",
        ),
        (
            "CREATE VIEW v COMMENT 'c' WITH SCHEMA COMPENSATION AS SELECT 1",
            "WITH SCHEMA COMPENSATION",
        ),
        (
            "ALTER VIEW v WITH SCHEMA EVOLUTION",
            "WITH SCHEMA EVOLUTION",
        ),
    ] {
        let e = parse_statement(sql, &off).unwrap_err();
        assert_eq!(
            e.error.error_class(),
            ErrorClass::FeatureNotEnabled,
            "{sql}"
        );
        assert_eq!(e.span.text(sql), fragment, "{sql}");
        assert_eq!(
            e.error.message_parameters(),
            [
                ("featureName", "VIEW ... WITH SCHEMA ...".to_owned()),
                (
                    "configKey",
                    "spark.sql.legacy.viewSchemaBindingMode".to_owned()
                ),
                ("configValue", "true".to_owned()),
            ]
        );
        assert!(
            parse_statement(sql, &ParserOptions::default()).is_ok(),
            "{sql}"
        );
    }
    // The query's own errors come first.
    let e = parse_statement(
        "CREATE VIEW v WITH SCHEMA BINDING AS SELECT DATE '2020-02-30'",
        &off,
    )
    .unwrap_err();
    assert_eq!(e.error.error_class(), ErrorClass::InvalidTypedLiteral);
    let e = parse_statement(
        "CREATE TEMPORARY VIEW v WITH SCHEMA BINDING AS SELECT 1",
        &off,
    )
    .unwrap_err();
    assert_eq!(
        e.error.error_class(),
        ErrorClass::UnsupportedFeatureTemporaryViewWithSchemaBindingMode
    );
    assert!(parse_statement("CREATE VIEW v AS SELECT 1", &off).is_ok());
}

/// Full `DROP VIEW` statements: qualified or computed names.
#[test]
fn drop_full_view_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "DROP VIEW a.b",
        "DROP VIEW IF EXISTS a.b.c",
        "DROP VIEW IDENTIFIER('v')",
        "DROP VIEW global_temp.view_3",
    ]));
    let ast::Statement::DropPermanentView(v) = checked("DROP VIEW IF EXISTS a.b") else {
        panic!("not a full drop")
    };
    assert!(v.if_exists);
    assert_eq!(
        v.span.text("DROP VIEW IF EXISTS a.b"),
        "DROP VIEW IF EXISTS a.b"
    );
    // A missing name fails at the end of the input.
    let e = err("DROP VIEW");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 9..9);
}

/// Statement dispatch: the parser reads each ambiguous shape as exactly
/// one statement kind.
#[test]
fn statement_dispatch_disambiguation() {
    // `CREATE OR REPLACE VIEW` is a permanent view, not a table; `CREATE
    // OR REPLACE TABLE` is a table, not a view.
    let ast::Statement::CreatePermanentView(v) = checked("CREATE OR REPLACE VIEW v AS SELECT 1")
    else {
        panic!("not a permanent view")
    };
    assert!(v.or_replace && !v.temporary);
    let ast::Statement::CreateTable(_) = checked("CREATE OR REPLACE TABLE t (a INT)") else {
        panic!("not a table")
    };
    assert!(!matches!(
        checked("CREATE OR REPLACE VIEW v AS SELECT 1"),
        ast::Statement::CreateTable(_)
    ));
    assert!(!matches!(
        checked("CREATE OR REPLACE TABLE t (a INT)"),
        ast::Statement::CreatePermanentView(_)
    ));
    // `CREATE OR REPLACE TEMP VIEW` stays the legacy temporary view, not
    // the full grammar.
    assert!(matches!(
        checked("CREATE OR REPLACE TEMP VIEW v AS SELECT 1"),
        ast::Statement::CreateView(_)
    ));
    // A bare `DROP VIEW v` is the legacy drop; a qualified name is the
    // full grammar.
    assert!(matches!(
        checked("DROP VIEW v"),
        ast::Statement::DropView(_)
    ));
    assert!(!matches!(
        checked("DROP VIEW v"),
        ast::Statement::DropPermanentView(_)
    ));
    assert!(matches!(
        checked("DROP VIEW a.b"),
        ast::Statement::DropPermanentView(_)
    ));
    assert!(!matches!(
        checked("DROP VIEW a.b"),
        ast::Statement::DropView(_)
    ));
    // A `FROM`-led query is a query, not a multi-table insert; a
    // `FROM`-led insert is an insert, not a query.
    assert!(matches!(
        checked("FROM t SELECT a"),
        ast::Statement::Query(_)
    ));
    assert!(!matches!(
        checked("FROM t SELECT a"),
        ast::Statement::Insert(_)
    ));
    assert!(matches!(
        checked("FROM s INSERT INTO a SELECT *"),
        ast::Statement::Insert(_)
    ));
    assert!(!matches!(
        checked("FROM s INSERT INTO a SELECT *"),
        ast::Statement::Query(_)
    ));
    // The same after a `WITH` clause, which every insert clause then sees.
    assert!(matches!(
        checked("WITH r AS (SELECT 1 AS a) FROM r SELECT a"),
        ast::Statement::Query(_)
    ));
    let ast::Statement::Insert(insert) =
        checked("WITH r AS (SELECT 1 AS a) FROM r INSERT INTO t SELECT * INSERT INTO u SELECT a")
    else {
        panic!("a multi-table insert");
    };
    assert!(insert.source.is_some());
    assert_eq!(insert.clauses.len(), 2);
    assert!(insert.clauses.iter().all(|c| c.query.with.is_some()));
}

/// `INSERT` statements: single-table and multi-table.
#[test]
fn insert_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "INSERT INTO t SELECT * FROM s",
        "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO TABLE t SELECT * FROM s",
        "INSERT OVERWRITE TABLE t SELECT * FROM s",
        "INSERT INTO t (a, b) SELECT c, d FROM s",
        "INSERT INTO t PARTITION (c = 'Us', d = 1) SELECT * FROM s",
        "INSERT INTO a PARTITION (a = TIMESTAMP_NTZ '2018-11-17 13:33:33') VALUES (1)",
        "INSERT INTO t BY NAME SELECT * FROM s",
        "INSERT INTO t REPLACE WHERE c > 0 SELECT * FROM s",
        "INSERT INTO t PARTITION (d) BY NAME SELECT * FROM s",
        "INSERT OVERWRITE t PARTITION (d = 1) SELECT * FROM s",
        "INSERT INTO tab (IDENTIFIER('c1')) VALUES (1)",
        "INSERT INTO IDENTIFIER('ta' || 'b') VALUES (1)",
        "INSERT INTO t WITH s AS (SELECT 44 AS col) SELECT * FROM s",
        "INSERT INTO t (SELECT * FROM s)",
        "INSERT INTO t PARTITION (c = 'Us') (a, b) SELECT 1, 2",
        "INSERT OVERWRITE TABLE t PARTITION (c = 'Us') IF NOT EXISTS SELECT 1",
        "INSERT OVERWRITE t PARTITION (c = 'Us') IF NOT EXISTS BY NAME SELECT 1",
        "INSERT INTO t BY NAME REPLACE WHERE c > 0 SELECT 1",
        "INSERT WITH SCHEMA EVOLUTION INTO t SELECT 1",
        "INSERT WITH SCHEMA EVOLUTION OVERWRITE TABLE t SELECT 1",
        "INSERT WITH SCHEMA EVOLUTION INTO t WITH ('a' = '1') SELECT 1",
        "INSERT INTO t WITH ('a' = '1') SELECT 1",
        "INSERT INTO t AS a REPLACE ON a.c1 = s.c1 SELECT * FROM s",
        "INSERT INTO t REPLACE ON c1 = 1 SELECT 1",
        "INSERT INTO t BY NAME REPLACE ON c1 = 1 SELECT 1",
        "INSERT INTO t REPLACE USING (c1) SELECT 1",
        "INSERT INTO t AS a BY NAME REPLACE USING (c1) SELECT 1",
        "FROM s INSERT INTO a SELECT * INSERT INTO b SELECT *",
        "FROM s INSERT OVERWRITE TABLE a SELECT * INSERT INTO b PARTITION (d = 1) SELECT *",
        "FROM s INSERT INTO a SELECT * WHERE x > 1 GROUP BY x INSERT INTO b SELECT 1 ORDER BY 1",
        "FROM s INSERT INTO a SELECT *",
    ]));
    let ast::Statement::Insert(i) = checked("INSERT OVERWRITE TABLE t SELECT * FROM s") else {
        panic!("not an insert")
    };
    assert!(i.source.is_none() && i.clauses.len() == 1 && i.clauses[0].overwrite);
    assert_eq!(
        i.span.text("INSERT OVERWRITE TABLE t SELECT * FROM s"),
        "INSERT OVERWRITE TABLE t SELECT * FROM s"
    );
    let ast::Statement::Insert(i) = checked("FROM s INSERT INTO a SELECT * INSERT INTO b SELECT *")
    else {
        panic!("not an insert")
    };
    assert!(i.source.is_some() && i.clauses.len() == 2 && !i.clauses[1].overwrite);
    // The clause head ends before the query.
    let sql = "INSERT OVERWRITE t PARTITION (c = 'Us') IF NOT EXISTS (a) SELECT 1";
    let ast::Statement::Insert(i) = checked(sql) else {
        panic!("not an insert")
    };
    assert!(i.clauses[0].if_not_exists);
    assert_eq!(
        i.clauses[0].head_span.text(sql),
        "INSERT OVERWRITE t PARTITION (c = 'Us') IF NOT EXISTS (a)"
    );
}

/// `INSERT` errors as Spark 4.2 raises them.
#[test]
fn insert_errors() {
    // Syntax errors at Spark 4.2.0's positions: the target is required;
    // the column list or `BY NAME` follows the partition (and not both);
    // `BY NAME` precedes `REPLACE WHERE`; a multi-table insert body has no
    // `FROM`, set operator or parentheses of its own.
    for (sql, near, at) in [
        ("INSERT INTO SELECT * FROM s", "'*'", 19..20),
        (
            "INSERT INTO t (a) PARTITION (p = 1) SELECT 1",
            "'PARTITION'",
            18..27,
        ),
        ("INSERT INTO t (a, b) BY NAME SELECT 1, 2", "'BY'", 21..23),
        (
            "INSERT OVERWRITE t PARTITION (p=1) (a) IF NOT EXISTS SELECT 1",
            "'IF'",
            39..41,
        ),
        (
            "INSERT INTO t REPLACE WHERE a = 1 BY NAME SELECT 1",
            "'WHERE'",
            22..27,
        ),
        (
            "INSERT INTO t PARTITION (p=1) REPLACE WHERE a = 1 SELECT 1",
            "'REPLACE'",
            30..37,
        ),
        ("FROM s SELECT * FROM s", "'FROM'", 16..20),
        (
            "FROM s INSERT INTO t SELECT a FROM x INSERT INTO u SELECT b",
            "'FROM'",
            30..34,
        ),
        ("FROM s INSERT INTO t SELECT a FROM x", "'FROM'", 30..34),
        ("FROM s INSERT INTO t SELECT a SELECT b", "'SELECT'", 30..36),
        (
            "FROM s INSERT INTO t (SELECT a) INSERT INTO u SELECT b",
            "'('",
            21..22,
        ),
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
        assert_eq!(
            e.error.message_parameters(),
            [("error", near.to_owned()), ("hint", String::new())],
            "{sql}"
        );
        assert_eq!(e.span.range(), at, "{sql}");
    }
    // `IF NOT EXISTS` fails after parsing, over the clause head: on
    // `INTO`, and on `OVERWRITE` with a dynamic partition.
    let sql = "INSERT INTO t PARTITION (p=1) IF NOT EXISTS (a, b) SELECT 1";
    let e = err(sql);
    assert_eq!(e.error.error_class(), ErrorClass::InvalidStatementOrClause);
    assert_eq!(
        e.error.message_parameters(),
        [("operation", "INSERT INTO ... IF NOT EXISTS".to_owned())]
    );
    assert_eq!(
        e.span.text(sql),
        "INSERT INTO t PARTITION (p=1) IF NOT EXISTS (a, b)"
    );
    let sql = "INSERT INTO t PARTITION (p=1) IF NOT EXISTS SELECT 1";
    assert_eq!(
        err(sql).span.text(sql),
        "INSERT INTO t PARTITION (p=1) IF NOT EXISTS"
    );
    let sql = "INSERT OVERWRITE t PARTITION (p) IF NOT EXISTS SELECT 1";
    let e = err(sql);
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0035);
    assert_eq!(
        e.error.message_parameters(),
        [(
            "message",
            "IF NOT EXISTS with dynamic partitions: p".to_owned()
        )]
    );
    assert_eq!(
        e.span.text(sql),
        "INSERT OVERWRITE t PARTITION (p) IF NOT EXISTS"
    );
    // A computed column is rejected at the inner `(` in the legacy mode,
    // as in Spark (whose `: missing ')'` hint this parser does not
    // reproduce; the class and position match).
    let legacy = ParserOptions {
        legacy_identifier_clause: true,
        ..ParserOptions::default()
    };
    let e = parse_statement("INSERT INTO tab (IDENTIFIER('c1')) VALUES (1)", &legacy).unwrap_err();
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 27..28);
    // `BY NAME REPLACE WHERE` parses (Spark's order).
    let ast::Statement::Insert(i) =
        checked("INSERT INTO t BY NAME REPLACE WHERE c > 0 SELECT * FROM s")
    else {
        panic!("not an insert")
    };
    assert!(i.clauses[0].replace_where.is_some() && i.clauses[0].by_name);
    // `REPLACE ON`, `REPLACE USING`, `WITH SCHEMA EVOLUTION`, aliases and
    // target options parse, keeping `WHERE` apart from `ON`.
    let ast::Statement::Insert(i) = checked("INSERT WITH SCHEMA EVOLUTION INTO t SELECT 1") else {
        panic!("not an insert")
    };
    assert!(i.clauses[0].with_schema_evolution);
    let ast::Statement::Insert(i) =
        checked("INSERT INTO t AS a WITH ('k' = 'v') BY NAME REPLACE ON a.c1 = 1 SELECT 1")
    else {
        panic!("not an insert")
    };
    let c = &i.clauses[0];
    assert!(c.replace_on.is_some() && c.replace_where.is_none());
    assert!(c.by_name && c.target_alias.is_some() && !c.target_options.is_empty());
    let ast::Statement::Insert(i) = checked("INSERT INTO t REPLACE USING (c1) SELECT 1") else {
        panic!("not an insert")
    };
    assert!(i.clauses[0].replace_using.is_some());
    // `REPLACE WHERE` rejects a target alias, as Spark does.
    // The alias is rejected before the options are read.
    for sql in [
        "INSERT INTO t AS a REPLACE WHERE c > 0 SELECT 1",
        "INSERT INTO t a WITH ('k') REPLACE WHERE c > 0 SELECT 1",
    ] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::InsertReplaceWhereTableAliasNotAllowed,
            "{sql}"
        );
    }
}

/// `DELETE`, `UPDATE`, `MERGE` and `TRUNCATE` statements.
#[test]
fn delete_update_merge_truncate_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "DELETE FROM t WHERE 1 = 0",
        "DELETE FROM t",
        "DELETE FROM IDENTIFIER('ta' || 'b') WHERE 1 = 0",
        "UPDATE t SET c1 = 2",
        "UPDATE t SET c1 = 2, c2 = c2 + 1 WHERE c1 > 0",
        "UPDATE t AS x SET x.c1 = 2",
        "UPDATE t x SET x.c1 = 2",
        "UPDATE IDENTIFIER('ta' || 'b') SET c1 = 2",
        "MERGE INTO t AS x USING s AS y ON x.c1 = y.c1 WHEN MATCHED THEN UPDATE SET c1 = 3",
        "MERGE INTO t USING s ON t.c1 = s.c1 WHEN MATCHED THEN DELETE",
        "MERGE INTO t USING (SELECT * FROM s) AS y ON t.c1 = y.c1 WHEN NOT MATCHED THEN INSERT *",
        "MERGE INTO t USING s ON t.c1 = s.c1 WHEN NOT MATCHED BY TARGET AND s.c2 > 0 THEN INSERT (c1, c2) VALUES (1, 2)",
        "MERGE INTO t USING s ON t.c1 = s.c1 WHEN NOT MATCHED BY SOURCE THEN UPDATE SET c1 = 0",
        "MERGE INTO IDENTIFIER('ta' || 'b') AS t USING IDENTIFIER('ta' || 'b') AS s ON s.c1 = t.c1 WHEN MATCHED THEN UPDATE SET c1 = 3",
        "TRUNCATE TABLE t",
        "TRUNCATE TABLE IDENTIFIER('ta' || 'b')",
        "TRUNCATE TABLE t PARTITION (c = 'Us')",
    ]));
    let ast::Statement::Update(u) = checked("UPDATE t SET c1 = 2 WHERE c1 > 0") else {
        panic!("not an update")
    };
    assert_eq!(u.assignments.len(), 1);
    assert!(u.where_clause.is_some());
    assert_eq!(
        u.span.text("UPDATE t SET c1 = 2 WHERE c1 > 0"),
        "UPDATE t SET c1 = 2 WHERE c1 > 0"
    );
}

/// `DELETE`, `UPDATE`, `MERGE` and `TRUNCATE` errors.
#[test]
fn delete_update_merge_truncate_errors() {
    // `MERGE` needs at least one `WHEN` clause: Spark's builder rejects it
    // over the statement.
    let sql = "MERGE INTO t USING s ON t.c1 = s.c1";
    let e = err(sql);
    assert_eq!(e.error.error_class(), ErrorClass::MergeWithoutWhen);
    assert_eq!(e.span.range(), 0..sql.len());
    // An `INSERT` whose value count differs from its column count (Spark 4.2.0 + delta-spark
    // 4.4.1 run: `MERGE_INSERT_VALUE_COUNT_MISMATCH`, 21S01, over the statement).
    for (sql, actual, expected) in [
        (
            "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id)",
            "1",
            "2",
        ),
        (
            "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id, s.v)",
            "2",
            "1",
        ),
    ] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::MergeInsertValueCountMismatch,
            "{sql}"
        );
        assert_eq!(e.error.sql_state(), Some("21S01"));
        assert_eq!(
            e.error.to_string(),
            format!(
                "[MERGE_INSERT_VALUE_COUNT_MISMATCH] The number of provided values ({actual}) must \
                 match the number of expected columns ({expected}) in the INSERT clause of MERGE. \
                 SQLSTATE: 21S01"
            ),
            "{sql}"
        );
        assert_eq!(e.span.range(), 0..sql.len(), "{sql}");
    }
    // Syntax errors at Spark 4.2.0's positions, with its "missing" hints.
    for (sql, near, hint, at) in [
        (
            "MERGE INTO t USING s ON true WHEN SOMETIMES THEN DELETE",
            "'SOMETIMES'",
            "",
            34..43,
        ),
        (
            "MERGE INTO t USING s ON true WHEN MATCHED THEN UPSERT",
            "'UPSERT'",
            "",
            47..53,
        ),
        // `UPDATE SET *` only after `WHEN MATCHED`, and alone.
        (
            "MERGE INTO t USING s ON t.a = s.a WHEN NOT MATCHED BY SOURCE THEN UPDATE SET *",
            "'*'",
            "",
            77..78,
        ),
        (
            "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN UPDATE SET *, a = 1",
            "','",
            "",
            64..65,
        ),
        // `INSERT ... VALUES` needs its column list.
        (
            "MERGE INTO t USING s ON t.a = s.a WHEN NOT MATCHED THEN INSERT VALUES (s.a)",
            "'VALUES'",
            "",
            63..69,
        ),
        (
            "MERGE INTO t USING s ON t.a = s.a WHEN NOT MATCHED THEN INSERT () VALUES ()",
            "')'",
            "",
            64..65,
        ),
        ("DELETE t", "'t'", ": missing 'FROM'", 7..8),
        ("UPDATE t c1 = 2", "'='", "", 12..13),
        ("TRUNCATE t", "'t'", ": missing 'TABLE'", 9..10),
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
        assert_eq!(
            e.error.message_parameters(),
            [("error", near.to_owned()), ("hint", hint.to_owned())],
            "{sql}"
        );
        assert_eq!(e.span.range(), at, "{sql}");
    }
    // A `MERGE` action Spark's grammar rejects for the `WHEN` kind fails
    // at the action.
    for sql in [
        "MERGE INTO t USING s ON true WHEN MATCHED THEN INSERT *",
        "MERGE INTO t USING s ON true WHEN MATCHED THEN INSERT (c1) VALUES (1)",
        "MERGE INTO t USING s ON true WHEN NOT MATCHED THEN UPDATE SET c1 = 0",
        "MERGE INTO t USING s ON true WHEN NOT MATCHED THEN DELETE",
        "MERGE INTO t USING s ON true WHEN NOT MATCHED BY TARGET THEN UPDATE SET c1 = 0",
        "MERGE INTO t USING s ON true WHEN NOT MATCHED BY TARGET THEN DELETE",
        "MERGE INTO t USING s ON true WHEN NOT MATCHED BY SOURCE THEN INSERT *",
        "MERGE INTO t USING s ON true WHEN NOT MATCHED BY SOURCE THEN INSERT (c1) VALUES (1)",
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
        let action = if sql.contains("UPDATE") {
            "UPDATE"
        } else if sql.contains("DELETE") {
            "DELETE"
        } else {
            "INSERT"
        };
        assert_eq!(e.span.text(sql), action, "{sql}");
    }
}

/// Every `WHEN` kind with every action Spark allows for it.
#[test]
fn merge_action_pairings() {
    use ast::{MergeAction, MergeMatched};
    let action_of = |sql: &str| {
        let ast::Statement::Merge(m) = checked(sql) else {
            panic!("{sql} is not a merge")
        };
        assert_eq!(m.clauses.len(), 1, "{sql}");
        m.clauses.into_iter().next().unwrap()
    };
    let clause = action_of("MERGE INTO t USING s ON true WHEN MATCHED THEN UPDATE SET c1 = 0");
    assert!(matches!(clause.matched, MergeMatched::Matched));
    assert!(matches!(clause.action, MergeAction::Update(_)));
    let clause = action_of("MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE");
    assert!(matches!(clause.matched, MergeMatched::Matched));
    assert!(matches!(clause.action, MergeAction::Delete));
    let clause =
        action_of("MERGE INTO t USING s ON t.a = s.a WHEN MATCHED AND s.b > 1 THEN UPDATE SET *");
    assert!(matches!(clause.matched, MergeMatched::Matched));
    assert!(matches!(clause.action, MergeAction::UpdateStar));
    assert!(clause.condition.is_some());
    // `INSERT (columns) VALUES (...)` takes dotted column names.
    let clause = action_of(
        "MERGE INTO t USING s ON t.a = s.a WHEN NOT MATCHED THEN INSERT (t.a, b.c) VALUES (s.a, 1)",
    );
    let MergeAction::Insert(ast::MergeInsert::Values {
        columns, values, ..
    }) = clause.action
    else {
        panic!("not an insert")
    };
    assert_eq!(
        columns
            .iter()
            .map(|c| c
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join("."))
            .collect::<Vec<_>>(),
        ["t.a", "b.c"]
    );
    assert_eq!(values.len(), 2);
    let clause = action_of("MERGE INTO t USING s ON true WHEN NOT MATCHED THEN INSERT *");
    assert!(matches!(clause.matched, MergeMatched::NotMatched));
    assert!(matches!(clause.action, MergeAction::Insert(_)));
    let clause = action_of(
        "MERGE INTO t USING s ON true WHEN NOT MATCHED BY TARGET THEN INSERT (c1) VALUES (1)",
    );
    assert!(matches!(clause.matched, MergeMatched::NotMatchedByTarget));
    assert!(matches!(clause.action, MergeAction::Insert(_)));
    let clause =
        action_of("MERGE INTO t USING s ON true WHEN NOT MATCHED BY SOURCE THEN UPDATE SET c1 = 0");
    assert!(matches!(clause.matched, MergeMatched::NotMatchedBySource));
    assert!(matches!(clause.action, MergeAction::Update(_)));
    let clause = action_of("MERGE INTO t USING s ON true WHEN NOT MATCHED BY SOURCE THEN DELETE");
    assert!(matches!(clause.matched, MergeMatched::NotMatchedBySource));
    assert!(matches!(clause.action, MergeAction::Delete));
}

/// `SHOW` statements: every shape.
#[test]
fn show_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "SHOW TABLES",
        "SHOW TABLES IN showdb",
        "SHOW TABLES 'show_t*'",
        "SHOW TABLES LIKE 'show_t*'",
        "SHOW TABLES IN showdb LIKE 'show_t*'",
        "SHOW TABLES IN IDENTIFIER('id' || 'ent')",
        "SHOW TABLE EXTENDED LIKE 'show_t*'",
        "SHOW TABLE EXTENDED IN showdb LIKE 'show_t*'",
        "SHOW TABLE EXTENDED LIKE 'show_t1' PARTITION (c = 'Us', d = 1)",
        "SHOW VIEWS",
        "SHOW VIEWS FROM showdb",
        "SHOW VIEWS IN showdb LIKE 'view_*'",
        "SHOW VIEWS 'view_*'",
        "SHOW COLUMNS FROM t",
        "SHOW COLUMNS IN showdb.showcolumn1 FROM baddb",
        "SHOW COLUMNS FROM IDENTIFIER('ta' || 'b')",
        "SHOW FUNCTIONS",
        "SHOW USER FUNCTIONS",
        "SHOW SYSTEM FUNCTIONS LIKE 'a*'",
        "SHOW FUNCTIONS FROM db LIKE 'a*'",
        "SHOW FUNCTIONS IN db 'a*'",
        "SHOW USER FUNCTIONS FROM db LIKE 'x'",
        "SHOW FUNCTIONS a.b",
        "SHOW FUNCTIONS LIKE a",
        "SHOW DATABASES",
        "SHOW SCHEMAS LIKE 's*'",
        "SHOW NAMESPACES",
        "SHOW CREATE TABLE t",
        "SHOW CREATE TABLE v AS SERDE",
        "SHOW CREATE TABLE IDENTIFIER('test_show')",
        "SHOW TBLPROPERTIES t",
        "SHOW TBLPROPERTIES t (k)",
        "SHOW TBLPROPERTIES tbl (\"p1\")",
        "SHOW TBLPROPERTIES IDENTIFIER('ta' || 'b')",
        "SHOW PARTITIONS t",
        "SHOW PARTITIONS t PARTITION (c = 'Us')",
        "SHOW PARTITIONS IDENTIFIER('test_show')",
        "SHOW CURRENT SCHEMA",
        "SHOW CURRENT NAMESPACE",
        "SHOW CURRENT DATABASE",
    ]));
}

/// `SHOW` errors as Spark 4.2 raises them.
#[test]
fn show_errors() {
    // `SHOW TABLE EXTENDED` names one table: the pattern is required, and
    // a partition needs one too.
    let e = err("SHOW TABLE EXTENDED");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 19..19);
    let e = err("SHOW TABLE EXTENDED PARTITION (c = 'Us', d = 1)");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 20..29);
    // A computed scope is rejected at the `(`.
    let e = err("SHOW IDENTIFIER('USER') FUNCTIONS");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 15..16);
    // Unknown shapes fail where they stand.
    let e = err("SHOW TABLE");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    let e = err("SHOW CURRENT TABLE");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    // `SHOW COLUMNS` names its table; `SHOW FUNCTIONS` reads the namespace
    // before the pattern (positions from Spark 4.2.0).
    let e = err("SHOW COLUMNS");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 12..12);
    let e = err("SHOW FUNCTIONS LIKE 'a*' FROM db");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 25..29);
    // A legacy (name) pattern beside a namespace fails over the statement.
    for sql in ["SHOW FUNCTIONS IN db a.b", "SHOW FUNCTIONS IN db LIKE a.b"] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::InvalidSqlSyntaxShowFunctionsInvalidPattern,
            "{sql}"
        );
        assert_eq!(
            e.error.message_parameters(),
            [("pattern", "`a`.`b`".to_owned())],
            "{sql}"
        );
        assert_eq!(e.span.range(), 0..sql.len(), "{sql}");
    }
}

/// Every name and partition value a command holds is checked after
/// parsing: an invalid typed literal fails as Spark 4.2.0 fails it.
#[test]
fn command_expressions_are_checked() {
    for sql in [
        "DROP VIEW IDENTIFIER(DATE '2020-02-30')",
        "SHOW COLUMNS IN IDENTIFIER(DATE '2020-02-30')",
        "CACHE TABLE IDENTIFIER(DATE '2020-02-30')",
        "UNCACHE TABLE IDENTIFIER(DATE '2020-02-30')",
        "ANALYZE TABLE IDENTIFIER(DATE '2020-02-30') COMPUTE STATISTICS",
        "SHOW PARTITIONS t PARTITION (d = DATE '2020-02-30')",
        "SHOW FUNCTIONS IN IDENTIFIER(DATE '2020-02-30')",
        "REFRESH TABLE IDENTIFIER(DATE '2020-02-30')",
        "MSCK REPAIR TABLE IDENTIFIER(DATE '2020-02-30')",
        "ALTER NAMESPACE IDENTIFIER(DATE '2020-02-30') SET PROPERTIES ('a' = 'b')",
        "SHOW TABLE EXTENDED LIKE 'x' PARTITION (d = DATE '2020-02-30')",
    ] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::InvalidTypedLiteral,
            "{sql}"
        );
        assert_eq!(e.span.text(sql), "DATE '2020-02-30'", "{sql}");
    }
}

/// `DESCRIBE` statements: every shape.
#[test]
fn describe_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "DESCRIBE t",
        "DESC t",
        "DESC TABLE t",
        "DESC EXTENDED t",
        "DESC FORMATTED t",
        "DESC t PARTITION (c = 'Us', d = 1)",
        "DESC FORMATTED t PARTITION (c = 'Us', d = 1)",
        "DESC TABLE EXTENDED f PARTITION (B = 'SPARK', C = TIMESTAMP '2018-11-17 13:33:33') AS JSON",
        "DESCRIBE EXTENDED t AS JSON",
        "DESCRIBE t b",
        "DESC FORMATTED t c",
        "DESC t s.field",
        "DESCRIBE EXTENDED t a.`b c`.d",
        "DESC IDENTIFIER('test_desc')",
        "DESCRIBE FUNCTION f",
        "DESCRIBE FUNCTION EXTENDED f",
        "DESCRIBE FUNCTION IDENTIFIER('ident.' || 'myDoubleAvg')",
        "DESCRIBE SCHEMA s",
        "DESCRIBE SCHEMA EXTENDED test_schema",
        "DESCRIBE DATABASE d",
        "DESCRIBE NAMESPACE n",
        "DESCRIBE QUERY SELECT * FROM t",
        "DESC SELECT * FROM t",
        "DESC WITH s AS (SELECT 'hello' AS col1) SELECT * FROM s",
        "DESCRIBE QUERY WITH s AS (SELECT * FROM t) SELECT * FROM s",
    ]));
    let ast::Statement::Describe(d) = checked("DESC FORMATTED t PARTITION (c = 'Us')") else {
        panic!("not a describe")
    };
    assert_eq!(
        d.span.text("DESC FORMATTED t PARTITION (c = 'Us')"),
        "DESC FORMATTED t PARTITION (c = 'Us')"
    );
}

/// `DESCRIBE` errors as Spark 4.2 raises them.
#[test]
fn describe_errors() {
    // `AS JSON` needs `EXTENDED` or `FORMATTED`.
    let e = err("DESCRIBE t AS JSON");
    assert_eq!(e.error.error_class(), ErrorClass::DescribeJsonNotExtended);
    assert_eq!(e.error.sql_state(), Some("0A000"));
    assert_eq!(
        e.error.message_parameters(),
        [("tableName", "t".to_owned())]
    );
    // No column with `AS JSON`.
    let e = err("DESC FORMATTED t a AS JSON");
    assert_eq!(
        e.error.error_class(),
        ErrorClass::UnsupportedFeatureDescTableColumnJson
    );
    assert_eq!(e.error.sql_state(), Some("0A000"));
    // Every partition key sets its value.
    let e = err("DESC t PARTITION (c = 'Us', d)");
    assert_eq!(
        e.error.error_class(),
        ErrorClass::InvalidSqlSyntaxEmptyPartitionValue
    );
    assert_eq!(e.error.sql_state(), Some("42000"));
    assert_eq!(
        e.error.message_parameters(),
        [("partKey", "`d`".to_owned())]
    );
    // No column with a partition.
    let e = err("DESC FORMATTED t PARTITION (x = 1) c");
    assert_eq!(
        e.error.error_class(),
        ErrorClass::UnsupportedFeatureDescTableColumnPartition
    );
    assert_eq!(e.error.sql_state(), Some("0A000"));
    // An insert is no query to describe.
    let e = err("DESCRIBE INSERT INTO t VALUES (1, 'a')");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 21..22);
    let e = err("DESCRIBE FROM t a INSERT INTO t SELECT * INSERT INTO u SELECT *");
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
    assert_eq!(e.span.range(), 18..24);
    // A computed column is rejected at the `(` in the legacy mode.
    let legacy = ParserOptions {
        legacy_identifier_clause: true,
        ..ParserOptions::default()
    };
    let e = parse_statement("DESCRIBE t IDENTIFIER('c')", &legacy).unwrap_err();
    assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError);
}

/// `CACHE`, `REFRESH`, `ANALYZE`, `REPAIR`, `ADD` and `LIST` statements.
#[test]
fn cache_refresh_analyze_repair_resource_statements() {
    insta::assert_snapshot!(snapshot_stmts(&[
        "CACHE TABLE t",
        "CACHE LAZY TABLE t",
        "CACHE TABLE t AS SELECT * FROM s",
        "CACHE TABLE t OPTIONS (storageLevel 'MEMORY_AND_DISK') AS SELECT * FROM s",
        "CACHE TABLE IDENTIFIER('ta' || 'b')",
        "UNCACHE TABLE t",
        "UNCACHE TABLE IDENTIFIER('ta' || 'b')",
        "UNCACHE TABLE IF EXISTS t",
        "CLEAR CACHE",
        "REFRESH TABLE t",
        "REFRESH FUNCTION f",
        "REFRESH FUNCTION IDENTIFIER('ident.' || 'myDoubleAvg')",
        "REFRESH '/path/to/data'",
        "ANALYZE TABLE t COMPUTE STATISTICS",
        "ANALYZE TABLE t PARTITION (ds = '2017-08-01', hr = 10) COMPUTE STATISTICS",
        "ANALYZE TABLE t PARTITION (ds, hr) COMPUTE STATISTICS",
        "ANALYZE TABLE t COMPUTE STATISTICS NOSCAN",
        "ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS c1, c2",
        "ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS",
        "MSCK REPAIR TABLE t",
        "REPAIR TABLE t",
        "REPAIR TABLE t ADD PARTITIONS",
        "REPAIR TABLE t DROP PARTITIONS",
        "MSCK REPAIR TABLE t SYNC PARTITIONS",
        "LIST JAR",
        "LIST FILE",
        "LIST FILES",
    ]));
    // Resource paths are the raw rest of the statement (comments and
    // spacing included, as Spark's `remainder` takes them), so they are
    // asserted here rather than re-spaced: split as Spark splits them,
    // quoted (unescaped) or unquoted.
    for (sql, kind, paths) in [
        (
            "ADD JAR '/path/to.jar'",
            ast::ResourceType::Jar,
            vec!["/path/to.jar"],
        ),
        (
            "ADD FILE '/path/to/file'",
            ast::ResourceType::File,
            vec!["/path/to/file"],
        ),
        (
            "ADD ARCHIVE '/path/to.tgz'",
            ast::ResourceType::Archive,
            vec!["/path/to.tgz"],
        ),
        (
            "ADD ARCHIVE /a.tgz",
            ast::ResourceType::Archive,
            vec!["/a.tgz"],
        ),
        (
            "ADD JARS '/a.jar' \"/b c.jar\" /d.jar",
            ast::ResourceType::Jar,
            vec!["/a.jar", "/b c.jar", "/d.jar"],
        ),
    ] {
        let ast::Statement::AddResource(r) = checked(sql) else {
            panic!("{sql} is not ADD")
        };
        assert_eq!(
            (r.kind, r.paths),
            (kind, paths.iter().map(|p| (*p).to_owned()).collect()),
            "{sql}"
        );
    }
    for (sql, paths) in [
        ("ADD JAR /tmp/a.jar", vec!["/tmp/a.jar"]),
        ("ADD JAR 'a' b \"c d\"", vec!["a", "b", "c d"]),
        ("ADD JAR 'a\\'b'", vec!["a'b"]),
        ("ADD JAR a;", vec!["a;"]),
        ("ADD JAR ivy://org:name:1.0", vec!["ivy://org:name:1.0"]),
        ("ADD JAR", vec![]),
    ] {
        let ast::Statement::AddResource(r) = checked(sql) else {
            panic!("{sql} is not ADD")
        };
        assert_eq!(r.paths, paths, "{sql}");
    }
    for (sql, paths) in [
        ("LIST JAR a 'b c'", vec!["a", "b c"]),
        ("LIST JAR '/path'", vec!["/path"]),
    ] {
        let ast::Statement::ListResource(r) = checked(sql) else {
            panic!("{sql} is not LIST")
        };
        assert_eq!(r.paths, paths, "{sql}");
    }
    for (sql, path) in [
        ("REFRESH /a/b;", "/a/b;"),
        ("REFRESH \"a b\"", "a b"),
        ("REFRESH '/tmp/path'", "/tmp/path"),
    ] {
        let ast::Statement::Refresh(r) = checked(sql) else {
            panic!("{sql} is not REFRESH")
        };
        assert!(
            matches!(&r.kind, ast::RefreshKind::Path { path: p, .. } if p == path),
            "{sql}"
        );
    }
    // Syntax errors at Spark 4.2.0's positions, with its "missing" hints.
    for (sql, near, hint, at) in [
        ("CACHE t", "'t'", "", 6..7),
        ("UNCACHE t", "'t'", ": missing 'TABLE'", 8..9),
        ("CLEAR TABLES", "'TABLES'", "", 6..12),
        (
            "ANALYZE TABLE t COMPUTE",
            "end of input",
            ": missing 'STATISTICS'",
            23..23,
        ),
        ("REPAIR t", "'t'", ": missing 'TABLE'", 7..8),
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
        assert_eq!(
            e.error.message_parameters(),
            [("error", near.to_owned()), ("hint", hint.to_owned())],
            "{sql}"
        );
        assert_eq!(e.span.range(), at, "{sql}");
    }
    // Errors Spark's builder raises over the statement: an unknown
    // resource kind, and an empty or spaced unquoted `REFRESH` path (a
    // `REFRESH TABLE` with more after the name is such a path).
    for (sql, class, message) in [
        (
            "ADD FOLDER '/x'",
            ErrorClass::LegacyErrorTemp0035,
            "ADD with resource type 'folder'",
        ),
        (
            "LIST FOLDER",
            ErrorClass::LegacyErrorTemp0035,
            "LIST with resource type 'folder'",
        ),
        (
            "REFRESH",
            ErrorClass::LegacyErrorTemp0064,
            "Resource paths cannot be empty in REFRESH statements. Use / to match everything",
        ),
        (
            "REFRESH TABLE t ASYNC",
            ErrorClass::LegacyErrorTemp0064,
            "REFRESH statements cannot contain ' ', '\\n', '\\r', '\\t' inside unquoted resource paths",
        ),
        (
            "REFRESH RESOURCE 'x'",
            ErrorClass::LegacyErrorTemp0064,
            "REFRESH statements cannot contain ' ', '\\n', '\\r', '\\t' inside unquoted resource paths",
        ),
    ] {
        let e = err(sql);
        assert_eq!(e.error.error_class(), class, "{sql}");
        let key = if class == ErrorClass::LegacyErrorTemp0035 {
            "message"
        } else {
            "msg"
        };
        assert_eq!(
            e.error.message_parameters(),
            [(key, message.to_owned())],
            "{sql}"
        );
        assert_eq!(e.span.range(), 0..sql.len(), "{sql}");
    }
}

/// Commands under `EXPLAIN` parse as explained commands.
#[test]
fn explained_commands() {
    use ast::Statement;
    for sql in [
        "EXPLAIN INSERT INTO t SELECT * FROM s",
        "EXPLAIN DESCRIBE t",
        "EXPLAIN DESC QUERY SELECT * FROM t WHERE key > 0",
        "EXPLAIN SHOW TABLES",
        "EXPLAIN ALTER TABLE t ADD COLUMN c INT",
        "EXPLAIN TRUNCATE TABLE t",
        "EXPLAIN CACHE TABLE t AS SELECT * FROM s",
    ] {
        let Statement::Explain(e) = checked(sql) else {
            panic!("{sql} does not parse as EXPLAIN")
        };
        assert!(!matches!(*e.statement, Statement::Query(_)), "{sql}");
        assert_eq!(e.span.text(sql), sql, "{sql}");
    }
    // A two-table insert explains as one statement.
    let Statement::Explain(e) =
        checked("EXPLAIN FROM s INSERT INTO a SELECT * INSERT INTO b SELECT *")
    else {
        panic!("not explained")
    };
    assert!(matches!(*e.statement, Statement::Insert(_)));
}

/// A partition key written twice is `DUPLICATE_KEY` at the spec, in every statement with a spec, before
/// the table is looked up (`AstBuilder.visitPartitionSpec`; Spark 4.2.0 runs in
/// `research/spark/partition-spec-duplicate-key.md`).
#[test]
fn a_repeated_partition_key_is_duplicate_key() {
    let cases = [
        ("INSERT INTO t PARTITION (p=1, P=2) SELECT 1", "`p`"),
        ("INSERT OVERWRITE t PARTITION (p, p) SELECT 1", "`p`"),
        ("ALTER TABLE t ADD PARTITION (`p.q`=1, `P.Q`=2)", "`p`.`q`"),
        (
            "ALTER TABLE t ADD PARTITION (z=1, z=2, `p.q`=1, `p.q`=2)",
            "`p`.`q`",
        ),
        (
            "ALTER TABLE t ADD PARTITION (p=1, p=2) PARTITION (q=1, q=2)",
            "`p`",
        ),
        ("ALTER TABLE t DROP PARTITION (p=1, p=2)", "`p`"),
        (
            "ALTER TABLE t PARTITION (p=1, p=2) RENAME TO PARTITION (p=3)",
            "`p`",
        ),
        (
            "ALTER TABLE t PARTITION (p=1) RENAME TO PARTITION (p=3, p=4)",
            "`p`",
        ),
        (
            "ALTER TABLE t PARTITION (p=1, p=2) SET LOCATION '/x'",
            "`p`",
        ),
        (
            "ALTER TABLE t PARTITION (p=1, p=2) SET SERDEPROPERTIES ('a'='b')",
            "`p`",
        ),
        ("SHOW PARTITIONS t PARTITION (p=1, p=2)", "`p`"),
        ("TRUNCATE TABLE t PARTITION (p=1, p=2)", "`p`"),
        ("DESCRIBE t PARTITION (p=1, p=2)", "`p`"),
        ("DESC t PARTITION (p, p)", "`p`"),
        ("DESC t PARTITION (q, p, p)", "`p`"),
        (
            "ANALYZE TABLE t PARTITION (p=1, p=2) COMPUTE STATISTICS",
            "`p`",
        ),
    ];
    for (sql, key) in cases {
        let e = err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::DuplicateKey, "{sql}");
        assert_eq!(e.error.sql_state(), Some("23505"), "{sql}");
        assert_eq!(
            e.error.message_parameters(),
            [("keyColumn", key.to_owned())],
            "{sql}"
        );
    }
    // The span is the spec, from `PARTITION` to `)`.
    let sql = "ALTER TABLE t DROP PARTITION (p=1, p=2)";
    assert_eq!(err(sql).span.text(sql), "PARTITION (p=1, p=2)");
    // A repeated key that is not an attribute name fails while Spark quotes it.
    for (sql, name) in [
        ("ALTER TABLE t ADD PARTITION (`a``b`=1, `A``B`=2)", "a`b"),
        ("ALTER TABLE t ADD PARTITION (`.a`=1, `.a`=2)", ".a"),
    ] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::InvalidAttributeNameSyntax,
            "{sql}"
        );
        assert_eq!(
            e.error.message_parameters(),
            [("name", name.to_owned())],
            "{sql}"
        );
    }
    // The query of an INSERT is checked first.
    let e = err("INSERT INTO t PARTITION (p=1, p=2) VALUES (1, CAST('x' AS INTX))");
    assert_eq!(e.error.error_class(), ErrorClass::UnsupportedDatatype);
    // With `spark.sql.caseSensitive`, keys compare exactly.
    let opts = ParserOptions {
        case_sensitive: true,
        ..ParserOptions::default()
    };
    assert!(parse_statement("ALTER TABLE t ADD PARTITION (A=1, a=2)", &opts).is_ok());
    for (sql, key) in [
        ("ALTER TABLE t ADD PARTITION (A=1, A=2, a=1, a=2)", "`A`"),
        ("ALTER TABLE t ADD PARTITION (`A.b`=1, `A.b`=2)", "`A`.`b`"),
    ] {
        let e = parse_statement(sql, &opts).unwrap_err();
        assert_eq!(e.error.error_class(), ErrorClass::DuplicateKey, "{sql}");
        assert_eq!(
            e.error.message_parameters(),
            [("keyColumn", key.to_owned())],
            "{sql}"
        );
    }
}

/// `DESCRIBE`'s checks in `SparkSqlParser.visitDescribeRelation`'s order (Spark 4.2.0).
#[test]
fn describe_checks_follow_sparks_order() {
    let cases = [
        (
            "DESCRIBE t PARTITION (p=1, p=2) AS JSON",
            ErrorClass::DescribeJsonNotExtended,
        ),
        (
            "DESC FORMATTED t PARTITION (p=1, p) c",
            ErrorClass::UnsupportedFeatureDescTableColumnPartition,
        ),
        (
            "DESC FORMATTED t PARTITION (p=1, p=2) c AS JSON",
            ErrorClass::UnsupportedFeatureDescTableColumnPartition,
        ),
        ("DESC t PARTITION (p, p)", ErrorClass::DuplicateKey),
        (
            "DESC t PARTITION (p, q)",
            ErrorClass::InvalidSqlSyntaxEmptyPartitionValue,
        ),
    ];
    for (sql, class) in cases {
        assert_eq!(err(sql).error.error_class(), class, "{sql}");
    }
    // The key without a value Spark names walks the spec's `toMap`: written order up to four keys,
    // hash order from five.
    for (sql, key) in [
        ("DESC t PARTITION (a=1, yoo, sgf)", "`yoo`"),
        ("DESC t PARTITION (a=1, b=1, yoo, sgf)", "`yoo`"),
        ("DESC t PARTITION (a=1, b=1, c=1, yoo, sgf)", "`sgf`"),
        ("DESC t PARTITION (a=1, b=1, c=1, d=1, yoo, sgf)", "`sgf`"),
        ("DESC t PARTITION (an, c0, a=1, b=1, c=1)", "`an`"),
        ("DESC t PARTITION (c0, an, a=1, b=1, c=1)", "`c0`"),
    ] {
        let e = err(sql);
        assert_eq!(
            e.error.error_class(),
            ErrorClass::InvalidSqlSyntaxEmptyPartitionValue,
            "{sql}"
        );
        assert_eq!(
            e.error.message_parameters(),
            [("partKey", key.to_owned())],
            "{sql}"
        );
    }
}

/// Spark 4.3 takes a column list before `REPLACE` (Spark 4.2 stopped at the `REPLACE`, so the
/// 4.2 probe above no longer lists it); the 4.3 coverage fixture has it raise `TABLE_OPERATION`.
#[test]
fn insert_replace_takes_a_column_list() {
    for (sql, columns) in [
        ("INSERT INTO t (a) REPLACE WHERE a = 1 SELECT 1", &["a"][..]),
        (
            "INSERT INTO t (a, b) REPLACE ON t.a = s.a SELECT 1, 2",
            &["a", "b"],
        ),
        (
            "INSERT INTO t WITH ('k' = 'v') (a, b) REPLACE WHERE a = 1 SELECT 1, 2",
            &["a", "b"],
        ),
        (
            "INSERT INTO t AS x (a, b) REPLACE ON x.a = 1 SELECT 1, 2",
            &["a", "b"],
        ),
    ] {
        // The tree only: `REPLACE ON` with a column list is a post-parse error in Spark.
        let ast::Statement::Insert(insert) = tree(sql) else {
            panic!("{sql}: not an insert");
        };
        assert_eq!(
            column_texts(sql, &insert.clauses[0].columns),
            s(columns),
            "{sql}"
        );
    }
}

/// A column list is not taken before `REPLACE USING`, nor after `BY NAME`.
#[test]
fn insert_replace_using_takes_no_column_list() {
    for sql in [
        "INSERT INTO t (a) REPLACE USING (a) SELECT 1",
        "INSERT INTO t BY NAME (a) REPLACE WHERE a = 1 SELECT 1",
    ] {
        assert_eq!(
            err(sql).error.error_class(),
            ErrorClass::ParseSyntaxError,
            "{sql}"
        );
    }
}

/// `WITH (...)` after the target of `DELETE`, `UPDATE` and `MERGE` (Spark 4.3) is kept in the tree.
#[test]
fn dml_targets_keep_their_options() {
    let ast::Statement::Delete(d) = checked("DELETE FROM t WITH ('k' = 'v') WHERE a = 1") else {
        panic!("not a delete");
    };
    let sql = "DELETE FROM t WITH ('k' = 'v') WHERE a = 1";
    assert_eq!(option_texts(sql, &d.options), pairs(&[("'k'", "'v'")]));
    let sql = "UPDATE t WITH ('k' = 'v') SET a = 1";
    let ast::Statement::Update(u) = checked(sql) else {
        panic!("not an update");
    };
    assert_eq!(option_texts(sql, &u.options), pairs(&[("'k'", "'v'")]));
    let sql = "MERGE INTO t WITH ('k' = 'v') USING s ON t.a = s.a WHEN MATCHED THEN DELETE";
    let ast::Statement::Merge(m) = checked(sql) else {
        panic!("not a merge");
    };
    assert_eq!(option_texts(sql, &m.options), pairs(&[("'k'", "'v'")]));
}

/// The alias comes before the options (Spark: `tableAlias optionsClause?`), and `MERGE`'s source
/// takes options before its alias.
#[test]
fn dml_option_clauses_follow_the_alias() {
    let sql = "DELETE FROM t AS x WITH ('k' = 'v') WHERE x.a = 1";
    let ast::Statement::Delete(d) = checked(sql) else {
        panic!("not a delete");
    };
    assert_eq!(d.alias.as_ref().map(|a| a.value.as_str()), Some("x"));
    assert_eq!(option_texts(sql, &d.options), pairs(&[("'k'", "'v'")]));
    let sql = "UPDATE t x WITH ('k' = 'v') SET a = 1";
    let ast::Statement::Update(u) = checked(sql) else {
        panic!("not an update");
    };
    assert_eq!(u.alias.as_ref().map(|a| a.value.as_str()), Some("x"));
    assert_eq!(option_texts(sql, &u.options), pairs(&[("'k'", "'v'")]));
    let sql = "MERGE INTO t x WITH ('k' = 'v') USING s WITH ('j' = 'w') y ON x.a = y.a WHEN MATCHED THEN DELETE";
    let ast::Statement::Merge(m) = checked(sql) else {
        panic!("not a merge");
    };
    assert_eq!(m.target_alias.as_ref().map(|a| a.value.as_str()), Some("x"));
    assert_eq!(option_texts(sql, &m.options), pairs(&[("'k'", "'v'")]));
    let ast::MergeSource::Table { options, alias, .. } = &m.source else {
        panic!("not a table source");
    };
    assert_eq!(alias.as_ref().map(|a| a.value.as_str()), Some("y"));
    assert_eq!(option_texts(sql, options), pairs(&[("'j'", "'w'")]));
    for sql in [
        "UPDATE t WITH ('k' = 'v') x SET a = 1",
        "DELETE FROM t WITH ('k' = 'v') AS x",
    ] {
        assert_eq!(
            err(sql).error.error_class(),
            ErrorClass::ParseSyntaxError,
            "{sql}"
        );
    }
}

/// The query context of the `@` suffix errors is Spark's (`PlanParserSuite`): the clause alone for
/// `MULTIPLE_TIME_TRAVEL_SPEC`, the name and the suffix for the other two.
#[test]
fn time_travel_suffix_errors_point_at_spark_s_fragments() {
    let e = err("SELECT * FROM t@20190129003758000 VERSION AS OF 2");
    assert_eq!(e.error.error_class(), ErrorClass::MultipleTimeTravelSpec);
    assert_eq!((e.span.start, e.span.end), (34, 49));
    // Each release's own text.
    assert!(e.error.to_string().contains("in more than one of"));
    let v4_2 = ParserOptions {
        spark_4_3: false,
        ..ParserOptions::default()
    };
    let e =
        parse_statement("SELECT * FROM t@20190129003758000 VERSION AS OF 2", &v4_2).unwrap_err();
    assert!(
        e.error
            .to_string()
            .contains("in both the time travel clause and options")
    );
    let e = err("SELECT * FROM t@123");
    assert_eq!(
        e.error.error_class(),
        ErrorClass::InvalidTimeTravelTimestampFormat
    );
    assert_eq!(
        e.error.message_parameters(),
        [
            ("timestamp", "123".to_owned()),
            ("format", "yyyyMMddHHmmssSSS".to_owned())
        ]
    );
    assert_eq!((e.span.start, e.span.end), (14, 19));
    let off = ParserOptions {
        time_travel_at_syntax: false,
        ..ParserOptions::default()
    };
    let e = parse_statement("SELECT * FROM t@v1", &off).unwrap_err();
    assert_eq!(
        e.error.error_class(),
        ErrorClass::UnsupportedFeatureTimeTravelAtSyntax
    );
    assert_eq!((e.span.start, e.span.end), (14, 18));
}
