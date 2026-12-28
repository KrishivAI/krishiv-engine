// SPDX-License-Identifier: Apache-2.0
//! The columns of `ALTER TABLE`: dotted paths to nested fields and `ADD COLUMNS` without parentheses.

use super::*;

/// A nested field is named by a dotted path in `ADD COLUMNS`, `ALTER COLUMN` and `CHANGE COLUMN`
/// (Spark's multipart identifier), and `ADD COLUMNS` takes its columns with or without
/// parentheses (`qualifiedColTypeWithPositionList`: dbt-spark sends `add columns a int, b string`).
#[test]
fn alter_table_takes_dotted_column_paths_and_unparenthesized_add_columns() {
    let path = |n: &ast::ColumnName| match n {
        ast::ColumnName::Path(p) => p.iter().map(|i| i.value.clone()).collect::<Vec<_>>(),
        ast::ColumnName::Ident(i) => vec![i.value.clone()],
        other => panic!("{other:?}"),
    };
    let action = |sql: &str| match tree(sql) {
        ast::Statement::AlterTable(a) => a.action,
        other => panic!("{sql}: {other:?}"),
    };
    let ast::AlterTableAction::AddColumns(defs, positions) = action(
        "ALTER TABLE t ADD COLUMNS s.z INT COMMENT 'c' AFTER x, `a.b` STRING FIRST, w DOUBLE",
    ) else {
        panic!("ADD COLUMNS");
    };
    assert_eq!(
        defs.iter().map(|d| path(&d.name)).collect::<Vec<_>>(),
        [vec!["s", "z"], vec!["a.b"], vec!["w"]]
    );
    assert_eq!(defs[0].comment.as_deref(), Some("c"));
    let Some(ast::ChangeColumnAction::After(ast::ColumnName::Ident(after))) = &positions[0] else {
        panic!("AFTER x: {:?}", positions[0]);
    };
    assert_eq!(after.value, "x");
    assert!(matches!(
        &positions[1],
        Some(ast::ChangeColumnAction::First)
    ));
    assert!(positions[2].is_none());
    let ast::AlterTableAction::AddColumns(defs, _) =
        action("ALTER TABLE t ADD COLUMN (arr.element.b STRING)")
    else {
        panic!("ADD COLUMN");
    };
    assert_eq!(path(&defs[0].name), ["arr", "element", "b"]);
    let ast::AlterTableAction::AlterColumn {
        name, action: act, ..
    } = action("ALTER TABLE t ALTER COLUMN m.value.v COMMENT 'x'")
    else {
        panic!("ALTER COLUMN");
    };
    assert_eq!(path(&name), ["m", "value", "v"]);
    assert_eq!(act, ast::AlterColumnAction::Comment("x".to_owned()));
    let ast::AlterTableAction::ChangeColumn {
        name, action: act, ..
    } = action("ALTER TABLE t CHANGE COLUMN s.x SET NOT NULL")
    else {
        panic!("CHANGE COLUMN");
    };
    assert_eq!(path(&name), ["s", "x"]);
    assert_eq!(act, ast::ChangeColumnAction::SetNotNull);
    // A column of `CREATE TABLE` is one identifier.
    let e = crate::parser::parse_statement_unchecked("CREATE TABLE t (a.b INT)", v43())
        .expect_err("a dotted CREATE TABLE column");
    assert_eq!(
        e.error.error_class(),
        krishiv_common::error::ErrorClass::ParseSyntaxError
    );
    assert!(e.error.to_string().contains("'.'"), "{}", e.error);
    // A repeated position descriptor names the last part of the path, as Spark's `name.last`.
    let e = parse_statement("ALTER TABLE t ADD COLUMNS (s.z INT FIRST AFTER x)", &v43())
        .expect_err("FIRST and AFTER together");
    let params = e.error.message_parameters();
    assert_eq!(
        params
            .iter()
            .find(|(k, _)| *k == "columnName")
            .map(|(_, v)| v.as_str()),
        Some("z"),
        "{}",
        e.error
    );
}

/// Iceberg's branch and tag DDL (`IcebergSqlExtensions.g4`): the clauses, the three create modes and
/// the units of `RETAIN` and `WITH SNAPSHOT RETENTION`.
#[test]
fn alter_table_parses_branch_and_tag_ddl() {
    let action = |sql: &str| match tree(sql) {
        ast::Statement::AlterTable(a) => a.action,
        other => panic!("{sql}: {other:?}"),
    };
    let ast::AlterTableAction::CreateRef(def) = action(
        "ALTER TABLE c.db.t CREATE BRANCH IF NOT EXISTS b1 AS OF VERSION 7 RETAIN 2 DAYS \
         WITH SNAPSHOT RETENTION 3 SNAPSHOTS 4 HOURS",
    ) else {
        panic!("CREATE BRANCH");
    };
    assert!(!def.tag);
    assert_eq!(def.mode, ast::RefMode::IfNotExists);
    assert_eq!(def.name.value, "b1");
    assert_eq!(def.as_of, Some(7));
    assert_eq!(def.retain_ms, Some(2 * 86_400_000));
    assert_eq!(def.min_snapshots, Some(3));
    assert_eq!(def.max_snapshot_age_ms, Some(4 * 3_600_000));
    let ast::AlterTableAction::CreateRef(def) = action("ALTER TABLE t CREATE OR REPLACE TAG x")
    else {
        panic!("CREATE OR REPLACE TAG");
    };
    assert!(def.tag);
    assert_eq!(def.mode, ast::RefMode::CreateOrReplace);
    assert_eq!(def.as_of, None);
    let ast::AlterTableAction::CreateRef(def) =
        action("ALTER TABLE t REPLACE BRANCH main AS OF VERSION 1 RETAIN 5 MINUTES")
    else {
        panic!("REPLACE BRANCH");
    };
    assert_eq!(def.mode, ast::RefMode::Replace);
    assert_eq!(def.retain_ms, Some(300_000));
    assert!(matches!(
        action("ALTER TABLE t DROP TAG IF EXISTS x"),
        ast::AlterTableAction::DropRef {
            tag: true,
            if_exists: true,
            ..
        }
    ));
    assert!(matches!(
        action("ALTER TABLE t DROP BRANCH b"),
        ast::AlterTableAction::DropRef {
            tag: false,
            if_exists: false,
            ..
        }
    ));
    // A tag takes no snapshot retention; a unit is required; the retention items come once each,
    // the count first; a version is a number.
    for refused in [
        "CREATE TAG x RETAIN 2",
        "CREATE TAG z WITH SNAPSHOT RETENTION 2 SNAPSHOTS",
        "CREATE BRANCH e AS OF VERSION 'b'",
        "CREATE BRANCH e WITH SNAPSHOT RETENTION",
        "CREATE BRANCH e WITH SNAPSHOT RETENTION 2 DAYS 3 SNAPSHOTS",
        "CREATE BRANCH e WITH SNAPSHOT RETENTION 2 SNAPSHOTS 3 SNAPSHOTS",
        "CREATE BRANCH e WITH SNAPSHOT RETENTION 2 DAYS 3 DAYS",
    ] {
        let sql = format!("ALTER TABLE t {refused}");
        assert!(
            crate::parser::parse_statement_unchecked(&sql, v43()).is_err(),
            "{sql}"
        );
    }
    let ast::AlterTableAction::CreateRef(def) = action(
        "ALTER TABLE t CREATE BRANCH e AS OF VERSION -1 RETAIN -1 DAYS \
         WITH SNAPSHOT RETENTION -2 SNAPSHOTS -3 MINUTES",
    ) else {
        panic!("negative numbers");
    };
    assert_eq!(def.as_of, Some(-1));
    assert_eq!(def.retain_ms, Some(-86_400_000));
    assert_eq!(def.min_snapshots, Some(-2));
    assert_eq!(def.max_snapshot_age_ms, Some(-180_000));
    let ast::AlterTableAction::CreateRef(def) =
        action("ALTER TABLE t CREATE TAG x RETAIN 9223372036854775807 DAYS")
    else {
        panic!("saturating");
    };
    assert_eq!(def.retain_ms, Some(i64::MAX));
}

/// The Hive form of `CHANGE COLUMN`, several changes in one statement, and table constraints.
#[test]
fn alter_table_takes_hive_changes_lists_and_constraints() {
    let action = |sql: &str| match tree(sql) {
        ast::Statement::AlterTable(a) => a.action,
        other => panic!("{sql}: {other:?}"),
    };
    let ast::AlterTableAction::ChangeColumn {
        change: true,
        action: ast::ChangeColumnAction::Hive(hive),
        ..
    } = action("ALTER TABLE t CHANGE COLUMN a b INT NOT NULL COMMENT 'x' AFTER c")
    else {
        panic!("Hive form");
    };
    assert_eq!(hive.new_name.value, "b");
    assert!(hive.not_null);
    assert_eq!(hive.comment.as_deref(), Some("x"));
    assert!(matches!(
        hive.position,
        Some(ast::ChangeColumnAction::After(_))
    ));
    for (verb, is_change) in [("CHANGE", true), ("ALTER", false)] {
        let ast::AlterTableAction::AlterColumns {
            change, changes, ..
        } = action(&format!(
            "ALTER TABLE t {verb} COLUMN a TYPE BIGINT, b COMMENT 'x'"
        ))
        else {
            panic!("{verb} list");
        };
        assert_eq!((change, changes.len()), (is_change, 2));
    }
    let ast::AlterTableAction::AddConstraint(c) =
        action("ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0) ENFORCED")
    else {
        panic!("ADD CONSTRAINT");
    };
    assert_eq!(c.name.map(|n| n.value).as_deref(), Some("c"));
    assert!(matches!(c.kind, ast::TableConstraintKind::Check(_)));
    assert_eq!(c.characteristics.len(), 1);
    let ast::AlterTableAction::AddConstraint(c) = action("ALTER TABLE t ADD PRIMARY KEY (a, b)")
    else {
        panic!("unnamed constraint");
    };
    assert!(c.name.is_none());
    for (sql, exists) in [
        ("ALTER TABLE t DROP CONSTRAINT c", false),
        ("ALTER TABLE t DROP CONSTRAINT IF EXISTS c CASCADE", true),
    ] {
        let ast::AlterTableAction::DropConstraint {
            name, if_exists, ..
        } = action(sql)
        else {
            panic!("{sql}");
        };
        assert_eq!((name.value.as_str(), if_exists), ("c", exists));
    }
    let before_4_1 = ParserOptions {
        table_constraints: false,
        ..v43()
    };
    for sql in [
        "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0)",
        "ALTER TABLE t DROP CONSTRAINT c",
    ] {
        assert!(
            crate::parser::parse_statement_unchecked(sql, before_4_1).is_err(),
            "{sql}"
        );
    }
}

/// What `ALTER TABLE` parses and then refuses: a rename or `NOT NULL` through the Hive form, and an
/// unenforced `CHECK` (goldens `alter-table-refusals`).
#[test]
fn alter_table_refuses_hive_renames_and_unenforced_checks() {
    use krishiv_common::error::ErrorClass;
    for (sql, class) in [
        (
            "ALTER TABLE t CHANGE COLUMN a new_a INT",
            ErrorClass::LegacyErrorTemp0034,
        ),
        (
            "ALTER TABLE t CHANGE COLUMN a a INT NOT NULL",
            ErrorClass::LegacyErrorTemp0034,
        ),
        (
            "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0) NOT ENFORCED",
            ErrorClass::UnsupportedConstraintCharacteristic,
        ),
    ] {
        let e = parse_statement(sql, &v43()).expect_err(sql);
        assert_eq!(e.error.error_class(), class, "{sql}");
    }
}

/// Delta's `ALTER TABLE .. CLUSTER BY`: column paths, or `NONE`. `AUTO` is Databricks', not Delta's.
#[test]
fn alter_table_cluster_by() {
    let columns = |sql: &str| match tree(sql) {
        ast::Statement::AlterTable(a) => match a.action {
            ast::AlterTableAction::ClusterBy(columns) => columns
                .iter()
                .map(|c| {
                    let parts = match c {
                        ast::ColumnName::Ident(i) => std::slice::from_ref(i),
                        ast::ColumnName::Path(parts) => parts.as_slice(),
                        other => panic!("{sql}: {other:?}"),
                    };
                    let parts: Vec<&str> = parts.iter().map(|p| p.value.as_str()).collect();
                    parts.join("|")
                })
                .collect::<Vec<_>>(),
            other => panic!("{sql}: {other:?}"),
        },
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(
        columns("ALTER TABLE t CLUSTER BY (a, s.b, `x.y`)"),
        ["a", "s|b", "x.y"]
    );
    assert!(columns("ALTER TABLE t CLUSTER BY NONE").is_empty());
    for refused in ["AUTO", "()", "a", "", "(a) b"] {
        let sql = format!("ALTER TABLE t CLUSTER BY {refused}");
        assert!(
            crate::parser::parse_statement_unchecked(&sql, v43()).is_err(),
            "{sql}"
        );
    }
}
