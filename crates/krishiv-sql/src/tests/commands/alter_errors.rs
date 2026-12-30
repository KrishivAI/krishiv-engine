// SPDX-License-Identifier: Apache-2.0
//! What `ALTER TABLE` and its column forms refuse while parsing: classes, positions and precedence.

use super::*;
use crate::ast::{AlterTableAction, ChangeColumnAction, DataTypeKind};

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
    let crate::ast::Statement::AlterTable(alter) =
        parse_statement(sql, &ParserOptions::default()).unwrap()
    else {
        panic!("{sql} is an ALTER TABLE");
    };
    let AlterTableAction::ChangeColumn { name, action, .. } = alter.action else {
        panic!("{sql} changes a column");
    };
    assert_eq!(name.error_label(), "a");
    let ChangeColumnAction::Hive {
        data_type,
        comment: None,
        position: None,
    } = action
    else {
        panic!("{sql}: {action:?}");
    };
    assert!(
        matches!(&data_type.kind, DataTypeKind::Primitive { name, args } if name == "int" && args.is_empty()),
        "{data_type:?}"
    );
    assert_eq!(sql.get(data_type.span.range()), Some("INT"));
    let sensitive = ParserOptions {
        case_sensitive: true,
        ..ParserOptions::default()
    };
    let e = parse_statement(sql, &sensitive).unwrap_err();
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0034);
}
