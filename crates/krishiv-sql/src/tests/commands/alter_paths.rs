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
    assert!(matches!(
        &positions[0],
        Some(ast::ChangeColumnAction::After(_))
    ));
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
    let ast::AlterTableAction::AlterColumn { name, .. } =
        action("ALTER TABLE t ALTER COLUMN m.value.v COMMENT 'x'")
    else {
        panic!("ALTER COLUMN");
    };
    assert_eq!(path(&name), ["m", "value", "v"]);
    let ast::AlterTableAction::ChangeColumn { name, .. } =
        action("ALTER TABLE t CHANGE COLUMN s.x SET NOT NULL")
    else {
        panic!("CHANGE COLUMN");
    };
    assert_eq!(path(&name), ["s", "x"]);
    // A column of `CREATE TABLE` is one identifier.
    assert!(crate::parser::parse_statement_unchecked("CREATE TABLE t (a.b INT)", v43()).is_err());
}
