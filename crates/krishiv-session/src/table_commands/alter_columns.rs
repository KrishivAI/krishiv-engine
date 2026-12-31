// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE ... CHANGE | ALTER COLUMN` and the table constraint actions on a file-source table: what
//! the session catalog takes, and Spark's refusals of the rest.

use krishiv_plan::analyzer::SparkProfile;
use krishiv_sql::ast::{Expr, ExprKind, TableConstraint, TableConstraintKind};

use super::*;

/// The operation of `ADD [CONSTRAINT name] ..`, whose table is looked up on the full search path.
pub(super) const ADD_CONSTRAINT: &str = "ALTER TABLE ... ADD CONSTRAINT";

/// What an `ALTER TABLE ... CHANGE | ALTER COLUMN` asks for.
pub(super) enum ColumnChange {
    /// The type and the `CHAR(n)` / `VARCHAR(n)` string the new type was written with.
    Type(DataType, Option<String>),
    /// The new comment; `None` removes it.
    Comment(Option<String>),
    /// The Hive form: the type, as in `Type`, and the comment when one is written.
    Full(DataType, Option<String>, Option<String>),
    Position,
    Nullability,
    /// The new default's text, checked before.
    SetDefault(String),
    DropDefault,
}

impl ColumnChange {
    /// The change a `CHANGE COLUMN` action asks for.
    pub(super) fn of_change(action: &ChangeColumnAction) -> Result<Self, KrishivError> {
        Ok(match action {
            ChangeColumnAction::Type(t) => {
                let (ty, declared) = t.to_column_type()?;
                Self::Type(ty, declared)
            }
            ChangeColumnAction::Comment(c) => Self::Comment(Some(c.clone())),
            ChangeColumnAction::First
            | ChangeColumnAction::After(_)
            | ChangeColumnAction::Hive {
                position: Some(_), ..
            } => Self::Position,
            ChangeColumnAction::SetNotNull | ChangeColumnAction::DropNotNull => Self::Nullability,
            ChangeColumnAction::Hive {
                data_type, comment, ..
            } => {
                let (ty, declared) = data_type.to_column_type()?;
                Self::Full(ty, declared, comment.clone())
            }
            _ => return Err(unsupported("this CHANGE COLUMN")),
        })
    }
}

/// The table's name as Spark's errors print it.
fn error_name(table: &CatalogTable) -> TableName {
    TableName {
        namespace: table.namespace.clone(),
        name: table.name.clone(),
        written: String::new(),
        bare: false,
        session_view: false,
    }
}

/// The index of the column an `ALTER | CHANGE COLUMN` names: a nested one is refused by name.
fn changed_column(
    table: &CatalogTable,
    column: &ColumnName,
    env: &QueryEnv,
) -> Result<usize, KrishivError> {
    if matches!(column, ColumnName::Path(_)) {
        return Err(table_operation(
            &error_name(table),
            "ALTER COLUMN with qualified column",
        ));
    }
    resolve_column(table, column, env)
}

/// The refusal of a list of column changes: every column is resolved first.
pub(super) fn bulk_refusal<'a>(
    table: &CatalogTable,
    columns: impl IntoIterator<Item = &'a ColumnName>,
    env: &QueryEnv,
) -> KrishivError {
    for column in columns {
        // A nested column of a list is refused as part of the list.
        if !matches!(column, ColumnName::Path(_))
            && let Err(e) = resolve_column(table, column, env)
        {
            return e;
        }
    }
    table_operation(&error_name(table), "ALTER COLUMN in bulk")
}

/// The operation a view refuses an `ALTER | CHANGE COLUMN` or a constraint action with; a column
/// change names the verb as `original`, the statement, writes it.
pub(super) fn view_operation(action: &AlterTableAction, original: &str) -> Option<&'static str> {
    match action {
        // A change's span, and that of a list's first change, starts at the verb.
        AlterTableAction::ChangeColumn { span, .. }
        | AlterTableAction::AlterColumn { span, .. } => {
            let change = original
                .get(span.start..)
                .and_then(|t| t.get(..6))
                .is_some_and(|verb| verb.eq_ignore_ascii_case("CHANGE"));
            Some(if change {
                "ALTER TABLE ... CHANGE COLUMN"
            } else {
                "ALTER TABLE ... ALTER COLUMN"
            })
        }
        AlterTableAction::AlterColumns(changes) => {
            changes.first().and_then(|c| view_operation(c, original))
        }
        AlterTableAction::DropConstraint { .. } => Some("ALTER TABLE ... DROP CONSTRAINT"),
        AlterTableAction::AddConstraint(_) => Some(ADD_CONSTRAINT),
        _ => None,
    }
}

impl Session {
    /// `ALTER TABLE ... CHANGE | ALTER COLUMN` on a file-source table (`ResolveSessionCatalog` and
    /// `AlterTableChangeColumnCommand`): only the comment and the default change; the type must
    /// stay the same, positions and nullability are refused, and partition columns cannot change.
    pub(super) fn change_column(
        &self,
        table: &mut CatalogTable,
        column: &ColumnName,
        change: ColumnChange,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let at = changed_column(table, column, env)?;
        let name = error_name(table);
        match change {
            ColumnChange::Position => {
                // Spark 3.5's text says `ALTER` for `AFTER`.
                let operation = if self.state.profile == SparkProfile::V3_5 {
                    "ALTER COLUMN ... FIRST | ALTER"
                } else {
                    "ALTER COLUMN ... FIRST | AFTER"
                };
                return Err(table_operation(&name, operation));
            }
            ColumnChange::Nullability => {
                return Err(table_operation(&name, "ALTER COLUMN ... SET NOT NULL"));
            }
            _ => {}
        }
        let written = match column {
            ColumnName::Ident(i) => i.value.clone(),
            _ => table.columns[at].name.clone(),
        };
        if table
            .layout
            .partition_columns
            .contains(&table.columns[at].name)
        {
            return Err(krishiv_common::error::CannotAlterPartitionColumn {
                table_name: name.quoted(),
                column_name: format!("`{}`", written.replace('`', "``")),
            }
            .into());
        }
        let current = &mut table.columns[at];
        match change {
            ColumnChange::Type(t, declared) | ColumnChange::Full(t, declared, _)
                if t != current.data_type || declared != current.char_varchar =>
            {
                return Err(current.change_type_error(name.quoted(), &t, declared.as_deref()));
            }
            ColumnChange::Comment(c) => current.comment = c,
            ColumnChange::Full(_, _, Some(c)) => current.comment = Some(c),
            ColumnChange::SetDefault(text) => current.default = Some(text),
            ColumnChange::DropDefault => current.default = None,
            _ => {}
        }
        Ok(())
    }

    /// The change of `SET DEFAULT e`: the column is resolved, then the default is checked against its type.
    pub(super) async fn default_change(
        &self,
        table: &CatalogTable,
        column: &ColumnName,
        e: &Expr,
        original: &str,
        env: &QueryEnv,
    ) -> Result<ColumnChange, KrishivError> {
        let column = &table.columns[changed_column(table, column, env)?];
        let text = original
            .get(e.span.start..e.span.end)
            .unwrap_or_default()
            .to_owned();
        self.check_column_default(
            &column.name,
            &column.data_type,
            e,
            &text,
            "ALTER TABLE ALTER COLUMN",
        )
        .await?;
        Ok(ColumnChange::SetDefault(text))
    }

    /// The refusal of `ADD CONSTRAINT` on a session-catalog table. Before Spark 4.1 the parser refuses the
    /// statement. 4.1 resolves the columns of a `CHECK` first and then fails without an error class, where
    /// Krishiv gives 4.2's error.
    pub(super) fn add_constraint_refusal(
        &self,
        table: &CatalogTable,
        constraint: &TableConstraint,
        env: &QueryEnv,
    ) -> KrishivError {
        if self.state.profile < SparkProfile::V4_2
            && let TableConstraintKind::Check(e) = &constraint.kind
        {
            return match check_columns(table, e, env) {
                Err(unresolved) => unresolved,
                Ok(()) => table_operation(&error_name(table), "ADD CONSTRAINT"),
            };
        }
        self.constraint_refusal(table, "ADD CONSTRAINT")
    }

    /// The refusal of `operation` (`ADD CONSTRAINT`, `DROP CONSTRAINT`) on a session-catalog table: Spark
    /// 4.1 names the constraint, 4.2 the action.
    pub(super) fn constraint_refusal(&self, table: &CatalogTable, operation: &str) -> KrishivError {
        let operation = if self.state.profile < SparkProfile::V4_2 {
            "table constraint"
        } else {
            operation
        };
        table_operation(&error_name(table), operation)
    }
}

/// Resolves the plain columns of the `CHECK` condition `e` in `table`.
fn check_columns(table: &CatalogTable, e: &Expr, env: &QueryEnv) -> Result<(), KrishivError> {
    let mut pending = vec![e];
    while let Some(e) = pending.pop() {
        if let ExprKind::Column(parts) = &e.kind
            && let [column] = parts.as_slice()
        {
            resolve_column(table, &ColumnName::Ident(column.clone()), env)?;
        }
        e.for_each_child(&mut |child| pending.push(child));
    }
    Ok(())
}
