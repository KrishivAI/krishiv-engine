// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE ... CHANGE | ALTER COLUMN` on a file-source table, and the
//! refusal of `ADD | DROP CONSTRAINT` there.

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_sql::ast::{AlterTableAction, ColumnName, TableConstraint, TableConstraintKind};
use krishiv_types::DataType;

use super::{TableName, resolve_column, table_operation};
use crate::session::{QueryEnv, Session};
use crate::store::CatalogTable;

/// What an `ALTER TABLE ... CHANGE | ALTER COLUMN` asks for.
pub(super) enum ColumnChange {
    /// The type and the `CHAR(n)` / `VARCHAR(n)` string the new type was written with.
    Type(DataType, Option<String>),
    /// The new comment; `None` removes it.
    Comment(Option<String>),
    Position,
    Nullability,
    DropDefault,
}

/// The error of a table constraint on a file-source table; `Ok` for every other action.
pub(super) fn refuse_constraint(
    action: &AlterTableAction,
    name: &TableName,
    profile: SparkProfile,
) -> Result<(), KrishivError> {
    let operation = match action {
        // Spark 4.1 has one name for both operations. It fails without an error class on a CHECK, where
        // Krishiv gives Spark 4.2's error.
        AlterTableAction::AddConstraint(TableConstraint {
            kind:
                TableConstraintKind::PrimaryKey(_)
                | TableConstraintKind::ForeignKey(_)
                | TableConstraintKind::Unique(_),
            ..
        })
        | AlterTableAction::DropConstraint { .. }
            if profile < SparkProfile::V4_2 =>
        {
            "table constraint"
        }
        AlterTableAction::AddConstraint(_) => "ADD CONSTRAINT",
        AlterTableAction::DropConstraint { .. } => "DROP CONSTRAINT",
        _ => return Ok(()),
    };
    Err(table_operation(name, operation))
}

impl Session {
    /// `ALTER TABLE ... CHANGE | ALTER COLUMN` on a file-source table (`ResolveSessionCatalog` and
    /// `AlterTableChangeColumnCommand`): only the comment changes, and the default can be dropped; the type
    /// must stay the same, positions and nullability are refused, and partition columns cannot change.
    pub(super) fn change_column(
        &self,
        table: &mut CatalogTable,
        column: &ColumnName,
        change: ColumnChange,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let at = resolve_column(table, column, env)?;
        let name = TableName {
            namespace: table.namespace.clone(),
            name: table.name.clone(),
            written: String::new(),
            bare: false,
            session_view: false,
        };
        match change {
            ColumnChange::Position => {
                return Err(table_operation(&name, "ALTER COLUMN ... FIRST | AFTER"));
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
            ColumnChange::Type(t, declared)
                if t != current.data_type || declared != current.char_varchar =>
            {
                return Err(current.change_type_error(name.quoted(), &t, declared.as_deref()));
            }
            ColumnChange::Comment(c) => current.comment = c,
            ColumnChange::DropDefault => current.default = None,
            _ => {}
        }
        Ok(())
    }
}
