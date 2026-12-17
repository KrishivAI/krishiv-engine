// SPDX-License-Identifier: Apache-2.0
//! Resolving a column named by an `ALTER TABLE` action to its index in the table.

use super::*;

/// The index of the column `column` names in `table` (Spark's `ResolveAlterTableCommands`): an unknown one is
/// `UNRESOLVED_COLUMN.WITH_SUGGESTION` listing the table's columns.
pub(super) fn resolve_column(
    table: &CatalogTable,
    column: &ColumnName,
    env: &QueryEnv,
) -> Result<usize, KrishivError> {
    let ColumnName::Ident(ident) = column else {
        return Err(unsupported_column_name(column));
    };
    let case_sensitive = env.analysis.conf.case_sensitive;
    table
        .columns
        .iter()
        .position(|c| {
            if case_sensitive {
                c.name == ident.value
            } else {
                c.name.eq_ignore_ascii_case(&ident.value)
            }
        })
        .ok_or_else(|| {
            UnresolvedColumnWithSuggestion {
                object_name: format!("`{}`", ident.value.replace('`', "``")),
                proposal: table
                    .columns
                    .iter()
                    .map(|c| format!("`{}`", c.name.replace('`', "``")))
                    .collect::<Vec<_>>()
                    .join(", "),
            }
            .into()
        })
}

/// The refusal of a column name that is no plain identifier: a nested path (only a Delta table
/// takes one) or `IDENTIFIER(..)`.
pub(super) fn unsupported_column_name(column: &ColumnName) -> KrishivError {
    unsupported(match column {
        ColumnName::Path(_) => "a nested column name in ALTER TABLE",
        _ => "IDENTIFIER() column names",
    })
}
