// SPDX-License-Identifier: Apache-2.0
//! `ALTER VIEW` and `ALTER TABLE` naming a temporary view, local or global.

use super::*;

impl Session {
    /// `ALTER VIEW` of a temporary view; `None` when `name` is none (4.2.0 and 4.3.0 runs, goldens
    /// `alter_view_*_temp`): `RENAME TO` renames it, `AS query` replaces its definition, and a view's
    /// properties and schema binding mode are refused.
    pub(super) async fn alter_temp_view(
        &self,
        a: &AlterView,
        name: &TableName,
        env: &QueryEnv,
        original: &str,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<Option<DataFrame>, KrishivError> {
        // `spark_catalog.global_temp.v` names no global temporary view (4.3.0 run).
        let three_parts = matches!(&a.name, DdlName::Parts(n) if n.parts.len() > 2);
        let global = !three_parts && self.global_entry_of(name, env);
        if !global && !self.temp_entry_of(name, env) {
            return Ok(None);
        }
        let operation = match &a.action {
            AlterViewAction::RenameTo { name: to, .. } => {
                return if global {
                    self.rename_global_view(name, to, env).await.map(Some)
                } else {
                    self.rename_temp_view(&a.name, name, to, env)
                        .await
                        .map(Some)
                };
            }
            AlterViewAction::SetQuery {
                query,
                schema_binding: None,
                ..
            } => {
                let view = CreateView {
                    or_replace: true,
                    if_not_exists: false,
                    name: Ident {
                        value: name.name.clone(),
                        quoted: false,
                        span: a.name.span(),
                    },
                    columns: Vec::new(),
                    collation: None,
                    query: query.clone(),
                    span: a.span,
                };
                return self
                    .create_temp_view(&view, global, ids, Some(original))
                    .await
                    .map(Some);
            }
            AlterViewAction::SetQuery { .. } | AlterViewAction::SetSchemaBinding(_) => {
                return Err(
                    krishiv_common::error::UnsupportedFeatureTemporaryViewWithSchemaBindingMode {}
                        .into(),
                );
            }
            AlterViewAction::SetTblProperties(..) => "ALTER VIEW ... SET TBLPROPERTIES",
            AlterViewAction::UnsetTblProperties { .. } => "ALTER VIEW ... UNSET TBLPROPERTIES",
            _ => return Err(unsupported("this ALTER VIEW")),
        };
        Err(krishiv_common::error::ExpectPermanentViewNotTemp {
            operation: operation.to_owned(),
            view_name: temp_name(name, global),
        }
        .into())
    }

    /// `ALTER TABLE` of a temporary view; `None` when the table is none or the action is checked elsewhere:
    /// `AlterTableRenameCommand` renames a temporary view before it checks the table's type, and its
    /// properties belong to `ALTER VIEW`.
    pub(super) async fn alter_table_of_temp_view(
        &self,
        a: &AlterTable,
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        if !matches!(
            a.action,
            AlterTableAction::RenameTo { .. }
                | AlterTableAction::SetTblProperties(..)
                | AlterTableAction::UnsetTblProperties { .. }
        ) {
            return Ok(None);
        }
        let name = self.table_name(&a.table, env)?;
        let global = self.global_entry_of(&name, env);
        if !global && !self.temp_entry_of(&name, env) {
            return Ok(None);
        }
        let operation = match &a.action {
            AlterTableAction::RenameTo { name: to, .. } => {
                return if global {
                    self.rename_global_view(&name, to, env).await.map(Some)
                } else {
                    self.rename_temp_view(&a.table, &name, to, env)
                        .await
                        .map(Some)
                };
            }
            AlterTableAction::SetTblProperties(..) => "ALTER TABLE ... SET TBLPROPERTIES",
            _ => "ALTER TABLE ... UNSET TBLPROPERTIES",
        };
        Err(krishiv_common::error::ExpectTableNotViewUseAlterView {
            operation: operation.to_owned(),
            view_name: temp_name(&name, global),
        }
        .into())
    }
}

/// A temporary view's name as Spark's errors quote it.
fn temp_name(name: &TableName, global: bool) -> String {
    let quote = |n: &str| format!("`{}`", n.replace('`', "``"));
    if global {
        format!(
            "{}.{}",
            quote(crate::catalog::GLOBAL_NAMESPACE),
            quote(&name.name)
        )
    } else {
        quote(&name.name)
    }
}
