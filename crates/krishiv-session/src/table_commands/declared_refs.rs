// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE t CREATE|REPLACE|DROP BRANCH|TAG ..` on a declared Iceberg catalog's table (W5b,
//! design `0.4-iceberg-branches-tags` §3): the statement is Iceberg's extension grammar, so it runs
//! as the catalog's internal `__alter_refs` procedure, which commits the ref updates. The table's
//! `Modify` privilege is asked first, as for `CALL`; a table of the session catalog is refused by name.

use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivUnsupportedFeature, TableOrViewNotFound,
};
use krishiv_plan::procedure::{ProcedureContext, ProcedureValue};
use krishiv_sql::ast::{AlterTable, AlterTableAction, RefMode};

use crate::dataframe::DataFrame;
use crate::session::Session;

/// The catalog's internal procedure (`krishiv-connectors-iceberg` `maintenance::ALTER_REFS`).
const ALTER_REFS: &str = "__alter_refs";

fn unsupported() -> KrishivError {
    KrishivUnsupportedFeature {
        feature:
            "ALTER TABLE .. CREATE|REPLACE|DROP BRANCH|TAG on a table that is not in a declared \
                  Iceberg catalog"
                .to_owned(),
    }
    .into()
}

impl Session {
    /// Runs a branch or tag `ALTER TABLE` (`a.action` is `CreateRef` or `DropRef`).
    pub(crate) async fn exec_alter_refs(&self, a: &AlterTable) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let Some(parts) = self.declared_write_parts(&a.table, &env)? else {
            return Err(unsupported());
        };
        let [catalog, namespace @ .., table] = parts.as_slice() else {
            return Err(unsupported());
        };
        let text = |s: &str| ProcedureValue::String(s.to_owned());
        let long = |n: Option<i64>| n.map_or(ProcedureValue::Null, ProcedureValue::Long);
        let mut named: Vec<String> = namespace.to_vec();
        named.push(table.clone());
        let not_found = || TableOrViewNotFound {
            // Iceberg's `NoSuchTableException` prints the identifier plain (golden `create-branch.missing-table`).
            relation_name: named.join("."),
            search_path: self.search_path(),
        };
        // No namespace: with two parts, `table_ident` would read the catalog's name as one.
        if namespace.is_empty() {
            return Err(not_found().into());
        }
        // The full name: `table_ident` and the connector drop a leading part that equals the catalog's name.
        let shown = crate::call::quote_all(&parts);
        let args = match &a.action {
            AlterTableAction::CreateRef(def) => vec![
                text(&shown),
                text("create"),
                text(if def.tag { "tag" } else { "branch" }),
                text(&def.name.value),
                text(match def.mode {
                    RefMode::Create => "create",
                    RefMode::IfNotExists => "if_not_exists",
                    RefMode::Replace => "replace",
                    RefMode::CreateOrReplace => "create_or_replace",
                }),
                long(def.as_of),
                long(def.retain_ms),
                long(def.min_snapshots.map(i64::from)),
                long(def.max_snapshot_age_ms),
            ],
            AlterTableAction::DropRef {
                tag,
                name,
                if_exists,
                ..
            } => vec![
                text(&shown),
                text("drop"),
                text(if *tag { "tag" } else { "branch" }),
                text(&name.value),
                text(if *if_exists {
                    "if_exists"
                } else {
                    "must_exist"
                }),
                ProcedureValue::Null,
                ProcedureValue::Null,
                ProcedureValue::Null,
                ProcedureValue::Null,
            ],
            _ => return Err(unsupported()),
        };
        let view = self.declared_catalogs();
        let Some(built) = view.built(catalog) else {
            return Err(unsupported());
        };
        let (built, caller) = built?;
        let id = crate::call::table_ident(catalog, &shown)?;
        self.authorize_privilege(
            &krishiv_plan::analyzer::Securable::Table(id.clone()),
            krishiv_plan::analyzer::Privilege::Modify,
            krishiv_sql::StatementClass::Ddl,
        )
        .await?;
        let mut inputs = self.procedure_inputs();
        if view.confines() {
            inputs = crate::catalog::confined_inputs(
                inputs,
                &[catalog.clone(), "system".to_owned(), ALTER_REFS.to_owned()],
            )?;
        }
        let procedure = built
            .load_procedure(&caller, inputs, ALTER_REFS)
            .await
            .map_err(|e| match e.error_class() {
                // A catalog without procedures has no refs to alter: refuse the statement.
                ErrorClass::MissingCatalogAbilityProcedures => unsupported(),
                _ => e,
            })?
            .ok_or_else(unsupported)?;
        let ctx = ProcedureContext::new(
            catalog.clone(),
            Some(std::sync::Arc::clone(&self.state.memory)),
        );
        let result = procedure.call(&ctx, args).await;
        // Frames and plans that read the table analyze again, whether or not the commit landed.
        built.invalidate(&caller, &id);
        result.map_err(|e| match e.error_class() {
            ErrorClass::KrishivIcebergProcedureTableNotFound => not_found().into(),
            _ => e,
        })?;
        self.empty_frame().await
    }
}
