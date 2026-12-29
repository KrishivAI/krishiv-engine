// SPDX-License-Identifier: Apache-2.0
//! `SHOW AI INDEXES [ON t]`: one row per index, with the reason when it cannot be used.

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_sql::ast::DdlName;
use krishiv_types::DataType;

use super::Result;
use super::manifest::{Loaded, READER};
use super::property::{Held, On, Op};
use crate::analyze::command_schema::CommandColumn;
use crate::dataframe::DataFrame;
use crate::functions::col;
use crate::session::{QueryEnv, Session};
#[cfg(feature = "delta")]
use crate::store::CatalogStore as _;

const SHOW: &[CommandColumn] = &[
    CommandColumn::new("name"),
    CommandColumn::new("table"),
    CommandColumn::nullable("column"),
    CommandColumn::nullable("index_type"),
    CommandColumn::nullable("metric"),
    CommandColumn::nullable("version"),
    CommandColumn::nullable("rows"),
    CommandColumn::nullable("lists"),
    CommandColumn::nullable("keyword"),
    CommandColumn::nullable("reason"),
];

/// Whether `e` says that a listed table is of a kind that has no index, or is gone since.
pub(super) fn has_no_index(e: &KrishivError) -> bool {
    matches!(
        e.error_class(),
        ErrorClass::KrishivAiIndexUnsupportedTable
            | ErrorClass::KrishivCatalogTableUnsupported
            | ErrorClass::KrishivIcebergProcedureTableNotFound
            | ErrorClass::TableOrViewNotFound
    )
}

impl Session {
    pub(super) async fn show_ai_indexes(
        &self,
        table: Option<&DdlName>,
        env: &QueryEnv,
    ) -> Result<DataFrame> {
        let mut rows = Vec::new();
        if let Some(table) = table {
            let on = self.ai_index_on(table, "", "SHOW AI INDEXES", env)?;
            rows.extend(self.ai_index_row(&on).await?);
        } else {
            for on in self.tables_with_indexes(env).await? {
                match self.ai_index_row(&on).await {
                    Ok(row) => rows.extend(row),
                    Err(e) if has_no_index(&e) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        let frame = self.ordered_frame(SHOW, &[], rows).await?;
        let typed = frame.select(SHOW.iter().map(|c| {
            if matches!(c.name, "rows" | "lists") {
                col(c.name).cast(DataType::Long).alias(c.name)
            } else {
                col(c.name)
            }
        }));
        typed.analyzed_in(self.query_env()).await?;
        Ok(typed)
    }

    /// The tables of the current namespace that could have an index and that the caller may list.
    async fn tables_with_indexes(&self, env: &QueryEnv) -> Result<Vec<On>> {
        let catalog = env.analysis.catalogs.current_catalog();
        let namespace = env.analysis.catalogs.current_namespace();
        if let Some(tables) = self.declared_tables(catalog, namespace).await {
            return tables?
                .into_iter()
                .map(|name| {
                    let mut parts = vec![catalog.to_owned()];
                    parts.extend(namespace.iter().cloned());
                    parts.push(name);
                    On::declared(&parts)
                })
                .collect();
        }
        #[cfg(feature = "delta")]
        {
            let tables = self.state.catalog.store.tables_in(&namespace.join("."));
            let listed = self.listed_relations(tables).await;
            Ok(listed
                .into_iter()
                .filter(|t| crate::table_commands::is_delta_table(t))
                .map(On::delta)
                .collect())
        }
        #[cfg(not(feature = "delta"))]
        Ok(Vec::new())
    }

    /// The row of the table's index; `None` without one of its own.
    async fn ai_index_row(&self, on: &On) -> Result<Option<Vec<Option<String>>>> {
        let state = self.ai_index_property(on, "", Op::Get).await?;
        let Held::Ours(pointer, _) = state.held() else {
            return Ok(None);
        };
        let current = match self.ai_index_folder(on, &pointer.location) {
            Ok(folder) => folder.current().await,
            Err(e) => Err(e),
        };
        let reason = match current {
            Ok(Some((_, Loaded::Ready(m)))) if m.table_uuid == state.uuid => {
                let metric = m.has_vectors().then(|| m.metric.name().to_owned());
                return Ok(Some(vec![
                    Some(pointer.name),
                    Some(on.shown.clone()),
                    Some(m.column),
                    Some(m.kind.name().to_owned()),
                    metric,
                    Some(m.version),
                    Some(m.rows.to_string()),
                    Some(m.lists.to_string()),
                    m.keyword.map(|k| k.column),
                    None,
                ]));
            }
            Ok(Some((_, Loaded::Ready(_)))) => "its files belong to another table".to_owned(),
            Ok(Some((_, Loaded::TooNew { required, .. }))) => {
                format!("it needs reader {required}, this version has reader {READER}")
            }
            Ok(Some((_, Loaded::Damaged(reason)))) => reason,
            Ok(None) => "its folder has no manifest".to_owned(),
            Err(e) => format!("its files cannot be read ({})", e.error_class().name()),
        };
        let mut row = vec![None; SHOW.len()];
        row[0] = Some(pointer.name);
        row[1] = Some(on.shown.clone());
        row[SHOW.len() - 1] = Some(reason);
        Ok(Some(row))
    }
}
