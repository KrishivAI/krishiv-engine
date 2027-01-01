// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE [TABLE] [EXTENDED]` of a table in a declared Iceberg catalog: what a dbt incremental
//! model or snapshot reads before it writes (the columns, and `Provider: iceberg`).
//!
//! Only catalogs that hold Iceberg tables and nothing else answer (`iceberg-rest`, `sqlite`); every
//! other catalog keeps its refusal. The extended part lists the name and the provider only: no
//! partitioning, location or properties yet.

use krishiv_common::error::{KrishivError, TableOrViewNotFound};
use krishiv_common::names::quote_parts;
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{NameForm, Privilege, Securable, TableIdent, TableKind};

use super::s;
use crate::analyze::command_schema as cols;
use crate::catalog_decl::CatalogType;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

impl Session {
    /// The answer for `parts` (canonical catalog first), or `None` when this is not a table a
    /// declared Iceberg catalog describes, so the caller's own path (and refusal) applies.
    pub(super) async fn describe_declared_table(
        &self,
        parts: &[String],
        extended: bool,
        env: &QueryEnv,
    ) -> Option<Result<DataFrame, KrishivError>> {
        let [catalog, namespace @ .., name] = parts else {
            return None;
        };
        let declared = self.declared_catalogs();
        if !matches!(
            declared.kind(catalog),
            Some(CatalogType::IcebergRest | CatalogType::Sqlite)
        ) {
            return None;
        }
        let built = declared.catalog(catalog)?;
        let id = TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: name.clone(),
        };
        // `Browse`, as for a table of the session catalog, and before the catalog is asked: a
        // denied name answers alike whether the table exists or not.
        if let Err(e) = self
            .authorize_shown(&Securable::Table(id.clone()), Privilege::Browse)
            .await
        {
            return Some(Err(e));
        }
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        let meta = match built.load_table(&id, TableRead::Current, form).await {
            Ok(Some(meta)) => meta,
            Ok(None) => {
                return Some(Err(TableOrViewNotFound {
                    relation_name: quote_parts(parts),
                    search_path: self.search_path(),
                }
                .into()));
            }
            Err(e) => return Some(Err(e)),
        };
        if meta.kind != TableKind::Table {
            return None;
        }
        let mut rows: Vec<Vec<Option<String>>> = meta
            .columns
            .iter()
            .map(|c| {
                vec![
                    s(&c.name),
                    s(c.char_varchar
                        .clone()
                        .unwrap_or_else(|| c.data_type.catalog_string())),
                    meta.column_comments.get(&c.name).cloned(),
                ]
            })
            .collect();
        if extended {
            rows.push(vec![s(""), s(""), s("")]);
            rows.push(vec![s("# Detailed Table Information"), s(""), s("")]);
            rows.push(vec![s("Name"), s(parts.join(".")), s("")]);
            rows.push(vec![s("Provider"), s("iceberg"), s("")]);
        }
        Some(self.ordered_frame(cols::DESCRIBE_TABLE, &[], rows).await)
    }
}
