// SPDX-License-Identifier: Apache-2.0
//! `INSERT INTO|OVERWRITE` into a declared catalog's table (W1 step 2, design
//! `0.4-commit-protocol` §12.2). The name resolves as a read of it does: a first part naming a
//! declared catalog the session sees, or a name under a declared current catalog (`USE cat.ns`).
//! The rows are matched to the table's columns as for any table ([`Session::insert_rows`]), then
//! one query writes them into the table's own writer: the target is loaded in that query's
//! analysis, so the worker's resolver finds the provider opened for it, as a scan's.
//!
//! Spark's `TableCapabilityCheck` decides before anything runs: an append needs `BATCH_WRITE`,
//! an overwrite `TRUNCATE` or `OVERWRITE_BY_FILTER` (`UNSUPPORTED_FEATURE.TABLE_OPERATION`).
//! The DataFrame writers that stand for an `INSERT` take the same path: `insertInto` (by
//! position), `writeTo(..).append()` and an append `saveAsTable` (by name, Spark's
//! `AppendData.byName`). Not here yet: a static `PARTITION` spec, a dynamic partition overwrite
//! (the table's partitioning is not known to the session), `REPLACE WHERE|ON|USING`, a writer's
//! create, replace or overwrite `saveAsTable`.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{KrishivError, TableOrViewNotFound};
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{WriteMode, WriteRequest};
use krishiv_plan::analyzer::{NameForm, TableColumn, TableIdent, TableMeta};
use krishiv_plan::{BoundColumn, ReadSource, Scan};
use krishiv_sql::ast::DdlName;

use super::{TableName, unsupported};
use crate::catalog::CATALOG;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session, internal};

/// A declared catalog's table an `INSERT` names: its parts (catalog, namespace, name) and the
/// columns its catalog reports.
#[derive(Debug, Clone)]
pub(crate) struct DeclaredTarget {
    pub(crate) parts: Vec<String>,
    pub(crate) meta: TableMeta,
}

impl DeclaredTarget {
    /// The table as Spark names it in errors: every part quoted.
    pub(crate) fn quoted(&self) -> String {
        krishiv_common::names::quote_parts(&self.parts)
    }

    /// A catalog entry standing for the table while its rows are matched to its columns
    /// (never stored), and the name the session's checks give it.
    pub(crate) fn entry(&self) -> (TableName, Arc<crate::store::CatalogTable>) {
        let namespace = self.meta.ident.namespace.join(".");
        let name = TableName {
            namespace: namespace.clone(),
            name: self.meta.ident.name.clone(),
            written: self.quoted(),
            bare: false,
            session_view: false,
        };
        let table = crate::store::CatalogTable {
            namespace,
            name: self.meta.ident.name.clone(),
            managed: false,
            provider: String::new(),
            provider_written: String::new(),
            location: std::path::PathBuf::new(),
            columns: self
                .meta
                .columns
                .iter()
                .map(|c| {
                    crate::store::StoreColumn::plain(
                        c.name.clone(),
                        c.data_type.clone(),
                        c.nullable,
                    )
                })
                .collect(),
            options: BTreeMap::new(),
            properties: BTreeMap::new(),
            comment: None,
            created_ms: 0,
            root: std::path::PathBuf::new(),
            view: None,
            layout: crate::store::TableLayout::default(),
            column_stats: BTreeMap::new(),
            collation: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        (name, Arc::new(table))
    }
}

/// The table `parts` (catalog first) as its catalog knows it.
fn ident(parts: &[String]) -> Result<TableIdent, KrishivError> {
    match parts {
        [catalog, namespace @ .., name] if !namespace.is_empty() => Ok(TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: name.clone(),
        }),
        _ => Err(internal(format!(
            "a declared table name of {} parts",
            parts.len()
        ))),
    }
}

/// The bound columns of a scan reading `columns`.
fn bound(columns: &[TableColumn]) -> Vec<BoundColumn> {
    columns
        .iter()
        .zip(0_u64..)
        .map(|(c, i)| BoundColumn {
            id: krishiv_plan::AttrId(i),
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            nullable: c.nullable,
        })
        .collect()
}

impl Session {
    /// The parts (canonical catalog, namespace, name) of the declared catalog's table `name`
    /// names, or `None` when it names a session catalog table or a temporary view.
    ///
    /// # Errors
    /// An `IDENTIFIER()` name that does not evaluate.
    pub(crate) fn declared_write_parts(
        &self,
        name: &DdlName,
        env: &QueryEnv,
    ) -> Result<Option<Vec<String>>, KrishivError> {
        let parts = crate::access::ddl_parts(name, env)?;
        Ok(self.declared_parts(parts, env))
    }

    /// [`Self::declared_write_parts`] for the parts of a name.
    pub(crate) fn declared_parts(&self, parts: Vec<String>, env: &QueryEnv) -> Option<Vec<String>> {
        let declared = self.declared_catalogs();
        match parts.as_slice() {
            [first, _, _, ..] if !first.eq_ignore_ascii_case(CATALOG) => {
                if let Some(catalog) = declared.canonical(first) {
                    return Some(
                        std::iter::once(catalog)
                            .chain(parts[1..].iter().cloned())
                            .collect(),
                    );
                }
            }
            [first, _, ..]
                if first.eq_ignore_ascii_case(CATALOG) || self.is_catalog_name(first) =>
            {
                return None;
            }
            [view]
                if self
                    .state
                    .catalog
                    .exists(view, env.analysis.conf.case_sensitive) =>
            {
                return None;
            }
            _ => {}
        }
        let (current, namespace) = self.state.catalog.position_parts();
        if current == CATALOG
            || crate::system::is_system(&current)
            || declared.canonical(&current).is_none()
        {
            return None;
        }
        let full: Vec<String> = match parts.as_slice() {
            [table] => std::iter::once(current)
                .chain(namespace)
                .chain(std::iter::once(table.clone()))
                .collect(),
            _ => std::iter::once(current).chain(parts).collect(),
        };
        Some(full)
    }

    /// The declared table `parts` names, loaded through `env`'s catalogs (so recorded in its
    /// query's loads).
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` when the catalog has no such table; the catalog's failures.
    pub(super) async fn load_declared_target(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<DeclaredTarget, KrishivError> {
        let not_found = || -> KrishivError {
            TableOrViewNotFound {
                relation_name: krishiv_common::names::quote_parts(parts),
                search_path: self.search_path(),
            }
            .into()
        };
        let id = ident(parts)?;
        let catalog = env
            .catalog
            .declared_catalog(&id.catalog)
            .ok_or_else(not_found)?;
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        let meta = catalog
            .load_table(&id, None, form)
            .await?
            .ok_or_else(not_found)?;
        Ok(DeclaredTarget {
            parts: meta.ident.parts(),
            meta,
        })
    }

    /// The declared table an `INSERT` writes, for its column matching.
    ///
    /// # Errors
    /// As [`Self::load_declared_target`].
    pub(crate) async fn declared_insert_target(
        &self,
        parts: &[String],
    ) -> Result<DeclaredTarget, KrishivError> {
        self.load_declared_target(parts, &self.query_env()).await
    }

    /// Writes the rows of `df` (the table's columns, in its order) into the declared table
    /// `target`: an append, or with `overwrite` a truncate.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` when the table lacks the capability the mode needs;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a static partition or a dynamic overwrite; the table's
    /// open and write errors; analysis and execution errors.
    pub(crate) async fn write_declared(
        &self,
        target: &DeclaredTarget,
        df: &DataFrame,
        overwrite: bool,
        statics: &[(String, String)],
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        if !statics.is_empty() {
            return Err(unsupported(
                "INSERT ... PARTITION into a declared catalog's table",
            ));
        }
        let plain: BTreeMap<String, String> = options
            .iter()
            .map(|(k, v)| {
                v.as_plain()
                    .map(|v| (k.clone(), v.to_owned()))
                    .ok_or_else(|| unsupported("secret write options"))
            })
            .collect::<Result<_, _>>()?;
        let mode = if !overwrite {
            WriteMode::Append
        } else if crate::session::partition_overwrite_is_dynamic(&self.query_env().config, options)?
        {
            // The session does not know the table's partitioning, and a truncate would drop the
            // partitions the rows do not reach.
            return Err(unsupported(
                "a dynamic partition overwrite of a declared catalog's table",
            ));
        } else {
            WriteMode::Truncate
        };
        let quoted = target.quoted();
        // The target is loaded and opened in the analysis that is planned, so the worker's
        // resolver finds the provider in this query's loads.
        let analysis = df.action_analysis().await?;
        let loaded = self
            .load_declared_target(&target.parts, &analysis.env)
            .await?;
        let name = loaded.meta.ident.parts();
        let version = loaded.meta.version;
        let catalog = &analysis.env.catalog;
        catalog
            .open_declared_table(&name, version, &BTreeMap::new())
            .await?;
        let provider = catalog.declared_provider(&name, version).ok_or_else(|| {
            unsupported(&format!(
                "writing the tables of the declared catalog `{}`",
                target.meta.ident.catalog.replace('`', "``")
            ))
        })?;
        provider.capabilities().check(&mode, &quoted)?;
        let scan = Scan {
            source: ReadSource::Table {
                name,
                options: BTreeMap::new(),
            },
            output: bound(&loaded.meta.columns),
            version,
        };
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let mut request = WriteRequest::new(mode, &quoted, Arc::clone(physical.schema()));
        request.options = super::row_level::with_conf_user_metadata(plain, &analysis.env.config);
        super::row_level::apply_idempotency_key(&analysis.env.config, &mut request.options)?;
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.into_table_write(scan, TableWriteRequest::Write(request));
        let mut stream = Box::pin(self.run(&plan, &analysis.env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        Ok(())
    }

    /// The declared table a `DataFrameWriter` call names (`insertInto`, `writeTo(..).append()`,
    /// `saveAsTable`), loaded, or `None` for a session catalog table or a temporary view.
    ///
    /// # Errors
    /// A name that does not parse; [`Self::load_declared_target`]'s.
    pub(super) async fn writer_declared_target(
        &self,
        table: &str,
        env: &QueryEnv,
    ) -> Result<Option<DeclaredTarget>, KrishivError> {
        match self.declared_parts(self.writer_parts(table)?, env) {
            Some(parts) => Ok(Some(self.load_declared_target(&parts, env).await?)),
            None => Ok(None),
        }
    }

    /// A `DataFrameWriter` append (`overwrite`: a truncate) of `df` into the declared table
    /// `target`: the access check of the `INSERT` it stands for (`MODIFY`), then the rows
    /// matched to the table's columns (`by_name`: by name, else by position) as an `INSERT`
    /// matches them, written by the table's own writer.
    ///
    /// # Errors
    /// `42501` without `MODIFY`; [`Self::insert_rows`]' and [`Self::write_declared`]'s.
    pub(super) async fn writer_insert_declared(
        &self,
        target: &DeclaredTarget,
        df: &DataFrame,
        by_name: bool,
        overwrite: bool,
        options: &BTreeMap<String, OptionValue>,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let text = if overwrite {
            "INSERT OVERWRITE TABLE {} SELECT 1"
        } else {
            "INSERT INTO {} SELECT 1"
        };
        let text = text.replace("{}", &target.quoted());
        let statement = krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
        let class = krishiv_sql::classify(&statement);
        self.authorize_statement(&statement, class, env).await?;
        let (name, table) = target.entry();
        let insert = super::InsertTarget {
            listed: &[],
            by_name,
            overwrite,
            statics: &[],
            dry: false,
            options: Some(options),
            delta_name: None,
            delta_writer_options: false,
            sql_options: &[],
            declared: Some(target),
        };
        self.insert_rows(&name, &table, df, &insert).await
    }
}
