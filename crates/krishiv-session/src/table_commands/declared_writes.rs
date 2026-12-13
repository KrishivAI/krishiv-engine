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
//! (the table's partitioning is not known to the session), `REPLACE WHERE|ON|USING`, a
//! multi-table insert, a writer's create (an append `saveAsTable` of a missing table included),
//! replace or overwrite `saveAsTable`.
//!
//! A table without the capability is refused with Spark's error; a WARN line on
//! `krishiv::catalog` names the catalog's `option.write` (design `0.4-commit-protocol` §12.2).

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{
    IncompatibleTableChangeAfterAnalysisColumnsMismatch, KrishivError, TableOrViewNotFound,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{WriteMode, WriteRequest};
use krishiv_plan::analyzer::{NameForm, TableColumn, TableIdent, TableMeta};
use krishiv_plan::{BoundColumn, ReadSource, Scan};
use krishiv_sql::ast::DdlName;

use super::{TableName, unsupported};
use crate::catalog::CATALOG;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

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

/// The table `parts` (catalog first) as its catalog knows it; `None` for a name with no
/// namespace (`t` under `USE cat`), which names no table, as in Spark.
fn ident(parts: &[String]) -> Option<TableIdent> {
    match parts {
        [catalog, namespace @ .., name] if !namespace.is_empty() => Some(TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: name.clone(),
        }),
        _ => None,
    }
}

/// `INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH` when the table's columns now
/// (`current`) differ in name, order or type from the ones the rows were matched to
/// (`matched`), as Spark refuses a table changed after its DataFrame was analyzed.
fn refuse_changed_columns(
    quoted: &str,
    matched: &[TableColumn],
    current: &[TableColumn],
) -> Result<(), KrishivError> {
    let same = matched.len() == current.len()
        && matched
            .iter()
            .zip(current)
            .all(|(m, c)| m.name == c.name && m.data_type == c.data_type);
    if same {
        return Ok(());
    }
    let names = |cs: &[TableColumn]| {
        cs.iter()
            .map(|c| krishiv_common::names::quote_parts(std::slice::from_ref(&c.name)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    Err(IncompatibleTableChangeAfterAnalysisColumnsMismatch {
        table_name: quoted.to_owned(),
        errors: format!(
            "\n- columns changed from ({}) to ({})",
            names(matched),
            names(current)
        ),
    }
    .into())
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
        // The statement's snapshot, the one its access check read.
        let current = env.analysis.catalogs.current_catalog().to_owned();
        let namespace = env.analysis.catalogs.current_namespace().to_vec();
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
    /// query's loads), or `None` when there is no such table.
    ///
    /// # Errors
    /// The catalog's failures.
    async fn find_declared_target(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<Option<DeclaredTarget>, KrishivError> {
        let Some(id) = ident(parts) else {
            return Ok(None);
        };
        let Some(catalog) = env.catalog.declared_catalog(&id.catalog) else {
            return Ok(None);
        };
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        Ok(catalog
            .load_table(&id, None, form)
            .await?
            .map(|meta| DeclaredTarget {
                parts: meta.ident.parts(),
                meta,
            }))
    }

    /// `TABLE_OR_VIEW_NOT_FOUND` for the declared name `parts`.
    fn declared_not_found(&self, parts: &[String]) -> KrishivError {
        TableOrViewNotFound {
            relation_name: krishiv_common::names::quote_parts(parts),
            search_path: self.search_path(),
        }
        .into()
    }

    /// [`Self::find_declared_target`], a missing table being an error.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` when the catalog has no such table; the catalog's failures.
    pub(super) async fn load_declared_target(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<DeclaredTarget, KrishivError> {
        self.find_declared_target(parts, env)
            .await?
            .ok_or_else(|| self.declared_not_found(parts))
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
        let quoted = target.quoted();
        // The target is loaded and opened in the analysis that is planned, so the worker's
        // resolver finds the provider in this query's loads.
        let analysis = df.action_analysis().await?;
        // The mode is read from the configuration snapshot the write runs under, never from a
        // later one a concurrent `SET` could have changed.
        let mode = if !overwrite {
            WriteMode::Append
        } else if crate::session::partition_overwrite_is_dynamic(&analysis.env.config, options)? {
            // The session does not know the table's partitioning, and a truncate would drop the
            // partitions the rows do not reach.
            return Err(unsupported(
                "a dynamic partition overwrite of a declared catalog's table",
            ));
        } else {
            WriteMode::Truncate
        };
        let loaded = self
            .load_declared_target(&target.parts, &analysis.env)
            .await?;
        // The rows follow the columns of `target`; a table whose columns changed since then
        // (a concurrent schema change) would take them in another order.
        refuse_changed_columns(&quoted, &target.meta.columns, &loaded.meta.columns)?;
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
        if let Err(e) = provider.capabilities().check(&mode, &quoted) {
            tracing::warn!(
                target: "krishiv::catalog",
                catalog = %target.meta.ident.catalog,
                "the declared catalog's table {quoted} cannot be written: set \
                 krishiv.catalog.{}.option.write = true to write its tables (error class \
                 UNSUPPORTED_FEATURE.TABLE_OPERATION, docs/reference/errors/u.md#unsupported_featuretable_operation)",
                target.meta.ident.catalog
            );
            return Err(e);
        }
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
        let plan = physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
        let mut stream = Box::pin(self.run(&plan, &analysis.env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        // A cached relation of the table is stale now, as after the other write paths.
        self.state.cache.invalidate_table(&target.parts.join("."));
        Ok(())
    }

    /// The parts of the declared table a `DataFrameWriter` call names (`insertInto`,
    /// `writeTo(..).append()`, `saveAsTable`), or `None` for a session catalog table or a
    /// temporary view. Nothing is loaded: the access check comes first.
    ///
    /// # Errors
    /// A name that does not parse.
    pub(crate) fn writer_declared_parts(
        &self,
        table: &str,
        env: &QueryEnv,
    ) -> Result<Option<Vec<String>>, KrishivError> {
        Ok(self.declared_parts(self.writer_parts(table)?, env))
    }

    /// A `DataFrameWriter` append (`overwrite`: a truncate) of `df` into the declared table
    /// `parts` names: the access check of the `INSERT` it stands for (`MODIFY`), made before the
    /// catalog is asked, so a principal without it learns nothing of which tables exist; then
    /// the table is loaded and the rows matched to its columns (`by_name`: by name, else by
    /// position) as an `INSERT` matches them, written by the table's own writer. `false` when
    /// the catalog has no such table (nothing written).
    ///
    /// # Errors
    /// `42501` without `MODIFY`; the catalog's failures; [`Self::insert_rows`]' and
    /// [`Self::write_declared`]'s.
    pub(super) async fn writer_insert_declared(
        &self,
        parts: &[String],
        df: &DataFrame,
        by_name: bool,
        overwrite: bool,
        options: &BTreeMap<String, OptionValue>,
        env: &QueryEnv,
    ) -> Result<bool, KrishivError> {
        let text = if overwrite {
            "INSERT OVERWRITE TABLE {} SELECT 1"
        } else {
            "INSERT INTO {} SELECT 1"
        };
        let text = text.replace("{}", &krishiv_common::names::quote_parts(parts));
        let statement = krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
        let class = krishiv_sql::classify(&statement);
        self.authorize_statement(&statement, class, env).await?;
        let Some(target) = self.find_declared_target(parts, env).await? else {
            return Ok(false);
        };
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
            declared: Some(&target),
        };
        self.insert_rows(&name, &table, df, &insert).await?;
        Ok(true)
    }

    /// [`Self::writer_insert_declared`], a missing table being `TABLE_OR_VIEW_NOT_FOUND`
    /// (`insertInto`, `writeTo(..).append()`).
    ///
    /// # Errors
    /// As [`Self::writer_insert_declared`]; `TABLE_OR_VIEW_NOT_FOUND`.
    pub(super) async fn writer_insert_declared_existing(
        &self,
        parts: &[String],
        df: &DataFrame,
        by_name: bool,
        overwrite: bool,
        options: &BTreeMap<String, OptionValue>,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        if self
            .writer_insert_declared(parts, df, by_name, overwrite, options, env)
            .await?
        {
            Ok(())
        } else {
            Err(self.declared_not_found(parts))
        }
    }
}
