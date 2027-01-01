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
//! replace or overwrite `saveAsTable`. An Iceberg table saved to by its path takes the same write
//! (`iceberg_path.rs`), with its own access check.
//!
//! A table without the capability is refused with Spark's error; a WARN line on
//! `krishiv::catalog` names the catalog's `option.write` (design `0.4-commit-protocol` §12.2).

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{
    IncompatibleTableChangeAfterAnalysisColumnsMismatch, KrishivError,
    KrishivMvTableMetadataUnsupported, TableOrViewNotFound,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::mv_table::MvTarget;
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};
use krishiv_plan::analyzer::{NameForm, TableColumn, TableIdent, TableMeta};
use krishiv_plan::{BoundColumn, ReadSource, Scan};
use krishiv_sql::ast::DdlName;
use krishiv_types::{DataType, StructField};

use super::{TableName, unsupported};
use crate::catalog::CATALOG;
use crate::catalog_registry::PATH_CATALOG;
use crate::dataframe::{Analysis, DataFrame};
use crate::session::{QueryEnv, Session};

/// A declared catalog's table an `INSERT` names: its parts (catalog, namespace, name) and the
/// columns its catalog reports.
#[derive(Debug, Clone)]
pub(crate) struct DeclaredTarget {
    pub(crate) parts: Vec<String>,
    pub(crate) meta: TableMeta,
}

/// [`DeclaredTarget::is_path`] of the table `id`.
fn is_path(id: &TableIdent) -> bool {
    id.catalog == PATH_CATALOG && id.namespace.is_empty()
}

/// [`DeclaredTarget::quoted`] of the table `id`, which a statement names `parts`.
fn quoted(id: &TableIdent, parts: &[String]) -> String {
    if is_path(id) {
        let mut parts = vec![PATH_CATALOG.to_owned()];
        parts.extend(crate::iceberg_paths::relation(&id.name));
        return krishiv_common::names::quote_parts(&parts);
    }
    krishiv_common::names::quote_parts(parts)
}

impl DeclaredTarget {
    /// The table as Spark names it in errors: every part quoted. A table opened by its path is
    /// `default_iceberg`, its directory's parent and its directory's name, as Iceberg names it.
    pub(crate) fn quoted(&self) -> String {
        quoted(&self.meta.ident, &self.parts)
    }

    /// Whether this is an Iceberg table opened by its path (`save(path)`). Only
    /// [`Session::path_target`] makes one: every other target has a namespace ([`ident`]).
    fn is_path(&self) -> bool {
        is_path(&self.meta.ident)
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
            created_with_path: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        (name, Arc::new(table))
    }
}

/// The table `parts` (catalog first) as its catalog knows it; `None` for a name with no
/// namespace (`t` under `USE cat`), which names no table, as in Spark. So an `INSERT` never
/// reaches a table of the path catalog by name: its access check would ask for a table, not
/// for the path.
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
/// (`current`) are not the ones the rows were matched to (`matched`): Spark 4.3.0's
/// `V2Reference.validateNoChanges` (`SchemaUtils.validateSchemaCompatibility` with
/// `PROHIBIT_CHANGES`), one line per change. Columns match by name (`case_sensitive` as the
/// session's resolver): type and nested nullability changes, then removed, then added columns.
/// Divergence: the rows go to the table by position, so a reorder of the same columns, which
/// Spark accepts, is refused here with a further line naming both orders.
fn refuse_changed_columns(
    quoted: &str,
    matched: &[TableColumn],
    current: &[TableColumn],
    case_sensitive: bool,
) -> Result<(), KrishivError> {
    let fields = |cs: &[TableColumn]| {
        cs.iter()
            .map(|c| StructField::new(c.name.clone(), c.data_type.clone(), c.nullable))
            .collect::<Vec<_>>()
    };
    let (before, after) = (fields(matched), fields(current));
    let mut errors = Vec::new();
    compare_fields(&before, &after, &[], case_sensitive, &mut errors);
    if errors.is_empty() {
        let key = |f: &StructField| fold(f.name(), case_sensitive);
        if before.iter().map(key).ne(after.iter().map(key)) {
            let names = |fs: &[StructField]| {
                fs.iter()
                    .map(|f| quoted_path(&[], f.name()))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            errors.push(format!(
                "column order has changed from ({}) to ({})",
                names(&before),
                names(&after)
            ));
        }
    }
    if errors.is_empty() {
        return Ok(());
    }
    Err(IncompatibleTableChangeAfterAnalysisColumnsMismatch {
        table_name: quoted.to_owned(),
        errors: format!("- {}", errors.join("\n- ")),
    }
    .into())
}

/// A column name as the resolver compares it (`SchemaUtils.index`).
fn fold(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_owned()
    } else {
        name.to_lowercase()
    }
}

/// `path :+ name` as Spark's `fullyQuoted`: every part quoted.
fn quoted_path(path: &[String], name: &str) -> String {
    path.iter()
        .map(String::as_str)
        .chain(std::iter::once(name))
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

/// `SchemaUtils.formatField`: the quoted path, the SQL type and `NOT NULL` when not nullable.
fn format_field(path: &[String], field: &StructField) -> String {
    let name = quoted_path(path, field.name());
    let sql = field.data_type().sql();
    if field.nullable() {
        format!("{name} {sql}")
    } else {
        format!("{name} {sql} NOT NULL")
    }
}

/// The struct arm of `SchemaUtils.validateTypeCompatibility`: each field of `before` in order
/// (changed or removed), then each field only `after` has (added). Spark walks a Scala `Map`, which
/// keeps the declared order only up to four fields; with more, its lines can come in another order.
fn compare_fields(
    before: &[StructField],
    after: &[StructField],
    path: &[String],
    case_sensitive: bool,
    errors: &mut Vec<String>,
) {
    let find = |fs: &[StructField], name: &str| {
        let key = fold(name, case_sensitive);
        fs.iter()
            .find(|f| fold(f.name(), case_sensitive) == key)
            .cloned()
    };
    for field in before {
        match find(after, field.name()) {
            Some(other) => {
                let mut nested = path.to_vec();
                nested.push(field.name().to_owned());
                compare_types(
                    field.data_type(),
                    other.data_type(),
                    (field.nullable(), other.nullable()),
                    &nested,
                    case_sensitive,
                    errors,
                );
            }
            None => errors.push(format!("{} has been removed", format_field(path, field))),
        }
    }
    for other in after {
        if find(before, other.name()).is_none() {
            errors.push(format!("{} has been added", format_field(path, other)));
        }
    }
}

/// `SchemaUtils.validateTypeCompatibility` for one value at `path`: its nullability, then its
/// type, into structs, array elements and map keys and values.
fn compare_types(
    before: &DataType,
    after: &DataType,
    (nullable, other_nullable): (bool, bool),
    path: &[String],
    case_sensitive: bool,
    errors: &mut Vec<String>,
) {
    let shown = || {
        path.split_last()
            .map(|(last, parent)| quoted_path(parent, last))
            .unwrap_or_default()
    };
    if nullable && !other_nullable {
        errors.push(format!("{} is no longer nullable", shown()));
    } else if !nullable && other_nullable {
        errors.push(format!("{} is nullable now", shown()));
    }
    let child = |part: &str| {
        let mut p = path.to_vec();
        p.push(part.to_owned());
        p
    };
    match (before, after) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            compare_fields(a.fields(), b.fields(), path, case_sensitive, errors);
        }
        (DataType::Array(a), DataType::Array(b)) => compare_types(
            a.element_type(),
            b.element_type(),
            (a.contains_null(), b.contains_null()),
            &child("element"),
            case_sensitive,
            errors,
        ),
        (DataType::Map(a), DataType::Map(b)) => {
            compare_types(
                a.key_type(),
                b.key_type(),
                (false, false),
                &child("key"),
                case_sensitive,
                errors,
            );
            compare_types(
                a.value_type(),
                b.value_type(),
                (a.value_contains_null(), b.value_contains_null()),
                &child("value"),
                case_sensitive,
                errors,
            );
        }
        _ if before != after => errors.push(format!(
            "{} type has changed from {} to {}",
            shown(),
            before.sql(),
            after.sql()
        )),
        _ => {}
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

/// The refusal of a write to a declared catalog that takes none.
fn no_writes(meta: &TableMeta) -> KrishivError {
    unsupported(&format!(
        "writing the tables of the declared catalog `{}`",
        meta.ident.catalog.replace('`', "``")
    ))
}

/// Checks that `provider` takes a write of `mode`; a refusal logs the setting that allows it.
fn check_mode(
    meta: &TableMeta,
    provider: &dyn TableProvider,
    mode: &WriteMode,
) -> Result<(), KrishivError> {
    let quoted = quoted(&meta.ident, &meta.ident.parts());
    provider
        .capabilities()
        .check(mode, &quoted)
        .inspect_err(|_| {
            if is_path(&meta.ident) {
                tracing::warn!(
                    target: "krishiv::catalog",
                    "the Iceberg table {quoted} cannot be written by its path: set \
                     krishiv.iceberg.pathTables.writes = true on the cluster (error class \
                     UNSUPPORTED_FEATURE.TABLE_OPERATION)"
                );
                return;
            }
            tracing::warn!(
                target: "krishiv::catalog",
                catalog = %meta.ident.catalog,
                "the declared catalog's table {quoted} cannot be written: set \
                 krishiv.catalog.{}.option.write = true to write its tables (error class \
                 UNSUPPORTED_FEATURE.TABLE_OPERATION)",
                meta.ident.catalog
            );
        })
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
                // `system.session.v` and any other name a catalog of its own heads is no table of
                // the current declared catalog (CodeRabbit #1267).
                if self.is_catalog_name(first) {
                    return None;
                }
            }
            [first, _, ..]
                if first.eq_ignore_ascii_case(CATALOG) || self.is_catalog_name(first) =>
            {
                return None;
            }
            // A global temporary view is found before the current catalog's namespace.
            [db, view]
                if db.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
                    && self.state.catalog.exists(
                        &crate::catalog::global_key(view),
                        env.analysis.conf.case_sensitive,
                    ) =>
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
        match ident(parts) {
            Some(id) => self.find_target(&id, env).await,
            None => Ok(None),
        }
    }

    /// The Iceberg table at the qualified path `path`, or `None` when there is none. The caller
    /// has authorized the path.
    ///
    /// # Errors
    /// The catalog's failures.
    pub(super) async fn path_target(
        &self,
        path: &str,
        env: &QueryEnv,
    ) -> Result<Option<DeclaredTarget>, KrishivError> {
        let id = TableIdent {
            catalog: PATH_CATALOG.to_owned(),
            namespace: Vec::new(),
            name: path.to_owned(),
        };
        let by_path = env
            .catalog
            .declared_catalog(PATH_CATALOG)
            .is_some_and(|c| c.path_of(&id).is_some());
        if !by_path {
            return Err(unsupported("writing an iceberg table by its path"));
        }
        self.find_target(&id, env).await
    }

    /// `target` loaded again, through `env`'s catalogs.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` when it is gone; the catalog's failures.
    pub(super) async fn reload_target(
        &self,
        target: &DeclaredTarget,
        env: &QueryEnv,
    ) -> Result<DeclaredTarget, KrishivError> {
        if !target.is_path() {
            return self.load_declared_target(&target.parts, env).await;
        }
        let path = &target.meta.ident.name;
        self.path_target(path, env)
            .await?
            .ok_or_else(|| self.declared_not_found(&crate::iceberg_paths::relation(path)))
    }

    /// The table `id` of a declared catalog.
    async fn find_target(
        &self,
        id: &TableIdent,
        env: &QueryEnv,
    ) -> Result<Option<DeclaredTarget>, KrishivError> {
        let Some(catalog) = env.catalog.declared_catalog(&id.catalog) else {
            return Ok(None);
        };
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        Ok(catalog
            .load_table(id, None, form)
            .await?
            .map(|meta| DeclaredTarget {
                parts: meta.ident.parts(),
                meta,
            }))
    }

    /// `TABLE_OR_VIEW_NOT_FOUND` for the declared name `parts`.
    pub(super) fn declared_not_found(&self, parts: &[String]) -> KrishivError {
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

    /// The refresh sink of the declared table `parts`, whose commits replace the whole table and
    /// carry the refresh's mark.
    ///
    /// # Errors
    /// As [`Self::write_declared`]; `KRISHIV_UNSUPPORTED_FEATURE` for a table whose provider has
    /// no refresh sink; `KRISHIV_MV_TABLE_METADATA_UNSUPPORTED` for a table with a `NOT NULL`
    /// column, since a view's rows may hold nulls.
    pub(crate) async fn declared_mv_sink(
        &self,
        parts: &[String],
    ) -> Result<MvTarget, KrishivError> {
        let env = self.query_env();
        let loaded = self.load_declared_target(parts, &env).await?;
        let name = loaded.meta.ident.parts();
        let version = loaded.meta.version;
        env.catalog.open_write_target(&name, version).await?;
        let provider = env
            .catalog
            .declared_provider(&name, version)
            .ok_or_else(|| no_writes(&loaded.meta))?;
        check_mode(&loaded.meta, provider.as_ref(), &WriteMode::Truncate)?;
        if let Some(column) = required_column(&loaded.meta.columns) {
            return Err(KrishivMvTableMetadataUnsupported {
                mv_name: loaded.quoted(),
                change: format!("NOT NULL constraint on {column}"),
            }
            .into());
        }
        provider
            .mv_sink("main", Arc::clone(&self.state.memory))?
            .ok_or_else(|| no_writes(&loaded.meta))
    }

    /// Opens `target` as a write target before the statement reads anything, so a caller the
    /// catalog refuses a write credential changes and reads no file (design
    /// `0.4-commit-protocol` §12.4).
    ///
    /// # Errors
    /// As [`Self::load_declared_target`]; the table's open errors.
    pub(super) async fn ensure_declared_writable(
        &self,
        target: &DeclaredTarget,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let loaded = self.reload_target(target, env).await?;
        env.catalog
            .open_write_target(&loaded.meta.ident.parts(), loaded.meta.version)
            .await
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
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        // The mode is read from the configuration snapshot the write runs under, never from a
        // later one a concurrent `SET` could have changed.
        let mode = if !overwrite {
            WriteMode::Append
        } else if target.is_path() {
            // As Spark's `save` to a V2 table: `spark.sql.sources.partitionOverwriteMode` is not
            // read, and the connector reads Iceberg's own `overwrite-mode` option.
            WriteMode::Truncate
        } else if crate::session::partition_overwrite_is_dynamic(&analysis.env.config, options)? {
            // The session does not know the table's partitioning, and a truncate would drop the
            // partitions the rows do not reach.
            return Err(unsupported(
                "a dynamic partition overwrite of a declared catalog's table",
            ));
        } else {
            WriteMode::Truncate
        };
        let loaded = self.reload_target(target, &analysis.env).await?;
        // The rows follow the columns of `target`; a table whose columns changed since then
        // (a concurrent schema change) would take them in another order.
        refuse_changed_columns(
            &quoted,
            &target.meta.columns,
            &loaded.meta.columns,
            analysis.env.analysis.conf.case_sensitive,
        )?;
        self.run_declared_write(&analysis, &loaded.meta, mode, plain)
            .await
    }

    /// Runs the query `analysis` analyzed into the declared table `meta`, which this analysis
    /// loaded (or staged): opens its writer, checks the table can take `mode` and writes with
    /// the write options `options`.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` when the table lacks the capability the mode needs;
    /// the table's open and write errors; execution errors.
    pub(super) async fn run_declared_write(
        &self,
        analysis: &Analysis,
        meta: &TableMeta,
        mode: WriteMode,
        options: BTreeMap<String, String>,
    ) -> Result<(), KrishivError> {
        let name = meta.ident.parts();
        let version = meta.version;
        let quoted = quoted(&meta.ident, &name);
        let catalog = &analysis.env.catalog;
        catalog.open_write_target(&name, version).await?;
        let provider = catalog
            .declared_provider(&name, version)
            .ok_or_else(|| no_writes(meta))?;
        check_mode(meta, provider.as_ref(), &mode)?;
        let cache_key = name.join(".");
        let scan = Scan {
            source: ReadSource::Table {
                time_travel: None,
                name,
                options: BTreeMap::new(),
            },
            output: bound(&meta.columns),
            version,
            variant_requests: Vec::new(),
        };
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let mut request = WriteRequest::new(mode, &quoted, Arc::clone(physical.schema()));
        request.options = super::row_level::with_conf_distribution_mode(
            super::row_level::with_conf_write_options(options, &analysis.env.config),
            &analysis.env.config,
        );
        super::row_level::apply_idempotency_key(&analysis.env.config, &mut request.options)?;
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
        let mut stream = Box::pin(self.run(&plan, &analysis.env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        // A cached relation of the table is stale now, as after the other write paths.
        self.state.cache.invalidate_table(&cache_key);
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
            view: None,
            written_before: &[],
        };
        self.ensure_declared_writable(&target, env).await?;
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

/// The quoted path of the first column or nested field that takes no nulls. A map's key never
/// does, so it does not count.
fn required_column(columns: &[TableColumn]) -> Option<String> {
    columns
        .iter()
        .find_map(|c| required_path(&c.name, &c.data_type, c.nullable))
        .map(|path| krishiv_common::names::quote_parts(&path))
}

fn required_path(name: &str, data_type: &DataType, nullable: bool) -> Option<Vec<String>> {
    if !nullable {
        return Some(vec![name.to_owned()]);
    }
    let inner = match data_type {
        DataType::Struct(fields) => fields
            .fields()
            .iter()
            .find_map(|f| required_path(f.name(), f.data_type(), f.nullable())),
        DataType::Array(a) => required_path("element", a.element_type(), a.contains_null()),
        DataType::Map(m) => required_path("key", m.key_type(), true)
            .or_else(|| required_path("value", m.value_type(), m.value_contains_null())),
        _ => None,
    }?;
    Some(std::iter::once(name.to_owned()).chain(inner).collect())
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;
    use krishiv_plan::analyzer::TableColumn;
    use krishiv_types::{ArrayType, DataType, StructField, StructType};

    use super::refuse_changed_columns;

    fn errors(matched: &[TableColumn], current: &[TableColumn], case_sensitive: bool) -> String {
        match refuse_changed_columns("`c`.`n`.`t`", matched, current, case_sensitive) {
            Ok(()) => String::new(),
            Err(e) => {
                assert_eq!(
                    e.error_class(),
                    ErrorClass::IncompatibleTableChangeAfterAnalysisColumnsMismatch,
                    "{e}"
                );
                let text = e.message().to_owned();
                let at = text
                    .find("Data columns have changed:\n")
                    .map_or(0, |i| i + 27);
                text[at..].to_owned()
            }
        }
    }

    #[test]
    fn changes_are_sparks_lines_in_sparks_order() {
        let col = TableColumn::new;
        let matched = [
            col("id", DataType::Long, true),
            col("v", DataType::String, true),
        ];
        assert_eq!(errors(&matched, &matched, false), "");
        // Names match as the resolver does.
        let upper = [
            col("ID", DataType::Long, true),
            col("V", DataType::String, true),
        ];
        assert_eq!(errors(&matched, &upper, false), "");
        assert!(errors(&matched, &upper, true).contains("- `id` BIGINT has been removed"));
        // Changed, then removed (in the matched order), then added.
        let current = [
            col("id", DataType::Integer, false),
            col("w", DataType::String, true),
        ];
        assert_eq!(
            errors(&matched, &current, false),
            "- `id` is no longer nullable\n- `id` type has changed from BIGINT to INT\n\
             - `v` STRING has been removed\n- `w` STRING has been added"
        );
        // Nested fields, array elements: their paths and nullability.
        let nested = |inner: DataType, contains_null: bool| {
            DataType::Struct(StructType::new([StructField::new(
                "a",
                DataType::Array(std::sync::Arc::new(ArrayType::new(inner, contains_null))),
                true,
            )]))
        };
        assert_eq!(
            errors(
                &[col("s", nested(DataType::Integer, true), true)],
                &[col("s", nested(DataType::Long, false), true)],
                false
            ),
            "- `s`.`a`.`element` is no longer nullable\n\
             - `s`.`a`.`element` type has changed from INT to BIGINT"
        );
        // Divergence: the same columns in another order (Spark accepts it).
        let reordered = [
            col("v", DataType::String, true),
            col("id", DataType::Long, true),
        ];
        assert_eq!(
            errors(&matched, &reordered, false),
            "- column order has changed from (`id`, `v`) to (`v`, `id`)"
        );
    }
}
