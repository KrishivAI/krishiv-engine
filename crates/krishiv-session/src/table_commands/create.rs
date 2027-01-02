// SPDX-License-Identifier: Apache-2.0
//! Creating, dropping, truncating and analyzing tables, and row-level changes.

use super::column_mapping::{self, Assigned, write_lineage};
use krishiv_plan::analyzer::SparkProfile;

use super::*;

/// How many times `DROP TABLE` runs again when the name changes under it.
const DROP_ATTEMPTS: usize = 8;

/// Whether `t` declares a `CHECK`, `PRIMARY KEY`, `UNIQUE` or `FOREIGN KEY`, on a column or the table.
pub(super) fn has_constraint(t: &CreateTable) -> bool {
    t.elements.iter().any(|e| match e {
        TableElement::Column(def) => !def.constraints.is_empty(),
        _ => true,
    })
}

impl Session {
    /// `CREATE [OR REPLACE] [EXTERNAL] TABLE ...`, with or without columns
    /// and a query.
    pub(crate) async fn exec_create_table(
        &self,
        t: &CreateTable,
        original: &str,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<DataFrame, KrishivError> {
        if let Some(done) = self.declared_create_table(t, original).await? {
            return Ok(done);
        }
        let env = self.query_env();
        #[cfg(feature = "delta")]
        if let Some(path) = self.delta_path_target(t, &env)? {
            self.create_delta_path_table(t, &path, original).await?;
            return self.empty_frame().await;
        }
        let warehouse = self.warehouse_dir()?;
        let Some(new) = self.new_table(t, &env)? else {
            return self.empty_frame().await;
        };
        let NewTable {
            name,
            mode,
            partition_names,
            typed_partitions,
            provider,
            provider_written,
            replacing,
        } = new;
        // Without the feature `replaced_table` never names a table to replace.
        #[cfg(not(feature = "delta"))]
        if replacing.is_some() {
            return Err(internal(
                "a replaced table without the delta feature".to_owned(),
            ));
        }
        let mut options = options_of(refuse_secret_options(&t.options, original)?, original);
        // Stored store options redirect every later read of the table: a server-scoped key
        // (endpoint, region, account, key file) is `Manage` on the cluster, asked before the
        // table is stored (P3-T067b); readers are not asked again.
        self.authorize_store_options(
            krishiv_sql::StatementClass::Ddl,
            &self.state.conf.snapshot(),
            options.keys().map(String::as_str),
        )
        .await?;
        let properties = options_of(&t.tblproperties, original);
        #[cfg(feature = "delta")]
        let located =
            t.location.is_some() || options.keys().any(|k| k.eq_ignore_ascii_case("path"));
        let (external, location) = new_table_location(t, &mut options, &warehouse, &name)?;
        let mut table = CatalogTable {
            namespace: name.namespace.clone(),
            name: name.name.clone(),
            managed: !external,
            provider,
            provider_written,
            location,
            columns: Vec::new(),
            options,
            properties,
            comment: t.comment.clone(),
            created_ms: now_ms(),
            root: warehouse.clone(),
            view: None,
            layout: TableLayout::default(),
            column_stats: BTreeMap::new(),
            collation: table_collation(t)?,
            created_with_path: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        #[cfg(feature = "delta")]
        let replacing = match replacing {
            Some(old) => {
                // delta-spark keeps the replaced table's location; another one given is refused.
                if located {
                    self.refuse_moved_replace(&name, &old, &table.location)?;
                }
                table.location.clone_from(&old.location);
                table.managed = old.managed;
                Some(Replaced {
                    old,
                    or_create: !t.replace_only,
                })
            }
            None => None,
        };
        #[cfg(feature = "delta")]
        if (replacing.is_some() || is_delta_table(&table)) && t.as_query.is_none() {
            self.check_delta_create(t, &name.quoted(), &name.quoted(), original)
                .await?;
        }
        #[cfg(feature = "delta")]
        if let Some(replaced) = &replacing
            && t.as_query.is_none()
        {
            let mut declared = self.declared_columns(t, original, &typed_partitions)?;
            super::delta::keep_not_null(&mut declared, t, &typed_partitions);
            self.replace_delta_table_empty(table, t, &declared, &name, &partition_names, replaced)
                .await?;
            return self.empty_frame().await;
        }
        #[cfg(not(feature = "delta"))]
        let replacing: Option<Replaced> = None;
        #[cfg(feature = "delta")]
        if is_delta_table(&table) && t.as_query.is_none() {
            // delta-spark compares the whole declared schema, typed partition columns and
            // `NOT NULL` included, with the log's.
            let mut declared = self.declared_columns(t, original, &typed_partitions)?;
            super::delta::keep_not_null(&mut declared, t, &typed_partitions);
            self.create_delta_table(table, t, &declared, &name, &partition_names, mode, located)
                .await?;
            return self.empty_frame().await;
        }
        let layout = LayoutRequest {
            partition_by: &partition_names,
            bucket: t.bucket.as_ref(),
            cluster_by: &cluster_columns(t),
        };
        #[cfg(feature = "hudi")]
        if crate::hudi::handles(&table.provider) && t.as_query.is_none() {
            table.columns = self.declared_columns(t, original, &typed_partitions)?;
            if !table.columns.is_empty() {
                table.layout = crate::partitions::table_layout(
                    &name,
                    &mut table.columns,
                    layout.partition_by,
                    layout.bucket,
                    env.analysis.conf.case_sensitive,
                )?;
            }
            // Only an explicit LOCATION adopts what is already there.
            if replacing.is_none() && table.managed && table.location.exists() {
                return Err(LocationAlreadyExists {
                    identifier: name.quoted(),
                    location: table.location.display().to_string(),
                }
                .into());
            }
            // The table first: a failure leaves no entry without one.
            if table.managed {
                self.allow_managed_location(&table.namespace, &table.name, &table.location);
            }
            let (managed, location) = (table.managed, table.location.clone());
            crate::grants::engine_dir(managed, &location, self.new_hudi_entry(&mut table, None))
                .await?;
            self.add_table(table, mode, true).await?;
            return self.empty_frame().await;
        }
        match &t.as_query {
            Some(query) => {
                self.create_table_as(table, query, mode, &layout, ids, replacing.as_ref())
                    .await?;
            }
            None => {
                table.columns = self.declared_columns(t, original, &typed_partitions)?;
                // `CREATE TABLE t USING fmt LOCATION 'dir'` without columns: Spark reads the schema, and the partition
                // columns of `key=value` directories, from the files (SQL-19).
                let fixed = fixed_columns(&table.provider)
                    .filter(|_| table.columns.is_empty() && !external)
                    .filter(|_| layout.partition_by.is_empty() && layout.bucket.is_none());
                let discovered: Vec<String> = if let Some(columns) = fixed {
                    table.columns = columns;
                    Vec::new()
                } else if table.columns.is_empty() {
                    check_inferable(&layout, external, &table.provider_written)?;
                    let unable = || -> KrishivError {
                        krishiv_common::error::UnableToInferSchema {
                            format: table.provider_written.clone(),
                        }
                        .into()
                    };
                    let location = table.location.to_string_lossy().into_owned();
                    // Spark ignores a location that does not exist and finds no files to infer from.
                    table.columns = match self
                        .infer_file_columns(&table.provider, &[location.as_str()], &table.options)
                        .await
                    {
                        Ok(columns) => columns,
                        Err(e)
                            if e.error_class()
                                == krishiv_common::error::ErrorClass::PathNotFound =>
                        {
                            return Err(unable());
                        }
                        Err(e) => return Err(e),
                    };
                    if table.columns.is_empty() {
                        return Err(unable());
                    }
                    // The partition columns of `key=value` directories (hidden and `_`-prefixed entries are not).
                    crate::partition_keys::partition_keys(&table.location)?
                } else {
                    Vec::new()
                };
                let partition_by: &[String] = if discovered.is_empty() {
                    layout.partition_by
                } else {
                    &discovered
                };
                table.layout = layout_of(
                    &name,
                    &table.provider,
                    &mut table.columns,
                    partition_by,
                    layout.bucket,
                    env.analysis.conf.case_sensitive,
                )?;
                self.add_table(table, mode, false).await?;
            }
        }
        self.empty_frame().await
    }

    /// The checks of a `CREATE TABLE` up to the location of the new table, which change nothing: the
    /// name, provider and layout clauses Krishiv refuses, the namespace, `OR REPLACE` ([`Self::replaced_table`]),
    /// and whether the table exists (`TABLE_OR_VIEW_ALREADY_EXISTS`; `None` with `IF NOT EXISTS`, the
    /// statement does nothing). The run's first steps, and analyze's (`questions.rs`).
    pub(super) fn new_table<'t>(
        &self,
        t: &'t CreateTable,
        env: &QueryEnv,
    ) -> Result<Option<NewTable<'t>>, KrishivError> {
        if t.temporary {
            return Err(unsupported("CREATE TEMPORARY TABLE"));
        }
        if t.file_format.is_some() || t.row_format.is_some() {
            return Err(NotSupportedCommandWithoutHiveSupport {
                cmd: "CREATE Hive TABLE (AS SELECT)".to_owned(),
            }
            .into());
        }
        if t.skew.is_some() {
            return Err(unsupported("skewed or clustered tables"));
        }
        refuse_partitioned_clustering(t)?;
        let (partition_names, typed_partitions) = partition_fields(&t.partitioned_by)?;
        if t.as_query.is_some() && !typed_partitions.is_empty() {
            return Err(unsupported(
                "partition column types in CREATE TABLE ... AS SELECT",
            ));
        }
        let using = t.using.as_ref().map(|u| {
            u.parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".")
        });
        let provider_written = self.written_provider(using.clone());
        let provider = self.provider_of(using)?;
        if !t.cluster_by.is_empty() && !takes_cluster_by(&provider) {
            return Err(unsupported("skewed or clustered tables"));
        }
        let name = self.table_name(&t.name, env)?;
        self.refuse_collated_namespace(&name)?;
        // DeltaCatalog asks for the namespace before the session catalog checks the name
        // (`CREATE-PATH.json` `relative_path`, `no_slash`: `SCHEMA_NOT_FOUND`).
        #[cfg(feature = "delta")]
        if provider.eq_ignore_ascii_case(crate::delta::DELTA)
            && !self.state.catalog.store.has_namespace(&name.namespace)
        {
            return Err(crate::catalog::schema_not_found(&name.namespace));
        }
        check_new_name(&name.namespace)?;
        check_new_name(&name.name)?;
        self.check_namespace(&name)?;
        let existing = self.state.catalog.store.table(&name.namespace, &name.name);
        let mut replacing = None;
        if t.or_replace {
            let operation = if t.as_query.is_some() {
                "REPLACE TABLE AS SELECT"
            } else {
                "REPLACE TABLE"
            };
            replacing = self.replaced_table(
                &name,
                &provider,
                existing.as_ref(),
                t.replace_only,
                operation,
            )?;
        }
        // Spark 4.2 refuses a constraint before it asks whether the table exists. Spark 4.1 only asks whether the
        // table exists, so there an existing table decides the result. A Delta table's constraint is refused with
        // the rest of its declaration (`check_delta_create`).
        #[cfg(feature = "delta")]
        let delta = provider.eq_ignore_ascii_case(crate::delta::DELTA);
        #[cfg(not(feature = "delta"))]
        let delta = false;
        let exists_first =
            self.state.profile < SparkProfile::V4_2 && replacing.is_none() && existing.is_some();
        if !delta && !exists_first && has_constraint(t) {
            return Err(table_operation(&name, "CONSTRAINT"));
        }
        let mode = if t.if_not_exists {
            CreateMode::IfNotExists
        } else {
            CreateMode::ErrorIfExists
        };
        if replacing.is_some() || existing.is_none() {
            // A name taken by a temporary view is not a table; the table is
            // created beside it in its namespace, as in Spark.
        } else if mode == CreateMode::IfNotExists {
            return Ok(None);
        } else {
            // Before anything is written (a CTAS writes first).
            return Err(krishiv_common::error::TableOrViewAlreadyExists {
                relation_name: name.quoted(),
            }
            .into());
        }
        Ok(Some(NewTable {
            name,
            mode,
            partition_names,
            typed_partitions,
            provider,
            provider_written,
            replacing,
        }))
    }

    /// The table a `CREATE OR REPLACE TABLE` or `REPLACE TABLE` replaces, as delta-spark 4.4.1 decides:
    /// only a `USING delta` statement replaces, and
    /// only a Delta table; `None` when there is no table and the statement creates one (`OR REPLACE`).
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` under any other provider (Spark's file-source tables cannot
    /// be replaced, missing or not); `DELTA_CANNOT_WRITE_INTO_VIEW` over a persistent view;
    /// `DELTA_NOT_A_DELTA_TABLE` over a table of another provider; `TABLE_OR_VIEW_NOT_FOUND` for
    /// `REPLACE TABLE` (`replace_only`) of a missing table. `operation` names the statement in the
    /// first refusal. `writeTo(..).replace()` / `createOrReplace()` decide the same way.
    pub(super) fn replaced_table(
        &self,
        name: &TableName,
        provider: &str,
        existing: Option<&Arc<CatalogTable>>,
        replace_only: bool,
        operation: &str,
    ) -> Result<Option<Arc<CatalogTable>>, KrishivError> {
        #[cfg(feature = "delta")]
        if provider.eq_ignore_ascii_case(crate::delta::DELTA) {
            return match existing {
                Some(old) if old.view.is_some() => {
                    Err(krishiv_common::error::DeltaCannotWriteIntoView {
                        table: name.delta_quoted(),
                    }
                    .into())
                }
                Some(old) if !is_delta_table(old) => {
                    Err(krishiv_common::error::DeltaNotADeltaTable {
                        table_name: name.name.clone(),
                    }
                    .into())
                }
                Some(old) => Ok(Some(Arc::clone(old))),
                // delta-spark's replace of a missing table names only the catalog and the
                // name's own namespace as the search path (run 2 of the findings).
                None if replace_only => Err(TableOrViewNotFound {
                    relation_name: name.delta_quoted(),
                    search_path: format!(
                        "[`{}`.`{}`]",
                        crate::catalog::CATALOG,
                        name.namespace.replace('`', "``")
                    ),
                }
                .into()),
                None => Ok(None),
            };
        }
        let _ = (provider, existing, replace_only);
        Err(UnsupportedFeatureTableOperation {
            table_name: name.quoted(),
            operation: operation.to_owned(),
        }
        .into())
    }

    /// The declared columns of a `CREATE TABLE` without a query: its column elements, then its typed
    /// partition columns, checked for duplicates together.
    pub(super) fn declared_columns(
        &self,
        t: &CreateTable,
        original: &str,
        typed_partitions: &[&krishiv_sql::ast::PartitionColumn],
    ) -> Result<Vec<StoreColumn>, KrishivError> {
        let mut columns = self.columns_of(t, original)?;
        let mut typed = Vec::with_capacity(typed_partitions.len());
        for c in typed_partitions {
            let ColumnName::Ident(ident) = &c.name else {
                return Err(unsupported("IDENTIFIER() column names"));
            };
            typed.push(ident);
        }
        // A typed partition column is a column of the table's schema: checked with the others.
        check_column_name_duplication(
            columns
                .iter()
                .map(|c| c.name.as_str())
                .chain(typed.iter().map(|i| i.value.as_str())),
            self.query_env().analysis.conf.case_sensitive,
        )?;
        for (c, ident) in typed_partitions.iter().zip(typed) {
            columns.push(StoreColumn::declared(
                ident.value.clone(),
                &c.data_type,
                None,
                c.comment.clone(),
            )?);
        }
        Ok(columns)
    }

    /// The provider as written in `using`, or `spark.sql.sources.default`'s
    /// value: what a table's metadata prints (Spark keeps the case).
    pub(super) fn written_provider(&self, using: Option<String>) -> String {
        using.unwrap_or_else(|| {
            crate::conf::get(&self.state.conf.snapshot(), "spark.sql.sources.default")
                .unwrap_or_else(|| "parquet".to_owned())
        })
    }

    /// The provider named by `using`, or `spark.sql.sources.default`.
    pub(super) fn provider_of(&self, using: Option<String>) -> Result<String, KrishivError> {
        let provider = using.unwrap_or_else(|| {
            crate::conf::get(&self.state.conf.snapshot(), "spark.sql.sources.default")
                .unwrap_or_else(|| "parquet".to_owned())
        });
        let lower = provider.to_lowercase();
        if is_file_provider(&lower) || crate::delta::handles(&lower) {
            Ok(lower)
        } else if crate::hudi::handles(&lower) {
            Ok(crate::hudi::HUDI.to_owned())
        } else {
            Err(DataSourceNotFound { provider }.into())
        }
    }

    pub(super) fn check_namespace(&self, name: &TableName) -> Result<(), KrishivError> {
        if self.state.catalog.store.has_namespace(&name.namespace) {
            Ok(())
        } else {
            Err(crate::catalog::schema_not_found(&name.namespace))
        }
    }

    /// The columns of a `CREATE TABLE` from its elements.
    pub(super) fn columns_of(
        &self,
        t: &CreateTable,
        original: &str,
    ) -> Result<Vec<StoreColumn>, KrishivError> {
        let mut columns: Vec<StoreColumn> = Vec::new();
        for element in &t.elements {
            let TableElement::Column(def) = element else {
                continue;
            };
            let ColumnName::Ident(ident) = &def.name else {
                return Err(unsupported("IDENTIFIER() column names"));
            };
            if def.generated.is_some() {
                return Err(unsupported("generated columns"));
            }
            // File-source tables are nullable whatever the DDL says (Spark 4.2 verified: NOT NULL is dropped and
            // NULLs are stored), so nothing is enforced on insert.
            let default = def.default.as_ref().map(|e| {
                original
                    .get(e.span.start..e.span.end)
                    .unwrap_or_default()
                    .to_owned()
            });
            let spec = match &t.collation {
                Some(c) => with_default_collation(&def.data_type, c),
                None => def.data_type.clone(),
            };
            columns.push(StoreColumn::declared(
                ident.value.clone(),
                &spec,
                default,
                def.comment.clone(),
            )?);
        }
        check_column_name_duplication(
            columns.iter().map(|c| c.name.as_str()),
            self.query_env().analysis.conf.case_sensitive,
        )?;
        Ok(columns)
    }

    /// Adds `table` to the store, creating its directory first. A replaced
    /// managed table's directory is deleted after the metadata changed.
    pub(super) async fn add_table(
        &self,
        table: CatalogTable,
        mode: CreateMode,
        written: bool,
    ) -> Result<(), KrishivError> {
        let name = TableName {
            namespace: table.namespace.clone(),
            name: table.name.clone(),
            written: String::new(),
            bare: false,
            session_view: false,
        };
        if mode == CreateMode::ErrorIfExists
            && self
                .state
                .catalog
                .store
                .table(&table.namespace, &table.name)
                .is_some()
        {
            return Err(krishiv_common::error::TableOrViewAlreadyExists {
                relation_name: name.quoted(),
            }
            .into());
        }
        if !written && table.managed && table.location.exists() {
            return Err(LocationAlreadyExists {
                identifier: name.quoted(),
                location: table.location.display().to_string(),
            }
            .into());
        }
        if table.managed {
            self.allow_managed_location(&table.namespace, &table.name, &table.location);
        }
        let checked = crate::grants::engine_dir(
            table.managed,
            &table.location,
            self.authorize_location(&table.location, table.managed),
        )
        .await?;
        // Spark creates the directory of a managed table only; an external table's location is
        // made by its first write. The directory made is the canonical one checked, verified level by
        // level, so a link swapped in after the check makes nothing outside it.
        if table.managed
            && let Some(checked) = &checked
        {
            self.create_checked_dir(
                &checked.path,
                &checked.shown,
                Privilege::Create,
                StatementClass::Ddl,
            )?;
        }
        // Tables are never replaced, so nothing comes back from the store to clean up.
        self.state.catalog.store.create_table(table, mode)?;
        Ok(())
    }

    /// `CREATE TABLE ... AS SELECT`: writes the query to the table's
    /// location, then adds the metadata (so a failed write leaves none).
    pub(super) async fn create_table_as(
        &self,
        table: CatalogTable,
        query: &Query,
        mode: CreateMode,
        layout: &LayoutRequest<'_>,
        ids: &[krishiv_sql::ast::Span],
        replace: Option<&Replaced>,
    ) -> Result<(), KrishivError> {
        let plan = krishiv_sql::lower_identified(
            query,
            self.next_source_id(),
            self.parser_options().case_sensitive,
            ids,
        )
        .map_err(|e| e.error)?;
        let df = DataFrame::new(self.clone(), Arc::clone(plan.root()));
        self.create_table_from(table, &df, mode, layout, &mut None, replace)
            .await
    }

    /// Writes `df` to the location of the new `table` (whose columns are
    /// the frame's), then adds the metadata: the shared tail of `CREATE
    /// TABLE ... AS SELECT` and `writeTo(..).create()`.
    pub(super) async fn create_table_from(
        &self,
        mut table: CatalogTable,
        df: &DataFrame,
        mode: CreateMode,
        layout: &LayoutRequest<'_>,
        pre: &mut Option<Admitted>,
        replace: Option<&Replaced>,
    ) -> Result<(), KrishivError> {
        let env = self.query_env();
        let analysis = df.analyzed_in(self.query_env()).await?;
        crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?;
        table.columns = crate::char_write::output_columns(&analysis.analyzed, Some(true));
        // delta-spark creates every nested field, element and value of a query's column nullable,
        // so the catalog keeps the same types as the log (`write_new_delta`).
        #[cfg(feature = "delta")]
        if is_delta_table(&table) {
            for c in &mut table.columns {
                c.data_type = c.data_type.as_nullable();
            }
        }
        let name = TableName {
            namespace: table.namespace.clone(),
            name: table.name.clone(),
            written: String::new(),
            bare: false,
            session_view: false,
        };
        self.refuse_collated_namespace(&name)?;
        table.layout = crate::partitions::table_layout(
            &name,
            &mut table.columns,
            layout.partition_by,
            layout.bucket,
            env.analysis.conf.case_sensitive,
        )?;
        // A replace writes into the table's own directory.
        if replace.is_none() && table.managed && table.location.exists() {
            return Err(LocationAlreadyExists {
                identifier: quoted(&table.namespace, &table.name),
                location: table.location.display().to_string(),
            }
            .into());
        }
        // The partition columns go last, in the table's order.
        let df = if table.is_partitioned() {
            df.select(
                table
                    .columns
                    .iter()
                    .map(|c| col(&format!("`{}`", c.name.replace('`', "``")))),
            )
        } else {
            df.clone()
        };
        let (df, row) = df.for_write();
        let lineage = write_lineage(&env, &analysis.analyzed, || {
            let output = crate::char_write::output_columns(&analysis.analyzed, Some(true));
            let columns = table.columns.iter().filter_map(|c| {
                let ordinal = output.iter().position(|o| o.name == c.name)?;
                let gets = Assigned::Output {
                    ordinal,
                    cast: false,
                };
                Some((c.name.clone(), gets))
            });
            columns.collect()
        });
        // A managed table's directory is made here, exclusively: that creation is the proof that this
        // statement owns it (a concurrent CTAS of the same table loses it and fails with
        // `LOCATION_ALREADY_EXISTS`), and the guard removes it again if the statement fails or is
        // cancelled, so a failed first write (and the commit log it started) leaves nothing and the
        // statement can be retried. The write goes into that empty directory (`append`).
        // An external location keeps `errorifexists`: a CTAS never replaces files already there.
        // The policy is asked about the destination first: a denied CTAS must not create the warehouse or
        // the table directory on the way to being refused (the writer asks again for the files it writes).
        let owned = if replace.is_some() {
            // The replaced table's directory: written, never made.
            crate::grants::engine_dir(
                table.managed,
                &table.location,
                self.authorize_path(&table.location, &[Privilege::Modify], StatementClass::Write),
            )
            .await?;
            None
        } else if table.managed {
            self.allow_managed_location(&table.namespace, &table.name, &table.location);
            let checked = crate::grants::engine_dir(
                true,
                &table.location,
                self.authorize_path(
                    &table.location,
                    &[Privilege::Modify, Privilege::Create],
                    StatementClass::Write,
                ),
            )
            .await?;
            // The canonical directory checked is the one made: its parents level by level, each verified,
            // then the directory itself, verified again (a link swapped in after the check makes nothing
            // that stays outside; the writer re-checks every path it writes).
            if let Some(parent) = checked.parent() {
                self.create_checked_dir(
                    &parent.path,
                    &parent.shown,
                    Privilege::Create,
                    StatementClass::Write,
                )?;
            }
            let owned = OwnedDirectory::create(checked.path.clone()).map_err(|e| match e {
                OwnedDirectoryError::Exists => KrishivError::from(LocationAlreadyExists {
                    identifier: quoted(&table.namespace, &table.name),
                    location: table.location.display().to_string(),
                }),
                OwnedDirectoryError::Io(message) => internal(message),
            })?;
            self.create_checked_dir(
                &checked.path,
                &checked.shown,
                Privilege::Create,
                StatementClass::Write,
            )?;
            Some(owned)
        } else {
            None
        };
        #[cfg(feature = "delta")]
        if is_delta_table(&table) {
            // A Delta table has no bucketing: refuse before anything is created.
            if table.layout.bucket.is_some() {
                return Err(super::delta::delta_write_refused(
                    quoted(&table.namespace, &table.name),
                    "bucketBy",
                ));
            }
            // Version 0 of a new Delta table with the rows (design section 4.1, "CTAS").
            drop(pre.take());
            let source =
                super::delta_source(&self.qualify_path(&table.location.display().to_string())?);
            // delta-spark refuses a CTAS into a location that holds anything, a Delta table
            // included (`WRITES.json` `ctas_existing_location`).
            let location = table.location.clone();
            let occupied = tokio::task::spawn_blocking(move || {
                std::fs::read_dir(&location).is_ok_and(|mut d| d.next().is_some())
            })
            .await
            .map_err(|e| internal(format!("reading a Delta location: {e}")))?;
            if replace.is_none()
                && !table.managed
                && (occupied || env.catalog.delta.exists(&source).await?)
            {
                let krishiv_plan::ReadSource::Files { paths, .. } = &source else {
                    return Err(internal("a Delta location that is not a path".to_owned()));
                };
                return Err(
                    krishiv_common::error::DeltaCreateTableWithNonEmptyLocation {
                        table_id: quoted(&table.namespace, &table.name),
                        table_location: paths
                            .first()
                            .and_then(|p| p.as_plain())
                            .unwrap_or_default()
                            .trim_end_matches('/')
                            .to_owned(),
                    }
                    .into(),
                );
            }
            let name = Some(format!("{}.{}", table.namespace, table.name));
            let partition_by = table.layout.partition_columns.clone();
            let properties = table.properties.clone();
            let target = match replace {
                Some(r) => super::DeltaTarget::Replace {
                    source,
                    name,
                    partition_by,
                    properties,
                    description: table.comment.clone(),
                    cluster_by: layout.cluster_by.to_vec(),
                    or_create: r.or_create,
                    managed: table.managed,
                },
                None => super::DeltaTarget::Create {
                    source,
                    name,
                    partition_by,
                    properties,
                    description: table.comment.clone(),
                    cluster_by: layout.cluster_by.to_vec(),
                },
            };
            self.write_delta(
                &df,
                target,
                krishiv_exec::planner::WriteMode::Append,
                super::delta_writes::writer_options(&table.options),
                &quoted(&table.namespace, &table.name),
            )
            .await?;
            if let Some(owned) = owned {
                owned.keep();
            }
            // The idempotency key belongs to this one write, never to the table: stored, it would
            // deduplicate every later write of the table.
            table.options.retain(|k, _| {
                !k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION)
            });
            match replace {
                Some(r) => self.replace_entry(&r.old, table)?,
                None => self.add_table(table, mode, true).await?,
            }
            self.record_lineage(row.id(), lineage);
            return Ok(());
        }
        #[cfg(feature = "hudi")]
        if crate::hudi::handles(&table.provider) && replace.is_none() {
            drop(pre.take());
            let (managed, location) = (table.managed, table.location.clone());
            let made = self.new_hudi_entry(&mut table, Some(&df));
            crate::grants::engine_dir(managed, &location, made).await?;
            if let Some(owned) = owned {
                owned.keep();
            }
            self.add_table(table, mode, true).await?;
            self.record_lineage(row.id(), lineage);
            return Ok(());
        }
        if replace.is_some() {
            return Err(internal(
                "a replace of a table that is not Delta".to_owned(),
            ));
        }
        let write_mode = if owned.is_some() {
            "append"
        } else {
            "errorifexists"
        };
        let key =
            super::explicit_key(&table.options, |v: &String| Some(v.as_str())).map(str::to_owned);
        // A row admitted before the table was looked up is the one this write runs as.
        let admitted = pre.as_ref().map(|p| p.log_id().to_owned());
        let dirs = self
            .write_table_rows(&table, &df, write_mode, key.as_deref(), None, pre)
            .await?;
        if let Some(owned) = owned {
            owned.keep();
        }
        // The idempotency key belongs to this one write, never to the table: stored, it would
        // deduplicate every later write of the table.
        table
            .options
            .retain(|k, _| !k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION));
        self.add_table(table, mode, true).await?;
        // `RepairTableCommand`: the partitions written, with their file statistics.
        self.register_partitions(&name, &dirs, true);
        self.record_lineage(admitted.or_else(|| row.id()), lineage);
        Ok(())
    }

    /// `CREATE TABLE target LIKE source`.
    pub(crate) async fn exec_create_table_like(
        &self,
        t: &CreateTableLike,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let warehouse = self.warehouse_dir()?;
        if t.file_format.is_some() || t.row_format.is_some() {
            return Err(NotSupportedCommandWithoutHiveSupport {
                cmd: "CREATE Hive TABLE (AS SELECT)".to_owned(),
            }
            .into());
        }
        let name = self.table_name(&t.name, &env)?;
        self.refuse_collated_namespace(&name)?;
        check_new_name(&name.namespace)?;
        check_new_name(&name.name)?;
        self.check_namespace(&name)?;
        let source = self.table_name(&t.source, &env)?;
        // Spark's `CreateTableLikeCommand` copies the partition columns, the bucket specification and the
        // storage options, under any provider.
        let mut layout = TableLayout::default();
        let mut options = BTreeMap::new();
        let (columns, source_provider) = if let Some(s) = self
            .state
            .catalog
            .store
            .table(&source.namespace, &source.name)
        {
            layout
                .partition_columns
                .clone_from(&s.layout.partition_columns);
            layout.bucket.clone_from(&s.layout.bucket);
            options.clone_from(&s.options);
            // A view has no provider of its own: Spark gives the new table
            // `spark.sql.sources.default` (`CreateTableLikeCommand`, `isViewLike`).
            let provider = s
                .view
                .is_none()
                .then(|| (s.provider.clone(), s.provider_written.clone()));
            (s.columns.clone(), provider)
        } else if self.temp_entry_of(&source, &env)
            && let Some(entry) = self
                .state
                .catalog
                .get(&source.name, env.analysis.conf.case_sensitive)
        {
            let columns = match &*entry {
                crate::catalog::TempTable::Memory { columns, .. }
                | crate::catalog::TempTable::Files { columns, .. }
                | crate::catalog::TempTable::Provider { columns, .. }
                | crate::catalog::TempTable::View { columns, .. } => columns,
            };
            (
                columns
                    .iter()
                    .map(|c| {
                        StoreColumn::plain(
                            c.name.clone(),
                            krishiv_plan::without_generated_marker(&c.data_type),
                            c.nullable,
                        )
                    })
                    .collect(),
                None,
            )
        } else {
            return Err(source.not_found(self.search_path()));
        };
        // The copied store options are stored with the new table: asked as `CREATE TABLE` asks.
        self.authorize_store_options(
            krishiv_sql::StatementClass::Ddl,
            &self.state.conf.snapshot(),
            options.keys().map(String::as_str),
        )
        .await?;
        let (provider, provider_written) = match &t.using {
            Some(u) => {
                let using = u
                    .parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".");
                (self.provider_of(Some(using.clone()))?, using)
            }
            // `None`: a view, which has no provider of its own. The default
            // is looked up only here, so an explicit `USING` never depends on it.
            None => match source_provider {
                Some(p) => p,
                // Validated, and written as the setting has it (`CSV`).
                None => (self.provider_of(None)?, self.written_provider(None)),
            },
        };
        let external = t.location.is_some();
        let location = match &t.location {
            Some(l) => krishiv_exec::files::native_path(l),
            None => managed_location(&warehouse, &name.namespace, &name.name),
        };
        let table = CatalogTable {
            namespace: name.namespace.clone(),
            name: name.name.clone(),
            managed: !external,
            provider,
            provider_written,
            location,
            columns,
            options,
            properties: options_of(&t.tblproperties, original),
            comment: None,
            created_ms: now_ms(),
            root: warehouse.clone(),
            view: None,
            layout,
            column_stats: BTreeMap::new(),
            collation: None,
            created_with_path: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        #[cfg(feature = "delta")]
        if is_delta_table(&table) {
            return Err(delta_write_refused(name.quoted(), "CREATE TABLE LIKE"));
        }
        // An entry alone would be a table without its `.hoodie` folder.
        #[cfg(feature = "hudi")]
        if crate::hudi::handles(&table.provider) {
            return Err(UnsupportedFeatureTableOperation {
                table_name: name.quoted(),
                operation: "CREATE TABLE LIKE with a Hudi table".to_owned(),
            }
            .into());
        }
        let mode = if t.if_not_exists {
            CreateMode::IfNotExists
        } else {
            CreateMode::ErrorIfExists
        };
        self.add_table(table, mode, false).await?;
        self.empty_frame().await
    }

    /// `DROP TABLE [IF EXISTS] name [PURGE]`.
    pub(crate) async fn exec_drop_table(&self, d: &DropTable) -> Result<DataFrame, KrishivError> {
        if let Some(done) = self.declared_drop_table(d).await? {
            return Ok(done);
        }
        let env = self.query_env();
        let name = self.table_or_session_view(&d.name, &env)?;
        self.drop_named_table(&name, &env, d.if_exists).await?;
        self.empty_frame().await
    }

    /// `DROP TABLE` for a resolved name; also what `saveAsTable` in overwrite
    /// mode runs before it creates the table again.
    pub(super) async fn drop_named_table(
        &self,
        name: &TableName,
        env: &QueryEnv,
        if_exists: bool,
    ) -> Result<(), KrishivError> {
        // The directory check awaits the access policy: another session may drop and create the name
        // meanwhile. The drop then removes nothing of the new table, and the statement runs again
        // against what the name is now (its own checks, its own files).
        for _ in 0..DROP_ATTEMPTS {
            if self.drop_named_table_once(name, env, if_exists).await? {
                return Ok(());
            }
        }
        Err(crate::session::internal(format!(
            "the table `{}`.`{}` changed under DROP TABLE {DROP_ATTEMPTS} times",
            name.namespace, name.name
        )))
    }

    /// One attempt of [`Self::drop_named_table`]: `false` when the table was dropped or replaced while the
    /// directory check waited (nothing was removed).
    async fn drop_named_table_once(
        &self,
        name: &TableName,
        env: &QueryEnv,
        if_exists: bool,
    ) -> Result<bool, KrishivError> {
        // `DROP TABLE` on a permanent view is refused as Spark's `DropTableCommand` does.
        if self.drops_temp_entry(name, env) {
            // A temporary view shadows a table of the same bare name, and `DROP TABLE` drops it, as in Spark.
            self.state
                .catalog
                .drop_table(&name.name, env.analysis.conf.case_sensitive);
            self.state
                .cache
                .forget_view(&name.name, env.analysis.conf.case_sensitive);
        } else if name.session_view {
            // The view the statement named is gone since: as a missing one.
            if !if_exists {
                return Err(name.not_found(self.search_path()));
            }
        } else if let Some(table) = self.state.catalog.store.table(&name.namespace, &name.name) {
            if table
                .view
                .as_ref()
                .is_some_and(crate::store::ViewDef::is_metric)
            {
                // Spark 4.2's `DropTableCommand` drops a metric view (4.2.1 and 4.3.0 goldens):
                // only a plain `VIEW` is refused.
                self.forget_cached(name);
                self.state
                    .catalog
                    .store
                    .drop_table(&name.namespace, &name.name);
                return Ok(true);
            }
            if table.view.is_some() {
                return Err(WrongCommandForObjectType {
                    operation: "DROP TABLE".to_owned(),
                    required_type: "EXTERNAL or MANAGED".to_owned(),
                    // `CatalogTable.qualifiedName`, with the catalog (all releases).
                    object_name: format!(
                        "{}.{}.{}",
                        crate::catalog::CATALOG,
                        name.namespace,
                        name.name
                    ),
                    found_type: "VIEW".to_owned(),
                    alternative: "DROP VIEW".to_owned(),
                }
                .into());
            }
            // Checked before the metadata goes: a refused delete must not orphan the files.
            let dir = self.deletable_dir(&table).await?;
            self.forget_cached(name);
            // The entry that was checked, no other: a name dropped and created again while the policy
            // was asked keeps its new table and its files.
            let forgotten = self.with_view_names(|| {
                let store = &self.state.catalog.store;
                (store.drop_table_entry(&table)).map(|_| self.forget_views_of(&table))
            });
            let Some(forgotten) = forgotten else {
                return Ok(false);
            };
            if let Some(dir) = dir {
                remove_dir(&dir)?;
            }
            forgotten?;
        } else if !if_exists {
            return Err(name.not_found(self.search_path()));
        }
        Ok(true)
    }

    /// `TRUNCATE TABLE name`: removes the table's files and keeps its
    /// directory.
    pub(crate) async fn exec_truncate(
        &self,
        t: &Truncate,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        // A declared catalog's table is emptied as `DELETE` without a condition does it: Spark
        // commits an Iceberg `delete` for either.
        if self.declared_write_parts(&t.table, &env)?.is_some() {
            if t.partition.is_some() {
                return Err(unsupported(
                    "TRUNCATE TABLE ... PARTITION in a declared catalog",
                ));
            }
            let changes = super::RowChanges {
                targets: &[],
                values: &[],
                condition: None,
                options: &[],
                more: &[],
                sources: &[],
            };
            return Box::pin(
                self.exec_row_level_change(&t.table, None, "DELETE", &changes, original),
            )
            .await;
        }
        let name = self.table_name(&t.table, &env)?;
        let table = self.table_for_write(&name, "TRUNCATE TABLE", &env)?;
        if !table.managed {
            return Err(krishiv_common::error::CannotTruncateExternalTable {
                table_name: name.quoted(),
            }
            .into());
        }
        if let Some(spec) = &t.partition {
            self.truncate_partitions(&table, &name, spec, original)
                .await?;
            return self.empty_frame().await;
        }
        // Its deletes do not interleave with a rename's moves or a write's registration.
        let _ddl = if table.is_partitioned() {
            Some(
                self.state
                    .catalog
                    .store
                    .partition_ddl(&table.location)
                    .await,
            )
        } else {
            None
        };
        self.forget_cached(&name);
        let deleted = self.clear_table_files(&table, &name).await;
        // Data may have changed even when the cleanup failed part way.
        self.state.catalog.store.bump();
        self.forget_cached(&name);
        self.forget_column_stats(&name);
        deleted?;
        self.empty_frame().await
    }

    /// Removes what is in the managed `table`'s directory. The check awaits the access policy: when
    /// `name` was dropped or created again meanwhile, nothing is removed (the directory may hold the
    /// new table's files) and the statement fails.
    async fn clear_table_files(
        &self,
        table: &Arc<CatalogTable>,
        name: &TableName,
    ) -> Result<(), KrishivError> {
        let Some(dir) = self.deletable_dir(table).await? else {
            return Ok(());
        };
        let now = self.state.catalog.store.table(&name.namespace, &name.name);
        if !now.is_some_and(|now| now.is_same_entry(table)) {
            return Err(concurrent_change(name));
        }
        clear_dir(&dir)
    }

    /// `ANALYZE TABLE name COMPUTE STATISTICS [NOSCAN | FOR COLUMNS ...]`.
    ///
    /// The table (and the listed columns) must exist, as in Spark. Column
    /// statistics are computed and kept in the catalog; the engine keeps no
    /// table-level statistics, so the other forms only validate their target.
    pub(crate) async fn exec_analyze(
        &self,
        a: &Analyze,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let name = self.table_name(&a.table, &env)?;
        let table = self.table_for_read_command(&name, "ANALYZE TABLE", &env)?;
        if let Some(spec) = &a.partition {
            if !matches!(a.columns, AnalyzeColumns::All) {
                return Err(unsupported("ANALYZE TABLE ... PARTITION ... FOR COLUMNS"));
            }
            self.analyze_partitions(&name, &table, spec, a.noscan, original)
                .await?;
            return self.empty_frame().await;
        }
        let case_sensitive = env.analysis.conf.case_sensitive;
        let same = |x: &str, y: &str| {
            if case_sensitive {
                x == y
            } else {
                x.eq_ignore_ascii_case(y)
            }
        };
        // The columns whose statistics are asked for: the listed ones, or all.
        let chosen: Vec<&crate::store::StoreColumn> = match &a.columns {
            AnalyzeColumns::All => Vec::new(),
            AnalyzeColumns::ForAll => table.columns.iter().collect(),
            AnalyzeColumns::ForColumns(columns) => {
                let mut found = Vec::with_capacity(columns.len());
                for c in columns {
                    let Some(column) = table.columns.iter().find(|t| same(&t.name, &c.value))
                    else {
                        return Err(krishiv_common::error::ColumnNotFound {
                            col_name: format!("`{}`", c.value.replace('`', "``")),
                            case_sensitive_config: "\"spark.sql.caseSensitive\"".to_owned(),
                        }
                        .into());
                    };
                    found.push(column);
                }
                found
            }
            _ => return Err(unsupported("this ANALYZE TABLE form")),
        };
        // Spark gathers statistics of numbers, booleans, dates and times, strings and binary only.
        for column in &chosen {
            let supported = matches!(
                column.data_type,
                DataType::Boolean
                    | DataType::Byte
                    | DataType::Short
                    | DataType::Integer
                    | DataType::Long
                    | DataType::Float
                    | DataType::Double
                    | DataType::Decimal(_)
                    | DataType::String
                    | DataType::Binary
                    | DataType::Date
                    | DataType::Timestamp
                    | DataType::TimestampNtz
                    | DataType::Time { .. }
            );
            if !supported {
                return Err(
                    krishiv_common::error::UnsupportedFeatureAnalyzeUnsupportedColumnType {
                        column_type: format!("\"{}\"", column.data_type.sql()),
                        column_name: format!("`{}`", column.name.replace('`', "``")),
                        table_name: format!("`{}`.`{}`", table.namespace, table.name),
                    }
                    .into(),
                );
            }
        }
        if !chosen.is_empty() {
            self.store_column_stats(&name, &table, &chosen).await?;
        }
        self.empty_frame().await
    }

    /// `ANALYZE TABLES [(FROM | IN) schema] COMPUTE STATISTICS [NOSCAN]`.
    ///
    /// The schema must exist, as in Spark. Spark records each table's size and skips a table it
    /// cannot analyze; the engine keeps no table-level statistics, so nothing else happens.
    pub(crate) async fn exec_analyze_tables(
        &self,
        a: &AnalyzeTables,
    ) -> Result<DataFrame, KrishivError> {
        self.show_namespace(a.namespace.as_ref()).await?;
        self.empty_frame().await
    }

    /// `DELETE FROM`, `UPDATE` and `MERGE INTO` a file-source table: Spark's
    /// v1 tables support none of them, and says so once the table resolves.
    pub(crate) async fn exec_row_level_change(
        &self,
        table: &DdlName,
        alias: Option<&krishiv_sql::ast::Ident>,
        operation: &str,
        changes: &RowChanges<'_>,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let target = self
            .row_level_target_checked(table, operation, &env, changes, original)
            .await?;
        self.exec_row_level_change_on(table, target, alias, operation, changes, original)
            .await
    }

    /// [`Self::exec_row_level_change`] on a target `row_level_target_checked` already resolved
    /// and checked (`MERGE INTO` falls back here after its own check).
    pub(crate) async fn exec_row_level_change_on(
        &self,
        table: &DdlName,
        (name, quoted): (TableName, String),
        alias: Option<&krishiv_sql::ast::Ident>,
        operation: &str,
        changes: &RowChanges<'_>,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        // Spark analyzes the condition and the new values against the table before it finds that the
        // table cannot change: an unknown column is the error then.
        // Each assigned column is analyzed as a reference, so an unknown one is the analyzer's own
        // error (with its suggestions), not a message of ours.
        let plain = self.with_locals(Vec::new());
        // An alias hides the table's name, in a `SET` target as in any reference.
        let mut from = quoted.clone();
        if let Some(alias) = alias {
            from.push_str(&format!(" AS `{}`", alias.value.replace('`', "``")));
        }
        for target in changes.targets {
            let written = target
                .parts
                .iter()
                .map(|p| format!("`{}`", p.value.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            let sql = format!("SELECT {written} FROM {from}");
            plain.analyze_variable_query(&sql).await?;
        }
        let slice = |e: &krishiv_sql::ast::Expr| {
            original
                .get(e.span.start..e.span.end)
                .unwrap_or_default()
                .to_owned()
        };
        // `SET c = DEFAULT` takes the column's default: nothing to resolve.
        let mut select: Vec<String> = changes
            .values
            .iter()
            .filter(|e| !crate::command::is_bare_default(e))
            .map(|e| slice(e))
            .collect();
        if select.is_empty() {
            select.push("1".to_owned());
        }
        let mut sql = format!("SELECT {} FROM {from}", select.join(", "));
        if let Some(condition) = changes.condition {
            sql.push_str(&format!(" WHERE {}", slice(condition)));
        }
        // Spark 4.2 does not resolve a running script's local variables in these statements (the
        // record shows `UNRESOLVED_COLUMN` for one), so the analysis does not see them either.
        let analysis = self
            .with_locals(Vec::new())
            .analyze_variable_query(&sql)
            .await?;
        // A time travel clause in the condition or a value's subquery is refused where the relation resolves.
        analysis
            .env
            .catalog
            .check_reference_options(analysis.analyzed.plan.root())?;
        // A table whose provider offers a row-level table runs the statement (PR-DML).
        // The target's `WITH (...)` options reach the table's scan builder, and no table of the
        // session catalog takes them: the statement is refused as Spark refuses it for such a table.
        let op = match operation {
            _ if !changes.options.is_empty() => None,
            "DELETE" => Some(krishiv_exec::planner::RowLevelOperation::Delete),
            "UPDATE TABLE" => Some(krishiv_exec::planner::RowLevelOperation::Update),
            _ => None,
        };
        if let Some(op) = op {
            let env = self.query_env();
            let declared = self.declared_write_parts(table, &env)?;
            let target_columns = self
                .target_columns(&name, &quoted, declared.clone(), &env)
                .await?;
            // A declared target is known by its name as written: `t.branch_b` is `branch_b`.
            let written = declared.filter(|_| alias.is_none());
            let alias = alias.map_or_else(
                || {
                    let last = written.as_ref().and_then(|w| w.last());
                    last.unwrap_or(&name.name).clone()
                },
                |a| a.value.clone(),
            );
            let assignments: Vec<super::row_level::Assignment> = changes
                .targets
                .iter()
                .zip(changes.values)
                .map(|(target, value)| {
                    // `SET t.c = ..`: the qualifier names the target (its alias, or else its table name).
                    let mut parts: Vec<&str> =
                        target.parts.iter().map(|p| p.value.as_str()).collect();
                    if let Some(written) = &written {
                        parts = super::declared_writes::unqualified(&parts, written).to_vec();
                    } else if parts.len() > 1 && parts[0].eq_ignore_ascii_case(&alias) {
                        parts.remove(0);
                    }
                    super::row_level::Assignment {
                        declared_default: crate::command::is_bare_default(value)
                            && target_columns.as_ref().is_some_and(|columns| {
                                columns.iter().any(|c| {
                                    c.default.is_some() && c.name.eq_ignore_ascii_case(parts[0])
                                })
                            }),
                        column: parts.join("."),
                        parts: parts.iter().map(|p| (*p).to_owned()).collect(),
                        value: if crate::command::is_bare_default(value) {
                            // `SET c = DEFAULT` takes the column's default (a typed NULL when it has
                            // none); a nested field has no default of its own and stays refused.
                            (parts.len() == 1)
                                .then(|| {
                                    target_columns.as_ref().and_then(|columns| {
                                        columns
                                            .iter()
                                            .find(|c| c.name.eq_ignore_ascii_case(parts[0]))
                                            .map(|c| {
                                                let ty = c.data_type.sql();
                                                c.default.as_ref().map_or_else(
                                                    || format!("CAST(NULL AS {ty})"),
                                                    |d| format!("CAST(({d}) AS {ty})"),
                                                )
                                            })
                                    })
                                })
                                .flatten()
                        } else {
                            Some(slice(value))
                        },
                    }
                })
                .collect();
            let condition = changes.condition.map(slice);
            // The statement's hidden tables go at its end, a cancelled one's too.
            let ran = super::row_level::Swept::new(
                Arc::clone(&self.state.catalog),
                self.run_row_level(op, &quoted, &alias, condition.as_deref(), &assignments),
            )
            .await;
            if let Some(done) = ran? {
                // The table's data changed: what read it is stale (as after an `INSERT`).
                self.state.catalog.store.bump();
                self.forget_column_stats(&name);
                self.forget_cached(&name);
                let mut lineage = write_lineage(&analysis.env, &analysis.analyzed, || {
                    column_mapping::updated(
                        target_columns.as_deref().unwrap_or_default(),
                        assignments.iter().zip(
                            changes
                                .values
                                .iter()
                                .map(|v| crate::command::is_bare_default(v)),
                        ),
                        &analysis.analyzed.output,
                    )
                });
                if let Some(written) = lineage.as_mut() {
                    let columns = target_columns.as_deref().unwrap_or_default();
                    for column in column_mapping::retaining(columns, &assignments) {
                        let sql = format!("SELECT `{}` FROM {from}", column.replace('`', "``"));
                        // Lineage never fails a write.
                        if let Ok(kept) = plain.analyze_variable_query(&sql).await {
                            column_mapping::retain(written, &column, &kept.analyzed);
                        }
                    }
                }
                self.record_lineage(crate::session::command_row(), lineage);
                return Ok(done);
            }
        }
        Err(UnsupportedFeatureTableOperation {
            table_name: quoted,
            operation: operation.to_owned(),
        }
        .into())
    }

    /// The table a row-level statement changes and the name it is read under: a Delta or Hudi table by
    /// path (`delta.`/path``, `hudi.`/path``, no catalog entry) as written, else a permanent table that may be
    /// written by `operation`. The outer error is the name's or the path's own check; the inner one
    /// is the target's refusal (`table_for_write`), which [`Self::row_level_target_checked`] orders
    /// after the subqueries' time travel check, as Spark does.
    async fn row_level_target(
        &self,
        table: &DdlName,
        operation: &str,
        env: &QueryEnv,
    ) -> Result<Result<(TableName, String), KrishivError>, KrishivError> {
        // A declared catalog's table (W1 step 3): its row-level table is its provider's; the
        // statement's own check asked `Modify` on it.
        if let Some(parts) = self.declared_write_parts(table, env)? {
            let target = match self.declared_row_level_target(&parts, env).await {
                Ok(target) => target,
                Err(refusal) => return Ok(Err(refusal)),
            };
            // Asked before the statement reads anything, so a refused write reads no file.
            self.ensure_declared_writable(&target, env).await?;
            let written = krishiv_common::names::quote_parts(&target.written);
            return Ok(Ok((target.entry().0, written)));
        }
        let name = self.table_name(table, env)?;
        // `delta.`/path`` or `hudi.`/path``: a table by path (no catalog entry), read as its scans
        // read it. The raw path beside its quoted form.
        #[cfg(any(feature = "delta", feature = "hudi"))]
        let by_path = self.path_table_of(table, &name, env)?;
        #[cfg(not(any(feature = "delta", feature = "hudi")))]
        let by_path: Option<(String, String)> = None;
        let quoted = match by_path {
            Some((path, quoted)) => {
                // The statement's own check named the target as a table; a table by path changes
                // the files at that path, so `Modify` on it is asked first, as a save to the
                // path asks.
                #[cfg(any(feature = "delta", feature = "hudi"))]
                {
                    self.refuse_app(krishiv_sql::StatementClass::Write, "a write to a path")?;
                    let qualified = self.qualify_path(&path)?;
                    self.authorize_qualified_root(
                        &qualified,
                        &[Privilege::Modify],
                        krishiv_sql::StatementClass::Write,
                    )
                    .await?;
                }
                #[cfg(not(any(feature = "delta", feature = "hudi")))]
                let _ = path;
                quoted
            }
            None => {
                if let Some(refusal) = self.row_level_view_refusal(&name, operation, env).await? {
                    return Ok(Err(refusal));
                }
                if let Err(refusal) = self.table_for_write(&name, operation, env) {
                    return Ok(Err(refusal));
                }
                name.quoted()
            }
        };
        Ok(Ok((name, quoted)))
    }

    /// The path in `` delta.`/path` `` or `` hudi.`/path` `` and the quoted form of the whole name, when `written`
    /// (the table `name`) names a table so and the catalog has no table of that name. The path is as written: a
    /// table name is case-folded, a path is not.
    #[cfg(any(feature = "delta", feature = "hudi"))]
    fn path_table_of(
        &self,
        written: &DdlName,
        name: &TableName,
        env: &QueryEnv,
    ) -> Result<Option<(String, String)>, KrishivError> {
        Ok(match crate::access::ddl_parts(written, env)?.as_slice() {
            [format, path]
                if (cfg!(feature = "delta") && format.eq_ignore_ascii_case("delta")
                    || cfg!(feature = "hudi")
                        && format.eq_ignore_ascii_case(crate::hudi::HUDI))
                    && super::by_path::is_table_path(path)
                    && self
                        .state
                        .catalog
                        .store
                        .table(&name.namespace, &name.name)
                        .is_none() =>
            {
                let format = format.to_ascii_lowercase();
                let quoted = format!("{format}.`{}`", path.replace('`', "``"));
                Some((path.clone(), quoted))
            }
            _ => None,
        })
    }

    /// Whether `statement` changes or creates a Delta or Hudi table that it names by its path: its run asks `Modify`
    /// ([`Self::row_level_target`]) or `Create` ([`Self::delta_path_target`]) on the path, where its targets name
    /// a table or a schema.
    ///
    /// # Errors
    /// The checks of a target's name.
    pub(crate) fn changes_path_table(
        &self,
        statement: &krishiv_sql::ast::Statement,
        env: &QueryEnv,
    ) -> Result<bool, KrishivError> {
        #[cfg(feature = "delta")]
        if let krishiv_sql::ast::Statement::CreateTable(t) = statement {
            return Ok(self.declared_write_parts(&t.name, env)?.is_none()
                && self.delta_path_target(t, env)?.is_some());
        }
        #[cfg(any(feature = "delta", feature = "hudi"))]
        for target in krishiv_sql::statement_targets(statement) {
            if let krishiv_sql::TargetObject::Table(written) = target.object
                && target.privilege.changes()
                && self.declared_write_parts(written, env)?.is_none()
                && let Ok(name) = self.table_name(written, env)
                && self.path_table_of(written, &name, env)?.is_some()
            {
                return Ok(true);
            }
        }
        #[cfg(not(any(feature = "delta", feature = "hudi")))]
        let _ = (statement, env);
        Ok(false)
    }

    /// [`Self::row_level_target`], then a time travel clause in the statement's subqueries: Spark
    /// analyzes the subqueries before it finds the target cannot change, so a refused time travel clause
    /// in one is the error then; a target that does not exist is reported first.
    pub(crate) async fn row_level_target_checked(
        &self,
        table: &DdlName,
        operation: &str,
        env: &QueryEnv,
        changes: &RowChanges<'_>,
        original: &str,
    ) -> Result<(TableName, String), KrishivError> {
        match self.row_level_target(table, operation, env).await? {
            Ok(target) => {
                self.refuse_time_travel_in_subqueries(changes, original)
                    .await?;
                Ok(target)
            }
            Err(refusal) => {
                if refusal.error_class().name() != "TABLE_OR_VIEW_NOT_FOUND" {
                    self.refuse_time_travel_in_subqueries(changes, original)
                        .await?;
                }
                Err(refusal)
            }
        }
    }

    /// Analyzes each subquery of a `DELETE`, `UPDATE` or `MERGE` on its own and refuses a time travel clause
    /// in it that the table's catalog does not answer (one it resolved to a version is read as that version).
    /// Any other failure (a correlated column does not resolve alone) is left to the statement's own analysis.
    async fn refuse_time_travel_in_subqueries(
        &self,
        changes: &RowChanges<'_>,
        original: &str,
    ) -> Result<(), KrishivError> {
        let mut queries: Vec<&krishiv_sql::ast::Query> = changes.sources.to_vec();
        for e in changes
            .condition
            .into_iter()
            .chain(changes.values.iter().copied())
            .chain(changes.more.iter().copied())
        {
            super::all_subqueries(e, &mut queries);
        }
        let plain = self.with_locals(Vec::new());
        for q in queries {
            let Some(text) = original.get(q.span.start..q.span.end) else {
                continue;
            };
            match plain.analyze_variable_query(text).await {
                Ok(analysis) => analysis
                    .env
                    .catalog
                    .check_reference_options(analysis.analyzed.plan.root())?,
                Err(e) if e.error_class().name() == "UNSUPPORTED_FEATURE.TIME_TRAVEL" => {
                    return Err(e);
                }
                Err(_) => {}
            }
        }
        Ok(())
    }

    /// Drops the cached relations that read the permanent table `name`: its data or existence changed.
    pub(crate) fn forget_cached(&self, name: &TableName) {
        self.state
            .cache
            .invalidate_table(&format!("{}.{}", name.namespace, name.name));
    }
}

/// A `CREATE TABLE` past [`Session::new_table`]'s checks: the table to add.
pub(super) struct NewTable<'t> {
    /// The new table's name.
    pub(super) name: TableName,
    /// `IF NOT EXISTS` or not.
    pub(super) mode: CreateMode,
    /// The `PARTITIONED BY` column names.
    pub(super) partition_names: Vec<String>,
    /// The typed `PARTITIONED BY` columns (declared there, not among the columns).
    pub(super) typed_partitions: Vec<&'t krishiv_sql::ast::PartitionColumn>,
    /// The provider's short name.
    pub(super) provider: String,
    /// The provider as written.
    pub(super) provider_written: String,
    /// The Delta table a `CREATE OR REPLACE` / `REPLACE TABLE` replaces (its catalog entry as read).
    pub(super) replacing: Option<Arc<CatalogTable>>,
}

/// The Delta table a `CREATE OR REPLACE` / `REPLACE TABLE` replaces.
#[cfg_attr(
    not(feature = "delta"),
    expect(dead_code, reason = "only a Delta table is replaced")
)]
pub(super) struct Replaced {
    /// Its catalog entry as read: the replace swaps exactly this entry.
    pub(super) old: Arc<CatalogTable>,
    /// `CREATE OR REPLACE` rather than `REPLACE` (the commit's operation name).
    pub(super) or_create: bool,
}

/// Whether the new table `name` is external and its location: `LOCATION`, else a `path` option (removed
/// from `options`: it is the location, as in Spark), else the managed location under `warehouse`.
///
/// # Errors
/// `INVALID_EMPTY_LOCATION` for an empty location.
pub(super) fn new_table_location(
    t: &CreateTable,
    options: &mut BTreeMap<String, String>,
    warehouse: &Path,
    name: &TableName,
) -> Result<(bool, PathBuf), KrishivError> {
    // A `path` option is the table's location, as in Spark.
    let path_key = options
        .keys()
        .find(|k| k.eq_ignore_ascii_case("path"))
        .cloned();
    let location_text = match (&t.location, path_key) {
        (Some(l), _) => Some(l.clone()),
        (None, Some(k)) => options.remove(&k),
        (None, None) => None,
    };
    let external = t.external || location_text.is_some();
    let location = match &location_text {
        Some(l) if l.is_empty() => {
            return Err(krishiv_common::error::InvalidEmptyLocation {
                location: l.clone(),
            }
            .into());
        }
        Some(l) => krishiv_exec::files::native_path(l),
        None => managed_location(warehouse, &name.namespace, &name.name),
    };
    Ok((external, location))
}

/// The columns of a source whose schema does not come from its files: Spark creates a
/// `binaryFile` table with them even when it names no location.
fn fixed_columns(provider: &str) -> Option<Vec<StoreColumn>> {
    use krishiv_types::DataType;
    let column = |name: &str, data_type| StoreColumn {
        name: name.to_owned(),
        data_type,
        nullable: true,
        default: None,
        comment: None,
        char_varchar: None,
        metric: None,
    };
    provider.eq_ignore_ascii_case("binaryfile").then(|| {
        vec![
            column("path", DataType::String),
            column("modificationTime", DataType::Timestamp),
            column("length", DataType::Long),
            column("content", DataType::Binary),
        ]
    })
}

/// The refusals of a `CREATE TABLE` without columns before its schema is read from the files: Spark infers
/// the partitioning and the bucketing of such a table, so naming them is an error, and a managed table has
/// no files to read a schema from.
pub(super) fn check_inferable(
    layout: &LayoutRequest<'_>,
    external: bool,
    provider_written: &str,
) -> Result<(), KrishivError> {
    if !layout.partition_by.is_empty() {
        return Err(krishiv_common::error::SpecifyPartitionIsNotAllowed {}.into());
    }
    if layout.bucket.is_some() {
        return Err(krishiv_common::error::SpecifyBucketingIsNotAllowed {}.into());
    }
    if !external {
        return Err(krishiv_common::error::UnableToInferSchema {
            format: provider_written.to_owned(),
        }
        .into());
    }
    Ok(())
}

/// The layout of a new table with `columns` (the provider's schema check first), partitioned by
/// `partition_by` and bucketed by `bucket`.
pub(super) fn layout_of(
    name: &TableName,
    provider: &str,
    columns: &mut Vec<StoreColumn>,
    partition_by: &[String],
    bucket: Option<&krishiv_sql::ast::BucketSpec>,
    case_sensitive: bool,
) -> Result<TableLayout, KrishivError> {
    crate::vortex::check_declared_schema(
        provider,
        &arrow_schema::Schema::new(
            columns
                .iter()
                .map(|c| c.data_type.to_arrow_field(&c.name, true))
                .collect::<Vec<_>>(),
        ),
    )?;
    crate::partitions::table_layout(name, columns, partition_by, bucket, case_sensitive)
}

/// The table's `DEFAULT COLLATION`, parsed; `None` when it declares none.
fn table_collation(t: &CreateTable) -> Result<Option<krishiv_types::Collation>, KrishivError> {
    t.collation
        .as_ref()
        .map(|c| {
            krishiv_types::Collation::parse(
                &c.parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join("."),
            )
        })
        .transpose()
}

/// `spec` with `collation` on every `STRING`, `CHAR` and `VARCHAR` (also inside arrays, maps and
/// structs) that names none.
pub(crate) fn with_default_collation(
    spec: &krishiv_sql::ast::DataTypeSpec,
    collation: &krishiv_sql::ast::ObjectName,
) -> krishiv_sql::ast::DataTypeSpec {
    use krishiv_sql::ast::DataTypeKind;
    let mut out = spec.clone();
    match &mut out.kind {
        DataTypeKind::Primitive { name, .. }
            if ["string", "char", "varchar", "character"]
                .iter()
                .any(|n| name.eq_ignore_ascii_case(n))
                && out.collation.is_none() =>
        {
            out.collation = Some(collation.clone());
        }
        DataTypeKind::Array(Some(e)) => **e = with_default_collation(e, collation),
        DataTypeKind::Map(Some(kv)) => {
            let (k, v) = &mut **kv;
            *k = with_default_collation(k, collation);
            *v = with_default_collation(v, collation);
        }
        DataTypeKind::Struct(Some(fields)) => {
            for f in fields {
                f.data_type = with_default_collation(&f.data_type, collation);
            }
        }
        _ => {}
    }
    out
}

/// The `CLUSTER BY` columns of a `CREATE TABLE`, each as its name parts.
pub(super) fn cluster_columns(t: &CreateTable) -> Vec<Vec<String>> {
    t.cluster_by
        .iter()
        .map(|n| n.parts.iter().map(|p| p.value.clone()).collect())
        .collect()
}

/// Whether tables of `provider` can be clustered (`CLUSTER BY`): Delta's only.
pub(super) fn takes_cluster_by(provider: &str) -> bool {
    cfg!(feature = "delta") && provider.eq_ignore_ascii_case("delta")
}

/// delta-spark's parser refuses `PARTITIONED BY` with `CLUSTER BY` (`OPTIMIZE.json`
/// `cluster_and_partition`).
pub(super) fn refuse_partitioned_clustering(t: &CreateTable) -> Result<(), KrishivError> {
    if t.cluster_by.is_empty() || t.partitioned_by.is_empty() {
        return Ok(());
    }
    Err(krishiv_common::error::LegacyErrorTemp0035 {
        message: "Clustering and partitioning cannot both be specified. Please remove \
                  PARTITIONED BY if you want to create a Delta table with clustering"
            .to_owned(),
    }
    .into())
}
