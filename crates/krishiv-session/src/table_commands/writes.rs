// SPDX-License-Identifier: Apache-2.0
//! Writing rows: INSERT, INSERT OVERWRITE, saveAsTable, the v2 writer and their authorization.

use super::column_mapping::{Assigned, write_lineage};
use super::declared_writes::DeclaredMode;
use super::view_insert::Target;
use super::*;
use krishiv_common::error::LegacyErrorTemp1012;
#[cfg(feature = "delta")]
use krishiv_common::error::{
    DeltaMetadataMismatch, DeltaNonPartitionColumnAbsent, DeltaPartitionColumnNotFound,
};

/// Spark's `DataFrameWriterV2` refuses `partitionedBy` with `clusterBy` in the builder, so for
/// every mode.
fn refuse_partitioned_writer_clustering(spec: &V2WriteSpec) -> Result<(), KrishivError> {
    if spec.cluster_by.is_empty() || spec.partitioned_by.is_empty() {
        return Ok(());
    }
    Err(krishiv_common::error::SpecifyClusterByWithPartitionedByIsNotAllowed {}.into())
}

/// No table is created clustered by a `DataFrameWriterV2`: delta-spark 4.4.1 takes the
/// `clusterBy` for a partitioning expression and refuses it, and Krishiv clusters no other format.
fn refuse_writer_clustering(cluster_by: &[String], provider: &str) -> Result<(), KrishivError> {
    if cluster_by.is_empty() {
        return Ok(());
    }
    if super::create::takes_cluster_by(provider) {
        return Err(krishiv_common::error::DeltaOperationNotAllowed {
            operation: "Partitioning by expressions".to_owned(),
        }
        .into());
    }
    Err(unsupported("clustered tables"))
}

impl Session {
    /// The permanent table `name` for a command that writes it. A Delta table is refused by name
    /// until PR-37a.
    pub(crate) fn table_for_write(
        &self,
        name: &TableName,
        operation: &str,
        env: &QueryEnv,
    ) -> Result<Arc<CatalogTable>, KrishivError> {
        self.stored_table_for(name, operation, env, Access::Write)
    }

    /// The permanent table `name` for a command that only reads it (`ANALYZE TABLE`): refused as
    /// [`Self::table_for_write`] refuses, except that a Delta table is returned.
    pub(crate) fn table_for_read_command(
        &self,
        name: &TableName,
        operation: &str,
        env: &QueryEnv,
    ) -> Result<Arc<CatalogTable>, KrishivError> {
        self.stored_table_for(name, operation, env, Access::Read)
    }

    fn stored_table_for(
        &self,
        name: &TableName,
        operation: &str,
        env: &QueryEnv,
        access: Access,
    ) -> Result<Arc<CatalogTable>, KrishivError> {
        if !name.session_view
            && let Some(table) = self.state.catalog.store.table(&name.namespace, &name.name)
            && !self.temp_entry_of(name, env)
        {
            if table.view.is_none() {
                // INSERT writes through the Delta writer (`delta_writes.rs`), DELETE, UPDATE and
                // MERGE through its row-level table (`row_level.rs`, `merge.rs`); the other writes
                // are refused by name (a read command never reaches here as a write).
                #[cfg(feature = "delta")]
                if access == Access::Write
                    && is_delta_table(&table)
                    && !matches!(
                        operation,
                        "INSERT"
                            | "INSERT OVERWRITE"
                            | "DELETE"
                            | "UPDATE TABLE"
                            | "MERGE INTO TABLE"
                            | "OPTIMIZE"
                            | "REORG"
                    )
                {
                    return Err(delta_write_refused(name.quoted(), operation));
                }
                #[cfg(not(feature = "delta"))]
                let _ = access;
                return Ok(table);
            }
            if table
                .view
                .as_ref()
                .is_some_and(crate::store::ViewDef::is_metric)
            {
                // A metric view is no relation Spark can write or measure (4.2.1 goldens):
                // `INSERT` meets its plan as an RDD-based one, `ANALYZE` the view refusal.
                match operation {
                    "INSERT" | "INSERT OVERWRITE" => {
                        return Err(krishiv_common::error::UnsupportedInsertRddBased {}.into());
                    }
                    "ANALYZE TABLE" => {
                        return Err(krishiv_common::error::UnsupportedFeatureAnalyzeView {}.into());
                    }
                    _ => {}
                }
            }
            return Err(krishiv_common::error::ExpectTableNotViewNoAlternative {
                operation: operation.to_owned(),
                view_name: name.quoted(),
            }
            .into());
        }
        let global = name
            .namespace
            .eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
            && self.state.catalog.exists(
                &crate::catalog::global_key(&name.name),
                env.analysis.conf.case_sensitive,
            );
        if self.temp_entry_of(name, env) || global {
            // A temporary view is named as written (a global one without a catalog).
            let view_name = name.written.clone();
            return Err(krishiv_common::error::ExpectTableNotViewNoAlternative {
                operation: operation.to_owned(),
                view_name,
            }
            .into());
        }
        // ALTER TABLE and OPTIMIZE resolve a table only, so their path has no `system.builtin` (Spark's goldens).
        let path = if matches!(
            operation,
            "ALTER TABLE"
                | "ALTER TABLE ... DROP CONSTRAINT"
                | "COMMENT ON TABLE"
                | "OPTIMIZE"
                | "REORG"
        ) {
            self.table_search_path()
        } else {
            self.search_path()
        };
        Err(name.not_found(path))
    }

    /// What an `INSERT` into `written` (resolved as `name`) writes: a Delta table by path
    /// (`` delta.`/p` ``, with the name delta-spark's errors give it), the folder of a file-backed
    /// temporary view, else the permanent table
    /// [`Self::table_for_write`] allows.
    async fn insert_target(
        &self,
        written: &krishiv_sql::ast::DdlName,
        name: &TableName,
        env: &QueryEnv,
    ) -> Result<Target, KrishivError> {
        #[cfg(feature = "delta")]
        if let Some((table, shown)) = self.delta_path_table(written, name, env).await? {
            return Ok(Target {
                delta_name: Some(shown),
                ..Target::table(table)
            });
        }
        #[cfg(not(feature = "delta"))]
        let _ = written;
        if let Some(view) = self.file_view_target(name, env).await? {
            return Ok(view);
        }
        if self.frame_view_entry(name, env) {
            return Err(krishiv_common::error::UnsupportedInsertRddBased {}.into());
        }
        Ok(Target::table(self.table_for_write(name, "INSERT", env)?))
    }

    /// [`Self::insert_target`] for `writeTo(..).append()` and `.overwritePartitions()`, which name
    /// the table as a string.
    async fn v2_target(
        &self,
        name: &TableName,
        spec: &V2WriteSpec,
        operation: &str,
        env: &QueryEnv,
    ) -> Result<(Arc<CatalogTable>, Option<String>), KrishivError> {
        #[cfg(feature = "delta")]
        {
            let written = krishiv_sql::parse_multipart_identifier(&spec.table, &env.parser)
                .map_err(|e| e.error)?;
            let written = krishiv_sql::ast::DdlName::Parts(written);
            if let Some((table, shown)) = self.delta_path_table(&written, name, env).await? {
                return Ok((table, Some(shown)));
            }
        }
        #[cfg(not(feature = "delta"))]
        let _ = spec;
        Ok((self.table_for_write(name, operation, env)?, None))
    }

    /// `INSERT INTO|OVERWRITE [TABLE] name [(columns)] [BY NAME] query`, or the multi-table
    /// `FROM source INSERT ... SELECT ... [INSERT ... SELECT ...]`.
    ///
    /// A multi-table insert writes each clause's rows of the shared source (the clause reads as
    /// `FROM source SELECT ...`). Every clause is resolved and checked before the first write, so
    /// a missing table, an unknown column or a column count mismatch in any clause writes nothing,
    /// as in Spark 4.2.0; the clauses are then written in order. Spark plans them as one statement,
    /// so a failure while one runs also leaves the others unwritten; here the clauses before it
    /// stay written (`docs/concepts/known-differences.md`).
    pub(crate) async fn exec_insert(
        &self,
        i: &Insert,
        original: &str,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<DataFrame, KrishivError> {
        let clauses: Vec<InsertClause> = match &i.source {
            None => i.clauses.clone(),
            Some(source) => i.clauses.iter().map(|c| from_source(source, c)).collect(),
        };
        if clauses.len() > 1 {
            // Spark resolves every target before any clause's columns: a missing table is the
            // error even when an earlier clause names an unknown column.
            let env = self.query_env();
            let mut targets = Vec::with_capacity(clauses.len());
            for clause in &clauses {
                let name = self.table_or_session_view(&clause.name, &env)?;
                if clause.replace_where.is_some()
                    || clause.replace_on.is_some()
                    || clause.replace_using.is_some()
                {
                    self.refuse_replace_into_view(&name, clause.replace_where.is_some(), &env)?;
                }
                targets.push(self.insert_target(&clause.name, &name, &env).await?);
            }
            // The checks reuse those targets (one access check and one log read a clause); each
            // write below resolves its own again, after the clauses written before it.
            for (clause, target) in clauses.iter().zip(targets) {
                Box::pin(self.insert_clause(clause, original, ids, Some(target))).await?;
            }
        }
        for clause in &clauses {
            Box::pin(self.insert_clause(clause, original, ids, None)).await?;
        }
        self.empty_frame().await
    }

    /// Spark checks the target before the capability of a `REPLACE` write: no view is replaced into. `REPLACE
    /// WHERE` (`where_form`) says the view is not writable, `REPLACE ON|USING` that it is no table; a file-backed
    /// temporary view passes the second check, and then lacks the capability.
    fn refuse_replace_into_view(
        &self,
        name: &TableName,
        where_form: bool,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let temporary = self.temp_entry_of(name, env) || self.global_entry_of(name, env);
        let permanent_view = !temporary
            && !name.session_view
            && self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .is_some_and(|t| t.view.is_some());
        if !temporary && !permanent_view {
            return Ok(());
        }
        // Spark sees the plan of a view over files or a DataFrame, not a view.
        let plan_view =
            self.file_view_entry(name, env).is_some() || self.frame_view_entry(name, env);
        let shown = if permanent_view {
            name.quoted()
        } else if plan_view {
            // Spark prints these without quotes.
            if name.bare {
                name.name.clone()
            } else {
                format!("{}.{}", crate::catalog::GLOBAL_NAMESPACE, name.name)
            }
        } else {
            name.written.clone()
        };
        if where_form {
            return Err(krishiv_common::error::ViewWriteNotAllowed { name: shown }.into());
        }
        if plan_view {
            return Ok(());
        }
        Err(krishiv_common::error::ExpectTableNotViewNoAlternative {
            view_name: shown,
            operation: "INSERT".to_owned(),
        }
        .into())
    }

    /// `writeTo(view).append()` and `.overwritePartitions()`: Spark refuses a temporary, global
    /// temporary or permanent view alike, naming a global one without quotes (4.2.0).
    fn refuse_v2_write_into_view(
        &self,
        name: &TableName,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let view_name = if self.temp_entry_of(name, env) {
            format!("`{}`", name.name.replace('`', "``"))
        } else if self.global_entry_of(name, env) {
            format!("{}.{}", name.namespace, name.name)
        } else {
            return self.refuse_replace_into_view(name, true, env);
        };
        Err(krishiv_common::error::ViewWriteNotAllowed { name: view_name }.into())
    }

    /// `c` checked through to the rows it would write (a dry run, given the target it resolved
    /// to), or written (`target` `None`: resolved here).
    pub(super) async fn insert_clause(
        &self,
        c: &InsertClause,
        original: &str,
        ids: &[krishiv_sql::ast::Span],
        target: Option<Target>,
    ) -> Result<(), KrishivError> {
        let dry = target.is_some();
        let env = self.query_env();
        let replace =
            c.replace_where.is_some() || c.replace_on.is_some() || c.replace_using.is_some();
        // A declared catalog's table (W1 step 2) is written by its own writer.
        let declared = match target {
            None => match self.declared_write_parts(&c.name, &env)? {
                Some(parts) => Some(self.declared_insert_target(&parts).await?),
                None => None,
            },
            Some(_) => None,
        };
        if declared.is_some() && (c.replace_on.is_some() || c.replace_using.is_some()) {
            return Err(unsupported(
                "INSERT ... REPLACE ON or USING into a declared catalog's table",
            ));
        }
        // Asked before the defaults or the source are read, so a refused write reads no file.
        if let Some(d) = &declared {
            self.ensure_declared_writable(d, &env).await?;
        }
        let name = match &declared {
            Some(d) => d.entry().0,
            None => self.table_or_session_view(&c.name, &env)?,
        };
        if replace && declared.is_none() {
            self.refuse_replace_into_view(&name, c.replace_where.is_some(), &env)?;
        }
        let Target {
            table,
            delta_name,
            view,
        } = match (target, &declared) {
            (_, Some(d)) => Target::table(self.with_declared_defaults(d, &env).await?),
            (Some(target), None) => target,
            (None, None) => self.insert_target(&c.name, &name, &env).await?,
        };
        // A Delta table's defaults are the log's now, not the entry's copy (and a table by path has none).
        let table = self.with_logged_defaults(table, &env).await?;
        if replace && declared.is_none() {
            if c.replace_where.is_some() {
                // delta-spark runs REPLACE WHERE on a Delta table (`OverwriteByExpression`); the engine
                // does not yet, so that table is refused by an engine class, not Spark's.
                #[cfg(feature = "delta")]
                if is_delta_table(&table) {
                    return Err(unsupported(
                        "INSERT INTO ... REPLACE WHERE on a Delta table",
                    ));
                }
                // Spark 4.3.0 runs REPLACE WHERE on DSv2 tables only; a Parquet or Hive table (every table
                // here) fails with this class, with or without a column list
                // (`tests/fixtures/spark-4.3.0/write-semantics/replace_where.json`). 4.2 reaches the V1
                // write and refuses there.
                return Err(
                    if self.state.profile >= krishiv_plan::analyzer::SparkProfile::V4_3 {
                        table_operation(&name, "INSERT INTO ... REPLACE WHERE")
                    } else {
                        krishiv_common::error::LegacyErrorTemp1012 {
                            identifier: name.quoted(),
                        }
                        .into()
                    },
                );
            }
            // A session-catalog table has no replace-by-condition write (Spark: the table lacks the capability).
            let operation = "INSERT INTO ... REPLACE ON/USING";
            if view.is_some() {
                return Err(view_insert::unknown_operation(operation));
            }
            return Err(table_operation(&name, operation));
        }
        let statics = match &c.partition {
            None => Vec::new(),
            Some(spec) => {
                // A Delta table overwrites a static partition by filter; for any other see
                // `static_overwrite`.
                if let Some(d) = &declared {
                    if c.if_not_exists {
                        return Err(
                            krishiv_common::error::UnsupportedFeatureInsertPartitionSpecIfNotExists {
                                table_name: d.quoted(),
                            }
                            .into(),
                        );
                    }
                    self.insert_declared_partition_values(&table, spec, original)
                        .await?
                } else {
                    // Spark ignores `IF NOT EXISTS` when the target is a view's folder.
                    if c.if_not_exists && view.is_none() {
                        return Err(unsupported("INSERT OVERWRITE ... PARTITION"));
                    }
                    self.insert_partition_values(&table, spec, original).await?
                }
            }
        };
        // Spark resolves a scalar subquery in the rows of `INSERT ... VALUES` (an unknown column is
        // the error then) and refuses it afterwards (a plain `VALUES` table reports the cell it
        // cannot evaluate instead).
        if let krishiv_sql::ast::SetExprKind::Values(values) = &c.query.body.kind {
            let mut subqueries = Vec::new();
            values
                .rows
                .iter()
                .for_each(|r| scalar_subqueries(r, &mut subqueries));
            for query in &subqueries {
                let plan = krishiv_sql::lower_identified(
                    query,
                    self.next_source_id(),
                    self.parser_options().case_sensitive,
                    ids,
                )
                .map_err(|e| e.error)?;
                DataFrame::new(self.clone(), Arc::clone(plan.root()))
                    .analyzed_in(self.query_env())
                    .await?;
            }
            if !subqueries.is_empty() {
                return Err(
                    krishiv_common::error::UnsupportedSubqueryExpressionCategoryScalarSubqueryInValues {}
                        .into(),
                );
            }
        }
        let defaulted = {
            let listed_names: Vec<String> = c
                .columns
                .iter()
                .filter_map(|n| match n {
                    ColumnName::Ident(i) => Some(i.value.clone()),
                    _ => None,
                })
                .collect();
            let data_columns: Vec<StoreColumn> = table
                .columns
                .iter()
                .filter(|col| !statics.iter().any(|(k, _)| *k == col.name))
                .cloned()
                .collect();
            self.fill_default_keywords(&c.query, &listed_names, &data_columns)?
        };
        let plan = krishiv_sql::lower_identified(
            defaulted.as_ref().unwrap_or(&c.query),
            self.next_source_id(),
            self.parser_options().case_sensitive,
            ids,
        )
        .map_err(|e| e.error)?;
        let source = DataFrame::new(self.clone(), Arc::clone(plan.root()));
        let listed: Vec<String> = c
            .columns
            .iter()
            .map(|n| match n {
                ColumnName::Ident(i) => Ok(i.value.clone()),
                _ => Err(unsupported("IDENTIFIER() column names")),
            })
            .collect::<Result<_, _>>()?;
        if declared.is_some() {
            let case_sensitive = env.analysis.conf.case_sensitive;
            let twice = listed.iter().find(|l| {
                statics
                    .iter()
                    .any(|(k, _)| crate::partitions::same_name(k, l, case_sensitive))
            });
            if let Some(name) = twice {
                return Err(
                    krishiv_common::error::StaticPartitionColumnInInsertColumnList {
                        static_name: name.clone(),
                    }
                    .into(),
                );
            }
        }
        let replace =
            match &c.replace_where {
                Some(e) => Some(original.get(e.span.start..e.span.end).ok_or_else(|| {
                    unsupported("a REPLACE WHERE condition outside its statement")
                })?),
                None => None,
            };
        let options: Vec<(String, String)> = super::options_of(&c.target_options, original)
            .into_iter()
            .collect();
        self.insert_rows(
            &name,
            &table,
            &source,
            &InsertTarget {
                listed: &listed,
                by_name: c.by_name,
                overwrite: c.overwrite || replace.is_some(),
                overwrite_partitions: false,
                replace,
                statics: &statics,
                dry,
                options: None,
                delta_name: delta_name.as_deref(),
                delta_writer_options: false,
                sql_options: &options,
                declared: declared.as_ref(),
                view: view.as_ref(),
            },
        )
        .await
    }

    /// Inserts the rows of `source` into `table` (`INSERT INTO|OVERWRITE`,
    /// `writeTo(..).append()`): `listed` names the target columns (empty:
    /// all, by position, or by name with `by_name`).
    pub(super) async fn insert_rows(
        &self,
        name: &TableName,
        table: &Arc<CatalogTable>,
        source: &DataFrame,
        target: &InsertTarget<'_>,
    ) -> Result<(), KrishivError> {
        let InsertTarget {
            listed,
            by_name,
            overwrite,
            overwrite_partitions,
            replace,
            statics,
            dry,
            ..
        } = *target;
        let env = self.query_env();
        // The defaults are the table's now, on every write path (`writeTo` and `insertInto`
        // included), not the entry's copy.
        let table = &match target.declared {
            Some(declared) => self.with_declared_defaults(declared, &env).await?,
            None => self.with_logged_defaults(Arc::clone(table), &env).await?,
        };
        let analysis = source.analyzed_in(self.query_env()).await?;
        #[cfg(feature = "delta")]
        let delta = is_delta_table(table);
        #[cfg(not(feature = "delta"))]
        let delta = false;
        let reads_target = crate::catalog::reads_stored_table(
            analysis.analyzed.plan.root(),
            &name.namespace,
            &name.name,
            crate::catalog::NAMESPACE,
        );
        // A Delta target is also read by any spelling of its root (`delta.`/t``, `/t/`,
        // `file:/t`, a catalog table over it); an unresolvable root counts as a read.
        #[cfg(feature = "delta")]
        let reads_target = reads_target
            || (delta
                && analysis
                    .env
                    .catalog
                    .delta
                    .hadoop_root(&crate::catalog::table_source(table))
                    .map_or(true, |root| {
                        crate::catalog::reads_delta_root(
                            analysis.analyzed.plan.root(),
                            &root,
                            &analysis.env.catalog,
                        )
                    }));
        let output: Vec<TableColumn> = analysis
            .analyzed
            .output
            .iter()
            .map(|c| {
                TableColumn::new(
                    c.name.clone(),
                    krishiv_plan::without_generated_marker(&c.data_type),
                    c.nullable,
                )
            })
            .collect();
        // The query provides every column but the static partition columns.
        let assigned: CatalogTable = if statics.is_empty() {
            (**table).clone()
        } else {
            let mut t = (**table).clone();
            t.columns
                .retain(|c| !statics.iter().any(|(k, _)| *k == c.name));
            t
        };
        // delta-spark's arity check of an insert by position (`DeltaAnalysis`), before Spark's.
        #[cfg(feature = "delta")]
        if delta && listed.is_empty() && !by_name {
            let shown = target.delta_name.map_or_else(
                || {
                    format!(
                        "{}.{}.{}",
                        crate::catalog::CATALOG,
                        table.namespace,
                        table.name
                    )
                },
                str::to_owned,
            );
            // Spark adds a static partition's values to the query before delta-spark's check, so
            // they count as data columns (`INSERT-PATH.json` `static_partition_arity*`).
            if let Some(refusal) = super::delta_writes::delta_insert_arity(
                &shown,
                table.columns.len(),
                output.len() + statics.len(),
            ) {
                return Err(refusal);
            }
        }
        // Spark's own errors name a Delta table by path as its v2 identifier, the two parts
        // quoted (`INSERT-PATH.json` `arity_column_list`): `delta`.`file:/p`.
        let spark_name = target
            .delta_name
            .and_then(|d| d.strip_prefix("delta.`")?.strip_suffix('`'))
            .map(|root| format!("`delta`.`{}`", root.replace('`', "``")))
            .or_else(|| {
                target
                    .declared
                    .map(super::declared_writes::DeclaredTarget::quoted)
            })
            .or_else(|| target.view.map(|_| view_insert::UNKNOWN.to_owned()));
        let legacy_store = env
            .config
            .get(&krishiv_common::config::STORE_ASSIGNMENT_POLICY)
            .and_then(krishiv_common::config::ConfigValue::as_str)
            .is_some_and(|p| p.eq_ignore_ascii_case("LEGACY"));
        let assignment = assign(
            &assigned,
            spark_name.as_deref(),
            listed,
            by_name,
            &output,
            env.analysis.conf.case_sensitive,
            legacy_store,
            self.state.profile,
        )?;
        // After the arity check, as Spark's `PreprocessTableInsertion` runs before `DataSourceAnalysis`.
        // How an overwrite of a partitioned file table replaces, decided once from the statement's
        // configuration and the merged options; the write takes that decision.
        // A declared catalog's table decides that in its own write.
        let replacing =
            if overwrite && !delta && target.declared.is_none() && table.is_partitioned() {
                static_overwrite(&env, table, statics, target.options)?
            } else {
                None
            };
        // delta-spark overwrites a table the query reads (it reads the snapshot it commits on). Spark
        // overwrites one too when the overwrite is dynamic (`DataSourceAnalysis` checks
        // `verifyNotReadPath` only without `dynamicPartitionOverwrite`): it replaces only the
        // partitions written, at commit, after the read (`DirectoryWrite::begin` deletes nothing then).
        let dynamic = overwrite && table.is_partitioned() && replacing.is_none();
        if let Some(view) = target.view {
            let root = view.single_root()?;
            if overwrite && !dynamic {
                let plan = analysis.analyzed.plan.root();
                self.refuse_overwrite_of_read_path(plan, root, &env).await?;
            }
        }
        if overwrite
            && !delta
            && !dynamic
            && target.declared.is_none()
            && target.view.is_none()
            && crate::catalog::reads_stored_table(
                analysis.analyzed.plan.root(),
                &name.namespace,
                &name.name,
                crate::catalog::NAMESPACE,
            )
        {
            return Err(UnsupportedOverwriteTable {
                table: name.quoted(),
            }
            .into());
        }
        let renamed: Vec<String> = (0..output.len())
            .map(|i| format!("__krishiv_c{i}"))
            .collect();
        let base = source.to_df(renamed.iter());
        let mut values = Vec::with_capacity(table.columns.len());
        let mut assigned_columns = assigned.columns.iter().zip(&assignment);
        // What each column gets, for the statement's column lineage.
        let mut mapping = Vec::with_capacity(table.columns.len());
        for column in &table.columns {
            if let Some((_, value)) = statics.iter().find(|(k, _)| *k == column.name) {
                mapping.push((column.name.clone(), Assigned::Static));
                let value = match crate::partitions::static_value(value) {
                    None => lit_null().cast(column.data_type.clone()),
                    Some(v) => crate::functions::lit(v).cast_ansi(column.data_type.clone()),
                };
                values.push((value, column));
                continue;
            }
            let Some((column, from)) = assigned_columns.next() else {
                return Err(internal("an INSERT lost a column".to_owned()));
            };
            let gets = match from {
                Source::Position(i) => Assigned::Output {
                    ordinal: *i,
                    cast: output[*i].data_type != column.data_type,
                },
                Source::Default if column.default.is_some() => Assigned::Default,
                Source::Default => Assigned::Unset,
            };
            mapping.push((column.name.clone(), gets));
            let value = match from {
                Source::Position(i) => {
                    let value = col(&renamed[*i]);
                    if output[*i].data_type == column.data_type {
                        value
                    } else {
                        // Store assignment is ANSI whatever `spark.sql.ansi.enabled` says, and non-ANSI under
                        // `storeAssignmentPolicy=LEGACY`, where Spark casts each map key, map value, array
                        // element and struct field on its own.
                        if legacy_store {
                            super::assign::legacy_store_cast(
                                value,
                                &output[*i].data_type,
                                &column.data_type,
                                0,
                                by_name.then_some(env.analysis.conf.case_sensitive),
                            )
                        } else if by_name {
                            super::assign::ansi_store_cast_by_name(
                                value,
                                &output[*i].data_type,
                                &column.data_type,
                                env.analysis.conf.case_sensitive,
                            )
                        } else {
                            value.cast_ansi(column.data_type.clone())
                        }
                    }
                }
                Source::Default => match &column.default {
                    Some(text) => expr(text)?.cast_ansi(column.data_type.clone()),
                    None => lit_null().cast(column.data_type.clone()),
                },
            };
            values.push((value, column));
        }
        // The values are computed in one projection and checked in the next, so a check that reads its value
        // several times never evaluates a non-deterministic default (or query column) more than once.
        let staged: Vec<String> = (0..values.len())
            .map(|i| format!("__krishiv_v{i}"))
            .collect();
        let computed = base.select(
            values
                .iter()
                .zip(&staged)
                .map(|((value, _), name)| value.clone().alias(name))
                .collect::<Vec<_>>(),
        );
        let mut select = Vec::with_capacity(values.len());
        // `TableOutputResolver.requiresNullChecks`: no NOT NULL check under `storeAssignmentPolicy=LEGACY`.
        // A Delta table's writer checks NOT NULL itself, as delta-spark does
        // (`DELTA_NOT_NULL_CONSTRAINT_VIOLATED`, `WRITE-EDGES.json` `not_null`).
        let null_checks = !delta
            && !env
                .config
                .get(&krishiv_common::config::STORE_ASSIGNMENT_POLICY)
                .and_then(krishiv_common::config::ConfigValue::as_str)
                .is_some_and(|p| p.eq_ignore_ascii_case("LEGACY"));
        for ((_, column), name) in values.iter().zip(&staged) {
            let checked =
                crate::char_write::checked(col(name), column, &env.analysis.conf, null_checks)?;
            select.push(checked.alias(&column.name));
        }
        let (df, row) = computed.select(select).for_write();
        let lineage = if dry {
            None
        } else {
            write_lineage(&env, &analysis.analyzed, || mapping)
        };
        if let Some(declared) = target.declared {
            if dry {
                return Ok(());
            }
            let mut options: BTreeMap<String, OptionValue> = target
                .sql_options
                .iter()
                .map(|(k, v)| (k.clone(), OptionValue::from_user(k, v)))
                .collect();
            if let Some(writer) = target.options {
                options.extend(writer.iter().map(|(k, v)| (k.clone(), v.clone())));
            }
            let mode = match (replace, overwrite, overwrite_partitions) {
                (Some(condition), ..) => DeclaredMode::Replace(condition),
                (None, _, true) => DeclaredMode::OverwritePartitions,
                (None, true, false) => DeclaredMode::Overwrite,
                (None, false, false) => DeclaredMode::Append,
            };
            self.write_declared(declared, &df, mode, statics, &options)
                .await
                .map_err(|e| overflow_in_table_insert(e, &assigned, &output, &assignment))?;
            self.record_lineage(row.id(), lineage);
            return Ok(());
        }
        #[cfg(feature = "delta")]
        if delta {
            if dry {
                return Ok(());
            }
            let written = self
                .insert_delta(name, table, &df, target, reads_target)
                .await;
            self.state.catalog.store.bump();
            self.forget_column_stats(name);
            self.forget_cached(name);
            written.map_err(|e| overflow_in_table_insert(e, &assigned, &output, &assignment))?;
            self.record_lineage(row.id(), lineage);
            return Ok(());
        }
        let _ = reads_target;
        let key = target
            .options
            .and_then(|o| super::explicit_key(o, |v: &OptionValue| v.as_plain()));
        // A key given as a secret is refused, as on a write to a path, never dropped.
        if let Some(o) = target.options {
            crate::session::writes::write_idempotency_key(&self.state.runtime.config, o)?;
        }
        if dry {
            // Every check of the write, without writing.
            return self.check_table_write(table, &df, overwrite, key).await;
        }
        let mode = if overwrite { "overwrite" } else { "append" };
        // A RENAME or DROP PARTITION waits until these rows are written and their partitions registered (it could
        // otherwise move or drop a partition between this write's log commit and its registration).
        let _partitions = if table.is_partitioned() {
            Some(
                self.state
                    .catalog
                    .store
                    .partition_write(&table.location)
                    .await,
            )
        } else {
            None
        };
        // The overwrite mode decided above.
        let decided = (overwrite && table.is_partitioned()).then_some(replacing.as_ref());
        let written = self
            .write_table_rows(table, &df, mode, key, decided, &mut None)
            .await;
        // Data may have changed even when the write failed late.
        self.forget_cached(name);
        if target.view.is_some() {
            // The folder is no table of the catalog: it has no statistics or partitions there.
            written.map_err(|e| overflow_in_table_insert(e, &assigned, &output, &assignment))?;
            self.record_lineage(row.id(), lineage);
            return Ok(());
        }
        self.state.catalog.store.bump();
        self.forget_column_stats(name);
        let dirs =
            written.map_err(|e| overflow_in_table_insert(e, &assigned, &output, &assignment))?;
        // The partitions written (`AlterTableAddPartitionCommand` after an insert).
        let mut dirs = dirs;
        if let Some(replacing) = replacing {
            // A spec naming every column keeps (or adds) its partition even with no rows.
            if statics.len() == table.layout.partition_columns.len() {
                dirs.extend(replacing.under);
            }
            self.forget_replaced_partitions(name, statics, &dirs, table);
        }
        self.register_partitions(name, &dirs, false);
        self.record_lineage(row.id(), lineage);
        Ok(())
    }

    /// The access check the SQL path makes for the statement a table write
    /// stands for: `CREATE TABLE ... AS SELECT` (`Create` in the namespace) or
    /// `INSERT INTO` (`Modify` on the table). The DataFrame writers reach
    /// the command path without a statement, so the equivalent one is parsed
    /// and asked about through the same `authorize_statement`; the table name
    /// is quoted part by part, so it cannot add to the statement. The reads of
    /// the DataFrame are checked by its own analysis.
    pub(super) async fn authorize_table_write(
        &self,
        name: &TableName,
        create: bool,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let text = if create {
            "CREATE TABLE {} AS SELECT 1"
        } else {
            "INSERT INTO {} SELECT 1"
        };
        self.authorize_equivalent(name, text, env).await
    }

    /// [`Self::authorize_table_write`] for any statement `text` (with `{}`
    /// standing for the quoted table name) the call stands for.
    pub(super) async fn authorize_equivalent(
        &self,
        name: &TableName,
        text: &str,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let quoted = name.quoted_in_session_catalog();
        let text = text.replace("{}", &quoted);
        let statement = krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
        let class = krishiv_sql::classify(&statement);
        self.authorize_statement(&statement, class, env).await
    }

    /// What a `create` of a new table checks before it changes anything,
    /// so an overwrite can check it before it drops the old one.
    pub(super) fn validate_new_table(
        &self,
        name: &TableName,
        spec: &V2WriteSpec,
    ) -> Result<(), KrishivError> {
        refuse_partitioned_writer_clustering(spec)?;
        self.warehouse_dir()?;
        let provider = self.provider_of(spec.provider.clone())?;
        refuse_writer_clustering(&spec.cluster_by, &provider)?;
        check_new_name(&name.namespace)?;
        check_new_name(&name.name)?;
        self.check_namespace(name)?;
        // Before an overwrite drops the old table: the create below would refuse a collated schema too.
        self.refuse_collated_namespace(name)?;
        if spec.options.values().any(|v| v.as_plain().is_none()) {
            return Err(unsupported("secret table options"));
        }
        Ok(())
    }

    /// The table a `DataFrameWriter` call names.
    pub(super) fn writer_table_name(
        &self,
        table: &str,
        env: &QueryEnv,
    ) -> Result<TableName, KrishivError> {
        let parts = self.writer_parts(table)?;
        self.refuse_declared_ddl(&parts)?;
        TableName::resolve(&parts, &self.namespace_for_stored(&parts, env)?, env)
    }

    /// [`Self::writer_table_name`] for `insertInto`, which meets a temporary view named
    /// `session.view` as `INSERT INTO` does.
    fn writer_insert_target(&self, table: &str, env: &QueryEnv) -> Result<TableName, KrishivError> {
        match self.session_view_target(&self.writer_parts(table)?, env)? {
            Some(view) => Ok(view),
            None => self.writer_table_name(table, env),
        }
    }

    pub(super) fn writer_parts(&self, table: &str) -> Result<Vec<String>, KrishivError> {
        let parsed = krishiv_sql::parse_multipart_identifier(table, &self.parser_options())
            .map_err(|e| e.error)?;
        Ok(parsed.parts.iter().map(|p| p.value.clone()).collect())
    }

    /// Whether this keyed `saveAsTable` is the retry of a write the managed file table's commit log
    /// already holds: it then writes nothing, as a path `save` with the same key does (an overwrite
    /// must not drop what a later write added, an `errorifexists` retry must not fail on the table the
    /// first try created). The dedup window of a managed table ends at its next overwrite under another
    /// key: that drop deletes the directory and its log (a path `save` overwrite keeps the log).
    ///
    /// What the skipped arm asks of the policy is asked first (an overwrite: `DROP TABLE`, the table
    /// write, the options and the table's directory; a create: the same without the drop), before the
    /// log is read or the key checked, so a denial does not depend on the table's log.
    async fn keyed_retry_is_done(
        &self,
        name: &TableName,
        spec: &V2WriteSpec,
        mode: krishiv_io::SaveMode,
        env: &QueryEnv,
    ) -> Result<bool, KrishivError> {
        let Some(table) = self.state.catalog.store.table(&name.namespace, &name.name) else {
            return Ok(false);
        };
        if !table.managed {
            return Ok(false);
        }
        // A Delta table's overwrite is a data overwrite in place and its writer handles the key
        // itself: the shortcut would ask the policy more than that arm does.
        #[cfg(feature = "delta")]
        if super::delta::is_delta_table(&table) {
            return Ok(false);
        }
        // A write without a key never takes the shortcut: the arm it falls to asks for itself. An
        // invalid key counts as keyed, so its error comes after the checks.
        let keyed = crate::session::writes::write_idempotency_key(&env.config, &spec.options)
            .map_or(true, |key| key.is_some());
        if !keyed {
            return Ok(false);
        }
        if mode == krishiv_io::SaveMode::Overwrite {
            self.authorize_equivalent(name, "DROP TABLE {}", env)
                .await?;
        }
        self.authorize_table_write(name, true, env).await?;
        let location = managed_location(&self.warehouse_dir()?, &name.namespace, &name.name);
        self.authorize_write_options(&spec.options, &BTreeMap::new())
            .await?;
        let at = self.locate_write_path(&location.display().to_string(), &spec.options, env)?;
        self.authorize_write_path(&at).await?;
        let checked =
            self.locate_write_path(&table.location.display().to_string(), &spec.options, env)?;
        // The table's own location can differ from the warehouse's (it moved), and its commit log is
        // read below: the policy is asked of that path too.
        self.authorize_write_path(&checked).await?;
        crate::session::writes::key_already_committed(
            &env.config,
            &spec.options,
            &env.io,
            &checked.at.store,
            &checked.at,
        )
        .await
    }

    /// `DataFrameWriter.saveAsTable`: Spark's V1 save modes over a table. The
    /// table is created from the DataFrame's schema (an existing one in
    /// `errorifexists` mode fails with `TABLE_OR_VIEW_ALREADY_EXISTS`),
    /// `ignore` leaves an existing table alone, `append` adds the rows by
    /// column name (a view, another format, a different column count or names,
    /// partitioning or bucketing fail with Spark's `_LEGACY_ERROR_TEMP_1158`
    /// to `_LEGACY_ERROR_TEMP_1164`, checked in Spark's order), and
    /// `overwrite` drops the table and creates it again, after the checks that
    /// can refuse the new table and the `UNSUPPORTED_OVERWRITE.TABLE` check
    /// (a query that reads the table it replaces); a temporary view of the
    /// same name makes it `KRISHIV_UNSUPPORTED_FEATURE`.
    pub(crate) async fn exec_save_as_table(
        &self,
        df: &DataFrame,
        spec: V2WriteSpec,
        mode: krishiv_io::SaveMode,
    ) -> Result<(), KrishivError> {
        use krishiv_io::SaveMode;
        let env = self.query_env();
        // An append to a declared catalog's table that exists is Spark's `AppendData.byName`; a
        // missing one goes on to the create, which a declared catalog refuses (IW-2).
        if mode == SaveMode::Append
            && let Some(parts) = self.writer_declared_parts(&spec.table, &env)?
            && self
                .writer_insert_declared(&parts, df, true, DeclaredMode::Append, &spec.options, &env)
                .await?
        {
            return Ok(());
        }
        let name = self.writer_table_name(&spec.table, &env)?;
        let exists = self
            .state
            .catalog
            .store
            .table(&name.namespace, &name.name)
            .is_some();
        // A keyed retry of a write the table's commit log already holds writes nothing.
        if exists
            && matches!(mode, SaveMode::Overwrite | SaveMode::ErrorIfExists)
            && !self.temp_entry_of(&name, &env)
            && self.keyed_retry_is_done(&name, &spec, mode, &env).await?
        {
            return Ok(());
        }
        match (mode, exists) {
            (SaveMode::Ignore, true) => {
                // A no-op create is still authorized, as the SQL path does, so a denial
                // cannot tell an existing table from a missing one.
                self.authorize_table_write(&name, true, &env).await
            }
            (SaveMode::Append, true) => {
                // Asked first, as `insertInto` does: what is reported about a table the caller
                // may not write must not depend on its metadata.
                self.authorize_table_write(&name, false, &env).await?;
                // `Saving data into a view is not allowed.`
                if self
                    .state
                    .catalog
                    .store
                    .table(&name.namespace, &name.name)
                    .is_some_and(|t| t.view.is_some())
                    && !self.temp_entry_of(&name, &env)
                {
                    return Err(krishiv_common::error::LegacyErrorTemp1158 {}.into());
                }
                let table = self.table_for_write(&name, "INSERT", &env)?;
                // Spark refuses an append whose format, schema, partitioning or bucketing differs from
                // the table's (`PreprocessTableCreation`), in this order: 1159, 1160, 1161, 1162, 1163,
                // 1164.
                // The writer's source is compared always: a writer that names none uses
                // `spark.sql.sources.default`.
                let asked_provider = self.written_provider(spec.provider.clone());
                if !asked_provider.eq_ignore_ascii_case(&table.provider) {
                    return Err(krishiv_common::error::LegacyErrorTemp1159 {
                        table_name: spark_name(&name),
                        existing_provider: datasource_class(&table.provider),
                        specified_provider: datasource_class(&asked_provider),
                    }
                    .into());
                }
                // `_LEGACY_ERROR_TEMP_1160`: a `path` that is not the table's own location.
                if let Some((_, asked)) = spec
                    .options
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                {
                    // Both in the qualified form, so spellings of one location are equal.
                    let have = self.qualify_path(&table.location.display().to_string())?;
                    let asked = match asked.as_plain() {
                        Some(text) => self.comparable_path(text),
                        None => asked.to_string(),
                    };
                    // `save_as_table` creates its table in the warehouse and only remembers
                    // the `path` it was given: the same call made again names the same table.
                    if asked != have && table.created_with_path.as_ref() != Some(&asked) {
                        return Err(krishiv_common::error::LegacyErrorTemp1160 {
                            identifier: spark_name(&name),
                            existing_table_loc: have,
                            table_desc_loc: asked,
                        }
                        .into());
                    }
                }
                let schema = df.schema().await?;
                let case_sensitive = env.analysis.conf.case_sensitive;
                let same = |a: &str, b: &str| {
                    if case_sensitive {
                        a == b
                    } else {
                        a.eq_ignore_ascii_case(b)
                    }
                };
                let list = |v: Vec<&str>| v.join(", ");
                let same_names = |want: &[&str], have: &[String]| {
                    want.len() == have.len() && want.iter().zip(have).all(|(w, h)| same(w, h))
                };
                let schema_text = |fields: Vec<(String, String)>| {
                    format!(
                        "struct<{}>",
                        fields
                            .into_iter()
                            .map(|(n, t)| format!("{n}:{t}"))
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                };
                if table.columns.len() != schema.fields().len() {
                    return Err(krishiv_common::error::LegacyErrorTemp1161 {
                        table_name: spark_name(&name),
                        existing_table_schema: schema_text(
                            table
                                .columns
                                .iter()
                                .map(|c| (c.name.clone(), c.data_type.simple_string()))
                                .collect(),
                        ),
                        query_schema: schema_text(
                            schema
                                .fields()
                                .iter()
                                .map(|f| {
                                    (
                                        f.name().clone(),
                                        krishiv_types::DataType::from_arrow_field(f).map_or_else(
                                            |_| f.data_type().to_string(),
                                            |t| t.simple_string(),
                                        ),
                                    )
                                })
                                .collect(),
                        ),
                    }
                    .into());
                }
                let mut order = Vec::with_capacity(table.columns.len());
                for c in &table.columns {
                    let mut hits = schema
                        .fields()
                        .iter()
                        .map(|f| f.name().as_str())
                        .filter(|h| same(h, &c.name));
                    match (hits.next(), hits.next()) {
                        (Some(h), None) => order.push(h.to_owned()),
                        _ => break,
                    }
                }
                if order.len() != table.columns.len() {
                    // The first table column no query column carries by name.
                    let missing = table.columns[order.len()].name.clone();
                    return Err(krishiv_common::error::LegacyErrorTemp1162 {
                        col: missing,
                        input_columns: schema
                            .fields()
                            .iter()
                            .map(|f| f.name().as_str())
                            .collect::<Vec<_>>()
                            .join(", "),
                    }
                    .into());
                }
                // The asked names are the table's own spellings (an unknown one is
                // `COLUMN_NOT_DEFINED_IN_TABLE`), as `PreprocessTableCreation` normalizes them
                // before it compares.
                let table_cols: Vec<String> =
                    table.columns.iter().map(|c| c.name.clone()).collect();
                let norm = |n: &str, kind: &str| {
                    crate::partitions::normalize_asked_column(
                        &name,
                        &table_cols,
                        n,
                        kind,
                        case_sensitive,
                    )
                };
                let asked_parts_owned = spec
                    .partitioned_by
                    .iter()
                    .map(|p| norm(p, "partition"))
                    .collect::<Result<Vec<_>, _>>()?;
                let asked_bucket_owned = spec
                    .bucket
                    .as_ref()
                    .map(|a| {
                        let c = a
                            .clustered_by
                            .iter()
                            .map(|c| norm(&c.value, "bucket"))
                            .collect::<Result<Vec<_>, _>>()?;
                        let s = a
                            .sorted_by
                            .iter()
                            .map(|c| norm(&c.name.value, "sort"))
                            .collect::<Result<Vec<_>, _>>()?;
                        Ok::<_, KrishivError>((a.buckets, c, s))
                    })
                    .transpose()?;
                let asked_parts: Vec<&str> = asked_parts_owned.iter().map(String::as_str).collect();
                // A Delta append that names no partitioning takes the table's own.
                #[cfg(feature = "delta")]
                let infer_parts = asked_parts.is_empty() && is_delta_table(&table);
                #[cfg(not(feature = "delta"))]
                let infer_parts = false;
                if !infer_parts && !same_names(&asked_parts, &table.layout.partition_columns) {
                    return Err(krishiv_common::error::LegacyErrorTemp1163 {
                        table_name: spark_name(&name),
                        specified_part_cols: list(asked_parts),
                        existing_part_cols: table.layout.partition_columns.join(", "),
                    }
                    .into());
                }
                // Bucketing is compared as options: an append with no `bucketBy` into a bucketed
                // table is refused, as is a bucketed one into a plain table (`BucketSpec.toString`).
                let asked_bucket: Option<(u64, Vec<&str>, Vec<&str>)> =
                    asked_bucket_owned.as_ref().map(|(n, c, s)| {
                        (
                            *n,
                            c.iter().map(String::as_str).collect(),
                            s.iter().map(String::as_str).collect(),
                        )
                    });
                let same_bucket = match (&asked_bucket, &table.layout.bucket) {
                    (None, None) => true,
                    (Some((n, cols, sorts)), Some(b)) => {
                        *n == b.num_buckets
                            && same_names(cols, &b.columns)
                            && same_names(sorts, &b.sort_columns)
                    }
                    _ => false,
                };
                if !same_bucket {
                    let text = |n: u64, c: &[&str], s: &[&str]| {
                        let sort = if s.is_empty() {
                            String::new()
                        } else {
                            format!(", sort columns: [{}]", s.join(", "))
                        };
                        format!("{n} buckets, bucket columns: [{}]{sort}", c.join(", "))
                    };
                    return Err(krishiv_common::error::LegacyErrorTemp1164 {
                        table_name: spark_name(&name),
                        specified_bucket_string: asked_bucket
                            .as_ref()
                            .map_or_else(|| "not bucketed".to_owned(), |(n, c, s)| text(*n, c, s)),
                        existing_bucket_string: table.layout.bucket.as_ref().map_or_else(
                            || "not bucketed".to_owned(),
                            |b| {
                                let c: Vec<&str> = b.columns.iter().map(String::as_str).collect();
                                let s: Vec<&str> =
                                    b.sort_columns.iter().map(String::as_str).collect();
                                text(b.num_buckets, &c, &s)
                            },
                        ),
                    }
                    .into());
                }
                // Built directly: a name with dots or a star is one plain column.
                let by_name = df.select(order.iter().map(|h| {
                    crate::column::Column::new(krishiv_plan::Expr::new(
                        krishiv_plan::ExprNode::Column(krishiv_plan::ColumnRef::new(vec![
                            h.clone(),
                        ])),
                    ))
                }));
                self.exec_write_v2(&by_name, spec, V2Mode::Append, &mut None)
                    .await
            }
            #[cfg(feature = "delta")]
            (SaveMode::Overwrite, true)
                if self
                    .state
                    .catalog
                    .store
                    .table(&name.namespace, &name.name)
                    .is_some_and(|t| is_delta_table(&t))
                    && !self.temp_entry_of(&name, &env) =>
            {
                // delta-spark's v1 overwrite of a Delta table is a data overwrite (design 4.1).
                self.authorize_table_write(&name, false, &env).await?;
                // A Delta table has no bucketing: refuse before the overwrite truncates it.
                if spec.bucket.is_some() {
                    return Err(super::delta::delta_write_refused(
                        spark_name(&name),
                        "bucketBy",
                    ));
                }
                let table = self.table_for_write(&name, "INSERT OVERWRITE", &env)?;
                self.delta_save_as_table_overwrite(df, &table, &spec.options)
                    .await?;
                self.forget_column_stats(&name);
                self.forget_cached(&name);
                Ok(())
            }
            (SaveMode::Overwrite, true) => {
                // Spark drops the table and creates it again. Everything that can
                // refuse the new table is checked before the old one goes.
                if self.temp_entry_of(&name, &env) {
                    return Err(unsupported(
                        "saveAsTable overwrite of a name a temporary view shadows",
                    ));
                }
                self.authorize_equivalent(&name, "DROP TABLE {}", &env)
                    .await?;
                self.authorize_table_write(&name, true, &env).await?;
                // `UNSUPPORTED_OVERWRITE.TABLE`: the query reads the table it replaces.
                let analysis = df.analysis().await?;
                if crate::catalog::reads_stored_table(
                    analysis.analyzed.plan.root(),
                    &name.namespace,
                    &name.name,
                    &self.state.catalog.current_namespace(),
                ) {
                    return Err(krishiv_common::error::UnsupportedOverwriteTable {
                        table: name.quoted(),
                    }
                    .into());
                }
                self.validate_new_table(&name, &spec)?;
                // The write refuses an indeterminate string column: not after the drop.
                crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?;
                // The requested partition and bucket columns must exist in the new output:
                // `create_table_from` would refuse them, but only after the drop.
                crate::partitions::table_layout(
                    &name,
                    &mut crate::char_write::output_columns(&analysis.analyzed, Some(true)),
                    &spec.partitioned_by,
                    spec.bucket.as_ref(),
                    env.analysis.conf.case_sensitive,
                )?;
                // What the write itself would refuse (a format the engine does not
                // write, duplicate output columns, options the format rejects) must
                // not come after the drop.
                let provider = self.provider_of(spec.provider.clone())?;
                let schema = df.schema().await?;
                // A bucket column the write cannot hash and a sort column the
                // write cannot order are refused here, not after the drop. Names resolve as
                // `table_layout` and the bucket expression resolve them.
                if let Some(b) = &spec.bucket {
                    let case_sensitive = env.analysis.conf.case_sensitive;
                    let find = |name: &str| {
                        schema.fields().iter().find(|f| {
                            if case_sensitive {
                                f.name() == name
                            } else {
                                f.name().eq_ignore_ascii_case(name)
                            }
                        })
                    };
                    // A bucket column `hash` cannot take (a MAP, inside or not): refused
                    // before the drop.
                    for c in &b.clustered_by {
                        if find(&c.value).is_some_and(|f| arrow_type_has_map(f.data_type())) {
                            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                                feature: format!("hashing a value of type {}", "MAP"),
                            }
                            .into());
                        }
                    }
                    for c in &b.sorted_by {
                        if let Some(f) = find(&c.name.value)
                            && !sortable_type(f.data_type())
                        {
                            return Err(unsupported(&format!(
                                "ORDER BY on a {} key",
                                f.data_type()
                            )));
                        }
                    }
                }
                self.check_write_ready(
                    &provider,
                    &spec.options,
                    &schema,
                    &spec.partitioned_by,
                    &env,
                )?;
                // The write asks the policy about the table's directory, in the form
                // `write_files` asks it (`locate_write_path`), and the create refuses
                // a directory that is already there other than the old table's own;
                // both before the drop.
                let location =
                    managed_location(&self.warehouse_dir()?, &name.namespace, &name.name);
                self.authorize_write_options(&spec.options, &BTreeMap::new())
                    .await?;
                let at =
                    self.locate_write_path(&location.display().to_string(), &spec.options, &env)?;
                self.authorize_write_path(&at).await?;
                // A key the new table's write would refuse (empty, secret, no commit log): not
                // after the drop.
                crate::session::writes::refuse_unkeyable_fresh_write(
                    &env.config,
                    &spec.options,
                    &self.state.commit_log_probes,
                    &at.at,
                )?;
                // A managed table's own directory goes with it; any other one in the way stays.
                let own = self
                    .state
                    .catalog
                    .store
                    .table(&name.namespace, &name.name)
                    .is_some_and(|t| t.managed && t.location == location);
                if location.exists() && !own {
                    return Err(LocationAlreadyExists {
                        identifier: name.quoted(),
                        location: location.display().to_string(),
                    }
                    .into());
                }
                // What is left after this point is the write itself (query errors, I/O): as in
                // Spark's V1 overwrite, a failure there leaves no table.
                // Admitted before the drop: a controller that refuses the write, or a caller that
                // gives up while it queues, must not have lost the old table. The write takes
                // this admission instead of asking again.
                let mut pre = Some(
                    self.admit_query(&analysis.env, false, krishiv_sql::StatementClass::Write)
                        .await?,
                );
                let done = Box::pin(async {
                    // From the drop on, a cancel waits for the write's query
                    // instead of dropping the statement half-way (`action.rs`).
                    crate::action::commit_point();
                    self.drop_named_table(&name, &env, true).await?;
                    self.exec_write_v2(df, spec, V2Mode::Create, &mut pre).await
                })
                .await;
                // Not taken by a write (the drop or the create failed first): settle its row. A
                // statement dropped meanwhile drops `pre`, which closes its row `cancelled`.
                if let Some(unrun) = pre.take() {
                    match &done {
                        Ok(()) => unrun.finish_ok(),
                        Err(error) => unrun.fail(error),
                    }
                }
                done
            }
            // `ErrorIfExists` on an existing table fails in the create.
            _ => {
                self.exec_write_v2(df, spec, V2Mode::Create, &mut None)
                    .await
            }
        }
    }

    /// `DataFrameWriter.insertInto`: `errorifexists`, `ignore` and `append`
    /// are all `INSERT INTO` by position (Spark's `insertInto` ignores the
    /// first two); `overwrite` is `INSERT OVERWRITE` by position, as the SQL
    /// statement runs it. The writer's `options` reach a Delta table's writer, as Spark's v2
    /// `insertInto` passes them (`maxRecordsPerFile`).
    pub(crate) async fn exec_insert_into(
        &self,
        df: &DataFrame,
        table: &str,
        mode: krishiv_io::SaveMode,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        let overwrite = mode == krishiv_io::SaveMode::Overwrite;
        let env = self.query_env();
        if let Some(parts) = self.writer_declared_parts(table, &env)? {
            let mode = if overwrite {
                DeclaredMode::Overwrite
            } else {
                DeclaredMode::Append
            };
            // Boxed: the declared write keeps this future under clippy's large_futures limit.
            return Box::pin(
                self.writer_insert_declared_existing(&parts, df, false, mode, options, &env),
            )
            .await;
        }
        let name = self.writer_insert_target(table, &env)?;
        self.authorize_equivalent(
            &name,
            if overwrite {
                "INSERT OVERWRITE TABLE {} SELECT 1"
            } else {
                "INSERT INTO {} SELECT 1"
            },
            &env,
        )
        .await?;
        let found = match self.file_view_target(&name, &env).await? {
            Some(view) => view,
            None if self.frame_view_entry(&name, &env) => {
                return Err(krishiv_common::error::UnsupportedInsertRddBased {}.into());
            }
            None => Target::table(self.table_for_write(
                &name,
                if overwrite {
                    "INSERT OVERWRITE"
                } else {
                    "INSERT"
                },
                &env,
            )?),
        };
        let target = InsertTarget {
            listed: &[],
            by_name: false,
            overwrite,
            overwrite_partitions: false,
            replace: None,
            statics: &[],
            dry: false,
            options: Some(options),
            delta_name: None,
            delta_writer_options: false,
            sql_options: &[],
            declared: None,
            view: found.view.as_ref(),
        };
        self.insert_rows(&name, &found.table, df, &target).await
    }

    /// `writeTo(..).overwritePartitions()`. Spark's v2 overwrite by partition is dynamic whatever
    /// `partitionOverwriteMode` says, replaces the whole of an unpartitioned table, and refuses a
    /// v1 table (`tests/fixtures/delta-4.4.1/OVERWRITE-PARTITIONS.json`).
    async fn overwrite_partitions_v2(
        &self,
        name: &TableName,
        df: &DataFrame,
        spec: &V2WriteSpec,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let (table, delta_name) = self.v2_target(name, spec, "INSERT OVERWRITE", env).await?;
        #[cfg(feature = "delta")]
        let delta = is_delta_table(&table);
        #[cfg(not(feature = "delta"))]
        let delta = false;
        if !delta {
            return Err(LegacyErrorTemp1012 {
                identifier: name.quoted(),
            }
            .into());
        }
        #[cfg(feature = "delta")]
        {
            let schema = df.schema().await?;
            delta_v2_columns(&table, &schema)?;
        }
        let dynamic = [("partitionOverwriteMode".to_owned(), "dynamic".to_owned())];
        let target = InsertTarget {
            listed: &[],
            by_name: true,
            overwrite: true,
            overwrite_partitions: false,
            replace: None,
            statics: &[],
            dry: false,
            options: Some(&spec.options),
            delta_name: delta_name.as_deref(),
            delta_writer_options: true,
            sql_options: &dynamic,
            declared: None,
            view: None,
        };
        self.insert_rows(name, &table, df, &target).await
    }

    /// Runs a [`DataFrameWriterV2`](crate::DataFrameWriterV2) request: `Create`
    /// is `CREATE TABLE name AS SELECT` over `df` (one code path, a failed
    /// write leaves no table), `Append` is `INSERT INTO name BY NAME` (Spark's `AppendData.byName`).
    /// `Replace` and `CreateOrReplace` are `REPLACE TABLE AS SELECT` / `CREATE OR
    /// REPLACE TABLE .. AS SELECT`: a Delta table is replaced in place, any other
    /// provider refused as Spark refuses file-source tables; overwrites are unsupported, and so is
    /// clustering a table that is not a Delta table. A partitioned table is created as `CREATE TABLE ... PARTITIONED BY`
    /// creates one.
    pub(crate) async fn exec_write_v2(
        &self,
        df: &DataFrame,
        spec: V2WriteSpec,
        mode: V2Mode,
        pre: &mut Option<Admitted>,
    ) -> Result<(), KrishivError> {
        refuse_partitioned_writer_clustering(&spec)?;
        let env = self.query_env();
        let declared = match mode {
            V2Mode::Append => Some(DeclaredMode::Append),
            V2Mode::OverwritePartitions => Some(DeclaredMode::OverwritePartitions),
            V2Mode::Overwrite => Some(DeclaredMode::Replace(
                spec.condition.as_deref().unwrap_or("true"),
            )),
            V2Mode::Create | V2Mode::Replace | V2Mode::CreateOrReplace => None,
        };
        if let Some(declared) = declared
            && let Some(parts) = self.writer_declared_parts(&spec.table, &env)?
        {
            // An append ignores the layout the builder was given, as below.
            // Boxed: the declared write keeps the callers' futures under clippy's large_futures limit.
            return Box::pin(self.writer_insert_declared_existing(
                &parts,
                df,
                true,
                declared,
                &spec.options,
                &env,
            ))
            .await;
        }
        let name = self.writer_table_name(&spec.table, &env)?;
        match mode {
            // A replace asks what `CREATE OR REPLACE TABLE ... AS SELECT` asks.
            V2Mode::Replace | V2Mode::CreateOrReplace => {
                self.authorize_equivalent(&name, "CREATE OR REPLACE TABLE {} AS SELECT 1", &env)
                    .await?;
            }
            V2Mode::Create => self.authorize_table_write(&name, true, &env).await?,
            V2Mode::Append | V2Mode::Overwrite => {
                self.authorize_table_write(&name, false, &env).await?;
            }
            // The rights of the statement it stands for: no namespace `Create` is needed.
            V2Mode::OverwritePartitions => {
                self.authorize_equivalent(&name, "INSERT OVERWRITE TABLE {} SELECT 1", &env)
                    .await?;
            }
        }
        if matches!(
            mode,
            V2Mode::Append | V2Mode::OverwritePartitions | V2Mode::Overwrite
        ) {
            self.refuse_v2_write_into_view(&name, &env)?;
        }
        match mode {
            // An append ignores the layout the builder was given: the
            // existing table's layout rules.
            V2Mode::Append => {
                let (table, delta_name) = self.v2_target(&name, &spec, "INSERT", &env).await?;
                let target = InsertTarget {
                    listed: &[],
                    by_name: true,
                    overwrite: false,
                    overwrite_partitions: false,
                    replace: None,
                    statics: &[],
                    dry: false,
                    options: Some(&spec.options),
                    delta_name: delta_name.as_deref(),
                    delta_writer_options: true,
                    sql_options: &[],
                    declared: None,
                    view: None,
                };
                return self.insert_rows(&name, &table, df, &target).await;
            }
            V2Mode::OverwritePartitions => {
                return self.overwrite_partitions_v2(&name, df, &spec, &env).await;
            }
            V2Mode::Overwrite => return Err(unsupported("INSERT OVERWRITE")),
            V2Mode::Replace | V2Mode::CreateOrReplace | V2Mode::Create => {}
        }
        self.authorize_write_options(&spec.options, &BTreeMap::new())
            .await?;
        let warehouse = self.warehouse_dir()?;
        let provider_written = self.written_provider(spec.provider.clone());
        let provider = self.provider_of(spec.provider)?;
        check_new_name(&name.namespace)?;
        check_new_name(&name.name)?;
        refuse_writer_clustering(&spec.cluster_by, &provider)?;
        self.check_namespace(&name)?;
        let existing = self.state.catalog.store.table(&name.namespace, &name.name);
        // `replace` / `createOrReplace` decide as `REPLACE TABLE AS SELECT` / `CREATE OR REPLACE
        // TABLE .. AS SELECT` do: only a Delta table is replaced, in place.
        let replacing = match mode {
            V2Mode::Replace | V2Mode::CreateOrReplace => self
                .replaced_table(
                    &name,
                    &provider,
                    existing.as_ref(),
                    mode == V2Mode::Replace,
                    "REPLACE TABLE AS SELECT",
                )?
                .map(|old| super::create::Replaced {
                    old,
                    or_create: mode == V2Mode::CreateOrReplace,
                }),
            _ => None,
        };
        if replacing.is_none() && existing.is_some() {
            return Err(krishiv_common::error::TableOrViewAlreadyExists {
                relation_name: name.quoted(),
            }
            .into());
        }
        let mut options = BTreeMap::new();
        for (k, v) in &spec.options {
            // The idempotency key travels with the creation write (`create_table_from` strips it
            // before the table is stored: it belongs to this one write, never to the table).
            // Table metadata is stored as plain text: a secret never is.
            let Some(text) = v.as_plain() else {
                return Err(unsupported("secret table options"));
            };
            options.insert(k.clone(), text.to_owned());
        }
        // The table goes to its managed location (a replaced one keeps its own), so a `path` option
        // is never stored as one: it would name a directory the table is not in. The entry remembers
        // it apart, for a `saveAsTable` append made with the same path.
        let path_key = options
            .keys()
            .find(|k| k.eq_ignore_ascii_case("path"))
            .cloned();
        let path_option = path_key.and_then(|k| options.remove(&k));
        let mut table = CatalogTable {
            namespace: name.namespace.clone(),
            name: name.name.clone(),
            managed: true,
            provider,
            provider_written,
            location: managed_location(&warehouse, &name.namespace, &name.name),
            columns: Vec::new(),
            options,
            properties: spec.properties,
            comment: None,
            created_ms: now_ms(),
            root: warehouse,
            view: None,
            layout: TableLayout::default(),
            column_stats: BTreeMap::new(),
            collation: None,
            created_with_path: path_option.as_deref().map(|p| self.comparable_path(p)),
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        let layout = LayoutRequest {
            partition_by: &spec.partitioned_by,
            bucket: spec.bucket.as_ref(),
            cluster_by: &[],
        };
        if let Some(replaced) = &replacing {
            // delta-spark keeps the replaced table's location; a `path` option naming another is
            // refused, as `LOCATION` is.
            #[cfg(feature = "delta")]
            if let Some(path) = &path_option {
                self.refuse_moved_replace(&name, &replaced.old, std::path::Path::new(path))?;
            }
            table.location.clone_from(&replaced.old.location);
            table.managed = replaced.old.managed;
        }
        self.create_table_from(
            table,
            df,
            CreateMode::ErrorIfExists,
            &layout,
            pre,
            replacing.as_ref(),
        )
        .await
    }

    /// Writes `df` to the files of `table` with the writer's save `mode`, in partition directories when the
    /// table is partitioned, and returns the partition directories written. A bucketed table's rows go to
    /// one file per bucket (`table_writer`). `decided` is the overwrite of a partitioned table as the
    /// statement decided it: `Some(None)` replaces only the partitions written (`DYNAMIC`), `Some(Some(_))`
    /// is a static overwrite; `None` leaves the decision to the writer's options.
    pub(super) async fn write_table_rows(
        &self,
        table: &CatalogTable,
        df: &DataFrame,
        mode: &str,
        key: Option<&str>,
        decided: Option<Option<&StaticOverwrite>>,
        pre: &mut Option<Admitted>,
    ) -> Result<Vec<String>, KrishivError> {
        let mut writer = table_writer(table, df, mode, key)?;
        writer.replace_under = decided.flatten().and_then(|r| r.under.clone());
        writer.overwrite_dynamic = decided.map(|r| r.is_none());
        writer.table = Some(quoted(&table.namespace, &table.name));
        // Boxed: every statement that writes a table holds this future.
        let location = table.location.display().to_string();
        Box::pin(crate::grants::engine_dir(
            table.managed,
            &table.location,
            writer.save_reporting(&location, pre.take()),
        ))
        .await
    }

    /// The checks [`Self::write_table_rows`] makes before it writes, without writing.
    pub(super) async fn check_table_write(
        &self,
        table: &CatalogTable,
        df: &DataFrame,
        overwrite: bool,
        key: Option<&str>,
    ) -> Result<(), KrishivError> {
        let mode = if overwrite { "overwrite" } else { "append" };
        let location = table.location.display().to_string();
        Box::pin(crate::grants::engine_dir(
            table.managed,
            &table.location,
            table_writer(table, df, mode, key)?.check_save(&location),
        ))
        .await
    }
}

impl Session {
    /// After a static overwrite: forgets the partitions matching `statics` (all of them when it is
    /// empty) that the write put no file in (`InsertIntoHadoopFsRelationCommand`, Spark 4.2.0). A
    /// partition outside the table's directory is kept: its files were not replaced. Only partitions
    /// `before` (the table as the statement read it) holds are forgotten: one a concurrent append
    /// registered meanwhile is not this overwrite's to drop.
    pub(crate) fn forget_replaced_partitions(
        &self,
        name: &TableName,
        statics: &[(String, String)],
        written: &[String],
        before: &CatalogTable,
    ) {
        let store = &self.state.catalog.store;
        loop {
            let Some(table) = store.table(&name.namespace, &name.name) else {
                return;
            };
            let case_sensitive = self.query_env().analysis.conf.case_sensitive;
            let written: Vec<_> = written
                .iter()
                .filter_map(|d| {
                    crate::partitions::spec_of_dir(
                        d,
                        &table.layout.partition_columns,
                        case_sensitive,
                    )
                })
                .collect();
            let mut changed = (*table).clone();
            changed.layout.partitions.retain(|p| {
                !p.location.starts_with(&table.location)
                    || !before.layout.partitions.iter().any(|b| b.spec == p.spec)
                    || !statics.iter().all(|kv| p.spec.contains(kv))
                    || written
                        .iter()
                        .any(|w| w.iter().all(|kv| p.spec.contains(kv)))
            });
            if changed == *table || store.replace_table(&table, changed) {
                return;
            }
        }
    }
}

/// A static overwrite of a partitioned table.
pub(super) struct StaticOverwrite {
    /// The directory below the table's that is replaced; `None`: the whole table.
    under: Option<String>,
}

/// How an overwrite of the partitioned `table` with the `statics` of its `PARTITION (...)` replaces
/// (Spark 4.2.0): `None` when only the partitions written are replaced, which is a `DYNAMIC` overwrite
/// that leaves some partition column to the query. Else everything matching `statics` is replaced,
/// even by a query with no rows.
fn static_overwrite(
    env: &QueryEnv,
    table: &CatalogTable,
    statics: &[(String, String)],
    options: Option<&BTreeMap<String, OptionValue>>,
) -> Result<Option<StaticOverwrite>, KrishivError> {
    let mut merged: BTreeMap<String, OptionValue> = table
        .options
        .iter()
        .map(|(k, v)| (k.clone(), OptionValue::from_user(k, v)))
        .collect();
    merged.extend(
        options
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    let columns = &table.layout.partition_columns;
    let full_spec = statics.len() == columns.len();
    if !full_spec && crate::session::partition_overwrite_is_dynamic(&env.config, &merged)? {
        return Ok(None);
    }
    // The static columns lead, in the table's order (`insert_partition_values`).
    let (names, segments): (Vec<String>, Vec<String>) = columns
        .iter()
        .map_while(|c| statics.iter().find(|(k, _)| k == c))
        .map(|(k, v)| (k.clone(), krishiv_io::partition::partition_segment(Some(v))))
        .unzip();
    let under =
        (!names.is_empty()).then(|| krishiv_io::partition::partition_dir_name(&names, &segments));
    Ok(Some(StaticOverwrite { under }))
}

/// What a table command does to the stored table it names.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    /// Only reads it (`ANALYZE TABLE`).
    Read,
    /// Writes or changes it.
    Write,
}

/// Whether an Arrow type is or contains a map (which the bucket hash cannot take).
fn arrow_type_has_map(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Map(..) => true,
        T::List(f) | T::LargeList(f) | T::FixedSizeList(f, _) => arrow_type_has_map(f.data_type()),
        T::Struct(fs) => fs.iter().any(|f| arrow_type_has_map(f.data_type())),
        _ => false,
    }
}

/// Whether the write's sort can order a column of this type (the rule of the sort operator,
/// `orderable` in `operators/sort/keys.rs`: a struct or array of sortable parts can, a map cannot).
fn sortable_type(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Dictionary(_, values) => {
            !matches!(**values, T::Float32 | T::Float64) && sortable_type(values)
        }
        T::Struct(fields) => fields.iter().all(|f| sortable_type(f.data_type())),
        T::List(f) | T::LargeList(f) => sortable_type(f.data_type()),
        T::Float16
        | T::Interval(
            arrow_schema::IntervalUnit::DayTime | arrow_schema::IntervalUnit::MonthDayNano,
        )
        | T::ListView(_)
        | T::LargeListView(_)
        | T::FixedSizeList(..)
        | T::Map(..)
        | T::Union(..)
        | T::RunEndEncoded(..) => false,
        _ => true,
    }
}

/// The class name Spark's `_LEGACY_ERROR_TEMP_1159` prints for a provider (observed on Spark 4.3.0:
/// `ParquetDataSourceV2`, `JsonDataSourceV2`); a provider without a known class prints as written.
fn datasource_class(provider: &str) -> String {
    match provider.to_ascii_lowercase().as_str() {
        "parquet" => "ParquetDataSourceV2".to_owned(),
        "json" => "JsonDataSourceV2".to_owned(),
        "csv" => "CSVDataSourceV2".to_owned(),
        "orc" => "OrcDataSourceV2".to_owned(),
        "text" => "TextDataSourceV2".to_owned(),
        "avro" => "AvroFileFormat".to_owned(),
        "delta" => "DeltaDataSource".to_owned(),
        _ => provider.to_owned(),
    }
}

/// The table's name as Spark prints it in `_LEGACY_ERROR_TEMP` parameters (`unquotedString`).
fn spark_name(name: &TableName) -> String {
    format!("spark_catalog.{}.{}", name.namespace, name.name)
}

/// The writer of `df` into `table` with `mode` and the write's own idempotency `key` (never the stored options'); into a bucketed table each row goes to its bucket's file.
fn table_writer(
    table: &CatalogTable,
    df: &DataFrame,
    mode: &str,
    key: Option<&str>,
) -> Result<crate::dataframe::DataFrameWriter, KrishivError> {
    let mut writer = df.write().format(&table.provider).mode(mode);
    if let Some(bucket) = &table.layout.bucket {
        writer = writer.for_table_bucket(bucket);
    }
    if table.is_partitioned() {
        writer = writer.partition_by(&table.layout.partition_columns);
    }
    for (k, v) in &table.options {
        // A key stored before this rule would deduplicate every later write.
        if k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION) {
            continue;
        }
        writer = writer.option(k, v);
    }
    if let Some(key) = key {
        writer = writer.option(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION, key);
    }
    // The options of a file-backed temporary view are its creator's, asked about like any write's.
    if table.namespace.is_empty() {
        return Ok(writer);
    }
    // Stored when an admin (or a `Manage` holder) created or altered the table: not asked again.
    Ok(writer.options_are_the_tables())
}

/// delta-spark's checks of the columns of a `writeTo(..)` overwrite, before Spark's: no column
/// the table lacks, every partition column, and at least one other column
/// (`OVERWRITE-PARTITIONS.json`).
#[cfg(feature = "delta")]
fn delta_v2_columns(table: &CatalogTable, data: &arrow_schema::Schema) -> Result<(), KrishivError> {
    let is_in = |names: &[&str], name: &str| names.iter().any(|n| n.eq_ignore_ascii_case(name));
    let names: Vec<&str> = data.fields().iter().map(|f| f.name().as_str()).collect();
    let columns: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    if names.iter().any(|n| !is_in(&columns, n)) {
        return Err(DeltaMetadataMismatch {}.into());
    }
    let partitions: Vec<&str> = table
        .layout
        .partition_columns
        .iter()
        .map(String::as_str)
        .collect();
    if let Some(missing) = partitions.iter().find(|p| !is_in(&names, p)) {
        return Err(DeltaPartitionColumnNotFound {
            column_name: format!("`{missing}`"),
            schema_map: names.join(", "),
        }
        .into());
    }
    if !partitions.is_empty() && names.iter().all(|n| is_in(&partitions, n)) {
        return Err(DeltaNonPartitionColumnAbsent {
            details: String::new(),
        }
        .into());
    }
    Ok(())
}
