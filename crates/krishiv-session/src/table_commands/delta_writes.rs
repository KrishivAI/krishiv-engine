// SPDX-License-Identifier: Apache-2.0
//! Delta writes through the session (P3-T021 PR-37a part 2, design note section 4.1): every
//! Delta write is one query whose rows end in a
//! [`PhysNode::TableWrite`](krishiv_exec::physical::PhysNode::TableWrite) into the table's
//! writer, which commits once.
//!
//! - An existing table is opened through the writing query's own Delta reads, so a statement
//!   that also reads it (`INSERT INTO t SELECT .. FROM t`) reads and commits on one snapshot;
//!   such a statement is not a blind append (`READS_TARGET_OPTION`).
//! - A new table (`CREATE TABLE .. USING delta [AS SELECT]`, a first `save`, `saveAsTable`) is a
//!   hidden provider ([`NewDeltaTable`]) whose writer creates version 0 with the rows.
//! - `df.write.format("delta").save(path)`: Delta's save modes; `replaceWhere`,
//!   `partitionOverwriteMode` and `overwriteSchema` as Delta reads them.
//!
//! What stays refused, with the class the design names: `saveAsTable` with `overwriteSchema` as
//! `UNSUPPORTED_FEATURE.TABLE_OPERATION` (the catalog's columns would have to follow), and
//! `overwriteSchema` with `replaceWhere` or a dynamic overwrite.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{
    DeltaMetadataMismatch, KrishivError, KrishivUnsupportedFeature,
    UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::write::{PREDICATE_TEXT_OPTION, READS_TARGET_OPTION};
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};
use krishiv_plan::analyzer::{Privilege, Securable, TableColumn};
use krishiv_plan::{BoundColumn, ReadSource, Scan};

use super::column_mapping::{Assigned, write_lineage};
use crate::dataframe::DataFrame;
use crate::delta::{DELTA, state_of};
use crate::functions::col;
use crate::session::{Session, internal};

/// Where a Delta write goes.
pub(crate) enum DeltaTarget {
    /// The existing table `source` reads, named `name` in errors (a catalog table's
    /// `namespace.table`; a path's Hadoop form when `None`).
    Existing {
        source: ReadSource,
        name: Option<String>,
    },
    /// A table created at the location `source` names.
    Create {
        source: ReadSource,
        name: Option<String>,
        partition_by: Vec<String>,
        properties: BTreeMap<String, String>,
        /// The table's comment, the log's `description`.
        description: Option<String>,
        /// The `CLUSTER BY` columns, each as its name parts.
        cluster_by: Vec<Vec<String>>,
    },
    /// A table that replaces the Delta table `source` reads (`CREATE OR REPLACE TABLE`,
    /// `REPLACE TABLE`, `createOrReplace`): one commit at the read version + 1, as delta-spark
    /// writes it.
    Replace {
        source: ReadSource,
        name: Option<String>,
        partition_by: Vec<String>,
        properties: BTreeMap<String, String>,
        /// The table's comment, the log's `description`.
        description: Option<String>,
        /// The `CLUSTER BY` columns, each as its name parts.
        cluster_by: Vec<Vec<String>>,
        /// `CREATE OR REPLACE` (the commit's operation name).
        or_create: bool,
        /// A managed catalog table (`operationParameters.isManaged`).
        managed: bool,
    },
    /// The Delta table `source` reads with the rows' schema and `partition_by`: a `save` in mode
    /// `overwrite` with `overwriteSchema`. Its properties and comment are kept.
    OverwriteSchema {
        source: ReadSource,
        partition_by: Vec<String>,
        /// `mergeSchema` is on too.
        merge_schema: bool,
    },
}

/// How a new table replaces the one at its location.
#[derive(Debug, Clone, Copy)]
enum Replacing {
    Statement { or_create: bool, managed: bool },
    OverwriteSchema { merge_schema: bool },
}

/// The read of the Delta table at `path` (already qualified).
pub(crate) fn delta_source(path: &str) -> ReadSource {
    ReadSource::files(
        DELTA,
        vec![OptionValue::from_user("path", path)],
        BTreeMap::new(),
    )
}

/// `name` as SQL text: a backquoted identifier.
pub(super) fn ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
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

/// The refusal of a replace (design section 4.1, "Replace is refused").
pub(crate) fn replace_refused(table: String, what: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: table,
        operation: format!(
            "{what} on a Delta table (replacing a Delta table is not supported: the kernel has \
             no replace transaction)"
        ),
    }
    .into()
}

impl Session {
    /// Writes the rows of `df` (the table's columns, in its order) into the Delta table
    /// `target` with `mode`; `quoted` names it in the write request.
    ///
    /// # Errors
    /// The table's open and write errors (the writer's refusals, conflicts, the replaceWhere
    /// check); analysis and execution errors.
    pub(crate) async fn write_delta(
        &self,
        df: &DataFrame,
        target: DeltaTarget,
        mode: WriteMode,
        options: BTreeMap<String, String>,
        quoted: &str,
    ) -> Result<(), KrishivError> {
        let (scan, df, opened) = match target {
            DeltaTarget::Existing { source, name } => {
                // The target is opened in the analysis that is planned: a frame that reads files
                // is analyzed afresh by each action, in a new query catalog.
                let a = df.action_analysis().await?;
                let table = a.env.catalog.delta.open(&source, name).await?;
                let columns = delta_columns(&table)?;
                let (version, identity) = state_of(&table)?;
                let scan = Scan {
                    variant_requests: Vec::new(),
                    source,
                    output: bound(&columns),
                    version: Some(version.into()),
                    identity: Some(identity),
                };
                (scan, df.clone(), Some(a))
            }
            DeltaTarget::Create {
                source,
                name,
                partition_by,
                properties,
                description,
                cluster_by,
            } => {
                create_local_root(&source).await?;
                Box::pin(self.write_new_delta(
                    df,
                    source,
                    name,
                    partition_by,
                    properties,
                    description,
                    &cluster_by,
                    None,
                ))
                .await?
            }
            DeltaTarget::Replace {
                source,
                name,
                partition_by,
                properties,
                description,
                cluster_by,
                or_create,
                managed,
            } => {
                let replacing = Replacing::Statement { or_create, managed };
                Box::pin(self.write_new_delta(
                    df,
                    source,
                    name,
                    partition_by,
                    properties,
                    description,
                    &cluster_by,
                    Some(replacing),
                ))
                .await?
            }
            DeltaTarget::OverwriteSchema {
                source,
                partition_by,
                merge_schema,
            } => {
                Box::pin(self.write_new_delta(
                    df,
                    source,
                    None,
                    partition_by,
                    BTreeMap::new(),
                    None,
                    &[],
                    Some(Replacing::OverwriteSchema { merge_schema }),
                ))
                .await?
            }
        };
        let analysis = match opened {
            Some(a) => a,
            None => df.action_analysis().await?,
        };
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let mut request = WriteRequest::new(mode, quoted, Arc::clone(physical.schema()));
        request.options = super::row_level::with_conf_write_options(options, &analysis.env.config);
        super::row_level::apply_idempotency_key(&analysis.env.config, &mut request.options)?;
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
        // A frame's write by path is in no statement, so no check of one listed it.
        let listed = analysis.env.used.writes_a_path()
            || crate::session::command_uses().is_some_and(|u| u.writes_a_path());
        let path = quoted
            .strip_prefix("delta.`")
            .and_then(|q| q.strip_suffix('`'))
            .filter(|_| !listed)
            .map(|q| Securable::Path(OptionValue::from_user("path", q.replace("``", "`"))));
        let env = match path {
            Some(path) => Arc::new(crate::session::QueryEnv {
                used: Arc::new(analysis.env.used.with_write(&path, Privilege::Modify)),
                ..(*analysis.env).clone()
            }),
            None => Arc::clone(&analysis.env),
        };
        let mut stream = Box::pin(self.run(&plan, &env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        drop(stream);
        self.refresh_files();
        Ok(())
    }

    /// The rows of `df` written to a new Delta table at `source` (replacing the table there when
    /// `replacing` is set): the scan of the hidden provider that writes it and the frame whose
    /// plan carries the rows.
    #[expect(
        clippy::too_many_arguments,
        reason = "the create or replace target hands over its parts"
    )]
    async fn write_new_delta(
        &self,
        df: &DataFrame,
        source: ReadSource,
        name: Option<String>,
        partition_by: Vec<String>,
        mut properties: BTreeMap<String, String>,
        mut description: Option<String>,
        cluster_by: &[Vec<String>],
        replacing: Option<Replacing>,
    ) -> Result<(Scan, DataFrame, Option<Arc<crate::dataframe::Analysis>>), KrishivError> {
        let a = df.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &a.analyzed)?;
        let columns: Vec<TableColumn> = a
            .analyzed
            .output
            .iter()
            .map(|c| {
                // A query's columns are created nullable, as delta-spark creates them
                // (`WRITES.json`: an append of NULL after the CTAS).
                TableColumn::new(
                    c.name.clone(),
                    krishiv_plan::without_generated_marker(&c.data_type).as_nullable(),
                    true,
                )
            })
            .collect();
        let schema = arrow_schema(&columns)?;
        // The table replaced is read in the query's own analysis, so a query that reads it
        // (`AS SELECT .. FROM t`) and the replace see one snapshot.
        let old = match replacing {
            Some(r) => Some((a.env.catalog.delta.open(&source, name.clone()).await?, r)),
            None => None,
        };
        if let Some((old, Replacing::OverwriteSchema { .. })) = &old {
            properties = old.properties();
            description = old.description();
        }
        let env = self.query_env();
        let mut new = env
            .catalog
            .delta
            .new_table(&source, &schema, partition_by, properties, name)?
            .with_description(description);
        if !cluster_by.is_empty() {
            new = new.with_clustering(cluster_by)?;
        }
        if let Some((old, r)) = old {
            let old = (*old).clone();
            new = match r {
                Replacing::Statement { or_create, managed } => {
                    new.replacing(old, or_create, managed)
                }
                Replacing::OverwriteSchema { merge_schema } => {
                    new.overwriting_schema(old, merge_schema)
                }
            };
        }
        let (hidden, entry) = self
            .state
            .catalog
            .put_hidden_provider(columns.clone(), Arc::new(new) as Arc<dyn TableProvider>);
        let scan = Scan {
            variant_requests: Vec::new(),
            source: ReadSource::Table {
                time_travel: None,
                name: vec![hidden],
                options: BTreeMap::new(),
            },
            output: bound(&columns),
            version: None,
            identity: None,
        };
        // The rows, and no rows of the hidden table: its scan in the plan makes the
        // query load it, so the write's target resolves on the worker.
        let mut hidden = DataFrame::new(
            self.clone(),
            Arc::new(krishiv_plan::LogicalPlan::new(
                krishiv_plan::PlanNode::Scan(scan.clone()),
            )),
        );
        hidden.keep.push(entry);
        let fresh = DataFrame::new(self.clone(), Arc::clone(&df.plan))
            .union(&hidden.limit(0))
            .with_write_row_of(df);
        Ok((scan, fresh, None))
    }

    /// `df` with the columns of `table` by name (ASCII case-insensitively), each stored in the
    /// table's type (Spark's ANSI store assignment), in the table's order.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when the names differ from the table's (schema evolution
    /// on write is not supported yet).
    pub(crate) async fn delta_by_name(
        &self,
        df: &DataFrame,
        table: &[TableColumn],
        quoted: &str,
    ) -> Result<DataFrame, KrishivError> {
        let schema = df.schema().await?;
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let mut select = Vec::with_capacity(table.len());
        for c in table {
            let mut hits = names.iter().filter(|n| n.eq_ignore_ascii_case(&c.name));
            let (Some(hit), None) = (hits.next(), hits.next()) else {
                return Err(columns_differ(quoted));
            };
            // Nested fields cast as nullable: the writer checks the table's NOT NULL fields
            // and raises delta-spark's `DELTA_NOT_NULL_CONSTRAINT_VIOLATED` (a cast into a
            // non-null struct field is refused before any row is read).
            select.push(
                col(&ident(hit))
                    .cast_ansi(c.data_type.as_nullable())
                    .alias(&c.name),
            );
        }
        if names.len() != table.len() {
            return Err(columns_differ(quoted));
        }
        Ok(df.select(select))
    }

    /// `df.write.format("delta").mode(mode).save(path)`: Delta's save modes over the table at
    /// `path` (created when there is none).
    ///
    /// # Errors
    /// `INVALID_SAVE_MODE`; the refusals of an `overwriteSchema`; the oracle's errors for
    /// `errorifexists` on an existing table; the write's errors.
    pub(crate) async fn save_delta(
        &self,
        df: &DataFrame,
        path: &str,
        mode: &str,
        options: &BTreeMap<String, OptionValue>,
        partition_by: &[String],
    ) -> Result<(), KrishivError> {
        use krishiv_io::SaveMode;
        let mode = SaveMode::parse(mode)?;
        let qualified = self.qualify_path(path)?;
        let source = delta_source(&qualified);
        let env = self.query_env();
        // A save needs both privileges, as a directory write does (`authorize_write_path`): they are
        // checked before the store is opened.
        self.authorize_write_options(options, &BTreeMap::new())
            .await?;
        self.authorize_qualified_root(
            &qualified,
            &[
                krishiv_plan::analyzer::Privilege::Modify,
                krishiv_plan::analyzer::Privilege::Create,
            ],
            krishiv_sql::StatementClass::Write,
        )
        .await?;
        let plain = plain_options(options)?;
        let exists = env.catalog.delta.exists(&source).await?;
        let opened = if exists {
            Some(env.catalog.delta.open(&source, None).await?)
        } else {
            None
        };
        let partitioned = opened.as_ref().map_or(!partition_by.is_empty(), |t| {
            !t.partition_columns().is_empty()
        });
        let passed = super::delta_options::delta_write_options(&plain, partitioned)?;
        let quoted = format!("delta.{}", ident(&qualified));
        let option = |k: &str| {
            plain
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(k))
                .map(|(_, v)| v.clone())
        };
        // On a new path delta-spark simply creates the table, and it reads the option only in
        // mode `overwrite`.
        let overwrite_schema = mode == SaveMode::Overwrite
            && option("overwriteSchema").is_some_and(|v| v.eq_ignore_ascii_case("true"));
        // Every save mode creates a table where there is none.
        if !exists {
            return self
                .write_delta(
                    df,
                    DeltaTarget::Create {
                        source,
                        name: None,
                        partition_by: partition_by.to_vec(),
                        properties: BTreeMap::new(),
                        description: None,
                        cluster_by: Vec::new(),
                    },
                    WriteMode::Append,
                    passed,
                    &quoted,
                )
                .await;
        }
        // A write whose key the table already records writes nothing and succeeds, under any save mode
        // (as a directory write does): the retry of a keyed `errorifexists` save must not fail.
        let mut keyed: BTreeMap<String, String> = plain
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION))
            .cloned()
            .collect();
        super::row_level::apply_idempotency_key(&env.config, &mut keyed)?;
        if let Some(key) = keyed.remove(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION) {
            let table = env.catalog.delta.open(&source, None).await?;
            if table.has_idempotency_key(&key).await? {
                return Ok(());
            }
        }
        let write_mode = match mode {
            SaveMode::Ignore => return Ok(()),
            SaveMode::ErrorIfExists => {
                // `tests/fixtures/delta-4.4.1/WRITES.json` `save_errorifexists`.
                return Err(krishiv_common::error::DeltaPathExists {
                    path: qualified.trim_end_matches('/').to_owned(),
                }
                .into());
            }
            SaveMode::Append => WriteMode::Append,
            SaveMode::Overwrite => match option("replaceWhere") {
                // delta-spark parses `replaceWhere` with the session's parser
                // (`DeltaOptions.replaceWhere`, `parsePredicates`): under
                // `spark.sql.ansi.doubleQuotedIdentifiers` a double-quoted name is the column.
                Some(text) => WriteMode::OverwriteByFilter(Arc::new(
                    crate::functions::expr_with(&text, &env.parser)?.expr,
                )),
                None => {
                    // delta-spark never reads the mode for an unpartitioned table
                    // (`OPTIONS.json` `pom_bad_unpartitioned`).
                    if partitioned
                        && crate::session::partition_overwrite_is_dynamic(&env.config, options)?
                    {
                        WriteMode::OverwriteDynamic
                    } else {
                        WriteMode::Truncate
                    }
                }
            },
        };
        // delta-spark merges the schemas on every `save` into an existing table.
        // An app session changes no schema (DP-E2): the server's default does not apply to it.
        let merge = !self.is_app()
            && super::delta_evolution::merges_schema(option("mergeSchema").as_deref(), &env.config);
        if overwrite_schema {
            let with = match write_mode {
                WriteMode::OverwriteByFilter(_) => Some("replaceWhere"),
                WriteMode::OverwriteDynamic => Some("dynamic partition overwrite"),
                _ => None,
            };
            if let Some(with) = with {
                return Err(KrishivUnsupportedFeature {
                    feature: format!("overwriteSchema with {with} in a Delta write to {quoted}"),
                }
                .into());
            }
            drop(env);
            let target = DeltaTarget::OverwriteSchema {
                source,
                partition_by: partition_by.to_vec(),
                merge_schema: merge,
            };
            self.write_delta(df, target, WriteMode::Append, passed, &quoted)
                .await?;
            return self.follow_path_write(&qualified).await;
        }
        let mut request_options = passed;
        if let Some(text) = option("replaceWhere") {
            request_options.insert(PREDICATE_TEXT_OPTION.to_owned(), text);
        }
        let columns = env.catalog.delta.columns(&source, None).await?;
        if !partition_by.is_empty() {
            let table = env.catalog.delta.open(&source, None).await?;
            let same = table.partition_columns().len() == partition_by.len()
                && table
                    .partition_columns()
                    .iter()
                    .zip(partition_by)
                    .all(|(a, b)| a.eq_ignore_ascii_case(b));
            if !same {
                return Err(KrishivUnsupportedFeature {
                    feature: format!(
                        "a Delta write to {quoted} partitioned other than the table (changing \
                         the partitioning replaces the table)"
                    ),
                }
                .into());
            }
        }
        let widening = opened.as_ref().is_some_and(|t| t.type_widening_enabled());
        if merge {
            // The conf alone turns evolution on too: the sink reads only the option.
            request_options.insert("mergeSchema".to_owned(), "true".to_owned());
        }
        let logged = self.logged_columns(&source, None, &env).await?;
        drop(env);
        let schema = df.schema().await?;
        super::delta_options::merge_schema_check(&columns, &schema, widening, merge, &quoted)?;
        let partitions = opened
            .as_ref()
            .map_or_else(Vec::new, |t| t.partition_columns());
        let aligned =
            super::delta_evolution::aligned(df, &columns, &logged, &partitions, merge, &quoted)
                .await?;
        if write_reads_target(&aligned, &qualified).await {
            request_options.insert(READS_TARGET_OPTION.to_owned(), "true".to_owned());
        }
        self.write_delta(
            &aligned,
            DeltaTarget::Existing { source, name: None },
            write_mode,
            request_options,
            &quoted,
        )
        .await?;
        if merge {
            self.follow_path_write(&qualified).await?;
        }
        Ok(())
    }

    /// v1 `saveAsTable(mode = overwrite)` on the existing Delta table `name` (design section
    /// 4.1): the same columns commit as a truncate of the data with no metadata change (the
    /// table keeps its partitioning, as delta-spark keeps it); other columns are delta-spark's
    /// `DELTA_METADATA_MISMATCH`.
    pub(crate) async fn delta_save_as_table_overwrite(
        &self,
        df: &DataFrame,
        table: &crate::store::CatalogTable,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        let quoted = format!("`{}`.`{}`", table.namespace, table.name);
        let plain = plain_options(options)?;
        let passed = super::delta_options::delta_write_options(&plain, table.is_partitioned())?;
        if plain.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("overwriteSchema") && v.eq_ignore_ascii_case("true")
        }) {
            return Err(replace_refused(
                quoted,
                "saveAsTable overwrite with overwriteSchema",
            ));
        }
        let source = crate::catalog::table_source(table);
        let name = Some(format!("{}.{}", table.namespace, table.name));
        let env = self.query_env();
        let columns = env.catalog.delta.columns(&source, name.clone()).await?;
        let schema = df.schema().await?;
        let same = schema.fields().len() == columns.len()
            && schema.fields().iter().zip(&columns).all(|(f, c)| {
                f.name().eq_ignore_ascii_case(&c.name)
                    && krishiv_types::DataType::from_arrow_field(f).is_ok_and(|t| t == c.data_type)
            });
        if !same {
            // delta-spark raises the parent class bare, with no parameters
            // (`tests/fixtures/delta-4.4.1/WRITES.json` `save_as_table_overwrite_other_schema`).
            return Err(DeltaMetadataMismatch {}.into());
        }
        let (aligned, row) = self.delta_by_name(df, &columns, &quoted).await?.for_write();
        // The frame's columns are the table's, one for one and of the same types (checked above).
        let lineage = write_lineage(&env, &df.analysis().await?.analyzed, || {
            let columns = columns.iter().enumerate().map(|(ordinal, c)| {
                let gets = Assigned::Output {
                    ordinal,
                    cast: false,
                };
                (c.name.clone(), gets)
            });
            columns.collect()
        });
        drop(env);
        self.write_delta(
            &aligned,
            DeltaTarget::Existing { source, name },
            WriteMode::Truncate,
            passed,
            &quoted,
        )
        .await?;
        self.state.catalog.store.bump();
        self.record_lineage(row.id(), lineage);
        Ok(())
    }
}

impl Session {
    /// `INSERT INTO|OVERWRITE` into the Delta catalog table `table` of the rows of `df` (its
    /// columns, in its order): an append; an overwrite of the static partition `statics`
    /// (`replaceWhere` of `(p <=> 'v')`, as delta-spark records it); a dynamic partition
    /// overwrite under `spark.sql.sources.partitionOverwriteMode = dynamic` (or the statement's
    /// `partitionOverwriteMode` option); else a truncate. The target's `sql_options` (`WITH (..)`)
    /// are Delta's write options ([`super::delta_options`]), and so are the writer's options of
    /// `saveAsTable` append and `writeTo(..).append()` (`target.delta_writer_options`);
    /// `insertInto`'s give only the files' `maxRecordsPerFile` (delta-spark's `insertInto` reads
    /// no other option, `CATALOG-OPTIONS.json`, nor `partitionOverwriteMode`, `WRITE-EDGES.json`
    /// `insert_into_overwrite_mode`).
    pub(super) async fn insert_delta(
        &self,
        name: &super::TableName,
        table: &crate::store::CatalogTable,
        df: &DataFrame,
        target: &super::InsertTarget<'_>,
        reads_target: bool,
        merges: bool,
    ) -> Result<(), KrishivError> {
        let (overwrite, statics) = (target.overwrite, target.statics);
        let user_options = target.sql_options;
        let mut options =
            super::delta_options::delta_write_options(user_options, table.is_partitioned())?;
        if let (Some(o), true) = (target.options, target.delta_writer_options) {
            // `saveAsTable` append and `writeTo(..).append()`: the writer's options are Delta's
            // write options, checked and honoured as a `save`'s are (`CATALOG-OPTIONS.json`).
            options.extend(super::delta_options::delta_write_options(
                &plain_options(o)?,
                table.is_partitioned(),
            )?);
        } else if let Some(o) = target.options {
            // `insertInto` reads only `maxRecordsPerFile` (and Krishiv's idempotency key) of the
            // writer's options. Only those are asked to be plain: the others are ignored, a
            // secret one included.
            let read: BTreeMap<String, OptionValue> = o
                .iter()
                .filter(|(k, _)| {
                    k.eq_ignore_ascii_case("maxRecordsPerFile")
                        || k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION)
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            options.extend(writer_options(
                plain_options(&read)?.iter().map(|(k, v)| (k, v)),
            ));
        }
        if merges {
            options.retain(|k, _| !k.eq_ignore_ascii_case("mergeSchema"));
            options.insert("mergeSchema".to_owned(), "true".to_owned());
        }
        let mode = if !overwrite {
            WriteMode::Append
        } else if !statics.is_empty() {
            let mut filter: Option<krishiv_plan::Expr> = None;
            let mut texts = Vec::new();
            for (column, value) in statics {
                let (literal, text) = if value == krishiv_io::partition::DEFAULT_PARTITION {
                    (krishiv_plan::Literal::Null(None), "NULL".to_owned())
                } else {
                    (
                        krishiv_plan::Literal::String(value.clone()),
                        format!("'{}'", value.replace('\'', "\\'")),
                    )
                };
                texts.push(format!("({column} <=> {text})"));
                let eq = krishiv_plan::Expr::function(
                    "<=>",
                    vec![
                        krishiv_plan::Expr::column([column.as_str()]),
                        krishiv_plan::Expr::literal(literal),
                    ],
                );
                filter = Some(match filter {
                    None => eq,
                    Some(f) => krishiv_plan::Expr::function("and", vec![f, eq]),
                });
            }
            options.insert(PREDICATE_TEXT_OPTION.to_owned(), texts.join(" AND "));
            WriteMode::OverwriteByFilter(Arc::new(
                filter.ok_or_else(|| internal("a static overwrite without values".to_owned()))?,
            ))
        } else if table.is_partitioned()
            && crate::session::partition_overwrite_is_dynamic(
                &self.query_env().config,
                &user_options
                    .iter()
                    .map(|(k, v)| (k.clone(), OptionValue::from_user(k, v)))
                    .collect(),
            )?
        {
            WriteMode::OverwriteDynamic
        } else {
            WriteMode::Truncate
        };
        if reads_target {
            options.insert(READS_TARGET_OPTION.to_owned(), "true".to_owned());
        }
        self.write_delta(
            df,
            DeltaTarget::Existing {
                source: crate::catalog::table_source(table),
                // A table by path is named by its root, in the Hadoop form.
                name: target
                    .delta_name
                    .is_none()
                    .then(|| format!("{}.{}", table.namespace, table.name)),
            },
            mode,
            options,
            &name.quoted(),
        )
        .await
    }
}

impl Session {
    /// The Delta table an `INSERT` into `delta.`<path>`` writes, when `written` names one: two
    /// parts, `delta` and a path with a `/`, and no catalog table or temporary view of that name.
    /// Returned as a catalog entry built from the log (columns, partitioning, the qualified root
    /// as its location), never stored, beside the name delta-spark's errors give it
    /// (`` delta.`file:/p` ``). `Modify` is asked on the root before the log is read, as a
    /// `DELETE` by path asks it.
    ///
    /// # Errors
    /// The access refusal; `PATH_NOT_FOUND` for a local root that does not exist and
    /// `DELTA_TABLE_NOT_FOUND` for a root without a Delta log (delta-spark 4.4.1,
    /// `INSERT-PATH.json` `refused`); the log's read errors.
    pub(super) async fn delta_path_table(
        &self,
        written: &krishiv_sql::ast::DdlName,
        name: &super::TableName,
        env: &crate::session::QueryEnv,
    ) -> Result<Option<(Arc<crate::store::CatalogTable>, String)>, KrishivError> {
        use crate::store::CatalogStore as _;
        let parts = crate::access::ddl_parts(written, env)?;
        let [format, path] = parts.as_slice() else {
            return Ok(None);
        };
        if !format.eq_ignore_ascii_case(DELTA)
            || !is_delta_path(path)
            || self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .is_some()
            || self.temp_entry_of(name, env)
        {
            return Ok(None);
        }
        self.refuse_app(krishiv_sql::StatementClass::Write, "a write to a path")?;
        let qualified = self.qualify_path(path)?;
        self.authorize_qualified_root(
            &qualified,
            &[krishiv_plan::analyzer::Privilege::Modify],
            krishiv_sql::StatementClass::Write,
        )
        .await?;
        if let Some(local) = qualified.strip_prefix("file:")
            && !krishiv_exec::files::native_path(local).exists()
        {
            return Err(krishiv_common::error::PathNotFound { path: path.clone() }.into());
        }
        let source = delta_source(&qualified);
        let shape = env.catalog.delta.shape(&source, qualified.clone()).await?;
        if !shape.existing {
            return Err(krishiv_common::error::DeltaTableNotFound {
                table_name: format!("`{path}`"),
            }
            .into());
        }
        let table = crate::store::CatalogTable {
            namespace: name.namespace.clone(),
            name: name.name.clone(),
            managed: false,
            provider: DELTA.to_owned(),
            provider_written: DELTA.to_owned(),
            location: std::path::PathBuf::from(&qualified),
            columns: shape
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
            layout: crate::store::TableLayout {
                partition_columns: shape.partition_columns,
                ..crate::store::TableLayout::default()
            },
            column_stats: BTreeMap::new(),
            collation: None,
            created_with_path: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        Ok(Some((Arc::new(table), format!("delta.`{}`", shape.path))))
    }
}

/// Whether the second part of `` delta.`<part>` `` names a table by path: delta-spark's
/// `DeltaTableUtils.isValidPath`, Hadoop's `Path.isAbsolute` (the path after an optional
/// `scheme:` and `//authority` starts with `/`). Anything else is a table name
/// (`INSERT-PATH.json` `refused`: `no_slash`, `relative_path` are `TABLE_OR_VIEW_NOT_FOUND`).
pub(super) fn is_delta_path(part: &str) -> bool {
    is_delta_path_on(part, cfg!(windows))
}

/// [`is_delta_path`] with the platform named. On Windows a drive path (`C:\Users\t`, `C:/Users/t`) is
/// absolute as Hadoop reads it there, where elsewhere `C:` would be a one-letter scheme.
fn is_delta_path_on(part: &str, windows: bool) -> bool {
    if windows && matches!(part.as_bytes(), [d, b':', b'\\' | b'/', ..] if d.is_ascii_alphabetic())
    {
        return true;
    }
    let rest = match part.split_once(':') {
        Some((scheme, rest))
            if scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) =>
        {
            rest
        }
        _ => part,
    };
    let path = match rest.strip_prefix("//") {
        Some(authority_and_path) => authority_and_path
            .find('/')
            .map_or("", |i| &authority_and_path[i..]),
        None => rest,
    };
    path.starts_with('/')
}

/// delta-spark's refusal of an `INSERT` by position whose query has another column count than
/// the Delta table `table` (named `shown`): too few is `DELTA_INSERT_COLUMN_ARITY_MISMATCH`, too
/// many `DELTA_METADATA_MISMATCH` (its schema-evolution check), for a table by path and a catalog
/// table alike (`INSERT-PATH.json` `arity`, `arity_too_many`, `catalog_arity*`), a static
/// partition's values counted as data columns (`static_partition_arity*`). A column list keeps
/// Spark's own arity errors (`arity_column_list`).
pub(super) fn delta_insert_arity(
    shown: &str,
    table_columns: usize,
    data_columns: usize,
) -> Option<KrishivError> {
    use std::cmp::Ordering;
    match data_columns.cmp(&table_columns) {
        Ordering::Equal => None,
        Ordering::Less => Some(
            krishiv_common::error::DeltaInsertColumnArityMismatch {
                table_name: shown.to_owned(),
                column_name: "not enough data columns".to_owned(),
                num_columns: table_columns.to_string(),
                insert_columns: data_columns.to_string(),
            }
            .into(),
        ),
        Ordering::Greater => Some(DeltaMetadataMismatch {}.into()),
    }
}

/// Whether `df`'s plan reads the Delta table at `path`.
async fn write_reads_target(df: &DataFrame, path: &str) -> bool {
    let Ok(a) = df.analysis().await else {
        return false;
    };
    crate::catalog::reads_files_at(a.analyzed.plan.root(), path)
}

pub(super) fn columns_differ(quoted: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "a Delta write to {quoted} whose columns differ from the table's (schema evolution \
             on write)"
        ),
    }
    .into()
}

/// The write options the Delta writer reads from its request (`maxRecordsPerFile` and the write's
/// idempotency key, matched
/// ignoring case as Spark's case-insensitive options are), forwarded as written.
pub(crate) fn writer_options<'a>(
    options: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> BTreeMap<String, String> {
    options
        .into_iter()
        .filter(|(k, _)| {
            k.eq_ignore_ascii_case("maxRecordsPerFile")
                || k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION)
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn plain_options(
    options: &BTreeMap<String, OptionValue>,
) -> Result<Vec<(String, String)>, KrishivError> {
    options
        .iter()
        .map(|(k, v)| {
            v.as_plain()
                .map(|t| (k.clone(), t.to_owned()))
                .ok_or_else(|| {
                    KrishivError::from(KrishivUnsupportedFeature {
                        feature: "secret options on a Delta write".to_owned(),
                    })
                })
        })
        .collect()
}

/// Makes the local directory a new table at `source` is created in (the kernel's create wants
/// the table root to exist), on the blocking pool; nothing for an object store.
pub(crate) async fn create_local_root(source: &ReadSource) -> Result<(), KrishivError> {
    let ReadSource::Files { paths, .. } = source else {
        return Ok(());
    };
    let locals: Vec<std::path::PathBuf> = paths
        .iter()
        .filter_map(|p| p.as_plain().filter(|t| t.starts_with("file:")))
        .map(krishiv_exec::files::native_path)
        .collect();
    if locals.is_empty() {
        return Ok(());
    }
    tokio::task::spawn_blocking(move || {
        for local in &locals {
            std::fs::create_dir_all(local)
                .map_err(|e| internal(format!("cannot create {}: {e}", local.display())))?;
        }
        Ok(())
    })
    .await
    .map_err(|e| internal(format!("creating a Delta table's directory: {e}")))?
}

/// The table's columns from a provider's schema.
fn delta_columns(
    table: &krishiv_connectors_delta::table::DeltaTable,
) -> Result<Vec<TableColumn>, KrishivError> {
    table
        .schema()
        .fields()
        .iter()
        .map(|f| {
            Ok(TableColumn::new(
                f.name().clone(),
                krishiv_types::DataType::from_arrow_field(f)?,
                f.is_nullable(),
            ))
        })
        .collect()
}

/// The Arrow schema of `columns` (the engine's forms).
fn arrow_schema(columns: &[TableColumn]) -> Result<arrow_schema::SchemaRef, KrishivError> {
    let fields: Vec<_> = columns
        .iter()
        .map(|c| c.data_type.to_arrow_field(&c.name, c.nullable))
        .collect();
    Ok(Arc::new(arrow_schema::Schema::new(fields)))
}

#[cfg(test)]
mod tests {
    use super::{is_delta_path, is_delta_path_on};

    #[test]
    fn a_delta_path_is_absolute_as_hadoop_reads_it() {
        for path in [
            "/p",
            "/p/",
            "file:/p",
            "file:///p",
            "s3://bucket/k",
            "abfss://c@a.host/k",
        ] {
            assert!(is_delta_path(path), "{path}");
        }
        for name in [
            "t",
            "a/b",
            "rel/dir",
            "file:rel/x",
            "s3://bucket",
            "1x:/p",
            ":/p",
        ] {
            assert!(!is_delta_path(name), "{name}");
        }
    }

    #[test]
    fn a_windows_drive_path_is_a_delta_path_only_on_windows() {
        for path in ["C:\\Users\\t\\d", "C:/Users/t/d", "d:\\x"] {
            assert!(is_delta_path_on(path, true), "{path}");
        }
        assert!(!is_delta_path_on("C:\\Users\\t", false));
        assert!(!is_delta_path_on("C:rel", true));
        assert!(!is_delta_path_on("ab:\\x", true));
    }
}
