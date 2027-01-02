// SPDX-License-Identifier: Apache-2.0
//! Copy-on-write `DELETE` and `UPDATE` on a table whose provider offers a row-level table
//! (design `P3-PR-DML-row-level.md` §3; `TableProvider::row_level`). Two queries over one pinned
//! snapshot of the target:
//!
//! 1. **Find**: `SELECT _krishiv_row_file, count(*) FROM <target> WHERE coalesce(c, false)
//!    GROUP BY 1` over [`RowLevelTable::scan`]: the touched files and the hit count.
//! 2. **Rewrite**: over [`RowLevelTable::scan_files`] of the touched files, the rows to keep
//!    (`DELETE`: `WHERE NOT coalesce(c, false)`) or every row with the new values where the
//!    condition holds (`UPDATE`: `CASE WHEN coalesce(c, false) THEN v ELSE col END`), written
//!    through a [`PhysNode::TableWrite`](krishiv_exec::physical::PhysNode::TableWrite) into the
//!    table's [`rewriter`](RowLevelTable::rewriter), which commits once.
//!
//! Both queries read the target as a hidden table whose provider is the one row-level table
//! (`SessionCatalog::put_hidden_provider`), through a frame over its resolved scan (no SQL text
//! names a hidden table), so they and the rewrite's commit see the snapshot the statement read.
//! The condition and the new values are the statement's SQL text, parsed as expressions over
//! the target under the statement's alias. The rewriter is called with no touched files too: whether an empty change
//! commits is the table's choice. The result is the table's [`output`](RowLevelTable::output)
//! for the hit count, else no rows.
//!
//! The statement runs in-process: a hidden provider table gets no splits
//! (`QueryCatalog`'s split planning), so a distributed stage would read it whole in every task.
//!
//! The table raises its own errors through [`RowLevelTable::error`] (a Delta table refuses a
//! condition with a subquery, `DELTA_UNSUPPORTED_SUBQUERY`, and wraps an error raised while the
//! rewrite writes its rows in `TASK_WRITE_FAILED`); the planner holds no table format's code.
//! The conflict check's read set is the table's (the Delta connector reads the condition's
//! partition conjuncts).
//!
//! `MERGE` is `merge.rs` (PR-37c), over the same hidden tables. Merge-on-read (PR-37d, `RowLevelTable::merge_on_read`): the
//! rewrite reads only the rows the condition holds for, with their row ids and
//! `__krishiv_row_write` (an `UPDATE` writes their new values, a `DELETE` none), and the
//! request carries `MERGE_ON_READ_OPTION`; a `MERGE` writes only the rows a clause fires for.
//! Not here yet: `SET c = DEFAULT`, the
//! CHAR/VARCHAR write checks of an `UPDATE`, and a condition that names the table by a
//! qualified name longer than its own (`db.t.c`: the target is read under its last name part or
//! the statement's alias).

use krishiv_common::error::ErrorClass;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::StreamExt;
use krishiv_common::error::{
    DuplicateAssignments, IncompatibleDataForTableCannotSafelyCast, KrishivError,
    KrishivUnsupportedFeature,
};
use krishiv_exec::physical::{PhysNode, TableWriteRequest};
use krishiv_exec::planner::{
    MERGE_ON_READ_OPTION, ROW_WRITE_COLUMN, ReadContext, ReadFiles, RowLevelCounts,
    RowLevelOperation, RowLevelProblem, RowLevelTable, RowLevelWrite, TableProvider,
    TableProviderResolver as _,
};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN, ScanPushdown};
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

use crate::dataframe::DataFrame;
use crate::session::{Session, internal};

/// The rewrite's option holding the rows the condition holds for (the find query's count): a
/// table's metrics and result rows read it (Delta's `numDeletedRows` / `numUpdatedRows`).
pub(crate) const AFFECTED_OPTION: &str = "__krishiv_row_level_affected";

/// The rewrite's option holding the statement's condition as written (absent: none), for the
/// table's commit record (Delta's `operationParameters.predicate`).
pub(crate) const CONDITION_OPTION: &str = "__krishiv_row_level_condition";

/// The rewrite's option holding the find query's milliseconds (Delta's `scanTimeMs`).
pub(crate) const SCAN_MS_OPTION: &str = "__krishiv_row_level_scan_ms";

/// The rewrite's option holding the name the statement reads the target under (its alias,
/// else the table's last name part): the qualifier the condition's column names may carry.
pub(crate) const ALIAS_OPTION: &str = "__krishiv_row_level_alias";

/// The session configuration delta-spark reads a commit's `userMetadata` from when the
/// statement has no `userMetadata` option (`DeltaSQLConf.DELTA_USER_METADATA`): every Delta
/// commit reads it, the data writes', `DELETE`'s, `UPDATE`'s, `MERGE`'s and an empty `CREATE`'s
/// (`DML-USER-METADATA.json`, `CATALOG-OPTIONS.json`). A table that is not Delta ignores the
/// option.
pub(crate) const USER_METADATA_CONF: &str = "spark.databricks.delta.commitInfo.userMetadata";

/// `options` with the session's [`USER_METADATA_CONF`] as `userMetadata` when they name none:
/// the option wins, as in delta-spark (`CATALOG-OPTIONS.json` `option_and_conf_user_metadata`).
/// `insertInto` reaches here with no `userMetadata` option even when the writer set one: it
/// reads no Delta write option, so its options were dropped before
/// (`insert_into.option_and_conf_user_metadata` records the conf's value).
///
/// `spark.sql.files.maxRecordsPerFile` is added as `maxRecordsPerFile` the same way: delta-spark
/// writes its files with Spark's `FileFormatWriter`, which falls back to it for every write,
/// `DELETE`, `UPDATE` and `MERGE` included (delta-spark 4.4.1 run).
pub(crate) fn with_conf_write_options(
    mut options: std::collections::BTreeMap<String, String>,
    conf: &krishiv_common::config::Config,
) -> std::collections::BTreeMap<String, String> {
    if !options
        .keys()
        .any(|k| k.eq_ignore_ascii_case("userMetadata"))
        && let Some(v) = crate::conf::get(conf, USER_METADATA_CONF)
    {
        options.insert("userMetadata".to_owned(), v);
    }
    if !options
        .keys()
        .any(|k| k.eq_ignore_ascii_case("maxRecordsPerFile"))
        && let Some(v) = crate::conf::get(conf, crate::conf::MAX_RECORDS_PER_FILE_CONF)
    {
        options.insert("maxRecordsPerFile".to_owned(), v.trim().to_owned());
    }
    options
}

/// `options` with the session's `spark.sql.iceberg.distribution-mode` as `distribution-mode`
/// when they name none: the write option wins over the conf, which wins over the table's
/// `write.distribution-mode`.
pub(crate) fn with_conf_distribution_mode(
    mut options: std::collections::BTreeMap<String, String>,
    conf: &krishiv_common::config::Config,
) -> std::collections::BTreeMap<String, String> {
    if !options
        .keys()
        .any(|k| k.eq_ignore_ascii_case("distribution-mode"))
        && let Some(v) = crate::conf::get(conf, "spark.sql.iceberg.distribution-mode")
    {
        options.insert("distribution-mode".to_owned(), v);
    }
    options
}

/// A column of the statement's `SET` list: the column and the value's SQL text (`None`:
/// `DEFAULT`).
#[derive(Debug, Clone)]
pub(crate) struct Assignment<V = String> {
    /// The column's name parts joined by `.` (one part for a top-level column, whose name may
    /// itself hold a `.` when it was quoted).
    pub(crate) column: String,
    /// The column's name parts: the column, then the fields down to the one assigned.
    pub(crate) parts: Vec<String>,
    /// The value is the `DEFAULT` the column declares, not one the statement spells.
    pub(crate) declared_default: bool,
    pub(crate) value: Option<V>,
}

impl<V> Assignment<V> {
    /// The key names a nested field (more than one name part).
    pub(crate) fn nested(&self) -> bool {
        self.parts.len() > 1
    }
}

/// The types of an assigned value and of the column or struct field it is stored in.
#[derive(Debug, Clone)]
pub(crate) struct ValueType {
    /// The table's column.
    pub(crate) column: String,
    /// The name of the column or, for a nested target, of the assigned field, as the table spells it.
    pub(crate) field: String,
    /// The value's type.
    pub(crate) from: DataType,
    /// The target's type.
    pub(crate) to: DataType,
}

/// Whether an assigned value of type `from` may be stored in `to`. With `run_time_casts`
/// ([`RowLevelCapabilities::run_time_store_casts`](krishiv_exec::planner::RowLevelCapabilities))
/// only a struct whose fields do not pair with the target's is refused here: the cast is by
/// position, so it would store a value under another field's name.
pub(crate) fn assignable(run_time_casts: bool, from: &DataType, to: &DataType) -> bool {
    fn fields_pair(from: &DataType, to: &DataType) -> bool {
        match (from, to) {
            (DataType::Struct(from), DataType::Struct(to)) => {
                from.fields().len() == to.fields().len()
                    && from.fields().iter().zip(to.fields()).all(|(f, t)| {
                        f.name().eq_ignore_ascii_case(t.name())
                            && fields_pair(f.data_type(), t.data_type())
                    })
            }
            (DataType::Array(from), DataType::Array(to)) => {
                fields_pair(from.element_type(), to.element_type())
            }
            (DataType::Map(from), DataType::Map(to)) => {
                fields_pair(from.key_type(), to.key_type())
                    && fields_pair(from.value_type(), to.value_type())
            }
            _ => true,
        }
    }
    // `can_store` pairs struct fields by position too, so it cannot overrule `fields_pair`.
    if run_time_casts {
        fields_pair(from, to)
    } else {
        super::can_store(from, to)
    }
}

/// The target as a provider: the one row-level table, read whole or restricted to `files`.
#[derive(Debug)]
pub(super) struct Target {
    pub(super) table: Arc<dyn RowLevelTable>,
    pub(super) op: RowLevelOperation,
    pub(super) files: Option<Vec<Vec<u8>>>,
}

impl TableProvider for Target {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        match &self.files {
            None => self.table.scan(),
            Some(files) => self.table.scan_files(files),
        }
    }

    fn identity(&self) -> Option<krishiv_exec::planner::TableIdentity> {
        self.table.identity()
    }

    fn row_level(&self, op: RowLevelOperation) -> Option<Arc<dyn RowLevelTable>> {
        (op == self.op).then(|| Arc::clone(&self.table))
    }
}

/// `name` as SQL text: a backquoted identifier.
pub(super) fn ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The first scan of `node`, depth first.
pub(super) fn first_scan(node: &PhysNode) -> Option<krishiv_plan::Scan> {
    match node {
        PhysNode::Scan(s) => Some(s.scan.clone()),
        _ => node.children().into_iter().find_map(first_scan),
    }
}

/// The target of a row-level statement.
pub(super) struct OpenedTarget {
    /// The analysis of a plain read of it.
    pub(super) probe: Arc<crate::dataframe::Analysis>,
    pub(super) scan: krishiv_plan::Scan,
    pub(super) table: Arc<dyn RowLevelTable>,
    provider: Arc<dyn TableProvider>,
    /// Holds automatic compaction of the table back while the statement runs.
    changing: Option<super::auto_compact::ChangeGuard>,
}

impl Session {
    /// Opens the target `quoted` of a statement `op`, held against automatic compaction until the
    /// result is dropped. `None` when its provider offers no row-level table for `op`.
    pub(super) async fn open_row_level(
        &self,
        op: RowLevelOperation,
        quoted: &str,
    ) -> Result<Option<OpenedTarget>, KrishivError> {
        let seen = self.state.runtime.auto_compact.commits();
        let Some(mut target) = self.probe_row_level(op, quoted).await? else {
            return Ok(None);
        };
        if let Some((changing, stale)) = self.changing_guard(&*target.provider, seen).await {
            // A compaction committed since: on the older snapshot the statement would conflict.
            if stale {
                let Some(again) = self.probe_row_level(op, quoted).await? else {
                    return Ok(None);
                };
                target = again;
            }
            target.changing = Some(changing);
        }
        note_target_read(&*target.provider);
        Ok(Some(target))
    }

    async fn probe_row_level(
        &self,
        op: RowLevelOperation,
        quoted: &str,
    ) -> Result<Option<OpenedTarget>, KrishivError> {
        // The target is opened as a write target, so its files are written with a write key.
        let plain = self.for_rewrite();
        // A table that cannot be planned keeps the statement's old refusal (a v1 table's error
        // class does not change): only a table offering a row-level table runs it.
        let Ok(probe) = plain
            .analyze_variable_query(&format!("SELECT * FROM {quoted}"))
            .await
        else {
            return Ok(None);
        };
        let planned = if op == RowLevelOperation::Merge {
            plain.physical(&probe.analyzed, &probe.env).await
        } else {
            plain.physical_probe(&probe.analyzed, &probe.env).await
        };
        match planned {
            Ok(_) => {}
            // A catalog that refuses the write is the statement's error, not a missing ability.
            Err(e) if e.error_class() == ErrorClass::KrishivCatalogFailure => return Err(e),
            Err(_) => return Ok(None),
        }
        // The logical scan: a physical plan may read one table in parts, which take no writes.
        let Some(scan) = logical_scan(probe.analyzed.plan.root()) else {
            return Ok(None);
        };
        let Ok(provider) = probe.env.catalog.provider(&scan) else {
            return Ok(None);
        };
        let Some(table) = provider.row_level(op) else {
            return Ok(None);
        };
        Ok(Some(OpenedTarget {
            probe,
            scan,
            table,
            provider,
            changing: None,
        }))
    }

    /// Runs `op` on the table `quoted` if its provider offers a row-level table for it; `None`
    /// leaves the statement to the caller's refusal. `alias` is the statement's alias, else the
    /// table's own last name part; `condition` and the assignments are SQL text of the statement.
    pub(crate) async fn run_row_level(
        &self,
        op: RowLevelOperation,
        quoted: &str,
        alias: &str,
        condition: Option<&str>,
        assignments: &[Assignment],
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some(target) = self.open_row_level(op, quoted).await? else {
            return Ok(None);
        };
        let OpenedTarget {
            probe, scan, table, ..
        } = &target;
        // A table whose commit records the key takes it; any other refuses it here, before any scan or
        // path split (E34).
        let caps = table.capabilities();
        // The validated key travels with the statement: the rewrite's own config snapshot is never read
        // for it, so a `conf().set` between the two cannot commit under another key.
        let mut key_options = std::collections::BTreeMap::new();
        if caps.idempotent_commit {
            // An empty key is refused here, before the find scan.
            apply_idempotency_key(&probe.env.config, &mut key_options)?;
        } else {
            refuse_idempotency_key(&probe.env.config)?;
        }
        // The texts are read again under the statement's parser options (as MERGE does), so a
        // double-quoted name under `spark.sql.ansi.doubleQuotedIdentifiers` stays a column.
        let parser = &probe.env.parser;
        // A Delta table's root as delta-spark's errors name it (`file:/..`), for a table by path
        // and for a catalog table over a Delta location alike (its scan keeps the table's name).
        #[cfg(feature = "delta")]
        let delta_root = probe.env.catalog.delta_root(&scan).transpose()?;
        let columns: Vec<TableColumn> = probe
            .analyzed
            .output
            .iter()
            .zip(&probe.analyzed.output_declared)
            .map(|(c, declared)| TableColumn {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                char_varchar: declared.clone(),
            })
            .collect();
        let mut seen: Vec<String> = Vec::new();
        let mut duplicates: Vec<String> = Vec::new();
        for a in assignments {
            let key = a.column.to_lowercase();
            if seen.contains(&key) {
                if !duplicates.contains(&key) {
                    duplicates.push(key);
                }
            } else {
                seen.push(key);
            }
        }
        if !duplicates.is_empty() {
            let names: Vec<String> = assignments
                .iter()
                .filter(|a| duplicates.contains(&a.column.to_lowercase()))
                .map(|a| ident(&a.column))
                .fold(Vec::new(), |mut acc, n| {
                    if !acc.iter().any(|m: &String| m.eq_ignore_ascii_case(&n)) {
                        acc.push(n);
                    }
                    acc
                });
            return Err(DuplicateAssignments {
                name_list: names.join(", "),
            }
            .into());
        }
        for a in assignments {
            if a.value.is_none() {
                return Err(KrishivUnsupportedFeature {
                    feature: format!("{} with SET {} = DEFAULT", op.name(), a.column),
                }
                .into());
            }
        }
        let mut with_row_id = columns.clone();
        with_row_id.push(TableColumn {
            name: ROW_FILE_COLUMN.to_owned(),
            data_type: DataType::Binary,
            nullable: false,
            char_varchar: None,
        });
        with_row_id.push(TableColumn {
            name: ROW_POSITION_COLUMN.to_owned(),
            data_type: DataType::Long,
            nullable: false,
            char_varchar: None,
        });
        // A table may refuse a subquery in the condition (delta-spark does, after resolution:
        // `PreprocessTableDelete.scala:35-45`, `PreprocessTableUpdate.scala:44`).
        let subquery = match condition {
            Some(c) => has_subquery(&crate::functions::expr_with(c, parser)?.expr),
            None => false,
        };
        if let Some(c) = condition
            && subquery
            && let Some(e) = table.error(
                op,
                &RowLevelProblem::Subquery {
                    what: "condition",
                    condition: c,
                },
            )
        {
            return Err(e);
        }
        let hit =
            condition.map_or_else(|| "true".to_owned(), |c| format!("coalesce(({c}), false)"));
        let (value_types, conflict) = self
            .check_assignments(
                quoted,
                alias,
                condition,
                &hit,
                &columns,
                &with_row_id,
                table,
                op,
                assignments,
            )
            .await?;
        if let Some(keys) = nested::conflict(assignments) {
            return Err(table
                .error(op, &RowLevelProblem::DuplicateAssignment { columns: &keys })
                .unwrap_or_else(|| {
                    DuplicateAssignments {
                        name_list: keys.join(", "),
                    }
                    .into()
                }));
        }
        let by_column = nested::by_column(alias, &columns, assignments);
        let assignments = by_column.as_slice();

        // A `DELETE` the table can commit from metadata alone removes whole files without reading
        // a row (Spark's `OptimizeMetadataOnlyDeleteFromTable`, before the rewrite is planned).
        // Never with a subquery in the condition: analysis turns it into a join, after which no
        // `Filter` of the plan is the whole condition.
        if op == RowLevelOperation::Delete
            && table.supports_delete_where()
            && !subquery
            && let Some(done) = self
                .delete_where(table, quoted, alias, condition, &key_options)
                .await?
        {
            return Ok(Some(done));
        }
        if table.capabilities().merge_on_read {
            return self
                .run_merge_on_read(
                    table,
                    op,
                    quoted,
                    alias,
                    &hit,
                    &columns,
                    &with_row_id,
                    assignments,
                    parser,
                    &key_options,
                    conflict,
                    &scan.source,
                )
                .await;
        }

        // 1. The touched files and the hit count, over the whole snapshot.
        let (whole, whole_entry) = self.state.catalog.put_hidden_provider(
            with_row_id.clone(),
            Arc::new(Target {
                table: Arc::clone(table),
                op,
                files: None,
            }),
        );
        let found = self
            .hidden_frame(&whole, whole_entry, &with_row_id)
            .internal()
            .alias(alias)
            .filter(crate::functions::expr_with(&hit, parser)?)
            .group_by([crate::functions::col(ROW_FILE_COLUMN)])
            .agg([crate::functions::expr_with("count(*)", parser)?]);
        let find_started = std::time::Instant::now();
        let batches = found.collect().await?;
        let scan_ms = find_started.elapsed().as_millis();
        let (touched, affected) = touched_files(&batches)?;

        // 2. The rewrite of the touched files, into the table's rewriter.
        let (part, part_entry) = self.state.catalog.put_hidden_provider(
            with_row_id.clone(),
            Arc::new(Target {
                table: Arc::clone(table),
                op,
                files: Some(touched.clone()),
            }),
        );
        let column_of =
            |name: &str| crate::functions::expr(&format!("{}.{}", ident(alias), ident(name)));
        // Merge-on-read (the table records changed rows as deletes, `RowLevelTable::
        // merge_on_read`): the rewrite reads only the rows the condition holds for, each with
        // its row id; an `UPDATE` writes their new values, a `DELETE` nothing.
        let parsed = match condition {
            Some(c) => Some(crate::functions::expr_with(c, parser)?.expr),
            None => None,
        };
        let merge_on_read = table.merge_on_read(parsed.as_ref(), Some(alias));
        if merge_on_read {
            let mut select = Vec::with_capacity(columns.len() + 3);
            for c in &columns {
                let value = match (
                    op,
                    assignments
                        .iter()
                        .find(|a| a.column.eq_ignore_ascii_case(&c.name)),
                ) {
                    (RowLevelOperation::Delete, _) => {
                        crate::Column::new(krishiv_plan::Expr::literal(
                            krishiv_plan::Literal::Null(Some(c.data_type.clone())),
                        ))
                    }
                    (_, Some(a)) => {
                        crate::functions::expr_with(a.value.as_deref().unwrap_or("NULL"), parser)?
                            .cast_ansi(c.data_type.clone())
                    }
                    (_, None) => column_of(&c.name)?,
                };
                select.push(value.alias(&c.name));
            }
            select.push(column_of(ROW_FILE_COLUMN)?.alias(ROW_FILE_COLUMN));
            select.push(column_of(ROW_POSITION_COLUMN)?.alias(ROW_POSITION_COLUMN));
            select.push(
                crate::functions::lit(op != RowLevelOperation::Delete).alias(ROW_WRITE_COLUMN),
            );
            let rewrite = self
                .hidden_frame(&part, part_entry, &with_row_id)
                .alias(alias)
                .filter(crate::functions::expr_with(&hit, parser)?)
                .select(select);
            return self
                .finish_row_level(RowLevelRun {
                    op,
                    quoted,
                    alias,
                    condition,
                    conflict,
                    rewrite,
                    touched,
                    affected,
                    scan_ms,
                    merge_on_read: true,
                    table,
                    columns: &columns,
                    value_types: &value_types,
                    source: &scan.source,
                    #[cfg(feature = "delta")]
                    delta_root: delta_root.as_deref(),
                    parser,
                    key_options: &key_options,
                })
                .await;
        }
        let mut select = Vec::with_capacity(columns.len());
        for c in &columns {
            let value = match assignments
                .iter()
                .find(|a| a.column.eq_ignore_ascii_case(&c.name))
            {
                // Lazy, as `CASE`: the new value is computed for hit rows only, and stored as
                // Spark's ANSI store assignment stores it whatever `spark.sql.ansi.enabled` says.
                Some(a) => crate::functions::call_function(
                    "if",
                    [
                        crate::functions::expr_with(&hit, parser)?,
                        crate::functions::expr_with(a.value.as_deref().unwrap_or("NULL"), parser)?
                            .cast_ansi(c.data_type.clone()),
                        column_of(&c.name)?,
                    ],
                ),
                None => column_of(&c.name)?,
            };
            select.push(value.alias(&c.name));
        }
        let mut rewrite = self
            .hidden_frame(&part, part_entry, &with_row_id)
            .alias(alias);
        if op == RowLevelOperation::Delete {
            rewrite = rewrite.filter(crate::functions::expr_with(&format!("NOT {hit}"), parser)?);
        }
        let rewrite = rewrite.select(select);
        self.finish_row_level(RowLevelRun {
            op,
            quoted,
            alias,
            condition,
            conflict,
            rewrite,
            touched,
            affected,
            scan_ms,
            merge_on_read: false,
            table,
            columns: &columns,
            value_types: &value_types,
            source: &scan.source,
            #[cfg(feature = "delta")]
            delta_root: delta_root.as_deref(),
            parser,
            key_options: &key_options,
        })
        .await
    }

    /// Runs `run`'s rewrite into the table's rewriter and gives the statement's result.
    async fn finish_row_level(
        &self,
        run: RowLevelRun<'_>,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let RowLevelRun {
            op,
            quoted,
            alias,
            condition,
            conflict,
            rewrite,
            touched,
            affected,
            scan_ms,
            merge_on_read,
            table,
            columns,
            value_types,
            source,
            #[cfg(feature = "delta")]
            delta_root,
            parser,
            key_options,
        } = run;
        let analysis = rewrite.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let target = logical_scan(analysis.analyzed.plan.root())
            .ok_or_else(|| internal("a row-level rewrite that reads no table".to_owned()))?;
        // The rewrite's own read is the hidden provider: a scan of the target in it is a subquery's
        // (or a view's) read of the table. A Delta target is compared by its resolved root, so
        // `/t`, `/t/`, `file:/t` and the catalog table over that location are one table.
        #[cfg(feature = "delta")]
        let rereads_target = match delta_root {
            Some(root) => crate::catalog::reads_delta_root(
                analysis.analyzed.plan.root(),
                root,
                &analysis.env.catalog,
            ),
            None => crate::catalog::reads_source(analysis.analyzed.plan.root(), source),
        };
        #[cfg(not(feature = "delta"))]
        let rereads_target = crate::catalog::reads_source(analysis.analyzed.plan.root(), source);
        let read_filter = read_filter(condition, rereads_target, parser)?;
        let mut request = RowLevelWrite::new(
            op,
            quoted,
            Arc::clone(physical.schema()),
            touched,
            read_filter.clone(),
        )
        // Every scan of the target reads at most what the condition selects (a re-read of it
        // widened the filter to the whole table above); the files are not listed yet.
        .with_read(Some(ReadContext::new(read_filter, ReadFiles::Unknown)));
        request = conflict.on(request, rereads_target);
        #[cfg(test)]
        tests::READ_FILTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((
                quoted.to_string(),
                request.read_filter.is_some(),
                request.conflict_filter.is_some(),
            ));
        request.write_id = Some(crate::session::job_uuid());
        request
            .options
            .insert(AFFECTED_OPTION.to_owned(), affected.to_string());
        request
            .options
            .insert(SCAN_MS_OPTION.to_owned(), scan_ms.to_string());
        request
            .options
            .insert(ALIAS_OPTION.to_owned(), alias.to_owned());
        if merge_on_read {
            request
                .options
                .insert(MERGE_ON_READ_OPTION.to_owned(), "true".to_owned());
        }
        if let Some(c) = condition {
            request
                .options
                .insert(CONDITION_OPTION.to_owned(), c.to_owned());
        }
        request
            .options
            .extend(key_options.iter().map(|(k, v)| (k.clone(), v.clone())));
        request.options =
            with_conf_write_options(std::mem::take(&mut request.options), &analysis.env.config);
        let plan =
            physical.map(|p| p.into_table_write(target, TableWriteRequest::RowLevel(request)));
        let written = async {
            let mut stream = self.run_internal(&plan, &analysis.env).await?;
            while let Some(batch) = stream.next().await {
                batch?;
            }
            Ok::<(), KrishivError>(())
        }
        .await;
        if let Err(e) = written {
            return Err(write_failed(table, op, e, columns, value_types));
        }
        self.refresh_files();

        // 3. The statement's result.
        match table.output(&RowLevelCounts::affected(affected)) {
            Some(batch) => self
                .script_result(batch.schema(), vec![batch])
                .await
                .map(Some),
            None => self.empty_frame().await.map(Some),
        }
    }
}

impl Session {
    /// A metadata-only `DELETE` (design `0.4-commit-protocol` §3, Spark's `SupportsDeleteV2`):
    /// when the condition (none: every row) translates exactly and the table takes it whole at
    /// its pinned snapshot ([`RowLevelTable::can_delete_where`]), one query with no input rows
    /// ends in the table's [`delete_where`](RowLevelTable::delete_where) sink, which commits an
    /// Iceberg `delete` with no validation. `None` leaves the statement to the rewrite.
    async fn delete_where(
        &self,
        table: &Arc<dyn RowLevelTable>,
        quoted: &str,
        alias: &str,
        condition: Option<&str>,
        key_options: &std::collections::BTreeMap<String, String>,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let mut sql = format!("SELECT * FROM {quoted} AS {}", ident(alias));
        if let Some(c) = condition {
            sql.push_str(&format!(" WHERE {c}"));
        }
        // No row is read: the query only binds the condition and loads the target.
        sql.push_str(" LIMIT 0");
        // The commit goes through this load: open the table as a write target.
        let analysis = self.for_rewrite().analyze_variable_query(&sql).await?;
        let root = analysis.analyzed.plan.root();
        let Some(target) = logical_scan(root) else {
            return Ok(None);
        };
        let predicate = match condition {
            None => None,
            Some(_) => match target_filter(root) {
                Some(p) if !has_subquery(&p) => Some(p),
                _ => return Ok(None),
            },
        };
        let mut request = RowLevelWrite::new(
            RowLevelOperation::Delete,
            quoted,
            Arc::new(arrow_schema::Schema::empty()),
            Vec::new(),
            predicate,
        );
        let Some(filter) = request.delete_where_filter() else {
            return Ok(None);
        };
        if !table.can_delete_where(&filter)? {
            return Ok(None);
        }
        // Planned only now: the answer above needs the bound predicate alone.
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        request.input_schema = Arc::clone(physical.schema());
        request.write_id = Some(crate::session::job_uuid());
        request.options.insert(
            krishiv_exec::planner::DELETE_WHERE_OPTION.to_owned(),
            "true".to_owned(),
        );
        if let Some(c) = condition {
            request
                .options
                .insert(CONDITION_OPTION.to_owned(), c.to_owned());
        }
        request
            .options
            .extend(key_options.iter().map(|(k, v)| (k.clone(), v.clone())));
        request.options =
            with_conf_write_options(std::mem::take(&mut request.options), &analysis.env.config);
        let plan =
            physical.map(|p| p.into_table_write(target, TableWriteRequest::RowLevel(request)));
        let mut stream = self.run(&plan, &analysis.env).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        self.refresh_files();
        self.empty_frame().await.map(Some)
    }
}

/// Notes the version of the target a row-level statement reads, for the statement's query events.
pub(super) fn note_target_read(target: &dyn TableProvider) {
    if let Some(statement) = crate::session::command_uses() {
        statement.note_target_read(target.identity());
    }
}

/// The first table scan of the logical plan `plan`, depth first.
pub(super) fn logical_scan(plan: &krishiv_plan::LogicalPlan) -> Option<krishiv_plan::Scan> {
    if let krishiv_plan::PlanNode::Scan(s) = &plan.node {
        return Some(s.clone());
    }
    let mut found = None;
    plan.for_each_child(&mut |c| {
        if found.is_none() {
            found = logical_scan(c);
        }
    });
    found
}

/// The predicate of the `Filter` directly over the target's scan, under the projection and limit
/// of the binding query. `None` for any other plan (a join, a second filter): a predicate found
/// elsewhere is not the statement's condition, and a metadata-only `DELETE` by it removes rows
/// the statement keeps.
pub(super) fn target_filter(plan: &krishiv_plan::LogicalPlan) -> Option<Arc<krishiv_plan::Expr>> {
    use krishiv_plan::PlanNode;
    fn is_target(plan: &krishiv_plan::LogicalPlan) -> bool {
        match &plan.node {
            PlanNode::Scan(_) => true,
            PlanNode::SubqueryAlias { input, .. } => is_target(input),
            _ => false,
        }
    }
    match &plan.node {
        PlanNode::Filter {
            input, predicate, ..
        } => is_target(input).then(|| Arc::clone(predicate)),
        PlanNode::Limit { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::SubqueryAlias { input, .. } => target_filter(input),
        _ => None,
    }
}

/// A row-level statement's condition as its table's conflict check takes it
/// ([`RowLevelWrite::conflict_filter`]); the default is a statement that may read any row.
#[derive(Default)]
pub(super) struct ConflictFilter {
    filter: Option<Arc<krishiv_plan::Expr>>,
    /// The target's columns, matched by id, under the table's own names.
    columns: Vec<krishiv_plan::BoundColumn>,
}

impl ConflictFilter {
    /// The last expression of the analysed projection `plan`, over the target's `columns` as the
    /// first scan below it reads them. The conjuncts that hold a subquery are left out (it reads
    /// another table, and a plan carries no subquery expression): the filter still keeps every
    /// row the condition holds for.
    pub(super) fn of(plan: &krishiv_plan::LogicalPlan, columns: &[TableColumn]) -> Self {
        let krishiv_plan::PlanNode::Project { exprs, .. } = &plan.node else {
            return Self::default();
        };
        let Some(scan) = logical_scan(plan) else {
            return Self::default();
        };
        let Some(filter) = exprs.last().and_then(|e| without_subqueries(unaliased(e))) else {
            return Self::default();
        };
        Self {
            filter: Some(filter),
            columns: scan
                .output
                .into_iter()
                .filter(|o| columns.iter().any(|c| c.name == o.name))
                .collect(),
        }
    }

    /// `request` with this filter, or with none when the statement reads its target again
    /// (`read_filter`) or may read any row of it.
    pub(super) fn on(self, request: RowLevelWrite, reads_all: bool) -> RowLevelWrite {
        request.with_conflict_filter(self.filter.filter(|_| !reads_all), self.columns)
    }
}

/// `e` without the names given to it.
fn unaliased(e: &Arc<krishiv_plan::Expr>) -> &Arc<krishiv_plan::Expr> {
    match &e.node {
        krishiv_plan::ExprNode::Resolved(krishiv_plan::ResolvedExpr::Alias { expr, .. }) => {
            unaliased(expr)
        }
        _ => e,
    }
}

/// The resolved condition `e` without its conjuncts that hold a subquery; `None`: all of them do.
fn without_subqueries(e: &Arc<krishiv_plan::Expr>) -> Option<Arc<krishiv_plan::Expr>> {
    use krishiv_plan::{Builtin, ExprNode, FunctionId, ResolvedExpr};
    if !has_subquery(e) {
        return Some(Arc::clone(e));
    }
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
        return None;
    };
    if f.id != FunctionId::Builtin(Builtin::And) {
        return None;
    }
    let mut kept: Vec<_> = f.args.iter().filter_map(without_subqueries).collect();
    if kept.len() < 2 {
        return kept.pop();
    }
    let mut and = f.clone();
    and.args = kept;
    Some(Arc::new(krishiv_plan::Expr::new(ExprNode::Resolved(
        ResolvedExpr::Function(and),
    ))))
}

/// The rewrite of a `DELETE` or `UPDATE` and what its request and result need.
struct RowLevelRun<'a> {
    op: RowLevelOperation,
    quoted: &'a str,
    alias: &'a str,
    condition: Option<&'a str>,
    /// The condition as the conflict check takes it.
    conflict: ConflictFilter,
    rewrite: DataFrame,
    touched: Vec<Vec<u8>>,
    affected: u64,
    scan_ms: u128,
    merge_on_read: bool,
    table: &'a Arc<dyn RowLevelTable>,
    columns: &'a [TableColumn],
    value_types: &'a [ValueType],
    /// The statement's target as its scan reads it (a re-read of it widens the read set).
    source: &'a krishiv_plan::ReadSource,
    /// A Delta target's resolved root, which a re-read is compared by.
    #[cfg(feature = "delta")]
    delta_root: Option<&'a str>,
    parser: &'a krishiv_sql::ParserOptions,
    key_options: &'a std::collections::BTreeMap<String, String>,
}

impl Session {
    /// A merge-on-read `DELETE` or `UPDATE`: one query over the snapshot, the rows the condition
    /// hits as `(_krishiv_row_file, _krishiv_row_index)` (`UPDATE`: after the new row, whose
    /// columns are the table's), into the table's rewriter, which records the deletes and writes
    /// the new rows in one commit. No file is read twice and none is rewritten. The result is the
    /// table's [`output`](RowLevelTable::output); a table that reports counts gets the hit rows counted by
    /// a query over the same snapshot (Spark's Iceberg tables return no rows, and pay nothing).
    #[expect(clippy::too_many_arguments, reason = "the statement's parts")]
    async fn run_merge_on_read(
        &self,
        table: &Arc<dyn RowLevelTable>,
        op: RowLevelOperation,
        quoted: &str,
        alias: &str,
        hit: &str,
        columns: &[TableColumn],
        with_row_id: &[TableColumn],
        assignments: &[Assignment],
        parser: &krishiv_sql::ParserOptions,
        key_options: &std::collections::BTreeMap<String, String>,
        conflict: ConflictFilter,
        source: &krishiv_plan::ReadSource,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let (whole, whole_entry) = self.state.catalog.put_hidden_provider(
            with_row_id.to_vec(),
            Arc::new(Target {
                table: Arc::clone(table),
                op,
                files: None,
            }),
        );
        let column_of =
            |name: &str| crate::functions::expr(&format!("{}.{}", ident(alias), ident(name)));
        let mut select = Vec::new();
        if op == RowLevelOperation::Update {
            for c in columns {
                let value = match assignments
                    .iter()
                    .find(|a| a.column.eq_ignore_ascii_case(&c.name))
                {
                    Some(a) => {
                        crate::functions::expr_with(a.value.as_deref().unwrap_or("NULL"), parser)?
                            .cast_ansi(c.data_type.clone())
                    }
                    None => column_of(&c.name)?,
                };
                select.push(value.alias(&c.name));
            }
        }
        select.push(column_of(ROW_FILE_COLUMN)?.alias(ROW_FILE_COLUMN));
        select.push(column_of(ROW_POSITION_COLUMN)?.alias(ROW_POSITION_COLUMN));
        // The hit count only matters to a table whose `output` reports counts (Iceberg's returns
        // no rows, as Spark's does), so only that table pays for the extra read; it reads the same
        // pinned snapshot as the write.
        let affected = if table.output(&RowLevelCounts::affected(0)).is_some() {
            let counted = self
                .hidden_frame(&whole, Arc::clone(&whole_entry), with_row_id)
                .alias(alias)
                .filter(crate::functions::expr_with(hit, parser)?)
                .agg([crate::functions::expr("count(*)")?]);
            let batches = counted.collect().await?;
            hit_count(&batches)?
        } else {
            0
        };
        let frame = self
            .hidden_frame(&whole, whole_entry, with_row_id)
            .alias(alias)
            .filter(crate::functions::expr_with(hit, parser)?)
            .select(select);
        let analysis = frame.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let target = logical_scan(analysis.analyzed.plan.root())
            .ok_or_else(|| internal("a row-level change that reads no table".to_owned()))?;
        let mut request =
            RowLevelWrite::new(op, quoted, Arc::clone(physical.schema()), Vec::new(), None)
                .with_read(Some(ReadContext::new(None, ReadFiles::Unknown)));
        // The query's own read is the hidden provider: a scan of the target in it is a subquery's.
        request = conflict.on(
            request,
            crate::catalog::reads_source(analysis.analyzed.plan.root(), source),
        );
        request.write_id = Some(crate::session::job_uuid());
        request
            .options
            .extend(key_options.iter().map(|(k, v)| (k.clone(), v.clone())));
        let plan =
            physical.map(|p| p.into_table_write(target, TableWriteRequest::RowLevel(request)));
        let mut stream = self.run_internal(&plan, &analysis.env).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        drop(stream);
        self.refresh_files();
        match table.output(&RowLevelCounts::affected(affected)) {
            Some(batch) => self
                .script_result(batch.schema(), vec![batch])
                .await
                .map(Some),
            None => self.empty_frame().await.map(Some),
        }
    }
}

impl Session {
    /// The checks of the statement's condition and new values before anything runs: the
    /// condition is deterministic (the find and the rewrite each evaluate it), every assigned
    /// name resolves, and each new value's type may be stored in its column or field (Spark's
    /// ANSI store assignment, as an `INSERT` checks it:
    /// `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`; a table with
    /// `RowLevelCapabilities::run_time_store_casts` leaves this to the cast, see
    /// [`assignable`]). Returns the assigned columns or fields with their new values' types,
    /// and the condition as the table's conflict check takes it.
    #[expect(
        clippy::too_many_arguments,
        reason = "the statement's parts, each read once"
    )]
    async fn check_assignments(
        &self,
        quoted: &str,
        alias: &str,
        condition: Option<&str>,
        hit: &str,
        columns: &[TableColumn],
        with_row_id: &[TableColumn],
        table: &Arc<dyn RowLevelTable>,
        op: RowLevelOperation,
        assignments: &[Assignment],
    ) -> Result<(Vec<ValueType>, ConflictFilter), KrishivError> {
        let (name, entry) = self.state.catalog.put_hidden_provider(
            with_row_id.to_vec(),
            Arc::new(Target {
                table: Arc::clone(table),
                op,
                files: Some(Vec::new()),
            }),
        );
        let mut texts: Vec<String> = assignments
            .iter()
            .map(|a| a.value.clone().unwrap_or_else(|| "NULL".to_owned()))
            .collect();
        // A name the table lacks is the analyzer's error.
        texts.extend(
            assignments
                .iter()
                .filter(|a| nested::target_type(columns, &a.parts).is_none())
                .map(|a| nested::reference(alias, &a.parts)),
        );
        texts.push(hit.to_owned());
        // The condition itself too: the conflict check's filter, resolved against the target.
        texts.extend(condition.map(|c| format!("({c})")));
        let probe = self
            .hidden_frame(&name, entry, with_row_id)
            .alias(alias)
            .select_expr(&texts)?;
        let analysis = probe.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        let deterministic = match &analysis.analyzed.plan.root().node {
            krishiv_plan::PlanNode::Project { exprs, .. } => exprs
                .iter()
                .skip(assignments.len())
                .all(|e| krishiv_plan::is_deterministic(e)),
            _ => true,
        };
        if !deterministic {
            return Err(KrishivUnsupportedFeature {
                feature: format!("{} with a non-deterministic condition", op.name()),
            }
            .into());
        }
        let mut value_types = Vec::with_capacity(assignments.len());
        for (a, out) in assignments.iter().zip(&analysis.analyzed.output) {
            let Some(column) = columns.iter().find(|c| {
                a.parts
                    .first()
                    .is_some_and(|p| c.name.eq_ignore_ascii_case(p))
            }) else {
                continue;
            };
            let Some((field, target)) = nested::target(columns, &a.parts) else {
                return Err(KrishivUnsupportedFeature {
                    feature: format!("{} of the nested field {}", op.name(), a.column),
                }
                .into());
            };
            value_types.push(ValueType {
                column: column.name.clone(),
                field: field.to_owned(),
                from: out.data_type.clone(),
                to: target.clone(),
            });
            let run_time_casts = table.capabilities().run_time_store_casts;
            if !assignable(run_time_casts, &out.data_type, target) {
                return Err(IncompatibleDataForTableCannotSafelyCast {
                    table_name: quoted.to_owned(),
                    col_name: a
                        .parts
                        .iter()
                        .map(|p| ident(p))
                        .collect::<Vec<_>>()
                        .join("."),
                    src_type: format!("\"{}\"", out.data_type.catalog_string().to_uppercase()),
                    target_type: format!("\"{}\"", target.catalog_string().to_uppercase()),
                }
                .into());
            }
        }
        let conflict = if condition.is_some() {
            ConflictFilter::of(analysis.analyzed.plan.root(), columns)
        } else {
            ConflictFilter::default()
        };
        Ok((value_types, conflict))
    }

    /// A frame reading the hidden table `name` (`columns`), which owns `entry`: a resolved
    /// scan, as a script result's frame reads its table, since no SQL text names it.
    pub(super) fn hidden_frame(
        &self,
        name: &str,
        entry: Arc<crate::catalog::TempTable>,
        columns: &[TableColumn],
    ) -> DataFrame {
        let output = columns
            .iter()
            .zip(0_u64..)
            .map(|(c, i)| krishiv_plan::BoundColumn {
                id: krishiv_plan::AttrId(i),
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
            })
            .collect();
        let plan =
            krishiv_plan::LogicalPlan::new(krishiv_plan::PlanNode::Scan(krishiv_plan::Scan {
                variant_requests: Vec::new(),
                source: krishiv_plan::ReadSource::Table {
                    time_travel: None,
                    name: vec![name.to_owned()],
                    options: std::collections::BTreeMap::new(),
                },
                output,
                version: None,
            }));
        let mut df = DataFrame::new(self.clone(), Arc::new(plan));
        df.keep.push(entry);
        df
    }
}

/// `fut`, after which (on completion, failure or drop: a cancelled statement too) the hidden
/// tables nothing holds any more go from `catalog`: a row-level statement's target scans and
/// its source copy (a spill file) do not wait for the catalog's next change. The future is
/// dropped before the sweep, so the entries it held are free by then.
pub(super) struct Swept<F> {
    fut: Option<std::pin::Pin<Box<F>>>,
    catalog: Arc<crate::catalog::SessionCatalog>,
}

impl<F: Future> Swept<F> {
    pub(super) fn new(catalog: Arc<crate::catalog::SessionCatalog>, fut: F) -> Self {
        Self {
            fut: Some(Box::pin(fut)),
            catalog,
        }
    }
}

impl<F: Future> Future for Swept<F> {
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        let Some(fut) = this.fut.as_mut() else {
            return std::task::Poll::Pending;
        };
        let out = fut.as_mut().poll(cx);
        if out.is_ready() {
            this.fut = None;
            this.catalog.sweep_hidden();
        }
        out
    }
}

impl<F> Drop for Swept<F> {
    fn drop(&mut self) {
        if self.fut.take().is_some() {
            self.catalog.sweep_hidden();
        }
    }
}

/// What the statement read, for the table's conflict check: the condition (the parsed,
/// unresolved expression: column names as written), or `None` for every row. A statement whose
/// subquery (in an assignment, or through a view) reads the target table again reads every row:
/// delta-spark records that scan's own predicates in the transaction's read set, and the whole
/// table is a superset of them, so no conflict is missed (an over-approximation: delta-spark
/// conflicts only on the subquery's predicates). A subquery over another table records nothing on
/// the target, so the condition stays (#909 review, finding 2).
fn read_filter(
    condition: Option<&str>,
    rereads_target: bool,
    parser: &krishiv_sql::ParserOptions,
) -> Result<Option<Arc<krishiv_plan::Expr>>, KrishivError> {
    if rereads_target {
        return Ok(None);
    }
    condition
        .map(|c| Ok(Arc::new(crate::functions::expr_with(c, parser)?.expr)))
        .transpose()
}

/// Whether `e` holds a subquery anywhere.
pub(super) fn has_subquery(e: &krishiv_plan::Expr) -> bool {
    let mut stack: Vec<&krishiv_plan::Expr> = vec![e];
    while let Some(x) = stack.pop() {
        if matches!(x.node, krishiv_plan::ExprNode::Subquery { .. }) {
            return true;
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
    false
}

/// An error raised while a row-level rewrite writes its rows, as the table raises it
/// ([`RowLevelProblem::WriteFailed`]; delta-spark wraps it in `TASK_WRITE_FAILED`), else as it
/// came. `value_types` are the assigned columns or fields and their new values' types.
pub(super) fn write_failed(
    table: &Arc<dyn RowLevelTable>,
    op: RowLevelOperation,
    e: KrishivError,
    columns: &[TableColumn],
    value_types: &[ValueType],
) -> KrishivError {
    let overflow = store_assignment_overflow(&e, columns, value_types);
    table
        .error(
            op,
            &RowLevelProblem::WriteFailed {
                error: &e,
                overflow,
            },
        )
        .unwrap_or(e)
}

/// The assigned column an arithmetic error `e` (SQLSTATE 22003 or 22012: Spark's
/// `ArithmeticException`s, such as `CAST_OVERFLOW`, `ARITHMETIC_OVERFLOW` and
/// `DIVIDE_BY_ZERO`) may come from: one whose store-assignment cast can overflow (a column
/// whose type holds an integral or decimal type, at any depth, and that the value's type does
/// not `Cast.canUpCast` to; delta-spark's `CheckOverflowInTableWrite`,
/// `UpdateExpressionsSupport.scala:719-757`), with the value's and the column's types. Krishiv
/// cannot tell which value raised: the first such column in table order.
fn store_assignment_overflow<'a>(
    e: &KrishivError,
    columns: &'a [TableColumn],
    value_types: &'a [ValueType],
) -> Option<(&'a str, &'a DataType, &'a DataType)> {
    if !matches!(e.sql_state(), Some("22003" | "22012")) {
        return None;
    }
    // delta-spark's `canCauseCastOverflow` (`:729-732`).
    let can_overflow = |from: &DataType, to: &DataType| {
        contains_integral_or_decimal(to) && !krishiv_plan::analyzer::can_up_cast(from, to)
    };
    columns.iter().find_map(|c| {
        value_types
            .iter()
            .find(|v| v.column.eq_ignore_ascii_case(&c.name) && can_overflow(&v.from, &v.to))
            .map(|v| (v.field.as_str(), &v.from, &v.to))
    })
}

/// delta-spark's `containsIntegralOrDecimalType` (`UpdateExpressionsSupport.scala:719-727`).
fn contains_integral_or_decimal(t: &DataType) -> bool {
    match t {
        DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Decimal(_) => true,
        DataType::Array(a) => contains_integral_or_decimal(a.element_type()),
        DataType::Map(m) => {
            contains_integral_or_decimal(m.key_type())
                || contains_integral_or_decimal(m.value_type())
        }
        DataType::Struct(s) => s
            .fields()
            .iter()
            .any(|f| contains_integral_or_decimal(f.data_type())),
        _ => false,
    }
}

/// The one `count(*)` row of the hit-count query.
fn hit_count(batches: &[RecordBatch]) -> Result<u64, KrishivError> {
    let mut hits = 0_u64;
    for b in batches {
        let count = b
            .column(0)
            .as_primitive_opt::<arrow_array::types::Int64Type>()
            .ok_or_else(|| internal("a row-level hit count that is not a long".to_owned()))?;
        for i in 0..b.num_rows() {
            hits = hits.saturating_add(u64::try_from(count.value(i)).unwrap_or(0));
        }
    }
    Ok(hits)
}

/// The touched files (each once) and the total hit count of the find query's rows.
fn touched_files(batches: &[RecordBatch]) -> Result<(Vec<Vec<u8>>, u64), KrishivError> {
    let mut files = Vec::new();
    let mut hits = 0_u64;
    for b in batches {
        let column = b.column(0);
        let file: Vec<Option<Vec<u8>>> = match column.data_type() {
            ArrowType::Binary => column
                .as_binary::<i32>()
                .iter()
                .map(|v| v.map(<[u8]>::to_vec))
                .collect(),
            ArrowType::BinaryView => column
                .as_binary_view()
                .iter()
                .map(|v| v.map(<[u8]>::to_vec))
                .collect(),
            other => {
                return Err(internal(format!("a touched file column of type {other}")));
            }
        };
        let count = b
            .column(1)
            .as_primitive_opt::<arrow_array::types::Int64Type>()
            .ok_or_else(|| internal("a row-level hit count that is not a long".to_owned()))?;
        for i in 0..b.num_rows() {
            if let Some(Some(f)) = file.get(i) {
                files.push(f.clone());
            }
            hits = hits.saturating_add(u64::try_from(count.value(i)).unwrap_or(0));
        }
    }
    Ok((files, hits))
}

#[cfg(all(test, feature = "delta"))]
#[test]
fn the_delta_connector_reads_the_same_option_keys() {
    use krishiv_connectors_delta::write::dml as d;
    assert_eq!(AFFECTED_OPTION, d::ROW_LEVEL_AFFECTED_OPTION);
    assert_eq!(CONDITION_OPTION, d::ROW_LEVEL_CONDITION_OPTION);
    assert_eq!(SCAN_MS_OPTION, d::ROW_LEVEL_SCAN_MS_OPTION);
    assert_eq!(ALIAS_OPTION, d::ROW_LEVEL_ALIAS_OPTION);
    assert_eq!("userMetadata", d::USER_METADATA_OPTION);
}

mod nested;
pub(crate) mod rewrite_files;
pub(super) mod rewrite_scan;
mod table_stats;

#[cfg(test)]
pub(crate) mod tests;

/// A table whose commit records no key (`idempotent_commit` false) does not take
/// `krishiv.write.idempotencyKey` (E34): a set key is refused instead of deduplicating on some table
/// formats only.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` when the session setting names a key.
pub(super) fn refuse_idempotency_key(
    config: &krishiv_common::config::Config,
) -> Result<(), KrishivError> {
    match config
        .get(&krishiv_common::config::WRITE_IDEMPOTENCY_KEY)
        .and_then(krishiv_common::config::ConfigValue::as_str)
    {
        Some(_) => Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "krishiv.write.idempotencyKey on UPDATE, DELETE or MERGE; unset it for this statement"
                .to_owned(),
        }
        .into()),
        None => Ok(()),
    }
}

/// Puts `krishiv.write.idempotencyKey` into a write's `options` when it names none (the per-write
/// option wins over the session setting). E34.
///
/// # Errors
/// `INVALID_CONF_VALUE` for an empty key.
pub(super) fn apply_idempotency_key(
    config: &krishiv_common::config::Config,
    options: &mut std::collections::BTreeMap<String, String>,
) -> Result<(), KrishivError> {
    use krishiv_exec::planner::{IDEMPOTENCY_KEY_OPTION, idempotency_key_option};
    let key = match idempotency_key_option(options) {
        Some(k) => k,
        None => {
            match config
                .get(&krishiv_common::config::WRITE_IDEMPOTENCY_KEY)
                .and_then(krishiv_common::config::ConfigValue::as_str)
            {
                Some(k) => k.to_owned(),
                None => return Ok(()),
            }
        }
    };
    if key.is_empty() {
        return Err(krishiv_common::error::KrishivInvalidConfigValue {
            key: IDEMPOTENCY_KEY_OPTION.to_owned(),
            value: key,
            reason: "an idempotency key must not be empty".to_owned(),
        }
        .into());
    }
    options.retain(|k, _| !k.eq_ignore_ascii_case(IDEMPOTENCY_KEY_OPTION));
    options.insert(IDEMPOTENCY_KEY_OPTION.to_owned(), key);
    Ok(())
}
