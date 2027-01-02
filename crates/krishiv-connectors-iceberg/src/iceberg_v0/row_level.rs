// SPDX-License-Identifier: Apache-2.0
//! Row-level `DELETE`, `UPDATE` and `MERGE` on an Iceberg table (P3-T027,
//! PR-36b part 2a; design note §8 item 2), as Spark's `SparkWrite`
//! copy-on-write operation (`table.newOverwrite()`, iceberg-spark 1.12.0
//! `SparkWrite.java:416-537`): [`IcebergRowLevel`], the
//! [`RowLevelTable`] an [`IcebergTableProvider`] with a committer, opened at
//! the current version, offers to the session's row-level planner.
//!
//! - **Scans** ([`RowLevelTable::scan`], [`RowLevelTable::scan_files`]): a
//!   [`RowIdScan`] over the provider's scan (deletes applied, so every row id
//!   is a live row), restricted to the touched files for the rewrite. On a
//!   format v3 table both read through the lineage scan, so the table's
//!   columns are followed by `_row_id` and `_last_updated_sequence_number`.
//! - **Rewriter**: [`IcebergWriteSink`] committing an `OverwriteFiles`
//!   (`filter.rs`, `commit.rs`) with `request.write_id`: the touched data
//!   files removed (`overwrittenFiles`), with the DVs the scan assigned them
//!   (`danglingDVs`, `:435-443`) and any other DV of a removed file
//!   (`removeDanglingDeletesFor`); the rows written added. An empty change
//!   still commits (Spark commits an empty copy-on-write snapshot, operation
//!   `overwrite`). On v3 the rows must carry the lineage columns (the rows
//!   moved keep `_row_id` and, when unchanged, `_last_updated_sequence_number`;
//!   changed rows a null sequence number, inserted rows nulls), written under
//!   their reserved ids; a rewrite without them is refused
//!   (`KRISHIV_UNSUPPORTED_FEATURE`), never new ids for untouched rows (§8
//!   item 3).
//!   A merge-on-read statement (`write.{delete,update,merge}.mode`) commits a
//!   `RowDelta` through `mor_sink.rs` instead: `DELETE` and `UPDATE` by the
//!   shape of their rows, `MERGE` ([`RowLevelTable::merge_on_read`]) by the
//!   request's [`MERGE_ON_READ_OPTION`] mark.
//! - **Validation** on every rebase (`SparkWrite.java:495-536`, Java's
//!   `BaseOverwriteFiles.validate` with no row filter, `:136-179`): from S0
//!   (the snapshot the provider pinned), with the conflict filter the
//!   statement's condition ([`RowLevelWrite::conflict_filter_pushdown`]; none,
//!   untranslatable, or the table's current schema changed since planning:
//!   every row); `serializable` (the default of
//!   `write.{delete,update,merge}.isolation-level`) checks added data files
//!   and new deletes for the replaced files, `snapshot` the deletes only. The
//!   filter narrows the added data files only: new deletes are judged against
//!   every row of the replaced files (`validate`; Java narrows both). A
//!   removed file no longer live is "Missing required files to delete"
//!   (`failMissingDeletePaths`, which Java's `validateNoConflicting*` turn on),
//!   from the filter on every attempt.
//! - **Output**: none (Spark returns no rows for a v2 table).
//!
//! Divergences: the conflict message prints the filter as Krishiv's typed
//! predicate, not Java's `Expression`; an isolation level other than
//! `serializable`/`snapshot` (any case) is `KRISHIV_UNSUPPORTED_FEATURE`
//! (Java's `IsolationLevel.fromName`; its text was not read); an empty
//! change is still validated, where Spark commits with no validation when
//! the optimizer replaced the scan with an empty relation (`scan == null`,
//! `SparkWrite.java:473-492`; notes 36b2 §6): an empty `serializable`
//! `DELETE` fails against a concurrent append where Spark commits. This
//! refuses more, never less; whether Krishiv's planner ever produces Spark's
//! `scan == null` shape is open. The removed DVs are keyed per blob
//! ([`DeleteKey`]): one Puffin file holds the DVs of many data files.

use std::collections::BTreeSet;
use std::sync::Arc;

use iceberg::spec::FormatVersion;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::planner::{
    CardinalityRule, INSERT_ONLY_OPTION, MERGE_ON_READ_OPTION, RowIdScan, RowLevelCapabilities,
    RowLevelOperation, RowLevelTable, RowLevelWrite,
};
use krishiv_exec::{ScanPushdown, Sink};

use krishiv_io::PushdownExpr;
use krishiv_plan::Expr;

use super::filter::{Compaction, DeleteKey, Removals};
use super::mor_sink::{MergeOnReadSink, RowShape, is_merge_input, is_merge_on_read_input};
use super::provider::IcebergTableProvider;
use super::scan::{partition_specs, schema_fields};
use super::sink::{IcebergWriteSink, Overwrite};
use super::validate::{Checks, Isolation, Validation};
use crate::plan::deletes::TaskDeletes;
use crate::plan::entry::DataFileEntry;
use crate::plan::metrics::WriterMetrics;
use crate::plan::strict::{Pred, RowFilter};

/// `write.delete.isolation-level` (Java's `TableProperties.DELETE_ISOLATION_LEVEL`).
pub(crate) const DELETE_ISOLATION_LEVEL: &str = "write.delete.isolation-level";
/// `write.update.isolation-level`.
pub(crate) const UPDATE_ISOLATION_LEVEL: &str = "write.update.isolation-level";
/// `write.merge.isolation-level`.
pub(crate) const MERGE_ISOLATION_LEVEL: &str = "write.merge.isolation-level";

/// The row-level table of an Iceberg provider (module docs).
#[derive(Debug)]
pub(crate) struct IcebergRowLevel {
    provider: IcebergTableProvider,
    op: RowLevelOperation,
    /// A format v3 table: the scans and the rewrite carry row lineage.
    lineage: bool,
}

impl IcebergRowLevel {
    /// The row-level table of `provider` for `op`.
    pub(crate) fn new(provider: IcebergTableProvider, op: RowLevelOperation) -> Self {
        let lineage = provider.snapshot().format_version >= 3;
        Self {
            provider,
            op,
            lineage,
        }
    }

    /// The isolation level `op` runs at (module docs).
    fn isolation(
        &self,
        props: &std::collections::HashMap<String, String>,
    ) -> Result<Isolation, KrishivError> {
        isolation(props, self.op)
    }
}

/// The isolation level `op` runs at on a table with `props`
/// (`write.{delete,update,merge}.isolation-level`, default `serializable`;
/// copy-on-write and merge-on-read alike, `SparkRowLevelOperationBuilder`).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a level other than `serializable` or
/// `snapshot` (any case).
pub(crate) fn isolation(
    props: &std::collections::HashMap<String, String>,
    op: RowLevelOperation,
) -> Result<Isolation, KrishivError> {
    let key = match op {
        RowLevelOperation::Update => UPDATE_ISOLATION_LEVEL,
        RowLevelOperation::Merge => MERGE_ISOLATION_LEVEL,
        _ => DELETE_ISOLATION_LEVEL,
    };
    match props.get(key) {
        None => Ok(Isolation::Serializable),
        Some(v) if v.eq_ignore_ascii_case("serializable") => Ok(Isolation::Serializable),
        Some(v) if v.eq_ignore_ascii_case("snapshot") => Ok(Isolation::Snapshot),
        Some(v) => Err(KrishivUnsupportedFeature {
            feature: format!(
                "the Iceberg isolation level {v:?} ({key}); the levels are serializable and \
                     snapshot"
            ),
        }
        .into()),
    }
}

impl IcebergRowLevel {
    /// Spark fails a statement whose `write.{delete,update,merge}.mode` is not a known mode
    /// (`Unknown row-level operation mode`), before it reads anything.
    fn check_mode(&self) -> krishiv_exec::Result<()> {
        if let Some(t) = self.provider.write_target() {
            super::row_delta::row_level_mode(t.base.properties(), self.op)?;
        }
        Ok(())
    }

    /// Refuses a v3 table's rewrite whose rows lack the row lineage columns.
    fn require_lineage(&self, request: &RowLevelWrite) -> krishiv_exec::Result<()> {
        let s = &request.input_schema;
        let has = |n: &str| s.fields().iter().any(|f| f.name() == n);
        if self.lineage && !(has(super::lineage::ROW_ID) && has(super::lineage::LAST_UPDATED)) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "{} of the Iceberg format version 3 table {} whose rewrite does not carry \
                     the row lineage columns {} and {}",
                    self.op.name(),
                    request.table_name,
                    super::lineage::ROW_ID,
                    super::lineage::LAST_UPDATED
                ),
            }
            .into());
        }
        Ok(())
    }
}

impl IcebergRowLevel {
    /// The shape of a merge-on-read statement's rows (`mor_sink.rs`); `None`: copy-on-write, or
    /// an insert-only `MERGE`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a `MERGE` whose mark and rows disagree, or its rows in another
    /// statement: taken for the other kind, its deletes would be lost or its kept rows deleted.
    fn merge_on_read_shape(
        &self,
        request: &RowLevelWrite,
    ) -> Result<Option<RowShape>, KrishivError> {
        let schema = &request.input_schema;
        if self.op != RowLevelOperation::Merge && !is_merge_input(schema) {
            return Ok(is_merge_on_read_input(schema).then_some(
                if self.op == RowLevelOperation::Delete {
                    RowShape::Delete
                } else {
                    RowShape::Update
                },
            ));
        }
        let marked = request
            .options
            .get(MERGE_ON_READ_OPTION)
            .is_some_and(|v| v == "true");
        if self.op != RowLevelOperation::Merge
            || marked != is_merge_input(schema)
            || is_merge_on_read_input(schema)
        {
            return Err(krishiv_common::error::InternalError {
                message: "a MERGE whose merge-on-read mark does not match its rows".to_owned(),
            }
            .into());
        }
        Ok(marked.then_some(RowShape::Merge))
    }
}

impl RowLevelTable for IcebergRowLevel {
    fn identity(&self) -> Option<krishiv_exec::planner::TableIdentity> {
        krishiv_exec::planner::TableProvider::identity(&self.provider)
    }

    fn capabilities(&self) -> RowLevelCapabilities {
        let mut c = RowLevelCapabilities::copy_on_write(CardinalityRule::SparkMergeCardinality);
        // A mode that cannot be read is the statement's error, raised by `scan` (`check_mode`).
        c.idempotent_commit = true;
        c.merge_on_read = self.provider.write_target().is_some_and(|t| {
            matches!(
                super::row_delta::row_level_mode(t.base.properties(), self.op),
                Ok(super::row_delta::RowLevelMode::MergeOnRead)
            )
        });
        c
    }

    /// `MERGE` only: `DELETE` and `UPDATE` take the session's one-query path
    /// ([`RowLevelCapabilities::merge_on_read`]).
    fn merge_on_read(&self, _condition: Option<&Expr>, _qualifier: Option<&str>) -> bool {
        self.op == RowLevelOperation::Merge && self.capabilities().merge_on_read
    }

    fn has_idempotency_key<'a>(
        &'a self,
        key: &'a str,
    ) -> futures::future::BoxFuture<'a, krishiv_exec::Result<bool>> {
        let found = self
            .provider
            .write_target()
            .is_some_and(|t| super::append::records_idempotency_key(&t.base, key, &t.branch));
        Box::pin(std::future::ready(Ok(found)))
    }

    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.check_mode()?;
        // A v3 merge-on-read UPDATE would need new row ids (design §8 item 3): refuse before the
        // table is read, not at the rewrite after the scan.
        if self.lineage && self.op == RowLevelOperation::Update && self.capabilities().merge_on_read
        {
            return Err(KrishivUnsupportedFeature {
                feature:
                    "UPDATE of an Iceberg format version 3 table in merge-on-read mode, which \
                          would need new row ids"
                        .to_owned(),
            }
            .into());
        }
        let inner = self.provider.row_level_scan(self.lineage, None)?;
        Ok(Arc::new(RowIdScan::new(inner)?))
    }

    fn carried_columns(&self) -> Vec<String> {
        if self.lineage {
            vec![
                super::lineage::ROW_ID.to_owned(),
                super::lineage::LAST_UPDATED.to_owned(),
            ]
        } else {
            Vec::new()
        }
    }

    fn scan_files(&self, files: &[Vec<u8>]) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        let inner = self.provider.row_level_scan(self.lineage, Some(files))?;
        Ok(Arc::new(RowIdScan::new(inner)?))
    }

    fn rewriter(&self, request: &RowLevelWrite) -> krishiv_exec::Result<Arc<dyn Sink>> {
        if let Some(shape) = self.merge_on_read_shape(request)? {
            // Before anything runs, as copy-on-write does: rows without the lineage columns
            // fail only when a batch has some, so an empty UPDATE would commit.
            if shape != RowShape::Delete {
                self.require_lineage(request)?;
            }
            let write = super::row_delta::MergeOnReadWrite::new(
                &self.provider,
                self.op,
                request.conflict_filter_pushdown(),
                request.write_id.clone(),
                request.idempotency_key(),
            )?;
            return Ok(Arc::new(MergeOnReadSink::new(write, shape)));
        }
        let target = Arc::clone(self.provider.write_target().ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a row-level Iceberg table without a write target".to_owned(),
            })
        })?);
        // An insert-only `MERGE` is an append, as Spark plans it: it conflicts with no commit.
        // Only the statement's own mark selects it; any other request is checked.
        if request.op == RowLevelOperation::Merge
            && request
                .options
                .get(INSERT_ONLY_OPTION)
                .is_some_and(|v| v == "true")
        {
            self.require_lineage(request)?;
            if !request.touched.is_empty() {
                return Err(krishiv_common::error::InternalError {
                    message: "an insert-only MERGE that replaces files".to_owned(),
                }
                .into());
            }
            let sink = IcebergWriteSink::try_new_append(target, request)?;
            return Ok(Arc::new(sink));
        }
        Ok(Arc::new(self.cow_sink(request, target, false)?))
    }

    fn rewrite_order(
        &self,
        request: &krishiv_exec::planner::RewriteOrderRequest<'_>,
    ) -> krishiv_exec::Result<krishiv_exec::planner::RewriteOrder> {
        let target = self.provider.write_target().ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a rewritten Iceberg table without a write target".to_owned(),
            })
        })?;
        super::maintenance::sort_order::resolve(&target.base, request)
    }

    fn plan_rewrite(
        &self,
        options: &std::collections::BTreeMap<String, String>,
        order: &krishiv_exec::planner::RewriteOrder,
        filter: Option<&PushdownExpr>,
    ) -> krishiv_exec::Result<Vec<krishiv_exec::planner::RewriteGroup>> {
        use super::maintenance::{rewrite_options::RewriteOptions, rewrite_plan};
        let target = self.provider.write_target().ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a rewritten Iceberg table without a write target".to_owned(),
            })
        })?;
        if let Some(filter) = filter {
            let fields = schema_fields(target.base.current_schema());
            if let Some(part) = Pred::from_spark(filter).unsupported(&fields) {
                return Err(krishiv_common::error::KrishivIcebergProcedureArgument {
                    message: format!("Cannot convert Spark filter to Iceberg expression: {part}"),
                }
                .into());
            }
        }
        // Java answers a table without a snapshot before it reads any option.
        if target.base.current_snapshot_id().is_none() {
            return Ok(Vec::new());
        }
        let table_target = target
            .base
            .properties()
            .get(super::write::TARGET_FILE_SIZE)
            .map(String::as_str);
        let opts = RewriteOptions::parse(options, order.strategy, table_target, &|id| {
            target.base.partition_spec_by_id(id).is_some()
        })?;
        // The rewrite writes with the current spec; another one is not silently ignored.
        if opts
            .output_spec_id
            .is_some_and(|id| id != target.base.default_partition_spec_id())
        {
            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: "rewrite_data_files with an output-spec-id other than the table's current partition spec".to_owned(),
            }
            .into());
        }
        let (candidates, keys): (Vec<_>, Vec<_>) = self
            .provider
            .rewrite_candidates(target.base.default_partition_spec_id(), filter)?
            .into_iter()
            .unzip();
        let by_path: std::collections::HashMap<String, Vec<u8>> = candidates
            .iter()
            .map(|c| c.path.clone())
            .zip(keys)
            .collect();
        // Only a sorted rewrite is clustered: an unsorted group is written as it is read.
        let cluster = if order.keys.is_empty() {
            Vec::new()
        } else {
            super::maintenance::sort_order::partition_keys(&target.base)?
        };
        Ok(rewrite_plan::plan(candidates, &opts)
            .groups
            .into_iter()
            .map(|g| krishiv_exec::planner::RewriteGroup {
                cluster: if g.files.iter().all(|f| f.default_spec) {
                    Vec::new()
                } else {
                    cluster.clone()
                },
                input_bytes: g.input_bytes(),
                write_max_file_size: g.write_max_file_size,
                expected_output_files: g.expected_output_files,
                files: g
                    .files
                    .iter()
                    .filter_map(|f| by_path.get(&f.path).cloned())
                    .collect(),
            })
            .collect())
    }

    fn live_data_files(&self) -> krishiv_exec::Result<usize> {
        let target = self.provider.write_target().ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a rewritten Iceberg table without a write target".to_owned(),
            })
        })?;
        Ok(self
            .provider
            .rewrite_candidates(target.base.default_partition_spec_id(), None)?
            .len())
    }

    fn table_stats(
        &self,
        snapshot_id: Option<i64>,
        columns: Option<&[String]>,
        memory: krishiv_memory::Reservation,
    ) -> futures::future::BoxFuture<
        'static,
        krishiv_exec::Result<Option<Box<dyn krishiv_exec::planner::TableStats>>>,
    > {
        let target = self.provider.write_target().cloned();
        let source = self.provider.snapshot_source().cloned();
        let columns = columns.map(<[String]>::to_vec);
        Box::pin(async move {
            let (Some(target), Some(source)) = (target, source) else {
                return Err(KrishivError::from(krishiv_common::error::InternalError {
                    message: "an Iceberg table without a write target".to_owned(),
                }));
            };
            let stats = super::maintenance::table_stats::IcebergTableStats::new(
                target,
                &source,
                snapshot_id,
                columns.as_deref(),
                memory,
            )
            .await?;
            Ok(stats.map(|s| Box::new(s) as Box<dyn krishiv_exec::planner::TableStats>))
        })
    }

    fn rewrite_batch(
        &self,
        options: &std::collections::BTreeMap<String, String>,
    ) -> krishiv_exec::Result<Arc<dyn krishiv_exec::planner::RewriteBatch>> {
        let target = Arc::clone(self.provider.write_target().ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a rewritten Iceberg table without a write target".to_owned(),
            })
        })?);
        let isolation = self.isolation(target.base.properties())?;
        let level = Self {
            provider: self.provider.clone(),
            op: self.op,
            lineage: self.lineage,
        };
        Ok(Arc::new(super::rewrite_batch::IcebergRewriteBatch::new(
            level, target, isolation, options,
        )?))
    }

    fn plan_auto_rewrite(
        &self,
        limits: &krishiv_exec::planner::AutoRewrite<'_>,
    ) -> krishiv_exec::Result<krishiv_exec::planner::AutoRewritePlan> {
        use super::maintenance::auto_plan::{auto_options, plan_auto};
        use krishiv_exec::planner::AutoRewritePlan;
        let target = Arc::clone(self.provider.write_target().ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a rewritten Iceberg table without a write target".to_owned(),
            })
        })?);
        let owner = target.committer.compaction_owner();
        if let Some(reason) = owner.refusal() {
            return Ok(AutoRewritePlan::Skipped {
                reason,
                unexpected: owner == crate::compaction_owner::CompactionOwner::Unknown,
            });
        }
        if target.branch != super::append::MAIN_BRANCH {
            return Ok(AutoRewritePlan::Skipped {
                reason: "it was opened at a branch other than main",
                unexpected: false,
            });
        }
        // Bin-packed files would lose the order the table's readers count on.
        if !target.base.default_sort_order().is_unsorted() {
            return Ok(AutoRewritePlan::Skipped {
                reason: "the table has a sort order",
                unexpected: false,
            });
        }
        let table_target = target
            .base
            .properties()
            .get(super::write::TARGET_FILE_SIZE)
            .map(String::as_str);
        let options = auto_options(
            limits.target_file_size,
            limits.max_input_bytes,
            table_target,
        )?;
        let spec = target.base.default_partition_spec_id();
        // What the last run left goes first. One named twice is planned once.
        let mut touched = limits.first.to_vec();
        touched.extend(self.provider.partitions_added_by(limits.snapshots, spec));
        let (candidates, keys): (Vec<_>, Vec<_>) = self
            .provider
            .rewrite_candidates(spec, None)?
            .into_iter()
            .unzip();
        let by_path: std::collections::HashMap<String, Vec<u8>> = candidates
            .iter()
            .map(|c| c.path.clone())
            .zip(keys)
            .collect();
        let plan = plan_auto(candidates, &touched, &options, limits.max_input_bytes);
        let groups = plan
            .groups
            .into_iter()
            .map(|g| krishiv_exec::planner::RewriteGroup {
                cluster: Vec::new(),
                input_bytes: g.input_bytes(),
                write_max_file_size: g.write_max_file_size,
                expected_output_files: g.expected_output_files,
                files: g
                    .files
                    .iter()
                    .filter_map(|f| by_path.get(&f.path).cloned())
                    .collect(),
            })
            .collect();
        let isolation = self.isolation(target.base.properties())?;
        let level = Self {
            provider: self.provider.clone(),
            op: self.op,
            lineage: self.lineage,
        };
        Ok(AutoRewritePlan::Planned {
            groups,
            rest: plan.rest,
            batch: Arc::new(super::rewrite_batch::IcebergRewriteBatch::automatic(
                level,
                target,
                isolation,
                limits.stopped,
            )?),
        })
    }

    /// The sink of one `rewrite_data_files` group (36e-2a): `request.touched` are the group's
    /// files, the rows are theirs unchanged. Validated as Java's `BaseRewriteFiles` (a concurrent
    /// append is no conflict; a file removed or a delete added for a rewritten file is). Under
    /// `use-starting-sequence-number` (the default) the new files keep the data sequence number of
    /// the snapshot the group read, and a concurrent equality delete is no conflict: it still
    /// applies to them.
    fn group_rewriter(&self, request: &RowLevelWrite) -> krishiv_exec::Result<Arc<dyn Sink>> {
        let target = Arc::clone(self.provider.write_target().ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a rewritten Iceberg table without a write target".to_owned(),
            })
        })?);
        Ok(Arc::new(self.cow_sink(request, target, true)?))
    }

    /// Whether the table takes a metadata-only `DELETE` (see `can_delete_where`).
    fn supports_delete_where(&self) -> bool {
        true
    }

    /// Spark's `SparkTable.canDeleteWhere` (iceberg-spark 1.12.0,
    /// `SparkTable.java:196-260`): every part of `filter` converts and every
    /// live data file of the pinned snapshot the filter may select is taken
    /// whole ([`RowFilter::deletes_whole`]). A table not opened at its
    /// current version (time travel) says no.
    fn can_delete_where(&self, filter: &PushdownExpr) -> krishiv_exec::Result<bool> {
        let Some(target) = self.provider.write_target() else {
            return Ok(false);
        };
        let schema = target.base.current_schema();
        let fields = schema_fields(schema);
        let pred = Pred::from_spark(filter);
        if pred.unsupported(&fields).is_some() {
            return Ok(false);
        }
        let specs = partition_specs(&target.base, schema);
        let metrics = WriterMetrics::from_properties(
            target
                .base
                .properties()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
            &fields,
        );
        let rows = RowFilter::new(pred, &fields, &specs).with_metrics(&metrics);
        Ok(self.provider.pinned_files().all(|f| rows.deletes_whole(f)))
    }

    /// Spark's `SparkTable.deleteWhere` (`SparkTable.java:262-291`): a
    /// `DeleteFiles` by `filter` (`newDelete().deleteFromRowFilter`) with no
    /// validation, operation `delete`; its removals are decided on the head
    /// of every attempt (`filter.rs`), a file matched in part being a commit
    /// conflict; an always-false filter commits nothing.
    fn delete_where(
        &self,
        request: &RowLevelWrite,
        filter: &PushdownExpr,
    ) -> krishiv_exec::Result<Arc<dyn Sink>> {
        let target = Arc::clone(self.provider.write_target().ok_or_else(|| {
            KrishivError::from(KrishivUnsupportedFeature {
                feature: format!(
                    "a metadata-only DELETE of the Iceberg table {} at a past version",
                    request.table_name
                ),
            })
        })?);
        let fields = schema_fields(target.base.current_schema());
        let pred = Pred::from_spark(filter);
        if let Some(part) = pred.unsupported(&fields) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a metadata-only DELETE of the Iceberg table {} by the filter {pred}: it \
                     holds {part}",
                    request.table_name
                ),
            }
            .into());
        }
        let overwrite = Overwrite {
            removals: Removals {
                row_filter: Some(filter.clone()),
                streaming_delete: true,
                ..Removals::default()
            },
            validation: Validation {
                max_intervening: target.max_intervening,
                ..Validation::none()
            },
            lineage: false,
        };
        let sink = IcebergWriteSink::try_rewrite(
            target,
            &request.input_schema,
            &request.table_name,
            request.write_id.clone(),
            overwrite,
        )?
        .with_idempotency_key(request.idempotency_key());
        Ok(Arc::new(sink))
    }
}

impl IcebergRowLevel {
    /// The data files `request` replaces, each with the deletes that apply to it.
    pub(super) fn touched(
        &self,
        request: &RowLevelWrite,
    ) -> krishiv_exec::Result<Vec<(Arc<DataFileEntry>, TaskDeletes)>> {
        self.provider.touched(&request.touched)
    }

    /// Whether the table keeps row lineage (format version 3).
    pub(super) fn lineage(&self) -> bool {
        self.lineage
    }

    pub(super) fn cow_sink(
        &self,
        request: &RowLevelWrite,
        target: Arc<super::sink::WriteTarget>,
        rewrite: bool,
    ) -> krishiv_exec::Result<IcebergWriteSink> {
        self.require_lineage(request)?;
        let isolation = self.isolation(target.base.properties())?;
        let touched = self.provider.touched(&request.touched)?;
        // v1 has no sequence numbers (and no delete files).
        let compaction = rewrite.then(|| compaction_of(&target, &request.options));
        let overwrite = overwrite_of(
            &touched,
            &target,
            isolation,
            request.conflict_filter_pushdown(),
            compaction,
            self.lineage,
        );
        let mut sink = IcebergWriteSink::try_rewrite(
            target,
            &request.input_schema,
            &request.table_name,
            request.write_id.clone(),
            overwrite,
        )?
        .with_idempotency_key(request.idempotency_key());
        if rewrite
            && let Some(bytes) = request
                .options
                .get(krishiv_exec::planner::REWRITE_WRITE_MAX_OPTION)
                .and_then(|v| v.parse::<u64>().ok())
        {
            sink = sink.with_target_file_bytes(bytes);
        }
        if rewrite
            && let Some(id) = request
                .options
                .get(krishiv_exec::planner::REWRITE_SORT_ORDER_OPTION)
                .and_then(|v| v.parse::<i32>().ok())
        {
            sink = sink.with_sort_order_id(id);
        }
        Ok(sink)
    }
}

/// `use-starting-sequence-number` of a group's write: true unless the call gives another value
/// than "true" in any case (Java's `propertyAsBoolean`).
fn starting_sequence(options: &std::collections::BTreeMap<String, String>) -> bool {
    options
        .get(krishiv_exec::planner::REWRITE_STARTING_SEQUENCE_OPTION)
        .is_none_or(|v| v.eq_ignore_ascii_case("true"))
}

/// The compaction a rewrite commits as: with `use-starting-sequence-number`, the new files take the sequence number of
/// the snapshot the rewrite read.
pub(super) fn compaction_of(
    target: &super::sink::WriteTarget,
    options: &std::collections::BTreeMap<String, String>,
) -> Compaction {
    let data_sequence_number = target
        .base
        .current_snapshot()
        .filter(|_| target.base.format_version() != FormatVersion::V1 && starting_sequence(options))
        .map(|s| s.sequence_number());
    Compaction {
        data_sequence_number,
    }
}

/// The overwrite that removes `touched` data files (and their deletion
/// vectors) and validates it: a compaction when `compaction` is set, else a
/// copy-on-write command's.
pub(super) fn overwrite_of(
    touched: &[(Arc<DataFileEntry>, TaskDeletes)],
    target: &super::sink::WriteTarget,
    isolation: Isolation,
    filter: Option<PushdownExpr>,
    compaction: Option<Compaction>,
    lineage: bool,
) -> Overwrite {
    let rewrite = compaction.is_some();
    let data_files: BTreeSet<String> = touched.iter().map(|(e, _)| e.file.path.clone()).collect();
    let delete_files: BTreeSet<DeleteKey> = touched
        .iter()
        .flat_map(|(_, d)| d.deletion_vector.iter())
        .map(|d| DeleteKey {
            path: d.entry.file.path.clone(),
            referenced_data_file: d.entry.file.referenced_data_file.clone(),
            content_offset: d.entry.file.content_offset,
            content_size: d.entry.file.content_size_in_bytes,
        })
        .collect();
    let filter_text = filter
        .as_ref()
        .map_or_else(|| "true".to_owned(), |f| format!("{f:?}"));
    let validation = Validation {
        checks: Checks {
            added_data_files: !rewrite,
            new_deletes_for_replaced: true,
            removed_data_files: rewrite,
            ..Checks::default()
        },
        isolation,
        filter,
        filter_text,
        planned_schema_id: Some(target.base.current_schema_id()),
        // `removes` stays empty: it is `RewriteFiles`' set for the
        // removed-data-files check, which CoW's `OverwriteFiles` does not
        // run (notes 36b2 §1 item 3); the removed files' existence is
        // the filter's missing-files check.
        removes: if rewrite {
            data_files.clone()
        } else {
            BTreeSet::new()
        },
        replaced: touched.iter().map(|(e, _)| (**e).clone()).collect(),
        ignore_equality_deletes: compaction.is_some_and(|c| c.data_sequence_number.is_some()),
        max_intervening: target.max_intervening,
        ..Validation::none()
    };
    Overwrite {
        removals: Removals {
            data_files,
            delete_files,
            compaction,
            ..Removals::default()
        },
        validation,
        lineage,
    }
}
