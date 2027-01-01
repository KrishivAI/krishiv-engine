// SPDX-License-Identifier: Apache-2.0
//! Runs `OPTIMIZE` and `REORG TABLE … APPLY (PURGE)`: plans the bins, hands each out as a scan
//! and a sink, and commits what the sinks wrote.
//!
//! The crate runs no queries: the caller copies each [`BinWrite`]'s scan into its sink, with one
//! writer (so a bin becomes one file, or with `ZORDER BY` and liquid clustering the files its rows are split over, after
//! a pass that feeds [`BinWrite::sampler`]), then gives the batch back to [`Optimize::commit`].
//!
//! Every batch commits on the version the statement read, so an earlier batch of the same
//! statement is a winner that removed other files. A concurrent change of the table's metadata or
//! protocol restarts the commit on the new version when every rewritten file is still live and
//! unchanged there, as delta-spark's `OptimizeExecutor.commitAndRetry` does.

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use delta_kernel::schema::{DataType, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::table_properties::DataSkippingNumIndexedCols;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use krishiv_common::config::{Config, parse_byte_size};
use krishiv_common::error::{
    DeltaClusteringWithPartitionPredicate, DeltaClusteringWithZorderBy,
    DeltaNonPartitionColumnReference, DeltaOptimizeFullNotSupported, ErrorClass, InternalError,
    InvalidConfValueRequirement, InvalidConfValueTypeMismatch, KrishivError,
    KrishivUnsupportedFeature, UnsupportedFeatureTableOperation,
};
use krishiv_exec::{ScanPushdown, Sink};
use krishiv_plan::Expr;

use super::columns::{CHECK_STATS, OrderColumns};
use super::curve::Curve;
use super::files::candidates;
use super::metrics::{self, DvCounts, Totals};
use super::plan::{Bin, Cube, Mode, batches, plan};
use super::zorder::{ZOrder, ZOrderConf, ZSampler};
use crate::clustering::{self, ClusteringColumn};
use crate::commit::actions::TableActions;
use crate::commit::winner::FileAction;
use crate::commit::{CommitOperation, ReadSet, StagedCommit, StagedRemoves, commit};
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write};
use crate::table::{DeltaTable, OpenOptions, ScanUnit, hadoop_path};
use crate::write::dml::{partition_values_of, paths_of};
use crate::write::exact::ExactCheck;
use crate::write::files::{FileLimits, Written, delete_files, file_uuid};
use crate::write::filter::{FilterRefusal, partition_predicate};
use crate::write::sink::{Staged, checkpoint_if_due, for_each_scan_batch, stage_sink};

/// `delta.dataSkippingNumIndexedCols` of a table that does not set it.
const DEFAULT_INDEXED_COLUMNS: u64 = 32;
/// The Parquet footers a `PURGE` reads at once.
const FOOTER_READS: usize = 16;
/// The prefix of the confs.
const CONF: &str = "spark.databricks.delta.optimize.";

/// The most files the rows of one ordered bin are split over: the sink keeps each of them open
/// until the copy ends, and `maxFileSize` can be 0, as delta-spark allows. A larger bin writes
/// larger files.
const MAX_ORDERED_FILES: usize = 256;
/// The prefix of the confs of multi-dimensional clustering.
const MDC: &str = "spark.databricks.io.skipping.mdc.";

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// The statement.
#[derive(Debug, Clone, Default)]
pub struct OptimizeSpec {
    /// `REORG TABLE … APPLY (PURGE)` instead of `OPTIMIZE`.
    pub purge: bool,
    /// `OPTIMIZE .. FULL`.
    pub full: bool,
    /// The columns of `ZORDER BY`, each as its name parts; empty without the clause.
    pub z_order: Vec<Vec<String>>,
    /// `spark.sql.caseSensitive`, for the names in `z_order`.
    pub case_sensitive: bool,
    /// The `WHERE` condition, over the table's columns.
    pub predicate: Option<Expr>,
    /// The condition as the commit's `operationParameters.predicate` shows it.
    pub predicate_text: Option<String>,
    /// The condition as the statement wrote it, which errors quote.
    pub raw_predicate: Option<String>,
    /// The commit's `userMetadata`.
    pub user_metadata: Option<String>,
}

/// One bin to copy: every row `scan` gives goes into `sink`, by one writer.
pub struct BinWrite {
    /// The live rows of the bin's files.
    pub scan: Arc<dyn ScanPushdown>,
    /// Writes the bin's file and leaves it uncommitted.
    pub sink: Arc<dyn Sink>,
    staged: Staged,
    files: Vec<usize>,
    order: Option<(Arc<ZOrder>, SchemaRef)>,
    /// The id of the cube the bin's files make, on a clustered table.
    cube: Option<String>,
}

impl BinWrite {
    /// The sample `ZORDER BY` and liquid clustering take of the bin before it is copied; `None` when the copy needs
    /// none (another statement, or a bin that stays one file).
    #[must_use]
    pub fn sampler(&self) -> Option<BinSampler> {
        let (order, schema) = self.order.as_ref()?;
        let seed = RandomState::new().build_hasher().finish();
        Some(BinSampler {
            sampler: order.sampler(Arc::clone(schema), seed)?,
            schema: Arc::clone(schema),
        })
    }
}

/// Reads a bin's rows once, before its copy, for the ranges `ZORDER BY` cuts it into.
#[derive(Debug)]
pub struct BinSampler {
    sampler: ZSampler,
    schema: SchemaRef,
}

impl BinSampler {
    /// The top-level columns the batches of [`add`](Self::add) hold, in this order.
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        self.schema.fields().iter().map(|f| f.name().as_str())
    }

    /// Takes rows of the bin into account.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a batch of other columns.
    pub fn add(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        self.sampler.add(batch)
    }

    /// The bytes the sample holds.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.sampler.held_bytes()
    }

    /// Fixes the ranges; the bin's sink can take its rows from then on. Returns the bytes
    /// the ranges keep until the batch is dropped, for the caller's reservation.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the bin was sampled twice.
    pub fn finish(self) -> Result<usize, KrishivError> {
        self.sampler.finish()
    }
}

impl std::fmt::Debug for BinWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinWrite")
            .field("files", &self.files)
            .finish_non_exhaustive()
    }
}

/// The bins of one commit.
#[derive(Debug)]
pub struct OptimizeBatch {
    /// The bins, to run in any order.
    pub bins: Vec<BinWrite>,
}

impl OptimizeBatch {
    /// What the sinks have written so far, how many have, and the cube of each of its `adds`.
    fn written(&self) -> (Written, usize, Vec<Option<String>>) {
        let mut cubes = Vec::new();
        let mut all = Written::default();
        let mut finished = 0;
        for bin in &self.bins {
            let staged = bin
                .staged
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(written) = staged {
                finished += 1;
                all.merge(written);
                cubes.resize(all.adds.len(), bin.cube.clone());
            }
        }
        (all, finished, cubes)
    }
}

/// A planned statement (see the module docs).
#[derive(Debug)]
pub struct Optimize {
    table: DeltaTable,
    spec: OptimizeSpec,
    config: Config,
    batches: VecDeque<Vec<Bin>>,
    totals: Totals,
    confs: Confs,
    order: Option<OrderColumns>,
    /// The table's clustering columns; none for a table without them, and for `PURGE`.
    clustering: Vec<ClusteringColumn>,
}

impl Optimize {
    /// Plans `spec` on `table`, whose settings came from `config`.
    ///
    /// # Errors
    /// `DELTA_UNSUPPORTED_FEATURES_FOR_WRITE` for a table Krishiv does not write,
    /// `DELTA_OPTIMIZE_FULL_NOT_SUPPORTED` for `FULL` on an unclustered table,
    /// `DELTA_CLUSTERING_WITH_ZORDER_BY` and `DELTA_CLUSTERING_WITH_PARTITION_PREDICATE` for
    /// `ZORDER BY` and `WHERE` on a clustered one,
    /// `DELTA_ZORDERING_*` for a `ZORDER BY` column that does not exist, is a partition column or
    /// has no statistics, `DATATYPE_MISMATCH` for one that has no order,
    /// `DELTA_NON_PARTITION_COLUMN_REFERENCE` when the condition names another column,
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a condition of a form that is not translated,
    /// `INVALID_CONF_VALUE` for a conf, or a failed read.
    pub async fn plan(
        table: DeltaTable,
        spec: OptimizeSpec,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        // Before any file is written.
        check_write(table.name(), &WriteProtocol::of(table.snapshot()))?;
        let clustering = if spec.purge {
            Vec::new()
        } else {
            table.clustering().await?.unwrap_or_default()
        };
        let clustered = !clustering.is_empty();
        if spec.full && !clustered {
            return Err(DeltaOptimizeFullNotSupported {}.into());
        }
        if clustered && !spec.z_order.is_empty() {
            let names: Vec<String> = spec.z_order.iter().map(|c| c.join(".")).collect();
            return Err(DeltaClusteringWithZorderBy {
                z_order_by: names.join(", "),
            }
            .into());
        }
        if clustered && spec.predicate.is_some() {
            return Err(DeltaClusteringWithPartitionPredicate {
                predicates: spec
                    .raw_predicate
                    .clone()
                    .or_else(|| spec.predicate_text.clone())
                    .unwrap_or_default(),
            }
            .into());
        }
        let start_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        let confs = Confs::read(config)?;
        let order = if clustered {
            Some(OrderColumns::clustering(&table, &clustering)?)
        } else if spec.z_order.is_empty() {
            None
        } else {
            let check = confs.check_stats.then(|| format!("{CONF}{CHECK_STATS}"));
            let names = &spec.z_order;
            Some(OrderColumns::resolve(&table, names, spec.case_sensitive, check).await?)
        };
        let selected = match &spec.predicate {
            Some(filter) => Some(selected_paths(&table, filter).await?),
            None => None,
        };
        let keep = move |unit: &ScanUnit| selected.as_ref().is_none_or(|s| s.contains(&unit.path));
        let mode = if spec.purge {
            Mode::Purge {
                extra_columns: units_with_extra_columns(&table, &keep).await?,
            }
        } else if clustered {
            Mode::Clustering {
                columns: clustering::names(&clustering),
                full: spec.full,
                min_cube_size: confs.min_cube_size,
                target_cube_size: confs.target_cube_size,
            }
        } else if order.is_some() {
            Mode::ZOrder
        } else {
            Mode::Compaction {
                min_file_size: confs.min_file_size,
                max_deleted_ratio: confs.max_deleted_ratio,
            }
        };
        let inner = Arc::clone(table.inner());
        let files = table
            .engine()
            .delta_blocking(move |e| {
                candidates(
                    e,
                    &inner.snapshot,
                    &inner.partitions,
                    &inner.units,
                    clustered,
                    keep,
                )
            })
            .await?
            .map_err(|e| from_kernel(&e, table.name()))?;
        let considered = files.len() as u64;
        let planned = plan(&mode, files, confs.max_file_size);
        if let (false, Some(order)) = (planned.bins.is_empty(), &order) {
            order.check_orderable()?;
        }
        let partitions: HashSet<usize> = planned.bins.iter().map(|b| b.partition).collect();
        let bins = planned.bins.len() as u64;
        let batches = batches(planned.bins, confs.batch_size);
        let table_columns = table.snapshot().schema().fields().len() as u64;
        let indexed = match table
            .snapshot()
            .table_properties()
            .data_skipping_num_indexed_cols
        {
            None => DEFAULT_INDEXED_COLUMNS,
            Some(DataSkippingNumIndexedCols::AllColumns) => u64::MAX,
            Some(DataSkippingNumIndexedCols::NumColumns(n)) => n,
        };
        let totals = Totals {
            partitions: partitions.len() as u64,
            bins,
            batches: batches.len() as u64,
            considered,
            start_ms,
            table_columns,
            columns_with_stats: indexed.min(table_columns),
            z_order: order.is_some() && !clustered,
            cubes: planned.cubes,
            ..Totals::default()
        };
        Ok(Self {
            table,
            spec,
            config: config.clone(),
            batches: batches.into(),
            totals,
            confs,
            order,
            clustering,
        })
    }

    /// The rewrite of one ready bin of `table`, an unclustered one. `considered`: the files it was chosen from.
    ///
    /// # Errors
    /// `DELTA_UNSUPPORTED_FEATURES_FOR_WRITE` for a table Krishiv does not write, or `INVALID_CONF_VALUE` for a conf.
    pub(crate) fn of_bin(
        table: DeltaTable,
        bin: Bin,
        considered: u64,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        check_write(table.name(), &WriteProtocol::of(table.snapshot()))?;
        Ok(Self {
            table,
            spec: OptimizeSpec::default(),
            config: config.clone(),
            batches: VecDeque::from([vec![bin]]),
            totals: Totals {
                partitions: 1,
                bins: 1,
                batches: 1,
                considered,
                ..Totals::default()
            },
            confs: Confs::read(config)?,
            order: None,
            clustering: Vec::new(),
        })
    }

    /// The next bins to copy and commit together; `None` when nothing is left.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a `ZORDER BY` column is not in the table's Arrow schema.
    pub fn next_batch(&mut self) -> Result<Option<OptimizeBatch>, KrishivError> {
        while let Some(batch) = self.batches.pop_front() {
            let bins = batch
                .into_iter()
                .filter(|bin| !bin.files.is_empty())
                .map(|bin| self.bin_write(&bin))
                .collect::<Result<Vec<BinWrite>, _>>()?;
            if !bins.is_empty() {
                return Ok(Some(OptimizeBatch { bins }));
            }
        }
        Ok(None)
    }

    fn bin_write(&self, bin: &Bin) -> Result<BinWrite, KrishivError> {
        let files: Vec<usize> = bin.files.iter().map(|f| f.unit).collect();
        let paths = files
            .iter()
            .filter_map(|i| self.table.units().get(*i))
            .map(|u| u.path.clone())
            .collect();
        let staged: Staged = Arc::new(Mutex::new(None));
        let order = match &self.order {
            None => None,
            Some(columns) => {
                let files = bin.bytes() / self.confs.max_file_size.max(1);
                let files = usize::try_from(files).unwrap_or(usize::MAX);
                let curve = if self.clustering.is_empty() {
                    Curve::ZOrder
                } else {
                    let ranges = u32::try_from(self.confs.ranges).unwrap_or(u32::MAX);
                    Curve::clustering(columns.paths.len(), ranges)
                        .ok_or_else(|| internal("too many clustering columns for a curve"))?
                };
                let conf = ZOrderConf {
                    curve,
                    ranges: self.confs.ranges,
                    files: files.clamp(1, MAX_ORDERED_FILES),
                    noise: self.confs.noise,
                };
                let order = ZOrder::new(&columns.schema, &columns.paths, conf)?;
                Some((Arc::new(order), columns.roots()))
            }
        };
        // delta-spark writes a bin (of a z-order, each of its ranges) as one file, whatever its
        // size.
        let limits = FileLimits {
            target_bytes: 0,
            ..FileLimits::default()
        };
        let ranges = order.as_ref().map(|(order, _)| Arc::clone(order));
        Ok(BinWrite {
            scan: Arc::new(self.table.files_scan(&paths)),
            sink: stage_sink(&self.table, Arc::clone(&staged), ranges, limits),
            staged,
            files,
            order,
            cube: (!self.clustering.is_empty()).then(file_uuid),
        })
    }

    /// Commits a batch whose bins have all been copied.
    ///
    /// # Errors
    /// The conflict with a concurrent commit, or a failed read or write. The files written stay
    /// where they are (`VACUUM` removes them): the commit may have landed.
    pub async fn commit(&mut self, batch: OptimizeBatch) -> Result<(), KrishivError> {
        let (written, finished, ids) = batch.written();
        if finished != batch.bins.len() {
            delete_files(self.table.engine(), &written.paths).await;
            return Err(internal(
                "a bin of OPTIMIZE was committed before its copy ended",
            ));
        }
        let mut inputs = Vec::new();
        for i in batch.bins.iter().flat_map(|b| &b.files) {
            let unit = self.table.units().get(*i);
            inputs.push(
                unit.ok_or_else(|| internal("a bin names an unknown file"))?
                    .clone(),
            );
        }
        // Nothing is committed yet: a failure here leaves what the bins wrote to no one.
        let prepared: Result<_, KrishivError> = async {
            let mut dvs = DvCounts::default();
            for unit in inputs.iter().filter(|u| u.dv.has_vector()) {
                dvs.vectors += 1;
                let rows = unit
                    .dv
                    .cardinality()
                    .map_err(|e| from_kernel(&e, self.table.name()))?;
                dvs.rows += rows.unwrap_or(0);
            }
            let added = sizes_of(&written.adds)?;
            // By the path the `add` logs, which is what the committer looks up.
            let mut cubes: HashMap<String, Cube> = HashMap::new();
            for (adds, id) in written.adds.iter().zip(ids) {
                let Some(id) = id else { continue };
                let cube = Cube {
                    id,
                    columns: clustering::names(&self.clustering),
                };
                let paths = paths_of(adds)?.into_iter().flatten();
                cubes.extend(paths.map(|p| (p, cube.clone())));
            }
            Ok((dvs, added, cubes))
        }
        .await;
        let (dvs, added, cubes) = match prepared {
            Ok(prepared) => prepared,
            Err(e) => {
                delete_files(self.table.engine(), &written.paths).await;
                return Err(e);
            }
        };
        let removed: Vec<u64> = inputs.iter().map(|u| u.size).collect();

        let write_id = file_uuid();
        let mut table = self.table.clone();
        let limits = table.retry_limits();
        let started = Instant::now();
        let mut restarted = 0;
        loop {
            // No commit of ours has landed when a pass starts.
            let (removes, files) = match removes_of(&table, &inputs).await {
                Ok(removes) => removes,
                Err(e) => {
                    delete_files(table.engine(), &written.paths).await;
                    return Err(e);
                }
            };
            let staged = StagedCommit {
                table: table.name().to_owned(),
                write_id: write_id.clone(),
                idempotency_key: None,
                ingest_marks: krishiv_exec::planner::IngestMarks::default(),
                operation: if self.spec.purge {
                    CommitOperation::Reorg
                } else {
                    CommitOperation::Optimize
                },
                operation_parameters: self.parameters(),
                operation_metrics: metrics::operation_metrics(&added, &removed, dvs),
                adds: written.adds.clone(),
                removes,
                dv_updates: Vec::new(),
                dv_descriptors: HashMap::new(),
                read_set: ReadSet {
                    files,
                    ..ReadSet::default()
                },
                user_metadata: self.spec.user_metadata.clone(),
                sink: None,
                actions: TableActions {
                    cubes: cubes.clone(),
                    ..TableActions::default()
                },
            };
            let snapshot = Arc::clone(table.snapshot());
            match commit(table.engine(), snapshot, staged, table.retry_limits()).await {
                Ok(committed) => {
                    if committed.deduplicated {
                        // The batch already landed: its files here are referenced by nothing.
                        delete_files(table.engine(), &written.paths).await;
                    } else {
                        let name = table.name().to_owned();
                        checkpoint_if_due(table.engine(), table.snapshot(), &committed, name);
                    }
                    break;
                }
                Err(e) if restarts(&e) => {
                    let latest = match self.reopen().await {
                        Ok(latest)
                            if restarted < limits.max_attempts
                                && started.elapsed() < limits.timeout
                                && latest.version() > table.version()
                                && same_layout(&table, &latest)
                                && still_live(&latest, &inputs) =>
                        {
                            latest
                        }
                        reopened => {
                            delete_files(table.engine(), &written.paths).await;
                            return Err(reopened.err().unwrap_or(e));
                        }
                    };
                    // The files were laid out by columns the table is no longer clustered by.
                    if !self.spec.purge {
                        let columns = latest.clustering().await;
                        if !matches!(&columns, Ok(c) if c.clone().unwrap_or_default() == self.clustering)
                        {
                            delete_files(table.engine(), &written.paths).await;
                            return Err(columns.err().unwrap_or(e));
                        }
                    }
                    restarted += 1;
                    table = latest;
                }
                Err(e) => return Err(e),
            }
        }
        self.totals.added.extend(added);
        self.totals.removed.extend(removed);
        self.totals.dvs.vectors += dvs.vectors;
        self.totals.dvs.rows += dvs.rows;
        Ok(())
    }

    /// Deletes what the sinks of a batch that will not be committed wrote.
    pub async fn abort(&self, batch: OptimizeBatch) {
        let (written, ..) = batch.written();
        delete_files(self.table.engine(), &written.paths).await;
    }

    /// The statement's result row. `parallelism`: the bins copied at once.
    ///
    /// # Errors
    /// Only a bug in the metrics' columns.
    pub fn finish(mut self, parallelism: u64) -> Result<RecordBatch, KrishivError> {
        let totals = &mut self.totals;
        totals.parallelism = parallelism;
        totals.skipped = totals
            .considered
            .saturating_sub(totals.removed.len() as u64);
        metrics::result(&hadoop_path(self.table.engine().table_root()), totals)
            .map_err(|e| internal(&format!("the OPTIMIZE metrics: {e}")))
    }

    fn parameters(&self) -> Vec<(String, Option<String>)> {
        let predicate: Vec<&str> = self.spec.predicate_text.as_deref().into_iter().collect();
        let predicate = serde_json::Value::from(predicate).to_string();
        let z_order: Vec<String> = self.spec.z_order.iter().map(|c| c.join(".")).collect();
        let z_order = serde_json::Value::from(z_order).to_string();
        let mut entries = if self.spec.purge {
            vec![("predicate", predicate), ("applyPurge", "true".to_owned())]
        } else {
            vec![
                ("predicate", predicate),
                ("zOrderBy", z_order),
                (
                    "clusterBy",
                    clustering::cluster_by(&clustering::names(&self.clustering)),
                ),
                ("auto", "false".to_owned()),
            ]
        };
        if !self.clustering.is_empty() {
            entries.push(("isFull", self.spec.full.to_string()));
        }
        entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), Some(v)))
            .collect()
    }

    async fn reopen(&self) -> Result<DeltaTable, KrishivError> {
        let options = OpenOptions {
            name: Some(self.table.name().to_owned()),
            ..OpenOptions::default()
        };
        DeltaTable::open_with(self.table.engine().clone(), options, &self.config).await
    }
}

/// Whether a commit that failed with `error` may be tried again on the new version.
fn restarts(error: &KrishivError) -> bool {
    matches!(
        error.error_class(),
        ErrorClass::DeltaMetadataChanged | ErrorClass::DeltaProtocolChanged
    )
}

/// Whether files written for `before` can be committed to `after`: the same table, with the same
/// column mapping mode and partition columns.
fn same_layout(before: &DeltaTable, after: &DeltaTable) -> bool {
    let (a, b) = (
        before.snapshot().table_configuration(),
        after.snapshot().table_configuration(),
    );
    a.metadata().id() == b.metadata().id()
        && a.column_mapping_mode() == b.column_mapping_mode()
        && before.partition_columns() == after.partition_columns()
}

/// Whether `table` still has every one of `inputs`, with the same deleted rows.
fn still_live(table: &DeltaTable, inputs: &[ScanUnit]) -> bool {
    let live: HashMap<&str, &ScanUnit> =
        table.units().iter().map(|u| (u.path.as_str(), u)).collect();
    inputs
        .iter()
        .all(|i| live.get(i.path.as_str()).is_some_and(|u| u.dv == i.dv))
}

/// The paths of the files in the partitions `filter` selects.
async fn selected_paths(
    table: &DeltaTable,
    filter: &Expr,
) -> Result<HashSet<String>, KrishivError> {
    let partitions = table.partition_columns();
    let schema = table.snapshot().schema();
    let predicate =
        partition_predicate(filter, &schema, &partitions, &[]).map_err(
            |refusal| match refusal {
                FilterRefusal::DataColumn(column_name) => {
                    KrishivError::from(DeltaNonPartitionColumnReference {
                        column_name,
                        column_list: partitions.join(", "),
                    })
                }
                FilterRefusal::Unsupported(what) => UnsupportedFeatureTableOperation {
                    table_name: table.name().to_owned(),
                    operation: format!("OPTIMIZE or REORG by a condition with {what}"),
                }
                .into(),
            },
        )?;
    let predicate = Arc::new(predicate);
    let (snapshot, name) = (Arc::clone(table.snapshot()), table.name().to_owned());
    table
        .engine()
        .delta_blocking(move |e| {
            let check = ExactCheck::new(e, &snapshot, &partitions, &predicate, &name)?;
            let mut selected = HashSet::new();
            for_each_scan_batch(e, &snapshot, &name, |rows, mut selection| {
                check.narrow(&rows, &mut selection)?;
                let paths = paths_of(&rows)?;
                selected.extend(
                    paths
                        .into_iter()
                        .zip(selection)
                        .filter_map(|(path, keep)| path.filter(|_| keep)),
                );
                Ok(())
            })?;
            Ok(selected)
        })
        .await
        .and_then(|r| r)
}

/// The scan rows of `inputs` in `table`, to remove, and their read records.
async fn removes_of(
    table: &DeltaTable,
    inputs: &[ScanUnit],
) -> Result<(Vec<StagedRemoves>, Vec<FileAction>), KrishivError> {
    let touched: HashSet<String> = inputs.iter().map(|u| u.path.clone()).collect();
    let (snapshot, name) = (Arc::clone(table.snapshot()), table.name().to_owned());
    table
        .engine()
        .delta_blocking(move |e| {
            let (mut removes, mut files) = (Vec::new(), Vec::new());
            for_each_scan_batch(e, &snapshot, &name, |scan_rows, mut selection| {
                let paths = paths_of(&scan_rows)?;
                for (i, (keep, path)) in selection.iter_mut().zip(paths).enumerate() {
                    let path = path.filter(|p| *keep && touched.contains(p));
                    *keep = path.is_some();
                    if let Some(path) = path {
                        files.push(FileAction {
                            path,
                            partition_values: partition_values_of(&scan_rows, i)?,
                            // OPTIMIZE rewrites rows the table already holds.
                            data_change: false,
                        });
                    }
                }
                if selection.contains(&true) {
                    removes.push(StagedRemoves {
                        scan_rows,
                        selection,
                    });
                }
                Ok(())
            })?;
            if files.len() != touched.len() {
                return Err(internal("a rewritten file is not in the table's listing"));
            }
            Ok((removes, files))
        })
        .await
        .and_then(|r| r)
}

/// The sizes of the files `adds` adds.
fn sizes_of(adds: &[RecordBatch]) -> Result<Vec<u64>, KrishivError> {
    let mut sizes = Vec::new();
    for batch in adds {
        let column = batch
            .column_by_name("size")
            .and_then(|c| c.as_primitive_opt::<Int64Type>())
            .ok_or_else(|| internal("added files without a size"))?;
        sizes.extend(
            column
                .iter()
                .map(|s| s.and_then(|s| u64::try_from(s).ok()).unwrap_or(0)),
        );
    }
    Ok(sizes)
}

/// The units `keep` keeps, without deleted rows (those are rewritten anyway), whose Parquet
/// schema has a column that `table` no longer has.
async fn units_with_extra_columns(
    table: &DeltaTable,
    keep: &impl Fn(&ScanUnit) -> bool,
) -> Result<Vec<usize>, KrishivError> {
    let schema = table.snapshot().schema();
    let mapping = table.snapshot().table_configuration().column_mapping_mode();
    let mut reads: Vec<BoxFuture<'_, Result<Option<usize>, KrishivError>>> = Vec::new();
    for (i, unit) in table.units().iter().enumerate() {
        if unit.dv.has_vector() || !keep(unit) {
            continue;
        }
        let schema = &schema;
        // Boxed: the compiler cannot prove a stream that maps borrowed units to futures `Send`.
        reads.push(
            async move {
                let file = file_schema(table.engine(), unit).await?;
                let extra = file.fields().iter().any(|f| is_extra(f, schema, mapping));
                Ok(extra.then_some(i))
            }
            .boxed(),
        );
    }
    let mut extra: Vec<usize> = stream::iter(reads)
        .buffer_unordered(FOOTER_READS)
        .try_filter_map(|i| async move { Ok(i) })
        .try_collect()
        .await?;
    extra.sort_unstable();
    Ok(extra)
}

/// Whether the file's `field`, or a field nested in it, is not one of `table`'s, by physical name.
fn is_extra(field: &Field, table: &StructType, mapping: ColumnMappingMode) -> bool {
    table
        .fields()
        .find(|f| f.physical_name(mapping).eq_ignore_ascii_case(field.name()))
        .is_none_or(|f| nested_extra(field.data_type(), f.data_type(), mapping))
}

fn nested_extra(file: &ArrowType, table: &DataType, mapping: ColumnMappingMode) -> bool {
    match (file, table) {
        (ArrowType::Struct(fields), DataType::Struct(t)) => {
            fields.iter().any(|f| is_extra(f, t, mapping))
        }
        (
            ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::ListView(f),
            DataType::Array(t),
        ) => nested_extra(f.data_type(), t.element_type(), mapping),
        (ArrowType::Map(entries, _), DataType::Map(t)) => match entries.data_type() {
            ArrowType::Struct(kv) => kv
                .iter()
                .zip([t.key_type(), t.value_type()])
                .any(|(f, t)| nested_extra(f.data_type(), t, mapping)),
            _ => false,
        },
        _ => false,
    }
}

/// The Arrow form of the schema in `unit`'s Parquet footer.
async fn file_schema(engine: &DeltaEngine, unit: &ScanUnit) -> Result<Arc<Schema>, KrishivError> {
    use krishiv_io::{FileRef, MetadataNeeds, VersionToken};
    let url = engine
        .table_root()
        .join(&unit.path)
        .map_err(|e| internal(&format!("the Delta log names an unresolvable path: {e}")))?;
    let file = FileRef {
        store: engine.store().clone(),
        path: engine.root().confine(&url)?,
        size: unit.size,
        // Delta data files are never rewritten in place.
        version: VersionToken::Immutable,
        modified_micros: unit.modification_time.checked_mul(1000),
    };
    let format = crate::engine::columnar::format()?;
    let options = crate::engine::columnar::format_options()?;
    let meta = engine
        .io()
        .read_metadata(format.as_ref(), &file, MetadataNeeds::default(), &options)
        .await?;
    Ok(meta.schema())
}

/// The `spark.databricks.delta.optimize.*` confs (`DeltaSQLConf`), and those of the z-order.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Confs {
    min_file_size: u64,
    max_file_size: u64,
    /// `clustering.mergeStrategy.minCubeSize.threshold`.
    min_cube_size: u64,
    /// `clustering.mergeStrategy.minCubeSize.targetCubeSize`.
    target_cube_size: u64,
    max_deleted_ratio: f64,
    batch_size: Option<u64>,
    /// `zorder.checkStatsCollection.enabled`.
    check_stats: bool,
    /// `mdc.rangeId.max`: the ranges each `ZORDER BY` column is cut into.
    ranges: usize,
    /// `mdc.addNoise`: rows of one key may go to several files.
    noise: bool,
}

impl Confs {
    fn read(config: &Config) -> Result<Self, KrishivError> {
        const GIB: u64 = 1 << 30;
        let size_or = |name: &str, default: u64, rule: &str| -> Result<u64, KrishivError> {
            let Some((key, raw)) = conf(config, name) else {
                return Ok(default);
            };
            let value = raw
                .trim()
                .parse::<i64>()
                .map_err(|_| wrong_type(&key, raw, "long"))?;
            u64::try_from(value).map_err(|_| refused(key, raw.trim(), rule))
        };
        let size =
            |name: &str, default| size_or(name, default, &format!("{name} has to be positive"));
        let max_deleted_ratio = match conf(config, "maxDeletedRowsRatio") {
            None => 0.05,
            Some((key, raw)) => {
                let ratio = raw
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| wrong_type(&key, raw, "double"))?;
                if !(0.0..=1.0).contains(&ratio) {
                    let requirement = "maxDeletedRowsRatio must be in range [0.0, 1.0]";
                    return Err(refused(key, &format!("{ratio:?}"), requirement));
                }
                ratio
            }
        };
        let batch_size = match conf(config, "batchSize") {
            None => None,
            Some((key, raw)) => {
                let (sign, digits) = match raw.trim().strip_prefix('-') {
                    Some(rest) => ("-", rest),
                    None => ("", raw),
                };
                let bytes = parse_byte_size(digits)
                    .ok_or_else(|| wrong_type(&key, raw, "bytes in BYTE"))?;
                if bytes == 0 || !sign.is_empty() {
                    let shown = if bytes == 0 {
                        "0b".to_owned()
                    } else {
                        format!("{sign}{bytes}b")
                    };
                    return Err(refused(key, &shown, "batchSize has to be positive"));
                }
                Some(bytes)
            }
        };
        let ranges_key = format!("{MDC}rangeId.max");
        let ranges = match config.get_unregistered(&ranges_key) {
            None => 1000,
            Some(raw) => {
                let ranges = raw
                    .trim()
                    .parse::<i32>()
                    .map_err(|_| wrong_type(&ranges_key, raw, "int"))?;
                match usize::try_from(ranges) {
                    Ok(ranges) if ranges > 1 => ranges,
                    _ => {
                        let requirement = format!("'{ranges_key}' must be greater than 1");
                        return Err(refused(ranges_key, &ranges.to_string(), &requirement));
                    }
                }
            }
        };
        if flag(config, &format!("{MDC}sortWithinFiles"), false)? {
            return Err(KrishivUnsupportedFeature {
                feature: format!("{MDC}sortWithinFiles"),
            }
            .into());
        }
        Ok(Self {
            check_stats: flag(config, &format!("{CONF}{CHECK_STATS}"), true)?,
            ranges,
            noise: flag(config, &format!("{MDC}addNoise"), true)?,
            min_file_size: size("minFileSize", GIB)?,
            max_file_size: size("maxFileSize", GIB)?,
            // delta-spark derives both from the default of `maxFileSize`, not from its value.
            min_cube_size: size_or(
                "clustering.mergeStrategy.minCubeSize.threshold",
                100 * GIB,
                "the threshold must be >= 0",
            )?,
            target_cube_size: size_or(
                "clustering.mergeStrategy.minCubeSize.targetCubeSize",
                150 * GIB,
                "the target must be >= 0",
            )?,
            max_deleted_ratio,
            batch_size,
        })
    }
}

fn conf<'a>(config: &'a Config, name: &str) -> Option<(String, &'a str)> {
    let key = format!("{CONF}{name}");
    let value = config.get_unregistered(&key)?;
    Some((key, value))
}

fn flag(config: &Config, key: &str, default: bool) -> Result<bool, KrishivError> {
    match config.get_unregistered(key) {
        None => Ok(default),
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(wrong_type(key, raw, "boolean")),
        },
    }
}

fn wrong_type(key: &str, value: &str, conf_type: &str) -> KrishivError {
    InvalidConfValueTypeMismatch {
        conf_value: value.to_owned(),
        conf_name: key.to_owned(),
        conf_type: conf_type.to_owned(),
    }
    .into()
}

fn refused(conf_name: String, value: &str, requirement: &str) -> KrishivError {
    InvalidConfValueRequirement {
        conf_value: value.to_owned(),
        conf_requirement: requirement.to_owned(),
        conf_name,
    }
    .into()
}
