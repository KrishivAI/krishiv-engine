// SPDX-License-Identifier: Apache-2.0
//! [`IcebergTableProvider`]: an Iceberg snapshot as a table the executor reads
//! (P3-T026, PR-25a; design note §3.1). It adds a provider and one hook, not a
//! reader: the snapshot's data files are the file list of the existing
//! [`FileScan`] (Parquet, Spark's split planning), so morsels, prefetch, row
//! groups and runtime filters work as for any Parquet read.
//!
//! - **Columns by field id.** The table schema carries every Iceberg id
//!   ([`krishiv_io::FIELD_ID_KEY`]); files map by id
//!   ([`FieldMapping::FieldIdOr`]). A file with no id anywhere gets top-level
//!   positional ids 1..n, as Java's `ParquetSchemaUtil.addFallbackIds` (FC S4);
//!   with a name mapping (`schema.name-mapping.default`, PR-25c) such a file
//!   takes the ids the mapping gives its columns' names
//!   ([`WithoutFieldIds::Names`]), and an unmapped column is not read.
//! - **Identity partitions** are per-file constants from the manifest
//!   ([`FileConstants`]): they win over the file's column and fill a column the
//!   file lacks (FC S4). A column is constant when every data file's spec has an
//!   identity field on it (a top-level column); otherwise it is read from the
//!   files.
//! - **Deletes** (design note §3.2–3.3, PR-25b): assigned to the data files
//!   a built scan reads, after filter pruning, and read when its first batch
//!   is asked for ([`super::lazy`], PR-25d). Position delete files and
//!   deletion vectors become each data file's row selection
//!   ([`super::deletes`]), so deleted rows are never decoded. Equality delete
//!   files (PR-25c) are read into key sets, and the scan's source drops the
//!   rows whose key is in a set of their data file ([`super::eq_deletes`]).
//! - **Filters** prune data files by partition values and metrics through
//!   [`Pruner`] when the scan is built; every filter is still evaluated on the
//!   rows ([`FilterPushdown::Inexact`]).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow_schema::{FieldRef, SchemaRef};
use iceberg::spec::TableMetadata;
use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, ICEBERG_COMMIT_MAX_INTERVENING, ICEBERG_WRITE_MAX_OPEN_FILES,
    ICEBERG_WRITE_STATISTICS_ENABLED,
};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivIngestUnsupportedTable, KrishivUnsupportedFeature,
};
use krishiv_exec::mv_table::MvTarget;
use krishiv_exec::planner::{
    MetadataAnswer, MetadataQuestion, RowLevelOperation, RowLevelTable, TableCapabilities,
    TableIdentity, TablePartitioning, TableProvider, WriteClustering, WriteMode, WriteRequest,
};
use krishiv_exec::{
    FileScan, FilterPushdown, PushedFilter, ROW_FILE_COLUMN, ROW_POSITION_COLUMN, ScanPushdown,
    ScanPushdowns, Sink, Source, TakeRows,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::split::{FilePartition, SplitConfig};
use krishiv_io::{
    ColumnPath, FieldMapping, FileConstants, FileFormat, FileRef, FormatOptions, IcebergFiles,
    IoContext, NameMapping, PushdownExpr, RowFile, ScalarValue, ScanOptions, TakeRequest,
    TakeStream, WithoutFieldIds,
};
use krishiv_memory::MemoryPool;
use krishiv_optimizer::TableStats;

use super::append::{MAIN_BRANCH, tag_target};
use super::commit::CommitTable;
use super::eq_deletes::{self, EqProjection, FILE_ORDINAL};
use super::lazy::{
    self, DeleteEnv, DeleteSource, DeleteState, LazySelections, Locate, ScanTask, locate_in,
};
use super::lineage::{self, LineageSource, LineageSplit};
use super::read_format;
use super::scan::snapshot_refs;
use super::sink::{IcebergWriteSink, WriteTarget};
use super::statistics_file::enabled as statistics_enabled;
use super::table::IcebergTable;
use super::types::scan_schema;
use super::write::{DEFAULT_MAX_OPEN_FILES, IcebergClustering};
use crate::plan::deletes::DeleteIndex;
use crate::plan::snapshot::time_travel_error;
use crate::plan::{
    DataFileEntry, FileScanTask, PartitionValue, PruneOptions, Pruner, ScanPlan, TableSnapshot,
    Transform, VersionSpec, WriterMetrics, decode,
};
use crate::rest_plan::ServerPlan;
use futures::future::BoxFuture;

/// The table property naming a name mapping for files without field ids.
const NAME_MAPPING: &str = "schema.name-mapping.default";

/// Whether a write clusters its rows by partition before the writers, from the
/// `distribution-mode` write option, else the table's `write.distribution-mode`.
/// `range` clusters like `hash`; no sort is added.
fn hash_distribution(
    options: &BTreeMap<String, String>,
    properties: &HashMap<String, String>,
) -> Result<bool, KrishivError> {
    let mode = options
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("distribution-mode"))
        .map(|(_, value)| value)
        .or_else(|| properties.get("write.distribution-mode"));
    match mode.map(|mode| mode.to_ascii_lowercase()).as_deref() {
        None | Some("hash" | "range") => Ok(true),
        Some("none") => Ok(false),
        Some(other) => Err(unsupported(format!("write distribution mode {other}"))),
    }
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The branch a write goes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteBranch {
    /// A branch the statement names (`t.branch_b`): it must exist.
    Existing(String),
    /// A branch a write option or `spark.wap.branch` names: the write makes it
    /// from the table's current snapshot when the table does not have it.
    OrNew(String),
}

impl WriteBranch {
    /// The branch's name.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Existing(name) | Self::OrNew(name) => name,
        }
    }
}

/// Where a write to `branch` of `table` goes, with the limits of `config`.
fn write_target(
    table: &IcebergTable,
    committer: &Arc<dyn CommitTable>,
    branch: String,
    config: &Config,
) -> WriteTarget {
    let count = |entry: &ConfigEntry| {
        config
            .get(entry)
            .and_then(ConfigValue::as_int)
            .and_then(|n| usize::try_from(n).ok())
    };
    let statistics = config
        .get(&ICEBERG_WRITE_STATISTICS_ENABLED)
        .and_then(ConfigValue::as_bool)
        .or_else(|| {
            ICEBERG_WRITE_STATISTICS_ENABLED
                .default
                .as_ref()
                .and_then(ConfigValue::as_bool)
        })
        .unwrap_or(false);
    let base = table.table.metadata();
    WriteTarget {
        committer: Arc::clone(committer),
        branch,
        statistics: statistics_enabled(statistics, base.properties()),
        base: base.clone(),
        registered: table.registered.clone(),
        file_io: table.table.file_io().clone(),
        max_metadata_bytes: table.max_metadata_bytes,
        max_open_files: count(&ICEBERG_WRITE_MAX_OPEN_FILES).unwrap_or(DEFAULT_MAX_OPEN_FILES),
        max_intervening: count(&ICEBERG_COMMIT_MAX_INTERVENING)
            .unwrap_or(super::validate::DEFAULT_MAX_INTERVENING),
    }
}

/// An Iceberg table pinned at one snapshot, read by the executor (see the
/// module docs).
#[derive(Debug, Clone)]
pub struct IcebergTableProvider {
    scan: Arc<IcebergScan>,
    /// Where an append goes: set when the table has a committer and the
    /// provider reads its current state ([`super::sink`]).
    write: Option<Arc<WriteTarget>>,
    /// The branch or tag the snapshot was found by, when it was found by one.
    reference: Option<String>,
    /// The table's root, as its metadata has it.
    location: String,
    /// Set with `write`: what opens another snapshot of the same table.
    source: Option<Arc<SnapshotSource>>,
}

/// The table, settings and drivers a provider was opened with.
#[derive(Debug)]
pub(super) struct SnapshotSource {
    table: IcebergTable,
    config: Config,
    worker_slots: u64,
}

impl SnapshotSource {
    /// The provider of snapshot `id` of `metadata`, a load of the table that holds it.
    ///
    /// # Errors
    /// As [`IcebergTableProvider::open`].
    pub(super) async fn open(
        &self,
        metadata: TableMetadata,
        id: i64,
    ) -> Result<IcebergTableProvider, KrishivError> {
        let table = self.table.at_metadata(metadata)?;
        IcebergTableProvider::open(
            &table,
            &VersionSpec::Id(id),
            &self.config,
            self.worker_slots,
        )
        .await
    }
}

/// Who chose the files of a scan.
#[derive(Clone, Copy)]
enum Planner {
    /// Krishiv, from the snapshot's manifests.
    Krishiv,
    /// The REST catalog: the snapshot's own statistics may count other files.
    Catalog,
}

/// The branch or tag a read of `version` names. The current snapshot is `main`'s
/// by the spec; one found by id or time may be on no branch.
fn reference_of(version: &VersionSpec, snapshot: &TableSnapshot) -> Option<String> {
    match version {
        VersionSpec::Ref(name) | VersionSpec::Branch(name) => Some(name.clone()),
        VersionSpec::Current => snapshot.snapshot_id.map(|_| MAIN_BRANCH.to_owned()),
        VersionSpec::Id(_) | VersionSpec::IdWithSchema { .. } | VersionSpec::TimestampMicros(_) => {
            None
        }
    }
}

impl IcebergTableProvider {
    /// The provider of `table` at `version`: resolves the snapshot, plans its
    /// data files (reading the manifest list and manifests through the
    /// table's storage) and builds the scan. Splits follow `config`
    /// (`spark.sql.files.maxPartitionBytes`, ...) over `worker_slots` drivers.
    ///
    /// # Errors
    /// The time-travel errors of [`IcebergTable::snapshot`]; the planning
    /// errors of [`IcebergTable::plan`] (`KRISHIV_ICEBERG_INVALID_DELETES` for
    /// two DVs of one data file); `KRISHIV_UNSUPPORTED_FEATURE` for a data file
    /// that is not Parquet; `INTERNAL_ERROR` for a partition value that does
    /// not decode. Deletes are assigned and read, and the deletes and
    /// mixed-spec identity columns that cannot be applied refused, by the
    /// scans that read the files they concern (see the module docs).
    pub async fn open(
        table: &IcebergTable,
        version: &VersionSpec,
        config: &Config,
        worker_slots: u64,
    ) -> Result<Self, KrishivError> {
        let snapshot = table.snapshot(version)?;
        let reference = reference_of(version, &snapshot);
        let (plan, index) = table.plan_files(&snapshot).await?;
        let mut provider = Self::from_plan(
            table,
            snapshot,
            plan,
            index,
            config,
            worker_slots,
            Planner::Krishiv,
        )?;
        provider.reference = reference;
        // A time-travelled read is not a write target.
        if let (Some(committer), VersionSpec::Current) = (&table.committer, version) {
            let base = table.table.metadata();
            provider.source = Some(Arc::new(SnapshotSource {
                table: table.at_metadata(base.clone())?,
                config: config.clone(),
                worker_slots,
            }));
            provider.write = Some(Arc::new(write_target(
                table,
                committer,
                MAIN_BRANCH.to_owned(),
                config,
            )));
        }
        Ok(provider)
    }

    /// The provider of `table` at `version` over the files its REST catalog
    /// planned ([`ServerPlan::fetch`], for the same snapshot): no manifest is
    /// read, and the table is not a write target. The snapshot's summary and
    /// its Puffin statistics are not used, for no answer and no estimate: the
    /// catalog may plan fewer files than the snapshot has.
    ///
    /// # Errors
    /// As [`IcebergTableProvider::open`], without those of the manifests;
    /// `INTERNAL_ERROR` for a plan of another snapshot.
    pub fn open_planned(
        table: &IcebergTable,
        version: &VersionSpec,
        planned: ServerPlan,
        config: &Config,
        worker_slots: u64,
    ) -> Result<Self, KrishivError> {
        let snapshot = table.snapshot(version)?;
        if planned.snapshot_id != snapshot.snapshot_id {
            return Err(internal(format!(
                "the catalog's plan is for the snapshot {:?}, the read for {:?}",
                planned.snapshot_id, snapshot.snapshot_id
            )));
        }
        let reference = reference_of(version, &snapshot);
        let mut provider = Self::from_plan(
            table,
            snapshot,
            planned.plan,
            planned.index,
            config,
            worker_slots,
            Planner::Catalog,
        )?;
        provider.reference = reference;
        Ok(provider)
    }

    /// The provider of a write to `branch` of `table`: it reads the state the
    /// write starts from (the branch's snapshot with the table's current
    /// schema) and appends to the branch. For a branch the write may make, that
    /// state is the table's current one, as Iceberg starts such a branch from
    /// the current snapshot. The branch itself is made by the commit. `main` is
    /// the table as [`IcebergTableProvider::open`] reads it at
    /// [`VersionSpec::Current`].
    ///
    /// # Errors
    /// `KRISHIV_TIME_TRAVEL_NOT_FOUND` for a branch that must exist and does
    /// not; `KRISHIV_UNSUPPORTED_FEATURE` for a tag; otherwise those of
    /// [`IcebergTableProvider::open`].
    pub async fn open_branch(
        table: &IcebergTable,
        branch: &WriteBranch,
        config: &Config,
        worker_slots: u64,
    ) -> Result<Self, KrishivError> {
        let name = branch.name();
        let version = if name == MAIN_BRANCH {
            VersionSpec::Current
        } else {
            match (snapshot_refs(table.table.metadata())?.get(name), branch) {
                (Some(r), _) if r.is_branch() => VersionSpec::Branch(name.to_owned()),
                (Some(_), _) => return Err(tag_target(name)),
                (None, WriteBranch::OrNew(_)) => VersionSpec::Current,
                (None, WriteBranch::Existing(_)) => {
                    return Err(time_travel_error(format!(
                        "Cannot use branch (does not exist): {name}"
                    )));
                }
            }
        };
        let mut provider = Self::open(table, &version, config, worker_slots).await?;
        provider.write = table
            .committer
            .as_ref()
            .map(|c| Arc::new(write_target(table, c, name.to_owned(), config)));
        Ok(provider)
    }

    /// The provider of `snapshot`'s planned files.
    fn from_plan(
        table: &IcebergTable,
        snapshot: TableSnapshot,
        plan: ScanPlan,
        index: DeleteIndex,
        config: &Config,
        worker_slots: u64,
        planner: Planner,
    ) -> Result<Self, KrishivError> {
        let schema = table
            .table
            .metadata()
            .schema_by_id(snapshot.schema_id)
            .ok_or_else(|| {
                internal(format!(
                    "the table metadata has no schema {}",
                    snapshot.schema_id
                ))
            })?;
        let arrow = scan_schema(schema)?;
        let name_mapping = table
            .table
            .metadata()
            .properties()
            .get(NAME_MAPPING)
            .map(|text| super::types::parse_name_mapping(text))
            .transpose()?;
        let locate = locate_in(&table.registered);
        let metrics = table.writer_metrics(&snapshot);
        let ndv = match (planner, snapshot.snapshot_id) {
            (Planner::Krishiv, Some(id)) => {
                super::puffin_stats::ndv_by_field(table.table.metadata(), id)
            }
            _ => HashMap::new(),
        };
        let scan = IcebergScan::new(
            snapshot,
            plan,
            index,
            arrow,
            name_mapping,
            // The sources of the scan read after the registration may be gone: their I/O keeps its paths, and
            // with them the store that vended credentials were registered as.
            table
                .registered
                .io
                .keeping(Arc::clone(&table.registered.paths)),
            locate,
            config,
            worker_slots,
            metrics,
            ndv,
        )?;
        Ok(Self {
            scan: Arc::new(scan),
            write: None,
            reference: None,
            location: table.table.metadata().location().to_owned(),
            source: None,
        })
    }

    /// The snapshot read and its schema.
    #[must_use]
    pub fn snapshot(&self) -> &TableSnapshot {
        &self.scan.snapshot
    }

    /// The data files read, in plan order.
    #[must_use]
    pub fn files(&self) -> &[FileRef] {
        &self.scan.files
    }

    /// The table's scan with the v3 row lineage columns `_row_id` and
    /// `_last_updated_sequence_number` after the table's columns
    /// ([`super::lineage`]): what a copy-on-write rewrite reads, so the rows
    /// it moves keep their lineage (design note §8 item 3). Deletes apply
    /// before the values are derived. A scan that asks for neither column
    /// reads as [`TableProvider::scan`] does.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` on a format v1 or v2 table and when the
    /// table has a column named like either lineage column.
    #[cfg(test)]
    pub(crate) fn lineage_scan(&self) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        lineage::check_table(self.scan.snapshot.format_version, &self.scan.parts.table)?;
        Ok(Arc::new(self.scan.with_lineage()) as Arc<dyn ScanPushdown>)
    }

    /// The scan a row-level statement reads (`row_level.rs`): the table's
    /// scan, or with `lineage` its lineage scan; restricted to `files` (values
    /// of `_krishiv_row_file`) when given.
    ///
    /// It reads with `ignoreCorruptFiles` and `ignoreMissingFiles` off: the commit removes
    /// the files the statement read, so a skipped file would lose its rows.
    ///
    /// # Errors
    /// [`Self::lineage_scan`]'s; `INTERNAL_ERROR` for a file value that does
    /// not decode or a file the snapshot does not hold.
    pub(super) fn row_level_scan(
        &self,
        lineage: bool,
        files: Option<&[Vec<u8>]>,
    ) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        let mut scan = (*self.scan).clone();
        scan.parts.scan_options.ignore_corrupt_files = false;
        scan.parts.scan_options.ignore_missing_files = false;
        scan.base = scan.parts.file_scan(scan.files.to_vec());
        scan.planned = Arc::default();
        let scan = if lineage {
            lineage::check_table(scan.snapshot.format_version, &scan.parts.table)?;
            scan.with_lineage()
        } else {
            scan
        };
        let scan = match files {
            None => scan,
            Some(files) => scan.restricted(&self.ordinals_of(files)?),
        };
        Ok(Arc::new(scan))
    }

    /// The provider of `snapshot`'s files read under `snapshot`'s schema fields, which may be
    /// another snapshot's (the changelog reads both sides of a range under one schema).
    ///
    /// # Errors
    /// As [`Self::open`].
    pub(super) async fn open_snapshot(
        table: &IcebergTable,
        snapshot: TableSnapshot,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        let (plan, index) = table.plan_files(&snapshot).await?;
        Self::from_plan(table, snapshot, plan, index, config, 1, Planner::Krishiv)
    }

    /// The provider of `files` alone, whole, under `snapshot`'s schema fields: no manifest is
    /// read. For files whose deletes are known to be none.
    ///
    /// # Errors
    /// As [`Self::open`], planning apart.
    pub(super) fn of_files(
        table: &IcebergTable,
        snapshot: TableSnapshot,
        files: Vec<Arc<DataFileEntry>>,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        let index = DeleteIndex::new(&[], &snapshot.partition_specs)?;
        let plan = ScanPlan {
            snapshot_id: snapshot.snapshot_id,
            tasks: files
                .into_iter()
                .map(|file| FileScanTask {
                    file,
                    residual: None,
                    deletes: Arc::default(),
                })
                .collect(),
            ..ScanPlan::default()
        };
        Self::from_plan(table, snapshot, plan, index, config, 1, Planner::Krishiv)
    }

    /// The scan of the one data file at the Iceberg path `path`, its deletes applied.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a file the snapshot does not hold.
    pub(super) fn file_scan_of(&self, path: &str) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        self.files_scan_of(&[path])
    }

    /// One scan of the data files at the Iceberg paths `paths`, their deletes applied.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a file the snapshot does not hold.
    pub(super) fn files_scan_of(
        &self,
        paths: &[&str],
    ) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        Ok(Arc::new(self.scan.restricted(&self.ordinals_at(paths)?)))
    }

    /// The rows of the data files at the Iceberg paths `paths` that equality deletes delete and
    /// no position delete or deletion vector does, as batches of the file's ordinal
    /// ([`Self::entry_at`], `INT`) and the row's position (`BIGINT`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a file the snapshot does not hold; the delete assignment's and the
    /// equality columns' errors.
    pub(super) fn equality_deleted_rows(
        &self,
        paths: &[&str],
    ) -> krishiv_exec::Result<Arc<dyn Source>> {
        self.scan
            .restricted(&self.ordinals_at(paths)?)
            .build_equality_deleted()
    }

    /// The data file of an ordinal of [`Self::equality_deleted_rows`].
    pub(super) fn entry_at(&self, ordinal: usize) -> Option<&Arc<DataFileEntry>> {
        self.scan.entries.get(ordinal)
    }

    /// The ordinals of the data files at the Iceberg paths `paths`, sorted.
    fn ordinals_at(&self, paths: &[&str]) -> Result<Vec<usize>, KrishivError> {
        let mut ordinals = paths
            .iter()
            .map(|path| {
                let file = (self.scan.env.locate)(path)?;
                self.scan
                    .ordinals
                    .get(&file_key(&file))
                    .copied()
                    .ok_or_else(|| internal(format!("the snapshot holds no data file {path}")))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        ordinals.sort_unstable();
        ordinals.dedup();
        Ok(ordinals)
    }

    /// The snapshot's entries of `files` (values of `_krishiv_row_file`), in
    /// plan order, each with the deletes that apply to it.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a value that does not decode or a file the
    /// snapshot does not hold; the delete assignment's errors.
    pub(super) fn touched(
        &self,
        files: &[Vec<u8>],
    ) -> Result<Vec<(Arc<DataFileEntry>, crate::plan::TaskDeletes)>, KrishivError> {
        self.ordinals_of(files)?
            .into_iter()
            .map(|i| {
                let e = Arc::clone(&self.scan.entries[i]);
                let d = self.scan.index.for_data_file(&e)?;
                Ok((e, d))
            })
            .collect()
    }

    /// Every live data file of the pinned snapshot as a `rewrite_data_files` candidate, with the
    /// `_krishiv_row_file` value that restricts a [`Self::row_level_scan`] to it. `default_spec`
    /// is the table's default partition spec id. With a `filter`, only the files whose partition
    /// and metrics may hold a row it keeps (Java's `scan.filter`).
    ///
    /// # Errors
    /// The delete assignment's errors.
    pub(super) fn rewrite_candidates(
        &self,
        default_spec: i32,
        filter: Option<&PushdownExpr>,
    ) -> Result<Vec<(super::maintenance::rewrite_plan::CandidateFile, Vec<u8>)>, KrishivError> {
        use crate::plan::PartitionValue;
        let mut out = Vec::with_capacity(self.scan.entries.len());
        let pruner = filter.map(|expr| {
            Pruner::new(
                expr,
                &self.scan.snapshot.fields,
                &self.scan.snapshot.partition_specs,
                PruneOptions::default(),
            )
            .with_metrics(&self.scan.metrics)
        });
        for (e, f) in self.scan.entries.iter().zip(self.scan.files.iter()) {
            if pruner.as_ref().is_some_and(|p| !p.file_may_match(&e.file)) {
                continue;
            }
            let d = self.scan.index.for_data_file(e)?;
            // Java's `ContentFileUtil.isFileScoped`: named explicitly or by equal path bounds
            // (how Spark's and Krishiv's v2 position delete files name theirs).
            let file_scoped = |x: &Arc<crate::plan::DeleteFileEntry>| {
                crate::plan::deletes::referenced_data_file(x).is_some()
            };
            let dv = d.deletion_vector.iter();
            let scoped: u64 = dv
                .chain(d.position_deletes.iter().filter(|x| file_scoped(x)))
                .map(|x| x.entry.file.record_count)
                .sum();
            let partition = e
                .file
                .partition
                .iter()
                .map(|v| match v {
                    PartitionValue::Null => "null".to_owned(),
                    PartitionValue::Value(b) => format!("v{b:?}"),
                    PartitionValue::Unreadable => "unreadable".to_owned(),
                })
                .collect();
            let saturate = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
            out.push((
                super::maintenance::rewrite_plan::CandidateFile {
                    path: e.file.path.clone(),
                    partition,
                    default_spec: e.file.spec_id == default_spec,
                    length: saturate(e.file.size),
                    record_count: saturate(e.file.record_count),
                    delete_files: d.position_deletes.len()
                        + d.equality_deletes.len()
                        + usize::from(d.deletion_vector.is_some()),
                    file_scoped_deleted_records: saturate(scoped),
                },
                RowFile::encode(f),
            ));
        }
        Ok(out)
    }

    /// The scan's ordinals of `files`, sorted, each once.
    fn ordinals_of(&self, files: &[Vec<u8>]) -> Result<Vec<usize>, KrishivError> {
        let mut out = Vec::with_capacity(files.len());
        for bytes in files {
            let f = RowFile::decode(bytes)?;
            let i = *self
                .scan
                .ordinals
                .get(&file_key(&f))
                .ok_or_else(|| lazy::unknown_file(&f))?;
            out.push(i);
        }
        out.sort_unstable();
        out.dedup();
        Ok(out)
    }

    /// The I/O and file lookup the scan's deletes are read with (a
    /// merge-on-read write reads the deletes it absorbs through them).
    pub(super) fn delete_io(&self) -> (krishiv_io::IoContext, super::lazy::Locate) {
        (self.scan.env.io.clone(), Arc::clone(&self.scan.env.locate))
    }

    /// This provider committing to `target` (the MV sink's incremental MERGE: the snapshot its
    /// ref's head names, with the metadata loaded for the commit, `mv_delta.rs`).
    pub(super) fn with_write_target(mut self, target: Arc<WriteTarget>) -> Self {
        self.write = Some(target);
        self
    }

    /// What opens another snapshot of a provider that has a write target.
    pub(super) fn snapshot_source(&self) -> Option<&Arc<SnapshotSource>> {
        self.source.as_ref()
    }

    /// Where an append or a row-level change of this provider commits, when it is a write target.
    pub(super) fn write_target(&self) -> Option<&Arc<WriteTarget>> {
        self.write.as_ref()
    }

    /// The pinned snapshot's live data files, as its scan plans them.
    pub(super) fn pinned_files(&self) -> impl Iterator<Item = &crate::plan::ContentFile> {
        self.scan.entries.iter().map(|e| &e.file)
    }

    /// The columns read from the manifests' identity-partition values instead
    /// of the files.
    #[must_use]
    pub fn constant_columns(&self) -> Vec<String> {
        self.scan
            .parts
            .constant_columns
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }
}

#[cfg(test)]
impl IcebergTableProvider {
    /// [`Self::open`] with the snapshot and its planned files changed by
    /// `edit` first (states iceberg-rust's writers cannot produce); the
    /// delete index is built from the edited plan.
    pub(super) async fn open_edited(
        table: &IcebergTable,
        edit: impl FnOnce(&mut TableSnapshot, &mut ScanPlan),
    ) -> Result<Self, KrishivError> {
        let mut snapshot = table.snapshot(&VersionSpec::Current)?;
        let (mut plan, _) = table.plan_files(&snapshot).await?;
        edit(&mut snapshot, &mut plan);
        let metrics = table.writer_metrics(&snapshot);
        let index = DeleteIndex::new(&plan.delete_files, &snapshot.partition_specs)?
            .with_fields(&snapshot.fields, &metrics);
        Self::from_plan(
            table,
            snapshot,
            plan,
            index,
            &Config::new(),
            4,
            Planner::Krishiv,
        )
    }

    /// How many files a scan with the pushed filter `expr` opens.
    pub(super) fn files_read(&self, expr: PushdownExpr) -> usize {
        self.scan.pruned(&[expr]).files().len()
    }
}

#[cfg(test)]
impl IcebergTableProvider {
    /// How many splits the file scan of the lineage scan plans.
    pub(super) fn lineage_splits(&self) -> usize {
        self.scan
            .with_lineage()
            .base
            .source(ScanPushdowns::default())
            .map_or(0, |s| s.partitions().len())
    }
}

#[cfg(test)]
impl IcebergTableProvider {
    /// The pushdowns the inner file scan of an equality-delete scan gets for
    /// `p` (`None`: the scan has no equality deletes).
    pub(super) fn equality_inner_pushdowns(&self, p: ScanPushdowns) -> Option<ScanPushdowns> {
        self.scan.parts.ordinal.as_ref()?;
        let columns = eq_deletes::equality_columns(
            &self.scan.snapshot.fields,
            self.scan.index.equality_files(),
        )
        .ok()?;
        Some(self.scan.with_equality_columns(p, &columns).0)
    }
}

#[cfg(test)]
impl IcebergTableProvider {
    /// The delete state of a scan of every file, loading into `pool`.
    pub(super) fn delete_state(
        &self,
        pool: &Arc<dyn krishiv_memory::MemoryPool>,
    ) -> Option<Arc<DeleteState>> {
        let planned = self.scan.planned(&[]).ok()?;
        let state = DeleteState::new(Arc::clone(&self.scan.env), planned.tasks.clone());
        state.set_pool(pool);
        Some(Arc::new(state))
    }
}

impl IcebergTableProvider {
    /// The sink that appends a streaming query's rows to this table.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a table opened read-only, and for one opened at a branch
    /// other than `main`, the only one the sink commits to.
    pub fn stream_sink(
        &self,
        options: super::stream_sink::StreamSinkOptions,
    ) -> std::result::Result<
        super::stream_sink::IcebergStreamSink,
        krishiv_common::error::KrishivError,
    > {
        // First: a table opened at a branch has no `source` either.
        if let Some(write) = self.write.as_ref().filter(|w| w.branch != MAIN_BRANCH) {
            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: format!(
                    "a streaming write into the branch {} of an Iceberg table",
                    write.branch
                ),
            }
            .into());
        }
        let (Some(_), Some(source)) = (self.write.as_ref(), self.source.as_ref()) else {
            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: "a streaming write into an Iceberg table opened read-only".to_owned(),
            }
            .into());
        };
        source.table.stream_sink(options)
    }
}

impl TableProvider for IcebergTableProvider {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::clone(&self.scan) as Arc<dyn ScanPushdown>)
    }

    fn identity(&self) -> Option<TableIdentity> {
        let snapshot = &self.scan.snapshot;
        let mut id = TableIdentity::of_format("iceberg");
        id.table_uuid = Some(snapshot.table_uuid.clone());
        id.snapshot_id = snapshot.snapshot_id.map(|s| s.to_string());
        id.reference.clone_from(&self.reference);
        id.location = Some(self.location.clone());
        Some(id)
    }

    /// From the manifests (`stats.rs`), worked out once.
    fn statistics(&self) -> Option<TableStats> {
        let s = &self.scan;
        Some(
            s.stats
                .get_or_init(|| {
                    super::stats::table_stats(
                        &s.entries,
                        &s.index,
                        &s.snapshot.fields,
                        &s.metrics,
                        &s.ndv,
                    )
                })
                .clone(),
        )
    }

    fn scan_units(&self) -> Option<u64> {
        Some(super::stats::scan_units(&self.scan.entries))
    }

    /// Every format counts its rows without a column (row groups, stripes and
    /// Avro blocks declare them). With a delete file the scan keeps a column, as it does when a file needs the
    /// mixed-spec check.
    fn reads_rows_without_columns(&self) -> bool {
        let s = &self.scan;
        s.index.is_empty() && !s.entries.iter().any(|e| s.env.needs_mixed_check(e))
    }

    /// From the manifests (`metadata_answer.rs`), unless the snapshot has a
    /// delete file or a scan may skip files.
    fn answer(&self, question: &MetadataQuestion) -> Option<MetadataAnswer> {
        let s = &self.scan;
        let options = &s.parts.scan_options;
        if options.ignore_corrupt_files || options.ignore_missing_files || !s.index.is_empty() {
            return None;
        }
        super::metadata_answer::Manifests {
            entries: &s.entries,
            files: &s.files,
            fields: &s.snapshot.fields,
            partitions: &s.parts.constant_columns,
            constants: &s.parts.constants,
            mixed: &s.env.mixed,
        }
        .answer(question)
    }

    /// `BATCH_WRITE`, `TRUNCATE`, `OVERWRITE_BY_FILTER` and
    /// `OVERWRITE_DYNAMIC` (as Iceberg's `SparkTable`) when the table has a
    /// committer and the provider reads its current state; else none.
    /// Push ingest only on `main`: its marks belong to the whole table, and the
    /// sink refuses them on another branch.
    fn capabilities(&self) -> TableCapabilities {
        let mut caps = TableCapabilities::default();
        let writes = self.write.is_some();
        caps.batch_write = writes;
        caps.truncate = writes;
        caps.overwrite_by_filter = writes;
        caps.overwrite_dynamic = writes;
        caps.ingest_marks = self.write.as_ref().is_some_and(|w| w.branch == MAIN_BRANCH);
        caps
    }

    /// The table's current default partition spec, for a table that can be
    /// written. Transforms (`bucket(4, id)`) and `void` name no column a
    /// `PARTITION` clause may set.
    fn partitioning(&self) -> Option<TablePartitioning> {
        let base = &self.write.as_ref()?.base;
        let schema = base.current_schema();
        let fields = base.default_partition_spec().fields();
        Some(TablePartitioning {
            identity: fields
                .iter()
                .filter(|f| f.transform == iceberg::spec::Transform::Identity)
                .filter_map(|f| schema.name_by_field_id(f.source_id))
                .map(str::to_owned)
                .collect(),
        })
    }

    /// The stream's mark in the metadata a write starts from.
    fn ingest_mark<'a>(&'a self, stream: &'a str) -> krishiv_exec::planner::HeldMark<'a> {
        let held = match &self.write {
            Some(target) => super::append::held_ingest_mark(&target.base, stream),
            None => Err(KrishivIngestUnsupportedTable {
                table_name: "the Iceberg table, opened without a way to commit".to_owned(),
            }
            .into()),
        };
        Box::pin(std::future::ready(held))
    }

    /// A copy-on-write row-level table (`row_level.rs`) when the provider
    /// can write (a committer, the current version).
    fn row_level(&self, op: RowLevelOperation) -> Option<Arc<dyn RowLevelTable>> {
        self.write.as_ref()?;
        Some(Arc::new(super::row_level::IcebergRowLevel::new(
            self.clone(),
            op,
        )))
    }

    fn mv_sink(
        &self,
        ref_name: &str,
        pool: Arc<dyn MemoryPool>,
    ) -> krishiv_exec::Result<Option<MvTarget>> {
        let (Some(_), Some(source)) = (self.write.as_ref(), self.source.as_ref()) else {
            return Ok(None);
        };
        let table_id = source.table.table.metadata().uuid().to_string();
        let sink = source.table.mv_sink(ref_name, pool)?;
        Ok(sink.map(|sink| MvTarget {
            table_id,
            sink: Arc::new(sink),
        }))
    }

    fn write_clustering(
        &self,
        request: &WriteRequest,
    ) -> krishiv_exec::Result<Option<Arc<dyn WriteClustering>>> {
        let Some(target) = &self.write else {
            return Ok(None);
        };
        if !hash_distribution(&request.options, target.base.properties())? {
            return Ok(None);
        }
        Ok(IcebergClustering::new(&target.base)?.map(|c| Arc::new(c) as Arc<dyn WriteClustering>))
    }

    /// The append sink (`sink.rs`) or an overwrite's (`overwrite.rs`),
    /// committing when it finalizes.
    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        let target = self
            .write
            .as_ref()
            .ok_or_else(|| internal("a write capability without a target".to_owned()))?;
        if request.mode == WriteMode::Append {
            return Ok(Arc::new(IcebergWriteSink::try_new(
                Arc::clone(target),
                request,
            )?));
        }
        Ok(Arc::new(super::overwrite::sink(
            Arc::clone(target),
            request,
        )?))
    }
}

/// The scan factory of an [`IcebergTableProvider`]: a [`FileScan`] over the
/// snapshot's data files that prunes them by the pushed filters when built,
/// and assigns the deletes of the files it reads ([`super::lazy`]).
#[derive(Clone)]
struct IcebergScan {
    snapshot: Arc<TableSnapshot>,
    /// The files, aligned with `entries`.
    files: Arc<[FileRef]>,
    entries: Arc<[Arc<DataFileEntry>]>,
    /// Each file's index in `files`, by store and path.
    ordinals: Arc<HashMap<(String, String), usize>>,
    /// The snapshot's delete files, assigned when a scan is built.
    index: Arc<DeleteIndex>,
    /// What the deletes of a built scan are loaded with.
    env: Arc<DeleteEnv>,
    mapping: FieldMapping,
    /// The writers' metrics modes, for pruning by file metrics.
    metrics: Arc<WriterMetrics>,
    parts: ScanParts,
    /// The scan over every file (or a distributed task's given splits).
    base: FileScan,
    /// Whether `build` prunes files (not for given splits).
    prune: bool,
    /// The distinct count of each column with a Theta blob in the pinned snapshot's statistics file.
    ndv: Arc<HashMap<i32, u64>>,
    /// The table's statistics, once asked for.
    stats: Arc<OnceLock<TableStats>>,
    /// The last filter list planned and its plan ([`Planned`]): `explain`
    /// and `build` of one scan share it, as do the scans of later queries
    /// with the same filters.
    planned: Arc<Mutex<Option<PlanMemo>>>,
}

/// A filter list and its [`Planned`].
type PlanMemo = (Vec<PushdownExpr>, Arc<Planned>);

/// A scan's files after pruning by its pushed filters, with the deletes that
/// apply to them (review 25d S2: worked out once per filter list).
struct Planned {
    scan: FileScan,
    /// The files with deletes or that need the mixed-spec check.
    tasks: Vec<ScanTask>,
    /// The equality columns `tasks` need read.
    columns: Vec<ColumnPath>,
    /// The delete files of `tasks` by kind (position, DV, equality), each
    /// counted once.
    counts: [usize; 3],
}

impl fmt::Debug for IcebergScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergScan")
            .field("snapshot_id", &self.snapshot.snapshot_id)
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

/// A file's key in [`IcebergScan::ordinals`].
fn file_key(f: &FileRef) -> (String, String) {
    // The store's location, not its registry key: a key with a `#` suffix (a credential scope's
    // nonce) differs between two opens of one table, and a rewrite plans on one and reads on the
    // next.
    let key = f.store.key();
    let location = key.split_once('#').map_or(key, |(location, _)| location);
    (location.to_owned(), f.path.as_ref().to_owned())
}

impl IcebergScan {
    #[expect(
        clippy::too_many_arguments,
        reason = "one private constructor of the provider's parts"
    )]
    fn new(
        snapshot: TableSnapshot,
        plan: ScanPlan,
        index: DeleteIndex,
        table: SchemaRef,
        name_mapping: Option<NameMapping>,
        io: IoContext,
        locate: Locate,
        config: &Config,
        worker_slots: u64,
        metrics: WriterMetrics,
        ndv: HashMap<i32, u64>,
    ) -> Result<Self, KrishivError> {
        let any_equality = index.has_equality_deletes();
        let entries: Vec<Arc<DataFileEntry>> = plan.tasks.into_iter().map(|t| t.file).collect();
        let mut files = Vec::with_capacity(entries.len());
        let mut ordinals = HashMap::with_capacity(entries.len());
        let mut kinds = Vec::with_capacity(entries.len());
        for (i, e) in entries.iter().enumerate() {
            let kind = read_format::kind_of(&e.file, "data files")?;
            let mut f = locate(&e.file.path)?;
            f.size = e.file.size;
            kinds.push((f.store.clone(), f.path.clone(), kind));
            ordinals.insert(file_key(&f), i);
            files.push(f);
        }
        let (constant_columns, mut constants) = constants(&snapshot, &table, &entries, &files)?;
        // With equality deletes every file also carries its index in the
        // scan, the key the deletes' source finds its sets by.
        let ordinal = if any_equality {
            let mut with_ordinal = FileConstants::new();
            for (i, f) in files.iter().enumerate() {
                let i = i32::try_from(i)
                    .map_err(|_| unsupported("more than 2^31 data files in a scan".to_owned()))?;
                let mut values = constants
                    .get(&f.store, &f.path)
                    .map(<[_]>::to_vec)
                    .unwrap_or_default();
                values.push(ScalarValue::Int32(i));
                with_ordinal.insert(f.store.clone(), f.path.clone(), values);
            }
            constants = with_ordinal;
            Some(eq_deletes::with_ordinal(&table))
        } else {
            None
        };
        // Files without field ids: by the table's name mapping, else by
        // Java's positional fallback ids.
        let mapping = FieldMapping::FieldIdOr(match name_mapping {
            Some(m) => WithoutFieldIds::Names(Arc::new(m)),
            None => WithoutFieldIds::Position,
        });
        let constant_names: BTreeSet<&str> =
            constant_columns.iter().map(|f| f.name().as_str()).collect();
        let mixed = lazy::mixed_columns(&snapshot, &constant_names, &entries);
        let parts = ScanParts {
            table,
            constant_columns,
            constants: Arc::new(constants),
            ordinal,
            lineage: false,
            io,
            format: IcebergFiles::each(kinds, Arc::new(ParquetFormat)),
            format_options: read_format::read_options(),
            scan_options: ScanOptions::from_config(config),
            splits: SplitConfig::from_config(config, worker_slots),
        };
        let snapshot = Arc::new(snapshot);
        let env = DeleteEnv {
            io: parts.io.clone(),
            locate,
            table: Arc::clone(&parts.table),
            snapshot: Arc::clone(&snapshot),
            files: files.len(),
            mixed,
            mapping: mapping.clone(),
            format: Arc::clone(&parts.format),
            format_options: parts.format_options.clone(),
        };
        Ok(Self {
            snapshot,
            base: parts.file_scan(files.clone()),
            files: files.into(),
            entries: entries.into(),
            ordinals: Arc::new(ordinals),
            index: Arc::new(index),
            env: Arc::new(env),
            mapping,
            metrics: Arc::new(metrics),
            parts,
            prune: true,
            ndv: Arc::new(ndv),
            stats: Arc::default(),
            planned: Arc::default(),
        })
    }

    /// The files `filters` leave and the deletes that apply to them
    /// ([`Planned`]), from the memo when the filters are the last ones
    /// planned. A failed plan is not kept.
    ///
    /// # Errors
    /// The errors of [`DeleteIndex::for_data_file`] for a file the scan reads;
    /// the equality-id errors of [`eq_deletes::equality_columns`];
    /// `INTERNAL_ERROR` for a file the provider does not have.
    fn planned(&self, filters: &[PushedFilter]) -> Result<Arc<Planned>, KrishivError> {
        let exprs: Vec<PushdownExpr> = filters.iter().filter_map(|f| f.expr.clone()).collect();
        if let Some((k, p)) = &*self.planned.lock().unwrap_or_else(PoisonError::into_inner)
            && *k == exprs
        {
            return Ok(Arc::clone(p));
        }
        let scan = self.pruned(&exprs);
        let mut tasks = Vec::new();
        for f in scan.files() {
            let ordinal = *self
                .ordinals
                .get(&file_key(f))
                .ok_or_else(|| lazy::unknown_file(f))?;
            let entry = &self.entries[ordinal];
            let deletes = self.index.for_data_file(entry)?;
            if !deletes.is_empty() || self.env.needs_mixed_check(entry) {
                tasks.push(ScanTask {
                    ordinal,
                    entry: Arc::clone(entry),
                    file: f.clone(),
                    deletes,
                });
            }
        }
        let columns = eq_deletes::equality_columns(
            &self.snapshot.fields,
            tasks.iter().flat_map(|t| t.deletes.equality_deletes.iter()),
        )?;
        let mut seen: HashSet<&str> = HashSet::new();
        let mut counts = [0_usize; 3];
        for t in &tasks {
            let d = &t.deletes;
            for (n, files) in [
                (0, d.position_deletes.as_slice()),
                (1, d.deletion_vector.as_slice()),
                (2, d.equality_deletes.as_slice()),
            ] {
                for f in files {
                    if seen.insert(f.entry.file.path.as_str()) {
                        counts[n] += 1;
                    }
                }
            }
        }
        drop(seen);
        let planned = Arc::new(Planned {
            scan,
            tasks,
            columns,
            counts,
        });
        *self.planned.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((exprs, Arc::clone(&planned)));
        Ok(planned)
    }
}

/// What a [`FileScan`] of some of the table's files is built from.
#[derive(Clone)]
struct ScanParts {
    table: SchemaRef,
    constant_columns: Vec<FieldRef>,
    /// The values of `constant_columns` and, with `ordinal`, the file
    /// ordinal last.
    constants: Arc<FileConstants>,
    /// With equality deletes: the table with [`FILE_ORDINAL`] appended, the
    /// schema the file scan reads.
    ordinal: Option<SchemaRef>,
    /// A lineage scan ([`super::lineage`]): the file scan also reads the
    /// stored lineage values and the per-file `first_row_id` and data
    /// sequence number (after the ordinal in `constants`).
    lineage: bool,
    io: IoContext,
    /// Parquet, or what reads each file as its manifest entry says.
    format: Arc<dyn FileFormat>,
    format_options: FormatOptions,
    scan_options: ScanOptions,
    splits: SplitConfig,
}

impl ScanParts {
    /// The file scan of `files` (with Spark's split planning).
    fn file_scan(&self, files: Vec<FileRef>) -> FileScan {
        let mut read = Arc::clone(self.ordinal.as_ref().unwrap_or(&self.table));
        if self.lineage {
            read = lineage::with_inputs(&read);
        }
        let scan = FileScan::new(
            Arc::clone(&self.format),
            self.io.clone(),
            read,
            files,
            self.format_options.clone(),
            self.scan_options,
            self.splits,
        );
        let mut columns = self.constant_columns.clone();
        if self.ordinal.is_some() {
            columns.push(Arc::new(eq_deletes::ordinal_field()));
        }
        if self.lineage {
            columns.extend(lineage::constant_fields());
        }
        if columns.is_empty() {
            scan
        } else {
            scan.with_file_constants(columns, Arc::clone(&self.constants))
        }
    }
}

impl IcebergScan {
    /// This scan with the lineage columns (see
    /// [`IcebergTableProvider::lineage_scan`]): every file's constants gain
    /// its `first_row_id` and data sequence number.
    fn with_lineage(&self) -> Self {
        if self.parts.lineage {
            return self.clone();
        }
        let mut scan = self.clone();
        let mut constants = FileConstants::new();
        for (e, f) in self.entries.iter().zip(self.files.iter()) {
            let mut values = self
                .parts
                .constants
                .get(&f.store, &f.path)
                .map(<[_]>::to_vec)
                .unwrap_or_default();
            values.extend(lineage::constants_of(e));
            constants.insert(f.store.clone(), f.path.clone(), values);
        }
        scan.parts.constants = Arc::new(constants);
        scan.parts.lineage = true;
        scan.base = scan.parts.file_scan(self.files.to_vec());
        scan.planned = Arc::default();
        scan
    }

    /// This scan reading only the files at `ordinals` (sorted): filters
    /// prune nothing more (a row-level scan pushes none).
    fn restricted(&self, ordinals: &[usize]) -> Self {
        let mut scan = self.clone();
        let files: Vec<FileRef> = ordinals
            .iter()
            .filter_map(|i| self.files.get(*i).cloned())
            .collect();
        scan.base = scan.parts.file_scan(files);
        scan.prune = false;
        scan.planned = Arc::default();
        scan
    }

    /// Whether `column` is read from the files by [`ScanPushdown::take`]: not
    /// an identity-partition constant, the equality deletes' file ordinal, a
    /// lineage column or `_metadata`.
    fn takes(&self, column: &str) -> bool {
        !self
            .parts
            .constant_columns
            .iter()
            .any(|f| f.name() == column)
            && column != FILE_ORDINAL
            && column != lineage::ROW_ID
            && column != lineage::LAST_UPDATED
            && column != krishiv_exec::METADATA_COLUMN
    }

    /// The table's columns and, for a lineage scan, the two lineage columns.
    fn outward_schema(&self) -> SchemaRef {
        let table = &self.parts.table;
        if !self.parts.lineage {
            return Arc::clone(table);
        }
        let mut fields: Vec<FieldRef> = table.fields().iter().cloned().collect();
        fields.extend(lineage::lineage_fields());
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            table.metadata().clone(),
        ))
    }

    /// For a lineage scan: the inner pushdowns and the split of the caller's
    /// columns (`None`: the scan reads no lineage column, and `p` is
    /// returned with an explicit projection of the table's columns).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for lineage columns with `_metadata`
    /// columns; [`LineageSplit::new`]'s.
    fn lineage_pushdowns(
        &self,
        mut p: ScanPushdowns,
    ) -> Result<(ScanPushdowns, Option<LineageSplit>), KrishivError> {
        let split = LineageSplit::new(&self.parts.table, p.projection.as_deref(), p.row_id)?;
        // Filters naming a lineage column are not pushed
        // (`filter_pushdown`); any that arrive stay with the filter above.
        p.filters.retain(|f| !names_lineage(f));
        p.projection = Some(split.inner.clone());
        // The row position is read as the file scan's row id, which does not
        // combine with `_metadata` (review nit 6: refused here, not as the
        // file scan's internal error).
        if (split.wanted || p.row_id) && eq_deletes::any_metadata(&p.metadata) {
            return Err(unsupported(
                "the Iceberg row lineage or row id columns together with _metadata columns"
                    .to_owned(),
            ));
        }
        if !split.wanted {
            return Ok((p, None));
        }
        p.row_id = true;
        Ok((p, Some(split)))
    }

    /// `p` with the table's field mapping.
    fn mapped(&self, mut p: ScanPushdowns) -> ScanPushdowns {
        p.mapping = self.mapping.clone();
        p
    }

    /// The pushdowns of the inner scan of an [`EqDeleteSource`] for `p`: the
    /// equality columns and [`FILE_ORDINAL`] are read too, and no limit is
    /// pushed (deleted rows would count towards it). Also the paths of the
    /// output in the inner batches: `p`'s columns, then `_metadata` or the
    /// row id.
    fn with_equality_columns(
        &self,
        mut p: ScanPushdowns,
        columns: &[ColumnPath],
    ) -> (ScanPushdowns, Vec<ColumnPath>) {
        let wanted: Vec<ColumnPath> = p.projection.take().unwrap_or_else(|| {
            self.parts
                .table
                .fields()
                .iter()
                .map(|f| ColumnPath::new(f.name()))
                .collect()
        });
        let mut read = wanted.clone();
        read.extend(columns.iter().cloned());
        read.push(ColumnPath::new(FILE_ORDINAL));
        let mut output = wanted;
        if eq_deletes::any_metadata(&p.metadata) {
            output.push(ColumnPath::new(krishiv_exec::METADATA_COLUMN));
        }
        // The row id the file scan appends (a lineage scan's row positions).
        if p.row_id {
            output.push(ColumnPath::new(ROW_FILE_COLUMN));
            output.push(ColumnPath::new(ROW_POSITION_COLUMN));
        }
        p.projection = Some(read);
        p.limit = None;
        (p, output)
    }

    /// The file scan of the files that may hold rows passing `filters`.
    fn pruned(&self, exprs: &[PushdownExpr]) -> FileScan {
        if !self.prune || exprs.is_empty() {
            return self.base.clone();
        }
        let expr = PushdownExpr::And(exprs.to_vec());
        let pruner = Pruner::new(
            &expr,
            &self.snapshot.fields,
            &self.snapshot.partition_specs,
            PruneOptions::default(),
        )
        .with_metrics(&self.metrics);
        let kept: Vec<FileRef> = self
            .entries
            .iter()
            .zip(self.files.iter())
            .filter(|(e, _)| pruner.file_may_match(&e.file))
            .map(|(_, f)| f.clone())
            .collect();
        if kept.len() == self.files.len() {
            self.base.clone()
        } else {
            self.parts.file_scan(kept)
        }
    }
}

impl ScanPushdown for IcebergScan {
    fn table_schema(&self) -> SchemaRef {
        self.outward_schema()
    }

    fn supports_selection(&self) -> bool {
        // Deletes are pushed as selections; Parquet honours them.
        self.base.supports_selection()
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        // Files are pruned by it (a superset of the matching rows is kept);
        // the filter above the scan stays. A lineage column is not in the
        // files' columns the pruner and the file scan know.
        if self.parts.lineage && names_lineage(filter) {
            return FilterPushdown::Unsupported;
        }
        if filter.expr.is_some() {
            FilterPushdown::Inexact
        } else {
            FilterPushdown::Unsupported
        }
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if !self.parts.lineage {
            return self.build_inner(pushdowns);
        }
        let (inner, split) = self.lineage_pushdowns(pushdowns)?;
        let source = self.build_inner(inner)?;
        let Some(split) = split else {
            return Ok(source);
        };
        let projection = split.projection(&source.schema())?;
        Ok(Arc::new(LineageSource::new(source, projection)))
    }

    /// `Snapshot: <id>, DataFiles: <read>/<total>, DeleteFiles: [position=..,
    /// dv=.., equality=..]`: the delete files that apply to the data files
    /// the scan reads, each counted once. Read from the plan `build` uses
    /// ([`Planned`], worked out once per filter list); `None` when that plan
    /// fails (assigning a file's deletes), which `build` then reports.
    fn explain(&self, pushdowns: &ScanPushdowns) -> Option<String> {
        let planned = self.planned(&pushdowns.filters).ok()?;
        let snapshot = self
            .snapshot
            .snapshot_id
            .map_or_else(|| "none".to_owned(), |id| id.to_string());
        let [position, dv, equality] = planned.counts;
        Some(format!(
            "Snapshot: {snapshot}, DataFiles: {}/{}, DeleteFiles: [position={position}, \
             dv={dv}, equality={equality}]",
            planned.scan.files().len(),
            self.files.len(),
        ))
    }

    /// As the file scan's: rows of a built scan are read again by position.
    /// The positions a scan returned are live (its deletes applied), so a take
    /// applies no delete.
    fn supports_take(&self) -> bool {
        self.base.supports_take()
    }

    // `in_files` stays false (the default): a late fetch over Iceberg is not
    // planned yet, so only row-level statements take rows.

    /// The file scan's take with the table's field mapping. Identity-partition
    /// constants, lineage columns and `_metadata` are not in the files and are
    /// refused (`KRISHIV_UNSUPPORTED_FEATURE`).
    fn take(&self, take: TakeRows) -> BoxFuture<'_, krishiv_exec::Result<TakeStream>> {
        Box::pin(async move {
            let TakeRows {
                file,
                rows,
                projection,
                mem,
                gate,
                reads,
            } = take;
            if let Some(c) = projection.iter().find(|c| !self.takes(c.root())) {
                return Err(unsupported(format!(
                    "reading the Iceberg column {} by row position",
                    c.root()
                )));
            }
            let request = TakeRequest::new(
                file,
                Arc::clone(&self.parts.table),
                projection,
                self.mapping.clone(),
                rows,
            );
            let stream = krishiv_io::take(
                self.parts.format.as_ref(),
                &self.parts.io.charging(reads.as_ref()),
                request,
                &self.parts.format_options,
                mem,
                self.parts.scan_options,
            )
            .await?;
            Ok(stream.with_gate(gate))
        })
    }

    fn with_file_splits(
        &self,
        files: Vec<FileRef>,
        partitions: Vec<FilePartition>,
    ) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        let mut scan = self.clone();
        scan.base = scan.base.with_file_splits(files, partitions);
        scan.prune = false;
        scan.planned = Arc::default();
        Ok(Arc::new(scan))
    }

    /// The snapshot's data files; a task finds each one's deletes by its path.
    fn deal(&self) -> Option<krishiv_exec::physical::ScanDeal> {
        self.base.deal()
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        if !self.parts.lineage {
            return self.inner_output_schema(pushdowns);
        }
        let (inner, split) = self.lineage_pushdowns(pushdowns.clone())?;
        let schema = self.inner_output_schema(&inner)?;
        match split {
            None => Ok(schema),
            Some(split) => Ok(split.projection(&schema)?.schema()),
        }
    }
}

/// Whether `f` reads a lineage column.
fn names_lineage(f: &PushedFilter) -> bool {
    f.expr.as_ref().is_some_and(|e| {
        e.columns()
            .iter()
            .any(|c| c.root() == lineage::ROW_ID || c.root() == lineage::LAST_UPDATED)
    })
}

impl IcebergScan {
    /// The output schema of the delete-aware scan for `pushdowns`.
    fn inner_output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        let p = self.mapped(pushdowns.clone());
        if self.parts.ordinal.is_none() {
            return self.base.output_schema(&p);
        }
        // The equality columns are projected away: the output does not
        // depend on them.
        let (inner, output) = self.with_equality_columns(p, &[]);
        let schema = self.base.output_schema(&inner)?;
        krishiv_io::project_schema(&schema, &output)
    }
}

impl IcebergScan {
    /// The delete-aware source for `pushdowns` (the scan of a plain
    /// provider, the inner scan of a lineage scan).
    fn build_inner(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        let mut p = self.mapped(pushdowns);
        let planned = self.planned(&p.filters)?;
        let scan = planned.scan.clone();
        if planned.tasks.is_empty() && self.parts.ordinal.is_none() {
            return scan.build(p);
        }
        let columns = &planned.columns;
        let state = Arc::new(DeleteState::new(
            Arc::clone(&self.env),
            planned.tasks.clone(),
        ));
        if state.has_positions() {
            p.selection = Some(Arc::new(LazySelections(Arc::clone(&state))));
        }
        if self.parts.ordinal.is_none() {
            let source = scan.build(p)?;
            return Ok(Arc::new(DeleteSource::new(source, state, None)));
        }
        let (inner, output) = self.with_equality_columns(p, columns);
        let source = scan.build(inner)?;
        let eq = EqProjection::new(&source.schema(), output)?;
        Ok(Arc::new(DeleteSource::new(source, state, Some(eq))))
    }

    /// The source of [`IcebergTableProvider::equality_deleted_rows`]: the positions already
    /// deleted are left out by the selection, and the equality deletes' mask is inverted.
    fn build_equality_deleted(&self) -> krishiv_exec::Result<Arc<dyn Source>> {
        if self.parts.ordinal.is_none() {
            return Err(internal("the snapshot has no equality deletes".to_owned()));
        }
        let planned = self.planned(&[])?;
        let state = Arc::new(DeleteState::new(
            Arc::clone(&self.env),
            planned.tasks.clone(),
        ));
        let mut p = self.mapped(ScanPushdowns {
            projection: Some(Vec::new()),
            row_id: true,
            ..ScanPushdowns::default()
        });
        if state.has_positions() {
            p.selection = Some(Arc::new(LazySelections(Arc::clone(&state))));
        }
        let (inner, _) = self.with_equality_columns(p, &planned.columns);
        let source = planned.scan.build(inner)?;
        let output = vec![
            ColumnPath::new(FILE_ORDINAL),
            ColumnPath::new(ROW_POSITION_COLUMN),
        ];
        let eq = EqProjection::dropped(&source.schema(), output)?;
        Ok(Arc::new(DeleteSource::new(source, state, Some(eq))))
    }
}

/// The identity-partition columns constant in every data file (top-level
/// columns of the read schema, in table order) and each file's values.
fn constants(
    snapshot: &TableSnapshot,
    table: &SchemaRef,
    entries: &[Arc<DataFileEntry>],
    files: &[FileRef],
) -> Result<(Vec<FieldRef>, FileConstants), KrishivError> {
    // For each file: the identity partition fields of its spec, by source id.
    let identity = |e: &DataFileEntry| -> BTreeSet<i32> {
        snapshot
            .partition_specs
            .get(&e.file.spec_id)
            .map(|spec| {
                spec.fields
                    .iter()
                    .filter(|f| f.transform == Transform::Identity)
                    .map(|f| f.source_id)
                    .collect()
            })
            .unwrap_or_default()
    };
    let columns: Vec<_> = snapshot
        .fields
        .iter()
        .filter(|f| f.path.0.len() == 1)
        .filter(|f| !entries.is_empty() && entries.iter().all(|e| identity(e).contains(&f.id)))
        .collect();
    let mut out = FileConstants::new();
    if columns.is_empty() {
        return Ok((Vec::new(), out));
    }
    let fields = columns
        .iter()
        .map(|c| {
            table
                .field_with_name(c.path.root())
                .map(|f| Arc::new(f.clone()))
                .map_err(|e| internal(format!("Iceberg column {}: {e}", c.path)))
        })
        .collect::<Result<Vec<FieldRef>, _>>()?;
    for (e, f) in entries.iter().zip(files) {
        let spec = snapshot
            .partition_specs
            .get(&e.file.spec_id)
            .ok_or_else(|| internal(format!("no partition spec {}", e.file.spec_id)))?;
        let mut values = Vec::with_capacity(columns.len());
        for c in &columns {
            let i = spec
                .fields
                .iter()
                .position(|p| p.transform == Transform::Identity && p.source_id == c.id)
                .ok_or_else(|| internal(format!("no identity field on {}", c.path)))?;
            let bad = || {
                internal(format!(
                    "the partition value of {} in {} does not decode",
                    c.path, e.file.path
                ))
            };
            values.push(match e.file.partition.get(i) {
                Some(PartitionValue::Null) => ScalarValue::Null,
                Some(PartitionValue::Value(b)) => decode(b, &c.ty).ok_or_else(bad)?,
                Some(PartitionValue::Unreadable) | None => return Err(bad()),
            });
        }
        out.insert(f.store.clone(), f.path.clone(), values);
    }
    Ok((fields, out))
}

#[cfg(test)]
mod distribution_tests {
    use super::*;

    #[test]
    fn the_write_option_wins_over_the_table_property() {
        let option = |v: &str| BTreeMap::from([("Distribution-Mode".to_owned(), v.to_owned())]);
        let property =
            |v: &str| HashMap::from([("write.distribution-mode".to_owned(), v.to_owned())]);
        let mode = |o: &BTreeMap<_, _>, p: &HashMap<_, _>| hash_distribution(o, p);
        let (none, unset) = (BTreeMap::new(), HashMap::new());
        assert!(mode(&none, &unset).unwrap());
        assert!(!mode(&none, &property("none")).unwrap());
        assert!(mode(&none, &property("range")).unwrap());
        assert!(mode(&option("HASH"), &property("none")).unwrap());
        assert!(!mode(&option("none"), &property("hash")).unwrap());
        assert!(mode(&option("spread"), &unset).is_err());
    }
}
