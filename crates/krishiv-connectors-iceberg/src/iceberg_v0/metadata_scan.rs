// SPDX-License-Identifier: Apache-2.0
//! [`MetadataTableProvider`], a metadata table (`t.files`, `t.snapshots`, ...) as a table the executor scans.
//!
//! The kinds made from manifest entries are read one manifest per morsel, a batch of entries at a time, so a table of
//! many files is never held whole. The others (`partitions` groups every entry, the rest are the size of the metadata)
//! are one morsel. What a driver holds is charged to its reservation: the entries of its manifest by an estimate, the
//! last batch by its size; what `partitions` and `all_manifests` read is charged while they read it. Projections are
//! applied to each batch; filters stay above the scan.

use std::any::Any;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use iceberg::spec::ManifestFile;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{TableIdentity, TableProvider};
use krishiv_exec::{
    FilterPushdown, GlobalState, Lane, LocalState, MorselCursor, PushedFilter, RuntimeFilters,
    ScanPushdown, ScanPushdowns, Source, SourceRows, TaskContext,
};
use krishiv_io::{ColumnPath, MetadataCols};
use krishiv_memory::{MemoryPool, Reservation};
use krishiv_plan::{Canonical, Pin, TableVersionSpec};
use krishiv_types::StructType;
use krishiv_types::batch::Batch;

use super::deletes::DELETE_FILE_CONCURRENCY;
use super::metadata_files::{ENTRY_EXPANSION, Entry, Layout};
use super::metadata_tables::{MetadataTableKind, internal, metadata_schema};
use super::table::{IcebergMetadata, IcebergTable, pinned_version};
use super::types::{plain_schema, spark_schema};
use super::write::retype;
use crate::plan::snapshot::{VersionSpec, time_travel_error};
use crate::plan::version::{ReadDialect, ReadRequest, Selector};

impl IcebergMetadata {
    /// The columns of the metadata table `kind` as Spark sees them.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a partition field of a type Krishiv does not read.
    pub fn metadata_table_columns(
        &self,
        kind: MetadataTableKind,
    ) -> Result<StructType, KrishivError> {
        spark_schema(&metadata_schema(self.document(), kind)?)
    }

    /// The metadata table `kind` as `request` asks for it, or at `pin`, which already says what a request chose;
    /// `None` when the name's selector makes it no table.
    ///
    /// The kinds that do not [time travel](MetadataTableKind::time_travels) hold every version: `history`,
    /// `snapshots`, `refs` and `metadata_log_entries` are the same at each, and the `all_` kinds refuse one.
    /// Spark 4.1 with Iceberg 1.12.0 reads a missing snapshot id of a kind that time travels as no rows, and fails
    /// an internal check for a branch of a kind that does not; here that is the answer of Spark 4.0.
    ///
    /// # Errors
    /// Those of [`Self::read_version`] and [`Self::resolve_read`]; Iceberg's message for a version of an `all_` kind.
    pub fn read_metadata_table(
        &self,
        kind: MetadataTableKind,
        dialect: ReadDialect,
        request: &ReadRequest,
        pin: Option<Pin>,
    ) -> Result<Option<IcebergMetadataRead>, KrishivError> {
        let version = match pin {
            Some(pin) => pinned_version(pin),
            None if *request == ReadRequest::default() => VersionSpec::Current,
            None => match self.read_version(dialect, request)? {
                Some(version) => version,
                None => return Ok(None),
            },
        };
        let every_version = kind.name().starts_with("all_");
        if every_version && pin.is_none() && version != VersionSpec::Current {
            let what = if self.asks_for_branch(request)? {
                "ref"
            } else {
                "snapshot"
            };
            return Err(time_travel_error(format!(
                "Cannot select {what} in table: {}",
                kind.name().to_uppercase()
            )));
        }
        let of = |canonical| Canonical::Metadata {
            table: kind.name().to_owned(),
            of: Box::new(canonical),
        };
        let columns = self.metadata_table_columns(kind)?;
        if let VersionSpec::Id(id) = version
            && dialect == ReadDialect::Current
            && kind.time_travels()
            && self.document().snapshot_by_id(id).is_none()
        {
            return Ok(Some(IcebergMetadataRead {
                columns,
                snapshot: Some(id),
                canonical: of(Canonical::Snapshot(id)),
                pin: None,
            }));
        }
        let read = self.resolve_read(&version)?;
        Ok(Some(IcebergMetadataRead {
            columns,
            snapshot: read.snapshot.snapshot_id,
            canonical: of(read.canonical),
            pin: read.pin,
        }))
    }

    /// Whether `request` names a branch, in the name, the clause or an option.
    fn asks_for_branch(&self, request: &ReadRequest) -> Result<bool, KrishivError> {
        if matches!(request.selector, Some(Selector::Branch(_))) || request.options.branch.is_some()
        {
            return Ok(true);
        }
        match &request.clause {
            Some(TableVersionSpec::Version(name)) => self.is_branch(name),
            _ => Ok(false),
        }
    }
}

/// What one read of a metadata table resolved to ([`IcebergMetadata::read_metadata_table`]).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IcebergMetadataRead {
    /// The columns as Spark sees them.
    pub columns: StructType,
    /// The snapshot [`MetadataTableProvider::open`] reads.
    pub snapshot: Option<i64>,
    /// The metadata table and the version of the base table it is read at.
    pub canonical: Canonical,
    /// The state of the base table the read holds; `None` without a snapshot.
    pub pin: Option<Pin>,
}

/// One metadata table of an Iceberg table at one snapshot.
#[derive(Clone, Debug)]
pub struct MetadataTableProvider {
    scan: Arc<MetadataScan>,
}

impl MetadataTableProvider {
    /// The table `kind` of `table`: at `snapshot`, or the current snapshot, for a kind that
    /// [time travels](MetadataTableKind::time_travels); a snapshot the metadata does not have has no rows. Reads the
    /// manifest lists it needs, but no manifest.
    ///
    /// # Errors
    /// The errors of reading the manifest lists.
    pub async fn open(
        table: Arc<IcebergTable>,
        kind: MetadataTableKind,
        snapshot: Option<i64>,
    ) -> Result<Self, KrishivError> {
        use MetadataTableKind as K;
        let metadata = table.table.metadata();
        let schema = plain_schema(&metadata_schema(metadata, kind)?)?;
        let units = match kind {
            K::Snapshots
            | K::History
            | K::Refs
            | K::MetadataLogEntries
            | K::Manifests
            | K::AllManifests
            | K::Partitions => Units::Whole,
            K::Entries
            | K::Files
            | K::DataFiles
            | K::DeleteFiles
            | K::AllDataFiles
            | K::AllDeleteFiles
            | K::AllFiles
            | K::AllEntries
            | K::PositionDeletes => Units::Manifests {
                layout: Layout::new(metadata)?,
                files: table.manifests_of(kind, snapshot).await?,
            },
        };
        Ok(Self {
            scan: Arc::new(MetadataScan {
                table,
                kind,
                snapshot,
                schema,
                units,
            }),
        })
    }
}

impl TableProvider for MetadataTableProvider {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(ScanFactory(Arc::clone(&self.scan))))
    }

    /// The table the metadata is of, at the snapshot read.
    fn identity(&self) -> Option<TableIdentity> {
        let metadata = self.scan.table.table.metadata();
        let mut id = TableIdentity::of_format("iceberg");
        id.table_uuid = Some(metadata.uuid().to_string());
        id.snapshot_id = self
            .scan
            .snapshot
            .or_else(|| metadata.current_snapshot_id())
            .map(|s| s.to_string());
        id.location = Some(metadata.location().to_owned());
        Some(id)
    }
}

/// What the drivers claim.
#[derive(Debug)]
enum Units {
    /// The whole table at once.
    Whole,
    /// The entries of one manifest.
    Manifests {
        layout: Layout,
        files: Vec<ManifestFile>,
    },
}

#[derive(Debug)]
struct MetadataScan {
    table: Arc<IcebergTable>,
    kind: MetadataTableKind,
    snapshot: Option<i64>,
    schema: SchemaRef,
    units: Units,
}

struct ScanFactory(Arc<MetadataScan>);

impl ScanPushdown for ScanFactory {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.0.schema)
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if pushdowns.selection.is_some()
            || pushdowns.row_id
            || pushdowns.metadata != MetadataCols::default()
        {
            return Err(internal(
                "a metadata table scan with a row selection, row ids or _metadata columns"
                    .to_owned(),
            ));
        }
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.0.schema, paths)?,
            None => Arc::clone(&self.0.schema),
        };
        Ok(Arc::new(MetadataSource {
            scan: Arc::clone(&self.0),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct MetadataSource {
    scan: Arc<MetadataScan>,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    /// Join build sides' runtime filters, applied last to each batch.
    runtime: RuntimeFilters,
}

struct Global {
    cursor: MorselCursor,
    batch_rows: usize,
    pool: Arc<dyn MemoryPool>,
}

/// What is left of the claimed morsel.
enum Rest {
    Nothing,
    Rows(RecordBatch),
    /// The entries of a manifest and how many of them were returned.
    Entries(Vec<Entry>, usize),
}

struct Local {
    rest: Rest,
    /// A claimed morsel not read into `rest` yet: a pull may be dropped while it reads and be made again.
    pending: Option<usize>,
    /// Pays for `rest`.
    held: Reservation,
    /// Pays for the last batch returned, until the next pull.
    out: Reservation,
    rows: SourceRows,
    lane: Option<Lane>,
    taken: usize,
    claimed: u64,
    position: Option<u64>,
    /// The first partition id of the scan, and the claimed morsel's.
    base: u32,
    partition: u32,
}

impl MetadataScan {
    fn morsels(&self) -> usize {
        match &self.units {
            Units::Whole => 1,
            Units::Manifests { files, .. } => files.len(),
        }
    }

    /// `rows` in the scan's schema, which has no field ids: they are not part of the columns the plan declares.
    fn plain(&self, rows: &RecordBatch) -> Result<RecordBatch, KrishivError> {
        let columns = rows
            .columns()
            .iter()
            .zip(self.schema.fields())
            .map(|(column, field)| retype(column, field.data_type(), field.name()))
            .collect::<Result<Vec<_>, _>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)
            .map_err(|e| internal(format!("metadata table rows: {e}")))
    }

    /// Reads morsel `m` into `local`.
    async fn claim(
        &self,
        m: usize,
        global: &Global,
        local: &mut Local,
    ) -> Result<(), KrishivError> {
        // What a dropped read of the same morsel charged.
        local.held.shrink(local.held.size());
        match &self.units {
            Units::Whole => {
                let rows = self
                    .table
                    .metadata_table(self.kind, self.snapshot, &global.pool)
                    .await?;
                local.held.grow(rows.get_array_memory_size()).await?;
                local.rest = Rest::Rows(self.plain(&rows)?);
            }
            Units::Manifests { files, .. } => {
                let file = files
                    .get(m)
                    .ok_or_else(|| internal(format!("manifest {m} of {}", files.len())))?;
                let bytes = usize::try_from(file.manifest_length).unwrap_or(0);
                local
                    .held
                    .grow(bytes.saturating_mul(ENTRY_EXPANSION))
                    .await?;
                let entries = self.table.manifest_entries(file).await?;
                local
                    .held
                    .grow(entries.len().saturating_mul(size_of::<Entry>()))
                    .await?;
                local.rest = Rest::Entries(entries, 0);
            }
        }
        Ok(())
    }

    /// The next rows of what `local` holds; `None` when nothing is left of it.
    async fn next(
        &self,
        global: &Global,
        local: &mut Local,
    ) -> Result<Option<RecordBatch>, KrishivError> {
        let batch = match &mut local.rest {
            Rest::Nothing => None,
            Rest::Rows(rows) => {
                let n = rows.num_rows().min(global.batch_rows);
                let batch = (n > 0).then(|| rows.slice(0, n));
                *rows = rows.slice(n, rows.num_rows() - n);
                batch
            }
            Rest::Entries(entries, done) => {
                let Units::Manifests { layout, .. } = &self.units else {
                    return Err(internal("entries of a table read whole".to_owned()));
                };
                // A delete file is many rows of `position_deletes`, any other entry at most one.
                let most = if self.kind == MetadataTableKind::PositionDeletes {
                    DELETE_FILE_CONCURRENCY
                } else {
                    global.batch_rows
                };
                let left = entries.get(*done..).unwrap_or_default();
                let some = left.get(..most).unwrap_or(left);
                if some.is_empty() {
                    None
                } else {
                    let rows = self
                        .table
                        .entry_rows(self.kind, layout, some, &global.pool)
                        .await?;
                    local.out.grow(rows.get_array_memory_size()).await?;
                    *done += some.len();
                    Some(self.plain(&rows)?)
                }
            }
        };
        if batch.is_none() {
            local.rest = Rest::Nothing;
            local.held.shrink(local.held.size());
        }
        Ok(batch)
    }
}

impl Source for MetadataSource {
    fn name(&self) -> &'static str {
        "IcebergMetadataScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        let config = ctx.query().config();
        Ok(Arc::new(Global {
            cursor: MorselCursor::new(self.scan.morsels(), config.seed),
            batch_rows: config.batch_size.max(1),
            pool: Arc::clone(ctx.query().pool()),
        }))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        self.scan.morsels().max(1)
    }

    fn deterministic_split(&self, _global: &GlobalState) -> Option<usize> {
        Some(self.scan.morsels().max(1))
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(Local {
            rest: Rest::Nothing,
            pending: None,
            held: ctx.consumer().reservation(),
            out: ctx.consumer().reservation(),
            rows: self.runtime.source_rows(&self.output, ctx.partition()),
            lane: ctx.lane(),
            taken: 0,
            claimed: 0,
            position: None,
            base: ctx.partition_base(),
            partition: ctx.partition(),
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            let global = (global.as_ref() as &dyn Any)
                .downcast_ref::<Global>()
                .ok_or_else(|| internal("a metadata table scan's global state".to_owned()))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("a metadata table scan's driver state".to_owned()))?;
            local.out.shrink(local.out.size());
            let batch = loop {
                if let Some(m) = local.pending {
                    self.scan.claim(m, global, local).await?;
                    local.pending = None;
                }
                if let Some(batch) = self.scan.next(global, local).await? {
                    break batch;
                }
                let Some((ordinal, m)) = global.cursor.claim_for(local.lane, &mut local.taken)
                else {
                    return Ok(None);
                };
                local.position = Some(ordinal);
                local.claimed += 1;
                local.partition = local
                    .base
                    .saturating_add(u32::try_from(m).unwrap_or(u32::MAX));
                local.rows.start_partition();
                local.pending = Some(m);
            };
            let batch = match &self.projection {
                Some(paths) => krishiv_io::project_batch(&batch, paths)?,
                None => batch,
            };
            let batch = local.rows.apply(batch)?;
            Ok(Some(Batch::new(batch).with_split(Some(local.partition))))
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local.downcast_ref::<Local>().map_or(0, |l| l.claimed)
    }

    fn reports_positions(&self) -> bool {
        true
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        local.downcast_ref::<Local>().and_then(|l| l.position)
    }
}
