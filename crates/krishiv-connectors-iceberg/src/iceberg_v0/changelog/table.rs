// SPDX-License-Identifier: Apache-2.0
//! [`ChangesProvider`], the table `t.changes`: every row a range of snapshots inserted or deleted, carried-over rows of
//! rewritten files included, as Spark's changelog scan returns them. The columns are the table's current ones and
//! `_change_type`, `_change_ordinal` and `_commit_snapshot_id`.
//!
//! A snapshot is one morsel, read by the [`snapshot_source`](super::rows::snapshot_source) of its changes; the files of one that only added or
//! removed whole files are dealt out in pieces of [`PIECE_BYTES`], so a large append is read by several drivers.
//! Filters and most projections stay above the scan: a consumer of changes compares whole rows.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::{KrishivError, KrishivIcebergChangelogOption};
use krishiv_exec::planner::{TableIdentity, TableProvider};
use krishiv_exec::{
    Executor, FilterPushdown, GlobalState, Lane, LocalState, MorselCursor, OperatorId,
    PushedFilter, QueryContext, RuntimeFilters, ScanPushdown, ScanPushdowns, Source, SourceRows,
    TaskContext,
};
use krishiv_io::{ColumnPath, MetadataCols};
use krishiv_plan::{Canonical, Pin, TableVersionSpec};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::{DataType, StructField, StructType};

use super::range::{ChangelogOptions, range_changes_up_to};
use super::rows::{is_bare, snapshot_source_as};
use super::{FileChange, SnapshotChanges};
use crate::iceberg_v0::metadata_scan::IcebergMetadataRead;
use crate::iceberg_v0::metadata_tables::{internal, unsupported};
use crate::iceberg_v0::provider::IcebergTableProvider;
use crate::iceberg_v0::table::{IcebergMetadata, IcebergTable, pinned_version};
use crate::iceberg_v0::write::retype;
use crate::plan::snapshot::time_travel_error;
use crate::plan::{ReadDialect, ReadRequest, TableSnapshot, VersionSpec};

/// How many bytes of whole files one driver reads at a time.
const PIECE_BYTES: u64 = 128 << 20;

const INSERT: &str = "INSERT";
const DELETE: &str = "DELETE";

/// What `t.changes` adds to the columns of `t`.
fn added_columns() -> [StructField; 3] {
    [
        StructField::new("_change_type", DataType::String, false),
        StructField::new("_change_ordinal", DataType::Integer, true),
        StructField::new("_commit_snapshot_id", DataType::Long, true),
    ]
}

/// The name of the table after its base table's.
pub const CHANGES_TABLE: &str = "changes";

impl IcebergMetadata {
    /// `t.changes` as `request` asks for it, or at `pin`: the table's current columns, `_change_type`,
    /// `_change_ordinal` and `_commit_snapshot_id`. A range without an end stops at the read's snapshot.
    ///
    /// # Errors
    /// Iceberg's message for an `AS OF` clause; `KRISHIV_UNSUPPORTED_FEATURE` for a column named as one of the three.
    /// An option that names a version is the matter of [`ChangesProvider::open`], as Spark answers it at the scan.
    pub fn read_changes(
        &self,
        dialect: ReadDialect,
        request: &ReadRequest,
        pin: Option<Pin>,
    ) -> Result<IcebergMetadataRead, KrishivError> {
        let legacy = dialect == ReadDialect::Legacy;
        if pin.is_none() && request.clause.is_some() {
            let message = if legacy {
                "AS OF is not supported for changelogs"
            } else {
                "Can't time travel in changelog"
            };
            return Err(time_travel_error(message.to_owned()));
        }
        let version = pin.map_or(VersionSpec::Current, pinned_version);
        let read = self.resolve_read(&version)?;
        let own = &read.snapshot.schema;
        let added = added_columns();
        for field in own.fields() {
            if added.iter().any(|a| a.name() == field.name()) {
                return Err(unsupported(format!(
                    "the changes of a table with a column named {}",
                    field.name()
                )));
            }
        }
        Ok(IcebergMetadataRead {
            columns: StructType::new(own.fields().iter().cloned().chain(added)),
            snapshot: read.snapshot.snapshot_id,
            canonical: Canonical::Metadata {
                table: CHANGES_TABLE.to_owned(),
                of: Box::new(Canonical::Current),
            },
            pin: read.pin,
        })
    }
}

/// The changes of an Iceberg table over the range its read options name.
#[derive(Clone, Debug)]
pub struct ChangesProvider {
    scan: Arc<ChangesScan>,
}

impl ChangesProvider {
    /// The changes of `table`, as it was at `version`, in the range of `options` (`start-snapshot-id`, `end-snapshot-id`, `start-timestamp`,
    /// `end-timestamp`; others are ignored). Reads the manifests of the range, but no data file.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_CHANGELOG_OPTION` for options Iceberg refuses (before Spark 4.1 also one that names a version,
    /// which 4.1 ignores), its message for a snapshot that is not in the
    /// history, `KRISHIV_ICEBERG_CHANGELOG_DELETE_FILES` for a range with delete files, and the errors of reading
    /// manifests.
    pub async fn open(
        table: Arc<IcebergTable>,
        version: &VersionSpec,
        dialect: ReadDialect,
        options: &BTreeMap<String, String>,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        let names_version = |k: &String| {
            TableVersionSpec::REFERENCE_OPTIONS
                .iter()
                .any(|o| k.eq_ignore_ascii_case(o))
        };
        if dialect == ReadDialect::Legacy && options.keys().any(names_version) {
            let message =
                "Cannot set neither snapshot-id, as-of-timestamp, branch and tag for changelogs";
            return Err(KrishivIcebergChangelogOption {
                message: message.to_owned(),
            }
            .into());
        }
        let options =
            ChangelogOptions::parse(options.iter().map(|(k, v)| (k.as_str(), v.as_str())))?;
        let read = table.snapshot(version)?;
        let data = IcebergTableProvider::of_files(&table, read.clone(), Vec::new(), config)?
            .scan()?
            .table_schema();
        let added = added_columns();
        let added = added
            .iter()
            .map(|f| Arc::new(f.data_type().to_arrow_field(f.name(), f.nullable())));
        // Without the field ids the files are read by: a plan's types have none, and a nested struct's are part of its
        // Arrow type.
        let data = data
            .fields()
            .iter()
            .map(|f| {
                let t = DataType::from_arrow_field(f)?;
                Ok(Arc::new(t.to_arrow_field(f.name(), f.is_nullable())))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let schema = Arc::new(Schema::new(
            data.into_iter().chain(added).collect::<Vec<_>>(),
        ));
        let pieces = range_changes_up_to(&table, &options, read.snapshot_id)
            .await?
            .into_iter()
            .flat_map(|s| pieces(s, PIECE_BYTES))
            .collect();
        Ok(Self {
            scan: Arc::new(ChangesScan {
                table,
                read,
                config: config.clone(),
                schema,
                pieces,
            }),
        })
    }
}

/// `snapshot` in parts of about `most` bytes when each of its files is read alone, else as it is.
pub(super) fn pieces(snapshot: SnapshotChanges, most: u64) -> Vec<SnapshotChanges> {
    if snapshot.changes.is_empty() || !snapshot.changes.iter().all(is_bare) {
        return vec![snapshot];
    }
    let mut out: Vec<SnapshotChanges> = Vec::new();
    let mut left = 0;
    for change in snapshot.changes {
        let bytes = match &change {
            FileChange::Added { file, .. }
            | FileChange::Removed { file, .. }
            | FileChange::DeletesChanged { file, .. } => file.file.size,
        };
        match out.last_mut() {
            Some(piece) if bytes <= left => {
                piece.changes.push(change);
                left -= bytes;
            }
            _ => {
                out.push(SnapshotChanges {
                    snapshot_id: snapshot.snapshot_id,
                    ordinal: snapshot.ordinal,
                    changes: vec![change],
                });
                left = most.saturating_sub(bytes);
            }
        }
    }
    out
}

impl TableProvider for ChangesProvider {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(ScanFactory(Arc::clone(&self.scan))))
    }

    /// The table the changes are of, at the snapshot read.
    fn identity(&self) -> Option<TableIdentity> {
        let metadata = self.scan.table.table.metadata();
        let mut id = TableIdentity::of_format("iceberg");
        id.table_uuid = Some(metadata.uuid().to_string());
        id.snapshot_id = self.scan.read.snapshot_id.map(|s| s.to_string());
        id.location = Some(metadata.location().to_owned());
        Some(id)
    }
}

#[derive(Debug)]
struct ChangesScan {
    table: Arc<IcebergTable>,
    /// The table as it is read: its schema, and the snapshot a range without an end stops at.
    read: TableSnapshot,
    config: Config,
    schema: SchemaRef,
    /// What the drivers claim.
    pieces: Vec<SnapshotChanges>,
}

struct ScanFactory(Arc<ChangesScan>);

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
                "a changelog scan with a row selection, row ids or _metadata columns".to_owned(),
            ));
        }
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.0.schema, paths)?,
            None => Arc::clone(&self.0.schema),
        };
        Ok(Arc::new(ChangesSource {
            scan: Arc::clone(&self.0),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct ChangesSource {
    scan: Arc<ChangesScan>,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    /// Join build sides' runtime filters, applied last to each batch.
    runtime: RuntimeFilters,
}

/// The claimed piece being read.
struct Reading {
    source: Arc<dyn Source>,
    global: GlobalState,
    local: LocalState,
    ordinal: i32,
    snapshot: i64,
}

struct Local {
    reading: Option<Reading>,
    /// A claimed piece whose source is not made yet. Kept here, not in the future that makes it: that future may be
    /// dropped and polled again as a new one.
    pending: Option<usize>,
    rows: SourceRows,
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    op: OperatorId,
    lane: Option<Lane>,
    taken: usize,
    claimed: u64,
    position: Option<u64>,
    /// The first partition id of the scan, and the claimed piece's.
    base: u32,
    partition: u32,
}

impl ChangesScan {
    /// Takes what it needs of a driver's [`Local`]: a borrow of that, which is not `Sync`, must not live across an await.
    async fn read(
        &self,
        piece: usize,
        query: Arc<QueryContext>,
        executor: Arc<dyn Executor>,
        op: OperatorId,
    ) -> krishiv_exec::Result<Reading> {
        let changes = self
            .pieces
            .get(piece)
            .ok_or_else(|| internal(format!("piece {piece} of {}", self.pieces.len())))?;
        let read = self.read.clone();
        let source = snapshot_source_as(&self.table, changes, read, &self.config).await?;
        let ctx = TaskContext::for_stream(query, executor, op, "IcebergChanges");
        let global = source.global_state(&ctx)?;
        Ok(Reading {
            local: source.local_state(&ctx, &global)?,
            source,
            global,
            ordinal: i32::try_from(changes.ordinal)
                .map_err(|_| internal(format!("change ordinal {}", changes.ordinal)))?,
            snapshot: changes.snapshot_id,
        })
    }

    /// `batch` of `reading` with the three columns, its weight spelled as the change type.
    fn labelled(&self, batch: Batch, reading: &Reading) -> Result<RecordBatch, KrishivError> {
        let (data, weights) = batch.into_parts();
        let kind = match weights {
            Weights::Const(1) => INSERT,
            Weights::Const(-1) => DELETE,
            other => return Err(internal(format!("changes with the weights {other:?}"))),
        };
        let n = data.num_rows();
        let at = self.table.table.metadata().location();
        let mut columns = data
            .columns()
            .iter()
            .zip(self.schema.fields())
            .map(|(c, f)| retype(c, f.data_type(), at))
            .collect::<Result<Vec<ArrayRef>, _>>()?;
        columns.push(Arc::new(StringViewArray::from(vec![kind; n])));
        columns.push(Arc::new(Int32Array::from(vec![reading.ordinal; n])));
        columns.push(Arc::new(Int64Array::from(vec![reading.snapshot; n])));
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map_err(|e| internal(format!("a batch of changes: {e}")))
    }
}

impl Source for ChangesSource {
    fn name(&self) -> &'static str {
        "IcebergChangesScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        let seed = ctx.query().config().seed;
        Ok(Arc::new(MorselCursor::new(self.scan.pieces.len(), seed)))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        self.scan.pieces.len().max(1)
    }

    fn deterministic_split(&self, _global: &GlobalState) -> Option<usize> {
        Some(self.scan.pieces.len().max(1))
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(Local {
            reading: None,
            pending: None,
            rows: self.runtime.source_rows(&self.output, ctx.partition()),
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            op: ctx.op(),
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
            let cursor = (global.as_ref() as &dyn Any)
                .downcast_ref::<MorselCursor>()
                .ok_or_else(|| internal("a changelog scan's global state".to_owned()))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("a changelog scan's driver state".to_owned()))?;
            let batch = loop {
                if let Some(r) = &mut local.reading {
                    if let Some(batch) = r.source.get_data(&mut r.local, &r.global).await? {
                        break self.scan.labelled(batch, r)?;
                    }
                    local.reading = None;
                }
                let piece = match local.pending {
                    Some(piece) => piece,
                    None => {
                        let Some((ordinal, piece)) = cursor.claim_for(local.lane, &mut local.taken)
                        else {
                            return Ok(None);
                        };
                        local.pending = Some(piece);
                        local.position = Some(ordinal);
                        local.claimed += 1;
                        local.partition = local
                            .base
                            .saturating_add(u32::try_from(piece).unwrap_or(u32::MAX));
                        local.rows.start_partition();
                        piece
                    }
                };
                local.reading = Some(
                    self.scan
                        .read(
                            piece,
                            Arc::clone(&local.query),
                            Arc::clone(&local.executor),
                            local.op,
                        )
                        .await?,
                );
                local.pending = None;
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
