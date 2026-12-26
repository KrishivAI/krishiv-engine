// SPDX-License-Identifier: Apache-2.0
//! Reads a [`LanceTable`](crate::LanceTable): drivers take units (rows of one fragment) in turn.
//!
//! Lance decodes on the driver that asks for the next batch. Its reads are paced by one scheduler
//! per storage base, shared by the scan's drivers, and below that by our I/O scheduler.

use std::any::Any;
use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, BinaryViewArray, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_array_59::cast::AsArray;
use arrow_array_59::types::UInt64Type;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use futures::StreamExt;
use krishiv_arrow_bridge::{record_batch_59_to_60, schema_59_to_60};
use krishiv_common::error::KrishivError;
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, QueryContext, ROW_FILE_COLUMN,
    ROW_POSITION_COLUMN, RuntimeFilters, ScanPushdown, ScanPushdowns, Source, SourceRows,
    TaskContext,
};
use krishiv_io::{ColumnPath, MetadataCols, ScanShare, project_batch, project_schema};
use krishiv_types::batch::Batch;
use lance_core::ROW_ADDR;
use lance_core::datatypes::{BlobHandling, Projection, Schema as LanceSchema};
use lance_table::utils::stream::ReadBatchFutStream;
use lance_table_runtime::Table;
use lance_table_runtime::blob::{
    blob_v2_descriptor_schema, materialize_blob_v2_binary_batch,
    public_blob_v2_binary_output_schema, schema_has_blob_v2_binary_view,
};
use lance_table_runtime::fragment::{BaseSchedulers, FragReadConfig};
use tokio::sync::OnceCell;

use crate::blobs::rows_within;
use crate::error::{from_lance, internal};
use crate::extension;
use crate::matching::FilterFirst;
use crate::metadata::{MetadataColumn, extended, joined, reading, stored_only, taken};
use crate::row_level::fragment_name;
use crate::table::{Inner, ScanUnit};
use crate::types::{engine_schema, to_engine};

/// Bytes Lance may read ahead of the decoder, per scan and storage base.
const IO_BUFFER: u64 = 64 << 20;

/// Bytes of blobs loaded for one batch. A larger blob is a batch of its own.
pub(crate) const BLOB_BATCH_BYTES: u64 = if cfg!(test) { 100 } else { 64 << 20 };

/// The schemas one read goes through.
pub(crate) struct ReadSchemas {
    /// The columns read, blobs as bytes.
    pub(crate) view: LanceSchema,
    /// What the fragment reader is asked for: `view`, or blob descriptions in place of bytes.
    pub(crate) read: LanceSchema,
    /// The bytes of `view`'s blobs are fetched in a second step.
    pub(crate) blobs: bool,
    /// The hidden columns read after those of `view`.
    metadata: Vec<MetadataColumn>,
    /// `view` as the table stores it.
    stored_types: Schema,
    /// `view` in engine types.
    pub(crate) pruned: SchemaRef,
    /// `pruned` and then `metadata`.
    whole: SchemaRef,
    /// `whole` in the order asked for.
    pub(crate) output: SchemaRef,
}

impl ReadSchemas {
    /// An upper bound of the memory that converting the extension columns of `batch` adds: JSONB
    /// written as text is at most six times its stored size.
    pub(crate) fn conversion_bound(&self, batch: &arrow_array_59::RecordBatch) -> usize {
        let columns = self.stored_types.fields().iter().zip(batch.columns());
        columns
            .filter(|(field, _)| extension::holds(field))
            .map(|(_, column)| column.get_array_memory_size().saturating_mul(6))
            .fold(0, usize::saturating_add)
    }

    /// `batch`, which has the columns of `view`, in engine types.
    pub(crate) fn engine_batch(&self, batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
        to_engine(batch, &self.stored_types, &self.pruned)
    }

    /// The schemas that read `projection` (`None`: every stored column) of `stored`.
    pub(crate) fn new(
        stored: &LanceSchema,
        projection: Option<&[ColumnPath]>,
        table: &str,
    ) -> Result<Self, KrishivError> {
        let base = match projection {
            None => stored.clone(),
            Some(columns) => {
                let ids: Vec<i32> = columns.iter().filter_map(|c| field_id(stored, c)).collect();
                stored.project_by_ids(&ids, true)
            }
        };
        let view = Projection::full(Arc::new(base))
            .with_blob_handling(BlobHandling::AllBinary)
            .to_bare_schema();
        let blobs = schema_has_blob_v2_binary_view(&view);
        let read = if blobs {
            blob_v2_descriptor_schema(&view)
        } else {
            view.clone()
        };
        let returned = public_blob_v2_binary_output_schema(&view);
        let stored_types = schema_59_to_60(&(&returned).into())?;
        let pruned = engine_schema(&stored_types, table)?;
        // A stored column of the name hides the metadata column.
        let metadata: Vec<MetadataColumn> = MetadataColumn::ALL
            .into_iter()
            .filter(|m| {
                let named = |c: &ColumnPath| c.0.first().is_some_and(|root| root == m.name());
                projection.is_some_and(|columns| columns.iter().any(named))
                    && stored.fields.iter().all(|f| f.name != m.name())
            })
            .collect();
        let whole = extended(&pruned, &metadata);
        let output = match projection {
            None => Arc::clone(&whole),
            Some(columns) => project_schema(&whole, columns)?,
        };
        Ok(Self {
            view,
            read,
            blobs,
            metadata,
            stored_types,
            pruned,
            whole,
            output,
        })
    }
}

/// The deepest stored field on `path`. A name inside a list or map is not looked for: the whole
/// column is read, and pruned after.
fn field_id(stored: &LanceSchema, path: &ColumnPath) -> Option<i32> {
    let (root, nested) = path.0.split_first()?;
    let mut field = stored.fields.iter().find(|f| f.name == *root)?;
    for name in nested {
        match field.child(name) {
            Some(child) => field = child,
            None => break,
        }
    }
    Some(field.id)
}

/// `schema`, then the columns that name a row: its fragment and its offset in it.
fn with_row_ids(schema: &SchemaRef) -> SchemaRef {
    let fields = schema.fields().iter().cloned().chain([
        Arc::new(Field::new(ROW_FILE_COLUMN, DataType::BinaryView, false)),
        Arc::new(Field::new(ROW_POSITION_COLUMN, DataType::Int64, false)),
    ]);
    Arc::new(Schema::new_with_metadata(
        fields.collect::<Fields>(),
        schema.metadata().clone(),
    ))
}

/// The values of the two columns of [`with_row_ids`], from the row addresses in `batch`.
fn row_ids(batch: &arrow_array_59::RecordBatch) -> Result<[ArrayRef; 2], KrishivError> {
    let addresses = batch
        .column_by_name(ROW_ADDR)
        .and_then(|column| column.as_primitive_opt::<UInt64Type>())
        .ok_or_else(|| internal("a Lance read has no row addresses"))?
        .values();
    let fragments = addresses
        .iter()
        .map(|address| Some(fragment_name(address >> 32)))
        .collect::<BinaryViewArray>();
    let offsets = addresses
        .iter()
        .map(|address| i64::from(u32::try_from(address & u64::from(u32::MAX)).unwrap_or(u32::MAX)))
        .collect::<Vec<_>>();
    Ok([Arc::new(fragments), Arc::new(Int64Array::from(offsets))])
}

/// The scan the planner pushes columns into.
pub(crate) struct LanceScan {
    table: Arc<Inner>,
    schema: SchemaRef,
    /// Rows can be asked for with their fragment and offset. Only a row-level statement's scan
    /// offers it: an ordinary scan that did would be planned to fetch columns late.
    row_ids: bool,
    units: Arc<[ScanUnit]>,
}

impl LanceScan {
    pub(crate) fn new(table: Arc<Inner>, schema: &SchemaRef) -> Self {
        let units = table.units.iter().cloned().collect();
        let schema = extended(schema, &MetadataColumn::hidden_in(schema));
        Self {
            table,
            schema,
            row_ids: false,
            units,
        }
    }

    /// The scan of a row-level statement: every row, or those of `fragments`, with row ids.
    pub(crate) fn for_row_level(
        table: Arc<Inner>,
        schema: &SchemaRef,
        fragments: Option<&BTreeSet<u64>>,
    ) -> Self {
        let read = |unit: &&ScanUnit| fragments.is_none_or(|ids| ids.contains(&unit.fragment));
        let units = table.units.iter().filter(read).cloned().collect();
        let schema = extended(schema, &MetadataColumn::hidden_in(schema));
        Self {
            table,
            schema,
            row_ids: true,
            units,
        }
    }
}

impl ScanPushdown for LanceScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn supports_take(&self) -> bool {
        self.row_ids
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        if filter.expr.is_some() {
            FilterPushdown::Inexact
        } else {
            FilterPushdown::Unsupported
        }
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if pushdowns.selection.is_some()
            || (pushdowns.row_id && !self.row_ids)
            || pushdowns.metadata != MetadataCols::default()
            || !pushdowns.variant_requests.is_empty()
        {
            return Err(internal(
                "a Lance scan was asked for what it does not offer",
            ));
        }
        // Every column of `table_schema` when none are named, so the hidden ones too.
        let projection = pushdowns.projection.unwrap_or_else(|| {
            let names = self.schema.fields().iter().map(|f| f.name().clone());
            names.map(ColumnPath::new).collect()
        });
        let schemas = ReadSchemas::new(
            &self.table.stored,
            Some(&projection),
            &self.table.opener.name,
        )?;
        let first = FilterFirst::new(
            &pushdowns.filters,
            &self.table.stored,
            &schemas.view,
            &self.table.opener.name,
        )?;
        Ok(Arc::new(LanceSource {
            table: Arc::clone(&self.table),
            first,
            output: if pushdowns.row_id {
                with_row_ids(&schemas.output)
            } else {
                Arc::clone(&schemas.output)
            },
            schemas,
            row_ids: pushdowns.row_id,
            units: Arc::clone(&self.units),
            projection,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct LanceSource {
    table: Arc<Inner>,
    /// The filter whose columns are read before the others.
    first: Option<FilterFirst>,
    schemas: ReadSchemas,
    /// The columns read, then the row's fragment and offset when `row_ids`.
    output: SchemaRef,
    row_ids: bool,
    units: Arc<[ScanUnit]>,
    projection: Vec<ColumnPath>,
    runtime: RuntimeFilters,
}

/// What the scan's drivers share.
struct Global {
    /// Opened by the first driver, with the running query's read budget.
    table: OnceCell<Table>,
    schedulers: BaseSchedulers,
    next: AtomicUsize,
}

/// One driver's state.
struct Local {
    query: Arc<QueryContext>,
    /// Counts what Lance read ahead and the batch in hand against the query's scans.
    share: ScanShare,
    rows: SourceRows,
    /// The first partition id of this driver's scan; units are numbered from it.
    base: u32,
    current: Option<Open>,
    claimed: u64,
}

/// A unit being read.
struct Open {
    /// The unit's partition id, which its batches carry: `TABLESAMPLE` draws per partition.
    split: u32,
    batches: ReadBatchFutStream,
    /// Blob descriptions whose blobs are not loaded yet.
    described: Option<arrow_array_59::RecordBatch>,
    /// The part of the share held for reading ahead.
    ahead: usize,
}

/// `work`'s result, unless the query is cancelled first.
async fn or_cancelled<T>(
    query: &QueryContext,
    work: impl Future<Output = Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    tokio::select! {
        biased;
        () = query.cancelled() => Err(query.cancellation()),
        result = work => result,
    }
}

impl LanceSource {
    fn lance(&self, error: &lance_core::Error) -> KrishivError {
        from_lance(error, &self.table.opener.name)
    }

    async fn next(
        &self,
        local: &mut Local,
        global: &Global,
    ) -> Result<Option<Batch>, KrishivError> {
        let query = Arc::clone(&local.query);
        loop {
            query.check_cancelled()?;
            let table = or_cancelled(
                &query,
                global
                    .table
                    .get_or_try_init(|| self.table.reopen(query.read_budget())),
            )
            .await?;
            if let Some(open) = local.current.as_mut() {
                let share = &mut local.share;
                let split = open.split;
                let Some(batch) = or_cancelled(&query, self.next_batch(table, open, share)).await?
                else {
                    local.current = None;
                    local.share.resize(0).await?;
                    continue;
                };
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = Batch::new(local.rows.apply(batch)?);
                return Ok(Some(batch.with_split(Some(split))));
            }
            let index = global.next.fetch_add(1, Ordering::Relaxed);
            let Some(unit) = self.units.get(index) else {
                return Ok(None);
            };
            local.claimed += 1;
            local.rows.start_partition();
            let open = self.open(&query, &mut local.share, table, global, unit, index);
            let mut open = or_cancelled(&query, open).await?;
            open.split = local.base.saturating_add(open.split);
            local.current = Some(open);
        }
    }

    /// Starts reading `unit`, once the query has memory for its read-ahead.
    async fn open(
        &self,
        query: &QueryContext,
        share: &mut ScanShare,
        table: &Table,
        global: &Global,
        unit: &ScanUnit,
        index: usize,
    ) -> Result<Open, KrishivError> {
        let ahead = if self.schemas.read.fields.is_empty() {
            0
        } else {
            unit.bytes.unwrap_or(IO_BUFFER).min(IO_BUFFER)
        };
        let ahead = usize::try_from(ahead).unwrap_or(usize::MAX);
        share.resize(ahead).await?;
        let fragment = usize::try_from(unit.fragment)
            .ok()
            .and_then(|id| table.get_fragment(id))
            .ok_or_else(|| internal("a planned Lance fragment is not in its version"))?;
        let config = FragReadConfig::default()
            // Blobs are fetched by row address, and a read without columns needs one to count by.
            .with_row_address(
                self.row_ids || self.schemas.blobs || self.schemas.read.fields.is_empty(),
            )
            .with_base_schedulers(global.schedulers.clone())
            .with_reader_priority(u32::try_from(index).unwrap_or(u32::MAX));
        let stable = table.manifest().uses_stable_row_ids();
        let whole = reading(config.clone(), &self.schemas.metadata, stable);
        let batch_size = self
            .table
            .batch_size
            .unwrap_or_else(|| u32::try_from(query.config().batch_size).unwrap_or(u32::MAX))
            .max(1);
        let split = u32::try_from(index).unwrap_or(u32::MAX);
        let mut rows = vec![unit.rows.clone()];
        if let Some(first) = self.first.as_ref().filter(|first| first.worthwhile()) {
            let config = config.clone();
            let found = first
                .rows(&fragment, &unit.rows, config, batch_size, share, ahead)
                .await?;
            rows = found.unwrap_or(rows);
            if rows.is_empty() {
                return Ok(Open {
                    split,
                    batches: futures::stream::empty().boxed(),
                    described: None,
                    ahead,
                });
            }
        }
        let reader = fragment
            .open(&self.schemas.read, whole)
            .await
            .map_err(|e| self.lance(&e))?;
        let batches = reader
            .read_ranges(rows.into(), batch_size)
            .await
            .map_err(|e| self.lance(&e))?;
        Ok(Open {
            split,
            batches,
            described: None,
            ahead,
        })
    }

    async fn next_batch(
        &self,
        table: &Table,
        open: &mut Open,
        share: &mut ScanShare,
    ) -> Result<Option<RecordBatch>, KrishivError> {
        let mut batch = match open.described.take() {
            Some(rest) => rest,
            None => match open.batches.next().await {
                Some(batch) => batch.await.map_err(|e| self.lance(&e))?,
                None => return Ok(None),
            },
        };
        if self.schemas.view.fields.is_empty() && self.schemas.metadata.is_empty() {
            let ids = self.row_ids.then(|| row_ids(&batch)).transpose()?;
            let ids = ids.map_or_else(Vec::new, Vec::from);
            // The row ids are all this batch holds, and they are charged too.
            let held = array_bytes(&ids);
            share.resize(open.ahead.saturating_add(held)).await?;
            let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            return RecordBatch::try_new_with_options(Arc::clone(&self.output), ids, &rows)
                .map(Some)
                .map_err(|e| internal(&e.to_string()));
        }
        if self.schemas.blobs {
            let (rows, bytes) = rows_within(&self.schemas.view, &batch, BLOB_BATCH_BYTES)
                .map_err(|e| self.lance(&e))?;
            if rows < batch.num_rows() {
                open.described = Some(batch.slice(rows, batch.num_rows() - rows));
                batch = batch.slice(0, rows);
            }
            // Memory for the blobs is waited for before they are loaded.
            let blobs = usize::try_from(bytes).unwrap_or(usize::MAX);
            let held = blobs.saturating_add(batch.get_array_memory_size());
            share.resize(open.ahead.saturating_add(held)).await?;
        }
        // Taken here: loading the blobs ends the addresses they are found by.
        let ids = self.row_ids.then(|| row_ids(&batch)).transpose()?;
        let metadata = taken(&batch, &self.schemas.metadata)?;
        if self.schemas.blobs {
            batch = materialize_blob_v2_binary_batch(table, &self.schemas.view, batch)
                .await
                .map_err(|e| self.lance(&e))?;
        }
        if self.row_ids || !metadata.is_empty() {
            batch = stored_only(&batch)?;
        }
        // Measured here: past the bridge a slice hides the page it keeps alive.
        // The metadata columns and row ids are not in `batch`, so they are added.
        let row_ids_bytes = ids.as_ref().map_or(0, |ids| array_bytes(ids));
        let hidden = array_bytes(&metadata).saturating_add(row_ids_bytes);
        let held = open.ahead.saturating_add(batch.get_array_memory_size());
        let held = held.saturating_add(hidden);
        // Converting extension values builds new arrays: that memory is waited for first.
        let converted = self.schemas.conversion_bound(&batch);
        share.resize(held.saturating_add(converted)).await?;
        let batch = self.schemas.engine_batch(&record_batch_59_to_60(&batch)?)?;
        let batch = if metadata.is_empty() {
            batch
        } else {
            joined(&batch, metadata, &self.schemas.whole)?
        };
        let batch = project_batch(&batch, &self.projection)?;
        let Some(ids) = ids else {
            return Ok(Some(batch));
        };
        let columns = batch.columns().iter().cloned().chain(ids).collect();
        RecordBatch::try_new(Arc::clone(&self.output), columns)
            .map(Some)
            .map_err(|e| internal(&e.to_string()))
    }
}

fn array_bytes(arrays: &[ArrayRef]) -> usize {
    arrays
        .iter()
        .map(arrow_array::Array::get_array_memory_size)
        .sum()
}

impl Source for LanceSource {
    fn name(&self) -> &'static str {
        "LanceScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, _: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(Global {
            table: OnceCell::new(),
            schedulers: BaseSchedulers::new(IO_BUFFER),
            next: AtomicUsize::new(0),
        }))
    }

    fn max_parallelism(&self, _: &GlobalState) -> usize {
        self.units.len().max(1)
    }

    fn local_state(&self, ctx: &TaskContext, _: &GlobalState) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(Local {
            query: Arc::clone(ctx.query()),
            share: ScanShare::new(ctx.query().scan_gate()),
            rows: self.runtime.source_rows(&self.output, ctx.partition()),
            base: ctx.partition_base(),
            current: None,
            claimed: 0,
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> Pin<Box<dyn Future<Output = krishiv_exec::Result<Option<Batch>>> + Send + 'a>> {
        Box::pin(async move {
            let global = (global.as_ref() as &dyn Any)
                .downcast_ref::<Global>()
                .ok_or_else(|| internal("a Lance scan got another operator's global state"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("a Lance scan got another operator's local state"))?;
            self.next(local, global).await
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local.downcast_ref::<Local>().map_or(0, |l| l.claimed)
    }
}
