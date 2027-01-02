// SPDX-License-Identifier: Apache-2.0
//! Reads a [`PaimonTable`](crate::PaimonTable): drivers take splits in turn.
//!
//! The splits are planned again when the scan runs, with the filters pushed into it, so the files
//! they rule out are never opened. A split whose rows need no merge goes through the engine's own
//! Parquet reader ([`RawScan`]), the others through the library's. Decoding runs on the driver that
//! asks for the next batch.

use std::any::Any;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use futures::StreamExt;
use krishiv_arrow_bridge::record_batch_59_to_60;
use krishiv_common::error::KrishivError;
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, QueryContext, RuntimeFilters,
    ScanPushdown, ScanPushdowns, Source, SourceRows, TaskContext,
};
use krishiv_io::{
    ColumnPath, MetadataCols, PushdownExpr, RowLevel, ScanGate, ScanShare, project_batch,
    project_schema,
};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;
use paimon::spec::{DataField, Predicate};
use paimon::table::{ArrowRecordBatchStream, IncrementalScanMode, Table};
use tokio::sync::OnceCell;

use crate::error::internal;
use crate::incremental::Unit;
use crate::predicate::translate;
use crate::provider::PaimonFiles;
use crate::raw::{RawFile, RawScan};
use crate::table::Inner;
use crate::types::{engine_schema, to_engine};
use crate::zoned::check_read;

/// The most a split counts for before its first batch is measured.
const READ_AHEAD: u64 = 64 << 20;

/// The schemas one read goes through.
struct ReadSchemas {
    /// The columns read, in the table's order.
    fields: Vec<DataField>,
    /// `fields` in engine types.
    pruned: SchemaRef,
    /// `pruned` in the order asked for.
    output: SchemaRef,
}

impl ReadSchemas {
    /// The schemas that read `projection` (`None`: every column) of `stored`. A nested column is
    /// read whole, and pruned after.
    fn new(
        stored: &[DataField],
        projection: Option<&[ColumnPath]>,
        table: &str,
    ) -> Result<Self, KrishivError> {
        let wanted = |field: &&DataField| {
            projection.is_none_or(|columns| {
                let mut roots = columns.iter().filter_map(|c| c.0.first());
                roots.any(|root| root == field.name())
            })
        };
        let fields: Vec<DataField> = stored.iter().filter(wanted).cloned().collect();
        let pruned = engine_schema(&fields, table)?;
        let output = match projection {
            None => Arc::clone(&pruned),
            Some(columns) => project_schema(&pruned, columns)?,
        };
        Ok(Self {
            fields,
            pruned,
            output,
        })
    }
}

/// The scan the planner pushes columns and filters into.
pub(crate) struct PaimonScan {
    table: Arc<Inner>,
    schema: SchemaRef,
}

impl PaimonScan {
    pub(crate) fn new(table: Arc<Inner>, schema: SchemaRef) -> Self {
        Self { table, schema }
    }

    fn translated(&self, filter: &PushedFilter) -> Option<Predicate> {
        translate(filter.expr.as_ref()?, self.table.table.schema().fields())
    }
}

impl ScanPushdown for PaimonScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        match self.translated(filter) {
            Some(_) => FilterPushdown::Inexact,
            None => FilterPushdown::Unsupported,
        }
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if pushdowns.selection.is_some()
            || pushdowns.row_id
            || pushdowns.metadata != MetadataCols::default()
            || !pushdowns.variant_requests.is_empty()
        {
            return Err(internal(
                "a Paimon scan was asked for what it does not offer",
            ));
        }
        // Past a filter that may raise, no row may go missing: that filter would not see it.
        let usable = || {
            let filters = pushdowns.filters.iter();
            filters.take_while(|f| matches!(f.rows, RowLevel::Full))
        };
        let filters: Vec<Predicate> = usable().filter_map(|f| self.translated(f)).collect();
        let pushed: Vec<PushdownExpr> = usable().filter_map(|f| f.expr.clone()).collect();
        let schemas = ReadSchemas::new(
            self.table.table.schema().fields(),
            pushdowns.projection.as_deref(),
            &self.table.opener.name,
        )?;
        Ok(Arc::new(PaimonSource {
            table: Arc::clone(&self.table),
            filter: (!filters.is_empty()).then(|| Predicate::and(filters)),
            pushed: (!pushed.is_empty()).then_some(PushdownExpr::And(pushed)),
            schemas,
            projection: pushdowns.projection,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct PaimonSource {
    table: Arc<Inner>,
    filter: Option<Predicate>,
    /// The same filters for the engine's own reader.
    pushed: Option<PushdownExpr>,
    schemas: ReadSchemas,
    projection: Option<Vec<ColumnPath>>,
    runtime: RuntimeFilters,
}

/// The table with the running query's read budget, and the splits its filter leaves.
struct Planned {
    table: Table,
    files: PaimonFiles,
    /// The engine's own reader, for a table it can read.
    raw: Option<RawScan>,
    units: Vec<Unit>,
}

/// What the scan's drivers share.
struct Global {
    /// Planned by the first driver.
    planned: OnceCell<Planned>,
    next: AtomicUsize,
}

/// One driver's state.
struct Local {
    query: Arc<QueryContext>,
    /// Counts the batch in hand against the query's scans.
    share: ScanShare,
    /// What the engine's own reader holds.
    memory: Reservation,
    gate: Arc<ScanGate>,
    rows: SourceRows,
    /// The first partition id of this driver's scan; splits are numbered from it.
    base: u32,
    current: Option<Open>,
    claimed: u64,
}

/// A split being read.
struct Open {
    /// The split's partition id, which its batches carry: `TABLESAMPLE` draws per partition.
    split: u32,
    reading: Reading,
}

enum Reading {
    Library {
        batches: ArrowRecordBatchStream,
        /// The part of the share held for reading ahead.
        ahead: usize,
    },
    /// The split's files one after another, through the engine's own reader.
    Raw {
        /// The split's place in the plan.
        index: usize,
        /// The file to open next.
        next: usize,
        file: Option<Box<RawFile>>,
    },
}

/// `work`, unless the query is cancelled first.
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

impl PaimonSource {
    fn error(&self, error: &paimon::Error) -> KrishivError {
        self.table.opener.error(error)
    }

    async fn plan(&self, query: &QueryContext) -> Result<Planned, KrishivError> {
        let (table, files) = self.table.reopen(query.read_budget()).await?;
        let units = self.table.units(&table, self.filter.clone()).await?;
        let raw = RawScan::new(
            &table,
            &self.schemas.fields,
            &self.schemas.pruned,
            self.pushed.clone(),
            &self.table.opener.name,
        )?;
        Ok(Planned {
            table,
            files,
            raw,
            units,
        })
    }

    async fn next(
        &self,
        local: &mut Local,
        global: &Global,
    ) -> Result<Option<Batch>, KrishivError> {
        let query = Arc::clone(&local.query);
        loop {
            query.check_cancelled()?;
            let planned = if let Some(planned) = global.planned.get() {
                planned
            } else {
                // Boxed: planning is a large future (`clippy::large_futures`), and it runs once.
                let planned = global.planned.get_or_try_init(|| self.plan(&query));
                or_cancelled(&query, Box::pin(planned)).await?
            };
            if let Some(open) = local.current.as_mut() {
                let split = open.split;
                let batch = self.next_batch(
                    planned,
                    &mut open.reading,
                    &mut local.share,
                    &mut local.memory,
                    &local.gate,
                );
                let Some(batch) = or_cancelled(&query, batch).await? else {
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
            let Some(split) = planned.units.get(index) else {
                return Ok(None);
            };
            local.claimed += 1;
            local.rows.start_partition();
            let open = self.open(&mut local.share, planned, index, split);
            let reading = or_cancelled(&query, open).await?;
            let index = u32::try_from(index).unwrap_or(u32::MAX);
            local.current = Some(Open {
                split: local.base.saturating_add(index),
                reading,
            });
        }
    }

    /// Starts reading `split`, once the query has memory for its first batch.
    async fn open(
        &self,
        share: &mut ScanShare,
        planned: &Planned,
        index: usize,
        unit: &Unit,
    ) -> Result<Reading, KrishivError> {
        if let (Some(raw), Unit::Rows(split)) = (&planned.raw, unit) {
            let takes = raw.takes(&planned.table, split).await;
            if takes.map_err(|e| self.error(&e))? {
                return Ok(Reading::Raw {
                    index,
                    next: 0,
                    file: None,
                });
            }
        }
        check_read(&planned.table, &unit.splits(), &self.table.opener.name).await?;
        let ahead = usize::try_from(unit.bytes().min(READ_AHEAD)).unwrap_or(usize::MAX);
        share.resize(ahead).await?;
        let names: Vec<&str> = self.schemas.fields.iter().map(DataField::name).collect();
        let mut read = planned.table.new_read_builder();
        read.with_projection(&names).map_err(|e| self.error(&e))?;
        // Of a key that changed, the filter could drop only one of the two rows compared.
        let compares =
            matches!(unit, Unit::Changes(plan) if plan.mode() == IncrementalScanMode::Diff);
        if let Some(filter) = self.filter.as_ref().filter(|_| !compares) {
            read.with_filter(filter.clone());
        }
        let batches = read
            .new_read()
            .and_then(|read| match unit {
                Unit::Rows(split) => read.to_arrow(std::slice::from_ref(split)),
                Unit::Changes(plan) => read.to_incremental_arrow(plan),
            })
            .map_err(|e| self.error(&e))?;
        Ok(Reading::Library { batches, ahead })
    }

    async fn next_batch(
        &self,
        planned: &Planned,
        reading: &mut Reading,
        share: &mut ScanShare,
        memory: &mut Reservation,
        gate: &Arc<ScanGate>,
    ) -> Result<Option<RecordBatch>, KrishivError> {
        let (index, next, file) = match reading {
            Reading::Library { batches, ahead } => {
                let Some(batch) = batches.next().await else {
                    return Ok(None);
                };
                let batch = batch.map_err(|e| self.error(&e))?;
                if self.schemas.fields.is_empty() {
                    return self.counted(batch.num_rows()).map(Some);
                }
                // Measured here: past the bridge a slice hides the page it keeps alive.
                let held = ahead.saturating_add(batch.get_array_memory_size());
                share.resize(held).await?;
                let batch = to_engine(&record_batch_59_to_60(&batch)?, &self.schemas.pruned)?;
                return self.finished(batch).map(Some);
            }
            Reading::Raw { index, next, file } => (*index, next, file),
        };
        let (Some(raw), Some(Unit::Rows(split))) = (&planned.raw, planned.units.get(index)) else {
            return Err(internal("a Paimon split has no reader"));
        };
        loop {
            if let Some(open) = file {
                if let Some(batch) = raw.next_batch(open).await? {
                    return self.finished(batch).map(Some);
                }
                *file = None;
            }
            let gate = Arc::clone(gate);
            let files = &planned.files;
            let opened = raw.open(files, split, *next, &self.runtime, memory, gate);
            let Some(opened) = opened.await? else {
                return Ok(None);
            };
            *next += 1;
            *file = Some(Box::new(opened));
        }
    }

    /// `rows` rows without columns: only their count matters.
    fn counted(&self, rows: usize) -> Result<RecordBatch, KrishivError> {
        let rows = RecordBatchOptions::new().with_row_count(Some(rows));
        let schema = Arc::clone(&self.schemas.output);
        RecordBatch::try_new_with_options(schema, Vec::new(), &rows)
            .map_err(|e| internal(&e.to_string()))
    }

    /// `batch`, which has the columns read, with the columns asked for.
    fn finished(&self, batch: RecordBatch) -> Result<RecordBatch, KrishivError> {
        match &self.projection {
            _ if self.schemas.fields.is_empty() => self.counted(batch.num_rows()),
            None => Ok(batch),
            Some(columns) => project_batch(&batch, columns),
        }
    }
}

impl Source for PaimonSource {
    fn name(&self) -> &'static str {
        "PaimonScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schemas.output)
    }

    fn global_state(&self, _: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(Global {
            planned: OnceCell::new(),
            next: AtomicUsize::new(0),
        }))
    }

    fn max_parallelism(&self, _: &GlobalState) -> usize {
        self.table.splits.max(1)
    }

    fn local_state(&self, ctx: &TaskContext, _: &GlobalState) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(Local {
            query: Arc::clone(ctx.query()),
            share: ScanShare::new(ctx.query().scan_gate()),
            memory: ctx.consumer().reservation(),
            gate: Arc::clone(ctx.query().scan_gate()),
            rows: self
                .runtime
                .source_rows(&self.schemas.output, ctx.partition()),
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
                .ok_or_else(|| internal("a Paimon scan got another operator's global state"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("a Paimon scan got another operator's local state"))?;
            self.next(local, global).await
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local.downcast_ref::<Local>().map_or(0, |l| l.claimed)
    }
}
