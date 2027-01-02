// SPDX-License-Identifier: Apache-2.0
//! `batches` as an in-memory table: the part of [`Session::register_batches`] that a script's result
//! shares, and batches as a frame without a table ([`Session::batches_frame`]).

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use std::any::Any;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::ScanPushdown;
use krishiv_exec::planner::TableProvider;
use krishiv_exec::{
    BoundScan, FilterPushdown, MemoryScan, OfferedConjunct, PushedFilter, ScanDecision,
    ScanPushdowns, Source, SourceConjunct, SourceFilter,
};
use krishiv_memory::{MemoryPool, Reservation};
use krishiv_plan::analyzer::TableColumn;
use krishiv_plan::{LocalRelation, LogicalPlan, PlanNode, ReadSource};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;

use crate::catalog::{SourceCode, TempTable};
use crate::dataframe::DataFrame;
use crate::partitioned_source::{self, PartitionedSource, PlannedPartitions, SourceRead};
use crate::session::{Session, internal};

impl Session {
    /// `batches` (of `schema`) as an in-memory table and its columns: the batches are held once, as
    /// content-addressed IPC in the session's store, memory-accounted; the table holds the lease.
    pub(crate) fn memory_table(
        &self,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<(Vec<TableColumn>, krishiv_exec::planner::MemoryTable), KrishivError> {
        let columns = schema
            .fields()
            .iter()
            .map(|f| {
                Ok(TableColumn::new(
                    f.name().clone(),
                    DataType::from_arrow_field(f)?,
                    f.is_nullable(),
                ))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        if let Some(b) = batches.iter().find(|b| b.schema() != schema) {
            return Err(internal(format!(
                "a batch of schema {} for a table of schema {schema}",
                b.schema()
            )));
        }
        let canonical = crate::carrier::canonical_schema(schema);
        let batches = batches
            .into_iter()
            .map(|b| crate::carrier::recarried(&b, &canonical))
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let (schema, batches) = crate::carrier::as_views(&canonical, batches)?;
        let batches: Vec<Batch> = batches.into_iter().map(Batch::new).collect();
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let lease = self.state.relations.insert(&schema, &batches)?;
        Ok((
            columns,
            krishiv_exec::planner::MemoryTable::from_lease(schema, rows, lease),
        ))
    }

    /// A frame over `batches` (of `schema`) that no name reaches. They are in the relation store
    /// until the last frame made from it is dropped.
    pub(crate) fn batches_frame(
        &self,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<DataFrame, KrishivError> {
        let schema = crate::carrier::canonical_schema(schema);
        let batches = batches
            .iter()
            .map(|b| crate::carrier::recarried(b, &schema))
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let (schema, batches) = crate::carrier::as_views(&schema, batches)?;
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let bytes: u64 = batches
            .iter()
            .map(|b| b.get_array_memory_size() as u64)
            .sum();
        let batches: Vec<Batch> = batches.into_iter().map(Batch::new).collect();
        let lease = self.state.relations.insert(&schema, &batches)?;
        let local = LocalRelation::from_lease(schema, &lease, rows, bytes);
        let plan = LogicalPlan::new(PlanNode::Read(ReadSource::Local(local)));
        Ok(DataFrame::new(self.clone(), Arc::new(plan)))
    }
}

/// What a `SourceTable` calls each time a scan reads it: the table's rows as batches of its schema.
pub type BatchSource = Arc<dyn Fn() -> Result<Vec<RecordBatch>, KrishivError> + Send + Sync>;

/// What a source's planning call answered for the filters it was offered.
pub struct PlannedRead {
    /// Per offered filter: the source honours it, so the engine does not evaluate it again.
    pub pushed: Vec<bool>,
    /// The read of the planned source: the batches of one execution.
    pub read: SourceRead,
}

impl std::fmt::Debug for PlannedRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlannedRead")
            .field("pushed", &self.pushed)
            .finish_non_exhaustive()
    }
}

/// A source that plans its read once per physical plan, seeing the filters over it (the Python Data
/// Source's `reader()`, `pushFilters` and `partitions()`). It runs user code and never reads rows.
pub trait SourcePlanner: Send + Sync {
    /// Plans a read with `filters` (the serializable conjuncts, in written order).
    ///
    /// # Errors
    /// Whatever the source's planning raises.
    fn plan(&self, filters: &[SourceFilter]) -> Result<PlannedRead, KrishivError>;

    /// The same planner with its user code run by `host`, as [`PartitionedSource::for_host`].
    fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn SourcePlanner>> {
        let _ = host;
        None
    }
}

/// A table whose rows come from a callback, asked afresh for every scan of a query (not
/// once per registration), when the scan runs: planning and `EXPLAIN` read nothing (design
/// P3-T040 §3.3). A partitioned source lists its partitions once per table and every scan without
/// pushed filters reads them, as Spark keeps a Python source's read info per `load`; a scan with
/// pushed filters is planned on its own.
#[derive(Clone)]
pub(crate) struct SourceTable {
    label: String,
    schema: SchemaRef,
    source: SourceRead,
    /// The most bytes one scan's batches may hold ([`MAX_SOURCE_BYTES`]; a field so a test can lower it).
    max_bytes: usize,
    /// The session's pool; every scan counts its bytes in a child group of its own, so an abort of
    /// one scan's group never reaches a later scan.
    memory: Arc<dyn MemoryPool>,
    /// The schema `source`'s batches have (before the carrier's canonical form), which they are
    /// checked against.
    declared: SchemaRef,
    /// Plans the read once per physical plan, when the source takes filters.
    planner: Option<Arc<dyn SourcePlanner>>,
    /// The partitions of `source` once a scan listed them, shared by every clone of this table.
    planned: PlanSlot,
}

/// Where a partitioned source keeps its plan; `None` until the first scan.
type PlanSlot = Arc<tokio::sync::Mutex<Option<Arc<dyn PlannedPartitions>>>>;

/// A scan's bytes in the session's pool, released when the scan and every scan derived from it
/// are gone.
struct ScanHold {
    _pool: Arc<dyn MemoryPool>,
    // Never locked: the Mutex only makes the guard `Sync`; dropping it releases the reservation.
    _reservation: std::sync::Mutex<Reservation>,
}

/// The most bytes of batches one scan of a [`SourceTable`] may hold: the interim embedded path
/// materialises a source when the scan runs, so it is capped (⚗, design P3-T040 §3.3).
const MAX_SOURCE_BYTES: usize = 1 << 30;

impl std::fmt::Debug for SourceTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceTable")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl SourceTable {
    /// The partitions of `source`, listed once for this table: every scan of it, in one query or in
    /// several, reads the same ones, as Spark's `PythonDataSourceV2` keeps its read info (goldens
    /// `union_self` and `state` of `python-datasource-partitions`, `explain_count_show` without a
    /// filter of `python-datasource-pushdown`). A failed plan is not kept.
    ///
    /// The source's own code runs under the lock: a second scan waits for the first plan. A cancelled
    /// query stops its plan when the source can ([`PartitionedSource::plan_async`]) and the next scan
    /// plans again; otherwise the call runs to its end, holding the lock, and its plan is kept. A
    /// `partitions()` that scans its own table never returns.
    async fn planned(self) -> krishiv_exec::Result<Arc<dyn PlannedPartitions>> {
        let SourceRead::Partitions(source) = self.source else {
            return Err(internal("a source read whole has no partitions".to_owned()));
        };
        let mut slot = self.planned.lock_owned().await;
        if let Some(planned) = slot.as_ref() {
            return Ok(Arc::clone(planned));
        }
        // Asked only under the lock: the call can start before the future is polled.
        if let Some(planning) = source.plan_async() {
            let planned = planning.await?;
            *slot = Some(Arc::clone(&planned));
            return Ok(planned);
        }
        crate::python_source_call(move || {
            let planned = source.plan()?;
            *slot = Some(Arc::clone(&planned));
            Ok(planned)
        })
        .await
    }

    /// [`Self::planned`] on the calling thread, which it blocks: for a scan whose execution did not await
    /// it first ([`TableProvider::prepare`]).
    fn plan(
        &self,
        source: &dyn PartitionedSource,
    ) -> krishiv_exec::Result<Arc<dyn PlannedPartitions>> {
        let mut slot = futures::executor::block_on(self.planned.lock());
        if let Some(planned) = slot.as_ref() {
            return Ok(Arc::clone(planned));
        }
        let planned = source.plan()?;
        *slot = Some(Arc::clone(&planned));
        Ok(planned)
    }

    /// This table with its source run by `host`; `None` when the source does not take it. Partitions
    /// already listed are kept, unless a scan is listing them now. The source's code runs without the lock:
    /// it may scan this table.
    fn for_host(&self, host: &dyn Any) -> Option<Self> {
        let SourceRead::Partitions(source) = &self.source else {
            return None;
        };
        let source = source.for_host(host)?;
        let listed = self.planned.try_lock().ok().and_then(|slot| slot.clone());
        let planned = listed.and_then(|planned| planned.for_host(host));
        Some(Self {
            source: SourceRead::Partitions(source),
            planner: self
                .planner
                .as_ref()
                .map(|p| p.for_host(host).unwrap_or_else(|| Arc::clone(p))),
            planned: Arc::new(tokio::sync::Mutex::new(planned)),
            ..self.clone()
        })
    }

    /// The schema of the table's columns, as the engine carries them.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// One batch of the source as the engine carries it; it must have the declared schema.
    pub(crate) fn carried(&self, batch: &RecordBatch) -> Result<Batch, KrishivError> {
        if batch.schema() != self.declared {
            return Err(internal(format!(
                "a batch of schema {} for a table of schema {}",
                batch.schema(),
                self.declared
            )));
        }
        crate::carrier::recarried(batch, &self.schema).map(Batch::new)
    }

    /// Reads the source and holds its bytes: one read of the callback.
    fn materialize(&self) -> krishiv_exec::Result<MemoryScan> {
        let SourceRead::Whole(source) = &self.source else {
            return Err(internal(
                "a partitioned source is not read whole".to_owned(),
            ));
        };
        let batches = source()?;
        let bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        if bytes > self.max_bytes {
            return Err(krishiv_common::error::KrishivPythonDataSourceLimit {
                source: self.label.clone(),
                bytes: bytes.to_string(),
                limit: self.max_bytes.to_string(),
            }
            .into());
        }
        let batches = batches
            .into_iter()
            .map(|b| self.carried(&b))
            .collect::<Result<Vec<Batch>, KrishivError>>()?;
        let pool = self.memory.child("python_source", None);
        let consumer = pool.register("python_source", None);
        let mut reservation = Reservation::new(Arc::clone(&pool), consumer);
        reservation.try_grow(bytes).map_err(KrishivError::from)?;
        let hold = ScanHold {
            _pool: pool,
            _reservation: std::sync::Mutex::new(reservation),
        };
        // The source's rows count toward the query's `krishiv.query.maxScanBytes`, as file reads do.
        Ok(MemoryScan::try_new(Arc::clone(&self.schema), batches)?
            .with_guard(Arc::new(hold))
            .with_read_bytes(u64::try_from(bytes).unwrap_or(u64::MAX)))
    }
}

impl TableProvider for SourceTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(LazySourceScan {
            table: self.clone(),
            read: std::sync::Mutex::new(None),
        }))
    }

    fn prepare(&self) -> Option<futures::future::BoxFuture<'static, krishiv_exec::Result<()>>> {
        if !matches!(self.source, SourceRead::Partitions(_)) {
            return None;
        }
        let planned = self.clone().planned();
        Some(Box::pin(async move { planned.await.map(|_| ()) }))
    }

    fn rebound(&self, host: &dyn Any) -> Option<Arc<dyn TableProvider>> {
        Some(Arc::new(self.for_host(host)?))
    }
}

/// A scan of a [`SourceTable`] that reads the source when its data is first needed. The planner
/// asks a provider for a scan only to learn the schema, and execution asks again, so reading in
/// `scan` would read the source twice and could consume a one-shot reader before the query runs.
struct LazySourceScan {
    table: SourceTable,
    read: std::sync::Mutex<Option<Arc<MemoryScan>>>,
}

impl LazySourceScan {
    fn read(&self) -> krishiv_exec::Result<Arc<MemoryScan>> {
        let mut slot = self
            .read
            .lock()
            .map_err(|_| internal("a poisoned Python source read".to_owned()))?;
        if let Some(scan) = slot.as_ref() {
            return Ok(Arc::clone(scan));
        }
        let scan = Arc::new(self.table.materialize()?);
        *slot = Some(Arc::clone(&scan));
        Ok(scan)
    }
}

/// The read a decided scan planned: it holds no rows until [`BoundScan::read`].
struct BoundSource {
    table: SourceTable,
}

impl BoundScan for BoundSource {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.table.schema)
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        // From the schema alone: an empty in-memory scan gives its answer and its refusals.
        MemoryScan::try_new(Arc::clone(&self.table.schema), Vec::new())?.output_schema(pushdowns)
    }

    fn explain(&self, _pushdowns: &ScanPushdowns) -> Option<String> {
        None
    }

    fn read(
        &self,
    ) -> futures::future::BoxFuture<'static, krishiv_exec::Result<Arc<dyn ScanPushdown>>> {
        let table = self.table.clone();
        Box::pin(async move {
            if matches!(table.source, SourceRead::Partitions(_)) {
                let planned = table.clone().planned().await?;
                return Ok(
                    Arc::new(partitioned_source::scan(table, planned)) as Arc<dyn ScanPushdown>
                );
            }
            // The source runs user code (Python) and blocks: on a bounded `krishiv-pysrc` thread, not
            // an engine pool thread; the caller races this future against the query's cancel.
            // The source's own error keeps its class (a Python exception is `PYTHON_DATA_SOURCE_ERROR`).
            let scan = crate::python_source_call(move || table.materialize()).await?;
            Ok(Arc::new(scan) as Arc<dyn ScanPushdown>)
        })
    }
}

impl ScanPushdown for LazySourceScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.table.schema)
    }

    fn decides_once(&self) -> bool {
        self.table.planner.is_some() || matches!(self.table.source, SourceRead::Partitions(_))
    }

    fn decide(
        &self,
        conjuncts: &[OfferedConjunct],
        _projection: &[krishiv_io::ColumnPath],
    ) -> krishiv_exec::Result<ScanDecision> {
        let Some(planner) = &self.table.planner else {
            if matches!(self.table.source, SourceRead::Partitions(_)) {
                return Ok(ScanDecision {
                    pushed: vec![false; conjuncts.len()],
                    bound: Arc::new(BoundSource {
                        table: self.table.clone(),
                    }),
                });
            }
            return Err(internal("this scan does not decide once".to_owned()));
        };
        let offered: Vec<(usize, &SourceFilter)> = conjuncts
            .iter()
            .enumerate()
            .filter_map(|(i, c)| match &c.source {
                SourceConjunct::Serializable(f) => Some((i, f)),
                _ => None,
            })
            .collect();
        let mut pushed = vec![false; conjuncts.len()];
        let mut table = self.table.clone();
        // Spark calls Python for pushdown only when something serializes.
        if !offered.is_empty() {
            let filters: Vec<SourceFilter> = offered.iter().map(|(_, f)| (*f).clone()).collect();
            let planned = planner.plan(&filters)?;
            if planned.pushed.len() != filters.len() {
                return Err(internal(format!(
                    "a source planned {} answers for {} filters",
                    planned.pushed.len(),
                    filters.len()
                )));
            }
            for ((i, _), taken) in offered.iter().zip(planned.pushed) {
                pushed[*i] = taken;
            }
            // Another read than the one without filters has partitions of its own. A planner that was
            // offered filters it does not take answers with the table's read, which keeps its plan.
            if !planned.read.is(&table.source) {
                table.source = planned.read;
                table.planned = PlanSlot::default();
            }
        }
        Ok(ScanDecision {
            pushed,
            bound: Arc::new(BoundSource { table }),
        })
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Exact
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if let SourceRead::Partitions(source) = &self.table.source {
            let planned = self.table.plan(source.as_ref())?;
            return partitioned_source::scan(self.table.clone(), planned).build(pushdowns);
        }
        self.read()?.build(pushdowns)
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        if pushdowns.selection.is_some()
            || pushdowns.metadata != krishiv_io::MetadataCols::default()
        {
            // The in-memory scan refuses these; ask it (reads the source).
            if matches!(self.table.source, SourceRead::Partitions(_)) {
                return MemoryScan::try_new(Arc::clone(&self.table.schema), Vec::new())?
                    .output_schema(pushdowns);
            }
            return self.read()?.output_schema(pushdowns);
        }
        match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.table.schema, paths),
            None => Ok(Arc::clone(&self.table.schema)),
        }
    }

    fn with_memory_batches(
        &self,
        batches: Vec<Batch>,
    ) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(MemoryScan::try_new(
            Arc::clone(&self.table.schema),
            batches,
        )?))
    }
}

impl Session {
    /// Registers the temporary table `name` of `schema` whose rows `source` returns each time a
    /// scan of it runs. The schema is fixed here (the analysis); the rows are not. A
    /// partitioned source is asked for its partitions once, by the first scan, so one that lists
    /// files sees new ones only after it is registered again; any other source is asked each time.
    ///
    /// `label` names the source in errors. Each scan's batches are counted in the session's memory
    /// pool (until that scan's sources are dropped) and capped at 1 GiB.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a column type Spark has no equivalent of;
    /// `KRISHIV_RESERVED_TEMP_VIEW_NAME` for a reserved name; `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` in a
    /// read-only session (ON-E1), as a temporary view is refused there.
    pub fn register_batch_source(
        &self,
        name: &str,
        label: &str,
        schema: SchemaRef,
        source: BatchSource,
    ) -> Result<(), KrishivError> {
        self.register_planned_source(name, label, schema, source, None)
    }

    /// As [`Self::register_batch_source`] for a source that plans its read once per physical plan with
    /// the filters over it: `planner` runs when the scan has a filter one of its conjuncts serializes
    /// to; `source` is the read without filters.
    ///
    /// # Errors
    /// As [`Self::register_batch_source`].
    pub fn register_planned_source(
        &self,
        name: &str,
        label: &str,
        schema: SchemaRef,
        source: impl Into<SourceRead>,
        planner: Option<Arc<dyn SourcePlanner>>,
    ) -> Result<(), KrishivError> {
        if self.state.mode.restricted() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        if crate::catalog::is_unwritable_view_name(name) {
            return Err(crate::catalog::reserved_temp_view_name(name));
        }
        let table =
            self.source_table(label, schema, source.into(), planner, SourceCode::Embedder)?;
        let case_sensitive = self.query_env().analysis.conf.case_sensitive;
        self.state.catalog.put(name, table, case_sensitive);
        self.state.cache.forget_view(name, case_sensitive);
        Ok(())
    }

    /// The catalog entry of a table of `schema` whose rows `source` gives to each scan. `code` is whose
    /// code `source` is, which decides the right a read of the table needs.
    pub(crate) fn source_table(
        &self,
        label: &str,
        schema: SchemaRef,
        source: SourceRead,
        planner: Option<Arc<dyn SourcePlanner>>,
        code: SourceCode,
    ) -> Result<TempTable, KrishivError> {
        let columns = schema
            .fields()
            .iter()
            .map(|f| {
                Ok(TableColumn::new(
                    f.name().clone(),
                    DataType::from_arrow_field(f)?,
                    f.is_nullable(),
                ))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let declared = Arc::clone(&schema);
        let schema = crate::carrier::canonical_schema(schema);
        Ok(TempTable::Provider {
            columns,
            table: Arc::new(SourceTable {
                label: label.to_owned(),
                schema,
                source,
                max_bytes: MAX_SOURCE_BYTES,
                memory: Arc::clone(&self.state.memory),
                declared,
                planner,
                planned: PlanSlot::default(),
            }),
            code,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partitioned_source::PartitionBatches;
    use arrow_array::Int32Array;
    use arrow_schema::{DataType as ArrowType, Field, Schema};

    #[test]
    fn planning_reads_the_schema_only_and_a_scan_reads_the_source_once() {
        let session = Session::builder().build().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", ArrowType::Int32, true)]));
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (s, r) = (Arc::clone(&schema), Arc::clone(&reads));
        let table = SourceTable {
            label: "demo".to_owned(),
            schema: Arc::clone(&schema),
            source: SourceRead::Whole(Arc::new(move || {
                r.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(vec![
                    RecordBatch::try_new(
                        Arc::clone(&s),
                        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                    )
                    .unwrap(),
                ])
            })),
            max_bytes: MAX_SOURCE_BYTES,
            memory: Arc::clone(&session.state.memory),
            declared: Arc::clone(&schema),
            planner: None,
            planned: PlanSlot::default(),
        };
        let planning = table.scan().unwrap();
        planning.table_schema();
        planning.output_schema(&ScanPushdowns::default()).unwrap();
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
        let execution = table.scan().unwrap();
        execution.build(ScanPushdowns::default()).unwrap();
        execution.build(ScanPushdowns::default()).unwrap();
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A source of no partitions that counts how often it is planned.
    struct CountedPlans(Arc<std::sync::atomic::AtomicUsize>);

    impl PartitionedSource for CountedPlans {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Arc::new(NoPartitions))
        }
    }

    struct NoPartitions;

    impl PlannedPartitions for NoPartitions {
        fn count(&self) -> usize {
            0
        }

        fn open(&self, partition: usize) -> Result<PartitionBatches, KrishivError> {
            Err(internal(format!("partition {partition} of none")))
        }
    }

    #[test]
    fn a_scan_plans_a_partitioned_source_once_however_often_it_is_built() {
        let session = Session::builder().build().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", ArrowType::Int32, true)]));
        let plans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let table = SourceTable {
            label: "demo".to_owned(),
            schema: Arc::clone(&schema),
            source: SourceRead::Partitions(Arc::new(CountedPlans(Arc::clone(&plans)))),
            max_bytes: MAX_SOURCE_BYTES,
            memory: Arc::clone(&session.state.memory),
            declared: schema,
            planner: None,
            planned: PlanSlot::default(),
        };
        let scan = table.scan().unwrap();
        assert_eq!(plans.load(std::sync::atomic::Ordering::SeqCst), 0);
        scan.build(ScanPushdowns::default()).unwrap();
        scan.build(ScanPushdowns::default()).unwrap();
        assert_eq!(plans.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A source over `source`, with nothing planned yet.
    fn partitioned_table(source: Arc<dyn PartitionedSource>) -> SourceTable {
        let session = Session::builder().build().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", ArrowType::Int32, true)]));
        SourceTable {
            label: "demo".to_owned(),
            schema: Arc::clone(&schema),
            source: SourceRead::Partitions(source),
            max_bytes: MAX_SOURCE_BYTES,
            memory: Arc::clone(&session.state.memory),
            declared: schema,
            planner: None,
            planned: PlanSlot::default(),
        }
    }

    #[test]
    fn every_scan_of_a_table_shares_one_plan() {
        let plans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let table = partitioned_table(Arc::new(CountedPlans(Arc::clone(&plans))));
        for table in [table.clone(), table.clone(), table] {
            let scan = table.scan().unwrap();
            scan.build(ScanPushdowns::default()).unwrap();
        }
        assert_eq!(plans.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A source that moves to a host, which is the session that asks: moving it reads that session's catalog,
    /// as a source's own code may.
    struct AsksItsHost(Arc<std::sync::atomic::AtomicUsize>);

    impl PartitionedSource for AsksItsHost {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            Err(internal("planned by the old host".to_owned()))
        }

        fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn PartitionedSource>> {
            let session = host.downcast_ref::<Session>()?;
            assert_eq!(session.temp_table_names().len(), 3);
            Some(Arc::new(CountedPlans(Arc::clone(&self.0))))
        }
    }

    /// The entry of `name`: its table and whose code it is.
    fn entry(session: &Session, name: &str) -> (Arc<dyn TableProvider>, SourceCode) {
        match &*session.state.catalog.get(name, false).expect(name) {
            TempTable::Provider { table, code, .. } => (Arc::clone(table), *code),
            other => panic!("{name}: {other:?}"),
        }
    }

    /// Two names of one table still share its one plan, a program's own source moves too and stays the
    /// program's, and a source may use the session while it moves.
    #[test]
    fn rebinding_keeps_shared_tables_shared_and_takes_an_embedders_source() {
        let session = Session::builder().build().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", ArrowType::Int32, true)]));
        let plans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = || -> Arc<dyn PartitionedSource> { Arc::new(AsksItsHost(Arc::clone(&plans))) };
        let client = session
            .source_table(
                "demo",
                Arc::clone(&schema),
                SourceRead::Partitions(source()),
                None,
                SourceCode::Client,
            )
            .unwrap();
        let TempTable::Provider { columns, table, .. } = &client else {
            panic!("{client:?}");
        };
        let same = TempTable::Provider {
            columns: columns.clone(),
            table: Arc::clone(table),
            code: SourceCode::Client,
        };
        session.state.catalog.put("first", client, false);
        session.state.catalog.put("second", same, false);
        session
            .register_planned_source(
                "program",
                "demo",
                schema,
                SourceRead::Partitions(source()),
                None,
            )
            .unwrap();

        session.rebind_sources(&session);

        let (first, code) = entry(&session, "first");
        assert_eq!(code, SourceCode::Client);
        let (second, _) = entry(&session, "second");
        for table in [&first, &second] {
            let scan = table.scan().unwrap();
            scan.build(ScanPushdowns::default()).unwrap();
        }
        assert_eq!(plans.load(std::sync::atomic::Ordering::SeqCst), 1);
        let (program, code) = entry(&session, "program");
        assert_eq!(code, SourceCode::Embedder);
        let scan = program.scan().unwrap();
        scan.build(ScanPushdowns::default()).unwrap();
        assert_eq!(plans.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// A source whose first plan fails.
    struct FailsOnce(Arc<std::sync::atomic::AtomicUsize>);

    impl PartitionedSource for FailsOnce {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            match self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => Err(internal("the first listing fails".to_owned())),
                _ => Ok(Arc::new(NoPartitions)),
            }
        }
    }

    #[test]
    fn a_failed_plan_is_not_kept() {
        let plans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let table = partitioned_table(Arc::new(FailsOnce(Arc::clone(&plans))));
        let build = || table.scan().unwrap().build(ScanPushdowns::default());
        assert!(build().is_err());
        build().unwrap();
        build().unwrap();
        assert_eq!(plans.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn a_plan_over_the_byte_cap_is_refused_and_the_table_debugs_by_schema() {
        let session = Session::builder().build().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", ArrowType::Int32, true)]));
        let s = Arc::clone(&schema);
        let table = SourceTable {
            label: "demo".to_owned(),
            schema: Arc::clone(&schema),
            source: SourceRead::Whole(Arc::new(move || {
                Ok(vec![
                    RecordBatch::try_new(
                        Arc::clone(&s),
                        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                    )
                    .unwrap(),
                ])
            })),
            max_bytes: 1,
            memory: Arc::clone(&session.state.memory),
            declared: Arc::clone(&schema),
            planner: None,
            planned: PlanSlot::default(),
        };
        let error = table
            .scan()
            .unwrap()
            .build(ScanPushdowns::default())
            .err()
            .expect("over the cap")
            .to_string();
        assert!(error.contains("demo"), "{error}");
        let shown = format!("{table:?}");
        assert!(
            shown.contains("SourceTable") && shown.contains("schema"),
            "{shown}"
        );
    }
}
