// SPDX-License-Identifier: Apache-2.0
//! The read of one `rewrite_data_files` group, run by at most as many drivers as the group is
//! expected to write files.
//!
//! On one worker an exchange is lowered into the operators around it, so the group's write runs
//! one sink driver per scan driver, and each driver's sink writes files of its own: two small
//! files read by two drivers would be "compacted" into two files. Iceberg 1.12.0 reads a group
//! in about `expected_output_files` splits (`SizeBasedFileRewritePlanner.inputSplitSize`), one
//! Spark task each, so a group expected to write one file is read and written by one task.
//! [`CappedScan`] bounds the drivers the same way; within that bound the morsels are claimed by
//! whichever driver is free, so the output files are not balanced by bytes as Spark's splits are.
//!
//! A sorted group is read by as many drivers as there are: its sort gives one ordered stream,
//! which one sink writes. The values of the table's transforms it sorts by are columns
//! [`Keyed`] adds to the rows read ([`key_name`]).

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{
    RewriteBatch, RewriteTransform, RowLevelCapabilities, RowLevelOperation, RowLevelProblem,
    RowLevelTable, RowLevelWrite, TableProvider,
};
use krishiv_exec::{
    ClaimReport, FilterPushdown, GlobalState, LocalState, PushedFilter, ScanPushdown,
    ScanPushdowns, Sink, Source, TaskContext,
};
use krishiv_io::{ColumnPath, FilterId, ScanTurn};
use krishiv_memory::{ConsumerHandle, Reservation};
use krishiv_types::batch::Batch;

use crate::session::internal;

/// The name of the column holding the sort key `i` of a rewrite.
pub(super) fn key_name(i: usize) -> String {
    format!("__krishiv_rewrite_key_{i}")
}

/// A column computed from top-level columns of the rows read.
#[derive(Debug, Clone)]
pub(super) struct KeyColumn {
    pub(super) name: String,
    pub(super) sources: Vec<String>,
    pub(super) transform: Arc<dyn RewriteTransform>,
}

/// The group's files of `table` as a provider whose scans run at most `tasks` drivers.
#[derive(Debug)]
pub(super) struct GroupTarget {
    pub(super) table: Arc<dyn RowLevelTable>,
    pub(super) files: Vec<Vec<u8>>,
    pub(super) tasks: usize,
    /// The computed columns, after the table's and the row id's.
    pub(super) keys: Vec<KeyColumn>,
}

/// The table of one group of a rewrite: `table`, but its group writer stages into `batch`.
/// Only a group's own query uses it, so what the trait asks for `DELETE`, `UPDATE` and `MERGE`
/// (`merge_on_read`, `delete_where`, ...) keeps its defaults.
#[derive(Debug)]
pub(super) struct GroupTable {
    pub(super) table: Arc<dyn RowLevelTable>,
    pub(super) batch: Arc<dyn RewriteBatch>,
    pub(super) group: usize,
}

impl RowLevelTable for GroupTable {
    fn capabilities(&self) -> RowLevelCapabilities {
        self.table.capabilities()
    }

    fn scan(&self) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        self.table.scan()
    }

    fn scan_files(&self, files: &[Vec<u8>]) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        self.table.scan_files(files)
    }

    fn rewriter(&self, request: &RowLevelWrite) -> Result<Arc<dyn Sink>, KrishivError> {
        self.table.rewriter(request)
    }

    fn group_rewriter(&self, request: &RowLevelWrite) -> Result<Arc<dyn Sink>, KrishivError> {
        self.batch.group_sink(self.group, request)
    }

    fn error(&self, op: RowLevelOperation, problem: &RowLevelProblem<'_>) -> Option<KrishivError> {
        self.table.error(op, problem)
    }
}

impl TableProvider for GroupTarget {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        let scan: Arc<dyn ScanPushdown> = Arc::new(CappedScan {
            inner: self.table.scan_files(&self.files)?,
            tasks: self.tasks.max(1),
        });
        Ok(if self.keys.is_empty() {
            scan
        } else {
            Arc::new(KeyedScan::new(scan, self.keys.clone()))
        })
    }

    fn identity(&self) -> Option<krishiv_exec::planner::TableIdentity> {
        self.table.identity()
    }

    fn row_level(&self, op: RowLevelOperation) -> Option<Arc<dyn RowLevelTable>> {
        (op == RowLevelOperation::Delete).then(|| Arc::clone(&self.table))
    }
}

/// `inner`, whose sources run at most `tasks` drivers.
pub(in crate::table_commands) struct CappedScan {
    pub(in crate::table_commands) inner: Arc<dyn ScanPushdown>,
    pub(in crate::table_commands) tasks: usize,
}

impl ScanPushdown for CappedScan {
    fn table_schema(&self) -> SchemaRef {
        self.inner.table_schema()
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        self.inner.filter_pushdown(filter)
    }

    fn only_reads_corrupt_record(&self, referenced: &[&str]) -> bool {
        self.inner.only_reads_corrupt_record(referenced)
    }

    fn supports_selection(&self) -> bool {
        self.inner.supports_selection()
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        Ok(Arc::new(Capped {
            inner: self.inner.build(pushdowns)?,
            tasks: self.tasks,
        }))
    }

    fn explain(&self, pushdowns: &ScanPushdowns) -> Option<String> {
        self.inner.explain(pushdowns)
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        self.inner.output_schema(pushdowns)
    }
}

/// A source run by at most `tasks` drivers; otherwise `inner` as it is.
struct Capped {
    inner: Arc<dyn Source>,
    tasks: usize,
}

impl Source for Capped {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        self.inner.global_state(ctx)
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        self.inner.max_parallelism(global).min(self.tasks)
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        self.inner
            .deterministic_split(global)
            .map(|n| n.min(self.tasks))
    }

    fn partitions(&self, global: &GlobalState) -> usize {
        self.inner.partitions(global)
    }

    fn single_partition(&self, global: &GlobalState) -> bool {
        self.inner.single_partition(global)
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        self.inner.local_state(ctx, global)
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        self.inner.get_data(local, global)
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        self.inner.morsels_claimed(local)
    }

    fn reports_positions(&self) -> bool {
        self.inner.reports_positions()
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        self.inner.position(local)
    }

    fn runtime_filters(&self) -> Vec<FilterId> {
        self.inner.runtime_filters()
    }

    fn unmark_spark_dpp(&self, id: FilterId) {
        self.inner.unmark_spark_dpp(id);
    }

    fn parked(&self, local: &LocalState, parked: bool) {
        self.inner.parked(local, parked);
    }

    fn set_turn(&self, local: &mut LocalState, turn: Arc<ScanTurn>, claims: ClaimReport) {
        self.inner.set_turn(local, turn, claims);
    }

    fn extra_metrics(&self) -> krishiv_exec::ExtraMetrics {
        self.inner.extra_metrics()
    }
}

/// `inner` with computed columns after its own.
struct KeyedScan {
    inner: Arc<dyn ScanPushdown>,
    keys: Vec<KeyColumn>,
    schema: SchemaRef,
}

impl KeyedScan {
    fn new(inner: Arc<dyn ScanPushdown>, keys: Vec<KeyColumn>) -> Self {
        let mut fields = inner.table_schema().fields().to_vec();
        fields.extend(keys.iter().map(|k| Arc::new(k.field())));
        Self {
            schema: Arc::new(Schema::new(fields)),
            inner,
            keys,
        }
    }
}

impl KeyColumn {
    fn field(&self) -> Field {
        Field::new(&self.name, self.transform.data_type().to_arrow(), true)
    }
}

impl ScanPushdown for KeyedScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Nothing filters a rewrite's read.
    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        let _ = filter;
        FilterPushdown::Unsupported
    }

    fn build(&self, mut pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        let wanted: Vec<ColumnPath> = pushdowns.projection.take().unwrap_or_else(|| {
            self.schema
                .fields()
                .iter()
                .map(|f| ColumnPath::new(f.name().clone()))
                .collect()
        });
        let key_of = |c: &ColumnPath| {
            self.keys
                .iter()
                .find(|k| matches!(c.0.as_slice(), [name] if *name == k.name))
        };
        let mut read: Vec<ColumnPath> = wanted
            .iter()
            .filter(|c| key_of(c).is_none())
            .cloned()
            .collect();
        for key in wanted.iter().filter_map(key_of) {
            for name in &key.sources {
                let source = ColumnPath::new(name.clone());
                if !read.contains(&source) {
                    // The whole column takes the place of any part of it the query reads.
                    read.retain(|c| c.0.first() != Some(name));
                    read.push(source);
                }
            }
        }
        pushdowns.projection = Some(read);
        let inner = self.inner.build(pushdowns)?;
        let built = inner.schema();
        let at = |name: &str| {
            built
                .index_of(name)
                .map_err(|_| internal(format!("a rewrite's read did not return {name}")))
        };
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for c in &wanted {
            let top = c.0.first().map(String::as_str).unwrap_or_default();
            if let Some(key) = key_of(c) {
                fields.push(Arc::new(key.field()));
                let sources = key
                    .sources
                    .iter()
                    .map(|s| at(s))
                    .collect::<Result<_, _>>()?;
                columns.push(Output::Key(sources, Arc::clone(&key.transform)));
            } else {
                let i = at(top)?;
                if !columns
                    .iter()
                    .any(|o| matches!(o, Output::Read(j) if *j == i))
                {
                    fields.push(Arc::clone(&built.fields()[i]));
                    columns.push(Output::Read(i));
                }
            }
        }
        Ok(Arc::new(Keyed {
            inner,
            columns,
            schema: Arc::new(Schema::new(fields)),
        }))
    }
}

/// An output column of [`Keyed`]: one read, or a transform of some read.
enum Output {
    Read(usize),
    Key(Vec<usize>, Arc<dyn RewriteTransform>),
}

/// A source whose batches get the computed columns.
struct Keyed {
    inner: Arc<dyn Source>,
    columns: Vec<Output>,
    schema: SchemaRef,
}

/// A driver's state: the read's, and the memory of the keys while they are computed.
struct KeyedLocal {
    inner: LocalState,
    memory: Reservation,
}

impl Keyed {
    /// `batch` with the computed columns. `memory` holds what the transforms allocate until the
    /// batch is done; from then on it is downstream's to count, as every batch of a scan is.
    async fn add(&self, batch: Batch, memory: &mut Reservation) -> krishiv_exec::Result<Batch> {
        if !batch.is_unweighted() {
            return Err(internal("a rewrite reads rows of weight 1".to_owned()));
        }
        let split = batch.split();
        let (data, _) = batch.into_parts();
        let sources_of = |sources: &[usize]| -> Vec<_> {
            sources
                .iter()
                .map(|i| Arc::clone(data.column(*i)))
                .collect()
        };
        let need = self.columns.iter().fold(0_usize, |n, c| match c {
            Output::Read(_) => n,
            Output::Key(sources, transform) => {
                n.saturating_add(transform.memory_bytes(&sources_of(sources)))
            }
        });
        memory.grow(need).await?;
        let columns = self
            .columns
            .iter()
            .map(|c| match c {
                Output::Read(i) => Ok(Arc::clone(data.column(*i))),
                Output::Key(sources, transform) => transform.apply(&sources_of(sources)),
            })
            .collect::<krishiv_exec::Result<Vec<_>>>()?;
        let data = RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map_err(|e| internal(format!("a rewrite's sort keys: {e}")))?;
        memory.shrink(usize::MAX);
        Ok(Batch::new(data).with_split(split))
    }
}

impl Source for Keyed {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        self.inner.global_state(ctx)
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        self.inner.max_parallelism(global)
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        self.inner.deterministic_split(global)
    }

    fn partitions(&self, global: &GlobalState) -> usize {
        self.inner.partitions(global)
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        let consumer =
            ConsumerHandle::register(Arc::clone(ctx.query().pool()), "rewrite-keys", None);
        Ok(Box::new(KeyedLocal {
            inner: self.inner.local_state(ctx, global)?,
            memory: consumer.reservation(),
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            let local = local
                .downcast_mut::<KeyedLocal>()
                .ok_or_else(|| internal("wrong local state for a rewrite's read".to_owned()))?;
            match self.inner.get_data(&mut local.inner, global).await? {
                Some(b) => Ok(Some(self.add(b, &mut local.memory).await?)),
                None => Ok(None),
            }
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local
            .downcast_ref::<KeyedLocal>()
            .map_or(0, |l| self.inner.morsels_claimed(&l.inner))
    }

    fn single_partition(&self, global: &GlobalState) -> bool {
        self.inner.single_partition(global)
    }

    fn runtime_filters(&self) -> Vec<FilterId> {
        self.inner.runtime_filters()
    }

    fn unmark_spark_dpp(&self, id: FilterId) {
        self.inner.unmark_spark_dpp(id);
    }

    fn parked(&self, local: &LocalState, parked: bool) {
        if let Some(l) = local.downcast_ref::<KeyedLocal>() {
            self.inner.parked(&l.inner, parked);
        }
    }

    fn set_turn(&self, local: &mut LocalState, turn: Arc<ScanTurn>, claims: ClaimReport) {
        if let Some(l) = local.downcast_mut::<KeyedLocal>() {
            self.inner.set_turn(&mut l.inner, turn, claims);
        }
    }

    // `reports_positions` and `position` keep their defaults: the rows go into the group's sort,
    // so no result waits for them in the order of the files.

    fn extra_metrics(&self) -> krishiv_exec::ExtraMetrics {
        self.inner.extra_metrics()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::{ArrayRef, Int64Array};
    use krishiv_exec::testing::CallRecorder;
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

    use super::*;

    const KEYS: usize = 48 << 20;

    /// A key that takes [`KEYS`] bytes and sees whether they fit beside it.
    #[derive(Debug)]
    struct Wide {
        pool: Arc<dyn MemoryPool>,
        applied: AtomicUsize,
    }

    impl RewriteTransform for Wide {
        fn data_type(&self) -> krishiv_types::DataType {
            krishiv_types::DataType::Long
        }

        fn memory_bytes(&self, _: &[ArrayRef]) -> usize {
            KEYS
        }

        fn apply(&self, columns: &[ArrayRef]) -> krishiv_exec::Result<ArrayRef> {
            assert!(!fits(&self.pool), "reserved while the keys are computed");
            self.applied.fetch_add(1, Ordering::Relaxed);
            Ok(Arc::clone(&columns[0]))
        }
    }

    /// Whether another consumer of `pool` gets [`KEYS`] bytes.
    fn fits(pool: &Arc<dyn MemoryPool>) -> bool {
        let consumer = ConsumerHandle::register(Arc::clone(pool), "sort", None);
        consumer.reservation().try_grow(KEYS).is_ok()
    }

    #[test]
    fn the_sources_of_a_group_pass_every_call_on() {
        let inner = CallRecorder::new();
        let capped = Capped {
            inner: Arc::clone(&inner) as Arc<dyn Source>,
            tasks: 1,
        };
        assert_eq!(inner.through(&capped).unwrap(), CallRecorder::ALL);
        let inner = CallRecorder::new();
        let keyed = Keyed {
            inner: Arc::clone(&inner) as Arc<dyn Source>,
            columns: vec![Output::Read(0)],
            schema: inner.schema(),
        };
        assert_eq!(inner.through(&keyed).unwrap(), CallRecorder::ALL);
    }

    /// The sort above reserves a batch before it asks for the next one: the memory the keys took
    /// has to be free by then.
    #[test]
    fn the_memory_of_the_keys_is_free_once_the_batch_is_returned() {
        let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
            limit: Some(64 << 20),
            resident_guard: false,
            ..MemoryConfig::default()
        });
        let ids = Arc::new(Schema::new(vec![Field::new(
            "id",
            arrow_schema::DataType::Int64,
            true,
        )]));
        let wide = Arc::new(Wide {
            pool: Arc::clone(&pool),
            applied: AtomicUsize::new(0),
        });
        let transform: Arc<dyn RewriteTransform> = Arc::clone(&wide) as _;
        let keyed = Keyed {
            inner: krishiv_exec::testing::Batches::new(Arc::clone(&ids), Vec::new()),
            columns: vec![Output::Key(vec![0], transform)],
            schema: Arc::clone(&ids),
        };
        let consumer = ConsumerHandle::register(Arc::clone(&pool), "rewrite-keys", None);
        let mut memory = consumer.reservation();
        for _ in 0..2 {
            let data =
                RecordBatch::try_new(Arc::clone(&ids), vec![Arc::new(Int64Array::from(vec![1]))])
                    .unwrap();
            let out = futures::executor::block_on(keyed.add(Batch::new(data), &mut memory));
            assert_eq!(out.unwrap().num_rows(), 1);
            assert_eq!(memory.size(), 0);
            assert!(fits(&pool), "free for the sort");
        }
        assert_eq!(wide.applied.load(Ordering::Relaxed), 2);
    }
}
