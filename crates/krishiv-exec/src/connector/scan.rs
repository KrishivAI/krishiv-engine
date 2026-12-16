// SPDX-License-Identifier: Apache-2.0
//! The scan of a connector's table: a [`TableProvider`] over an opened
//! `krishiv_connector_sdk::Table`, its scan factory and its source.
//!
//! The scan is planned once, when the planner builds the source (the SDK's `plan_scan` is async, the
//! planner's `build` is not, so it is driven on the planning thread with a host that cannot cancel).
//! Each partition of the plan is one claim: a driver takes the next unclaimed partition, reads its
//! stream to the end under the query's cancellation, then claims again. Filters are not pushed in this
//! step: every one stays above the scan.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::StreamExt;
use futures::future::BoxFuture;
use krishiv_connector_sdk::{
    BoxStream, ConnectorError, ContextHost, Lease, Options, Partition, PlanContext, ReadContext,
    ReadTask, ScanPlan, ScanRequest, Table,
};
use krishiv_io::ColumnPath;
use krishiv_types::batch::Batch;

use super::krishiv_error;
use crate::context::{QueryContext, TaskContext};
use crate::error::{Result, internal};
use crate::executor::{Executor, run_blocking};
use crate::operator::{GlobalState, LocalState, Source};
use crate::operators::{
    FilterPushdown, PushedFilter, ScanPushdown, ScanPushdowns, global_ref, local_mut,
};
use crate::planner::TableProvider;
use krishiv_optimizer::TableStats;

/// A connector's opened table as a table provider.
pub struct ConnectorTable {
    name: String,
    options: Options,
    table: Arc<dyn Table>,
}

impl std::fmt::Debug for ConnectorTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorTable")
            .field("connector", &self.name)
            .finish_non_exhaustive()
    }
}

impl ConnectorTable {
    /// `table`, opened by the connector `name` with `options` (kept to scrub error text).
    #[must_use]
    pub fn new(name: impl Into<String>, options: Options, table: Arc<dyn Table>) -> Self {
        Self {
            name: name.into(),
            options,
            table,
        }
    }
}

impl TableProvider for ConnectorTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(ConnectorScan {
            shared: Arc::new(Shared {
                name: self.name.clone(),
                options: self.options.clone(),
                table: Arc::clone(&self.table),
            }),
        }))
    }

    fn statistics(&self) -> Option<TableStats> {
        let stats = self.table.statistics()?;
        Some(TableStats {
            rows: stats.row_count?,
            ..TableStats::default()
        })
    }
}

struct Shared {
    name: String,
    options: Options,
    table: Arc<dyn Table>,
}

impl Shared {
    fn error(&self, e: &ConnectorError) -> krishiv_common::error::KrishivError {
        krishiv_error(&self.name, &self.options, e)
    }
}

/// The scan factory of a connector's table.
struct ConnectorScan {
    shared: Arc<Shared>,
}

impl ScanPushdown for ConnectorScan {
    fn table_schema(&self) -> SchemaRef {
        self.shared.table.schema()
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        let table_schema = self.shared.table.schema();
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&table_schema, paths)?,
            None => Arc::clone(&table_schema),
        };
        let request = ScanRequest::new(
            pushdowns
                .projection
                .as_ref()
                .map(|p| p.iter().map(|c| c.0.clone()).collect()),
            // A pushed filter would make the connector's limit wrong; none is pushed here, but a
            // limit with filters above must not reach the connector.
            pushdowns.limit.filter(|_| pushdowns.filters.is_empty()),
            Vec::new(),
        );
        let cx = PlanContext::new(Arc::new(PlanHost));
        let plan = futures::executor::block_on(self.shared.table.plan_scan(&request, cx))
            .map_err(|e| self.shared.error(&e))?;
        Ok(Arc::new(ConnectorSource {
            shared: Arc::clone(&self.shared),
            output,
            projection: pushdowns.projection,
            request,
            plan,
        }))
    }
}

/// What a connector may ask of the planner: nothing cancels, blocking work runs inline.
struct PlanHost;

impl ContextHost for PlanHost {
    fn cancelled(&self) -> krishiv_connector_sdk::BoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }
    fn run_blocking(
        &self,
        job: Box<dyn FnOnce() + Send>,
    ) -> krishiv_connector_sdk::BoxFuture<'static, std::result::Result<(), ConnectorError>> {
        job();
        Box::pin(async { Ok(()) })
    }
    fn add_metric(&self, _name: &str, _delta: u64) {}
    fn reserve(&self, _bytes: usize) -> std::result::Result<Lease, ConnectorError> {
        Ok(Lease::new(Box::new(())))
    }
}

/// What a connector may ask of a running task: cancellation of the query, the blocking pool and
/// memory charged to the driver's consumer.
struct ReadHost {
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    consumer: Arc<krishiv_memory::ConsumerHandle>,
    rows: Arc<AtomicU64>,
}

impl ContextHost for ReadHost {
    fn cancelled(&self) -> krishiv_connector_sdk::BoxFuture<'static, ()> {
        let query = Arc::clone(&self.query);
        Box::pin(async move { query.cancelled().await })
    }
    fn run_blocking(
        &self,
        job: Box<dyn FnOnce() + Send>,
    ) -> krishiv_connector_sdk::BoxFuture<'static, std::result::Result<(), ConnectorError>> {
        let executor = Arc::clone(&self.executor);
        Box::pin(async move {
            run_blocking(&*executor, move || {
                job();
                Ok(())
            })
            .await
            .map_err(|e| ConnectorError::io(e.to_string()))
        })
    }
    fn add_metric(&self, name: &str, delta: u64) {
        if name == "rows" {
            self.rows.fetch_add(delta, Ordering::Relaxed);
        }
    }
    fn reserve(&self, bytes: usize) -> std::result::Result<Lease, ConnectorError> {
        let mut reservation = self.consumer.reservation();
        reservation
            .try_grow(bytes)
            .map_err(|e| ConnectorError::io(e.to_string()))?;
        Ok(Lease::new(Box::new(Reserved(reservation))))
    }
}

/// A reservation held by a connector's lease, returned when the lease drops.
#[expect(dead_code, reason = "held for its drop, which returns the bytes")]
struct Reserved(krishiv_memory::Reservation);

struct ConnectorGlobal {
    next: AtomicUsize,
    returned: AtomicU64,
}

struct ConnectorLocal {
    stream: Option<BoxStream<'static, std::result::Result<RecordBatch, ConnectorError>>>,
    cx: ReadContext,
    partition: u32,
}

/// Reads a connector's partitions (see the module docs).
struct ConnectorSource {
    shared: Arc<Shared>,
    output: SchemaRef,
    projection: Option<Vec<ColumnPath>>,
    request: ScanRequest,
    plan: ScanPlan,
}

impl ConnectorSource {
    fn limit_reached(&self, g: &ConnectorGlobal) -> bool {
        self.request
            .limit
            .is_some_and(|l| g.returned.load(Ordering::Relaxed) >= l)
    }
}

impl Source for ConnectorSource {
    fn name(&self) -> &'static str {
        "ConnectorScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(ConnectorGlobal {
            next: AtomicUsize::new(0),
            returned: AtomicU64::new(0),
        }))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        self.plan.partitions.len().max(1)
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        let host = ReadHost {
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            consumer: Arc::clone(ctx.consumer().consumer()),
            rows: Arc::new(AtomicU64::new(0)),
        };
        Ok(Box::new(ConnectorLocal {
            stream: None,
            cx: ReadContext::new(Arc::new(host)),
            partition: ctx.partition(),
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let g = global_ref::<ConnectorGlobal>(global, "ConnectorScan")?;
            let l = local_mut::<ConnectorLocal>(local, "ConnectorScan")?;
            loop {
                if self.limit_reached(g) {
                    return Ok(None);
                }
                if l.stream.is_none() {
                    let i = g.next.fetch_add(1, Ordering::Relaxed);
                    let Some(partition) = self.plan.partitions.get(i) else {
                        return Ok(None);
                    };
                    l.stream = Some(self.open(partition, l.cx.clone()).await?);
                }
                let Some(stream) = l.stream.as_mut() else {
                    return Err(internal("connector stream missing".to_owned()));
                };
                match stream.next().await {
                    None => l.stream = None,
                    Some(Err(e)) => return Err(self.shared.error(&e)),
                    Some(Ok(batch)) => {
                        let batch = self.shape(batch)?;
                        g.returned
                            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                        return Ok(Some(Batch::new(batch).with_split(Some(l.partition))));
                    }
                }
            }
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        u64::from(
            local
                .downcast_ref::<ConnectorLocal>()
                .is_some_and(|l| l.stream.is_some()),
        )
    }
}

impl ConnectorSource {
    async fn open(
        &self,
        partition: &Partition,
        cx: ReadContext,
    ) -> Result<BoxStream<'static, std::result::Result<RecordBatch, ConnectorError>>> {
        let task = ReadTask::new(&self.request, &self.plan.shared, partition);
        self.shared
            .table
            .read(task, cx)
            .await
            .map_err(|e| self.shared.error(&e))
    }

    /// The batch as the planner asked for it: the connector may return more columns than the
    /// projection names, and a batch past the pushed limit is cut.
    fn shape(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let batch = match &self.projection {
            Some(paths) if batch.schema().fields() != self.output.fields() => {
                krishiv_io::project_batch(&batch, paths)?
            }
            _ => batch,
        };
        Ok(batch)
    }
}
