// SPDX-License-Identifier: Apache-2.0
//! The scan of a connector's table: a [`TableProvider`] over an opened
//! `krishiv_connector_sdk::Table`, its scan factory and its source.
//!
//! The scan is planned once per execution, by the first driver that asks for data: the SDK's
//! `plan_scan` is async user code, so it is awaited there, under the query's cancellation, and no
//! thread blocks on it.
//! Each partition of the plan is one claim: a driver takes the next unclaimed partition, reads its
//! stream to the end under the query's cancellation, then claims again. Filters go through the decide-once seam:
//! `decide` asks the connector once per plan and `Exact` conjuncts leave the filter above the scan.
//! Before each partition and after each batch the scan checks that the query may still use the secrets
//! the table was opened with ([`ConnectorTable::with_secrets`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use futures::StreamExt;
use futures::future::BoxFuture;
use krishiv_connector_sdk::{
    BoxStream, ConnectorError, ContextHost, Filter, FilterSupport, Lease, Options, Partition,
    PlanContext, ReadContext, ReadTask, ScanPlan, ScanRequest, Table,
};
use krishiv_io::{ColumnPath, IoContext};
use krishiv_types::batch::Batch;

use super::krishiv_error;
use super::pushdown::to_filter;
use super::secret_use::SecretUse;
use super::sink::ConnectorSink;
use crate::context::{QueryContext, TaskContext};
use crate::cores::uncapped;
use crate::error::{Result, internal};
use crate::executor::{Executor, run_blocking};
use crate::operator::Sink;
use crate::operator::{GlobalState, LocalState, Source};
use crate::operators::{
    BoundScan, FilterPushdown, OfferedConjunct, PushedFilter, ScanDecision, ScanPushdown,
    ScanPushdowns, global_ref, local_mut, named_projection,
};
use crate::physical::{
    ConnectorPartition, ConnectorSplits, PlannedConnectorScan, PushdownDecision,
};
use crate::planner::{TableCapabilities, TableProvider, WriteMode, WriteRequest};
use krishiv_common::error::UnsupportedFeatureTableOperation;
use krishiv_common::secret::OptionValue;
use krishiv_optimizer::TableStats;

/// A connector's opened table as a table provider.
pub struct ConnectorTable {
    name: String,
    options: Options,
    table: Arc<dyn Table>,
    secrets: Option<Arc<SecretUse>>,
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
            secrets: None,
        }
    }

    /// Checks, while a read or a write of this table runs, that the principal of `io` may still use
    /// each secret reference of `options`, the options as the plan holds them. Without it a table
    /// opened with a secret keeps working after the right to the secret was taken away.
    #[must_use]
    pub fn with_secrets(mut self, options: &BTreeMap<String, OptionValue>, io: &IoContext) -> Self {
        self.secrets = SecretUse::of(options, io).map(Arc::new);
        self
    }

    fn shared(&self) -> Arc<Shared> {
        Arc::new(Shared {
            name: self.name.clone(),
            options: self.options.clone(),
            table: Arc::clone(&self.table),
            secrets: self.secrets.clone(),
        })
    }
}

impl ConnectorTable {
    /// Passes when the table declared `mode`: the planner's rule over
    /// [`capabilities`](TableProvider::capabilities), then the SDK's own flag for the mode (an
    /// append needs `append`, a truncate `overwrite`). The planner's `batch_write` stands for either
    /// flag, so it alone would let an overwrite-only table take an append.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` naming `table`, before anything is written.
    pub fn check(&self, mode: &WriteMode, table: &str) -> Result<()> {
        self.capabilities().check(mode, table)?;
        let caps = self.table.capabilities();
        let declared = match mode {
            WriteMode::Append => caps.append,
            WriteMode::Truncate => caps.overwrite,
            _ => false,
        };
        if declared {
            Ok(())
        } else {
            Err(UnsupportedFeatureTableOperation {
                table_name: table.to_owned(),
                operation: mode.operation().to_owned(),
            }
            .into())
        }
    }
}

impl TableProvider for ConnectorTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(ConnectorScan {
            shared: self.shared(),
            decided: None,
            given: None,
        }))
    }

    fn capabilities(&self) -> TableCapabilities {
        let caps = self.table.capabilities();
        TableCapabilities {
            batch_write: caps.append || caps.overwrite,
            truncate: caps.overwrite,
            ..TableCapabilities::default()
        }
    }

    fn writer(&self, request: &WriteRequest) -> Result<Arc<dyn Sink>> {
        self.check(&request.mode, &request.table_name)?;
        Ok(Arc::new(ConnectorSink::new(self.shared(), request)?))
    }

    fn statistics(&self) -> Option<TableStats> {
        let stats = self.table.statistics()?;
        Some(TableStats {
            rows: stats.row_count?,
            ..TableStats::default()
        })
    }
}

pub(super) struct Shared {
    pub(super) name: String,
    pub(super) options: Options,
    pub(super) table: Arc<dyn Table>,
    secrets: Option<Arc<SecretUse>>,
}

impl Shared {
    pub(super) fn error(&self, e: &ConnectorError) -> krishiv_common::error::KrishivError {
        krishiv_error(&self.name, &self.options, e)
    }

    /// The error of a commit whose outcome the connector could not learn.
    pub(super) fn commit_state_unknown(
        &self,
        write_id: &str,
        e: &ConnectorError,
    ) -> krishiv_common::error::KrishivError {
        krishiv_common::error::KrishivWriteCommitStateUnknown {
            write_id: write_id.to_owned(),
            target: format!("the connector {}", self.name),
            reason: self.error(e).to_string(),
        }
        .into()
    }

    /// Passes while the query may still use the secrets the table was opened with.
    pub(super) async fn check_secrets(&self) -> Result<()> {
        match &self.secrets {
            Some(secrets) => secrets.check().await,
            None => Ok(()),
        }
    }
}

/// The scan factory of a connector's table.
struct ConnectorScan {
    shared: Arc<Shared>,
    /// The planner's decision, once it made one (a scan with a filter over it).
    decided: Option<Decided>,
    /// The partitions a distributed task reads, planned by the driver; `None` when this process
    /// plans the scan itself.
    given: Option<Arc<ConnectorSplits>>,
}

/// What `push_filters` answered: its state, and whether a row limit may reach the connector (every
/// conjunct over the scan was taken exactly, so no filter stays above it).
#[derive(Clone)]
struct Decided {
    pushed: Vec<bool>,
    state: Vec<u8>,
    limit_ok: bool,
}

impl ConnectorScan {
    /// What the connector is asked for under `pushdowns`.
    fn request(&self, pushdowns: &ScanPushdowns) -> ScanRequest {
        ScanRequest::new(
            pushdowns
                .projection
                .as_ref()
                .map(|p| p.iter().map(|c| c.0.clone()).collect()),
            // A filter left above the scan would make the connector's limit wrong.
            pushdowns.limit.filter(|_| match &self.decided {
                Some(d) => d.limit_ok,
                None => pushdowns.filters.is_empty(),
            }),
            self.decided
                .as_ref()
                .map(|d| d.state.clone())
                .unwrap_or_default(),
        )
    }

    /// The columns a scan of `projection` reads, in order (all of the table's for `None`).
    fn columns(&self, projection: Option<&[ColumnPath]>) -> Vec<String> {
        match projection {
            Some(paths) => paths.iter().map(|p| p.0.join(".")).collect(),
            None => self
                .shared
                .table
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect(),
        }
    }
}

impl ScanPushdown for ConnectorScan {
    fn table_schema(&self) -> SchemaRef {
        self.shared.table.schema()
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn decides_once(&self) -> bool {
        true
    }

    fn decide(
        &self,
        conjuncts: &[OfferedConjunct],
        _projection: &[ColumnPath],
    ) -> Result<ScanDecision> {
        let offered: Vec<(usize, Filter)> = conjuncts
            .iter()
            .enumerate()
            .filter_map(|(i, c)| Some((i, to_filter(c.exact.as_ref()?)?)))
            .collect();
        let mut pushed = vec![false; conjuncts.len()];
        let mut state = Vec::new();
        // A connector is asked only when something maps, and once per plan.
        if !offered.is_empty() {
            let filters: Vec<Filter> = offered.iter().map(|(_, f)| f.clone()).collect();
            let answer = self
                .shared
                .table
                .push_filters(&filters)
                .map_err(|e| self.shared.error(&e))?;
            if answer.support.len() != filters.len() {
                return Err(internal(format!(
                    "connector '{}' answered {} supports for {} filters",
                    self.shared.name,
                    answer.support.len(),
                    filters.len()
                )));
            }
            for ((i, _), s) in offered.iter().zip(&answer.support) {
                pushed[*i] = *s == FilterSupport::Exact;
            }
            state = answer.state;
        }
        let limit_ok = pushed.iter().all(|p| *p);
        let scan = Self {
            shared: Arc::clone(&self.shared),
            decided: Some(Decided {
                pushed: pushed.clone(),
                state,
                limit_ok,
            }),
            given: None,
        };
        Ok(ScanDecision {
            pushed,
            bound: Arc::new(BoundConnectorScan {
                scan: Arc::new(scan),
            }),
        })
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.shared.table.schema(), paths),
            None => Ok(self.shared.table.schema()),
        }
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        let table_schema = self.shared.table.schema();
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&table_schema, paths)?,
            None => Arc::clone(&table_schema),
        };
        if let Some(given) = &self.given {
            let columns = self.columns(pushdowns.projection.as_deref());
            given.check_columns(columns.iter().map(String::as_str))?;
        }
        let request = self.request(&pushdowns);
        Ok(Arc::new(ConnectorSource {
            shared: Arc::clone(&self.shared),
            output,
            projection: pushdowns.projection,
            request,
            given: self.given.clone(),
        }))
    }

    fn with_connector_splits(
        &self,
        splits: &Arc<ConnectorSplits>,
    ) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(Self {
            shared: Arc::clone(&self.shared),
            decided: splits.decision().map(|d| Decided {
                pushed: d.pushed.clone(),
                state: d.state.as_slice().to_vec(),
                limit_ok: d.limit_ok,
            }),
            given: Some(Arc::clone(splits)),
        }))
    }

    fn plan_splits<'a>(
        &'a self,
        host: PlanHost,
        projection: &'a [ColumnPath],
    ) -> BoxFuture<'a, Result<PlannedConnectorScan>> {
        Box::pin(async move {
            let pushdowns = ScanPushdowns {
                projection: named_projection(&self.shared.table.schema(), projection),
                ..ScanPushdowns::default()
            };
            let request = self.request(&pushdowns);
            let query = Arc::clone(&host.0.query);
            let cx = PlanContext::new(host.0 as Arc<dyn ContextHost>);
            // The query may have waited for long since the table was opened, and the planning may
            // outlast the right to its secrets: the partitions go to the tasks only while it holds.
            let planning = std::pin::pin!(async {
                self.shared.check_secrets().await?;
                let plan = self.shared.table.plan_scan(&request, cx).await;
                let plan = plan.map_err(|e| self.shared.error(&e))?;
                self.shared.check_secrets().await?;
                Ok::<ScanPlan, krishiv_common::error::KrishivError>(plan)
            });
            let cancelled = std::pin::pin!(query.cancelled());
            let plan = match futures::future::select(planning, cancelled).await {
                futures::future::Either::Left((plan, _)) => plan?,
                futures::future::Either::Right(((), _)) => return Err(query.cancellation()),
            };
            Ok(PlannedConnectorScan {
                decision: self.decided.as_ref().map(|d| PushdownDecision {
                    pushed: d.pushed.clone(),
                    state: d.state.clone().into(),
                    limit_ok: d.limit_ok,
                }),
                columns: self.columns(pushdowns.projection.as_deref()),
                shared: plan.shared.into(),
                partitions: plan
                    .partitions
                    .into_iter()
                    .map(|p| ConnectorPartition {
                        bytes: p.bytes.into(),
                        estimated_rows: p.estimated_rows,
                    })
                    .collect(),
                deterministic: plan.deterministic,
            })
        })
    }
}

/// A decided connector scan: it holds the connector's answer for the plan's life and reads nothing.
struct BoundConnectorScan {
    scan: Arc<ConnectorScan>,
}

impl BoundScan for BoundConnectorScan {
    fn table_schema(&self) -> SchemaRef {
        self.scan.shared.table.schema()
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        self.scan.output_schema(pushdowns)
    }

    fn explain(&self, _pushdowns: &ScanPushdowns) -> Option<String> {
        Some(format!("connector {}", self.scan.shared.name))
    }

    fn read(&self) -> BoxFuture<'static, Result<Arc<dyn ScanPushdown>>> {
        let scan = Arc::clone(&self.scan) as Arc<dyn ScanPushdown>;
        Box::pin(std::future::ready(Ok(scan)))
    }
}

/// What a connector may ask of a running task: cancellation of the query, the blocking pool and
/// memory charged to the driver's consumer.
///
/// On the driver, [`PlanHost`] is the same for a scan planned before its tasks start.
pub(super) struct ReadHost {
    pub(super) query: Arc<QueryContext>,
    pub(super) executor: Arc<dyn Executor>,
    pub(super) consumer: Arc<krishiv_memory::ConsumerHandle>,
    pub(super) rows: Arc<AtomicU64>,
}

/// What a connector may ask of the driver while it plans a scan for the query's tasks.
pub struct PlanHost(Arc<ReadHost>);

impl std::fmt::Debug for PlanHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanHost").finish_non_exhaustive()
    }
}

impl PlanHost {
    /// A host for one scan of `query`; blocking work runs on `executor`, memory is charged to the
    /// query's pool.
    #[must_use]
    pub fn new(query: &Arc<QueryContext>, executor: &Arc<dyn Executor>) -> Self {
        Self(Arc::new(ReadHost {
            query: Arc::clone(query),
            executor: Arc::clone(executor),
            consumer: krishiv_memory::ConsumerHandle::register(
                Arc::clone(query.pool()),
                "connector scan planning",
                None,
            ),
            rows: Arc::new(AtomicU64::new(0)),
        }))
    }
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
        // Not on the query's core budget: connector code may wait for the query's own tasks.
        let executor = Arc::clone(uncapped(&self.executor));
        // Counted until the job returns, as `TaskContext::run_blocking` does: the query does not end
        // (and release what the job holds) while connector code still runs.
        let guard = self.query.blocking_started();
        Box::pin(async move {
            run_blocking(&*executor, move || {
                let _guard = guard;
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

/// The split ids reserved for one connector scan (the runner caps a source's span at 2^24).
pub(super) const SPLIT_SPAN: usize = 1 << 20;

struct ConnectorGlobal {
    plan: tokio::sync::OnceCell<ScanPlan>,
    next: AtomicUsize,
    returned: AtomicU64,
}

struct ConnectorLocal {
    stream: Option<BoxStream<'static, std::result::Result<RecordBatch, ConnectorError>>>,
    cx: ReadContext,
    plan_cx: Arc<ReadHost>,
    /// The scan's first split id (`TaskContext::partition_base`).
    base: u32,
    /// The split of the connector partition being read: `base` plus its index, so the tag does not
    /// depend on which driver claimed it.
    split: u32,
}

/// Reads a connector's partitions (see the module docs).
struct ConnectorSource {
    shared: Arc<Shared>,
    output: SchemaRef,
    projection: Option<Vec<ColumnPath>>,
    request: ScanRequest,
    /// See [`ConnectorScan::given`].
    given: Option<Arc<ConnectorSplits>>,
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
            // A task's partitions are ready: the connector is not asked to plan again.
            plan: tokio::sync::OnceCell::new_with(self.given.as_deref().map(given_plan)),
            next: AtomicUsize::new(0),
            returned: AtomicU64::new(0),
        }))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        // The partitions are not known before the scan is planned, so this only bounds the drivers
        // (and the split ids reserved for them); a driver with no partition to claim ends.
        1024
    }

    fn partitions(&self, _global: &GlobalState) -> usize {
        // The split ids this scan may tag (`base + index`): a `UNION ALL` member after it starts
        // past them, so no two members share an id. A plan with more partitions is refused.
        SPLIT_SPAN
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        let host = Arc::new(ReadHost {
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            consumer: Arc::clone(ctx.consumer().consumer()),
            rows: Arc::new(AtomicU64::new(0)),
        });
        Ok(Box::new(ConnectorLocal {
            stream: None,
            cx: ReadContext::new(Arc::clone(&host) as Arc<dyn ContextHost>),
            plan_cx: host,
            base: ctx.partition_base(),
            split: ctx.partition(),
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
                    self.shared.check_secrets().await?;
                    let cx = PlanContext::new(Arc::clone(&l.plan_cx) as Arc<dyn ContextHost>);
                    let plan = g
                        .plan
                        .get_or_try_init(|| async {
                            self.shared
                                .table
                                .plan_scan(&self.request, cx)
                                .await
                                .map_err(|e| self.shared.error(&e))
                        })
                        .await?;
                    let i = g.next.fetch_add(1, Ordering::Relaxed);
                    let Some(partition) = plan.partitions.get(i) else {
                        return Ok(None);
                    };
                    // The partition's position in the whole scan, which numbers its rows: a task
                    // holding a part of the scan starts at that part's first partition.
                    let at =
                        i.saturating_add(self.given.as_deref().map_or(0, ConnectorSplits::first));
                    if at >= SPLIT_SPAN {
                        return Err(self.shared.error(&ConnectorError::io(format!(
                            "the scan has more than {SPLIT_SPAN} partitions, the most a plan's split ids number"
                        ))));
                    }
                    l.split = u32::try_from(at)
                        .ok()
                        .and_then(|at| l.base.checked_add(at))
                        .ok_or_else(|| {
                            internal(format!(
                                "connector partition {at} has no split id past base {}",
                                l.base
                            ))
                        })?;
                    // The planning may have taken long, by this driver or the one it waited for.
                    self.shared.check_secrets().await?;
                    l.stream = Some(self.open(plan, partition, l.cx.clone()).await?);
                }
                let Some(stream) = l.stream.as_mut() else {
                    return Err(internal("connector stream missing".to_owned()));
                };
                match stream.next().await {
                    None => l.stream = None,
                    Some(Err(e)) => return Err(self.shared.error(&e)),
                    Some(Ok(batch)) => {
                        // The batch may have been long in coming.
                        self.shared.check_secrets().await?;
                        let batch = self.shape(batch)?;
                        g.returned
                            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                        return Ok(Some(Batch::new(batch).with_split(Some(l.split))));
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
        plan: &ScanPlan,
        partition: &Partition,
        cx: ReadContext,
    ) -> Result<BoxStream<'static, std::result::Result<RecordBatch, ConnectorError>>> {
        let task = ReadTask::new(&self.request, &plan.shared, partition);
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
                krishiv_io::project_batch(&batch, paths).map_err(|e| {
                    // A batch without a planned column is the connector's fault, by name.
                    self.shared.error(&ConnectorError::io(format!(
                        "a batch does not match the table's declared schema: {e}"
                    )))
                })?
            }
            _ => batch,
        };
        self.check(&batch)?;
        Ok(batch)
    }

    /// A batch must be what the connector declared: the planned columns in order, each of the declared
    /// type, and no null in a column declared `NOT NULL`. A mismatch is the connector's fault and is
    /// refused here by name; it would otherwise reach a kernel as a wrong array type (a panic on a
    /// compute thread) or as nulls an optimization assumed away (wrong answers).
    fn check(&self, batch: &RecordBatch) -> Result<()> {
        let want = self.output.fields();
        let have = batch.schema();
        let refuse = |what: String| {
            Err(self.shared.error(&ConnectorError::io(format!(
                "a batch does not match the table's declared schema: {what}"
            ))))
        };
        if have.fields().len() != want.len() {
            return refuse(format!(
                "{} columns returned, {} declared",
                have.fields().len(),
                want.len()
            ));
        }
        for (i, (got, decl)) in have.fields().iter().zip(want.iter()).enumerate() {
            if got.name() != decl.name() || !same_type(got.data_type(), decl.data_type()) {
                return refuse(format!(
                    "column {i} is `{}` of type {}, declared `{}` of type {}",
                    got.name(),
                    got.data_type(),
                    decl.name(),
                    decl.data_type()
                ));
            }
            if !decl.is_nullable() && batch.column(i).null_count() > 0 {
                return refuse(format!(
                    "column `{}` is declared NOT NULL and holds {} null(s)",
                    decl.name(),
                    batch.column(i).null_count()
                ));
            }
        }
        Ok(())
    }
}

/// The driver's partitions as the connector's own plan.
fn given_plan(splits: &ConnectorSplits) -> ScanPlan {
    let partitions = splits
        .partitions()
        .iter()
        .map(|p| {
            let mut partition = Partition::new(p.bytes.as_slice().to_vec());
            partition.estimated_rows = p.estimated_rows;
            partition
        })
        .collect();
    ScanPlan::new(partitions, splits.deterministic())
        .with_shared(splits.shared().as_slice().to_vec())
}

/// Whether two Arrow types are the same type of column: nested field names and nullability are a
/// connector's choice (`item` or `element` in a list), the types underneath are not.
fn same_type(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::List(x), DataType::List(y))
        | (DataType::LargeList(x), DataType::LargeList(y)) => {
            same_type(x.data_type(), y.data_type())
        }
        (DataType::FixedSizeList(x, n), DataType::FixedSizeList(y, m)) => {
            n == m && same_type(x.data_type(), y.data_type())
        }
        (DataType::Struct(x), DataType::Struct(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|(p, q)| p.name() == q.name() && same_type(p.data_type(), q.data_type()))
        }
        _ => a == b,
    }
}
