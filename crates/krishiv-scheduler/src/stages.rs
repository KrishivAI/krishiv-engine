// SPDX-License-Identifier: Apache-2.0
//! [`StageRunner`]: a [`Scheduler`] that runs a plan as stages of tasks in
//! this process (design P2-T176 §2.5, unit 1). It fragments the plan
//! ([`fragment`]), runs the stages bottom-up, each to completion (blocking
//! exchanges), every task as its own instantiation of its stage's fragment
//! over a [`LocalShuffle`], and returns the root stage's rows.
//!
//! Each task gets a [`TaskSpec`] and nothing else: its partition, the
//! reduce partitions it reads of each exchange and from how many map tasks,
//! the reduce partitions its own exchange writes, and its scans' splits. So
//! a task that ran here runs the same anywhere its fragment's bytes and its
//! spec are shipped (the simulation, P2-T176 unit 2).
//!
//! Task counts: the root stage is one task, on the caller's query context
//! (its result is the query's). A map stage reading a hash or round-robin
//! exchange runs `partitions` tasks, one per reduce partition; a map stage
//! that only scans runs one task per split group when a [`StageSplits`]
//! deals its scans, else one; a stage that must run whole
//! ([`Stage::single`]), or that both scans and reads a hash exchange, runs
//! one task, which reads every reduce partition. An exchange writes as many
//! reduce partitions as the stage reading it runs tasks (one for a gather or
//! broadcast, design Q3); task `t` reads reduce partition `t`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures::StreamExt as _;
use futures::future::{BoxFuture, Either};
use futures::stream::BoxStream;
use futures::stream::FuturesUnordered;
use krishiv_common::error::{InternalError, KrishivError, OperationCanceled};
use krishiv_exec::connector::plan_connector_scans;
use krishiv_exec::exchange::reduce_partitions;
use krishiv_exec::physical::{
    ExchangeInput, MarksId, PhysicalPlan, ScanId, ScanSplits, TaskSecrets, TaskSpec, ValueId,
    WorkerContext, instantiate_task, plan_schemas,
};
use krishiv_exec::physical::{Partitioning, PhysNode};
use krishiv_exec::values::{BuildMarks, LocalValues, Value, ValueService};
use krishiv_exec::{
    BroadcastTables, Executor, Metric, QueryContext, QueryId, QueryMetrics, QueryRunner, Scheduler,
};
use krishiv_io::{FilterId, FilterSnapshot, KeyFilter};
use krishiv_shuffle::LocalShuffle;
use krishiv_types::bad_record::BadRecords;
use krishiv_types::batch::Batch;

use crate::connectors::ConnectorDealer;
use crate::fragment::{Stage, fragment};
use crate::split::{plan_data_schemas, published_marks, split_nested_loops};

/// The map tasks of each running query, by query (the query itself first).
type Running = Mutex<HashMap<QueryId, Vec<Weak<QueryContext>>>>;

type Result<T> = std::result::Result<T, KrishivError>;

/// Deals a stage's scans to its tasks: the coordinator's split assignment
/// (P2-T178), over the tables the query opened.
///
/// Only the scans of the fragment's streaming pipeline may be dealt: the
/// probe side of each join, never a build side, a subquery's plan, a shared
/// plan's body or a late fetch, which every task reads whole (no entry). A
/// dealt build side would join each task's probe rows with part of the
/// build and lose rows.
pub trait StageSplits: Send + Sync + fmt::Debug {
    /// The splits of each task of a stage running `fragment`, at most
    /// `tasks` of them; `None` to read every scan whole in one task.
    ///
    /// # Errors
    /// A scan whose splits cannot be planned.
    fn splits(
        &self,
        fragment: &PhysicalPlan,
        tasks: u32,
    ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>>;

    /// What every task of a stage running `fragment` reads of the scans it
    /// is not dealt: the whole of each, named split by split. A scan not
    /// named here plans its own splits in the task, so this names those
    /// that must not (a connector is asked for its partitions once a
    /// query). None by default.
    fn whole(&self, fragment: &PhysicalPlan) -> BTreeMap<ScanId, ScanSplits> {
        let _ = fragment;
        BTreeMap::new()
    }
}

/// The in-process stage scheduler (see the module docs). The worker it is
/// given must not set a value service of its own
/// ([`WorkerContext::with_values`]): every task's instantiation needs fresh
/// values, as one worker's does.
pub struct StageRunner {
    executor: Arc<dyn Executor>,
    /// Runs map tasks, each on a query context of its own.
    tasks: Arc<QueryRunner>,
    /// Runs root stages, on the caller's query context.
    roots: Arc<QueryRunner>,
    partitions: u32,
    splits: Option<Arc<dyn StageSplits>>,
    /// The most the shared broadcast tables of one query may hold.
    broadcast_limit: Option<usize>,
    next_task: Arc<AtomicU64>,
    /// Broadcast builds shared by the map tasks of a query, summed.
    shared_builds: Arc<AtomicU64>,
    /// Shared broadcast builds that did not fit, so each task built its
    /// own table (owner decision 2026-11-06), summed.
    broadcast_fallbacks: Arc<AtomicU64>,
    broadcast_skips: Arc<AtomicU64>,
    /// Filter values carried from one stage to a later one, summed.
    cross_stage: Arc<AtomicU64>,
    /// Bytes the map tasks wrote to spill files, summed.
    task_spill_bytes: Arc<AtomicU64>,
    /// The map tasks' operator counters (`ExtraMetrics` counts), summed by
    /// name.
    task_counters: Arc<Mutex<BTreeMap<String, u64>>>,
    /// The map tasks running for each query, cancelled with it.
    running: Arc<Running>,
}

impl fmt::Debug for StageRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StageRunner")
            .field("partitions", &self.partitions)
            .field("splits", &self.splits)
            .finish_non_exhaustive()
    }
}

/// What the runner decided for one stage.
#[derive(Debug, Clone)]
struct Plan {
    tasks: u32,
    /// The reduce partitions its output exchange writes.
    writes: u32,
    /// Each task's scan splits (empty: read whole).
    splits: Vec<BTreeMap<ScanId, ScanSplits>>,
    /// What every task reads of the scans `splits` does not name for it
    /// ([`StageSplits::whole`]).
    whole: BTreeMap<ScanId, ScanSplits>,
}

impl StageRunner {
    /// A runner on `executor`, with `partitions` reduce partitions per hash
    /// exchange (design §2.5: `2^k`, at least the worker slots).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no partitions.
    pub fn new(executor: Arc<dyn Executor>, partitions: u32) -> Result<Self> {
        if partitions == 0 {
            return Err(internal("a stage runner without partitions".to_owned()));
        }
        Ok(Self {
            tasks: Arc::new(QueryRunner::new(Arc::clone(&executor))),
            roots: Arc::new(QueryRunner::new(Arc::clone(&executor))),
            executor,
            partitions,
            splits: None,
            broadcast_limit: None,
            next_task: Arc::default(),
            shared_builds: Arc::default(),
            broadcast_fallbacks: Arc::default(),
            broadcast_skips: Arc::default(),
            cross_stage: Arc::default(),
            task_spill_bytes: Arc::default(),
            task_counters: Arc::default(),
            running: Arc::default(),
        })
    }

    /// The same runner dealing scans to tasks through `splits`.
    #[must_use]
    pub fn with_splits(mut self, splits: Arc<dyn StageSplits>) -> Self {
        self.splits = Some(splits);
        self
    }

    /// The same runner capping what the shared broadcast tables of one
    /// query may hold at `bytes`: a build past it falls back to one build
    /// per task, each spilling as needed (owner decision 2026-11-06).
    /// Without it, the query's `krishiv.exec.join.sharedBroadcastBytes`
    /// caps them.
    #[must_use]
    pub fn with_broadcast_limit(mut self, bytes: usize) -> Self {
        self.broadcast_limit = Some(bytes);
        self
    }
}

/// The task specs of each stage of `stages` (by stage id), every task at
/// attempt 0 of stage attempt 0: the in-process runner's task plan (see the
/// module docs), which a coordinator of several workers ships as is. Hash
/// exchanges get `partitions` reduce partitions; `splits` deals the scans of
/// leaf stages.
///
/// # Errors
/// `INTERNAL_ERROR` for no partitions or an exchange no stage reads;
/// `splits`' errors.
pub fn stage_tasks(
    stages: &[Stage],
    partitions: u32,
    splits: Option<&dyn StageSplits>,
) -> Result<Vec<Vec<TaskSpec>>> {
    if partitions == 0 {
        return Err(internal("a task plan without partitions".to_owned()));
    }
    let plans = plans(stages, partitions, splits)?;
    stages
        .iter()
        .map(|stage| {
            let tasks = plans.get(stage.id).map_or(1, |p| p.tasks);
            (0..tasks).map(|t| spec(stage, &plans, t)).collect()
        })
        .collect()
}

/// The task count, written partitions and splits of each stage.
fn plans(stages: &[Stage], partitions: u32, splits: Option<&dyn StageSplits>) -> Result<Vec<Plan>> {
    let mut plans: Vec<Option<Plan>> = vec![None; stages.len()];
    // Readers come after what they read: decide from the root down.
    for stage in stages.iter().rev() {
        // A subquery's input is read whole by every task: it does not
        // partition the stage.
        let reads_hash = stage.inputs.iter().any(|i| {
            !i.subquery
                && matches!(
                    i.partitioning,
                    Partitioning::Hash { .. } | Partitioning::RoundRobin
                )
        });
        let whole = splits.map_or_else(BTreeMap::new, |s| s.whole(&stage.plan));
        let (tasks, splits) =
            if stage.output.is_none() || stage.single || (reads_hash && stage.scans) {
                (1, Vec::new())
            } else if reads_hash {
                (partitions, Vec::new())
            } else if stage.scans
                && let Some(splits) = splits
                && let Some(dealt) = splits.splits(&stage.plan, partitions)?
                && !dealt.is_empty()
            {
                if let Some(scan) = dealt
                    .iter()
                    .flat_map(BTreeMap::keys)
                    .find(|id| !stage.dealable.contains(id))
                {
                    return Err(internal(format!(
                        "stage {}: splits dealt for scan {}, which every task reads whole",
                        stage.id, scan.0
                    )));
                }
                // A task without an entry would read the scan whole, so its rows
                // would come back more than once.
                if let Some((task, scan)) = dealt.iter().enumerate().find_map(|(t, scans)| {
                    let missing = stage.dealable.iter().find(|id| !scans.contains_key(id))?;
                    Some((t, missing))
                }) {
                    return Err(internal(format!(
                        "stage {}: no splits dealt to task {task} for scan {}",
                        stage.id, scan.0
                    )));
                }
                let tasks = u32::try_from(dealt.len())
                    .map_err(|_| internal(format!("{} tasks", dealt.len())))?;
                (tasks, dealt)
            } else {
                (1, Vec::new())
            };
        let writes = match &stage.output {
            None => 0,
            Some((exchange, partitioning)) => {
                let reader = stages
                    .iter()
                    .find(|s| s.inputs.iter().any(|i| i.exchange == *exchange))
                    .and_then(|s| plans.get(s.id).cloned().flatten())
                    .ok_or_else(|| {
                        internal(format!("exchange {} has no reading stage", exchange.0))
                    })?;
                reduce_partitions(partitioning, reader.tasks)
            }
        };
        if let Some(slot) = plans.get_mut(stage.id) {
            *slot = Some(Plan {
                tasks,
                writes,
                splits,
                whole,
            });
        }
    }
    plans
        .into_iter()
        .map(|p| p.ok_or_else(|| internal("a stage without a plan".to_owned())))
        .collect()
}

/// Task `partition`'s spec of `stage`.
fn spec(stage: &Stage, plans: &[Plan], partition: u32) -> Result<TaskSpec> {
    let plan = plans
        .get(stage.id)
        .ok_or_else(|| internal("a stage without a plan".to_owned()))?;
    let mut exchanges = BTreeMap::new();
    for input in &stage.inputs {
        let writer = plans
            .get(input.stage)
            .ok_or_else(|| internal("an input stage without a plan".to_owned()))?;
        let reduce = if writer.writes > 1 && plan.tasks > 1 && !input.subquery {
            vec![partition]
        } else {
            (0..writer.writes).collect()
        };
        exchanges.insert(
            input.exchange,
            ExchangeInput {
                stage_attempt: 0,
                maps: writer.tasks,
                reduce,
            },
        );
    }
    let mut scans = plan.whole.clone();
    scans.extend(
        plan.splits
            .get(partition as usize)
            .cloned()
            .unwrap_or_default(),
    );
    Ok(TaskSpec {
        stage: u32::try_from(stage.id).map_err(|_| internal(format!("stage {}", stage.id)))?,
        stage_attempt: 0,
        partition,
        partitions: plan.tasks,
        attempt: 0,
        scans,
        exchanges,
        output: stage.output.as_ref().map(|_| plan.writes),
        filters: BTreeMap::new(),
        marks: BTreeMap::new(),
        // The fragment is handed over as it is, its options' values in it.
        secrets: TaskSecrets::default(),
    })
}

impl StageRunner {
    /// `plan` instantiated as `task` on the blocking pool (instantiation
    /// starts a deep-stack thread).
    async fn instantiate(
        executor: &Arc<dyn Executor>,
        plan: PhysicalPlan,
        worker: WorkerContext,
        task: TaskSpec,
    ) -> Result<Arc<dyn krishiv_exec::ExecNode>> {
        let built = Arc::new(Mutex::new(None));
        let out = Arc::clone(&built);
        executor
            .spawn_blocking(Box::new(move || {
                *out.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(instantiate_task(&plan, &worker, &task));
            }))
            .await?;
        built
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| internal("an instantiation without a result".to_owned()))?
    }

    /// Runs one map task to its end on a query context of its own, a child
    /// of `query`'s pool.
    async fn map_task(
        &self,
        stage: &Stage,
        worker: WorkerContext,
        spec: TaskSpec,
        query: &Arc<QueryContext>,
    ) -> Result<Partials> {
        // The task's own values: its exchange's filter partials stay here
        // for the runner to read once the task ended.
        let values = Arc::new(LocalValues::new());
        let worker = worker.with_values(Arc::clone(&values) as Arc<dyn ValueService>);
        query.check_cancelled()?;
        let name = format!("stage-{}-task-{}", spec.stage, spec.partition);
        let id = QueryId(self.next_task.fetch_add(1, Ordering::Relaxed));
        let task = QueryContext::new(
            id,
            query.class(),
            query.config().clone(),
            query.pool().child(&name, None),
        );
        // The task's scans charge the query's read budget (`krishiv.query.maxScanBytes`).
        if let Some(budget) = query.read_budget() {
            task.set_read_budget(Arc::clone(budget));
        }
        task.set_task(&spec);
        // And its drivers run on the query's cores (`krishiv.query.maxCores`), not on their own.
        if let Some(budget) = query.core_budget() {
            task.set_core_budget(Arc::clone(budget));
        }
        // The task keeps its own bad records: the query gets those of the attempt that succeeds.
        if let Some(kept) = query.bad_records() {
            task.set_bad_records(Arc::new(if kept.keeps() {
                BadRecords::default()
            } else {
                BadRecords::counting_only()
            }));
        }
        // Registered before anything runs: a cancel from here on reaches it.
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(query.id())
            .or_default()
            .push(Arc::downgrade(&task));
        let node = Self::instantiate(&self.executor, stage.plan.clone(), worker, spec).await?;
        query.check_cancelled()?;
        let mut stream = self.tasks.execute(node, Arc::clone(&task)).await?;
        let outcome = {
            let drained = std::pin::pin!(async {
                while let Some(batch) = stream.next().await {
                    if batch?.num_rows() > 0 {
                        return Err(internal(format!("map task {name} returned rows")));
                    }
                }
                Ok(())
            });
            // The task ends with the query: a cancel or a sibling's failure.
            let cancelled = std::pin::pin!(query.cancelled());
            match futures::future::select(drained, cancelled).await {
                Either::Left((outcome, _)) => outcome,
                Either::Right(((), _)) => Err(query.error().unwrap_or_else(canceled)),
            }
        };
        if outcome.is_err() {
            task.cancel();
        }
        drop(stream);
        // Its drivers have ended and its memory is back before it returns.
        task.finished().await;
        self.record(&task.metrics());
        outcome?;
        task.error().map_or(Ok(()), Err)?;
        // Its `CollectMetrics` partials belong to the query, which outlives the task.
        task.forward_observed_to(query)?;
        task.forward_bad_records_to(query)?;
        Ok(produced(&stage.plan, values.as_ref()))
    }

    async fn run(
        &self,
        plan: PhysicalPlan,
        worker: WorkerContext,
        query: Arc<QueryContext>,
    ) -> Result<BoxStream<'static, Result<Batch>>> {
        // One scope for the query: its shuffle and every task spill there. A spill directory
        // that cannot be made (RS-29) leaves the shuffle in memory, charged to the query's
        // pool, and the query running; an
        // operator that then needs to spill fails with its memory error.
        let (worker, shuffle) = match worker.spill_scope_if_available() {
            Some(scope) => (
                worker.with_spill(scope.clone()),
                LocalShuffle::on_disk(scope),
            ),
            None => (
                worker,
                LocalShuffle::in_memory_charged(Arc::clone(query.pool())),
            ),
        };
        // The plan's own schemas; a plan written without them is
        // instantiated, unrun, to learn them.
        let schemas = if let Some(s) = plan_data_schemas(&plan) {
            s
        } else {
            let (plan, worker) = (plan.clone(), worker.clone());
            let out = Arc::new(Mutex::new(None));
            let slot = Arc::clone(&out);
            self.executor
                .spawn_blocking(Box::new(move || {
                    *slot.lock().unwrap_or_else(PoisonError::into_inner) =
                        Some(plan_schemas(&plan, &worker));
                }))
                .await?;
            let schemas = out
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .ok_or_else(|| internal("exchange schemas without a result".to_owned()))?;
            schemas?
        };
        let mut schemas = schemas;
        // One task per stage: nothing to split.
        let plan = if self.partitions > 1 {
            split_nested_loops(&plan, &mut schemas)?
        } else {
            plan
        };
        let stages = fragment(&plan, &schemas.exchanges)?;
        // The connectors are asked here, once a scan; no task asks again.
        let planned =
            plan_connector_scans(&plan, worker.tables().as_ref(), &query, &self.executor).await?;
        let connectors =
            (!planned.is_empty()).then(|| ConnectorDealer::new(planned, self.splits.clone()));
        let splits = connectors
            .as_ref()
            .map(|c| c as &dyn StageSplits)
            .or(self.splits.as_deref());
        let tasks = stage_tasks(&stages, self.partitions, splits)?;
        // One worker: the query's broadcast builds are shared by all its
        // tasks, reserving from its pool (design P2-T177 unit 3), up to the
        // runner's cap or else the query's
        // (`krishiv.exec.join.sharedBroadcastBytes`).
        let limit = self
            .broadcast_limit
            .or(query.config().shared_broadcast_bytes);
        let broadcasts = Arc::new(BroadcastTables::new(
            Arc::clone(&self.executor),
            query.pool().child("broadcasts", limit),
        ));
        let worker = worker
            .with_exchange(Arc::new(shuffle))
            .with_broadcasts(Arc::clone(&broadcasts));
        let (root, maps) = stages
            .split_last()
            .ok_or_else(|| internal("a plan without stages".to_owned()))?;
        let specs = |stage: &Stage| {
            tasks
                .get(stage.id)
                .cloned()
                .ok_or_else(|| internal("a stage without tasks".to_owned()))
        };
        // The filters and bitmaps earlier stages computed.
        let mut values = StageValues::default();
        for stage in maps {
            let mut runs = specs(stage)?
                .into_iter()
                .map(|mut spec| {
                    values.give(&stage.plan, &mut spec);
                    let worker = worker.clone();
                    let query = &query;
                    async move { self.map_task(stage, worker, spec, query).await }
                })
                .collect::<FuturesUnordered<_>>();
            // The first failure fails the query, which ends the other tasks;
            // each returns only once its memory is released.
            let mut failed = None;
            let mut partials = Vec::new();
            while let Some(outcome) = runs.next().await {
                match outcome {
                    Ok(p) => partials.push(p),
                    Err(e) if failed.is_none() => {
                        query.fail(e.clone());
                        failed = Some(e);
                    }
                    Err(_) => {}
                }
            }
            if let Some(e) = failed {
                return Err(e);
            }
            let merged = merge_partials(&stage.plan, &partials)?;
            self.cross_stage.fetch_add(
                u64::try_from(merged.filters.len()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            values.extend(merged);
            query.check_cancelled()?;
        }
        let built = u64::try_from(broadcasts.builds()).unwrap_or(u64::MAX);
        self.shared_builds.fetch_add(built, Ordering::Relaxed);
        let fell_back = u64::try_from(broadcasts.fallbacks()).unwrap_or(u64::MAX);
        self.broadcast_fallbacks
            .fetch_add(fell_back, Ordering::Relaxed);
        self.broadcast_skips
            .fetch_add(broadcasts.skipped(), Ordering::Relaxed);
        drop(broadcasts);
        let mut spec = specs(root)?
            .into_iter()
            .next()
            .ok_or_else(|| internal("a root stage without a task".to_owned()))?;
        values.give(&root.plan, &mut spec);
        let node = Self::instantiate(&self.executor, root.plan.clone(), worker, spec).await?;
        query.check_cancelled()?;
        self.roots.execute(node, query).await
    }
}

impl StageRunner {
    /// The number of queries whose submission is running: what a cancel
    /// can still reach through the runner.
    #[must_use]
    pub fn running_queries(&self) -> usize {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// The broadcast builds the map stages of this runner's queries shared
    /// among their tasks (design P2-T177 unit 3), summed over the queries.
    #[must_use]
    pub fn shared_builds(&self) -> u64 {
        self.shared_builds.load(Ordering::Relaxed)
    }

    /// The shared broadcast builds that did not fit in memory, so each
    /// task of the job built its own table instead (owner decision
    /// 2026-11-06), summed over the queries.
    #[must_use]
    pub fn broadcast_fallbacks(&self) -> u64 {
        self.broadcast_fallbacks.load(Ordering::Relaxed)
    }

    /// The tasks that built their own broadcast table without attempting
    /// the shared one, because its committed bytes alone are past the
    /// broadcast pool's limit (design `P2-row30c-m5-shared-skip`), summed
    /// over the queries.
    #[must_use]
    pub fn broadcast_skips(&self) -> u64 {
        self.broadcast_skips.load(Ordering::Relaxed)
    }

    /// The runtime filter values an exchange collected in one stage and
    /// later stages' scans read (design P2-T177, cross-stage filters),
    /// summed over the queries.
    #[must_use]
    pub fn cross_stage_filters(&self) -> u64 {
        self.cross_stage.load(Ordering::Relaxed)
    }

    /// The map tasks this runner has started, over all queries (the root
    /// task is not counted).
    #[must_use]
    pub fn tasks_run(&self) -> u64 {
        self.next_task.load(Ordering::Relaxed)
    }

    /// The bytes this runner's map tasks wrote to spill files, summed over
    /// the queries (a task's operators report them in its own metrics,
    /// which end with the task).
    #[must_use]
    pub fn task_spill_bytes(&self) -> u64 {
        self.task_spill_bytes.load(Ordering::Relaxed)
    }

    /// The operator counter `name` of this runner's map tasks (e.g. a
    /// shared broadcast join's `broadcast_shared` or `broadcast_fallback`),
    /// summed over their operators and the queries. Map tasks only: a join
    /// in the root stage reports in the query's own metrics instead.
    #[must_use]
    pub fn task_counter(&self, name: &str) -> u64 {
        self.task_counters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .copied()
            .unwrap_or(0)
    }

    /// Adds a finished map task's spill bytes and counters.
    fn record(&self, metrics: &QueryMetrics) {
        let mut spilled = 0;
        let mut counters = self
            .task_counters
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for op in metrics.operators.values() {
            spilled += op.metrics.spill_write_bytes;
            for (name, value) in &op.extra {
                if let Metric::Count(n) = value {
                    *counters.entry(name.to_string()).or_default() += n;
                }
            }
        }
        drop(counters);
        self.task_spill_bytes.fetch_add(spilled, Ordering::Relaxed);
    }
}

/// A query's entry in [`StageRunner::running`], removed when dropped: when
/// its submission ends, or is dropped unfinished (a timeout, a client gone).
struct Registered {
    running: Arc<Running>,
    id: QueryId,
}

impl Registered {
    fn new(running: &Arc<Running>, query: &Arc<QueryContext>) -> Self {
        let id = query.id();
        running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, vec![Arc::downgrade(query)]);
        Self {
            running: Arc::clone(running),
            id,
        }
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

impl Scheduler for StageRunner {
    fn submit(
        &self,
        plan: PhysicalPlan,
        worker: WorkerContext,
        query: Arc<QueryContext>,
    ) -> BoxFuture<'static, Result<BoxStream<'static, Result<Batch>>>> {
        let runner = Self {
            executor: Arc::clone(&self.executor),
            tasks: Arc::clone(&self.tasks),
            roots: Arc::clone(&self.roots),
            partitions: self.partitions,
            splits: self.splits.clone(),
            broadcast_limit: self.broadcast_limit,
            next_task: Arc::clone(&self.next_task),
            shared_builds: Arc::clone(&self.shared_builds),
            broadcast_fallbacks: Arc::clone(&self.broadcast_fallbacks),
            broadcast_skips: Arc::clone(&self.broadcast_skips),
            task_spill_bytes: Arc::clone(&self.task_spill_bytes),
            task_counters: Arc::clone(&self.task_counters),
            cross_stage: Arc::clone(&self.cross_stage),
            running: Arc::clone(&self.running),
        };
        // The query itself first: a cancel before or between its stages
        // ends it too.
        let registered = Registered::new(&self.running, &query);
        Box::pin(async move {
            let out = runner.run(plan, worker, query).await;
            drop(registered);
            out
        })
    }

    fn cancel(&self, query: QueryId) {
        let tasks = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&query)
            .cloned()
            .unwrap_or_default();
        for t in tasks.iter().filter_map(Weak::upgrade) {
            t.cancel();
        }
        self.roots.cancel(query);
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn canceled() -> KrishivError {
    OperationCanceled {}.into()
}

/// What one map task computed for later stages: its partials of the
/// filters its exchange collects (design P2-T177, cross-stage filters) and
/// the bitmaps of its split nested-loop joins (design P2-T052b,
/// 2026-11-06).
#[derive(Debug, Clone, Default)]
pub struct Partials {
    /// By filter.
    pub filters: BTreeMap<FilterId, FilterSnapshot>,
    /// By bitmap.
    pub marks: BTreeMap<MarksId, BuildMarks>,
}

/// What one task published into its `values` of the filters the root
/// exchange of `fragment` collects (a filter not published counts as lost)
/// and of the bitmaps its split joins publish (one not published is
/// missing, which fails the merge).
#[must_use]
pub fn produced(fragment: &PhysicalPlan, values: &dyn ValueService) -> Partials {
    let filters = match fragment.root() {
        PhysNode::Exchange(e) => e
            .filters
            .iter()
            .filter_map(|f| {
                let cell = values.filter(f.id).ok()?;
                Some((f.id, cell.published().snapshot.clone()))
            })
            .collect(),
        _ => BTreeMap::new(),
    };
    let marks = published_marks(fragment)
        .into_iter()
        .filter_map(|id| {
            let (_, value) = values.subscribe(ValueId::Marks(id)).ok()?.current()?;
            match &*value {
                Value::Marks(m) => Some((id, m.clone())),
                _ => None,
            }
        })
        .collect();
    Partials { filters, marks }
}

/// The values a stage's tasks computed for later stages, merged from
/// every task's [`Partials`], as the bytes a [`TaskSpec`] carries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StageValues {
    /// Runtime filters, as `KeyFilter` v1 bytes ([`TaskSpec::filters`]).
    pub filters: BTreeMap<FilterId, Vec<u8>>,
    /// Bitmaps, as [`BuildMarks`] bytes ([`TaskSpec::marks`]).
    pub marks: BTreeMap<MarksId, Vec<u8>>,
}

impl StageValues {
    /// Adds a later stage's values.
    pub fn extend(&mut self, other: Self) {
        self.filters.extend(other.filters);
        self.marks.extend(other.marks);
    }

    /// Gives a task of a later stage running `fragment` these values: the
    /// filters, and the bitmaps its [`PhysNode::UnmatchedBuild`] nodes read.
    pub fn give(&self, fragment: &PhysicalPlan, spec: &mut TaskSpec) {
        spec.filters.clone_from(&self.filters);
        spec.marks.clear();
        let mut stack: Vec<&PhysNode> = fragment.roots().collect();
        while let Some(node) = stack.pop() {
            if let PhysNode::UnmatchedBuild(u) = node
                && let Some(bytes) = self.marks.get(&u.marks)
            {
                spec.marks.insert(u.marks, bytes.clone());
            }
            stack.extend(node.children());
        }
    }
}

/// The values `fragment`'s stage computed, from the partials of every task
/// of the stage (`partials`, one per task).
///
/// The filters its root exchange collects, as `KeyFilter` v1 bytes: the
/// merge of every task's partial within the filter's options. A filter
/// some task lost (disabled, or not published) has no value: its scans
/// apply nothing.
///
/// The bitmaps its split nested-loop joins publish, as [`BuildMarks`]
/// bytes: the OR of every task's.
///
/// # Errors
/// `INTERNAL_ERROR` when some task did not publish a bitmap, or bitmaps
/// number different builds: the build rows depend on every task's.
pub fn merge_partials(fragment: &PhysicalPlan, partials: &[Partials]) -> Result<StageValues> {
    let mut out = StageValues::default();
    for id in published_marks(fragment) {
        let mut merged: Option<BuildMarks> = None;
        for p in partials {
            let m = p.marks.get(&id).ok_or_else(|| {
                internal(format!(
                    "a task of a split nested-loop join did not publish marks #{}",
                    id.0
                ))
            })?;
            merged = Some(match merged {
                None => m.clone(),
                Some(acc) => acc.or(m)?,
            });
        }
        let merged = merged.ok_or_else(|| {
            internal(format!(
                "marks #{} of a split nested-loop join without tasks",
                id.0
            ))
        })?;
        out.marks.insert(id, merged.encode());
    }
    let PhysNode::Exchange(e) = fragment.root() else {
        return Ok(out);
    };
    for f in &e.filters {
        let mut merged: Option<KeyFilter> = None;
        let mut complete = !partials.is_empty();
        for p in partials {
            let Some(FilterSnapshot::Final(keys)) = p.filters.get(&f.id) else {
                complete = false;
                break;
            };
            let next = match merged.take() {
                None => Ok(KeyFilter::clone(keys)),
                Some(m) => m.merge_into(keys, &f.options),
            };
            match next {
                Ok(m) => merged = Some(m),
                Err(_) => {
                    complete = false;
                    break;
                }
            }
        }
        if complete && let Some(m) = merged {
            out.filters.insert(f.id, m.encode());
        }
    }
    Ok(out)
}
