// SPDX-License-Identifier: Apache-2.0
//! Per-query and per-task context: configuration, cancellation, the first
//! error, the query's memory pool and its per-operator consumers.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use krishiv_common::config::{
    Config, EXEC_AGG_ROW_LAYOUT, EXEC_BATCH_SIZE, EXEC_JOIN_RADIX_BITS, EXEC_JOIN_ROW_LAYOUT,
    EXEC_JOIN_SHARED_BROADCAST_BYTES, EXEC_JOIN_SMJ_BUFFER_BYTES, EXEC_SEED,
    EXEC_SORT_HASH_BUCKETS,
};
use krishiv_common::error::KrishivError;
use krishiv_memory::{
    ConsumerHandle, ConsumerId, MemoryPool, Reservation, Seat, SpillOwner, SpillSignal, SpillStats,
};
use krishiv_types::bad_record::{BadRecordMemory, BadRecords};

use crate::cancel::CancellationToken;
use crate::cores::{CoreBudget, ExtraCore};
use crate::error::{Result, cancelled};
use crate::executor::{Executor, WorkloadClass, run_blocking};
use crate::metrics::{OperatorMetrics, PipelineMetrics, QueryMemory, QueryMetrics};
use crate::morsel::Lane;
use crate::operator::GlobalState;
use crate::physical::TaskSpec;
use crate::sync::{AtomicBool, AtomicUsize, Event, Mutex, Ordering, lock};

/// Rows per batch (`krishiv.exec.batchSize`; ADR 0034, spec 03, E01;
/// provisional until E19).
pub const DEFAULT_BATCH_SIZE: usize = 4096;
/// Rows per morsel: the unit drivers claim from a source (ADR 0006 §2).
pub const DEFAULT_MORSEL_ROWS: usize = 128 * 1024;

/// Execution settings of one query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecConfig {
    /// Rows per batch.
    pub batch_size: usize,
    /// Rows per morsel.
    pub morsel_rows: usize,
    /// Result batches buffered per worker slot before the result sink
    /// blocks its drivers (backpressure).
    pub result_buffer_per_slot: usize,
    /// A driver poll longer than this is a stall (E01: ≈ 1 ms of work per
    /// batch; provisional 10 ms, recorded with the batch size).
    pub stall_threshold: Duration,
    /// Fail the query with `INTERNAL_ERROR` on a stall instead of only
    /// counting it (tests and CI). A slice then leaves out the time its
    /// thread waited on a run queue, so machine load cannot make a stall.
    pub fail_on_stall: bool,
    /// Seeds morsel order (deterministic test mode); `None` claims morsels
    /// in order.
    pub seed: Option<u64>,
    /// Grouped aggregations with fixed-width keys use row-layout,
    /// radix-partitioned tables (`krishiv.exec.agg.rowLayout`; P2-T159).
    pub agg_row_layout: bool,
    /// Thread-local row tables find the groups of a batch with one-byte keys
    /// by direct addressing (`krishiv.exec.agg.directKeys`; study 32 D1).
    pub agg_direct_keys: bool,
    /// Collect the costlier metrics of a detailed profile (`EXPLAIN
    /// ANALYZE`): per-lookup hash-table probe lengths. The always-on
    /// counters do not depend on it. A hash join's direct index
    /// (`krishiv.exec.join.directIndex`) is off under it, so a detailed
    /// profile times the hashed probe, not the direct one.
    pub detailed_metrics: bool,
    /// Hash joins use the row layout and its size-adaptive index
    /// (`krishiv.exec.join.rowLayout`; P2-T158).
    pub join_row_layout: bool,
    /// A small build with one integer key is probed through an array indexed
    /// by the key (`krishiv.exec.join.directIndex`; perf levers J1, J2).
    pub join_direct_index: bool,
    /// Level-0 radix bits of a row-layout join build
    /// (`krishiv.exec.join.radixBits`, 3 to 6).
    pub join_radix_bits: u32,
    /// A sort below a window splits its rows into hash buckets read in
    /// parallel (`krishiv.exec.sort.hashBuckets`; P2-T055).
    pub sort_hash_buckets: bool,
    /// The bytes of one key's right-side rows a sort-merge join keeps in
    /// memory (`krishiv.exec.join.smj.bufferBytes`; 0: a share of the pool).
    pub join_merge_buffer_bytes: usize,
    /// The most one query's shared broadcast tables may hold on a worker
    /// (`krishiv.exec.join.sharedBroadcastBytes`; `None`: no cap beyond the
    /// query's memory). A build past it falls back to one per task.
    pub shared_broadcast_bytes: Option<usize>,
    /// How long a finished hash join build waits for its probe before the
    /// arbitrator asks it to spill ahead of running consumers
    /// (`krishiv.exec.join.idleSpillAfter`).
    pub join_idle_spill_after: Duration,
    /// Every pipeline runs on one driver, so the order of merges and of the
    /// output rows does not depend on how the drivers interleave, and the key
    /// hashes take a fixed seed (a constant unless
    /// `krishiv.exec.seed` names one) (`krishiv.deterministicOrder`).
    pub deterministic_order: bool,
    /// A `UNION ALL` of inputs that are each one partition (Spark's
    /// `SinglePartition`) is one partition: its inputs run in turn at index
    /// 0 (`krishiv.sql.unionOutputPartitioning`, Spark's
    /// `spark.sql.unionOutputPartitioning`).
    pub union_output_partitioning: bool,
    /// Drivers join small batches before a sink that asks for it and the
    /// operators of its pipeline that do (`krishiv.exec.coalesceInput`;
    /// Polars item 2, J1).
    pub coalesce_input: bool,
    /// A pipeline group starts once every pipeline it depends on has ended,
    /// not when the whole wave before it has (`krishiv.exec.dataflowScheduling`).
    pub dataflow_scheduling: bool,
    /// The most cores the query uses at once in one process
    /// (`krishiv.query.maxCores`; `None`: no limit). See
    /// [`CoreBudget`](crate::CoreBudget).
    pub max_cores: Option<usize>,
}

/// The key-hash seed of `krishiv.deterministicOrder` when `krishiv.exec.seed`
/// is not set: any fixed value; it is never observable (Spark's observable
/// hash is Murmur3, in the kernels).
pub(crate) const DETERMINISTIC_SEED: u64 = 0x6b72_6973_6869_7601;

impl Default for ExecConfig {
    fn default() -> Self {
        Self {
            batch_size: DEFAULT_BATCH_SIZE,
            morsel_rows: DEFAULT_MORSEL_ROWS,
            result_buffer_per_slot: 2,
            stall_threshold: Duration::from_millis(10),
            fail_on_stall: false,
            seed: None,
            agg_row_layout: true,
            agg_direct_keys: true,
            detailed_metrics: false,
            join_row_layout: true,
            join_direct_index: true,
            join_radix_bits: 3,
            sort_hash_buckets: true,
            join_merge_buffer_bytes: 0,
            shared_broadcast_bytes: None,
            join_idle_spill_after: Duration::from_secs(1),
            deterministic_order: false,
            union_output_partitioning: true,
            coalesce_input: true,
            dataflow_scheduling: true,
            max_cores: None,
        }
    }
}

impl ExecConfig {
    /// Reads the `krishiv.exec.*` entries, falling back to the defaults.
    pub fn from_config(config: &Config) -> Self {
        let batch_size = config
            .get(&EXEC_BATCH_SIZE)
            .and_then(krishiv_common::config::ConfigValue::as_int)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0)
            .unwrap_or(DEFAULT_BATCH_SIZE);
        let agg_row_layout = config
            .get(&EXEC_AGG_ROW_LAYOUT)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let agg_direct_keys = config
            .get(&krishiv_common::config::EXEC_AGG_DIRECT_KEYS)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let join_row_layout = config
            .get(&EXEC_JOIN_ROW_LAYOUT)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let join_direct_index = config
            .get(&krishiv_common::config::EXEC_JOIN_DIRECT_INDEX)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let join_radix_bits = config
            .get(&EXEC_JOIN_RADIX_BITS)
            .and_then(krishiv_common::config::ConfigValue::as_int)
            .and_then(|n| u32::try_from(n.clamp(3, 6)).ok())
            .unwrap_or(3);
        let sort_hash_buckets = config
            .get(&EXEC_SORT_HASH_BUCKETS)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let join_merge_buffer_bytes = config
            .get(&EXEC_JOIN_SMJ_BUFFER_BYTES)
            .and_then(krishiv_common::config::ConfigValue::as_size)
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0);
        let shared_broadcast_bytes = config
            .get(&EXEC_JOIN_SHARED_BROADCAST_BYTES)
            .and_then(krishiv_common::config::ConfigValue::as_size)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0);
        let join_idle_spill_after = config
            .get(&krishiv_common::config::EXEC_JOIN_IDLE_SPILL_AFTER)
            .and_then(krishiv_common::config::ConfigValue::as_duration)
            .unwrap_or(Duration::from_secs(1));
        let deterministic_order = config
            .get(&krishiv_common::config::DETERMINISTIC_ORDER)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(false);
        let union_output_partitioning = config
            .get(&krishiv_common::config::UNION_OUTPUT_PARTITIONING)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let coalesce_input = config
            .get(&krishiv_common::config::EXEC_COALESCE_INPUT)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let dataflow_scheduling = config
            .get(&krishiv_common::config::EXEC_DATAFLOW_SCHEDULING)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(false);
        let max_cores = config
            .get(&krishiv_common::config::QUERY_MAX_CORES)
            .and_then(krishiv_common::config::ConfigValue::as_int)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0);
        // Under `krishiv.deterministicOrder` the key hashes are seeded too
        // (`krishiv.exec.seed` when set, else a fixed seed): spill partitions
        // follow the seeded hash, so a random seed per query would order the
        // groups of a spilled aggregation differently on every run.
        let seed = config
            .get(&EXEC_SEED)
            .and_then(krishiv_common::config::ConfigValue::as_int)
            .map(i64::cast_unsigned)
            .or(deterministic_order.then_some(DETERMINISTIC_SEED));
        Self {
            batch_size,
            seed,
            deterministic_order,
            sort_hash_buckets,
            agg_row_layout,
            agg_direct_keys,
            join_row_layout,
            join_direct_index,
            join_radix_bits,
            join_merge_buffer_bytes,
            shared_broadcast_bytes,
            join_idle_spill_after,
            union_output_partitioning,
            coalesce_input,
            dataflow_scheduling,
            max_cores,
            ..Self::default()
        }
    }
}

/// Identifies a query.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct QueryId(pub u64);

/// The scans' decode working sets may hold `1 / SCAN_GATE_SHARE` of the
/// query's memory limit at once.
const SCAN_GATE_SHARE: usize = 4;

/// The part of a [`TaskSpec`] that names what a task writes.
#[derive(Clone, Copy)]
struct TaskIdentity {
    stage_attempt: u32,
    partition: u32,
    /// At least 1.
    partitions: u32,
    attempt: u32,
}

impl TaskIdentity {
    /// [`TaskSpec::whole`]'s.
    const WHOLE: Self = Self {
        stage_attempt: 0,
        partition: 0,
        partitions: 1,
        attempt: 0,
    };
}

/// State shared by every task of one query.
pub struct QueryContext {
    id: QueryId,
    class: WorkloadClass,
    config: ExecConfig,
    pool: Arc<dyn MemoryPool>,
    cancel: CancellationToken,
    /// The first error; later ones (mostly "cancelled") are dropped.
    error: Mutex<Option<KrishivError>>,
    /// The error of a cancellation with a reason ([`Self::cancel_with`]),
    /// set only when it was the query's first error: drivers end with it
    /// instead of a plain `OPERATION_CANCELED`.
    cancel_error: OnceLock<KrishivError>,
    /// When the query was cancelled with a reason ([`Self::cancel_with`]):
    /// a dropped stream or a failure is not a cancellation to time.
    cancelled_at: OnceLock<Instant>,
    metrics: Mutex<QueryMetrics>,
    /// The drivers' busy time so far, in nanoseconds: `metrics` gets a driver's share only when
    /// it ends.
    busy_ns: AtomicU64,
    /// When execution started (the runner sets it): pipeline times are
    /// offsets from it.
    epoch: OnceLock<Instant>,
    /// Per pipeline, the threads that polled its drivers (worker-local, to
    /// count them; [`QueryMetrics`] keeps only the count).
    threads: Mutex<BTreeMap<u32, BTreeSet<u64>>>,
    /// Spill files written per operator, shared by its consumers in every
    /// driver (read into the metrics by [`QueryContext::metrics`]).
    spills: Mutex<BTreeMap<OperatorId, Arc<SpillStats>>>,
    /// The scans' decode working sets (`krishiv_io::ScanGate`), made on
    /// first use with a budget of a quarter of the query's memory limit.
    scan_gate: OnceLock<Arc<krishiv_io::ScanGate>>,
    /// Where the UDF runtime reserves its worker processes, a pool of the query's.
    python_pool: OnceLock<Arc<dyn MemoryPool>>,
    /// The query's budget of bytes read from storage (`krishiv.query.maxScanBytes`), when it has
    /// one: its own reads charge it through the I/O context, a coordinator its tasks' reads.
    read_budget: OnceLock<Arc<krishiv_io::ReadBudget>>,
    /// Which task attempt of a distributed query this context runs ([`Self::set_task`]).
    task: OnceLock<TaskIdentity>,
    /// The query's budget of cores (`krishiv.query.maxCores`), when it has one: made from
    /// [`ExecConfig::max_cores`] on first use, unless it was given one.
    core_budget: OnceLock<Arc<CoreBudget>>,
    bad_records: OnceLock<Arc<BadRecords>>,
    /// The partial states of each observing node (`Dataset.observe`), by name
    /// and the planner's instance number (see [`Self::observe_partial`]).
    observed: Mutex<BTreeMap<(String, u32), Observed>>,
    /// The memory consumer that holds the retained partial states of `observed` (charged to the
    /// pool, so a variable-size metric such as `collect_list` cannot outgrow the query's limit).
    observed_memory: Mutex<Option<Reservation>>,
    finished: AtomicBool,
    finished_event: Event,
    /// Blocking closures in flight; the query ends only once they have.
    blocking: AtomicUsize,
    blocking_idle: Event,
}

/// A running query's usage counters ([`QueryContext::live_counters`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LiveCounters {
    /// Time since execution started, `None` before it did.
    pub elapsed: Option<Duration>,
    /// Time the drivers have spent running.
    pub busy: Duration,
    /// Spill files written.
    pub spill_files: u64,
    /// Bytes written to spill files.
    pub spill_bytes: u64,
    /// The most memory the query has reserved.
    pub peak_memory: u64,
}

/// One instance of an observation's node and the partial states of its
/// drivers.
struct Observed {
    finalizer: Arc<crate::aggregate::Finalizer>,
    /// The drivers' states, kept in `(partition, lane)` order whatever order they arrived in, so
    /// an order-sensitive metric (`collect_list`, `first`, a float `sum`) is the same every run.
    partials: Vec<arrow_array::RecordBatch>,
    /// The `(partition, lane)` of each of `partials`, ascending.
    order: Vec<(u32, usize)>,
}

/// Puts `item` at the place `key` sorts to in `keys`, keeping `items` parallel to them; equal keys
/// keep their arrival order.
fn insert_in_order<T>(
    keys: &mut Vec<(u32, usize)>,
    items: &mut Vec<T>,
    key: (u32, usize),
    item: T,
) {
    let at = keys.partition_point(|k| *k <= key);
    keys.insert(at, key);
    items.insert(at, item);
}

/// Runs blocking closures for a query, as [`TaskContext::run_blocking`] does: a
/// part of a task that owns its state, such as a sink's writer, keeps one.
#[derive(Clone)]
pub struct Blocking {
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    blocking_ns: Arc<std::sync::atomic::AtomicU64>,
}

impl fmt::Debug for Blocking {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blocking")
            .field("query", &self.query.id())
            .finish_non_exhaustive()
    }
}

impl Blocking {
    /// A handle outside any task; its time counts for no task.
    #[must_use]
    pub fn new(query: Arc<QueryContext>, executor: Arc<dyn Executor>) -> Self {
        Self {
            query,
            executor,
            blocking_ns: Arc::default(),
        }
    }

    /// Runs `f` on the blocking pool.
    ///
    /// # Errors
    /// The error of `f`, or the pool's when it did not run `f`.
    pub async fn run<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let guard = self.query.blocking_started();
        let (executor, ran) = (Arc::clone(&self.executor), Arc::clone(&self.blocking_ns));
        // The guard travels with the result, so a result that holds memory
        // (a reservation) and is dropped because the caller went away (a
        // cancelled query) is dropped before the query can count the
        // closure as done (a tuple drops its fields in order).
        let (out, guard) = run_blocking(&*self.executor, move || {
            let start = executor.now();
            let out = f();
            let ns = executor.now().saturating_duration_since(start).as_nanos();
            ran.fetch_add(
                u64::try_from(ns).unwrap_or(u64::MAX),
                std::sync::atomic::Ordering::Relaxed,
            );
            out.map(|v| (v, guard))
        })
        .await?;
        drop(guard);
        Ok(out)
    }
}

#[cfg(test)]
mod forward_observed_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    use krishiv_types::bad_record::{BadRecord, BadRecords};

    use crate::aggregate::Finalizer;
    use crate::{ExecConfig, QueryContext, QueryId, WorkloadClass};

    fn states(rows: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..rows))],
        )
        .unwrap()
    }

    fn query(id: u64, pool: Arc<dyn MemoryPool>) -> Arc<QueryContext> {
        QueryContext::new(
            QueryId(id),
            WorkloadClass::Batch,
            ExecConfig::default(),
            pool,
        )
    }

    fn root() -> Arc<TreePool> {
        TreePool::new(&MemoryConfig {
            limit: None,
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        })
    }

    /// The partials move from the task's pool to the query's: never counted twice, so a query
    /// pool that holds them once (but not twice) takes them.
    #[test]
    fn forwarded_partials_are_moved_not_charged_twice() {
        let finalizer = Finalizer::count_for_tests("m").unwrap();
        let (a, b) = (states(40_000), states(40_000));
        let once = a.get_array_memory_size() + b.get_array_memory_size();
        let root = root();
        let parent = query(1, root.child("q", Some(once + once / 2)));
        let task = query(2, parent.pool().child("task", None));
        task.observe_partial(&finalizer, (0, 0), a).unwrap();
        task.observe_partial(&finalizer, (1, 0), b).unwrap();
        assert_eq!(parent.pool().reserved(), once);
        task.forward_observed_to(&parent).unwrap();
        assert_eq!(task.pool().reserved(), 0);
        assert_eq!(parent.pool().reserved(), once);
    }

    /// Bad records waiting for their writer are pool memory, whichever context they were
    /// given to, and a pool without room fails the add.
    #[test]
    fn held_bad_records_are_charged_to_the_pool() {
        let error =
            krishiv_common::error::KrishivError::from(krishiv_common::error::InternalError {
                message: "boom".to_owned(),
            });
        let record = || BadRecord::new(*b"raw", &error);
        // What one record takes, read from a pool without a limit.
        let free = query(1, root().child("q", None));
        let kept = Arc::new(BadRecords::default());
        free.set_bad_records(Arc::clone(&kept));
        kept.push(record()).unwrap();
        let one = free.pool().reserved();
        assert!(one > 0);
        let ctx = query(1, root().child("q", Some(one)));
        let kept = Arc::new(BadRecords::default());
        assert!(ctx.set_bad_records(Arc::clone(&kept)));
        kept.push(record()).unwrap();
        assert_eq!(ctx.pool().reserved(), one);
        let e = kept.push(record()).unwrap_err();
        assert_eq!(e.error_class().name(), "UNABLE_TO_ACQUIRE_MEMORY", "{e}");
        assert_eq!(kept.take().len(), 1);
        assert_eq!(ctx.pool().reserved(), 0);
    }

    /// A parent that cannot hold the partials fails the forward and leaves nothing charged to
    /// the task.
    #[test]
    fn a_failed_forward_releases_the_task_charge() {
        let finalizer = Finalizer::count_for_tests("m").unwrap();
        let a = states(40_000);
        let bytes = a.get_array_memory_size();
        let parent = query(1, root().child("q", Some(bytes / 2)));
        let task = query(2, root().child("task", None));
        task.observe_partial(&finalizer, (0, 0), a).unwrap();
        assert_eq!(task.pool().reserved(), bytes);
        let e = task.forward_observed_to(&parent).unwrap_err();
        assert_eq!(e.error_class().name(), "UNABLE_TO_ACQUIRE_MEMORY", "{e}");
        assert_eq!(task.pool().reserved(), 0);
    }

    /// A take racing the senders never splits a partial's charge from its insert: whatever the
    /// interleaving, the pool holds exactly the bytes of the partials still retained.
    #[test]
    fn a_take_racing_partials_keeps_the_charge_equal_to_what_is_held() {
        let finalizer = Finalizer::count_for_tests("m").unwrap();
        let bytes = states(64).get_array_memory_size();
        for round in 0..20_u32 {
            let ctx = query(1, root().child("q", None));
            let taken_partials = AtomicUsize::new(0);
            std::thread::scope(|scope| {
                for lane in 0..4_usize {
                    let (ctx, finalizer) = (&ctx, &finalizer);
                    scope.spawn(move || {
                        for i in 0..50_u32 {
                            ctx.observe_partial(finalizer, (round * 1_000 + i, lane), states(64))
                                .unwrap();
                        }
                    });
                }
                scope.spawn(|| {
                    for _ in 0..200 {
                        let (taken, _held) = ctx.take_observed_states();
                        taken_partials.fetch_add(
                            taken.values().map(|o| o.partials.len()).sum::<usize>(),
                            Ordering::Relaxed,
                        );
                        std::thread::yield_now();
                    }
                });
            });
            let held: usize = crate::sync::lock(&ctx.observed)
                .values()
                .map(|o| o.partials.len())
                .sum();
            assert_eq!(
                ctx.pool().reserved(),
                held * bytes,
                "round {round}: {held} partials held"
            );
            let (rest, held_back) = ctx.take_observed_states();
            let total = taken_partials.load(Ordering::Relaxed)
                + rest.values().map(|o| o.partials.len()).sum::<usize>();
            // No partial is lost: every one sent (4 lanes x 50) is in some take.
            assert_eq!(total, 200, "round {round}: partials lost between takes");
            drop((rest, held_back));
            assert_eq!(ctx.pool().reserved(), 0);
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]; never runs on a compute worker"
)]
mod task_identity_tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use krishiv_memory::{MemoryConfig, MemoryPool, SpillOwner, TreePool};

    use super::{ExecConfig, OperatorId, QueryContext, QueryId, TaskContext};
    use crate::executor::{TokioExecutor, WorkloadClass};
    use crate::physical::TaskSpec;

    /// A driver of a query told `task`, as a worker does before it runs it.
    fn driver(task: Option<&TaskSpec>, partition: u32) -> TaskContext {
        let root = TreePool::new(&MemoryConfig::default());
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            root.child("q", None),
        );
        if let Some(task) = task {
            assert!(query.set_task(task));
            assert!(!query.set_task(&TaskSpec::whole()), "told once");
        }
        TaskContext::new(
            Arc::clone(&query),
            TokioExecutor::deterministic(1).unwrap(),
            SpillOwner::new(),
            OperatorId(0),
            "sink",
        )
        .with_partition(partition)
    }

    fn task(partition: u32, partitions: u32, attempt: u32) -> TaskSpec {
        TaskSpec {
            partition,
            partitions,
            attempt,
            ..TaskSpec::whole()
        }
    }

    #[tokio::test]
    async fn a_plan_run_whole_is_attempt_0_and_keeps_its_driver_ids() {
        for spec in [None, Some(TaskSpec::whole())] {
            let ctx = driver(spec.as_ref(), 5);
            assert_eq!((ctx.attempt(), ctx.stage_attempt()), (0, 0));
            assert_eq!(ctx.write_partition(), 5);
        }
    }

    #[tokio::test]
    async fn a_driver_sees_the_attempts_of_its_tasks_descriptor() {
        let spec = TaskSpec {
            stage_attempt: 2,
            ..task(1, 4, 3)
        };
        let ctx = driver(Some(&spec), 0);
        assert_eq!((ctx.attempt(), ctx.stage_attempt()), (3, 2));
    }

    #[tokio::test]
    async fn no_two_drivers_of_a_stage_share_a_write_partition() {
        let mut seen = HashSet::new();
        for partition in 0..3 {
            for id in 0..5 {
                let ctx = driver(Some(&task(partition, 3, 0)), id);
                assert!(seen.insert(ctx.write_partition()), "{partition}, {id}");
                // Another attempt of the task has the same one: the attempt tells them apart.
                let retry = driver(Some(&task(partition, 3, 1)), id);
                assert_eq!(retry.write_partition(), ctx.write_partition());
            }
        }
        // The largest ids do not overflow.
        let last = driver(Some(&task(u32::MAX - 1, u32::MAX, 0)), u32::MAX);
        assert_eq!(last.write_partition(), u64::MAX - u64::from(u32::MAX) - 1);
    }
}

#[cfg(test)]
mod observe_order_tests {
    use super::insert_in_order;

    #[test]
    fn partials_merge_in_partition_and_lane_order_whatever_the_arrival_order() {
        let sources = [(0, 0), (0, 1), (1, 0), (2, 0), (2, 1)];
        for rot in 0..sources.len() {
            for rev in [false, true] {
                let mut arrival = sources.to_vec();
                arrival.rotate_left(rot);
                if rev {
                    arrival.reverse();
                }
                let (mut keys, mut items) = (Vec::new(), Vec::new());
                for k in arrival {
                    insert_in_order(&mut keys, &mut items, k, k);
                }
                assert_eq!(items, sources);
            }
        }
    }
}

impl fmt::Debug for QueryContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryContext")
            .field("id", &self.id)
            .field("class", &self.class)
            .field("cancelled", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl QueryContext {
    /// A query context. `pool` is the query's memory pool (a child of the
    /// process root).
    pub fn new(
        id: QueryId,
        class: WorkloadClass,
        config: ExecConfig,
        pool: Arc<dyn MemoryPool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            class,
            config,
            pool,
            cancel: CancellationToken::new(),
            error: Mutex::new(None),
            cancel_error: OnceLock::new(),
            cancelled_at: OnceLock::new(),
            metrics: Mutex::new(QueryMetrics::default()),
            busy_ns: AtomicU64::new(0),
            epoch: OnceLock::new(),
            threads: Mutex::new(BTreeMap::new()),
            spills: Mutex::new(BTreeMap::new()),
            scan_gate: OnceLock::new(),
            python_pool: OnceLock::new(),
            read_budget: OnceLock::new(),
            task: OnceLock::new(),
            core_budget: OnceLock::new(),
            bad_records: OnceLock::new(),
            observed: Mutex::new(BTreeMap::new()),
            observed_memory: Mutex::new(None),
            finished: AtomicBool::new(false),
            finished_event: Event::default(),
            blocking: AtomicUsize::new(0),
            blocking_idle: Event::default(),
        })
    }

    /// Gives the query its read budget (`krishiv.query.maxScanBytes`); `false` if it had one.
    pub fn set_read_budget(&self, budget: Arc<krishiv_io::ReadBudget>) -> bool {
        self.read_budget.set(budget).is_ok()
    }

    /// The query's read budget, when it has one: where a coordinator charges the bytes its
    /// tasks on other workers read, so they count toward the same per-query total.
    #[must_use]
    pub fn read_budget(&self) -> Option<&Arc<krishiv_io::ReadBudget>> {
        self.read_budget.get()
    }

    /// Tells the query's drivers which task attempt they run, from its descriptor; `false` if they
    /// were told before. Call it before the context is executed. Without it the context runs a
    /// whole plan: partition 0 of 1, attempt 0.
    pub fn set_task(&self, task: &TaskSpec) -> bool {
        self.task
            .set(TaskIdentity {
                stage_attempt: task.stage_attempt,
                partition: task.partition,
                partitions: task.partitions.max(1),
                attempt: task.attempt,
            })
            .is_ok()
    }

    /// The attempt every driver of this query sees ([`TaskContext::attempt`]).
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.task().attempt
    }

    fn task(&self) -> TaskIdentity {
        self.task.get().copied().unwrap_or(TaskIdentity::WHOLE)
    }

    /// Gives the context another one's core budget: a part of a query that runs in a context of
    /// its own (a stage's task, a recursive round, a shared broadcast build) stays within the one
    /// limit of the whole query. Before anything runs in it; `false` if it had a budget.
    pub fn set_core_budget(&self, budget: Arc<CoreBudget>) -> bool {
        self.core_budget.set(budget).is_ok()
    }

    /// The query's core budget, when it has a limit ([`ExecConfig::max_cores`]).
    #[must_use]
    pub fn core_budget(&self) -> Option<&Arc<CoreBudget>> {
        match self.config.max_cores {
            Some(limit) => Some(self.core_budget.get_or_init(|| CoreBudget::new(limit))),
            None => self.core_budget.get(),
        }
    }

    /// A core for one more thread that the query starts itself, outside the executor; hold it
    /// while the thread runs. `None` when the query's limit leaves none free now: do the work on
    /// the threads there are.
    pub(crate) fn try_extra_core(&self) -> Option<ExtraCore> {
        ExtraCore::try_take(self.core_budget())
    }

    /// Sets where the query's tasks keep the records `onBadRecord=dead_letter`
    /// leaves out: a write sets it before its tasks start and stores what they
    /// kept. Whether it was set by this call (it is set once).
    pub fn set_bad_records(&self, kept: Arc<BadRecords>) -> bool {
        charge_bad_records(&self.pool, &kept);
        self.bad_records.set(kept).is_ok()
    }

    /// Where the query keeps its bad records, if it stores them.
    #[must_use]
    pub fn bad_records(&self) -> Option<&Arc<BadRecords>> {
        self.bad_records.get()
    }

    /// A driver's partial states of an observation: its task metric, sent
    /// when the driver's input ended (or was abandoned). The states of one
    /// instance of the node merge in [`Self::observed`]. The retained states
    /// are charged to the query's pool.
    ///
    /// # Errors
    /// `UNABLE_TO_ACQUIRE_MEMORY` when the pool cannot hold them.
    pub(crate) fn observe_partial(
        &self,
        finalizer: &Arc<crate::aggregate::Finalizer>,
        source: (u32, usize),
        states: arrow_array::RecordBatch,
    ) -> Result<()> {
        let bytes = states.get_array_memory_size();
        // Both locks, memory first (the order `take_observed_each` takes them in): the charge and
        // the insert are one step, so a take never splits them.
        let mut held = lock(&self.observed_memory);
        let reservation = held.get_or_insert_with(|| self.observed_consumer().reservation());
        reservation.try_grow(bytes)?;
        let mut all = lock(&self.observed);
        let o = all
            .entry((finalizer.name().to_owned(), finalizer.instance()))
            .or_insert_with(|| Observed {
                finalizer: Arc::clone(finalizer),
                partials: Vec::new(),
                order: Vec::new(),
            });
        insert_in_order(&mut o.order, &mut o.partials, source, states);
        Ok(())
    }

    /// Moves this context's observation partials to `parent`, for a task of a staged run whose
    /// own context ends before the query's (the parent's `observed` then reports them). Each
    /// partial's bytes move: released from this context's pool before `parent`'s is charged, so
    /// they are never counted twice (the task's pool is usually a child of the query's).
    ///
    /// # Errors
    /// `UNABLE_TO_ACQUIRE_MEMORY` when the parent's pool cannot hold them; this context's charge
    /// is released all the same.
    #[doc(hidden)]
    pub fn forward_observed_to(&self, parent: &Self) -> Result<()> {
        // The states and their charge leave together, as in `take_observed_each`. The held
        // reservation is dropped on every exit, an error included: what it still holds goes back.
        let (taken, mut held) = self.take_observed_states();
        for o in taken.into_values() {
            for (source, states) in o.order.into_iter().zip(o.partials) {
                if let Some(reservation) = held.as_mut() {
                    reservation.shrink(states.get_array_memory_size());
                }
                parent.observe_partial(&o.finalizer, source, states)?;
            }
        }
        Ok(())
    }

    /// Moves the bad records this query kept, and its count of them, to `parent`: a task that
    /// succeeded hands over what it skipped, so an attempt that failed counts for nothing. Does
    /// nothing when either query keeps none.
    ///
    /// # Errors
    /// `parent` already keeps as many bytes of bad records as one query may.
    #[doc(hidden)]
    pub fn forward_bad_records_to(&self, parent: &Self) -> Result<()> {
        let (Some(own), Some(kept)) = (self.bad_records(), parent.bad_records()) else {
            return Ok(());
        };
        kept.count(own.take_count());
        kept.extend(own.take())
    }

    fn observed_consumer(&self) -> Arc<ConsumerHandle> {
        ConsumerHandle::register(Arc::clone(&self.pool), "observed-metrics", None)
    }

    /// The observations (`Dataset.observe`) of the query so far: each name's
    /// metrics as a one-row batch, the columns named as the metrics are.
    /// An observation whose node never ran is absent. Where a name has
    /// several instances in the plan (a self-join of an observed relation)
    /// the last one's states are the observation's, not their sum, as in
    /// Spark.
    ///
    /// # Errors
    /// A metric's own error (finalizing runs its expressions), or
    /// `UNABLE_TO_ACQUIRE_MEMORY` (the first one, by name).
    #[doc(hidden)]
    pub fn observed(&self) -> Result<BTreeMap<String, arrow_array::RecordBatch>> {
        self.observed_each()
            .into_iter()
            .map(|(n, r)| Ok((n, r?)))
            .collect()
    }

    /// [`Self::observed`] with each observation's own outcome: one whose
    /// finalization fails does not take the others with it.
    #[doc(hidden)]
    pub fn observed_each(&self) -> BTreeMap<String, Result<arrow_array::RecordBatch>> {
        let all = lock(&self.observed);
        self.finalize_observed(&all)
    }

    fn finalize_observed(
        &self,
        all: &BTreeMap<(String, u32), Observed>,
    ) -> BTreeMap<String, Result<arrow_array::RecordBatch>> {
        // Keys sort by name then instance: the last one of a name overwrites.
        let last: BTreeMap<&String, &Observed> =
            all.iter().map(|((name, _), o)| (name, o)).collect();
        let consumer = self.observed_consumer();
        last.into_iter()
            .map(|(name, o)| {
                // The merge table is charged while it lives.
                let mut reservation = consumer.reservation();
                (
                    name.clone(),
                    o.finalizer.finalize(&o.partials, &mut reservation),
                )
            })
            .collect()
    }

    /// [`Self::observed_each`] for the delivery of the observations: the retained partial states
    /// and their reservation are released after, so a query a caller still holds (an ended result
    /// stream) keeps no observation memory. A later read sees only states sent since.
    #[doc(hidden)]
    pub fn take_observed_each(&self) -> BTreeMap<String, Result<arrow_array::RecordBatch>> {
        let (taken, held) = self.take_observed_states();
        let out = self.finalize_observed(&taken);
        // The retained states go back to the pool only after they were finalized.
        drop(taken);
        drop(held);
        out
    }

    /// The retained states and their reservation, left together under both locks: a partial sent
    /// meanwhile lands wholly before (and is reported) or wholly after (and is kept, charged,
    /// for a later read), never half of each.
    fn take_observed_states(&self) -> (BTreeMap<(String, u32), Observed>, Option<Reservation>) {
        let mut held = lock(&self.observed_memory);
        let mut all = lock(&self.observed);
        (std::mem::take(&mut *all), held.take())
    }

    /// The query id.
    pub fn id(&self) -> QueryId {
        self.id
    }

    /// The workload class.
    pub fn class(&self) -> WorkloadClass {
        self.class
    }

    /// The execution settings.
    pub fn config(&self) -> &ExecConfig {
        &self.config
    }

    /// The query's memory pool.
    pub fn pool(&self) -> &Arc<dyn MemoryPool> {
        &self.pool
    }

    /// The pool below the query's that holds what its Python workers use
    /// (`python-workers` in `system.memory`): no limit of its own, so its
    /// peak is the query's `python_worker_peak_bytes`.
    pub fn python_pool(&self) -> &Arc<dyn MemoryPool> {
        self.python_pool
            .get_or_init(|| self.pool.child("python-workers", None))
    }

    /// Cancels the query (`OPERATION_CANCELED`, unless it already failed or
    /// finished). Drivers stop at their next batch boundary or await.
    pub fn cancel(&self) {
        if !self.is_finished() {
            self.fail(cancelled());
        }
    }

    /// Cancels the query with `error`, a cancellation's own error (a
    /// timeout, an operator's kill): unless the query already finished or
    /// failed, it becomes the query's error and every driver's, so the
    /// result stream ends with it. Returns whether this call cancelled it
    /// (the first cancellation wins; later ones are no-ops).
    pub fn cancel_with(&self, error: KrishivError) -> bool {
        !self.is_finished() && self.fail_delivery(error)
    }

    /// [`Self::cancel_with`] for a cancellation raised by the delivery of the
    /// result, which also holds once the query finished: the engine may have
    /// produced every row before the caller read the one that is refused, and
    /// a result cut short is not a finished query. Returns whether `error`
    /// became the query's error (an earlier one wins).
    pub fn fail_delivery(&self, error: KrishivError) -> bool {
        let first = {
            let mut slot = lock(&self.error);
            if slot.is_none() {
                // Before the error is visible: a driver that sees the
                // cancellation finds the reason.
                let _ = self.cancel_error.set(error.clone());
                *slot = Some(error);
                true
            } else {
                false
            }
        };
        if first {
            self.cancelled_at.get_or_init(Instant::now);
        }
        self.cancel.cancel();
        first
    }

    /// When the query was cancelled with a reason, if it was.
    pub fn cancelled_at(&self) -> Option<Instant> {
        self.cancelled_at.get().copied()
    }

    /// Fails the query with `error` unless an earlier error won, then
    /// cancels every task.
    pub fn fail(&self, error: KrishivError) {
        {
            let mut slot = lock(&self.error);
            if slot.is_none() {
                *slot = Some(error);
            }
        }
        self.cancel.cancel();
    }

    /// The error the query failed with, if any.
    pub fn error(&self) -> Option<KrishivError> {
        lock(&self.error).clone()
    }

    /// Whether the query was cancelled or failed (one atomic load).
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// `Err` once cancelled or failed: the reason's error of a
    /// [`Self::cancel_with`] cancellation, else `OPERATION_CANCELED`.
    ///
    /// # Errors
    /// As above, once the query was cancelled or failed.
    pub fn check_cancelled(&self) -> Result<()> {
        if self.is_cancelled() {
            return Err(self.cancellation());
        }
        Ok(())
    }

    /// The error a driver stopped by cancellation ends with: the reason's
    /// error of a [`Self::cancel_with`] cancellation, else
    /// `OPERATION_CANCELED`.
    pub fn cancellation(&self) -> KrishivError {
        self.cancel_error.get().cloned().unwrap_or_else(cancelled)
    }

    /// Completes once the query is cancelled or failed.
    pub async fn cancelled(&self) {
        self.cancel.cancelled().await;
    }

    /// Whether every task of the query has ended and released its memory.
    pub fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    /// Completes once [`is_finished`](Self::is_finished).
    pub async fn finished(&self) {
        let listener = self.finished_event.listen();
        if self.is_finished() {
            return;
        }
        listener.await;
    }

    /// Whether the query finished and nothing counted by
    /// [`blocking_started`](Self::blocking_started) is still running.
    pub fn is_ended(&self) -> bool {
        self.is_finished() && self.blocking.load(Ordering::Acquire) == 0
    }

    /// Completes once no blocking closure of the query is running (they
    /// may hold memory; a cancelled query's closures stop at their next
    /// cancellation check).
    pub async fn blocking_done(&self) {
        loop {
            let listener = self.blocking_idle.listen();
            if self.blocking.load(Ordering::Acquire) == 0 {
                return;
            }
            listener.await;
        }
    }

    /// Counts a blocking closure, or a task that can still change data after
    /// its caller went away, until the returned guard drops.
    /// [`blocking_done`](Self::blocking_done) waits for it.
    #[must_use]
    pub fn blocking_started(self: &Arc<Self>) -> InFlight {
        self.blocking.fetch_add(1, Ordering::AcqRel);
        InFlight(Arc::clone(self))
    }

    pub(crate) fn mark_finished(&self) {
        self.finished.store(true, Ordering::Release);
        self.finished_event.notify();
    }

    /// Per-operator metrics for `EXPLAIN ANALYZE`, complete once the query
    /// finished (each driver merges its counters once, when it ends).
    pub fn metrics(&self) -> QueryMetrics {
        let mut m = lock(&self.metrics).clone();
        for (id, stats) in lock(&self.spills).iter() {
            let om = &mut m.operators.entry(*id).or_default().metrics;
            om.spill_files = stats.files();
            om.spill_write_bytes = stats.bytes();
            // The drivers' peaks fall at different moments, so their sum can
            // pass the query limit; the shared stats saw them together.
            om.peak_reserved = stats.peak_held() as u64;
        }
        let gate = self.scan_gate.get();
        m.memory = QueryMemory {
            limit: self.pool.effective_limit().map(|l| l as u64),
            peak_reserved: self.pool.peak_reserved() as u64,
            scan_unreserved_peak: gate.map_or(0, |g| g.peak_unreserved() as u64),
            scan_revoked: gate.map_or(0, |g| g.revoked()),
            python_worker_peak: self
                .python_pool
                .get()
                .map_or(0, |p| p.peak_reserved() as u64),
        };
        m
    }

    /// The query's scan decode gate (see `krishiv_io::ScanGate`): its
    /// working sets may take up to a quarter of the query's memory limit at
    /// once, leaving the rest to operators that cannot wait for a scan.
    pub fn scan_gate(&self) -> &Arc<krishiv_io::ScanGate> {
        self.scan_gate.get_or_init(|| {
            let budget = self
                .pool
                .effective_limit()
                .map_or(usize::MAX, |l| l / SCAN_GATE_SHARE);
            Arc::new(krishiv_io::ScanGate::new(&self.pool, budget))
        })
    }

    /// Where `op`'s consumers count their spill files.
    pub(crate) fn spill_stats(&self, op: OperatorId) -> Arc<SpillStats> {
        Arc::clone(lock(&self.spills).entry(op).or_default())
    }

    /// The counters that are current while the query runs. Once it has finished, `elapsed` is its
    /// recorded wall time, so a reading is never above the final figure while the client is still
    /// reading the result.
    #[must_use]
    pub fn live_counters(&self) -> LiveCounters {
        let (spill_files, spill_bytes) = lock(&self.spills)
            .values()
            .fold((0_u64, 0_u64), |(f, b), s| {
                (f.saturating_add(s.files()), b.saturating_add(s.bytes()))
            });
        let ended = lock(&self.metrics).wall_time;
        LiveCounters {
            elapsed: self
                .epoch
                .get()
                .map(|e| if ended.is_zero() { e.elapsed() } else { ended }),
            busy: Duration::from_nanos(self.busy_ns.load(Ordering::Relaxed)),
            spill_files,
            spill_bytes,
            peak_memory: self.pool.peak_reserved() as u64,
        }
    }

    /// Adds one scheduling quantum of a driver to the live busy time.
    pub(crate) fn add_busy(&self, slice: Duration) {
        let ns = u64::try_from(slice.as_nanos()).unwrap_or(u64::MAX);
        self.busy_ns.fetch_add(ns, Ordering::Relaxed);
    }

    pub(crate) fn merge_metrics(&self, f: impl FnOnce(&mut QueryMetrics)) {
        f(&mut lock(&self.metrics));
    }

    /// Adds the counters of one task that ran operator `op` outside a
    /// driver (a streaming task's step) as one driver's contribution, as a
    /// driver merges its own when it ends.
    pub fn merge_operator_metrics(&self, op: OperatorId, metrics: &OperatorMetrics) {
        let mut om = metrics.clone();
        om.as_driver();
        self.merge_metrics(|m| m.operators.entry(op).or_default().metrics.merge(&om));
    }

    /// Marks the start of execution at `now` (once; later calls keep it).
    pub(crate) fn start_clock(&self, now: Instant) {
        let _ = self.epoch.set(now);
    }

    /// `now` as an offset from the start of execution.
    pub(crate) fn offset(&self, now: Instant) -> Duration {
        self.epoch
            .get()
            .map_or(Duration::ZERO, |e| now.saturating_duration_since(*e))
    }

    /// Records one driver of pipeline `pipeline`: it ran from `started`
    /// to `ended` (offsets) on `threads`, its longest poll `max_slice`, with
    /// `stalls` polls over the stall threshold.
    pub(crate) fn record_driver(
        &self,
        pipeline: u32,
        started: Duration,
        ended: Duration,
        threads: &[u64],
        (max_slice, stalls): (Duration, u64),
    ) {
        let count = {
            let mut all = lock(&self.threads);
            let set = all.entry(pipeline).or_default();
            set.extend(threads.iter().copied());
            set.len() as u64
        };
        self.merge_metrics(|m| {
            let p = m.pipelines.entry(pipeline).or_default();
            p.merge(&PipelineMetrics {
                drivers: 1,
                threads: 0,
                started,
                ended,
                max_slice,
                stalls,
            });
            // The set only grows, but a driver that read it earlier may
            // merge later: keep the larger count.
            p.threads = p.threads.max(count);
        });
    }
}

/// Identifies an operator (source, operator or sink) within a query: the
/// key of its metrics. Assigned by the
/// [`PipelineBuilder`](crate::PipelineBuilder).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct OperatorId(pub u32);

/// The pool consumer that holds the bad records not yet written.
#[derive(Debug)]
struct ReservedBadRecords(Reservation);

impl BadRecordMemory for ReservedBadRecords {
    fn charge(&mut self, bytes: usize) -> std::result::Result<(), KrishivError> {
        self.0.try_grow(bytes).map_err(KrishivError::from)
    }

    fn release(&mut self) {
        self.0.shrink(self.0.size());
    }
}

/// Charges what `kept` holds to `pool` until its writer takes it.
fn charge_bad_records(pool: &Arc<dyn MemoryPool>, kept: &BadRecords) {
    if kept.keeps() {
        let consumer = ConsumerHandle::register(Arc::clone(pool), "bad-records", None);
        kept.charge_to(Box::new(ReservedBadRecords(consumer.reservation())));
    }
}

/// What one driver passes to one operator: the query, the executor (for
/// `spawn_blocking` and the I/O runtime) and the operator's memory
/// consumer.
pub struct TaskContext {
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    owner: Arc<SpillOwner>,
    op: OperatorId,
    name: &'static str,
    memory: OnceLock<MemoryHandle>,
    dependency: Option<GlobalState>,
    second_dependency: Option<GlobalState>,
    /// A sink's: an operator of its pipeline (group) has a flush phase, so
    /// every driver waits at that operator's barrier before its `combine`.
    flush_below: bool,
    /// The driver's scheduler-assigned globally unique partition id within
    /// its pipeline group (Spark's partition index for the partition the
    /// driver computes). Stateful functions own one value stream per
    /// partition: a batch's split tag (`Batch::split`, a scan split such as
    /// a range slice) takes precedence, so a row draws from its split's
    /// stream whichever driver read it; this id is the fallback for untagged
    /// batches. The first driver of a group reads partition 0.
    partition: u32,
    /// `(lane, lanes)` of a logical-partition driver (T094 G1), else `None`.
    lane: Option<Lane>,
    /// The first partition id of the driver's pipeline-group member (the
    /// offset of a `UNION ALL` child).
    partition_base: u32,
    /// The first partition id an operator numbers its input's partitions
    /// from, so that an id minus it is Spark's partition index of the
    /// operator's input: its `UNION ALL` branch's own base below the union;
    /// above a plain union, the base that puts this branch after the
    /// partitions of the branches before it; above a coalesced union, the
    /// member's own base (every branch at index 0). Computed by
    /// `numbering.rs` from `Pipeline::origins`. The member's own base for a
    /// source; the group's top numbering for the sink.
    numbering_base: u32,
    /// Nanoseconds this context's [`run_blocking`](Self::run_blocking)
    /// closures have run on the blocking pool (the driver counts them as the
    /// operator's compute time while its step was pending).
    blocking_ns: Arc<std::sync::atomic::AtomicU64>,
    /// The epoch's batch time in microseconds since 1970 (UTC), for a
    /// streaming task's operator: what `current_timestamp()` answers for
    /// every row of the epoch. `None` in a batch query.
    epoch_micros: Option<i64>,
    /// This task's own bad records, in place of the query's.
    bad_records: Option<Arc<BadRecords>>,
}

impl fmt::Debug for TaskContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskContext")
            .field("query", &self.query.id())
            .field("op", &self.op)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl TaskContext {
    pub(crate) fn new(
        query: Arc<QueryContext>,
        executor: Arc<dyn Executor>,
        owner: Arc<SpillOwner>,
        op: OperatorId,
        name: &'static str,
    ) -> Self {
        Self {
            query,
            executor,
            owner,
            op,
            name,
            memory: OnceLock::new(),
            dependency: None,
            second_dependency: None,
            flush_below: false,
            partition: 0,
            lane: None,
            partition_base: 0,
            numbering_base: 0,
            blocking_ns: Arc::default(),
            epoch_micros: None,
            bad_records: None,
        }
    }

    /// A context for operator `op` run outside the pipeline driver: a
    /// streaming task (krishiv-stream's barrier step) builds one per epoch to
    /// drive stream-safe operators itself. It has its own spill owner, so the
    /// operator's memory consumer is not shared with any driver; partition,
    /// lane and numbering bases are 0 and there are no pipeline dependencies.
    #[must_use]
    pub fn for_stream(
        query: Arc<QueryContext>,
        executor: Arc<dyn Executor>,
        op: OperatorId,
        name: &'static str,
    ) -> Self {
        Self::new(query, executor, SpillOwner::new(), op, name)
    }

    /// The same context for the epoch whose batch time is `micros` (since
    /// 1970, UTC): the clock of the epoch's expressions.
    #[must_use]
    pub fn with_epoch_time(mut self, micros: i64) -> Self {
        self.epoch_micros = Some(micros);
        self
    }

    /// The epoch's batch time (see [`with_epoch_time`](Self::with_epoch_time));
    /// `None` outside a streaming epoch.
    #[must_use]
    pub fn epoch_time(&self) -> Option<i64> {
        self.epoch_micros
    }

    /// The same context, keeping the task's bad records in `kept` instead of
    /// the query's: a streaming task stores its own with each epoch.
    #[must_use]
    pub fn with_bad_records(mut self, kept: Arc<BadRecords>) -> Self {
        charge_bad_records(&self.query.pool, &kept);
        self.bad_records = Some(kept);
        self
    }

    /// Where the task keeps the records `onBadRecord=dead_letter` leaves out;
    /// `None` when nothing stores them.
    #[must_use]
    pub fn bad_records(&self) -> Option<&Arc<BadRecords>> {
        self.bad_records
            .as_ref()
            .or_else(|| self.query.bad_records())
    }

    /// The same context for the driver of lane `lane` out of `lanes`.
    #[must_use]
    pub(crate) fn with_lane(mut self, lane: Option<Lane>) -> Self {
        self.lane = lane;
        self
    }

    /// This driver's [`Lane`](crate::Lane) when it is one of the logical
    /// partitions of its pipeline (`krishiv.deterministicOrder`, T094 G1, or
    /// a sink that keeps source order): a source then claims only the morsels
    /// dealt to it ([`MorselCursor::claim_for`](crate::MorselCursor::claim_for)).
    pub fn lane(&self) -> Option<Lane> {
        self.lane
    }

    /// The same context for the driver `partition` (its scheduler-assigned
    /// globally unique id within its pipeline group).
    #[must_use]
    pub(crate) fn with_partition(mut self, partition: u32) -> Self {
        self.partition = partition;
        self
    }

    #[must_use]
    pub(crate) fn with_partition_base(mut self, base: u32) -> Self {
        self.partition_base = base;
        self.numbering_base = base;
        self
    }

    /// The same context for an operator that numbers its input's
    /// partitions from `base` (see [`Self::numbering_base`]).
    #[must_use]
    pub(crate) fn with_numbering_base(mut self, base: u32) -> Self {
        self.numbering_base = base;
        self
    }

    /// The first partition id this operator numbers its input's partitions
    /// from: a partition (or split) id minus this is Spark's partition index
    /// of the operator's input, so a sample in a `UNION ALL` branch draws as
    /// the branch's own `SampleExec` does.
    pub(crate) fn numbering_base(&self) -> u32 {
        self.numbering_base
    }

    /// The first partition id of this driver's pipeline-group member: the
    /// partition a split-numbered source adds its split index to.
    pub fn partition_base(&self) -> u32 {
        self.partition_base
    }

    /// The driver's scheduler-assigned partition id (set when the driver is
    /// spawned; the first driver of a group reads 0).
    pub fn partition(&self) -> u32 {
        self.partition
    }

    /// The attempt of the task this driver runs in: its descriptor's
    /// ([`TaskSpec::attempt`]), 0 when the plan runs whole in one process.
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.query.attempt()
    }

    /// The attempt of the stage this driver's task belongs to
    /// ([`TaskSpec::stage_attempt`]), 0 when the plan runs whole.
    #[must_use]
    pub fn stage_attempt(&self) -> u32 {
        self.query.task().stage_attempt
    }

    /// [`Self::partition`] made unique over every task of the stage, for the
    /// names of what a driver writes: each task numbers its drivers from 0,
    /// so the driver's id alone repeats in every task. Equal to
    /// [`Self::partition`] when the plan runs whole.
    #[must_use]
    pub fn write_partition(&self) -> u64 {
        let task = self.query.task();
        // At most (2^32 - 1)^2 + 2^32 - 1, below 2^64.
        u64::from(self.partition) * u64::from(task.partitions) + u64::from(task.partition)
    }

    pub(crate) fn with_dependency(mut self, state: GlobalState) -> Self {
        self.dependency = Some(state);
        self
    }

    /// For a breaker's source side (in `Source::global_state`): the
    /// finalized global state of its sink side (see
    /// [`PipelineBuilder::set_breaker_source`](crate::PipelineBuilder::set_breaker_source)).
    /// A pipeline's sink sees the same state in `Sink::global_state` (from
    /// its group's first member, for a fan-in): a sink that continues the
    /// breaker's state adopts it (`aggregate/distinct.rs` `KeyFeed`).
    pub fn dependency(&self) -> Option<&GlobalState> {
        self.dependency.as_ref()
    }

    pub(crate) fn with_flush_below(mut self, flush_below: bool) -> Self {
        self.flush_below = flush_below;
        self
    }

    /// For a sink (in `Sink::global_state`): whether an operator of its
    /// pipeline (of any member, for a fan-in) has a flush phase
    /// ([`Operator::needs_flush`](crate::Operator::needs_flush)). Each
    /// driver then waits at that operator's barrier for every other driver
    /// before its `combine`: a sink whose driver waits in `sink` for what
    /// another driver holds until it combines would hang them both.
    pub fn flush_below(&self) -> bool {
        self.flush_below
    }

    pub(crate) fn with_second_dependency(mut self, state: GlobalState) -> Self {
        self.second_dependency = Some(state);
        self
    }

    /// For a source over two breakers (a sort-merge join), the second one's
    /// finalized global state (see
    /// [`PipelineBuilder::set_merge_source`](crate::PipelineBuilder::set_merge_source)).
    pub fn second_dependency(&self) -> Option<&GlobalState> {
        self.second_dependency.as_ref()
    }

    /// The query.
    pub fn query(&self) -> &Arc<QueryContext> {
        &self.query
    }

    /// The executor.
    pub fn executor(&self) -> &Arc<dyn Executor> {
        &self.executor
    }

    /// The driver count a source cuts its morsels for. Under `krishiv.deterministicOrder` it is
    /// a constant (the logical partitions), never the executor's thread count: which rows a
    /// morsel holds decides the result's bytes, and must not follow the machine (T094 G1).
    #[must_use]
    pub fn layout_parallelism(&self) -> usize {
        if self.query.config().deterministic_order {
            crate::runner::DETERMINISTIC_LOGICAL_PARTITIONS
        } else {
            self.executor.parallelism()
        }
    }

    /// Runs non-yielding work over ~1 ms on the bounded blocking pool and
    /// returns its result. Long closures check
    /// [`QueryContext::is_cancelled`] between chunks of ≤ 10 ms; the query
    /// does not end before its closures have.
    ///
    /// # Errors
    /// The closure's error, or `INTERNAL_ERROR` if it panicked.
    pub async fn run_blocking<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        self.blocking().run(f).await
    }

    /// The task's blocking pool as a handle that can outlive this context.
    #[must_use]
    pub fn blocking(&self) -> Blocking {
        Blocking {
            query: Arc::clone(&self.query),
            executor: Arc::clone(&self.executor),
            blocking_ns: Arc::clone(&self.blocking_ns),
        }
    }

    /// How long this context's [`run_blocking`](Self::run_blocking)
    /// closures have run so far (a closure counts once it returns).
    pub(crate) fn blocking_time(&self) -> Duration {
        Duration::from_nanos(self.blocking_ns.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// The counter [`run_blocking`](Self::run_blocking) adds to, for a
    /// source's state: `get_data` has no context, so a source that runs
    /// work on the blocking pool adds its run time here
    /// (`operators::sort::counted`) and the driver counts it as the
    /// source's compute, not as a wait.
    pub(crate) fn blocking_counter(&self) -> Arc<std::sync::atomic::AtomicU64> {
        Arc::clone(&self.blocking_ns)
    }

    /// The operator this context belongs to.
    pub fn op(&self) -> OperatorId {
        self.op
    }

    /// This operator's memory consumer in this driver, registered on first
    /// use with a spill signal of the driver's
    /// [`SpillOwner`](krishiv_memory::SpillOwner).
    pub fn consumer(&self) -> &MemoryHandle {
        self.memory.get_or_init(|| {
            let signal = self.owner.signal();
            let consumer = ConsumerHandle::register_counted(
                Arc::clone(self.query.pool()),
                self.name,
                Some(Arc::clone(&signal) as Arc<dyn krishiv_memory::Spillable>),
                self.query.spill_stats(self.op),
            );
            MemoryHandle { consumer, signal }
        })
    }

    /// A further consumer of this operator that never spills, for memory kept
    /// apart from the driver's consumer: grant credit is per consumer, so two
    /// merges on one would take each other's. It registers with a signal of
    /// the driver's owner that is dropped at once (no spillable bytes), so
    /// arbitration knows which driver it belongs to.
    pub(crate) fn register_plain_consumer(&self, name: &str) -> Arc<ConsumerHandle> {
        let signal = self.owner.signal();
        ConsumerHandle::register_counted(
            Arc::clone(self.query.pool()),
            name,
            Some(signal as Arc<dyn krishiv_memory::Spillable>),
            self.query.spill_stats(self.op),
        )
    }

    /// The consumer, if the operator registered one.
    pub(crate) fn registered(&self) -> Option<&MemoryHandle> {
        self.memory.get()
    }
}

/// One blocking closure or outliving task in flight (dropped with the
/// closure, or with the waiting future if the closure never started).
#[derive(Debug)]
pub struct InFlight(Arc<QueryContext>);

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.0.blocking.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.blocking_idle.notify();
        }
    }
}

/// One operator's memory consumer in one driver: the consumer (with its
/// grant credit) and its spill signal. Operators make their
/// [`Reservation`]s here and keep the signal's spillable bytes current.
#[derive(Debug)]
pub struct MemoryHandle {
    consumer: Arc<ConsumerHandle>,
    signal: Arc<SpillSignal>,
}

impl MemoryHandle {
    /// The consumer id.
    pub fn id(&self) -> ConsumerId {
        self.consumer.id()
    }

    /// An empty reservation that takes the driver's grant credit first
    /// (see `NeedMemory`) and keeps the consumer registered while it lives,
    /// even after it moves into a breaker's global state.
    pub fn reservation(&self) -> Reservation {
        self.consumer.reservation()
    }

    /// The spill signal: publish spillable bytes here.
    pub fn signal(&self) -> &Arc<SpillSignal> {
        &self.signal
    }

    /// A seat of this consumer in the query's cohort `name` (`None` outside a query): see
    /// [`ConsumerHandle::join_cohort`]. While it holds, another driver's arbitration round
    /// waits for this consumer's memory before it fails a request.
    #[must_use]
    pub fn join_cohort(&self, name: &'static str) -> Option<Seat> {
        self.consumer.join_cohort(name)
    }

    /// The retry a grant was for has ended (a stream task's barrier step, as the batch driver
    /// does): unused credit goes back to the pool.
    pub fn settle_grant(&self) {
        self.consumer.settle_grant();
    }

    pub(crate) fn consumer(&self) -> &Arc<ConsumerHandle> {
        &self.consumer
    }
}
