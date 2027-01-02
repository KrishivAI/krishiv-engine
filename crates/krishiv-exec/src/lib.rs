// SPDX-License-Identifier: Apache-2.0
//! Batch execution engine (layer L4): push-based pipelines over morsels on
//! the Tokio executor (ADR 0006, 0007; spec 13 §2, §4).
//!
//! # Model
//! - **Operators** ([`Source`] → [`Operator`]* → [`Sink`]) are DuckDB-style:
//!   per-driver local state, per-pipeline global state, `combine` per
//!   driver and `finalize` once. `execute`/`sink` are sync and bounded
//!   (≈ ≤ 1 ms); sources and `finalize` are async.
//! - **Pipelines** are split at breakers by the [`PipelineBuilder`] from an
//!   [`ExecNode`] plan; a pipeline starts once the pipelines it depends on
//!   (join build, aggregate, sort) have finalized.
//! - **Drivers**: each pipeline runs `min(worker slots, morsels)` async
//!   drivers on the [`Executor`]; they claim morsels from the source's
//!   shared cursor ([`MorselCursor`]), so load balances by pulling. A driver
//!   yields after every source batch and every 8 `HaveMoreOutput` loops;
//!   longer non-yielding work goes through
//!   [`TaskContext::run_blocking`]. A stall
//!   detector times every driver poll.
//! - **Batch boundaries** are the only pause points: the driver checks the
//!   memory arbitrator's abort, the query's cancellation and its spill
//!   requests there, and on `NeedMemory` reserves outside the operator, then
//!   retries the same input with the bytes parked as grant credit.
//! - **Cancellation and errors**: every await races the query's
//!   cancellation; the first error wins and cancels (and aborts) the rest; a
//!   panic fails only its own query; dropping the result stream cancels.
//!   Memory is released by RAII on every path.
//!
//! ```
//! use std::sync::Arc;
//!
//! use futures::StreamExt;
//! use krishiv_exec::testing::{Filter, Pipe, RangeSource, Scan};
//! use krishiv_exec::{
//!     ExecConfig, ExecutorConfig, QueryContext, QueryId, QueryRunner, TokioExecutor,
//!     WorkloadClass,
//! };
//! use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
//!
//! let executor = TokioExecutor::new(&ExecutorConfig::default())?;
//! let runner = QueryRunner::new(executor);
//! let root = TreePool::new(&MemoryConfig::default());
//! let query = QueryContext::new(
//!     QueryId(1),
//!     WorkloadClass::Interactive,
//!     ExecConfig::default(),
//!     root.child("q1", None),
//! );
//! let scan = Arc::new(Scan(RangeSource::new(10_000)));
//! let plan = Arc::new(Pipe(scan, Filter::new(|v| v % 2 == 0)));
//! let caller = tokio::runtime::Builder::new_current_thread().build().map_err(|e| e.to_string())?;
//! let rows = caller.block_on(async {
//!     let mut stream = runner.execute(plan, Arc::clone(&query)).await?;
//!     let mut rows = 0;
//!     while let Some(batch) = stream.next().await {
//!         rows += batch?.num_rows();
//!     }
//!     query.finished().await;
//!     Ok::<_, krishiv_common::error::KrishivError>(rows)
//! })?;
//! assert_eq!(rows, 5_000);
//! assert_eq!(root.reserved(), 0);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![forbid(unsafe_code)]
// Yield discipline (P2-T061): no blocking calls on compute workers. The
// banned paths live in the workspace `clippy.toml`; the textual backstop is
// `xtask source-guard`. Deliberate blocking-pool use carries
// `#[expect(clippy::disallowed_methods, reason = "...")]`.
#![deny(clippy::disallowed_methods)]

pub mod aggregate;
mod cancel;
pub mod carrier;
pub mod change_source;
mod channel;
mod cohort;
pub mod connector;
pub mod console;
mod context;
mod cores;
mod driver;
mod error;
pub mod exchange;
mod exchange_stats;
mod executor;
pub mod files;
pub mod hash;
pub mod idle;
mod input_coalesce;
// 0.4 M1 (design `0.4-M1-incrementalization` §2): incremental view maintenance state that exec owns
// (the invertible aggregate state `IncAggregateOp` in krishiv-stream wraps).
pub mod ivm;
mod join;
mod kept;
mod loops;
mod map_keys;
mod metrics;
mod morsel;
pub mod mv_table;
mod numbering;
mod operator;
mod operators;
mod ordered;
mod output_spill;
pub mod physical;
mod pipeline;
pub mod planner;
pub mod profile;
pub mod python_eval;
pub mod python_relation;
pub mod python_udtf;
pub mod result_ipc;
// Row layout (P2-T157): the join's key index (P2-T158) and the aggregate's
// row tables (P2-T159); the key-page prototypes inside stay behind the
// `row-table-prototype` feature.
pub mod rows;
mod runner;
pub(crate) mod shared;
mod sync;
pub mod testing;
pub mod values;
mod views;
pub mod window;

pub use cancel::CancellationToken;
pub use console::maybe_init_tokio_console;
pub use context::{
    Blocking, DEFAULT_BATCH_SIZE, DEFAULT_MORSEL_ROWS, ExecConfig, InFlight, LiveCounters,
    MemoryHandle, OperatorId, QueryContext, QueryId, TaskContext,
};
pub use cores::{CappedExecutor, CoreBudget};
pub use error::Result;
pub use exchange_stats::{EXCHANGE_HLL_BITS, ExchangeStats, PartitionStats};
pub use executor::{
    Executor, ExecutorConfig, TaskHandle, TokioClock, TokioExecutor, WorkloadClass,
};
pub use idle::{QueryRun, queries_running, query_run};
pub use join::{
    AsOfChecks, AsOfDistance, AsOfMergeDirection, AsOfMergeSpec, AsOfSortColumns, BroadcastKey,
    BroadcastTables, HashJoin, HashJoinNode, JoinRuntimeFilter, JoinSpec, JoinType, MarksPublisher,
    NestedLoopJoin, NestedLoopJoinNode, NestedLoopSpec, SharedBuildJoinNode, SkewSplit,
    SortMergeJoin, SortMergeJoinNode, merge_join_supported, skew_split_sides,
};
pub use kept::{Kept, inherit, keeping, kept};
pub use metrics::prometheus;
pub use metrics::registry::{
    AUTH_METHOD_LABEL, BUCKETS, CACHE_LABEL, CATALOGUE, CLASS_LABEL, CounterSample,
    ERROR_CLASS_LABEL, FLIGHT_SQL_COMMAND_LABEL, GIT_SHA_LABEL, GaugeSample, HistogramBucket,
    HistogramSample, LABEL_ALLOWLIST, LabelDef, MAX_ERROR_CLASS_VALUES, MetricDef, MetricDict,
    MetricKind, MetricSource, MetricsRegistry, MetricsSnapshot, OP_LABEL, OTHER_ERROR_CLASS,
    OUTCOME_LABEL, PRIVILEGE_LABEL, QueryOutcome, STATUS_LABEL, STORE_KIND_LABEL, SURFACE_LABEL,
    Status, VERSION_LABEL, cpu_secs, output_rows, scan_rows, spill_bytes, spill_files,
};
pub use metrics::{
    DriverStats, ExtraMetrics, Metric, OperatorEntry, OperatorMetrics, OperatorRole,
    PipelineMetrics, QueryMemory, QueryMetrics,
};
pub use morsel::{Lane, MorselCursor};
pub use operator::{
    FlushOutput, GlobalState, LocalState, Operator, OperatorOutput, Sink, SinkStatus, Source,
};
pub use operators::{
    ApproxOptions, BoundScan, BoundScanId, BoundsRefusal, DEFAULT_MAX_MERGE_FAN_IN, DecidedScan,
    ExecutionReads, Expand, FetchSlot, FileScan, FileScanMetrics, FileScanSource, FileSelections,
    FileWrite, FileWriteSink, Filter, FilterPushdown, FnPredicate, Generate, LateFetch, Limit,
    METADATA_COLUMN, MemoryScan, NullOf, OfferedConjunct, PartitionedRead, PartitionedScan,
    PathRoots, Predicate, Project, ProjectItem, PushedFilter, ROW_FILE_COLUMN, ROW_POSITION_COLUMN,
    RankOrder, ReplicateRows, RowStageSettings, RuntimeFilters, Sample, ScalarExpr, ScanDecision,
    ScanPushdown, ScanPushdowns, Sort, SortKey, SortMetrics, SortedBounds, SortedBoundsTarget,
    SourceConjunct, SourceFilter, SourceRows, SpilledScan, TakeRows, TopN, UnionAlign,
    VectorMetric, VectorTopK, VectorTopKSupport,
};
pub use pipeline::{ExecNode, PipelineBuilder};
pub use runner::{QueryRunner, Scheduler};

#[cfg(all(test, not(loom)))]
mod tests;

#[cfg(all(test, loom))]
mod loom_model;
