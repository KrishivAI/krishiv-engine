// SPDX-License-Identifier: Apache-2.0
//! `Source` / `Operator` / `Sink` (spec 13 §2, ADR 0006): DuckDB-style push
//! pipelines with per-driver local state and shared global state. A
//! pipeline breaker is the `Sink` of one pipeline and the `Source` of the
//! next.
//!
//! **Sync and bounded.** [`Operator::execute`] and [`Sink::sink`] do about a
//! millisecond of work or less and never await; the driver yields between
//! calls. On a failed `try_grow` they return `NeedMemory` with their state
//! unchanged, and the driver calls them again with the **same input** once
//! it has the memory (parked as grant credit, see
//! [`MemoryHandle::reservation`](crate::MemoryHandle::reservation)).
//! A batch is never half-applied.
//!
//! **Spill.** Operators that hold memory publish spillable bytes on their
//! [`MemoryHandle::signal`](crate::MemoryHandle::signal). The driver calls
//! `spill` on its own task when the arbitrator asks; only the owning driver
//! ever touches operator state (ADR 0007). `spill` runs between calls, not
//! only between inputs: at the boundary every 8 `HaveMoreOutput` calls for
//! one input, and while the driver waits for its source or a blocked sink.
//! State kept across `HaveMoreOutput` calls (a probe iterator) must survive
//! a spill. During `finalize` requests go to [`Sink::spill_global`].
//!
//! **Memory in global state.** Reserve in local state (through
//! `ctx.consumer()`), not in `global_state`: a consumer registered there is
//! never asked to spill. State moved into the global state by `combine`
//! stays accounted and is spillable during `finalize` via `spill_global`.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_io::FilterId;
use krishiv_types::batch::Batch;

use crate::context::TaskContext;
use crate::error::Result;

/// Per-driver state of an operator, owned by one driver.
pub type LocalState = Box<dyn Any + Send>;
/// Per-pipeline state shared by all drivers.
pub type GlobalState = Arc<dyn Any + Send + Sync>;

/// Produces the batches of a pipeline. Drivers claim morsels from the
/// global state (for example through a [`MorselCursor`](crate::MorselCursor)).
pub trait Source: Send + Sync {
    /// A name for metrics and memory consumers.
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
    /// Output schema.
    fn schema(&self) -> SchemaRef;
    /// Shared state, made once per pipeline run. A breaker's source side
    /// takes its sink side's finalized state from
    /// [`TaskContext::dependency`].
    ///
    /// # Errors
    /// Any error fails the query.
    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState>;
    /// How many drivers can usefully run at once (for example the morsel
    /// count). The pipeline runs `min(worker slots, this)` drivers. No
    /// default, so a scan cannot run serially by omission.
    fn max_parallelism(&self, global: &GlobalState) -> usize;
    /// How many logical partitions (T094 G1) this source can be split into
    /// under `krishiv.deterministicOrder`, or for a sink that keeps the source's
    /// order (Python map and eval nodes, `first`/`last`/`collect_list`
    /// aggregates): with `Some(n)` the pipeline may run
    /// `n` drivers, each reading only the morsels (or, for an order-keeping sink, the
    /// block of consecutive morsels) dealt to its lane
    /// ([`TaskContext::lane`], [`MorselCursor::claim_for`](crate::MorselCursor::claim_for)),
    /// so which rows a driver reads never depends on thread timing. `None`
    /// (the default): one driver, as today.
    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        let _ = global;
        None
    }
    /// How many partition ids the source's splits take in a `UNION ALL`
    /// numbering (Spark's `UnionRDD` offsets the next child by this child's
    /// partition count). Defaults to [`Self::max_parallelism`]: the slice or
    /// morsel count, which can exceed the drivers that run them.
    fn partitions(&self, global: &GlobalState) -> usize {
        self.max_parallelism(global)
    }
    /// Whether the source's output is Spark's `SinglePartition`: a `range`
    /// asking for one slice with at least one row, a global aggregate. A
    /// `UNION ALL` whose inputs all are runs them as one partition
    /// (`spark.sql.unionOutputPartitioning`, `numbering.rs`). Default `false`
    /// (Spark's `UnknownPartitioning`: a file scan, `VALUES`). Not mirrored
    /// yet: a sort's output, a breaker over an AQE-coalesced shuffle and a
    /// grouped aggregate over a one-partition input (no exchange in Spark:
    /// `(s1 EXCEPT ALL ..) UNION ALL (s2 EXCEPT ALL ..)` is spid 0), which
    /// Spark makes one partition.
    fn single_partition(&self, global: &GlobalState) -> bool {
        let _ = global;
        false
    }
    /// One driver's state.
    ///
    /// # Errors
    /// Any error fails the query.
    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState>;
    /// The next batch, or `None` when no morsel is left. Awaits I/O on the
    /// I/O runtime; never blocks a worker thread (E01/E08).
    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>>;
    /// Morsels this driver claimed so far. Sources own the morsel
    /// boundaries, so they count them; the driver reads this once, when it
    /// ends, into [`OperatorMetrics::morsels`](crate::OperatorMetrics::morsels).
    /// Default: not counted.
    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        let _ = local;
        0
    }
    /// Whether [`position`](Self::position) reports where the source's
    /// batches come from, so the result can keep their order. Default: no.
    fn reports_positions(&self) -> bool {
        false
    }
    /// The claim ordinal ([`MorselCursor::claim_ordered`](crate::MorselCursor::claim_ordered))
    /// of the morsel this driver's last batch came from: batches of a lower
    /// ordinal come first in the source's order (Spark's partition order).
    /// `None` before the first claim, or for a source without an order.
    fn position(&self, local: &LocalState) -> Option<u64> {
        let _ = local;
        None
    }
    /// The driver waits for an ordered result's turn ([`Sink::waits_on_turn`])
    /// (`parked`), or goes on after that wait. A source holding memory other
    /// drivers' sources may wait for (a file scan's decode share,
    /// [`krishiv_io::ScanGate`]) lets the driver whose turn it is stop
    /// waiting for it meanwhile: that driver may be the one this wait is for.
    /// Default: nothing.
    fn parked(&self, local: &LocalState, parked: bool) {
        let _ = (local, parked);
    }
    /// The driver's turn in an ordered result ([`Sink::scan_turn`]), set
    /// once before its first batch: a source that waits for memory other
    /// drivers' sources hold passes their parked shares only while it is on.
    /// A source that waits for memory between a claim and its first batch
    /// reports each claim through `claims` before it waits, so the turn is
    /// the claimed morsel's, not the last one's. Default: ignored.
    fn set_turn(
        &self,
        local: &mut LocalState,
        turn: Arc<krishiv_io::ScanTurn>,
        claims: ClaimReport,
    ) {
        let _ = (local, turn, claims);
    }
    /// The runtime filters this source applies: the pipeline starts after
    /// the pipelines that publish them, where the dependencies allow it.
    /// Default: none.
    fn runtime_filters(&self) -> Vec<FilterId> {
        Vec::new()
    }
    /// Takes the Spark dynamic partition pruning mark off filter `id`
    /// (design `0.4-VS1-variant-shredding.md` §4 item 2 (c)): the runner
    /// calls it when this source's pipeline does not wait for the filter's
    /// publisher, so the filter is treated as absent where only marked
    /// filters may prune. Default: nothing marked, nothing to do.
    fn unmark_spark_dpp(&self, id: FilterId) {
        let _ = id;
    }
    /// Source-specific `EXPLAIN ANALYZE` counters (name, value), read once
    /// the pipeline ended. Default: none.
    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        Vec::new()
    }
}

/// What [`Operator::execute`] did with its input.
#[derive(Debug)]
pub enum OperatorOutput {
    /// Done with this input; maybe one output batch.
    NeedMoreInput(Option<Batch>),
    /// One output batch; call `execute` again with the same input.
    HaveMoreOutput(Batch),
    /// `try_grow` failed and the state is unchanged, or the operator
    /// records that it has taken the input already (the window's refused
    /// flush): the driver reserves `bytes` and calls `execute` again with
    /// the same input. A batch is still never half-applied.
    NeedMemory {
        /// Bytes the operator could not reserve.
        bytes: usize,
    },
    /// The operator needs no more input (a streaming `LIMIT`): the driver
    /// pushes the batch, if any, downstream and stops feeding this
    /// operator and everything upstream of it.
    Finished(Option<Batch>),
}

/// What [`Operator::flush`] produced.
#[derive(Debug)]
pub enum FlushOutput {
    /// One output batch; call `flush` again.
    Batch(Batch),
    /// No output from this step (it read or built state); call `flush` again.
    Continue,
    /// Nothing left to flush.
    Done,
    /// The step needs `bytes` more memory and has a fallback if it cannot
    /// have them (a grace hash join partition that does not fit is
    /// repartitioned instead). The driver reserves them the cooperative
    /// way without aborting any query (its own consumers spill first, then
    /// other drivers' are asked to), parks what it got as the consumer's
    /// grant credit and calls `flush` again: the operator finds the bytes
    /// as credit, or no new credit if they could not be had. Credit is the
    /// operator's to use and to return
    /// ([`ConsumerHandle::release_credit`](krishiv_memory::ConsumerHandle::release_credit)).
    NeedMemory {
        /// Bytes to reserve.
        bytes: usize,
    },
}

/// A streaming operator in the middle of a pipeline.
pub trait Operator: Send + Sync {
    /// A name for metrics and memory consumers.
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
    /// Output schema.
    fn schema(&self) -> SchemaRef;
    /// One driver's state.
    ///
    /// # Errors
    /// Any error fails the query.
    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState>;
    /// CPU-bound and bounded (≈ ≤ 1 ms per call). Reserves memory with
    /// `try_grow` before allocating; never awaits.
    ///
    /// # Errors
    /// Any error fails the query.
    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput>;
    /// Frees at least `target` bytes if it can, on the owning driver at a
    /// batch boundary; returns the bytes freed. Default: not spillable.
    ///
    /// # Errors
    /// Any error fails the query.
    fn spill<'a>(
        &'a self,
        local: &'a mut LocalState,
        target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        let _ = (local, target, ctx);
        Box::pin(async { Ok(0) })
    }
    /// Called once no more input will arrive (the driver's source is
    /// exhausted, or an operator upstream returned `Finished`; not when one
    /// downstream did), repeatedly until it returns `None`: one buffered
    /// output batch per call, pushed on through the operators after it
    /// (DuckDB's `FinalExecute`; a partial aggregate flushes its table).
    /// Sync and bounded like `execute`; it cannot ask for memory, so
    /// buffered output must already be reserved. Default: nothing buffered.
    ///
    /// # Errors
    /// Any error fails the query.
    fn finish(&self, local: &mut LocalState) -> Result<Option<Batch>> {
        let _ = local;
        Ok(None)
    }
    /// Operator-specific `EXPLAIN ANALYZE` counters (name, value), read
    /// once when the query ends. Default: none.
    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        Vec::new()
    }
    /// Whether the operator's output for a batch depends only on that batch and its own
    /// driver's state, never on what other drivers did or when (no shared counter, no
    /// arrival-order effect). Under `krishiv.deterministicOrder` a pipeline splits into lanes
    /// only if every operator says so (T094 G1, review M2). Default `false`: one driver, so
    /// no operator is wrong by omission.
    fn lane_safe(&self) -> bool {
        false
    }
    /// Whether the driver may join this operator's small input batches into
    /// batches of about `krishiv.exec.batchSize` rows, in a pipeline whose
    /// sink [allows it](Sink::coalesce_input) (Polars item 2, J1). Say yes
    /// only if the operator's output rows depend on neither its input's
    /// batch boundaries nor when its rows arrive; their order may follow the
    /// batches only where Spark leaves it unspecified (a left outer hash
    /// join's unmatched rows come after each batch's matches). An operator
    /// that evaluates expressions which can fail (ANSI) then also evaluates
    /// up to a joined batch of rows that a limit above it would have cut:
    /// prefer `false` unless its per-batch cost is worth that. The joined
    /// batches keep the row order and one scan split each; the
    /// driver hands every row on before the operator's
    /// [`finish`](Self::finish). Default `false`.
    fn coalesce_input(&self) -> bool {
        false
    }
    /// Whether the operator has work left that needs **every** driver's
    /// input first (a hash join's spilled partitions). If so, after
    /// [`finish`](Self::finish) a driver calls [`end_input`](Self::end_input),
    /// waits until every driver of the pipeline has (a barrier), then calls
    /// [`flush`](Self::flush) until `Done`, pushing each batch downstream.
    /// Drivers flush in parallel, so the operator shares out the work
    /// itself. Default: `false`.
    fn needs_flush(&self) -> bool {
        false
    }
    /// Whether the operator's output keeps its input's Spark partitioning
    /// (`ProjectExec`, `FilterExec`, `SampleExec`, `GenerateExec` (also
    /// `ReplicateRows`, planned as one), and a
    /// `LIMIT` over one partition), so a `SinglePartition` input stays one
    /// (see [`Source::single_partition`]). Default `false`. Not mirrored
    /// yet: Spark's `GlobalLimitExec` is one partition over any input;
    /// Krishiv's `LIMIT` keeps its input's partitions.
    fn keeps_partitioning(&self) -> bool {
        false
    }
    /// Whether the operator may run inside a streaming query (0.4 S0 §3.1):
    /// stateless and reusable across epochs, so the same instance sees the
    /// rows of every epoch. Default `false`; the streaming planner refuses
    /// an operator that says no.
    fn stream_safe(&self) -> bool {
        false
    }
    /// This driver's input ended: publish what [`flush`](Self::flush) needs
    /// from the local state (before the barrier; may await I/O and
    /// [`TaskContext::run_blocking`]).
    ///
    /// # Errors
    /// Any error fails the query.
    fn end_input<'a>(
        &'a self,
        local: &'a mut LocalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (local, ctx);
        Box::pin(async { Ok(()) })
    }
    /// One bounded step of the work left after every driver's input ended.
    /// May await I/O and [`TaskContext::run_blocking`]; the driver checks
    /// cancellation, aborts and spill requests between steps.
    ///
    /// # Errors
    /// Any error fails the query.
    fn flush<'a>(
        &'a self,
        local: &'a mut LocalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<FlushOutput>> {
        let _ = (local, ctx);
        Box::pin(async { Ok(FlushOutput::Done) })
    }
}

/// What [`Sink::sink`] did with its input.
pub enum SinkStatus {
    /// Input consumed; send more.
    NeedMoreInput,
    /// Input consumed; the sink needs no more (a `LIMIT` reached): the
    /// driver stops pulling its source.
    Finished,
    /// `try_grow` failed and the state is unchanged: the driver reserves
    /// `bytes` and passes the same batch again.
    NeedMemory {
        /// Bytes the sink could not reserve.
        bytes: usize,
    },
    /// Input consumed, but the sink is full (the bounded result channel):
    /// the driver awaits this future before pushing the next batch.
    Blocked(BoxFuture<'static, ()>),
}

impl fmt::Debug for SinkStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NeedMoreInput => f.write_str("NeedMoreInput"),
            Self::Finished => f.write_str("Finished"),
            Self::NeedMemory { bytes } => {
                f.debug_struct("NeedMemory").field("bytes", bytes).finish()
            }
            Self::Blocked(_) => f.write_str("Blocked"),
        }
    }
}

/// The end of a pipeline: a pipeline breaker (join build, aggregate, sort),
/// or the query's result.
pub trait Sink: Send + Sync {
    /// A name for metrics and memory consumers.
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
    /// The runtime filters this sink publishes when it finalizes that are
    /// worth a scan's wait (`runner.rs`, `with_filter_order`). Default: none.
    fn published_filters(&self) -> Vec<FilterId> {
        Vec::new()
    }
    /// Shared state, made once per pipeline run. When the pipeline's source
    /// reads a breaker, `ctx.dependency()` holds that breaker's finalized
    /// state, as for the source: a sink that continues it adopts it
    /// (`aggregate/distinct.rs` `KeyFeed`); other sinks ignore it.
    ///
    /// # Errors
    /// Any error fails the query.
    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState>;
    /// One driver's state.
    ///
    /// # Errors
    /// Any error fails the query.
    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState>;
    /// Consumes one batch. Sync and bounded, like [`Operator::execute`].
    ///
    /// # Errors
    /// Any error fails the query.
    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> Result<SinkStatus>;
    /// Whether the driver may join this sink's small input batches, and
    /// those of the operators of its pipeline that
    /// [ask for it](Operator::coalesce_input), into batches of about
    /// `krishiv.exec.batchSize` rows (`krishiv.exec.coalesceInput`; Polars
    /// item 2, J1). Say yes only if the sink's result depends on neither
    /// its batches' boundaries nor the source positions it is told
    /// ([`position`](Self::position)), and on its rows' order only where
    /// Spark leaves that unspecified: buffered rows reach it after positions
    /// reported later, and an operator that allows joining may order its
    /// output by the batches. Rows keep their order within a driver,
    /// only unweighted rows of one scan split are joined, and a sink that
    /// says yes gets every row before its `combine`. Default `false`.
    fn coalesce_input(&self) -> bool {
        false
    }
    /// Whether a driver's state may come to allow joining its input
    /// although [`coalesce_input`](Self::coalesce_input) says no (a
    /// sorted-runs aggregate whose driver leaves the run path). Asked once
    /// per driver; if so, the driver asks
    /// [`coalesce_input_now`](Self::coalesce_input_now) after each batch the
    /// sink took. Default `false`.
    fn may_coalesce_later(&self) -> bool {
        false
    }
    /// Whether this driver's state `l` now allows joining its input, on the
    /// terms of [`coalesce_input`](Self::coalesce_input), for the rest of
    /// the driver's input (once `true`, it stays so). Default `false`.
    fn coalesce_input_now(&self, _l: &LocalState) -> bool {
        false
    }
    /// Whether this sink may be fed by several logical-partition drivers
    /// under `krishiv.deterministicOrder` (T094 G1): its `sink` touches only
    /// the driver's own local state (or the result sink's ordered slots), and
    /// its `combine` and `finalize` give the same result when the drivers
    /// combine in partition order. Default `false`: one driver, as today.
    fn lane_safe(&self) -> bool {
        false
    }
    /// Whether what the sink hands on depends on the order of its input rows
    /// the way Spark's does (a `mapInPandas`, an order-dependent aggregate):
    /// the rows of each input partition together, the partitions in order.
    /// Its pipeline then runs as logical partitions that each read one block
    /// of consecutive morsels ([`Lane::contiguous`](crate::Lane)), also
    /// without `krishiv.deterministicOrder`, where the source can be split
    /// and every operator is lane safe; the sink must be
    /// [lane safe](Self::lane_safe) and order its drivers' results by
    /// [`TaskContext::partition`]. Default `false`: drivers claim morsels as
    /// they come.
    fn keeps_source_order(&self) -> bool {
        false
    }
    /// Whether `combine` may run in any lane order. The result sink's `combine` only marks
    /// the lane ended, which releases batches other lanes hold back; making it wait for
    /// lower lanes could deadlock (an exhausted lane parked behind a lane that is blocked on
    /// the holdback limit). Default `false`: lanes combine in order.
    fn combine_unordered(&self) -> bool {
        false
    }
    /// Merges one driver's state into the global state, once per driver
    /// after its source is exhausted. Under `krishiv.deterministicOrder`
    /// with logical partitions the drivers call it in partition order.
    ///
    /// # Errors
    /// Any error fails the query.
    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()>;
    /// Before any driver starts: the drivers `partitions` of fan-in member
    /// `member` (0 without a fan-in) read an ordered source
    /// ([`Source::reports_positions`]) and will report each new
    /// [`position`](Self::position). A sink that keeps its input order
    /// (the query's result) orders their batches by `(member, position)`.
    /// Default: ignored.
    fn expect_ordered(&self, global: &GlobalState, member: u32, partitions: std::ops::Range<u32>) {
        let _ = (global, member, partitions);
    }
    /// Before any driver starts: whether this sink's whole input is one
    /// partition in Spark ([`Source::single_partition`], seen through the
    /// operators and unions below; `numbering.rs`). Default: ignored.
    fn expect_single_partition(&self, single: bool) {
        let _ = single;
    }
    /// This driver's next batches come from the morsel at claim ordinal
    /// `position` of its source (reported before the morsel's first batch).
    /// Default: ignored.
    fn position(&self, local: &mut LocalState, global: &GlobalState, position: u64) {
        let _ = (local, global, position);
    }
    /// A source claimed the morsel at ordinal `position` for the driver of
    /// `partition` (`ClaimReport`); its first batch has not come yet.
    /// Default: ignored.
    fn claimed(&self, global: &GlobalState, partition: u32, position: u64) {
        let _ = (global, partition, position);
    }
    /// The flag that is on while this driver holds the smallest key of an
    /// ordered result ([`expect_ordered`](Self::expect_ordered)), for its
    /// source ([`Source::set_turn`]). Default: none.
    fn scan_turn(&self, local: &LocalState) -> Option<Arc<krishiv_io::ScanTurn>> {
        let _ = local;
        None
    }
    /// Whether the last [`SinkStatus::Blocked`] this driver's `sink` returned
    /// waits for another driver of the pipeline (an ordered result's turn),
    /// so the driver parks its source ([`Source::parked`]); a full channel or
    /// a writer's backlog does not. Default: `false`.
    fn waits_on_turn(&self, local: &LocalState) -> bool {
        let _ = local;
        false
    }
    /// Runs once per pipeline run, on the last driver to combine. May exceed
    /// 1 ms (hash-table build, sort-run merge): chunk the work with yields
    /// or run it through [`TaskContext::run_blocking`], checking
    /// cancellation and the spill flag between chunks.
    ///
    /// # Errors
    /// Any error fails the query.
    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>>;
    /// As [`Operator::spill`]. Default: not spillable.
    ///
    /// # Errors
    /// Any error fails the query.
    fn spill<'a>(
        &'a self,
        local: &'a mut LocalState,
        target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        let _ = (local, target, ctx);
        Box::pin(async { Ok(0) })
    }
    /// Frees at least `target` bytes of the **global** state if it can,
    /// while `finalize` runs (the last driver's consumer was asked to spill
    /// after its local state was combined). Runs on the finalizing driver
    /// between the polls of `finalize`, so `finalize` must leave the global
    /// state consistent at every await. Default: not spillable.
    ///
    /// # Errors
    /// Any error fails the query.
    fn spill_global<'a>(
        &'a self,
        global: &'a GlobalState,
        target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        let _ = (global, target, ctx);
        Box::pin(async { Ok(0) })
    }
    /// As [`Operator::extra_metrics`].
    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        Vec::new()
    }
}

/// How a source tells its pipeline's sink that it claimed a morsel
/// ([`Sink::claimed`]), before the morsel's first batch: an ordered result
/// then moves the driver's turn at the claim (MEM-HANG review of
/// 1f31ca8de), not after a batch the scan waited for with a stale turn.
#[derive(Clone)]
pub struct ClaimReport {
    sink: Arc<dyn Sink>,
    global: GlobalState,
    partition: u32,
}

impl std::fmt::Debug for ClaimReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaimReport")
            .field("sink", &self.sink.name())
            .field("partition", &self.partition)
            .finish()
    }
}

impl ClaimReport {
    /// The report of the driver of `partition` to `sink`.
    #[must_use]
    pub fn new(sink: Arc<dyn Sink>, global: GlobalState, partition: u32) -> Self {
        Self {
            sink,
            global,
            partition,
        }
    }

    /// The driver claimed the morsel at ordinal `position`.
    pub fn claimed(&self, position: u64) {
        self.sink.claimed(&self.global, self.partition, position);
    }
}
