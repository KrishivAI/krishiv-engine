// SPDX-License-Identifier: Apache-2.0
//! The aggregation breaker: per-driver tables, spill runs, and the
//! finalize-time merge (in memory, or partition by partition from disk).
//!
//! # Spill
//! A driver asked to spill writes its table as one *run*: partial states in
//! one file per hash partition (level 0), and starts a new table. `finalize`
//! then has in-memory tables and runs:
//! - **No runs:** the tables merge into the largest one, a chunk of groups
//!   per step, and each merged table is freed. If memory runs out (or a
//!   spill request arrives) midway, everything left is spilled to runs.
//! - **Runs:** each partition is a *task*: its files merge into one table,
//!   whose results go to an output spill file of its own. Tasks run in
//!   parallel on the blocking pool ([`disk`]). A task whose table does not
//!   fit is split: the table and the rest of its input are re-partitioned by
//!   the next hash bits into new tasks (up to `max_level` of the runs'
//!   width: level 0 is 8 to 64 partitions by the parallelism, `disk.rs`).
//!
//! `finalize` keeps all of this in the global state between steps and
//! yields after each, so [`Sink::spill_global`] can free memory at any
//! await. Whole-table writes run on the blocking pool.
//!
//! An in-memory result stays spillable until read: it is charged to a
//! consumer of its own whose hook writes the chunks no reader has claimed
//! to an output file ([`crate::output_spill`]), and its tables go once the
//! last chunk's reader is done with them.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock, Weak};

use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, UnableToAcquireMemory};
use krishiv_memory::{
    ConsumerHandle, Reservation, SpillError, SpillFile, SpillReader, SpillScope, SpillSignal,
    SpillWriter,
};
use krishiv_types::batch::{Batch, Weights};

use super::distinct::PairCounts;
use super::rowtable::{Mode, PARTS, RowTable, WIDEN_GROUPS};
use super::table::{AggCore, AggTable, Table};
use super::{AggregateSpec, observes_order, shows_input_order, unsupported};
use crate::ExchangeStats;
use crate::context::{QueryContext, TaskContext};
use crate::error::{Result, cancelled, internal};
use crate::executor::{Executor, run_blocking};
use crate::hash::{HashSeed, ProbeTotals, capped_level0_bits, max_level};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus, Source};
use crate::output_spill::{OutputSpill, SpillUnread, Unfinished, refused};
use crate::sync::{Event, Mutex, lock};
pub(super) use counting::set_pair_counter;
use held::{
    LentHeadroom, charged_to_writer, lend_headroom, regrow, reserve_shortfall, reserve_to,
    shrink_to, take_bytes,
};
use runs::tasks_of;
pub(crate) use sorted_runs::SortedRuns;

mod admission;
mod chunking;
mod combined;
mod counting;
mod disk;
mod held;
mod metrics;
mod parallel;
mod parts;
mod runs;
mod sorted_runs;
mod states;
use chunking::{chunks, out_chunk, row_chunks, spill_chunk};
#[cfg(test)]
pub(super) use parts::{HANDBACKS, PANICS};

/// Groups per state batch when spilling and merging (one finalize step).
const CHUNK: usize = 1024;
/// Memory a spillable table keeps reserved for the scratch of spill I/O:
/// one write of a [`chunking::SPILL_FRAME`] batch
/// ([`krishiv_memory::SpillWriter::scratch_bound`], about 156 KiB; a
/// compressed write's scratch is about four times the batch plus a 64 KiB
/// buffer). A table of more than 16 state columns (32 IPC buffers,
/// `SpillWriter::BOUND_BUFFERS`) needs about 142 bytes a buffer more, which
/// its writes take from the pool's spill-scratch floor.
pub(crate) const HEADROOM: usize =
    krishiv_memory::SpillWriter::scratch_bound(chunking::SPILL_FRAME);
/// Fewest rows of an input batch applied at once: a batch whose worst case
/// (every row a new group) the pool refuses is applied in halves down to
/// this size, so a driver's reservation is a slice's worst case, not a
/// whole batch's.
const MIN_SLICE_ROWS: usize = 256;

/// `EXPLAIN ANALYZE` counters of one aggregate, also reported through
/// [`Sink::extra_metrics`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AggregateMetrics {
    /// Groups emitted.
    pub groups: u64,
    /// Spill runs written (per-driver spills, finalize-time spills, splits).
    pub spill_runs: u64,
    /// Spill files written (runs, splits and the output).
    pub spill_files: u64,
    /// Bytes written to spill files.
    pub spill_bytes: u64,
    /// Partitions split again because they did not fit.
    pub repartitions: u64,
}

#[derive(Debug, Default)]
struct Counters {
    groups: AtomicU64,
    /// Distinct keys of the tables the output came from.
    hash_entries: AtomicU64,
    /// Their buckets.
    hash_buckets: AtomicU64,
    probes: Arc<ProbeTotals>,
    spill_runs: AtomicU64,
    spill_files: AtomicU64,
    spill_bytes: AtomicU64,
    repartitions: AtomicU64,
    /// Row tables were used (`krishiv.exec.agg.rowLayout`): their counters
    /// below are reported.
    row_layout: std::sync::atomic::AtomicBool,
    /// Times a thread-local row table's fixed index was cleared when full.
    row_abandons: Arc<AtomicU64>,
    /// Reallocations of the tables' hash indexes (every table, local and
    /// final).
    resizes: Arc<AtomicU64>,
    /// Partition tasks of the row tables' final phase.
    row_final_tasks: AtomicU64,
    /// Thread-local row tables widened while their input was still folded.
    row_widens_early: AtomicU64,
    /// Thread-local row tables widened when their input ended (or in the
    /// final phase, to match another table's width).
    row_widens_late: AtomicU64,
    /// Rows the widenings copied.
    row_widened_rows: AtomicU64,
    /// Final-phase tasks whose presizing from the estimate grew their row
    /// pages or accumulators (counted once per task, even when the task stalls
    /// and runs again).
    row_final_presized: AtomicU64,
    /// Final phases that moved to disk (out of memory, or a spill request).
    row_final_spills: AtomicU64,
    /// Times the final phase wrote its finished partitions' groups to the
    /// output file to free memory.
    row_final_flushes: AtomicU64,
    /// Partition tasks of the disk phase (splits' children included).
    disk_tasks: AtomicU64,
    /// Most disk tasks running at once.
    disk_peak: AtomicU64,
    /// Most threads that wrote spill runs at once: one run's partition
    /// files (`sink/parts.rs`), or the final phase's task runs
    /// (`sink/parallel.rs`). Reported as `spill_writers` when above 1.
    spill_writers: AtomicU64,
    /// Work an extra writer handed back for want of scratch: a partition of
    /// one run (`sink/parts.rs`, written by the calling thread) or a
    /// final-phase task with the files it finished (`sink/parallel.rs`,
    /// resumed by the next writer). Reported as `spill_handbacks` when set.
    spill_handbacks: AtomicU64,
    /// Final-phase task runs an extra writer finished (`sink/parallel.rs`).
    /// Reported as `spill_helper_runs` when set.
    spill_helper_runs: AtomicU64,
    /// Nanoseconds writers spent writing spill runs (`write_parts`, and
    /// each writer's time on a run of `write_run_sources`), summed over
    /// writers: with several writing at once it can exceed the elapsed
    /// time. Reported as `spill_write_ns` when set.
    spill_write_ns: AtomicU64,
    /// The longest single write attempt on a run (a whole run, or one
    /// writer's share of a resumed one), in nanoseconds. Reported as
    /// `spill_write_max_ns` when set.
    spill_write_max_ns: AtomicU64,
    /// Times a disk task was refused memory while others ran (it waited);
    /// a task refused several times counts each time, so this counts
    /// stalls, not tasks (review m5). Reported as `disk_stalls`.
    disk_stalls: AtomicU64,
    /// Tests: merged disk tasks run to write their groups on a spill
    /// request instead of being split (review M2).
    #[cfg(test)]
    disk_merged_runs: AtomicU64,
    /// Tests: disk jobs on the blocking pool now (`+1` a task, `+SPLIT` a
    /// split), and the splits that started beside another job.
    #[cfg(test)]
    disk_active: AtomicUsize,
    #[cfg(test)]
    disk_split_overlaps: AtomicU64,
}

fn bump(c: &AtomicU64, n: u64) {
    c.fetch_add(n, AtomicOrdering::Relaxed);
}

/// The error of a spill writer thread that panicked, with the text of the
/// panic's payload (a `&str` or `String`; empty otherwise).
pub(super) fn writer_panicked(p: &(dyn std::any::Any + Send)) -> KrishivError {
    let what = p
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    internal(format!("a spill writer thread panicked: {what}"))
}

/// A hash-aggregation pipeline breaker (see the [module docs](super)).
#[derive(Debug)]
pub struct HashAggregate {
    pub(super) core: Arc<AggCore>,
    counters: Arc<Counters>,
    /// Overrides the thread-local row tables' index mode (tests force
    /// abandons).
    row_mode: Option<Mode>,
    /// Groups at which thread-local row tables widen to their radix
    /// partitions (tests widen early).
    widen_at: usize,
    /// What an exchange between this breaker's partial and final phases
    /// would carry, when the breaker stands for both (a fused aggregation,
    /// `physical::fused_aggregate`).
    exchange: Option<Mutex<ExchangeStats>>,
    /// The sorted-runs path (design `P3-sortagg-morsel-runs.md` §3).
    sorted: Option<Arc<SortedRuns>>,
    /// Tests: once this many final-phase tasks finished, no further task
    /// gets its memory (forces the flush and spill paths).
    #[cfg(test)]
    stall_after: Option<usize>,
    /// A gate the result's spill waits at before writing (tests cancel a
    /// query during the spill).
    #[cfg(test)]
    output_gate: Option<Arc<crate::testing::BlockingGate>>,
    /// A gate every disk task's job waits at before it returns, holding
    /// its table (tests cancel a query during the disk phase).
    #[cfg(test)]
    disk_gate: Option<Arc<crate::testing::BlockingGate>>,
    /// A gate every disk task waits at once all its input is merged,
    /// before it opens its output file (tests: a spill request or a full
    /// pool at that point).
    #[cfg(test)]
    disk_merged_gate: Option<Arc<crate::testing::BlockingGate>>,
    /// Tests: the width of level 0 of the spill runs, whatever the
    /// parallelism ([`with_spill_bits`](Self::with_spill_bits)).
    #[cfg(test)]
    spill_bits: Option<u32>,
}

impl HashAggregate {
    /// An aggregate for `spec`.
    ///
    /// # Errors
    /// Typing errors of the aggregates; `INTERNAL_ERROR` for bad columns.
    pub fn new(spec: AggregateSpec) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            counters: Arc::default(),
            row_mode: None,
            widen_at: WIDEN_GROUPS,
            exchange: None,
            sorted: None,
            #[cfg(test)]
            stall_after: None,
            #[cfg(test)]
            output_gate: None,
            #[cfg(test)]
            disk_gate: None,
            #[cfg(test)]
            disk_merged_gate: None,
            #[cfg(test)]
            spill_bits: None,
        }))
    }

    /// [`new`](Self::new) for a partial and a final phase around an exchange
    /// run as one breaker: it also records the exchange's statistics
    /// ([`exchange_stats`](Self::exchange_stats)).
    ///
    /// # Errors
    /// As [`new`](Self::new).
    pub fn fused(spec: AggregateSpec) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            counters: Arc::default(),
            row_mode: None,
            widen_at: WIDEN_GROUPS,
            exchange: Some(Mutex::new(ExchangeStats::new(PARTS))),
            sorted: None,
            #[cfg(test)]
            stall_after: None,
            #[cfg(test)]
            output_gate: None,
            #[cfg(test)]
            disk_gate: None,
            #[cfg(test)]
            disk_merged_gate: None,
            #[cfg(test)]
            spill_bits: None,
        }))
    }

    /// The statistics of the exchange this breaker stands for, merged over
    /// the drivers that ended their input ([`fused`](Self::fused) only).
    pub fn exchange_stats(&self) -> Option<ExchangeStats> {
        self.exchange.as_ref().map(|m| lock(m).clone())
    }

    /// [`new`](Self::new) whose row tables (when the row layout is on)
    /// start their thread-local index in `mode`, deterministic mode or not:
    /// tests force abandons and append-only tables with it.
    #[cfg(test)]
    pub(crate) fn with_row_mode(spec: AggregateSpec, mode: Mode) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            counters: Arc::default(),
            row_mode: Some(mode),
            // Small test inputs widen too.
            widen_at: 64,
            exchange: None,
            sorted: None,
            stall_after: None,
            output_gate: None,
            disk_gate: None,
            disk_merged_gate: None,
            spill_bits: None,
        }))
    }

    /// [`with_row_mode`](Self::with_row_mode) whose final phase refuses
    /// memory to every task after the first `finished` ones finished.
    #[cfg(test)]
    pub(crate) fn with_final_stall(
        spec: AggregateSpec,
        mode: Mode,
        finished: usize,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            counters: Arc::default(),
            row_mode: Some(mode),
            // Small test inputs widen too.
            widen_at: 64,
            exchange: None,
            sorted: None,
            stall_after: Some(finished),
            output_gate: None,
            disk_gate: None,
            disk_merged_gate: None,
            spill_bits: None,
        }))
    }

    /// `self` (unshared) writing level 0 of its spill runs `bits` wide,
    /// whatever the parallelism.
    #[cfg(test)]
    pub(crate) fn with_spill_bits(self: Arc<Self>, bits: u32) -> Arc<Self> {
        let mut me = Arc::into_inner(self).expect("an unshared aggregate");
        me.spill_bits = Some(bits);
        Arc::new(me)
    }

    /// [`new`](Self::new) whose result's spill waits at `gate` before it
    /// writes.
    #[cfg(test)]
    pub(crate) fn with_output_gate(
        spec: AggregateSpec,
        gate: Arc<crate::testing::BlockingGate>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            counters: Arc::default(),
            row_mode: None,
            widen_at: WIDEN_GROUPS,
            exchange: None,
            sorted: None,
            stall_after: None,
            output_gate: Some(gate),
            disk_gate: None,
            disk_merged_gate: None,
            spill_bits: None,
        }))
    }

    /// [`new`](Self::new) whose disk tasks' jobs wait at `gate` before
    /// they return.
    #[cfg(test)]
    pub(crate) fn with_disk_gate(
        spec: AggregateSpec,
        gate: Arc<crate::testing::BlockingGate>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            counters: Arc::default(),
            row_mode: None,
            widen_at: WIDEN_GROUPS,
            exchange: None,
            sorted: None,
            stall_after: None,
            output_gate: None,
            disk_gate: Some(gate),
            disk_merged_gate: None,
            spill_bits: None,
        }))
    }

    /// [`new`](Self::new) whose disk tasks wait at `merged` once their
    /// input is merged (before they write), and their jobs at `done`
    /// before they return.
    #[cfg(test)]
    pub(crate) fn with_disk_gates(
        spec: AggregateSpec,
        merged: Arc<crate::testing::BlockingGate>,
        done: Arc<crate::testing::BlockingGate>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            counters: Arc::default(),
            row_mode: None,
            widen_at: WIDEN_GROUPS,
            exchange: None,
            sorted: None,
            stall_after: None,
            output_gate: None,
            disk_gate: Some(done),
            disk_merged_gate: Some(merged),
            spill_bits: None,
        }))
    }

    /// Merged disk tasks run to write their groups on a spill request
    /// instead of being split.
    #[cfg(test)]
    pub(crate) fn disk_merged_runs(&self) -> u64 {
        self.counters.disk_merged_runs.load(AtomicOrdering::Relaxed)
    }

    /// Splits of the disk phase that started while another disk job ran
    /// on the blocking pool (never, by design).
    #[cfg(test)]
    pub(crate) fn disk_split_overlaps(&self) -> u64 {
        self.counters
            .disk_split_overlaps
            .load(AtomicOrdering::Relaxed)
    }

    /// The counters so far (complete once the query finished).
    pub fn metrics(&self) -> AggregateMetrics {
        let c = &self.counters;
        let l = |a: &AtomicU64| a.load(AtomicOrdering::Relaxed);
        AggregateMetrics {
            groups: l(&c.groups),
            spill_runs: l(&c.spill_runs),
            spill_files: l(&c.spill_files),
            spill_bytes: l(&c.spill_bytes),
            repartitions: l(&c.repartitions),
        }
    }

    /// A new table: a thread-local one (`local`), or a merge table.
    fn new_table(&self, g: &Global, local: bool) -> Result<Table> {
        Ok(match g.rows {
            Some(mode) => {
                // A thread-local table starts with one partition and, once
                // large, widens to the radix partitions (see `rowtable`'s
                // width docs); merge tables of the disk phase need none.
                let (mode, widen) = if local {
                    (mode, g.row_bits)
                } else {
                    (Mode::Grow, 0)
                };
                Table::Rows(
                    RowTable::new(&self.core, &g.seed, mode, local, 0)?
                        .widening(widen, self.widen_at)
                        .with_abandons(Arc::clone(&self.counters.row_abandons))
                        .with_resizes(Arc::clone(&self.counters.resizes))
                        .with_probes(g.probes.clone())
                        .with_direct(local && g.direct),
                )
            }
            None => Table::Keys(
                AggTable::new(&self.core, &g.seed)?
                    .with_probes(g.probes.clone())
                    .with_resizes(Some(Arc::clone(&self.counters.resizes))),
            ),
        })
    }

    fn headroom(&self) -> usize {
        if self.core.spec.spill.is_some() {
            HEADROOM
        } else {
            0
        }
    }

    /// Folds `input` (a batch or a slice of one) into the driver's table
    /// after reserving its worst case; `Some(missing)` if the pool refuses
    /// it (nothing applied).
    fn apply_slice(&self, input: &Batch, l: &mut Local) -> Result<Option<usize>> {
        let p = l.table.prepare(input, false)?;
        // The spill headroom is idle while a batch is applied: the apply's
        // transient bytes may use it.
        let want = l.table.projected(&p)? + self.headroom().max(l.table.transient(&p));
        if let Err(bytes) = reserve_to(&mut l.reservation, want) {
            // The direct path's scratch is a cost choice: refused, the
            // table frees it and the batch is applied hashed (its key map is
            // a batch's only, so nothing the table holds depends on it).
            if l.table.release_direct() {
                return self.apply_slice(input, l);
            }
            // The driver's self-spill reads this signal: tables other
            // drivers combined since the last apply (charged to a consumer
            // whose spill hook has gone with its driver) count now, or a
            // self-spill after an earlier one asks for 0 bytes.
            // `spill_makes_room` judges by this same value.
            self.publish_spillable(l)?;
            return Ok(Some(bytes));
        }
        l.table.apply(&p)?;
        // A fold may outgrow its projection (an aggregate UDF reports its
        // size only after it folds): charge the excess now where the pool
        // allows; where it does not, the next batch's reservation fails and
        // the table spills (one fold's growth at most is unreserved).
        let _ = reserve_to(&mut l.reservation, l.table.memory_size());
        // Widening is a cost choice: only with memory to spare.
        let r = &mut l.reservation;
        if let Some(rows) = l.table.widen_if(true, |bytes| r.try_grow(bytes).is_ok())? {
            bump(&self.counters.row_widens_early, 1);
            bump(&self.counters.row_widened_rows, rows as u64);
        }
        shrink_to(&mut l.reservation, l.table.memory_size() + self.headroom());
        self.publish_spillable(l)?;
        Ok(None)
    }

    fn spiller(&self, ctx: &TaskContext) -> Option<Spiller> {
        self.spiller_for(ctx, Arc::clone(ctx.consumer().consumer()))
    }

    /// A [`Spiller`] whose writers' scratch is `consumer`'s. Every spiller of
    /// one aggregate writes level 0 at one width (design
    /// `0.4-agg-disk-overpartition` §2, §2a): the executor's parallelism,
    /// the deterministic mode and the memory limit are the query's, the
    /// drop-behind window the spill scope's.
    fn spiller_for(&self, ctx: &TaskContext, consumer: Arc<ConsumerHandle>) -> Option<Spiller> {
        let scope = self.core.spec.spill.clone()?;
        let bits = capped_level0_bits(
            ctx.executor().parallelism(),
            ctx.query().config().deterministic_order,
            ctx.query().pool().effective_limit(),
            scope.drop_behind_bytes(),
        );
        #[cfg(test)]
        let bits = self.spill_bits.unwrap_or(bits);
        Some(Spiller {
            level0_bits: bits,
            to_credit: false,
            core: Arc::clone(&self.core),
            counters: Arc::clone(&self.counters),
            query: Arc::clone(ctx.query()),
            scope,
            consumer,
            batch_size: ctx.query().config().batch_size.max(1),
        })
    }
}

/// What blocking spill work needs, owned (`'static`).
#[derive(Clone)]
struct Spiller {
    core: Arc<AggCore>,
    counters: Arc<Counters>,
    query: Arc<QueryContext>,
    scope: SpillScope,
    consumer: Arc<ConsumerHandle>,
    batch_size: usize,
    /// Width in bits of level 0 of the runs it writes (3..=6).
    level0_bits: u32,
    /// The run writers' scratch stays the consumer's credit between frames
    /// ([`held::LentHeadroom`]).
    to_credit: bool,
}

impl Spiller {
    /// The deepest level a split may reach at this spiller's width.
    pub(super) fn max_level(&self) -> u32 {
        max_level(self.level0_bits)
    }

    /// A writer for one spill run, finished before the spill returns: its
    /// scratch may use the pool's spill-scratch floor, so a spill of a full
    /// pool does not fail for want of its writer's buffers.
    fn run_writer(&self) -> Result<SpillWriter> {
        self.floor_writer().map_err(KrishivError::from)
    }

    /// [`run_writer`](Self::run_writer) with the spill's own error.
    fn floor_writer(&self) -> std::result::Result<SpillWriter, SpillError> {
        let mut scratch = self.consumer.reservation().for_spill_scratch();
        if self.to_credit {
            scratch = scratch.releasing_to_credit();
        }
        self.scope
            .writer(Arc::clone(&self.core.state_schema), scratch)
    }

    /// [`write_run`](Self::write_run) of a table whose reservation `r`
    /// lends its headroom to the writer, for the whole run.
    fn write_run_lent(
        &self,
        table: &Table,
        r: &mut Reservation,
        from: usize,
        level: u32,
        partition: u32,
    ) -> Result<Run> {
        let (s, _lent) = LentHeadroom::lend(self, r);
        s.write_run(table, from, level, partition)
    }

    fn finish(&self, w: SpillWriter) -> Result<SpillFile> {
        let f = w.finish().map_err(KrishivError::from)?;
        bump(&self.counters.spill_files, 1);
        bump(&self.counters.spill_bytes, f.bytes());
        Ok(f)
    }

    /// Writes groups `from..` of `table` as one run of partition files at
    /// `level` (blocking I/O).
    fn write_run(&self, table: &Table, from: usize, level: u32, partition: u32) -> Result<Run> {
        let parts = table.ids_by_partition(level, self.level0_bits, from);
        let chunk = spill_chunk(table.memory_size(), table.len());
        self.write_parts(
            &parts,
            chunk,
            table,
            &|ids| table.state_batch(ids),
            partition,
        )
    }

    /// Writes `chunks` of an in-memory result to one output file
    /// (blocking I/O); the writer's scratch may use the pool's
    /// spill-scratch floor.
    fn write_chunks(&self, mem: &InMemory, chunks: std::ops::Range<usize>) -> Result<SpillFile> {
        let schema = Arc::clone(&self.core.output_schema);
        let scratch = self.consumer.reservation().for_spill_scratch();
        let mut w = self.scope.writer(schema, scratch)?;
        for chunk in chunks {
            self.query.check_cancelled()?;
            // In slices whose scratch fits a table's spill headroom, as the
            // table's own spills: a compressed write's scratch is about four
            // times what it encodes, and the pool may be full.
            crate::join::write_in_slices(&mut w, &mem.batch(chunk)?, chunking::SPILL_FRAME)?;
        }
        self.finish(w)
    }

    /// Writes the final output of `table` to `out` (blocking I/O).
    fn write_output(&self, table: &Table, out: &mut SpillWriter) -> Result<()> {
        let n = u32::try_from(table.len()).map_err(|_| internal("too many groups".to_owned()))?;
        let ids = table.ids(0..table.len());
        let size = out_chunk(table.memory_size(), table.len(), self.batch_size);
        for chunk in chunks(&ids, size, table) {
            self.query.check_cancelled()?;
            let b = Batch::new(table.output_batch(chunk)?);
            out.write(&b).map_err(KrishivError::from)?;
        }
        bump(&self.counters.groups, u64::from(n));
        bump(&self.counters.hash_entries, u64::from(n));
        bump(&self.counters.hash_buckets, table.buckets() as u64);
        Ok(())
    }
}

/// One spill: a file per hash partition.
#[derive(Debug)]
struct Run {
    files: Vec<Option<SpillFile>>,
    /// What merged first: the spilling table's driver partition
    /// ([`u32::MAX`] for runs of many partitions, which keep their
    /// insertion order). Runs merge grouped by hash partition, runs of
    /// one partition in this order, so order-sensitive aggregates
    /// ([`observes_order`]: `collect_*`, the vector ones, `first`,
    /// `last`, the ties of `max_by`/`min_by`, float `max`/`min`) merge partitions in
    /// partition-index order whatever thread spilled first.
    partition: u32,
}

impl Run {
    fn new(files: Vec<Option<SpillFile>>, partition: u32) -> Self {
        Self { files, partition }
    }
}

struct Local {
    table: Table,
    reservation: Reservation,
    signal: Arc<SpillSignal>,
    /// This driver's consumer: combined tables are re-charged to the last
    /// driver to combine, whose spill hook serves `finalize`.
    consumer: Arc<ConsumerHandle>,
    /// The global state: a running driver's spill also spills the tables
    /// that finished drivers combined (nobody else can until `finalize`).
    global: GlobalState,
    /// The scheduler-assigned partition of this driver: combined tables
    /// merge in this order (see [`Run::partition`]).
    partition: u32,
    /// This driver's report as a map task of a fused aggregation's exchange:
    /// its tables spilled so far.
    exchange: Option<ExchangeStats>,
    /// The input batch being applied in slices (see [`MIN_SLICE_ROWS`]):
    /// its identity ([`batch_id`]) and the rows applied before a slice's
    /// memory was refused. The driver retries the same batch after
    /// `NeedMemory`; any other batch is an internal error.
    applied: Option<(BatchId, usize)>,
    /// Rows applied at once since a whole batch's memory was refused
    /// (doubled after each slice that fit, `None` again at a whole batch).
    slice: Option<usize>,
    /// The sorted-runs table, when the run path is on.
    runs: Option<sorted_runs::Runs>,
}

#[derive(Default)]
struct Inner {
    /// Combined driver tables (in-memory phase; `tables[0]` is the target),
    /// in driver-partition order (see [`Run::partition`]).
    tables: Vec<(u32, Table, Reservation)>,
    /// Groups of `tables[1]` already merged into `tables[0]`.
    merged: usize,
    runs: Vec<Run>,
    /// The disk phase has started.
    disk: bool,
    tasks: Vec<(u32, Vec<SpillFile>)>,
    /// The output file the row tables' final phase started before it
    /// spilled: the disk phase's first file.
    out: Option<SpillWriter>,
    /// A blocking job owns part of the state: `spill_global` frees nothing.
    busy: bool,
    /// Memory granted by arbitration for the in-memory merge target (no
    /// spill directory): held with it.
    granted: Vec<Reservation>,
    /// The row tables' parallel merge runs and can spill (`spill_global`
    /// asks it through `spill_asked`).
    row_merge: bool,
    /// A spill request arrived during the row tables' merge: it stops
    /// starting tasks and spills what is left once the running ones end.
    spill_asked: bool,
    /// The disk phase's parallel tasks run: `spill_global` asks them
    /// through `spill_asked`.
    disk_merge: bool,
    /// `finalize` has begun: the combined tables' hook frees nothing.
    finalizing: bool,
    /// The combined tables' hook is writing them (`finalize` waits).
    hook_writing: bool,
}

/// Whether the row tables' parallel merge is running (tests time spill
/// requests with it).
#[cfg(test)]
pub(super) fn row_merge_running(g: &GlobalState) -> bool {
    global(g).is_ok_and(|g| lock(&g.inner).row_merge)
}

/// The finalized output, read by the source side.
struct Final {
    out: Arc<Output>,
    /// Chunks of an in-memory result, or files of one on disk: the source
    /// side's parallelism.
    chunks: usize,
}

/// One piece of an in-memory result (a row table's radix partition, or a
/// whole key table) with its share of the result's reservation: it goes,
/// and its memory with it, once the reader of its last chunk is done (a
/// piece without chunks, an empty key table, once the result goes).
struct Piece {
    table: Table,
    held: Vec<Reservation>,
}

impl Piece {
    /// The output of the groups at positions `range`.
    fn batch(&self, range: std::ops::Range<usize>) -> Result<Batch> {
        let t = &self.table;
        Ok(Batch::new(t.output_batch(&t.ids(range))?))
    }

    fn bytes(&self) -> usize {
        self.held.iter().map(Reservation::size).sum()
    }
}

/// An in-memory result: its pieces, read in `chunks` (piece, positions)
/// in order. A piece leaves its slot when its last chunk is claimed, so
/// what readers have copied out stops counting against the pool as they
/// go, not only once the whole result is read. The slot locks are not
/// contended: slots are taken only by `claim` under the output's state
/// lock, and the spill job reads them while that state is `Spilling`.
struct InMemory {
    pieces: Vec<Mutex<Option<Arc<Piece>>>>,
    chunks: Vec<(usize, std::ops::Range<usize>)>,
}

impl InMemory {
    /// The piece and positions of `chunk`; with `take`, the piece leaves
    /// its slot if this is its last chunk.
    fn piece(&self, chunk: usize, take: bool) -> Result<(Arc<Piece>, std::ops::Range<usize>)> {
        let (p, range) = self
            .chunks
            .get(chunk)
            .ok_or_else(|| internal("aggregate chunk out of range".to_owned()))?;
        let slot = self
            .pieces
            .get(*p)
            .ok_or_else(|| internal("aggregate chunk without its piece".to_owned()))?;
        let mut slot = lock(slot);
        let piece = if take && self.ends_piece(chunk) {
            slot.take()
        } else {
            slot.clone()
        };
        let piece = piece.ok_or_else(|| internal("aggregate chunk of a freed piece".to_owned()))?;
        Ok((piece, range.clone()))
    }

    /// Whether `chunk` is the last of its piece (a piece's chunks are
    /// contiguous).
    fn ends_piece(&self, chunk: usize) -> bool {
        let piece = self.chunks.get(chunk).map(|(p, _)| *p);
        self.chunks.get(chunk + 1).map(|(p, _)| *p) != piece
    }

    /// Reads `chunk`, an unread one (its piece is still in its slot).
    fn batch(&self, chunk: usize) -> Result<Batch> {
        let (piece, range) = self.piece(chunk, false)?;
        piece.batch(range)
    }

    /// The bytes of the pieces not yet handed to a reader.
    fn bytes(&self) -> usize {
        self.pieces
            .iter()
            .filter_map(|slot| lock(slot).as_ref().map(|p| p.bytes()))
            .sum()
    }
}

/// Where the source side reads.
enum Out {
    /// In memory; chunks `next..` are unread. Readers share the pieces,
    /// each of which goes (with its memory) once the reader of its last
    /// chunk is done.
    Memory { mem: Arc<InMemory>, next: usize },
    /// The unread chunks are being written to spill files.
    Spilling,
    /// On disk, in order: each reader takes the next file, so several read
    /// at once; `active` readers have a file open.
    Files {
        files: VecDeque<SpillFile>,
        active: usize,
    },
    /// Every chunk was claimed.
    Done,
    /// A spill lost the unread chunks: every reader fails with the error
    /// (never a short result).
    Failed(KrishivError),
}

/// What a reader got from [`Output::claim`].
enum Claim {
    Chunk(Arc<Piece>, std::ops::Range<usize>),
    /// A file, its reader's frames reserved (`true`) or to be reserved
    /// through arbitration (`false`: the only reader).
    File(SpillFile, bool),
    Wait,
    Done,
    Failed(KrishivError),
}

/// The finalized output with its spill hook: an in-memory result is
/// spillable until read (see [`crate::output_spill`]).
struct Output {
    state: Mutex<Out>,
    /// Notified when a spill of the unread chunks ends.
    changed: Event,
    /// The hook and the writer of the unread chunks (with a spill
    /// directory only).
    spill: Option<(Arc<OutputSpill>, Spiller)>,
    executor: Arc<dyn Executor>,
    #[cfg(test)]
    gate: Option<Arc<crate::testing::BlockingGate>>,
}

impl Output {
    /// A result on disk, read from `files` in order.
    fn on_disk(files: impl IntoIterator<Item = SpillFile>, executor: Arc<dyn Executor>) -> Self {
        Self {
            state: Mutex::new(Out::Files {
                files: files.into_iter().collect(),
                active: 0,
            }),
            changed: Event::default(),
            spill: None,
            executor,
            #[cfg(test)]
            gate: None,
        }
    }

    fn set_spillable(&self, bytes: usize) {
        if let Some((hook, _)) = &self.spill {
            hook.set_spillable_bytes(bytes);
        }
    }

    /// The next part for a reader that has just read a file to its end
    /// (`finished`) or has none open; a file's reader frames come from
    /// `consumer`.
    fn claim(&self, finished: bool, consumer: &Arc<ConsumerHandle>) -> Claim {
        let mut state = lock(&self.state);
        let (claimed, last) = match &mut *state {
            Out::Memory { mem, next } => {
                let chunk = *next;
                *next += 1;
                let last = chunk + 1 >= mem.chunks.len();
                let claimed = (chunk < mem.chunks.len()).then(|| mem.piece(chunk, true));
                if !last && mem.ends_piece(chunk) {
                    // A piece left: only the rest is spillable.
                    self.set_spillable(mem.bytes());
                }
                (claimed, last)
            }
            Out::Spilling => return Claim::Wait,
            Out::Files { files, active } => {
                if finished {
                    *active = active.saturating_sub(1);
                }
                let Some(file) = files.pop_front() else {
                    return Claim::Done;
                };
                if *active == 0 {
                    // The only reader: it may wait for its frames.
                    *active = 1;
                    return Claim::File(file, false);
                }
                // Another reader only if its frames fit now: a reader that
                // has a file open reads this one otherwise (it claims the
                // next file under this lock when it ends), so nothing is
                // left unread and no reader waits for memory another holds.
                let need = file.max_read_reservation();
                let mut frames = consumer.reservation();
                if frames.try_grow(need).is_err() {
                    files.push_front(file);
                    return Claim::Done;
                }
                frames.shrink_to_credit(need);
                *active += 1;
                return Claim::File(file, true);
            }
            Out::Done => return Claim::Done,
            Out::Failed(e) => return Claim::Failed(e.clone()),
        };
        if last {
            // The last chunk: the readers' pieces are all that is left.
            *state = Out::Done;
            self.set_spillable(0);
        }
        match claimed {
            Some(Ok((piece, range))) => Claim::Chunk(piece, range),
            Some(Err(e)) => Claim::Failed(e),
            None => Claim::Done,
        }
    }
}

impl SpillUnread for Output {
    fn spill_unread(self: Arc<Self>, _target: usize) -> BoxFuture<'static, Result<usize>> {
        Box::pin(async move {
            let Some((_, s)) = &self.spill else {
                return Ok(0);
            };
            let (mem, from) = {
                let mut state = lock(&self.state);
                match std::mem::replace(&mut *state, Out::Spilling) {
                    Out::Memory { mem, next } => (mem, next),
                    other => {
                        *state = other;
                        return Ok(0);
                    }
                }
            };
            self.set_spillable(0);
            // Dropped before the spill ends (the query was cancelled): the
            // unread chunks went with the blocking job, so readers fail
            // rather than wait on `Spilling`.
            let unfinished =
                Unfinished(
                    Some(&self.state),
                    &self.changed,
                    || Out::Failed(cancelled()),
                );
            let freed = mem.bytes();
            let s = s.clone();
            // One file per group of the unread chunks, up to the readers'
            // parallelism: readers go on in parallel from disk.
            let groups = ranges(from..mem.chunks.len(), self.executor.parallelism());
            let query = Arc::clone(&s.query);
            let guard = query.blocking_started();
            // Until the memory written is freed, it counts as about to be released,
            // so another driver's round that cannot spill waits for it instead of
            // failing (`ConsumerHandle::spilling`). No arbitration inside: the
            // writes run on the blocking pool, their scratch a sync grow.
            let _writing = s.consumer.spilling();
            #[cfg(test)]
            let gate = self.gate.clone();
            let written = run_blocking(&*self.executor, move || {
                #[cfg(test)]
                if let Some(g) = &gate {
                    g.pass();
                }
                let mut files = VecDeque::with_capacity(groups.len());
                let mut failed = None;
                for chunks in groups {
                    match s.write_chunks(&mem, chunks) {
                        Ok(f) => files.push_back(f),
                        Err(e) => {
                            failed = Some(e);
                            break;
                        }
                    }
                }
                // On success the tables go here (or with the last reader's
                // clone); a failed write leaves them as they were. The
                // guard travels with the result, so the query does not end
                // before what it holds is dropped.
                let out = match failed {
                    None => Ok(files),
                    Some(e) => Err((e, mem)),
                };
                Ok((out, guard))
            })
            .await;
            unfinished.disarm();
            let (next, result) = match written {
                Ok((Ok(files), _guard)) => (Out::Files { files, active: 0 }, Ok(freed)),
                Ok((Err((e, mem)), _guard)) => {
                    // The tables are intact: readers go on from memory.
                    self.set_spillable(mem.bytes());
                    (Out::Memory { mem, next: from }, refused(e))
                }
                Err(e) => {
                    // The unread chunks are lost: fail the query before
                    // any reader can see the state.
                    query.fail(e.clone());
                    (Out::Failed(e.clone()), Err(e))
                }
            };
            *lock(&self.state) = next;
            self.changed.notify();
            result
        })
    }
}

/// `chunks` cut into at most `parts` contiguous ranges of near-equal size.
fn ranges(chunks: std::ops::Range<usize>, parts: usize) -> Vec<std::ops::Range<usize>> {
    let n = chunks.len();
    let parts = parts.clamp(1, n.max(1));
    (0..parts)
        .map(|i| chunks.start + i * n / parts..chunks.start + (i + 1) * n / parts)
        .filter(|r| !r.is_empty())
        .collect()
}

struct Global {
    seed: HashSeed,
    /// Row tables (`krishiv.exec.agg.rowLayout` with fixed-width keys):
    /// the thread-local tables' index mode.
    rows: Option<Mode>,
    /// Radix bits of the thread-local row tables.
    row_bits: u32,
    /// Where tables count probe lengths (a detailed profile only).
    probes: Option<Arc<ProbeTotals>>,
    /// Thread-local row tables find tiny keys by direct addressing
    /// (`krishiv.exec.agg.directKeys`).
    direct: bool,
    /// Bytes of the combined tables, before `finalize`.
    combined: AtomicUsize,
    /// The combined tables' own consumer and spill hook (with a spill
    /// scope; see [`combined`]).
    spill_combined: Option<combined::Combined>,
    /// The combined tables' hook finished a write.
    changed: Event,
    inner: Mutex<Inner>,
    done: OnceLock<Final>,
    /// The pairs table of a `count(DISTINCT)` counted at the merge
    /// ([`super::distinct`]): each in-memory final-phase task counts its
    /// finished table here instead of publishing it.
    counter: OnceLock<Arc<PairCounts>>,
    /// Committed sorted runs' rows, read first.
    finished: Option<Arc<sorted_runs::Finished>>,
}

fn downcast<T: 'static>(state: &mut LocalState) -> Result<&mut T> {
    state
        .downcast_mut::<T>()
        .ok_or_else(|| internal("wrong local state for HashAggregate".to_owned()))
}

fn global(state: &GlobalState) -> Result<&Global> {
    state
        .downcast_ref::<Global>()
        .ok_or_else(|| internal("wrong global state for HashAggregate".to_owned()))
}

/// What tells the batch a sink retries from another: its row count and
/// its first column's buffer (the retry shares the buffers).
type BatchId = (usize, Option<usize>);

fn batch_id(b: &Batch) -> BatchId {
    let first = b
        .data()
        .columns()
        .first()
        .map(|c| Arc::as_ptr(c).cast::<()>() as usize);
    (b.num_rows(), first)
}

/// The rows of the batch in hand a driver's table applied before a
/// slice's memory was refused (tests).
#[cfg(test)]
pub(super) fn resumes_at(l: &LocalState) -> Option<usize> {
    l.downcast_ref::<Local>()
        .and_then(|l| l.applied.map(|(_, at)| at))
}

fn no_memory(bytes: usize) -> KrishivError {
    UnableToAcquireMemory {
        requested_bytes: bytes.to_string(),
        received_bytes: "0".to_owned(),
    }
    .into()
}

/// Applies a finished blocking job's results to the finalize state.
type Apply = Box<dyn FnOnce(&mut Inner) -> Result<()> + Send>;
/// Blocking work of a finalize step (run outside the lock).
type Job = Box<dyn FnOnce() -> Result<Apply> + Send>;

/// One finalize step's outcome.
enum Step {
    Done,
    Yield,
    /// Await this many bytes from arbitration (unspillable merge).
    Grow(usize),
    Job(Job),
}

/// Bytes the finalize state holds in tables.
fn held(inner: &Inner) -> usize {
    inner.tables.iter().map(|(_, _, r)| r.size()).sum::<usize>()
}

impl HashAggregate {
    /// A blocking job that frees the in-memory finalize state, if any: spill
    /// the tables (in-memory phase; the disk phase frees its own).
    fn free_job(&self, inner: &mut Inner, ctx: &TaskContext) -> Option<Job> {
        let s = self.spiller(ctx)?;
        if inner.disk {
            return None;
        }
        inner.busy = true;
        let mut tables = std::mem::take(&mut inner.tables);
        let merged = std::mem::take(&mut inner.merged);
        let writing = charged_to_writer(&mut tables, ctx);
        Some(Box::new(move || {
            let mut runs = Vec::new();
            for (i, (p, t, mut r)) in tables.into_iter().enumerate() {
                let from = if i == 1 { merged } else { 0 };
                runs.push(s.write_run_lent(&t, &mut r, from, 0, p)?);
            }
            // Every table's memory is back in the pool.
            drop(writing);
            Ok(Box::new(move |inner: &mut Inner| {
                inner.disk = true;
                // Runs merge grouped by driver partition (stable, so
                // each partition's runs stay in arrival order): the
                // drivers' earlier spills, then the tables.
                let mut all = std::mem::take(&mut inner.runs);
                all.extend(runs);
                tasks_of(all, 0, &mut inner.tasks)?;
                Ok(())
            }) as Apply)
        }))
    }

    /// A job to free memory, or the error that none can be freed.
    fn must_free(&self, inner: &mut Inner, ctx: &TaskContext, want: usize) -> Result<Step> {
        self.free_job(inner, ctx)
            .map(Step::Job)
            .ok_or_else(|| no_memory(want))
    }

    /// One bounded unit of `finalize` work, under the state lock.
    fn step(&self, g: &Global, ctx: &TaskContext) -> Result<Step> {
        let mut guard = lock(&g.inner);
        let inner = &mut *guard;
        let step = self.memory_step(g, inner, ctx)?;
        ctx.consumer()
            .signal()
            .set_spillable_bytes(if self.core.spec.spill.is_some() {
                held(inner)
            } else {
                0
            });
        Ok(step)
    }

    fn memory_step(&self, g: &Global, inner: &mut Inner, ctx: &TaskContext) -> Result<Step> {
        if !inner.runs.is_empty() {
            return self.must_free(inner, ctx, 0);
        }
        let tables = &mut inner.tables;
        // Aggregates that observe order ([`observes_order`]) merge in
        // driver-partition order (see [`Run::partition`]), not biggest-first.
        let ordered = self.core.spec.aggregates.iter().any(observes_order);
        if !ordered
            && inner.merged == 0
            && let Some(big) = (0..tables.len()).max_by_key(|&i| tables[i].1.len())
        {
            tables.swap(0, big);
        }
        if tables.len() <= 1 {
            let (partition, table, mut reservation) = match tables.pop() {
                Some(t) => t,
                None => (
                    u32::MAX,
                    self.new_table(g, false)?,
                    ctx.consumer().reservation(),
                ),
            };
            // A global aggregate's group exists with no input: no batch has reserved what its output builds.
            if self.core.keys() == 0
                && let Err(need) =
                    reserve_shortfall(&mut reservation, &inner.granted, table.memory_size())
            {
                tables.push((partition, table, reservation));
                return Ok(Step::Grow(need));
            }
            bump(&self.counters.groups, table.len() as u64);
            bump(&self.counters.hash_entries, table.len() as u64);
            bump(&self.counters.hash_buckets, table.buckets() as u64);
            let mut held = std::mem::take(&mut inner.granted);
            held.push(reservation);
            self.finish_memory(g, ctx, vec![table], held)?;
            return Ok(Step::Done);
        }
        let (dst, rest) = tables.split_at_mut(1);
        let ((_, dst, dst_res), src) = (&mut dst[0], &rest[0].1);
        if inner.merged >= src.len() {
            tables.remove(1);
            inner.merged = 0;
            return Ok(Step::Yield);
        }
        let ids = src.state_ids(inner.merged..(inner.merged + CHUNK).min(src.len()));
        let end = inner.merged + ids.len();
        // The states a sketch builds (the serialized rows and the column's copy) are reserved before they are built.
        // What arbitration granted a retry pays for them first; the destination's check below gets the rest.
        let granted: usize = inner.granted.iter().map(Reservation::size).sum();
        let building_bytes = src.state_bound(&ids).saturating_mul(2);
        let credit = granted.min(building_bytes);
        let mut building = ctx.consumer().reservation();
        if let Err(need) = reserve_to(&mut building, building_bytes - credit) {
            if self.core.spec.spill.is_none() {
                return Ok(Step::Grow(need));
            }
            return self.must_free(inner, ctx, need);
        }
        let granted = granted - credit;
        let p = dst.prepare(&Batch::new(src.state_batch(&ids)?), true)?;
        let want = dst.projected(&p)? + dst.transient(&p);
        if let Err(need) = reserve_to(dst_res, want.saturating_sub(granted)) {
            if self.core.spec.spill.is_none() {
                return Ok(Step::Grow(need));
            }
            return self.must_free(inner, ctx, want);
        }
        dst.apply(&p)?;
        inner.merged = end;
        Ok(Step::Yield)
    }

    /// Publishes an in-memory result: `tables`, held by `held`, in pieces
    /// freed as they are read (a row table's radix partitions, moved out
    /// without its index, each one partition's arrays; a key table whole),
    /// each read in chunks of a batch.
    fn finish_memory(
        &self,
        g: &Global,
        ctx: &TaskContext,
        tables: Vec<Table>,
        held: Vec<Reservation>,
    ) -> Result<()> {
        let batch = ctx.query().config().batch_size.max(1);
        let mut pieces = Vec::new();
        for t in tables {
            match t {
                Table::Rows(mut t) => {
                    let ranges: Vec<_> = (0..t.part_count())
                        .filter(|&p| t.part_len(p) > 0)
                        .map(|p| p..p + 1)
                        .collect();
                    // What stays in `t` (its index, empty partitions) is
                    // dropped here; its bytes go with the rest of `held`.
                    pieces.extend(t.split_parts(&ranges).into_iter().map(Table::Rows));
                }
                keys @ Table::Keys(_) => pieces.push(keys),
            }
        }
        let mut chunks = Vec::new();
        for (i, t) in pieces.iter().enumerate() {
            let len = t.len();
            chunks.extend(
                (0..len)
                    .step_by(batch)
                    .map(|s| (i, s..(s + batch).min(len))),
            );
        }
        self.publish_memory(g, ctx, pieces, chunks, held)
    }

    /// Publishes an in-memory result read in `chunks` (piece, positions)
    /// of `pieces`, each holding its memory's share of `held` (the rest is
    /// released). With a spill directory the result gets a consumer of its
    /// own whose hook spills the unread chunks on request
    /// ([`crate::output_spill`]).
    fn publish_memory(
        &self,
        g: &Global,
        ctx: &TaskContext,
        pieces: Vec<Table>,
        chunks: Vec<(usize, std::ops::Range<usize>)>,
        mut held: Vec<Reservation>,
    ) -> Result<()> {
        let spill = match self.spiller(ctx) {
            Some(mut s) => {
                let (hook, consumer) = OutputSpill::register(ctx, "HashAggregate output");
                for r in &mut held {
                    r.transfer_to(&consumer).map_err(KrishivError::from)?;
                }
                s.consumer = consumer;
                Some((hook, s))
            }
            None => None,
        };
        let count = chunks.len();
        let pieces = pieces
            .into_iter()
            .map(|table| {
                let held = take_bytes(&mut held, table.memory_size());
                Mutex::new(Some(Arc::new(Piece { table, held })))
            })
            .collect();
        drop(held);
        let mem = Arc::new(InMemory { pieces, chunks });
        let bytes = mem.bytes();
        let out = Arc::new(Output {
            state: Mutex::new(Out::Memory { mem, next: 0 }),
            changed: Event::default(),
            spill,
            executor: Arc::clone(ctx.executor()),
            #[cfg(test)]
            gate: self.output_gate.clone(),
        });
        if let Some((hook, _)) = &out.spill {
            let weak: Weak<dyn SpillUnread> = Arc::downgrade(&out) as Weak<Output>;
            hook.attach(weak);
            hook.set_spillable_bytes(bytes);
        }
        let _ = g.done.set(Final { out, chunks: count });
        Ok(())
    }

    async fn run_job(&self, g: &Global, ctx: &TaskContext, job: Job) -> Result<()> {
        let apply = ctx.run_blocking(job).await;
        let mut inner = lock(&g.inner);
        inner.busy = false;
        apply?(&mut inner)
    }
}

impl HashAggregate {
    /// Folds `input` into the driver's hash table, in slices when the
    /// pool refuses a whole batch.
    fn apply_hash(&self, input: &Batch, l: &mut Local) -> Result<SinkStatus> {
        let rows = input.num_rows();
        // A mismatch keeps the state: `combine` refuses the abandoned batch.
        let mut at = match l.applied {
            Some((id, at)) if id == batch_id(input) => {
                l.applied = None;
                at
            }
            Some(_) => {
                return Err(internal(
                    "HashAggregate: a batch other than the one refused memory part-way".to_owned(),
                ));
            }
            None => 0,
        };
        while at < rows {
            let mut len = l.slice.map_or(rows - at, |s| s.min(rows - at));
            loop {
                let sliced;
                let part = if len == rows {
                    input
                } else {
                    sliced = input.slice(at, len)?;
                    &sliced
                };
                match self.apply_slice(part, l)? {
                    None => break,
                    // The worst case of fewer rows may fit: every row of
                    // the batch counts as a new group, which few are once
                    // the table holds the input's keys. Only where a spill
                    // of the table would not make the room: otherwise the
                    // driver spills it, as without slices, and the pool
                    // keeps room for the operators after this one (a table
                    // grown slice by slice to the pool's limit leaves a
                    // finished output too large for the build reading it).
                    Some(bytes) if len > MIN_SLICE_ROWS && !self.spill_makes_room(l, bytes) => {
                        len = (len / 2).max(MIN_SLICE_ROWS);
                        l.slice = Some(len);
                    }
                    Some(bytes) => {
                        if at > 0 {
                            l.applied = Some((batch_id(input), at));
                        }
                        return Ok(SinkStatus::NeedMemory { bytes });
                    }
                }
            }
            at += len;
            // Back towards whole batches as memory allows.
            l.slice = l.slice.map(|s| s.saturating_mul(2)).filter(|&s| s < rows);
        }
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine_local(&self, l: Local, g: &GlobalState) -> Result<()> {
        if l.applied.is_some() {
            return Err(internal(
                "HashAggregate: input ended with a batch applied part-way".to_owned(),
            ));
        }
        let Local {
            mut table,
            mut reservation,
            signal,
            consumer,
            partition,
            exchange,
            ..
        } = l;
        // A large row table still narrow widens to its radix partitions
        // now its input has ended, on this driver (in parallel with the
        // others), so the final phase merges partitions in parallel (see
        // `rowtable`'s width docs). Only with memory to spare.
        if let Some(rows) = table.widen_if(false, |bytes| reservation.try_grow(bytes).is_ok())? {
            bump(&self.counters.row_widens_late, 1);
            bump(&self.counters.row_widened_rows, rows as u64);
        }
        if let (Some(mut report), Some(total)) = (exchange, &self.exchange) {
            table.record_exchange(&mut report);
            report.end_task();
            lock(total).merge(&report);
        }
        // Charge what the last fold outgrew, where the pool allows. Keep the
        // headroom: a later spill of this table needs scratch.
        let _ = reserve_to(&mut reservation, table.memory_size());
        shrink_to(&mut reservation, table.memory_size() + self.headroom());
        let g = global(g)?;
        let mut inner = lock(&g.inner);
        g.combined
            .fetch_add(reservation.size(), AtomicOrdering::Relaxed);
        if let Some(c) = &g.spill_combined {
            // This driver ends: its table goes to the combined tables'
            // consumer, whose hook any arbitration round can ask.
            reservation
                .transfer_to(&c.consumer)
                .map_err(KrishivError::from)?;
        } else {
            // Earlier drivers have ended: charge their tables to this one
            // (the last driver to combine finalizes them).
            for (_, _, r) in &mut inner.tables {
                r.transfer_to(&consumer).map_err(KrishivError::from)?;
            }
        }
        // Tables merge in driver-partition order (see [`Run::partition`]),
        // not in the order drivers combine.
        let at = inner.tables.partition_point(|(p, _, _)| *p < partition);
        inner.tables.insert(at, (partition, table, reservation));
        // The last driver's signal stays live through `finalize`.
        let spillable = self.core.spec.spill.is_some();
        if let Some(c) = &g.spill_combined {
            // The tables are the combined consumer's: its hook offers them.
            signal.set_spillable_bytes(0);
            c.hook.set_spillable_bytes(held(&inner));
        } else {
            signal.set_spillable_bytes(if spillable { held(&inner) } else { 0 });
        }
        Ok(())
    }
}

impl Sink for HashAggregate {
    // Groups and their states do not depend on the input's batches, only
    // on its rows in order (J1).
    // Not on the run path: it needs batches aligned with morsels.
    fn coalesce_input(&self) -> bool {
        !self.sorted_on()
    }

    fn may_coalesce_later(&self) -> bool {
        self.sorted_on()
    }

    // A driver that left the run path (or never had a run table) takes
    // every row on the hash path.
    fn coalesce_input_now(&self, l: &LocalState) -> bool {
        l.downcast_ref::<Local>().is_some_and(|l| l.runs.is_none())
    }

    fn position(&self, l: &mut LocalState, _g: &GlobalState, _position: u64) {
        if let Some(r) = downcast::<Local>(l).ok().and_then(|l| l.runs.as_mut()) {
            r.position();
        }
    }

    fn name(&self) -> &'static str {
        "HashAggregate"
    }

    fn expect_single_partition(&self, single: bool) {
        self.core.one_phase.set(single);
    }

    /// `first`, `last` and the collected lists show the order of the input
    /// rows, which Spark takes partition by partition.
    fn keeps_source_order(&self) -> bool {
        self.core.spec.aggregates.iter().any(shows_input_order)
    }

    /// Tables merge in driver-partition order whatever the combine order.
    fn lane_safe(&self) -> bool {
        true
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let config = ctx.query().config();
        let threads = ctx.executor().parallelism();
        let rows = (config.agg_row_layout && self.core.rows.is_some()).then(|| {
            self.row_mode
                .unwrap_or_else(|| Mode::local(config.seed.is_some(), threads))
        });
        if rows.is_some() {
            self.counters
                .row_layout
                .store(true, AtomicOrdering::Relaxed);
        }
        let spilling = self.core.spec.spill.is_some();
        Ok(Arc::new_cyclic(|me: &Weak<Global>| Global {
            spill_combined: spilling
                .then(|| {
                    combined::Combined::register(ctx, Weak::clone(me), |c| self.spiller_for(ctx, c))
                })
                .flatten(),
            changed: Event::default(),
            seed: HashSeed::new(config.seed),
            rows,
            row_bits: rows.map_or(0, |m| m.radix_bits(threads)),
            probes: config
                .detailed_metrics
                .then(|| Arc::clone(&self.counters.probes)),
            direct: config.agg_direct_keys,
            combined: AtomicUsize::new(0),
            inner: Mutex::new(Inner::default()),
            done: OnceLock::new(),
            counter: OnceLock::new(),
            finished: self
                .sorted
                .as_ref()
                .map(|s| sorted_runs::Finished::register(ctx, s, |c| self.spiller_for(ctx, c))),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, g: &GlobalState) -> Result<LocalState> {
        let memory = ctx.consumer();
        Ok(Box::new(Local {
            table: self.new_table(global(g)?, true)?,
            reservation: memory.reservation(),
            signal: Arc::clone(memory.signal()),
            consumer: Arc::clone(memory.consumer()),
            global: Arc::clone(g),
            partition: ctx.partition(),
            exchange: self.exchange.as_ref().map(|_| ExchangeStats::new(PARTS)),
            applied: None,
            slice: None,
            runs: (self.sorted_on() && self.core.spec.output == super::AggregateOutput::Final)
                .then(|| sorted_runs::Runs::new(&self.core, memory.consumer()))
                .transpose()?,
        }))
    }

    fn sink(&self, input: Batch, l: &mut LocalState, _g: &GlobalState) -> Result<SinkStatus> {
        let l = downcast::<Local>(l)?;
        if self.core.spec.require_unit_weights && !unit_weights(input.weights()) {
            return Err(unsupported(
                "DISTINCT over rows with weights other than 1 (needs incremental view maintenance)"
                    .to_owned(),
            ));
        }
        if l.runs.is_some() {
            return self.sink_sorted(input, l);
        }
        self.apply_hash(&input, l)
    }

    fn combine(&self, l: LocalState, g: &GlobalState) -> Result<()> {
        let mut l = l
            .downcast::<Local>()
            .map_err(|_| internal("wrong local state for HashAggregate".to_owned()))?;
        self.end_runs(&mut l)?;
        self.combine_local(*l, g)
    }

    fn finalize<'a>(
        &'a self,
        g: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global(g)?;
            loop {
                // The finalizing driver is not necessarily the last one to
                // combine: charge the tables to its live spill hook, once
                // the combined tables' hook is not writing them (its runs
                // are in `runs` then).
                let written = g.changed.listen();
                {
                    let mut inner = lock(&g.inner);
                    if !inner.hook_writing {
                        inner.finalizing = true;
                        let to = ctx.consumer().consumer();
                        for (_, _, r) in &mut inner.tables {
                            r.transfer_to(to).map_err(KrishivError::from)?;
                        }
                        break;
                    }
                }
                written.await;
            }
            // A failed hook write lost the tables it took: the query failed,
            // and no result may be read without them.
            ctx.query().check_cancelled()?;
            if let Some(c) = &g.spill_combined {
                c.hook.set_spillable_bytes(0);
            }
            // Row tables hold partial duplicates: they merge partition by
            // partition, in parallel, unless they spilled.
            if g.rows.is_some() && self.finalize_rows(g, ctx).await? {
                return Ok(());
            }
            loop {
                ctx.query().check_cancelled()?;
                if lock(&g.inner).disk {
                    return self.finalize_disk(g, ctx).await;
                }
                match self.step(g, ctx)? {
                    Step::Done => return Ok(()),
                    Step::Grow(bytes) => {
                        let mut r = ctx.consumer().reservation();
                        r.grow(bytes).await.map_err(KrishivError::from)?;
                        lock(&g.inner).granted.push(r);
                    }
                    Step::Yield => tokio::task::yield_now().await,
                    Step::Job(job) => self.run_job(g, ctx, job).await?,
                }
            }
        })
    }

    fn spill<'a>(
        &'a self,
        l: &'a mut LocalState,
        target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let l = downcast::<Local>(l)?;
            let Some(s) = self.spiller(ctx) else {
                return Ok(0);
            };
            // Committed runs' held rows go first (design §4): they are
            // finished output, while pending runs and the table still grow.
            let pre = match global(&l.global)?.finished.as_ref() {
                Some(f) => match Arc::clone(f).spill_first().await? {
                    Some(freed) => freed,
                    // Another write of them just ended. Retry first only when
                    // the pool now grants the target: `reserve_with` asks a
                    // driver's own consumer once, never in arbitration, so a
                    // write that freed too little (few held rows, or the
                    // writer's retry took them) leaves this driver's runs and
                    // table to spill now. The probe goes to the pool, not to
                    // the consumer's credit, as the retry does. The probe
                    // moves the pool's peak, and for an instant another
                    // driver's `try_grow` may be refused (it then arbitrates,
                    // never fails); where it succeeds the retry takes the same
                    // bytes next, so the peak is reached anyway.
                    None => {
                        let c = ctx.consumer().consumer();
                        if c.pool().try_reserve(c.id(), target).is_ok() {
                            c.pool().release(c.id(), target);
                            return Ok(0);
                        }
                        0
                    }
                },
                None => 0,
            };
            // `spill_unread` writes every held batch whatever the target, so
            // `pre` is all the held rows freed, never a partial write.
            if pre > 0 && pre >= target {
                return Ok(pre);
            }
            // The pending runs' states join the table. What the move frees:
            // the drop of the run table's reservation (all of it with runs
            // pending, else the spare capacity `spill_runs` gives back) less
            // what the table's reservation grew by, signed. When the table
            // took them over, they are counted below as the table's; when it
            // grew by more (a fresh reservation taking its headroom with the
            // move), the excess is taken off what the table's spill frees.
            let reserved = |l: &Local| l.runs.as_ref().map_or(0, sorted_runs::Runs::reserved);
            let runs_before = reserved(l);
            let before = l.reservation.size();
            self.spill_runs(l)?;
            let runs = runs_before.saturating_sub(reserved(l));
            let growth = l.reservation.size().saturating_sub(before);
            let pre = pre + runs.saturating_sub(growth);
            let owed = growth.saturating_sub(runs);
            let g = global(&l.global)?;
            let mut combined = {
                let mut inner = lock(&g.inner);
                g.combined.store(0, AtomicOrdering::Relaxed);
                // Under the lock: a `combine` after it publishes its own.
                if let Some(c) = g
                    .spill_combined
                    .as_ref()
                    .filter(|_| !inner.tables.is_empty())
                {
                    c.hook.set_spillable_bytes(0);
                }
                std::mem::take(&mut inner.tables)
            };
            let freed_combined: usize = combined.iter().map(|(_, _, r)| r.size()).sum();
            let own = if l.table.not_worth_spilling() {
                None
            } else {
                let fresh = self.new_table(g, true)?;
                Some(std::mem::replace(&mut l.table, fresh))
            };
            if own.is_none() && combined.is_empty() {
                // Nothing written: the signal still offers what `spill_runs`
                // just gave back; offer what is left (the kept table, the
                // run table's remainder).
                self.publish_spillable(l)?;
                return Ok(pre);
            }
            // The table's reservation goes with it; a table kept (nothing
            // worth spilling) keeps its own.
            let mut held = own
                .as_ref()
                .map(|_| std::mem::replace(&mut l.reservation, s.consumer.reservation()));
            let freed_own = held.as_ref().map_or(0, |h| h.size().saturating_sub(owed));
            let own_partition = l.partition;
            // The table spilled is part of this driver's map-task report.
            let mut report = l.exchange.as_ref().map(|_| ExchangeStats::new(PARTS));
            // Until the memory written is freed, it counts as about to be released,
            // so another driver's round that cannot spill waits for it instead of
            // failing. No arbitration inside: the writes run on the blocking pool,
            // their scratch a sync grow.
            let _writing = charged_to_writer(&mut combined, ctx);
            let (runs, report) = ctx
                .run_blocking(move || {
                    let mut runs = Vec::new();
                    if let Some(t) = &own {
                        if let Some(r) = report.as_mut() {
                            t.record_exchange(r);
                        }
                        runs.push(match held.as_mut() {
                            Some(h) => s.write_run_lent(t, h, 0, 0, own_partition)?,
                            None => s.write_run(t, 0, 0, own_partition)?,
                        });
                    }
                    drop((own, held));
                    for (p, t, mut r) in combined {
                        runs.push(s.write_run_lent(&t, &mut r, 0, 0, p)?);
                    }
                    Ok((runs, report))
                })
                .await?;
            if let (Some(mine), Some(r)) = (l.exchange.as_mut(), report) {
                mine.merge(&r);
            }
            lock(&g.inner).runs.extend(runs);
            // What the next step holds again stays on offer: arbitration fails at
            // once when a full pool shows nothing to ask (#1150).
            self.publish_spillable(l)?;
            Ok(pre + freed_own + freed_combined)
        })
    }

    fn spill_global<'a>(
        &'a self,
        g: &'a GlobalState,
        _target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let g = global(g)?;
            let (job, before) = {
                let mut inner = lock(&g.inner);
                if inner.row_merge || inner.disk_merge {
                    // Freed by the merge itself, between its tasks.
                    inner.spill_asked = true;
                    return Ok(0);
                }
                // A write of the combined tables' hook is in flight: its
                // runs are not in `runs` yet, and a free job would start
                // the disk phase without them.
                if inner.busy || inner.hook_writing || g.done.get().is_some() {
                    return Ok(0);
                }
                let before = held(&inner);
                match self.free_job(&mut inner, ctx) {
                    Some(job) => (job, before),
                    None => return Ok(0),
                }
            };
            self.run_job(g, ctx, job).await?;
            let after = held(&lock(&g.inner));
            ctx.consumer().signal().set_spillable_bytes(after);
            Ok(before.saturating_sub(after))
        })
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        let mut out = self.all_metrics();
        out.extend(
            self.sorted
                .as_ref()
                .map(|s| s.metrics())
                .unwrap_or_default(),
        );
        out
    }
}

pub(super) fn unit_weights(w: &Weights) -> bool {
    match w {
        Weights::Const(c) => *c == 1,
        Weights::Column(c) => c.values().iter().all(|&v| v == 1),
    }
}

/// The source side's per-driver state.
struct SourceLocal {
    consumer: Arc<ConsumerHandle>,
    reader: Option<SpillReader>,
    /// An open file of committed sorted runs' rows.
    sorted: Option<SpillReader>,
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
}

impl Source for HashAggregate {
    fn name(&self) -> &'static str {
        "HashAggregate"
    }

    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::clone(&self.core.output_schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let state = ctx.dependency().cloned();
        let state =
            state.ok_or_else(|| internal("aggregate read before it was built".to_owned()))?;
        global(&state)?;
        Ok(state)
    }

    fn max_parallelism(&self, g: &GlobalState) -> usize {
        global(g)
            .ok()
            .and_then(|g| g.done.get())
            .map_or(1, |f| f.chunks.max(1))
    }

    /// A global aggregate's final row is Spark's `SinglePartition`.
    fn single_partition(&self, _g: &GlobalState) -> bool {
        self.core.spec.group_by.is_empty()
            && matches!(self.core.spec.output, super::AggregateOutput::Final)
    }

    fn local_state(&self, ctx: &TaskContext, _g: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(SourceLocal {
            consumer: Arc::clone(ctx.consumer().consumer()),
            reader: None,
            sorted: None,
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
        }))
    }

    fn get_data<'a>(
        &'a self,
        l: &'a mut LocalState,
        g: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let l = downcast::<SourceLocal>(l)?;
            let g = global(g)?;
            if let Some(f) = &g.finished
                && let Some(b) = f.next(l).await?
            {
                return Ok(Some(b));
            }
            let out = &g
                .done
                .get()
                .ok_or_else(|| internal("aggregate read before it finalized".to_owned()))?
                .out;
            // An open file first; once read, claim the next one.
            let mut finished = false;
            if l.reader.is_some() {
                match read_file(l, None, true).await? {
                    Some(b) => return Ok(Some(b)),
                    None => finished = true,
                }
            }
            loop {
                let changed = out.changed.listen();
                match out.claim(std::mem::take(&mut finished), &l.consumer) {
                    // It may wait for another reader: never on a worker.
                    Claim::Chunk(piece, range) if piece.table.takes_turns() => {
                        let guard = l.query.blocking_started();
                        let made = run_blocking(&*l.executor, move || {
                            let _guard = guard;
                            piece.batch(range)
                        });
                        return made.await.map(Some);
                    }
                    Claim::Chunk(piece, range) => return piece.batch(range).map(Some),
                    Claim::Done => return Ok(None),
                    Claim::Failed(e) => return Err(e),
                    Claim::File(file, reserved) => {
                        match read_file(l, Some(file), reserved).await? {
                            Some(b) => return Ok(Some(b)),
                            None => finished = true,
                        }
                    }
                    // A spill of the unread chunks is being written.
                    Claim::Wait => changed.await,
                }
            }
        })
    }
}

/// Reads the next batch of the output file: `file` (just taken; its
/// reader's frames `reserved` already, or not) or the reader already open.
async fn read_file(
    l: &mut SourceLocal,
    file: Option<SpillFile>,
    reserved: bool,
) -> Result<Option<Batch>> {
    if let Some(f) = file.as_ref().filter(|_| !reserved) {
        // The reader's frames, reserved through the arbitrator before it
        // opens and cycled through the consumer's credit: a read is never
        // refused.
        let need = f.max_read_reservation();
        let mut lent = l.consumer.reservation();
        lent.grow(need).await.map_err(KrishivError::from)?;
        lent.shrink_to_credit(need);
    }
    let reader = l.reader.take();
    let consumer = Arc::clone(&l.consumer);
    // File I/O runs on the blocking pool, never on a worker.
    let guard = l.query.blocking_started();
    let (reader, next) = run_blocking(&*l.executor, move || {
        let _guard = guard;
        let mut r = match (reader, file) {
            (Some(r), _) => r,
            (None, Some(f)) => f
                .reader(consumer.reservation().releasing_to_credit())
                .map_err(KrishivError::from)?,
            (None, None) => return Err(internal("no output file".to_owned())),
        };
        let next = r.next().transpose().map_err(KrishivError::from)?;
        Ok((r, next))
    })
    .await?;
    if next.is_some() {
        l.reader = Some(reader);
    } else {
        drop(reader);
        l.consumer.release_credit();
    }
    Ok(next)
}
