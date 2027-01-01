// SPDX-License-Identifier: Apache-2.0
//! The streaming first phase of a two-phase aggregation: a flushable
//! partial aggregate with adaptive bypass (after Velox's flushable partial
//! aggregation).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_schema::SchemaRef;
use krishiv_memory::{ConsumerHandle, MemoryError, Reservation};
use krishiv_types::batch::Batch;

use super::table::{AggCore, AggTable};
use super::{AggregateOutput, AggregateSpec};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::hash::HashSeed;

/// The most bytes of one-row count-min sketches a bypassed batch may build unreserved.
const BYPASS_SKETCH_BYTES: usize = 1 << 20;
use crate::operator::{LocalState, Operator, OperatorOutput};

/// When a [`PartialAggregate`] gives up aggregating.
///
/// After a driver has seen at least [`min_rows`](Self::min_rows) input rows,
/// if it has produced at least [`max_group_percent`](Self::max_group_percent)
/// groups per 100 input rows (flushed and held, across flushes) (it reduces the data by less than
/// `100 − max_group_percent` percent), it flushes the table and passes every
/// later row through as its own partial state: the final phase does all the
/// work and the partial phase stops costing a hash probe per row. The
/// defaults (100,000 rows, 80%) are Velox's
/// `abandon_partial_aggregation_min_rows` / `_min_pct`.
///
/// A bypassing phase emits a key more than once, so a plan with
/// [`unique_keys`](crate::physical::AggregatePlan::unique_keys) must never
/// run under one (it instantiates as a [`HashAggregate`](super::HashAggregate)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BypassPolicy {
    /// Input rows a driver sees before it may switch to pass-through.
    pub min_rows: u64,
    /// Groups per 100 input rows at or above which it switches.
    pub max_group_percent: u64,
    /// Table bytes at which the table is flushed downstream instead of
    /// growing (flushable partial aggregation; never spills). Each driver's
    /// table is also capped at 1/8 of the query pool's limit divided by the
    /// worker slots, so partial tables never hold the memory the final
    /// phase needs (they cannot be asked to spill).
    pub max_table_bytes: usize,
}

impl Default for BypassPolicy {
    fn default() -> Self {
        Self {
            min_rows: 100_000,
            max_group_percent: 80,
            max_table_bytes: 16 << 20,
        }
    }
}

/// The first phase of a two-phase aggregation: aggregates raw rows into
/// partial states per driver and streams them out (to an exchange, or to a
/// [`HashAggregate`](super::HashAggregate) that merges them). It flushes
/// when its table is full or memory is short, never spills, and bypasses
/// itself when it does not reduce its input ([`BypassPolicy`]). Its output
/// may hold a key more than once, so a plan with
/// [`unique_keys`](crate::physical::AggregatePlan::unique_keys) never
/// lowers to it; no plan builds one today (only tests do).
#[derive(Debug)]
pub struct PartialAggregate {
    core: Arc<AggCore>,
    policy: BypassPolicy,
    seed: HashSeed,
    flushes: AtomicU64,
    /// Probe lengths of every driver's table (a detailed profile only).
    probes: Arc<crate::hash::ProbeTotals>,
    /// Reallocations of the drivers' table indexes.
    resizes: Arc<AtomicU64>,
    bypassed_drivers: AtomicU64,
    bypassed_rows: AtomicU64,
}

struct Local {
    table: AggTable,
    reservation: Reservation,
    consumer: Arc<ConsumerHandle>,
    rows: u64,
    /// Groups already flushed: with `rows`, the reduction across flushes.
    flushed_groups: u64,
    bypass: bool,
    /// `finish` has started.
    finished: bool,
    /// A full table being emitted, and the next group to emit.
    draining: Option<(AggTable, Reservation, usize)>,
    batch_size: usize,
    /// This driver's table cap (see [`BypassPolicy::max_table_bytes`]).
    cap: usize,
}

impl PartialAggregate {
    /// A partial aggregate; `spec.output` must be
    /// [`AggregateOutput::Partial`]. `seed` is the query's
    /// `ExecConfig::seed`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a final-output spec; typing errors.
    pub fn new(spec: AggregateSpec, policy: BypassPolicy, seed: Option<u64>) -> Result<Arc<Self>> {
        if spec.output != AggregateOutput::Partial {
            return Err(internal(
                "a partial aggregate emits partial states".to_owned(),
            ));
        }
        Ok(Arc::new(Self {
            core: Arc::new(AggCore::new(spec)?),
            policy,
            seed: HashSeed::new(seed),
            flushes: AtomicU64::new(0),
            probes: Arc::default(),
            resizes: Arc::default(),
            bypassed_drivers: AtomicU64::new(0),
            bypassed_rows: AtomicU64::new(0),
        }))
    }

    /// Drivers that switched to pass-through.
    pub fn bypassed_drivers(&self) -> u64 {
        self.bypassed_drivers.load(Ordering::Relaxed)
    }

    /// Moves the table out to be emitted chunk by chunk.
    fn start_drain(&self, l: &mut Local) -> Result<()> {
        let fresh = AggTable::new(&self.core, &self.seed)?
            .with_probes(l.table.probes())
            .with_resizes(l.table.resizes());
        let table = std::mem::replace(&mut l.table, fresh);
        let table_groups = table.len() as u64;
        let reservation = std::mem::replace(&mut l.reservation, l.consumer.reservation());
        l.draining = Some((table, reservation, 0));
        l.flushed_groups += table_groups;
        self.flushes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// The next chunk of the table being emitted, if any. The copy of count-min sketches is reserved before it is
    /// built, in the table's reservation: what folding kept for it ([`AggTable::copy_headroom`]) is there already.
    fn drain_one(l: &mut Local) -> Result<Drained> {
        let Some((table, reservation, next)) = l.draining.as_mut() else {
            return Ok(Drained::Empty);
        };
        let (start, len) = (*next, table.len());
        let end = (start + l.batch_size).min(len);
        let mut ids: Vec<u32> = (start..end)
            .map(|i| u32::try_from(i).unwrap_or(u32::MAX))
            .collect();
        // Large sketches cut the chunk by bytes: its rows are written beside the table.
        ids.truncate(table.state_prefix(&ids));
        let need = table.copy_bound(&ids);
        if need > 0 {
            let want = table.memory_size().saturating_add(need);
            let missing = want.saturating_sub(reservation.size());
            if missing > 0
                && let Err(e) = reservation.try_grow(missing)
            {
                return Ok(Drained::Refused(missing, e));
            }
        }
        let end = start + ids.len();
        *next = end;
        let out = (start < end).then(|| table.state_batch(&ids)).transpose()?;
        if end >= len {
            l.draining = None;
        }
        Ok(out.map_or(Drained::Empty, |b| Drained::Batch(Batch::new(b))))
    }
}

/// What a step of emitting a table gave.
enum Drained {
    Batch(Batch),
    /// No table is being emitted.
    Empty,
    /// The pool refused the chunk's copy, this many bytes: nothing was emitted.
    Refused(usize, MemoryError),
}

impl Drained {
    /// For `finish`, which cannot ask the driver for memory.
    fn into_batch(self) -> Result<Option<Batch>> {
        match self {
            Self::Batch(b) => Ok(Some(b)),
            Self::Empty => Ok(None),
            Self::Refused(_, e) => Err(e.into()),
        }
    }
}

fn downcast(l: &mut LocalState) -> Result<&mut Local> {
    l.downcast_mut::<Local>()
        .ok_or_else(|| internal("wrong local state for PartialAggregate".to_owned()))
}

impl Operator for PartialAggregate {
    fn lane_safe(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "PartialAggregate"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.core.state_schema)
    }

    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
        let consumer = Arc::clone(ctx.consumer().consumer());
        let share = ctx
            .query()
            .pool()
            .limit()
            .map_or(usize::MAX, |l| l / 8 / ctx.executor().parallelism().max(1));
        Ok(Box::new(Local {
            cap: self.policy.max_table_bytes.min(share),
            table: AggTable::new(&self.core, &self.seed)?
                .with_probes(
                    ctx.query()
                        .config()
                        .detailed_metrics
                        .then(|| Arc::clone(&self.probes)),
                )
                .with_resizes(Some(Arc::clone(&self.resizes))),
            reservation: consumer.reservation(),
            consumer,
            rows: 0,
            flushed_groups: 0,
            bypass: false,
            finished: false,
            draining: None,
            batch_size: ctx.query().config().batch_size.max(1),
        }))
    }

    fn execute(&self, input: &Batch, l: &mut LocalState) -> Result<OperatorOutput> {
        let l = downcast(l)?;
        match Self::drain_one(l)? {
            Drained::Batch(b) => return Ok(OperatorOutput::HaveMoreOutput(b)),
            Drained::Refused(bytes, _) => return Ok(OperatorOutput::NeedMemory { bytes }),
            Drained::Empty => {}
        }
        if self.core.spec.require_unit_weights && !super::sink::unit_weights(input.weights()) {
            return Err(super::unsupported(
                "DISTINCT over rows with weights other than 1 (needs incremental view maintenance)"
                    .to_owned(),
            ));
        }
        // A row of a count-min sketch builds one sketch per input row, unreserved: a batch of them past
        // `BYPASS_SKETCH_BYTES` goes through the table instead, which reserves (or asks for memory, or fails).
        if l.bypass
            && AggTable::bypass_row_bytes(&self.core)?.saturating_mul(input.num_rows())
                <= BYPASS_SKETCH_BYTES
        {
            self.bypassed_rows
                .fetch_add(input.num_rows() as u64, Ordering::Relaxed);
            let out = AggTable::states_of_rows(&self.core, input)?;
            return Ok(OperatorOutput::NeedMoreInput(Some(Batch::new(out))));
        }
        let p = l.table.prepare(input, false)?;
        let want = l.table.projected(&p);
        // Room to emit one batch of count-min sketches is kept from the first row on: `finish` cannot ask for it.
        let headroom = l.table.copy_headroom();
        let need = want
            .saturating_add(headroom)
            .saturating_sub(l.reservation.size());
        let fits = want <= l.cap && (need == 0 || l.reservation.try_grow(need).is_ok());
        if !fits {
            if !l.table.not_worth_spilling() {
                // Flush instead of growing; the input is retried after.
                self.start_drain(l)?;
                match Self::drain_one(l)? {
                    Drained::Batch(b) => return Ok(OperatorOutput::HaveMoreOutput(b)),
                    Drained::Refused(bytes, _) => return Ok(OperatorOutput::NeedMemory { bytes }),
                    Drained::Empty => {}
                }
            }
            if need > 0 && l.reservation.try_grow(need).is_err() {
                return Ok(OperatorOutput::NeedMemory { bytes: need });
            }
        }
        l.table.apply(&p)?;
        let keep = l.table.memory_size().saturating_add(headroom);
        // A fold that outgrew its projection (an aggregate UDF reports its
        // size only after it folds) is charged now, or the table flushes.
        let over = keep.saturating_sub(l.reservation.size());
        if over > 0 && l.reservation.try_grow(over).is_err() {
            // The input is folded: the flush drains from the next call on.
            l.rows += input.num_rows() as u64;
            self.start_drain(l)?;
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        l.reservation
            .shrink(l.reservation.size().saturating_sub(keep));
        l.rows += input.num_rows() as u64;
        let groups = l.flushed_groups + l.table.len() as u64;
        if l.rows >= self.policy.min_rows
            && groups.saturating_mul(100) >= l.rows.saturating_mul(self.policy.max_group_percent)
        {
            l.bypass = true;
            self.bypassed_drivers.fetch_add(1, Ordering::Relaxed);
            self.start_drain(l)?;
        }
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    fn finish(&self, l: &mut LocalState) -> Result<Option<Batch>> {
        let l = downcast(l)?;
        if let Some(b) = Self::drain_one(l)?.into_batch()? {
            return Ok(Some(b));
        }
        if !l.finished && l.table.len() > 0 {
            // A global aggregate's group exists with no input, and its state is written beside the table: reserve
            // what that builds.
            let need = l
                .table
                .size_with_output()
                .saturating_sub(l.reservation.size());
            if need > 0 {
                l.reservation.try_grow(need)?;
            }
            l.finished = true;
            self.start_drain(l)?;
            return Self::drain_one(l)?.into_batch();
        }
        Ok(None)
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        let mut out = crate::metrics::counts([
            ("flushes", self.flushes.load(Ordering::Relaxed)),
            ("bypassed_drivers", self.bypassed_drivers()),
            ("bypassed_rows", self.bypassed_rows.load(Ordering::Relaxed)),
            ("hash_resizes", self.resizes.load(Ordering::Relaxed)),
        ]);
        out.extend(crate::metrics::probe_metrics(&self.probes.get()));
        out
    }
}
