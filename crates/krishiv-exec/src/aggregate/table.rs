// SPDX-License-Identifier: Apache-2.0
//! One aggregation hash table: distinct keys ([`KeyTable`]) and one
//! accumulator per aggregate, sized together and accounted as one.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_row::Rows;
use arrow_schema::{DataType, SchemaRef};
use krishiv_types::batch::{Batch, Weights};

use super::accumulator::{Accumulator, paired};
use super::rowtable::{RowPrepared, RowTable};
use super::udf::{UdfAcc, check_state, resolve};
use super::{AggregateExpr, AggregateFunction, AggregateOutput, AggregateSpec};
use crate::error::{Result, internal};
use crate::hash::{
    HashSeed, KeyEncoder, KeyTable, ProbeCount, ProbeTotals, partitions_at, spill_partition_at,
};
use crate::rows::RowLayout;

/// What every table of one aggregate shares.
#[derive(Debug)]
pub(crate) struct AggCore {
    pub(crate) spec: AggregateSpec,
    encoder: KeyEncoder,
    pub(crate) state_schema: SchemaRef,
    pub(crate) output_schema: SchemaRef,
    /// Each aggregate's columns in the state schema.
    pub(crate) ranges: Vec<Range<usize>>,
    /// The row layout of the keys, when every key type has one: fixed
    /// widths, strings and binaries (the row tables of
    /// `krishiv.exec.agg.rowLayout` need it; dictionary and nested keys keep
    /// the arrow-row [`KeyTable`]).
    pub(crate) rows: Option<RowLayout>,
    /// The decimal `(avg, sum)` pairs folded in one pass
    /// ([`paired::fold_pairs`]).
    pub(crate) pairs: Vec<(usize, usize)>,
    /// A `HAVING` over the values, evaluated before the keys are decoded
    /// (`output_filter.rs`); set by instantiation, `None` by default.
    pub(crate) output_filter: Option<super::output_filter::OutputFilter>,
    /// The bound of a top-N above on one value, tested before the keys are
    /// decoded (`output_filter.rs`); set by instantiation, `None` by default.
    pub(crate) output_bound: Option<super::output_filter::OutputBound>,
    /// Whether Spark runs both phases as one (`one_phase.rs`); set by
    /// instantiation, never by default.
    pub(super) one_phase: super::one_phase::OnePhase,
}

impl AggCore {
    pub(crate) fn new(spec: AggregateSpec) -> Result<Self> {
        let fields: Vec<_> = spec
            .group_by
            .iter()
            .map(|&k| {
                let f = spec.input.fields().get(k);
                f.cloned()
                    .ok_or_else(|| internal(format!("grouping column {k} out of range")))
            })
            .collect::<Result<_>>()?;
        let types: Vec<_> = fields.iter().map(|f| f.data_type().clone()).collect();
        let encoder = KeyEncoder::new(&types)?.sorting_maps_before(spec.unsorted_map_keys_from);
        // Every key gets a validity bit: batches may hold NULLs in a field
        // the spec's schema declares non-nullable (the arrow-row path
        // accepts them), and the row path must do what it does.
        let rows = (!types.is_empty())
            .then(|| RowLayout::new(&types, &vec![true; types.len()]).ok())
            .flatten();
        let state_schema = spec.state_schema()?;
        let output_schema = spec.output_schema()?;
        let mut ranges = Vec::with_capacity(spec.aggregates.len());
        let mut at = spec.group_by.len();
        for a in &spec.aggregates {
            // A worker without the UDF, or with another state under the
            // same version, refuses the plan before any row.
            if let AggregateFunction::Udf(call) = &a.function {
                check_state(&resolve(call, spec.udafs.as_ref())?, call)?;
            }
            let n = a.state_fields()?.len();
            ranges.push(at..at + n);
            at += n;
        }
        let pairs = paired::fold_pairs(&spec.aggregates);
        Ok(Self {
            spec,
            encoder,
            state_schema,
            output_schema,
            ranges,
            rows,
            pairs,
            output_filter: None,
            output_bound: None,
            one_phase: super::one_phase::OnePhase::default(),
        })
    }

    pub(crate) fn keys(&self) -> usize {
        self.spec.group_by.len()
    }

    /// The accumulator of aggregate `a`, with the spec's semantics flags.
    pub(crate) fn accumulator(&self, a: &AggregateExpr) -> Result<Accumulator> {
        if let AggregateFunction::Udf(call) = &a.function {
            let acc = UdfAcc::new(call, self.spec.udafs.as_ref(), self.spec.ansi)?;
            return Accumulator::udf(a, acc);
        }
        let acc = Accumulator::new(a, self.spec.ansi)?;
        let acc = acc.moment_rules(self.spec.moments);
        Ok(if self.one_phase.now() {
            acc
        } else {
            acc.in_phases()
        })
    }

    /// Row indices of a state batch per spill partition at `level` (level 0
    /// `level0_bits` wide).
    pub(crate) fn partitions_of(
        &self,
        batch: &RecordBatch,
        seed: &HashSeed,
        level: u32,
        level0_bits: u32,
    ) -> Result<Vec<Vec<u32>>> {
        let mut parts = vec![Vec::new(); partitions_at(level, level0_bits)];
        let rows = self.encode(&batch.columns()[..self.keys()], batch.num_rows())?;
        for (i, r) in rows.iter().enumerate() {
            let p = rows
                .as_ref()
                .map_or(0, |_| spill_partition_at(seed.hash(r), level, level0_bits));
            parts[p].push(u32::try_from(i).map_err(|_| internal("batch too large".to_owned()))?);
        }
        Ok(parts)
    }

    /// Encoded keys, or `None` for a global aggregate (one group).
    fn encode(&self, keys: &[ArrayRef], n: usize) -> Result<KeyRows> {
        if keys.is_empty() {
            return Ok(KeyRows(None, n));
        }
        Ok(KeyRows(Some(self.encoder.encode(keys)?), n))
    }
}

/// Encoded keys of a batch; `None` for a global aggregate.
pub(crate) struct KeyRows(Option<Rows>, usize);

impl KeyRows {
    fn bytes(&self) -> usize {
        self.0.as_ref().map_or(0, Rows::size)
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        let n = if self.0.is_some() { 0 } else { self.1 };
        self.0
            .iter()
            .flat_map(|r| r.iter().map(|row| row.data()))
            .chain(std::iter::repeat_n(&[][..], n))
    }

    fn as_ref(&self) -> Option<&Rows> {
        self.0.as_ref()
    }
}

/// A batch prepared for [`AggTable::apply`]: its keys are encoded, so the
/// table can tell how much memory the batch may need first.
pub(crate) struct Prepared {
    keys: KeyRows,
    cols: Vec<ArrayRef>,
    weights: Weights,
    /// The batch is partial states in the state layout (a spill file or a
    /// re-partitioned run).
    states: bool,
}

/// Groups and their accumulators.
#[derive(Debug)]
pub(crate) struct AggTable {
    core: Arc<AggCore>,
    seed: HashSeed,
    keys: KeyTable,
    accs: Vec<Accumulator>,
    ids: Vec<u32>,
    /// Where probe lengths go, for a detailed profile only.
    probes: Option<Arc<ProbeTotals>>,
    /// Counts reallocations of the key index (`EXPLAIN ANALYZE`).
    resizes: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl AggTable {
    pub(crate) fn new(core: &Arc<AggCore>, seed: &HashSeed) -> Result<Self> {
        let accs = core
            .spec
            .aggregates
            .iter()
            .map(|a| core.accumulator(a))
            .collect::<Result<Vec<_>>>()?;
        let mut t = Self {
            core: Arc::clone(core),
            seed: seed.clone(),
            keys: KeyTable::new(),
            accs,
            ids: Vec::new(),
            probes: None,
            resizes: None,
        };
        if core.keys() == 0 {
            // A global aggregate has its one group even with no input.
            t.accs.iter_mut().for_each(|a| a.resize(1));
        }
        Ok(t)
    }

    /// Counts probe lengths into `totals` (`ExecConfig::detailed_metrics`;
    /// `None`: not counted).
    pub(crate) fn with_probes(mut self, totals: Option<Arc<ProbeTotals>>) -> Self {
        self.probes = totals;
        self
    }

    /// Counts the reallocations of the key index into `counter`.
    pub(crate) fn with_resizes(
        mut self,
        counter: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> Self {
        self.resizes = counter;
        self
    }

    /// Where this table counts index reallocations, for its successor.
    pub(crate) fn resizes(&self) -> Option<Arc<std::sync::atomic::AtomicU64>> {
        self.resizes.clone()
    }

    /// Where this table counts probe lengths, for its successor.
    pub(crate) fn probes(&self) -> Option<Arc<ProbeTotals>> {
        self.probes.clone()
    }

    /// Buckets of the key index (its capacity).
    pub(crate) fn buckets(&self) -> usize {
        self.keys.buckets()
    }

    /// Whether spilling this table frees nothing worth a file: no groups,
    /// or a global aggregate's single group.
    pub(crate) fn not_worth_spilling(&self) -> bool {
        self.core.keys() == 0 || self.keys.is_empty()
    }

    /// Number of groups.
    pub(crate) fn len(&self) -> usize {
        if self.core.keys() == 0 {
            1
        } else {
            self.keys.len()
        }
    }

    /// The group of each row of the batch last [`apply`](Self::apply)ed.
    pub(crate) fn last_ids(&self) -> &[u32] {
        &self.ids
    }

    /// Bytes held.
    pub(crate) fn memory_size(&self) -> usize {
        self.keys.memory_size()
            + self.ids.capacity() * size_of::<u32>()
            + self.accs.iter().map(Accumulator::size).sum::<usize>()
    }

    /// [`memory_size`](Self::memory_size), and for a global aggregate what writing its one row takes beside it
    /// ([`Accumulator::output_bound`]). Grouped output is reserved a batch at a time where it is written
    /// ([`copy_bound`](Self::copy_bound)).
    pub(crate) fn size_with_output(&self) -> usize {
        let output = if self.core.keys() == 0 {
            self.accs
                .iter()
                .map(|a| a.output_bound(0))
                .fold(0, usize::saturating_add)
        } else {
            0
        };
        self.memory_size().saturating_add(output)
    }

    /// The bytes that writing the output or the partial states of groups `ids` takes beside a grouped table
    /// ([`Accumulator::output_bound`]); 0 for a global aggregate, which holds them already
    /// ([`size_with_output`](Self::size_with_output)).
    pub(crate) fn copy_bound(&self, ids: &[u32]) -> usize {
        if self.core.keys() == 0 {
            return 0;
        }
        super::accumulator::copy_bound(&self.accs, ids.iter().copied())
    }

    /// The most [`copy_bound`](Self::copy_bound) gives for one batch of groups.
    pub(crate) fn copy_headroom(&self) -> usize {
        if self.core.keys() == 0 {
            return 0;
        }
        super::accumulator::copy_headroom(&self.accs)
    }

    /// How many of `ids`, from the front, one batch of partial states takes: at least one when `ids` is not empty.
    pub(crate) fn state_prefix(&self, ids: &[u32]) -> usize {
        let cap = super::accumulator::batch_cap(&self.accs);
        super::accumulator::state_prefix(&self.accs, ids, &mut 0, cap)
    }

    /// The bytes that [`state_batch`](Self::state_batch) of groups `ids` takes at its peak, beside the table: an upper
    /// bound, if an aggregate UDF's state takes at most two copies of what it holds ([`Accumulator::copies_whole`]).
    pub(crate) fn states_bound(&self, ids: &[u32]) -> usize {
        /// A view, an offset and a validity byte of one value, or the slice a list is decoded from.
        const VALUE: usize = 32;
        /// The fewest bytes of an encoded key that one element of a list takes: two that frame it and a block of 8.
        const ELEMENT: usize = 10;
        /// The values beside the encoded bytes: those of one row, and those of one element of each list in it.
        fn values(ty: &DataType) -> (usize, usize) {
            match ty {
                DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
                    let (row, element) = values(f.data_type());
                    (1, row.saturating_add(element))
                }
                // Its elements have no bytes of their own where it is NULL.
                DataType::FixedSizeList(f, n) => {
                    let (row, element) = values(f.data_type());
                    let n = usize::try_from(*n).unwrap_or(0);
                    (row.saturating_mul(n).saturating_add(1), element)
                }
                DataType::Struct(fields) => (fields.iter().map(|f| values(f.data_type())))
                    .fold((1, 0), |a, b| {
                        (a.0.saturating_add(b.0), a.1.saturating_add(b.1))
                    }),
                _ => (1, 0),
            }
        }
        let keys = match self.core.keys() {
            0 => 0,
            _ => {
                let encoded = (ids.iter())
                    .map(|&g| self.keys.row(g as usize).len())
                    .fold(0, usize::saturating_add);
                let fixed = (self.core.encoder.types().iter())
                    .map(|ty| {
                        let (row, element) = values(ty);
                        (ids.len().saturating_mul(row))
                            .saturating_add((encoded / ELEMENT).saturating_mul(element))
                    })
                    .fold(0, usize::saturating_add);
                super::accumulator::column_bound(encoded, ids.len())
                    .saturating_add(fixed.saturating_mul(VALUE))
            }
        };
        (self.accs.iter()).map(|a| a.states_bound(ids)).fold(
            keys.saturating_add(self.states_overhead()),
            usize::saturating_add,
        )
    }

    /// What a batch of partial states takes whatever its rows are: the arrays themselves, their buffers' padding and
    /// first allocation, and the first block of each view column.
    fn states_overhead(&self) -> usize {
        fn column(ty: &DataType) -> usize {
            let inner = match ty {
                DataType::Utf8View | DataType::BinaryView => super::accumulator::VIEW_BLOCK,
                DataType::List(f)
                | DataType::LargeList(f)
                | DataType::FixedSizeList(f, _)
                | DataType::Map(f, _) => column(f.data_type()),
                DataType::Struct(fields) => (fields.iter())
                    .map(|f| column(f.data_type()))
                    .fold(0, usize::saturating_add),
                _ => 0,
            };
            inner.saturating_add(1_536)
        }
        (self.core.state_schema.fields().iter())
            .map(|f| column(f.data_type()))
            .fold(0, usize::saturating_add)
    }

    /// The bytes one batch of partial states may take beside a table of `total` bytes: see [`StatesRoom`].
    ///
    /// [`StatesRoom`]: super::keyed_state::StatesRoom
    pub(crate) fn states_room(&self, step: usize) -> super::keyed_state::StatesRoom {
        let largest = (self.accs.iter())
            .map(|a| a.largest_state(self.len()))
            .fold(0, usize::saturating_add);
        super::keyed_state::StatesRoom {
            copies: (self.accs.iter().map(Accumulator::copies_whole).max()).unwrap_or(0),
            step,
            least: largest.saturating_add(self.states_overhead()),
        }
    }

    /// Encodes the keys of an input batch (`states`: a batch in the state
    /// layout, else the operator's input).
    pub(crate) fn prepare(&self, batch: &Batch, states: bool) -> Result<Prepared> {
        let core = &self.core;
        let cols = batch.data().columns();
        let keys: Vec<ArrayRef> = if states {
            cols[..core.keys().min(cols.len())].to_vec()
        } else {
            core.spec
                .group_by
                .iter()
                .map(|&k| {
                    cols.get(k)
                        .cloned()
                        .ok_or_else(|| internal(format!("grouping column {k} missing")))
                })
                .collect::<Result<_>>()?
        };
        Ok(Prepared {
            keys: core.encode(&keys, batch.num_rows())?,
            cols: cols.to_vec(),
            weights: batch.weights().clone(),
            states,
        })
    }

    /// [`memory_size`](Self::memory_size) after [`apply`](Self::apply)ing
    /// `p` (an upper bound).
    pub(crate) fn projected(&self, p: &Prepared) -> usize {
        let new = if self.core.keys() == 0 { 0 } else { p.keys.1 };
        self.keys.projected_size(new, p.keys.bytes())
            + crate::hash::grown(&self.ids, p.keys.1) * size_of::<u32>()
            + self
                .accs
                .iter()
                .zip(&self.core.ranges)
                .map(|(a, r)| {
                    // The value column, then the ordering keys.
                    let at = |n: usize| {
                        let i = if p.states {
                            Some(r.start + n)
                        } else {
                            a.args().get(n).copied()
                        };
                        i.and_then(|i| p.cols.get(i))
                    };
                    a.projected(new, &at, p.states)
                })
                .sum::<usize>()
    }

    /// Folds a prepared batch in. Call after reserving
    /// [`projected`](Self::projected) bytes.
    pub(crate) fn apply(&mut self, p: &Prepared) -> Result<()> {
        let n = p.keys.1;
        let mut ids = std::mem::take(&mut self.ids);
        if let Some(rows) = p.keys.as_ref() {
            let before = self.keys.buckets();
            self.keys.reserve(n, p.keys.bytes());
            if self.keys.buckets() != before
                && let Some(c) = &self.resizes
            {
                c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            self.accs.iter_mut().for_each(|a| a.reserve(n));
            match &self.probes {
                Some(totals) => {
                    let mut count = ProbeCount::default();
                    self.keys
                        .find_or_insert_counted(rows, &self.seed, &mut ids, &mut count)?;
                    totals.add(&count);
                }
                None => {
                    self.keys.find_or_insert(rows, &self.seed, &mut ids)?;
                }
            }
            let len = self.keys.len();
            self.accs.iter_mut().for_each(|a| a.resize(len));
        } else {
            ids.clear();
            ids.resize(n, 0);
        }
        let result = if p.states {
            let core = Arc::clone(&self.core);
            self.accs
                .iter_mut()
                .zip(&core.ranges)
                .try_for_each(|(a, r)| a.merge(&ids, &p.cols[r.clone()]))
        } else {
            let pairs = &self.core.pairs;
            paired::update_all(&mut self.accs, pairs, &ids, &p.cols, &p.weights)
        };
        self.ids = ids;
        result
    }

    /// The partial states of groups `ids`, in the state layout.
    pub(crate) fn state_batch(&self, ids: &[u32]) -> Result<RecordBatch> {
        let mut cols = self.key_columns(ids)?;
        for a in &self.accs {
            cols.extend(a.state(ids)?);
        }
        batch(&self.core.state_schema, cols, ids.len())
    }

    /// [`Accumulator::takes_turns`] of any of its accumulators.
    pub(crate) fn takes_turns(&self) -> bool {
        self.accs.iter().any(Accumulator::takes_turns)
    }

    /// The node's output for groups `ids`: final values or partial states.
    pub(crate) fn output_batch(&self, ids: &[u32]) -> Result<RecordBatch> {
        if self.core.spec.output == AggregateOutput::Partial {
            return self.state_batch(ids);
        }
        let values = self
            .accs
            .iter()
            .map(|a| a.evaluate(ids))
            .collect::<Result<_>>()?;
        super::output_filter::output_rows(&self.core, ids, values, |ids| self.key_columns(ids))
    }

    fn key_columns(&self, ids: &[u32]) -> Result<Vec<ArrayRef>> {
        if self.core.keys() == 0 {
            return Ok(Vec::new());
        }
        self.core
            .encoder
            .decode(&self.keys, ids.iter().map(|&i| i as usize))
    }

    /// The bytes `states_of_rows` builds per input row beyond the batch: the sketches of one-row groups.
    pub(crate) fn bypass_row_bytes(core: &AggCore) -> Result<usize> {
        let mut bytes = 0_usize;
        for a in &core.spec.aggregates {
            bytes = bytes.saturating_add(core.accumulator(a)?.bypass_group_bytes());
        }
        Ok(bytes)
    }

    /// The partial states of each row of `batch` as its own group: a
    /// partial aggregate's pass-through (bypass) output.
    pub(crate) fn states_of_rows(core: &AggCore, batch: &Batch) -> Result<RecordBatch> {
        let n = batch.num_rows();
        let cols = batch.data().columns();
        let mut out = Vec::new();
        for &k in &core.spec.group_by {
            out.push(
                cols.get(k)
                    .cloned()
                    .ok_or_else(|| internal(format!("grouping column {k} missing")))?,
            );
        }
        let ids: Vec<u32> =
            (0..u32::try_from(n).map_err(|_| internal("batch too large".to_owned()))?).collect();
        for a in &core.spec.aggregates {
            let mut acc = core.accumulator(a)?;
            acc.reserve(n);
            acc.resize(n);
            acc.update(&ids, cols, batch.weights())?;
            out.extend(acc.state(&ids)?);
        }
        self::batch(&core.state_schema, out, n)
    }

    /// Group ids per spill partition at `level` (level 0 `level0_bits` wide).
    pub(crate) fn ids_by_partition(&self, level: u32, level0_bits: u32) -> Vec<Vec<u32>> {
        let mut parts = vec![Vec::new(); partitions_at(level, level0_bits)];
        if self.core.keys() == 0 {
            parts[0].push(0);
            return parts;
        }
        for (id, &h) in (0u32..).zip(self.keys.hashes()) {
            parts[spill_partition_at(h, level, level0_bits)].push(id);
        }
        parts
    }
}

pub(crate) fn batch(schema: &SchemaRef, cols: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        cols,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|e| internal(e.to_string()))
}

/// A table of either layout: the arrow-row [`AggTable`] (default) or a
/// [`RowTable`] (`krishiv.exec.agg.rowLayout`, fixed-width keys). Group
/// "ids" are positions for an `AggTable` and row references for a
/// `RowTable`; [`ids`](Self::ids) maps positions to ids for both.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "one table per partition, built once and never moved in a loop; a box adds an indirection on every batch"
)]
pub(crate) enum Table {
    Keys(AggTable),
    Rows(RowTable),
}

/// A batch prepared for [`Table::apply`].
pub(crate) enum TablePrepared {
    Keys(Prepared),
    Rows(RowPrepared),
}

impl Table {
    /// The hash [`record_exchange`](Self::record_exchange) reports for each
    /// row of `keys` (the grouping key columns): what this table would
    /// store for them, so groups kept out of it (committed sorted runs)
    /// count in a fused aggregate's exchange report as its own do.
    pub(crate) fn key_hashes(&self, keys: &[ArrayRef], n: usize) -> Result<Vec<u64>> {
        Ok(match self {
            Self::Keys(t) if t.core.keys() == 0 => vec![0; n],
            Self::Keys(t) => t
                .core
                .encode(keys, n)?
                .iter()
                .map(|r| t.seed.hash(r))
                .collect(),
            Self::Rows(t) => t.key_hashes(keys)?,
        })
    }

    /// Widens a narrow row table that is due to (`early`: while its input
    /// is still being folded, see [`RowTable::wants_widen_early`]), if
    /// `reserve` grants the bytes it needs while it runs (returned to the
    /// caller after); a table that cannot stays narrow. No-op for other
    /// tables. Returns the rows copied when it widened.
    pub(crate) fn widen_if(
        &mut self,
        early: bool,
        reserve: impl FnOnce(usize) -> bool,
    ) -> Result<Option<usize>> {
        if let Self::Rows(t) = self
            && (if early {
                t.wants_widen_early()
            } else {
                t.wants_widen()
            })
            && reserve(t.widen_bytes())
        {
            let rows = t.len();
            t.widen()?;
            return Ok(Some(rows));
        }
        Ok(None)
    }

    /// Frees a row table's direct-path scratch (`RowTable::release_direct`);
    /// `true` when it freed something.
    pub(crate) fn release_direct(&self) -> bool {
        match self {
            Self::Keys(_) => false,
            Self::Rows(t) => t.release_direct(),
        }
    }

    pub(crate) fn not_worth_spilling(&self) -> bool {
        match self {
            Self::Keys(t) => t.not_worth_spilling(),
            Self::Rows(t) => t.len() == 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Keys(t) => t.len(),
            Self::Rows(t) => t.len(),
        }
    }

    /// Counts each of the table's rows (groups, or a cleared fixed index's
    /// duplicates) into `into` by its stored key hash, each with an even
    /// share of the table's bytes: what an exchange after this table's
    /// partial phase would carry (`physical::fused_aggregate`). A row table
    /// with per-partition sketches reports those; others (columnar tables,
    /// row tables under the sketches' row count or still narrow) walk their
    /// stored hashes.
    pub(crate) fn record_exchange(&self, into: &mut crate::ExchangeStats) {
        let n = self.len();
        if n == 0 {
            return;
        }
        let per = u64::try_from(self.memory_size() / n).unwrap_or(u64::MAX);
        match self {
            Self::Keys(t) if t.core.keys() == 0 => into.add(0, per),
            Self::Keys(t) => {
                for &h in t.keys.hashes() {
                    into.add(h, per);
                }
            }
            // A large thread-local table already sketches its radix
            // partitions (the same top bits of `h`, the same precision):
            // its report costs a sketch merge per partition, not a walk.
            Self::Rows(t) => match t.sketches() {
                Some(sketches)
                    if sketches.len() == into.partition_count()
                        && t.part_count() == sketches.len() =>
                {
                    for (p, sketch) in sketches.iter().enumerate() {
                        let rows = t.part_len(p) as u64;
                        into.add_partition(p, rows, rows * per, sketch);
                    }
                }
                _ => t.for_each_hash(|h| into.add(h, per)),
            },
        }
    }

    pub(crate) fn memory_size(&self) -> usize {
        match self {
            Self::Keys(t) => t.memory_size(),
            Self::Rows(t) => t.memory_size(),
        }
    }

    /// Buckets of the key index (its capacity).
    pub(crate) fn buckets(&self) -> usize {
        match self {
            Self::Keys(t) => t.buckets(),
            Self::Rows(t) => t.buckets(),
        }
    }

    pub(crate) fn prepare(&self, batch: &Batch, states: bool) -> Result<TablePrepared> {
        Ok(match self {
            Self::Keys(t) => TablePrepared::Keys(t.prepare(batch, states)?),
            Self::Rows(t) => TablePrepared::Rows(t.prepare(batch, states)?),
        })
    }

    pub(crate) fn projected(&self, p: &TablePrepared) -> Result<usize> {
        match (self, p) {
            (Self::Keys(t), TablePrepared::Keys(p)) => Ok(t.projected(p)),
            (Self::Rows(t), TablePrepared::Rows(p)) => Ok(t.projected(p)),
            _ => Err(mixed()),
        }
    }

    /// Bytes [`apply`](Self::apply) needs while it runs, beyond
    /// [`projected`](Self::projected), and frees before it returns: a row
    /// table's scatter of the batch over its partitions.
    pub(crate) fn transient(&self, p: &TablePrepared) -> usize {
        match (self, p) {
            (Self::Rows(t), TablePrepared::Rows(p)) => t.transient(p),
            _ => 0,
        }
    }

    pub(crate) fn apply(&mut self, p: &TablePrepared) -> Result<()> {
        match (self, p) {
            (Self::Keys(t), TablePrepared::Keys(p)) => t.apply(p),
            (Self::Rows(t), TablePrepared::Rows(p)) => t.apply(p),
            _ => Err(mixed()),
        }
    }

    /// The ids of the groups at positions `range`.
    pub(crate) fn ids(&self, range: Range<usize>) -> Vec<u32> {
        match self {
            Self::Keys(_) => range
                .map(|i| u32::try_from(i).unwrap_or(u32::MAX))
                .collect(),
            Self::Rows(t) => t.ids(range),
        }
    }

    /// The ids of the groups at positions `range`, cut where their partial states pass
    /// [`batch_cap`](super::accumulator::batch_cap): at least one group.
    pub(crate) fn state_ids(&self, range: Range<usize>) -> Vec<u32> {
        match self {
            Self::Keys(t) => {
                let mut ids = self.ids(range);
                let n = t.state_prefix(&ids);
                ids.truncate(n);
                ids
            }
            Self::Rows(t) => t.state_ids(range),
        }
    }

    /// How many of `ids`, from the front, one batch of partial states takes ([`state_ids`](Self::state_ids)'s
    /// byte bound): at least one when `ids` is not empty.
    pub(crate) fn state_cut(&self, ids: &[u32]) -> usize {
        match self {
            Self::Keys(t) => t.state_prefix(ids),
            Self::Rows(t) => t.state_cut(ids),
        }
    }

    /// The bytes held while the table's output is written: see [`AggTable::size_with_output`].
    pub(crate) fn size_with_output(&self) -> usize {
        match self {
            Self::Keys(t) => t.size_with_output(),
            Self::Rows(t) => t.memory_size(),
        }
    }

    /// The bytes [`state_batch`](Self::state_batch) builds for the partial states of groups `ids`
    /// ([`Accumulator::build_bound`], summed).
    pub(crate) fn build_bound(&self, ids: &[u32]) -> usize {
        match self {
            Self::Keys(t) => ids
                .iter()
                .map(|&g| {
                    t.accs
                        .iter()
                        .map(|a| a.build_bound(g))
                        .fold(0, usize::saturating_add)
                })
                .fold(0, usize::saturating_add),
            Self::Rows(t) => t.build_bound(ids),
        }
    }

    /// The bytes that writing groups `ids` takes beside the table: see [`AggTable::copy_bound`].
    pub(crate) fn copy_bound(&self, ids: &[u32]) -> usize {
        match self {
            Self::Keys(t) => t.copy_bound(ids),
            Self::Rows(t) => t.copy_bound(ids),
        }
    }

    pub(crate) fn state_batch(&self, ids: &[u32]) -> Result<RecordBatch> {
        match self {
            Self::Keys(t) => t.state_batch(ids),
            Self::Rows(t) => t.state_batch(ids),
        }
    }

    /// Whether [`output_batch`](Self::output_batch) may wait for another
    /// reader's: never call it on a worker then.
    pub(crate) fn takes_turns(&self) -> bool {
        match self {
            Self::Keys(t) => t.takes_turns(),
            Self::Rows(t) => t.takes_turns(),
        }
    }

    pub(crate) fn output_batch(&self, ids: &[u32]) -> Result<RecordBatch> {
        match self {
            Self::Keys(t) => t.output_batch(ids),
            Self::Rows(t) => t.output_batch(ids),
        }
    }

    /// Group ids per spill partition at `level` (level 0 `level0_bits`
    /// wide), of the groups at positions `from..` (ids are positions only
    /// for an `AggTable`).
    pub(crate) fn ids_by_partition(
        &self,
        level: u32,
        level0_bits: u32,
        from: usize,
    ) -> Vec<Vec<u32>> {
        match self {
            Self::Keys(t) => {
                let mut parts = t.ids_by_partition(level, level0_bits);
                for ids in &mut parts {
                    ids.retain(|&i| i as usize >= from);
                }
                parts
            }
            Self::Rows(t) => t.ids_by_partition(level, level0_bits, from),
        }
    }

    /// Row indices of a state batch per spill partition at `level`, by the
    /// same function as [`ids_by_partition`](Self::ids_by_partition).
    pub(crate) fn partitions_of(
        &self,
        b: &RecordBatch,
        level: u32,
        level0_bits: u32,
    ) -> Result<Vec<Vec<u32>>> {
        match self {
            Self::Keys(t) => t.core.partitions_of(b, &t.seed, level, level0_bits),
            Self::Rows(t) => t.partitions_of(b, level, level0_bits),
        }
    }
}

fn mixed() -> krishiv_common::error::KrishivError {
    internal("a batch prepared for another table layout".to_owned())
}

/// Bytes a copy of `a`'s rows takes (`take`, the row tables' gather): its
/// own range of its buffers, not a slice's parent's, plus a cache line of
/// allocation padding per buffer. A view array's copy holds its views and
/// shares the data buffers.
pub(crate) fn own_bytes(a: &dyn Array) -> usize {
    let nulls = a.nulls().map_or(0, |n| n.len().div_ceil(8) + 64);
    if matches!(a.data_type(), DataType::Utf8View | DataType::BinaryView) {
        return a.len() * size_of::<u128>() + 64 + nulls;
    }
    let d = a.to_data();
    d.get_slice_memory_size().map_or_else(
        |_| a.get_array_memory_size(),
        |b| b + 64 * (d.buffers().len() + d.child_data().len() + 1),
    )
}
