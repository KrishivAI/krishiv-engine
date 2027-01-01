// SPDX-License-Identifier: Apache-2.0
//! Sorted runs: groups aggregated per run of equal keys, without the hash
//! table, where a scan proved its row groups' key ranges (design
//! `P3-sortagg-morsel-runs.md` §3, §4).
//!
//! The scan fills a [`SortedBounds`] cell with its row groups' ranges of
//! the one grouping key. A key strictly inside a range (`Interior`) has
//! every row in that row group (P1), which one morsel reads whole and in
//! order; the morsel's driver alone sees the key. Per driver, next to its
//! hash table, a run table aggregates each run (a stretch of equal keys)
//! with the same accumulators, ids handed out in order. A run of key `k`
//! is committed once a row with a key above its row group's max arrived in
//! the morsel with no decrease, or the morsel ended with none: then its
//! row group was read whole and in order, so the run holds all of `k`'s
//! rows. Committed runs become output rows at once (through the output
//! filter), held in [`Finished`] and read before the hash table's output.
//!
//! Every other row takes the hash path: NULL keys, keys at a range's end
//! (another row group may hold them), keys in no range (statistics that
//! lie), and every row of a morsel after a decrease (a key below the last
//! non-NULL key of the morsel). At the first decrease the morsel's pending
//! runs move to the hash table as states; so does a spill. A key thus
//! reaches either one committed run or the hash table, never both.
//!
//! The run table is charged to the driver's consumer; a committed run's
//! output is reserved there too (so a refusal is the driver's `NeedMemory`)
//! and then moved to [`Finished`]'s own consumer. Held rows are finished
//! output that no driver owns, so they are spilled through a hook of their
//! own (any arbitration round can ask it), and the driver's own spill
//! writes them first, before it moves pending runs to the hash table and
//! writes the table.
//!
//! An aggregation with a `count_min_sketch` never takes this path: one group
//! can hold as much as the query may use, and only the hash path reserves the
//! copies of its counters before it makes them.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanArray, Int8Array, Int16Array, Int32Array,
    Int64Array, PrimitiveArray, RecordBatch,
};
use arrow_schema::DataType;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_io::key_bounds::{KeyPlace, KeyRanges};
use krishiv_memory::{ConsumerHandle, Reservation, SpillFile, SpillReader};
use krishiv_types::batch::{Batch, Weights};

use super::{BatchId, HashAggregate, Local, SourceLocal, Spiller, batch_id, reserve_to};
use crate::aggregate::accumulator::{Accumulator, paired};
use crate::aggregate::table::{AggCore, batch};
use crate::aggregate::{AggregateExpr, AggregateFunction};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::executor::{Executor, run_blocking};
use crate::metrics::{ExtraMetrics, Metric, counts};
use crate::operator::SinkStatus;
use crate::operators::{BoundsRefusal, SortedBounds};
use crate::output_spill::{OutputSpill, SpillUnread, is_refusal};
use crate::sync::{Event, Mutex, lock};

/// The proof an aggregate reads and its run-path counters (on the
/// operator, shared by its drivers).
#[derive(Debug)]
pub(crate) struct SortedRuns {
    cell: Arc<SortedBounds>,
    /// The grouping key's input column.
    key: usize,
    /// The cell as first read, by any driver: every driver and
    /// [`coalesce_input`](crate::operator::Sink::coalesce_input) answer
    /// from the same look, so a driver never takes the run path over
    /// coalesced input. The scan fills the cell before any driver of the
    /// pipeline is built (`runner.rs`), so the first look sees it filled.
    latch: OnceLock<Option<KeyRanges>>,
    committed: AtomicU64,
    rows: AtomicU64,
    fallbacks: AtomicU64,
    outside: AtomicU64,
    /// Drivers that left the run path after [`LEAVE_AFTER`] morsels with no
    /// run committed.
    left: AtomicU64,
    /// Files the held rows' hook wrote.
    held_spills: AtomicU64,
    /// Batches taken part-way and then retried (tests only read it).
    resumed: AtomicU64,
    /// Driver spills that waited for a held-rows write already running
    /// (tests only read it).
    waited: AtomicU64,
}

impl SortedRuns {
    pub(crate) fn new(cell: Arc<SortedBounds>, key: usize) -> Self {
        Self {
            cell,
            key,
            latch: OnceLock::new(),
            committed: AtomicU64::new(0),
            rows: AtomicU64::new(0),
            fallbacks: AtomicU64::new(0),
            outside: AtomicU64::new(0),
            left: AtomicU64::new(0),
            held_spills: AtomicU64::new(0),
            resumed: AtomicU64::new(0),
            waited: AtomicU64::new(0),
        }
    }

    /// Batches the driver retried after a part-way `NeedMemory`.
    #[cfg(test)]
    pub(crate) fn resumed(&self) -> u64 {
        self.resumed.load(AtomicOrdering::Relaxed)
    }

    /// Driver spills that waited for a held-rows write already running.
    #[cfg(test)]
    pub(crate) fn waited(&self) -> u64 {
        self.waited.load(AtomicOrdering::Relaxed)
    }

    /// The proved ranges, when the run path is on.
    pub(crate) fn ranges(&self) -> Option<&KeyRanges> {
        self.latch
            .get_or_init(|| self.cell.bounds().cloned())
            .as_ref()
    }

    /// The `sorted_*` counters for `EXPLAIN ANALYZE`.
    pub(crate) fn metrics(&self) -> ExtraMetrics {
        let l = |a: &AtomicU64| a.load(AtomicOrdering::Relaxed);
        let mut out = counts([
            ("sorted_runs_committed", l(&self.committed)),
            ("sorted_rows", l(&self.rows)),
            ("sorted_fallback_morsels", l(&self.fallbacks)),
            ("sorted_out_of_bounds", l(&self.outside)),
            ("sorted_drivers_left", l(&self.left)),
            ("sorted_held_spills", l(&self.held_spills)),
        ]);
        let text = match (self.latch.get(), self.cell.refusal()) {
            (Some(Some(_)), _) => "on",
            (_, Some(r)) => refusal_text(r),
            _ => "unproved",
        };
        out.push((
            std::borrow::Cow::Borrowed("sorted_bounds"),
            Metric::Text(text.to_owned()),
        ));
        out
    }
}

fn refusal_text(r: BoundsRefusal) -> &'static str {
    use krishiv_io::key_bounds::KeyBoundsRefusal as K;
    match r {
        BoundsRefusal::FooterNotCached => "footer not cached",
        BoundsRefusal::NoUnitStatistics => "no unit statistics",
        BoundsRefusal::TypeDiffers => "type differs",
        BoundsRefusal::MappedColumns => "mapped columns",
        BoundsRefusal::Key(K::MissingStatistics) => "missing statistics",
        BoundsRefusal::Key(K::Overlapping) => "ranges overlap",
        BoundsRefusal::Key(K::NotInteger) => "not integer",
        BoundsRefusal::Key(K::NoUnits) => "no units",
        BoundsRefusal::Key(_) => "refused",
    }
}

/// A driver's run table and where it is in its morsel.
pub(super) struct Runs {
    accs: Vec<Accumulator>,
    /// Each pending run's key and its row group's max, in key order.
    keys: Vec<i64>,
    maxes: Vec<i64>,
    /// The run table's memory, on the driver's consumer.
    reservation: Reservation,
    /// The last non-NULL key of the morsel, whichever path its row took.
    last: Option<i64>,
    /// The morsel had a decrease: its other rows take the hash path.
    /// Invariant: once no stage is in hand, `fell_back` means no pending
    /// runs (the stage's fallback, or a spill, moved them to hash), so a
    /// commit at a morsel's end never commits a fallen-back morsel's run.
    fell_back: bool,
    /// The source moved to another morsel: the pending runs commit before
    /// the next batch (`position` cannot fail, so it only marks it).
    ended: bool,
    /// A batch taken part-way: the driver retries it after `NeedMemory`.
    stage: Option<Stage>,
    /// Runs this driver committed.
    committed: u64,
    /// Morsels of this driver that ended after a batch and did not fall
    /// back by chance (see `chance`).
    morsels: u32,
    /// The current morsel fell back by chance, not by its layout: a
    /// weighted batch, or a spill that moved its pending runs. Such a
    /// morsel does not count towards [`LEAVE_AFTER`].
    chance: bool,
    /// A batch of the current morsel was taken.
    taken: bool,
}

/// Ended morsels with no run committed after which a driver leaves the run
/// path. One: each morsel a driver keeps on the run path is input it does
/// not coalesce, and at two the adversarial layout of step0 §6 (adv1: row
/// groups in key ranges, shuffled inside, under a selective filter) still
/// cost 2.7% more instructions than the hash path. A morsel that fell back
/// by chance (a weighted batch, a spill) is not counted.
const LEAVE_AFTER: u32 = 1;

/// What is left of a batch whose run rows are applied.
struct Stage {
    id: BatchId,
    /// Runs (a prefix) to commit.
    commit: usize,
    /// The morsel fell back in this batch: the pending runs move to hash.
    fallback: bool,
    /// The batch's hash-path rows.
    hash: Option<Batch>,
}

impl Runs {
    pub(super) fn new(core: &AggCore, consumer: &Arc<ConsumerHandle>) -> Result<Self> {
        Ok(Self {
            accs: fresh(core)?,
            keys: Vec::new(),
            maxes: Vec::new(),
            reservation: consumer.reservation(),
            last: None,
            fell_back: false,
            ended: false,
            stage: None,
            committed: 0,
            morsels: 0,
            chance: false,
            taken: false,
        })
    }

    /// The source moved to another morsel.
    pub(super) fn position(&mut self) {
        self.ended = true;
    }

    /// Bytes the run table has reserved.
    pub(super) fn reserved(&self) -> usize {
        self.reservation.size()
    }

    /// Bytes a spill frees from the run table: all of its reservation with
    /// runs pending (they move to the hash table), else only the spare
    /// capacity of its committed stretches, which [`Runs::trim`] drops.
    pub(super) fn spillable(&self) -> usize {
        if self.keys.is_empty() {
            self.reservation.size().saturating_sub(self.accs_size())
        } else {
            self.reservation.size()
        }
    }

    /// With no run pending: drops the key and bound vectors' spare
    /// capacity and gives their bytes back to the pool.
    fn trim(&mut self) {
        if !self.keys.is_empty() {
            return;
        }
        self.keys = Vec::new();
        self.maxes = Vec::new();
        let size = self.memory_size();
        if size < self.reservation.size() {
            self.reservation.shrink(self.reservation.size() - size);
        }
    }

    fn accs_size(&self) -> usize {
        self.accs.iter().map(Accumulator::size).sum::<usize>()
    }

    /// Bytes the run table holds.
    pub(super) fn memory_size(&self) -> usize {
        self.accs_size() + (self.keys.capacity() + self.maxes.capacity()) * size_of::<i64>()
    }
}

fn fresh(core: &AggCore) -> Result<Vec<Accumulator>> {
    core.spec
        .aggregates
        .iter()
        .map(|a| core.accumulator(a))
        .collect()
}

/// One batch walked: which rows extend which runs.
struct Walk {
    /// Per row: `Some(run id)` on the run path, `None` on the hash path.
    ids: Vec<Option<u32>>,
    /// New runs' keys and maxes, in order.
    keys: Vec<i64>,
    maxes: Vec<i64>,
    /// Runs (a prefix of the table after the new ones) whose row group
    /// was passed.
    commit: usize,
    last: Option<i64>,
    fell_back: bool,
    outside: u64,
}

/// The stretch of equal keys a walk is in.
#[derive(Clone, Copy)]
enum Open {
    /// A run, by id.
    Run(u32),
    /// The key takes the hash path; `outside`: it is in no range.
    Hash { outside: bool },
}

/// Walks `col` given the pending runs: see the module docs.
fn walk<T>(col: &PrimitiveArray<T>, runs: &Runs, ranges: &KeyRanges) -> Result<Walk>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i64>,
{
    let pending = runs.keys.len();
    let mut w = Walk {
        ids: Vec::with_capacity(col.len()),
        keys: Vec::new(),
        maxes: Vec::new(),
        commit: commit_point(&runs.maxes, 0, runs.last),
        last: runs.last,
        fell_back: runs.fell_back,
        outside: 0,
    };
    // The open stretch, while its key repeats: a run (its id) or a key on
    // the hash path (whether it is out of every range), so `place` is
    // asked once per stretch, not per row.
    let mut open = match runs.keys.last() {
        Some(&k) => Some((
            k,
            Open::Run(u32::try_from(pending - 1).map_err(|_| too_many_runs())?),
        )),
        None => None,
    };
    for i in 0..col.len() {
        if col.is_null(i) || w.fell_back {
            w.ids.push(None);
            continue;
        }
        let k: i64 = col.value(i).into();
        if w.last.is_some_and(|l| k < l) {
            w.fell_back = true;
            w.ids.push(None);
            continue;
        }
        w.last = Some(k);
        match open {
            Some((key, Open::Run(id))) if key == k => {
                w.ids.push(Some(id));
                continue;
            }
            Some((key, Open::Hash { outside })) if key == k => {
                w.outside += u64::from(outside);
                w.ids.push(None);
                continue;
            }
            _ => {}
        }
        // A new key: every pending run whose row group ends below it is
        // passed (maxes ascend with the keys).
        while w.commit < pending + w.maxes.len() {
            let max = if w.commit < pending {
                runs.maxes[w.commit]
            } else {
                w.maxes[w.commit - pending]
            };
            if max >= k {
                break;
            }
            w.commit += 1;
        }
        match ranges.place(k) {
            KeyPlace::Interior { max } => {
                let Ok(id) = u32::try_from(pending + w.keys.len()) else {
                    return Err(too_many_runs());
                };
                w.keys.push(k);
                w.maxes.push(max);
                open = Some((k, Open::Run(id)));
                w.ids.push(Some(id));
            }
            place => {
                let outside = matches!(place, KeyPlace::Outside);
                w.outside += u64::from(outside);
                open = Some((k, Open::Hash { outside }));
                w.ids.push(None);
            }
        }
    }
    Ok(w)
}

/// The prefix of `maxes` from `from` below `last`.
fn commit_point(maxes: &[i64], from: usize, last: Option<i64>) -> usize {
    let Some(last) = last else { return from };
    from + maxes[from..].partition_point(|&m| m < last)
}

fn walk_any(col: &ArrayRef, runs: &Runs, ranges: &KeyRanges) -> Result<Walk> {
    Ok(match col.data_type() {
        DataType::Int8 => walk(col.as_primitive::<Int8Type>(), runs, ranges)?,
        DataType::Int16 => walk(col.as_primitive::<Int16Type>(), runs, ranges)?,
        DataType::Int32 => walk(col.as_primitive::<Int32Type>(), runs, ranges)?,
        DataType::Int64 => walk(col.as_primitive::<Int64Type>(), runs, ranges)?,
        other => return Err(internal(format!("sorted runs over a {other} key"))),
    })
}

/// `keys` as a column of `ty` (the values came from it).
fn key_column(keys: impl Iterator<Item = i64>, ty: &DataType) -> Result<ArrayRef> {
    let bad = |_| internal("a sorted-runs key out of its type's range".to_owned());
    Ok(match ty {
        DataType::Int8 => Arc::new(
            keys.map(i8::try_from)
                .collect::<std::result::Result<Int8Array, _>>()
                .map_err(bad)?,
        ),
        DataType::Int16 => Arc::new(
            keys.map(i16::try_from)
                .collect::<std::result::Result<Int16Array, _>>()
                .map_err(bad)?,
        ),
        DataType::Int32 => Arc::new(
            keys.map(i32::try_from)
                .collect::<std::result::Result<Int32Array, _>>()
                .map_err(bad)?,
        ),
        DataType::Int64 => Arc::new(keys.collect::<Int64Array>()),
        other => return Err(internal(format!("sorted runs over a {other} key"))),
    })
}

fn ids(range: std::ops::Range<usize>) -> Result<Vec<u32>> {
    let end = u32::try_from(range.end).map_err(|_| too_many_runs())?;
    let start = u32::try_from(range.start).map_err(|_| too_many_runs())?;
    Ok((start..end).collect())
}

fn too_many_runs() -> KrishivError {
    internal("too many runs".to_owned())
}

impl HashAggregate {
    /// Batches retried after a part-way `NeedMemory` on the run path.
    #[cfg(test)]
    pub(crate) fn sorted_resumed(&self) -> u64 {
        self.sorted.as_ref().map_or(0, |s| s.resumed())
    }

    /// Driver spills that waited for a held-rows write already running.
    #[cfg(test)]
    pub(crate) fn sorted_waited(&self) -> u64 {
        self.sorted.as_ref().map_or(0, |s| s.waited())
    }

    /// The run path is on for this driver's input.
    pub(super) fn sorted_on(&self) -> bool {
        self.sorted.as_ref().is_some_and(|s| s.ranges().is_some())
    }

    /// [`Sink::sink`](crate::operator::Sink::sink) on the run path.
    pub(super) fn sink_sorted(&self, input: Batch, l: &mut Local) -> Result<SinkStatus> {
        let Some(sorted) = self.sorted.as_deref() else {
            return self.apply_hash(&input, l);
        };
        let Some(runs) = l.runs.as_ref() else {
            return self.apply_hash(&input, l);
        };
        let id = batch_id(&input);
        match runs.stage.as_ref().map(|s| s.id == id) {
            Some(true) => {
                sorted.resumed.fetch_add(1, AtomicOrdering::Relaxed);
            }
            Some(false) => {
                return Err(internal(
                    "HashAggregate: a batch other than the one refused memory part-way".to_owned(),
                ));
            }
            None => {
                if runs.ended {
                    let n = runs.keys.len();
                    if let Some(status) = self.commit(l, n)? {
                        return Ok(status);
                    }
                    let runs = l.runs.as_mut().ok_or_else(no_runs)?;
                    // The first position comes before any batch.
                    let chance = std::mem::take(&mut runs.chance);
                    if std::mem::take(&mut runs.taken) && !chance {
                        runs.morsels += 1;
                    }
                    if runs.committed == 0 && runs.morsels >= LEAVE_AFTER {
                        // No run committed in the driver's morsels so far
                        // (they fell back: row groups not sorted inside, or
                        // a filter left no interior key): the driver leaves
                        // the run path for the rest of its input, which it
                        // may then coalesce again (step0 §6, adv1).
                        self.leave_runs(l)?;
                        return self.apply_hash(&input, l);
                    }
                    runs.ended = false;
                    runs.last = None;
                    runs.fell_back = false;
                }
                if let Some(status) = self.take(sorted, input, id, l)? {
                    return Ok(status);
                }
            }
        }
        self.finish_stage(l)
    }

    /// Walks `input` and applies its run rows; the rest is the stage.
    fn take(
        &self,
        sorted: &SortedRuns,
        input: Batch,
        id: BatchId,
        l: &mut Local,
    ) -> Result<Option<SinkStatus>> {
        let runs = l.runs.as_mut().ok_or_else(no_runs)?;
        runs.taken = true;
        let ranges = sorted.ranges().ok_or_else(no_runs)?;
        let weighted = !matches!(input.weights(), Weights::Const(1));
        if weighted || runs.fell_back {
            // A weighted batch counts as a decrease.
            let fallback = !runs.fell_back;
            runs.chance |= weighted;
            runs.fell_back = true;
            runs.stage = Some(Stage {
                id,
                commit: 0,
                fallback,
                hash: Some(input),
            });
            return Ok(None);
        }
        let cols = input.data().columns();
        let key = cols
            .get(sorted.key)
            .ok_or_else(|| internal("sorted-runs key column missing".to_owned()))?;
        let w = walk_any(key, &*runs, ranges)?;
        let n = runs.keys.len() + w.keys.len();
        let on_runs = w.ids.iter().filter(|i| i.is_some()).count();
        // Reserve the run table's growth first: a refusal changes nothing.
        let want = self.projected(runs, cols, w.keys.len());
        if want > runs.reservation.size()
            && runs
                .reservation
                .try_grow(want - runs.reservation.size())
                .is_err()
        {
            let bytes = want - runs.reservation.size();
            self.publish_spillable(l)?;
            return Ok(Some(SinkStatus::NeedMemory { bytes }));
        }
        let (run_rows, hash) = if on_runs == input.num_rows() {
            (input.data().clone(), None)
        } else {
            let mask: BooleanArray = w.ids.iter().map(|i| Some(i.is_some())).collect();
            let keep = |m: &BooleanArray| {
                arrow_select::filter::filter_record_batch(input.data(), m)
                    .map_err(|e| internal(e.to_string()))
            };
            let not: BooleanArray = mask.iter().map(|m| m.map(|m| !m)).collect();
            let hash = keep(&not)?;
            (keep(&mask)?, Some(Batch::new(hash)))
        };
        runs.keys.extend_from_slice(&w.keys);
        runs.maxes.extend_from_slice(&w.maxes);
        runs.accs.iter_mut().for_each(|a| a.reserve(w.keys.len()));
        runs.accs.iter_mut().for_each(|a| a.resize(n));
        if on_runs > 0 {
            let groups: Vec<u32> = w.ids.iter().filter_map(|&i| i).collect();
            paired::update_all(
                &mut runs.accs,
                &self.core.pairs,
                &groups,
                run_rows.columns(),
                &Weights::Const(1),
            )?;
        }
        let fallback = w.fell_back && !runs.fell_back;
        runs.last = w.last;
        runs.fell_back = w.fell_back;
        runs.stage = Some(Stage {
            id,
            commit: w.commit,
            fallback,
            hash: hash.filter(|h| h.num_rows() > 0),
        });
        if let Some(s) = &self.sorted {
            s.rows.fetch_add(on_runs as u64, AtomicOrdering::Relaxed);
            s.outside.fetch_add(w.outside, AtomicOrdering::Relaxed);
        }
        // Another driver's round may ask this one to spill its runs.
        self.publish_spillable(l)?;
        Ok(None)
    }

    /// The run table's bytes after `new` more runs and an update with `cols`.
    fn projected(&self, runs: &Runs, cols: &[ArrayRef], new: usize) -> usize {
        let accs: usize = runs
            .accs
            .iter()
            .map(|a| {
                let at = |n: usize| a.args().get(n).and_then(|&i| cols.get(i));
                a.projected(new, &at, false)
            })
            .sum();
        let keys = (runs.keys.len() + new).max(runs.keys.capacity()) * 2 * size_of::<i64>();
        accs + keys
    }

    /// Commits, moves and hashes what the batch in hand left.
    fn finish_stage(&self, l: &mut Local) -> Result<SinkStatus> {
        let stage = l.runs.as_ref().and_then(|r| r.stage.as_ref());
        let (commit, fallback) = stage.map_or((0, false), |s| (s.commit, s.fallback));
        if commit > 0 {
            if let Some(status) = self.commit(l, commit)? {
                return Ok(status);
            }
            set_stage(l, |s| s.commit = 0)?;
        }
        if fallback {
            if let Some(status) = self.runs_to_hash(l, true)? {
                return Ok(status);
            }
            set_stage(l, |s| s.fallback = false)?;
            if let Some(s) = &self.sorted {
                s.fallbacks.fetch_add(1, AtomicOrdering::Relaxed);
            }
        }
        let hash = l
            .runs
            .as_ref()
            .and_then(|r| r.stage.as_ref())
            .and_then(|s| s.hash.clone());
        if let Some(h) = hash {
            let status = self.apply_hash(&h, l)?;
            if !matches!(status, SinkStatus::NeedMoreInput) {
                return Ok(status);
            }
        }
        if let Some(r) = l.runs.as_mut() {
            r.stage = None;
        }
        Ok(SinkStatus::NeedMoreInput)
    }

    /// Commits the first `n` runs: their output (through the output
    /// filter) goes to [`Finished`]. `Some(NeedMemory)` when the pool
    /// refuses it (nothing changed).
    fn commit(&self, l: &mut Local, n: usize) -> Result<Option<SinkStatus>> {
        if n == 0 {
            return Ok(None);
        }
        let runs = l.runs.as_mut().ok_or_else(no_runs)?;
        let which = ids(0..n)?;
        let values = runs
            .accs
            .iter()
            .map(|a| a.evaluate(&which))
            .collect::<Result<Vec<_>>>()?;
        let ty = self.core.output_schema.field(0).data_type().clone();
        let keys = &runs.keys;
        let out =
            crate::aggregate::output_filter::output_rows(&self.core, &which, values, |ids| {
                Ok(vec![key_column(
                    ids.iter().map(|&i| keys[i as usize]),
                    &ty,
                )?])
            })?;
        let mut held = None;
        if out.num_rows() > 0 {
            let bytes = out.get_array_memory_size();
            let mut r = l.consumer.reservation();
            if r.try_grow(bytes).is_err() {
                self.publish_spillable(l)?;
                return Ok(Some(SinkStatus::NeedMemory { bytes }));
            }
            held = Some((out, r));
        }
        // A fused aggregate's exchange would carry these groups too.
        if l.exchange.is_some() {
            let kty = self.core.state_schema.field(0).data_type().clone();
            let keys = key_column(runs.keys[..n].iter().copied(), &kty)?;
            let hashes = l.table.key_hashes(&[keys], n)?;
            let per =
                u64::try_from(runs.memory_size() / runs.keys.len().max(1)).unwrap_or(u64::MAX);
            if let Some(report) = l.exchange.as_mut() {
                for h in hashes {
                    report.add(h, per);
                }
            }
        }
        // Rebuild the table from the runs left (at most the open one and
        // a row group's keys).
        let left = runs.keys.len() - n;
        let mut accs = fresh(&self.core)?;
        if left > 0 {
            let from = ids(n..runs.keys.len())?;
            let to = ids(0..left)?;
            for (new, old) in accs.iter_mut().zip(&runs.accs) {
                new.reserve(left);
                new.resize(left);
                new.merge(&to, &old.state(&from)?)?;
            }
        }
        runs.accs = accs;
        runs.keys.drain(..n);
        runs.maxes.drain(..n);
        runs.committed += n as u64;
        let size = runs.memory_size();
        if size < runs.reservation.size() {
            runs.reservation.shrink(runs.reservation.size() - size);
        }
        if let Some((out, r)) = held {
            let g = super::global(&l.global)?;
            let f = g.finished.as_ref().ok_or_else(|| {
                internal("HashAggregate: committed runs with no held-rows list".to_owned())
            })?;
            f.push(out, r)?;
        }
        super::bump(&self.counters.groups, n as u64);
        if let Some(s) = &self.sorted {
            s.committed.fetch_add(n as u64, AtomicOrdering::Relaxed);
        }
        Ok(None)
    }

    /// Moves every pending run to the hash table as states. With `ask`, a
    /// refused reservation is `NeedMemory` (nothing moved); without (a
    /// spill or the input's end) the move goes ahead.
    pub(super) fn runs_to_hash(&self, l: &mut Local, ask: bool) -> Result<Option<SinkStatus>> {
        let Some(runs) = l.runs.as_mut() else {
            return Ok(None);
        };
        let n = runs.keys.len();
        if n == 0 {
            return Ok(None);
        }
        let which = ids(0..n)?;
        let ty = self.core.state_schema.field(0).data_type().clone();
        let mut cols = vec![key_column(runs.keys.iter().copied(), &ty)?];
        for a in &runs.accs {
            cols.extend(a.state(&which)?);
        }
        let states = Batch::new(batch(&self.core.state_schema, cols, n)?);
        let p = l.table.prepare(&states, true)?;
        let want = l.table.projected(&p)? + self.headroom();
        let short = reserve_to(&mut l.reservation, want).err();
        if let Some(bytes) = short
            && ask
        {
            return Ok(Some(SinkStatus::NeedMemory { bytes }));
        }
        l.table.apply(&p)?;
        let runs = l.runs.as_mut().ok_or_else(no_runs)?;
        runs.accs = fresh(&self.core)?;
        runs.keys = Vec::new();
        runs.maxes = Vec::new();
        if short.is_some() {
            // Refused (a spill or the input's end): the states now in the
            // table keep the run table's bytes, so a spill's write can lend
            // them to its scratch as it lends a table's headroom.
            let moved = runs.reservation.split(runs.reservation.size());
            l.reservation.absorb(moved).map_err(KrishivError::from)?;
        }
        runs.reservation.shrink(runs.reservation.size());
        // The morsel's later rows of these keys must follow them.
        runs.fell_back = true;
        // A spill's move (`ask` false) is chance; a decrease's (`ask` true,
        // from `finish_stage`) is the layout, and counts towards leaving.
        runs.chance |= !ask;
        Ok(None)
    }

    /// At a spill: the pending runs go to the hash table (always correct;
    /// the rest of the morsel follows them) and a batch in hand commits
    /// nothing more. With none pending, the run table's spare capacity is
    /// given back, so what [`Runs::spillable`] offered is freed.
    pub(super) fn spill_runs(&self, l: &mut Local) -> Result<()> {
        self.runs_to_hash(l, false)?;
        if let Some(r) = l.runs.as_mut() {
            r.trim();
            if let Some(s) = r.stage.as_mut() {
                s.commit = 0;
                s.fallback = false;
            }
        }
        Ok(())
    }

    /// Drops this driver's run table, which holds no pending run (its
    /// morsel ended and committed them): its later input takes the hash path only, and
    /// [`coalesce_input_now`](crate::operator::Sink::coalesce_input_now)
    /// tells the driver so.
    fn leave_runs(&self, l: &mut Local) -> Result<()> {
        if l.runs
            .as_ref()
            .is_some_and(|r| !r.keys.is_empty() || r.stage.is_some())
        {
            return Err(internal(
                "HashAggregate: leaving the run path with runs pending".to_owned(),
            ));
        }
        l.runs = None;
        if let Some(s) = &self.sorted {
            s.left.fetch_add(1, AtomicOrdering::Relaxed);
        }
        self.publish_spillable(l)
    }

    /// At the input's end: the pending runs commit (the morsel ended), or
    /// move to the hash table where the pool refuses their output.
    pub(super) fn end_runs(&self, l: &mut Local) -> Result<()> {
        let Some(runs) = l.runs.as_ref() else {
            return Ok(());
        };
        if runs.stage.is_some() {
            return Err(internal(
                "HashAggregate: the input ended with a batch taken part-way".to_owned(),
            ));
        }
        // `fell_back` leaves no pending run once its stage is done (the
        // fallback moved them), so `n` is 0 either way; see `Runs::fell_back`.
        let n = if runs.fell_back { 0 } else { runs.keys.len() };
        if self.commit(l, n)?.is_some() {
            self.runs_to_hash(l, false)?;
        }
        if let Some(r) = l.runs.as_mut() {
            r.reservation.shrink(r.reservation.size());
        }
        Ok(())
    }
}

fn set_stage(l: &mut Local, f: impl FnOnce(&mut Stage)) -> Result<()> {
    let s = l.runs.as_mut().and_then(|r| r.stage.as_mut());
    f(s.ok_or_else(no_runs)?);
    Ok(())
}

fn no_runs() -> KrishivError {
    internal("HashAggregate: sorted-runs state missing".to_owned())
}

/// Committed runs' output rows, read before the hash table's output: in
/// memory on a consumer of their own, whose hook writes them to a spill
/// file, or on disk.
pub(super) struct Finished {
    state: Mutex<Held>,
    changed: Event,
    hook: Arc<OutputSpill>,
    consumer: Arc<ConsumerHandle>,
    /// The writer of held rows (with a spill scope only).
    spiller: Option<Spiller>,
    executor: Arc<dyn Executor>,
    sorted: Arc<SortedRuns>,
}

#[derive(Default)]
struct Held {
    batches: VecDeque<(RecordBatch, Reservation)>,
    files: VecDeque<SpillFile>,
    /// The hook is writing the batches it took.
    writing: bool,
    failed: Option<KrishivError>,
}

impl Held {
    fn bytes(&self) -> usize {
        self.batches.iter().map(|(_, r)| r.size()).sum()
    }
}

impl Finished {
    pub(super) fn register(
        ctx: &TaskContext,
        sorted: &Arc<SortedRuns>,
        spiller: impl FnOnce(Arc<ConsumerHandle>) -> Option<Spiller>,
    ) -> Arc<Self> {
        let (hook, consumer) = OutputSpill::register(ctx, "HashAggregate sorted runs");
        let me = Arc::new(Self {
            state: Mutex::new(Held::default()),
            changed: Event::default(),
            spiller: spiller(Arc::clone(&consumer)),
            hook,
            consumer,
            executor: Arc::clone(ctx.executor()),
            sorted: Arc::clone(sorted),
        });
        let weak = Arc::downgrade(&me);
        me.hook.attach(weak as std::sync::Weak<dyn SpillUnread>);
        me
    }

    fn push(&self, out: RecordBatch, mut r: Reservation) -> Result<()> {
        r.transfer_to(&self.consumer).map_err(KrishivError::from)?;
        let mut s = lock(&self.state);
        s.batches.push_back((out, r));
        if self.spiller.is_some() {
            self.hook.set_spillable_bytes(s.bytes());
        }
        Ok(())
    }

    /// The next held batch for a reader, `None` once all are read.
    pub(super) async fn next(&self, l: &mut SourceLocal) -> Result<Option<Batch>> {
        loop {
            if l.sorted.is_some() {
                match read(l).await? {
                    Some(b) => return Ok(Some(b)),
                    None => continue,
                }
            }
            let changed = self.changed.listen();
            let file = {
                let mut s = lock(&self.state);
                if let Some(e) = &s.failed {
                    return Err(e.clone());
                }
                if let Some((b, r)) = s.batches.pop_front() {
                    drop(r);
                    if self.spiller.is_some() {
                        self.hook.set_spillable_bytes(s.bytes());
                    }
                    return Ok(Some(Batch::new(b)));
                }
                match s.files.pop_front() {
                    Some(f) => Some(f),
                    None if s.writing => None,
                    None => return Ok(None),
                }
            };
            match file {
                Some(f) => {
                    let need = f.max_read_reservation();
                    let mut lent = l.consumer.reservation();
                    lent.grow(need).await.map_err(KrishivError::from)?;
                    lent.shrink_to_credit(need);
                    let reader = f
                        .reader(l.consumer.reservation().releasing_to_credit())
                        .map_err(KrishivError::from)?;
                    l.sorted = Some(reader);
                }
                None => changed.await,
            }
        }
    }
}

/// The next batch of the open held-rows file; `None` (closed) at its end.
async fn read(l: &mut SourceLocal) -> Result<Option<Batch>> {
    let Some(mut reader) = l.sorted.take() else {
        return Ok(None);
    };
    let guard = l.query.blocking_started();
    let (reader, next) = run_blocking(&*l.executor, move || {
        let _guard = guard;
        let next = reader.next().transpose().map_err(KrishivError::from)?;
        Ok((reader, next))
    })
    .await?;
    if next.is_some() {
        l.sorted = Some(reader);
    } else {
        drop::<SpillReader>(reader);
        l.consumer.release_credit();
    }
    Ok(next)
}

/// Clears `writing` and wakes readers on every path (a cancelled query
/// drops the write).
struct Writing<'a>(&'a Finished);

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        lock(&self.0.state).writing = false;
        self.0.changed.notify();
    }
}

impl Finished {
    /// The driver's own spill asks the held rows first (design §4): the
    /// bytes their write freed, or `None` when another caller's write of
    /// them was already running and this one waited for it to end (its
    /// bytes are back in the pool, so the driver retries its reservation
    /// before it moves pending runs or writes its table).
    pub(super) async fn spill_first(self: Arc<Self>) -> Result<Option<usize>> {
        let mut waited = false;
        loop {
            let changed = self.changed.listen();
            if lock(&self.state).writing {
                waited = true;
                changed.await;
                continue;
            }
            if waited {
                self.sorted.waited.fetch_add(1, AtomicOrdering::Relaxed);
                return Ok(None);
            }
            // The hook's spill on another worker may start a write between
            // the check above and `write_held`'s lock: that answer is
            // "busy", not "nothing held", so this driver waits for the
            // write as above instead of spilling its runs and table.
            if let Some(freed) = Arc::clone(&self).write_held().await? {
                return Ok(Some(freed));
            }
            waited = true;
        }
    }

    /// Writes every held batch: the bytes freed (0 when none are held or
    /// the pool refused the write's scratch), or `None` when another write
    /// of them was already running.
    fn write_held(self: Arc<Self>) -> BoxFuture<'static, Result<Option<usize>>> {
        Box::pin(async move {
            let (s, batches) = {
                let mut st = lock(&self.state);
                if st.writing {
                    return Ok(None);
                }
                let Some(s) = self.spiller.clone().filter(|_| !st.batches.is_empty()) else {
                    return Ok(Some(0));
                };
                st.writing = true;
                self.hook.set_spillable_bytes(0);
                (s, std::mem::take(&mut st.batches))
            };
            let writing = Writing(&self);
            let guard = s.query.blocking_started();
            let _spilling = s.consumer.spilling();
            let query = Arc::clone(&s.query);
            let written = run_blocking(&*self.executor, move || {
                let schema = Arc::clone(&s.core.output_schema);
                let scratch = s.consumer.reservation().for_spill_scratch();
                let result = (|| -> Result<SpillFile> {
                    let mut w = s.scope.writer(schema, scratch)?;
                    for (b, _) in &batches {
                        s.query.check_cancelled()?;
                        w.write(&Batch::new(b.clone()))?;
                    }
                    s.finish(w)
                })();
                Ok((result, batches, guard))
            })
            .await;
            let (result, batches, _guard) = match written {
                Ok(w) => w,
                Err(e) => {
                    query.fail(e.clone());
                    lock(&self.state).failed = Some(e.clone());
                    drop(writing);
                    return Err(e);
                }
            };
            let freed = batches.iter().map(|(_, r)| r.size()).sum();
            let out = {
                let mut st = lock(&self.state);
                match result {
                    Ok(f) => {
                        st.files.push_back(f);
                        self.sorted
                            .held_spills
                            .fetch_add(1, AtomicOrdering::Relaxed);
                        drop(batches);
                        Ok(freed)
                    }
                    Err(e) => {
                        // The rows are intact: back in front, in order.
                        for b in batches.into_iter().rev() {
                            st.batches.push_front(b);
                        }
                        self.hook.set_spillable_bytes(st.bytes());
                        if is_refusal(&e) { Ok(0) } else { Err(e) }
                    }
                }
            };
            drop(writing);
            out.map(Some)
        })
    }
}

impl SpillUnread for Finished {
    fn spill_unread(self: Arc<Self>, _target: usize) -> BoxFuture<'static, Result<usize>> {
        Box::pin(async move { Ok(self.write_held().await?.unwrap_or(0)) })
    }
}

/// Whether an aggregate of `aggs` copies groups of any size to write them (`count_min_sketch`), which the run path does
/// not reserve.
pub(crate) fn copies_large_groups(aggs: &[AggregateExpr]) -> bool {
    aggs.iter()
        .any(|a| matches!(a.function, AggregateFunction::CountMinSketch { .. }))
}

impl HashAggregate {
    /// `agg` on the sorted-runs path where `sorted`'s cell holds a proof;
    /// unchanged when `agg` is already shared or [`copies_large_groups`].
    pub(crate) fn with_sorted(mut agg: Arc<Self>, sorted: SortedRuns) -> Arc<Self> {
        if let Some(a) = Arc::get_mut(&mut agg)
            && !copies_large_groups(&a.core.spec.aggregates)
        {
            a.sorted = Some(Arc::new(sorted));
        }
        agg
    }
}

#[cfg(all(test, not(loom)))]
#[expect(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "test-only runtime plumbing via #[tokio::test] and test assertions; never runs on a compute worker"
)]
mod held_tests {
    use std::future::Future as _;
    use std::sync::Arc;

    use krishiv_memory::{MemoryConfig, MemoryPool as _, SpillOwner, TreePool};

    use super::{Finished, SortedBounds, SortedRuns, Writing, lock};
    use crate::{
        ExecConfig, OperatorId, QueryContext, QueryId, TaskContext, TokioExecutor, WorkloadClass,
    };

    fn finished() -> (Arc<TreePool>, Arc<SortedRuns>, Arc<Finished>) {
        let root = TreePool::new(&MemoryConfig::default());
        let q = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            root.child("q", None),
        );
        let ctx = TaskContext::new(
            q,
            TokioExecutor::deterministic(1).unwrap(),
            SpillOwner::new(),
            OperatorId(1),
            "agg",
        );
        let sorted = Arc::new(SortedRuns::new(Arc::new(SortedBounds::new()), 0));
        let f = Finished::register(&ctx, &sorted, |_| None);
        (root, sorted, f)
    }

    /// Nothing held is `Some(0)`; a write already running is `None` (busy),
    /// and the driver's `spill_first` waits for it to end, then answers
    /// `None` so its reservation is retried before anything else spills.
    /// Not run here: `write_held` answering `None` for a write that started
    /// after `spill_first` saw none (then `waited` and the loop); a
    /// deterministic case needs a hook between the two.
    #[tokio::test]
    async fn a_running_write_is_busy_not_empty() {
        let (_root, sorted, f) = finished();
        assert_eq!(Arc::clone(&f).write_held().await.unwrap(), Some(0));
        assert_eq!(Arc::clone(&f).spill_first().await.unwrap(), Some(0));
        assert_eq!(sorted.waited(), 0);
        lock(&f.state).writing = true;
        assert_eq!(Arc::clone(&f).write_held().await.unwrap(), None);
        // Polled once by hand, so it has entered its wait before the write
        // ends (a spawned task may not have been polled yet).
        let mut first = Box::pin(Arc::clone(&f).spill_first());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            first.as_mut().poll(&mut cx).is_pending(),
            "waits while the write runs"
        );
        drop(Writing(&f));
        assert_eq!(first.await.unwrap(), None);
        assert_eq!(sorted.waited(), 1);
    }
}
