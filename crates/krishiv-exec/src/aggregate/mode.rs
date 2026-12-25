// SPDX-License-Identifier: Apache-2.0
//! The `mode` accumulator: the most frequent non-NULL value of a group,
//! with Spark 4.2's tie-breaking.
//!
//! A group's state is its distinct values in first-seen order with their
//! counts, kept as `collect_set` keeps its: one table of the distinct
//! (group, value) pairs, a count per pair, and the pairs' first samples in
//! a chain per group ([`super::chained`]). Merging adds the counts, so partial states
//! merge associatively and a partial phase, an exchange and a final phase
//! compose. Partitions merge in partition-index order where the merge
//! knows them (see [`is_order_sensitive`](super::is_order_sensitive)): the
//! in-memory driver tables and the runs spilled from them. The row-table
//! and repartitioned runs carry no partition label and merge after the
//! labelled ones, so a tie-break that depends on first-seen order can
//! still vary with spill timing on those paths.
//!
//! # Tie-breaking
//! Where several values share the greatest count, Spark's `Mode` keeps the
//! first in its hash map's slot order (`maxBy(_._2)` over an `OpenHashMap`,
//! [`SparkTable`]), by the key's `hashCode`: the value's for integers (a
//! `Long` folds its halves), Spark's `Murmur3_x86_32` (seed 42) of the bytes
//! for strings, the normalized bits for floating point (`-0.0` reads as
//! `0.0`, every NaN as the canonical one, as `NormalizeFloatingNumbers`
//! normalizes them) and `Arrays.hashCode` for binaries, as Spark 4.3 hashes
//! them (Spark 4.2 hashes a binary by its object's identity, so its pick
//! differs from run to run) and Scala's `BigDecimal.hashCode` for decimals
//! ([`java_decimal_hash`](krishiv_kernels::hash::java_decimal_hash)). A struct
//! or an array hashes as the bytes of Spark's binary row ([`unsafe_row`]), one
//! made in an aggregation's call at first as an object ([`generic_row`]).
//!
//! The accumulator counts by the shared grouping-key encoding (so `NaN`
//! equals `NaN` and `-0.0` equals `0.0`, as for grouping keys) and, for an
//! arbitrary tie-break, replays Spark's table over all the group's keys in
//! first-seen order:
//! - once for a window, where Spark fills one table (a running frame does it
//!   as its rows come, [`Leader`]);
//! - once too for an aggregation that Spark 4.3 runs in one phase
//!   (`one_phase.rs`), whose only table is the first one below;
//! - [`PHASES`] times for any other ([`ModeAcc::in_phases`]). Spark's
//!   partial phase writes its table out in slot order, the final phase reads
//!   that into a second table and merges the second into a third, and keys
//!   that collide or cross a doubling change places each time.
//!
//! An aggregation's pick can still differ from Spark's:
//! - over several input partitions Spark's depends on which arrives first;
//! - Spark 4.3 also runs one phase over several partitions that a shuffle
//!   already split by the grouping keys (a join on them, say), and over a
//!   single one that the pipeline doesn't report
//!   ([`Source::single_partition`](crate::operator::Source::single_partition));
//! - a Spark task whose map reaches 128 groups with input left falls back to
//!   sorting (`ObjectHashAggregateExec`) and merges its buffers into new
//!   ones, two more tables in that phase. Which groups that hits depends on
//!   the order of the input;
//! - a struct or an array that an expression in the call makes hashes as an
//!   object in the first table ([`generic_row`]). That is done for `struct`,
//!   `named_struct`, `array` and literals (`ModeBuilt`); what any other
//!   expression makes (`if`, a cast) hashes here as a column's does.
//!
//! In a window too, a tie of nested values with a type [`unsafe_row`] doesn't
//! write (a collated string, for one) keeps the first seen. Nested floating
//! point is refused, as in grouping keys ([`KeyEncoder::new`]).
//!
//! The ordered forms (`ModeMin`, `ModeMax`) pick the smallest or largest
//! among the most frequent by Spark's value ordering instead, and never
//! touch the hash order.
//!
//! # Memory
//! First-seen samples share their input buffers; [`kept_bytes`] (as the
//! collect accumulator's reservation) bounds what an append keeps, and the
//! accumulator's reservation (made by the table from
//! [`ModeAcc::projected`] before folding) covers it with the pair table and
//! the counts. A running window frame's snapshot is the group's winner, not
//! a copy of its counts.
//!
//! An aggregation's ties are replayed while its result is made, a group at a
//! time: the accumulator's size holds what the group with the most values
//! takes for it ([`replay_bytes`], and the room its longest nested value is
//! hashed in) from the start. Several readers can make
//! parts of one result at the same time; the replays of large groups take
//! turns, so that one allowance is enough ([`TURNS_FROM`]).

mod generic_row;
mod table;
mod unsafe_row;

pub(super) use unsafe_row::row_lens;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, DurationMicrosecondType, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, IntervalYearMonthType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, Int64Array, ListArray, UInt32Array};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};

use super::accumulator::Running;
use super::chained::{ChainedRows, narrowed};
use super::collect::normalize;
use super::kept::Kept;
use super::{AggregateFunction, unsupported};
use crate::error::{Result, internal};
use crate::hash::{HashSeed, KeyEncoder, KeyTable, grown};
use crate::sync::{Mutex, lock};
pub use generic_row::BuiltValue;
use table::SparkTable;

/// The tables an aggregation's keys pass through in Spark: the partial
/// phase's, the one its state is read into, and the one that is merged into.
const PHASES: u32 = 3;

/// How ties break.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Tiebreak {
    /// `mode(col)`: Spark's hash-map order.
    Arbitrary,
    /// `mode(col, true)` and `mode() WITHIN GROUP (ORDER BY col)` (ASC):
    /// the smallest among the most frequent.
    Smallest,
    /// `mode() WITHIN GROUP (ORDER BY col DESC)`: the largest.
    Largest,
}

impl Tiebreak {
    fn of(function: &AggregateFunction) -> Result<Self> {
        match function {
            AggregateFunction::Mode | AggregateFunction::ModeBuilt { .. } => Ok(Self::Arbitrary),
            AggregateFunction::ModeMin => Ok(Self::Smallest),
            AggregateFunction::ModeMax => Ok(Self::Largest),
            f => Err(unsupported(format!("{f:?} as a mode"))),
        }
    }
}

/// Java's `Long.hashCode`: the low 32 bits of `v ^ (v >>> 32)`.
fn long_hash(v: i64) -> i32 {
    u32::try_from((v ^ (v >> 32)) & 0xffff_ffff)
        .unwrap_or_default()
        .cast_signed()
}

/// Java's `Double.hashCode` over the normalized bits: the low 32 bits of
/// `bits ^ (bits >>> 32)`.
fn double_hash(bits: u64) -> i32 {
    u32::try_from((bits ^ (bits >> 32)) & 0xffff_ffff)
        .unwrap_or_default()
        .cast_signed()
}

/// Spark's `Decimal.hashCode`.
fn decimal_hash(unscaled: i128, scale: i8) -> Result<i32> {
    let scale = u8::try_from(scale)
        .map_err(|_| internal(format!("a mode over a decimal of scale {scale}")))?;
    Ok(krishiv_kernels::hash::java_decimal_hash(unscaled, scale))
}

/// `UTF8String`'s `hashCode`: Spark's `Murmur3_x86_32.hashUnsafeBytes` (seed
/// 42), as `hash()` has it.
fn string_hash(bytes: &[u8]) -> i32 {
    krishiv_kernels::hash::murmur3_bytes(bytes, 42)
}

/// Java's `Arrays.hashCode` of a `byte[]`, whose bytes are signed: the hash
/// of Spark 4.3's `BinaryKey`.
fn binary_hash(bytes: &[u8]) -> i32 {
    bytes.iter().fold(1_i32, |h, &x| {
        h.wrapping_mul(31).wrapping_add(i32::from(x.cast_signed()))
    })
}

/// The place of a kept sample: its batch and its row there.
type Sample = (u32, u32);

/// A snapshot to take: after how many folded rows, of which group, into
/// which.
type Stop = (usize, u32, u32);

/// The bytes one entry of the snapshots' map takes (its load factor of 7/8
/// and a growth step included).
const WINNER_BYTES: usize = 2 * size_of::<(u32, Option<Sample>)>() + 2;

/// The bytes a row of a running window takes in a [`ModeAcc`] when every row
/// is a distinct pair with a snapshot: `width` is twice the bytes of its value
/// (`window::eval::snapshot_width`), for the kept value and for its encoding
/// in a buffer that doubled, and the row's share of the room the longest
/// nested value is hashed in, which doubled too. The rest: the pair's group and markers, its
/// offset, hash and count, each doubled, its link, three index buckets of five
/// bytes (a doubled table after a step), its slots in Spark's table and the
/// snapshot's winner. A function's first slots come on top
/// ([`RUNNING_BYTES`]).
pub(crate) fn running_row_bytes(width: usize) -> usize {
    let pair = 2 * (8 + 3 * size_of::<u64>()) + 2 * size_of::<u128>() + 4 * 5;
    width
        .saturating_mul(2)
        .saturating_add(pair + table::KEY_BYTES + WINNER_BYTES)
}

/// What a running [`ModeAcc`] takes whatever its rows.
pub(crate) const RUNNING_BYTES: usize = table::FIRST_BYTES;

/// The values of a group from which on its replay waits for the others of the
/// accumulator. A smaller one takes some tens of kilobytes, which isn't worth
/// making the readers wait for each other.
const TURNS_FROM: usize = 1024;

/// The bytes a replay of a group of `keys` values takes: Spark's table and the
/// keys that go into the next one ([`ModeAcc::replayed`]).
fn replay_bytes(keys: usize) -> usize {
    let key = table::KEY_BYTES + size_of::<(u32, i32)>();
    // One value has no tie.
    if keys < 2 {
        return 0;
    }
    keys.saturating_mul(key).saturating_add(table::FIRST_BYTES)
}

/// The winner of one group, kept as its rows come: a snapshot a row would
/// otherwise look at all the group's values for each.
#[derive(Debug)]
struct Leader {
    group: u32,
    /// The greatest count (0: no value yet).
    top: u64,
    /// The winner: its pair's number and its sample.
    win: (usize, Sample),
    /// Its slot in `table`.
    at: usize,
    /// The group's pairs in Spark's slots, for an arbitrary tie-break of a
    /// type that has a `hashCode` here; other ties keep the first seen.
    table: Option<SparkTable>,
    /// Room for the bytes of a nested value while it is hashed.
    bytes: Vec<u8>,
}

/// The per-group state of one `mode` aggregate.
#[derive(Debug)]
pub(super) struct ModeAcc {
    tiebreak: Tiebreak,
    /// Whether ties take Spark's slot order: an arbitrary tie-break of a type
    /// whose `hashCode` is known.
    hashed: bool,
    /// The tables Spark's keys pass through before the pick.
    tables: u32,
    /// How the values were made in the call.
    built: BuiltValue,
    arg_type: DataType,
    /// The encoding of a (group, value) pair.
    encoder: KeyEncoder,
    /// The hash seed of the pairs (internal, never observable).
    seed: HashSeed,
    /// The distinct pairs, numbered in the order they were first seen.
    seen: KeyTable,
    /// One count per pair.
    counts: Vec<u64>,
    /// The first sample of every pair: a batch holds the new pairs of one
    /// fold, in order.
    rows: ChainedRows,
    /// The number of the first pair of each batch of `rows`.
    firsts: Vec<u32>,
    /// The bytes of the longest value as Spark's row, at most: 0 if the type
    /// is not hashed so.
    widest: usize,
    /// The winner each snapshot group took.
    winners: HashMap<u32, Option<Sample>>,
    /// The group the last snapshot was taken of: the rows of a window come a
    /// partition after the other.
    leader: Option<Leader>,
    /// Held by the replay of a group of [`TURNS_FROM`] values or more.
    turn: Mutex<()>,
}

impl ModeAcc {
    /// An accumulator of value type `arg` for `function` (`mode` and its
    /// ordered forms).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a value type the shared key
    /// encoding refuses.
    pub(super) fn new(arg: DataType, function: &AggregateFunction) -> Result<Self> {
        let tiebreak = Tiebreak::of(function)?;
        let built = match function {
            AggregateFunction::ModeBuilt { value } if value.fits(&arg) => value.clone(),
            AggregateFunction::ModeBuilt { value } => {
                return Err(internal(format!("a mode of {arg} made as {value:?}")));
            }
            _ => BuiltValue::Read,
        };
        Ok(Self {
            tiebreak,
            hashed: tiebreak == Tiebreak::Arbitrary && has_hash(&arg),
            tables: 1,
            built,
            encoder: KeyEncoder::new(&[DataType::UInt32, arg.clone()])?,
            arg_type: arg,
            seed: HashSeed::new(Some(0)),
            seen: KeyTable::default(),
            counts: Vec::new(),
            rows: ChainedRows::default(),
            firsts: Vec::new(),
            widest: 0,
            winners: HashMap::new(),
            leader: None,
            turn: Mutex::new(()),
        })
    }

    /// The state is an aggregation's, not a window's: see the module docs.
    pub(super) fn in_phases(&mut self) {
        self.tables = PHASES;
    }

    /// Every per-group vector as (length, capacity, element size).
    pub(super) fn vecs(&self) -> Vec<(usize, usize, usize)> {
        self.rows.vecs()
    }

    /// Bytes held.
    pub(super) fn size(&self) -> usize {
        self.rows.size()
            + self.seen.memory_size()
            + self.counts.capacity() * size_of::<u64>()
            + self.firsts.capacity() * size_of::<u32>()
            + self.running_size()
            + self.replay_size(0, self.widest)
    }

    /// The bytes a replay takes at most once `rows` more values are in and
    /// the longest nested one hashes as `widest` bytes.
    fn replay_size(&self, rows: usize, widest: usize) -> usize {
        if !self.replays() {
            return 0;
        }
        let values = self.rows.longest().saturating_add(rows);
        // A single value is no tie. The buffer doubles as it grows.
        let hashed = if values > 1 { widest } else { 0 };
        replay_bytes(values).saturating_add(hashed.saturating_mul(2))
    }

    /// Whether ties are replayed: through more than one of Spark's tables, or
    /// through one of values as the call made them, which a [`Leader`]'s table
    /// (a window's, of binary rows) doesn't hash.
    fn replays(&self) -> bool {
        self.hashed && (self.tables > 1 || self.built != BuiltValue::Read)
    }

    /// Whether a result may wait for another reader's: see [`TURNS_FROM`].
    pub(super) fn takes_turns(&self) -> bool {
        self.replays() && self.rows.longest() >= TURNS_FROM
    }

    /// The bytes its snapshots hold, with the room their values are hashed in.
    fn running_size(&self) -> usize {
        let leader = self.leader.as_ref().map_or(0, |l| {
            l.bytes.capacity() + l.table.as_ref().map_or(0, SparkTable::size)
        });
        self.winners.len() * WINNER_BYTES + leader
    }

    /// [`size`](Self::size) after [`resize`](Self::resize) to `new` more
    /// groups and an update with `arg`, or a merge of it when it holds
    /// `states` (twice its kept bytes: the kept samples plus the transient
    /// take and encode buffers).
    ///
    /// Not what snapshots add: a running window prices them, and the rows
    /// between them, by [`running_row_bytes`].
    pub(super) fn projected(&self, new: usize, arg: Option<&ArrayRef>, states: bool) -> usize {
        let kept = arg.map(|a| Kept::whole(a, states, true));
        self.projected_kept(new, kept.unwrap_or_default())
    }

    /// [`projected`](Self::projected) for a batch of which the values `kept`
    /// go to this accumulator.
    pub(super) fn projected_kept(&self, new: usize, kept: Kept) -> usize {
        let (rows, bytes) = (kept.values, kept.bytes.saturating_mul(2));
        self.rows
            .projected(new, rows, bytes)
            .saturating_add(self.seen.projected_size(rows, kept.pair_bytes()))
            .saturating_add(kept.encoded)
            .saturating_add(grown(&self.counts, rows) * size_of::<u64>())
            .saturating_add(grown(&self.firsts, usize::from(rows > 0)) * size_of::<u32>())
            .saturating_add(self.running_size())
            .saturating_add(self.replay_size(rows, self.widest.max(kept.widest)))
    }

    /// Adds groups up to `n` with empty states.
    pub(super) fn resize(&mut self, n: usize) {
        self.rows.resize(n);
    }

    /// Reserves room for `new` more groups.
    pub(super) fn reserve(&mut self, new: usize) {
        self.rows.reserve(new);
    }

    /// Folds the valid rows of `col` into `groups`, in row order. With `run`,
    /// each snapshot takes the winner after its row.
    pub(super) fn fold(
        &mut self,
        groups: &[u32],
        col: &ArrayRef,
        valid: &dyn Fn(usize) -> bool,
        run: Option<&Running<'_>>,
    ) -> Result<()> {
        if col.len() != groups.len() {
            return Err(internal(
                "a mode column of another length than the group ids".to_owned(),
            ));
        }
        // An untyped NULL column holds no values.
        let typed = !matches!(col.data_type(), DataType::Null);
        let mut keep = Vec::with_capacity(if typed { groups.len() } else { 0 });
        let mut of = Vec::with_capacity(keep.capacity());
        let mut stops: Vec<Stop> = Vec::new();
        for (i, (row, &g)) in (0_u32..).zip(groups).enumerate() {
            if typed && valid(i) {
                keep.push(row);
                of.push(g);
            }
            if let Some(run) = run
                && let (Some(&to), Some(&from)) = (run.snapshots.get(i), run.parts.get(i))
                && to != Running::NONE
            {
                stops.push((keep.len(), from, to));
            }
        }
        let values = if keep.is_empty() {
            arrow_array::new_empty_array(&self.arg_type)
        } else {
            normalize(narrowed(Arc::clone(col), &keep)?, &self.arg_type)?
        };
        self.add(&of, values, |_| 1, &stops)
    }

    /// Adds the rows of `values` (no NULLs), row `k` counted `count(k)`
    /// times, to the groups `of`, taking the snapshots `stops` on the way.
    fn add(
        &mut self,
        of: &[u32],
        values: ArrayRef,
        count: impl Fn(usize) -> u64,
        stops: &[Stop],
    ) -> Result<()> {
        let mut ids = Vec::with_capacity(of.len());
        let before = self.seen.len();
        let mut batch = 0;
        if !of.is_empty() {
            let groups: ArrayRef = Arc::new(UInt32Array::from(of.to_vec()));
            let pairs = self.encoder.encode(&[groups, Arc::clone(&values)])?;
            // At once, as the projection assumes.
            let bytes = pairs.iter().map(|r| r.data().len()).sum();
            self.seen.reserve(pairs.num_rows(), bytes);
            let new = self.seen.find_or_insert(&pairs, &self.seed, &mut ids)?;
            if new > 0 {
                // New ids are assigned in row order from the previous length:
                // a row is new exactly when its id is the next one.
                let mut next = before;
                let mut fresh = Vec::with_capacity(new);
                for (row, &id) in (0_u32..).zip(&ids) {
                    if id as usize == next {
                        next += 1;
                        fresh.push(row);
                    }
                }
                let fresh = narrowed(values, &fresh)?;
                if self.hashed {
                    let longest = row_lens(fresh.as_ref()).into_iter().max();
                    self.widest = self.widest.max(longest.unwrap_or(0));
                }
                batch = self.rows.push(fresh)?;
                self.firsts.push(
                    u32::try_from(before)
                        .map_err(|_| internal("a mode state past 2^32 values".to_owned()))?,
                );
            }
        }
        self.counts.resize(self.seen.len(), 0);
        let mut stops = stops.iter().peekable();
        let mut next = before;
        let mut fresh = 0_u32;
        for (k, (&g, &id)) in of.iter().zip(&ids).enumerate() {
            self.stop(&mut stops, k)?;
            let id = id as usize;
            let new = id == next;
            if new {
                self.rows.link(g, batch, fresh)?;
                next += 1;
                fresh += 1;
            }
            let c = self.counts.get_mut(id).ok_or_else(out_of_range)?;
            *c = c.saturating_add(count(k));
            if let Some(mut leader) = self.leader.take_if(|l| l.group == g) {
                self.raise(&mut leader, id, self.sample(id)?, new)?;
                self.leader = Some(leader);
            }
        }
        self.stop(&mut stops, of.len())
    }

    /// Takes the snapshots of `stops` that are due after `k` rows.
    fn stop<'a>(
        &mut self,
        stops: &mut std::iter::Peekable<impl Iterator<Item = &'a Stop>>,
        k: usize,
    ) -> Result<()> {
        while let Some(&(_, from, to)) = stops.next_if(|s| s.0 <= k) {
            let leader = match self.leader.take_if(|l| l.group == from) {
                Some(leader) => leader,
                None => self.leader(from)?,
            };
            let winner = (leader.top > 0).then_some(leader.win.1);
            self.leader = Some(leader);
            self.winners.insert(to, winner);
        }
        Ok(())
    }

    /// Merges partial states (keys lists with counts lists) into `groups`.
    pub(super) fn merge(&mut self, groups: &[u32], states: &[&ArrayRef]) -> Result<()> {
        let [keys, counts] = states else {
            return Err(internal(
                "a mode state of another shape than its keys and counts".to_owned(),
            ));
        };
        let Some(keys) = keys.as_list_opt::<i32>() else {
            return Err(internal(format!(
                "a mode keys state of another type than a list: {}",
                keys.data_type()
            )));
        };
        let Some(counts) = counts.as_list_opt::<i32>() else {
            return Err(internal(format!(
                "a mode counts state of another type than a list: {}",
                counts.data_type()
            )));
        };
        if keys.len() != groups.len() || counts.len() != groups.len() {
            return Err(internal(
                "a mode state of another length than the group ids".to_owned(),
            ));
        }
        let Some(count_values) = counts.values().as_primitive_opt::<Int64Type>() else {
            return Err(internal(format!(
                "a mode counts state of another type than bigint: {}",
                counts.values().data_type()
            )));
        };
        // The keys of every list, with a group and a count each; what a NULL
        // list spans is left out.
        let (first, spanned) = span(keys);
        let mut of = Vec::with_capacity(spanned);
        let mut keep = Vec::with_capacity(spanned);
        let mut add = Vec::with_capacity(spanned);
        for (i, &g) in groups.iter().enumerate() {
            if keys.is_null(i) || counts.is_null(i) {
                continue;
            }
            let own = counts.value_length(i);
            if own != keys.value_length(i) {
                return Err(internal(
                    "a mode state whose keys and counts differ".to_owned(),
                ));
            }
            let at = |l: &ListArray| {
                let at = l.value_offsets().get(i).copied().unwrap_or(0);
                usize::try_from(at).unwrap_or(0)
            };
            let start = at(counts);
            let end = start + usize::try_from(own).unwrap_or(0);
            let row = u32::try_from(at(keys).saturating_sub(first))
                .map_err(|_| internal("a mode state past 2^32 values".to_owned()))?;
            let own = count_values.values().get(start..end).unwrap_or_default();
            for (row, &c) in (row..).zip(own) {
                keep.push(row);
                of.push(g);
                add.push(u64::try_from(c).unwrap_or(0));
            }
        }
        if keep.is_empty() {
            return Ok(());
        }
        let values = narrowed(keys.values().slice(first, spanned), &keep)?;
        let values = normalize(values, &self.arg_type)?;
        self.add(&of, values, |k| add.get(k).copied().unwrap_or(0), &[])
    }

    /// Calls `f` with every pair of group `g` in first-seen order: its
    /// number and its sample.
    fn each_pair(&self, g: u32, mut f: impl FnMut(usize, Sample)) -> Result<()> {
        let mut known = true;
        self.rows.each_run(g, |batch, row, len| {
            let Some(&first) = self.firsts.get(batch as usize) else {
                known = false;
                return;
            };
            for row in row..row.saturating_add(len) {
                f(first as usize + row as usize, (batch, row));
            }
        })?;
        if known { Ok(()) } else { Err(out_of_range()) }
    }

    /// The count of pair `pair`.
    fn count(&self, pair: usize) -> u64 {
        self.counts.get(pair).copied().unwrap_or(0)
    }

    /// The partial states of groups `ids`: the distinct keys with their
    /// counts (never NULL; empty groups hold empty lists).
    pub(super) fn state(&self, ids: &[u32]) -> Result<Vec<ArrayRef>> {
        if ids.iter().any(|g| self.winners.contains_key(g)) {
            return Err(internal("a partial state of a mode snapshot".to_owned()));
        }
        let (offsets, keys) = self.rows.gather(ids, &self.arg_type)?;
        let mut counts = Vec::with_capacity(keys.len());
        for &g in ids {
            self.each_pair(g, |pair, _| {
                counts.push(i64::try_from(self.count(pair)).unwrap_or(i64::MAX));
            })?;
        }
        let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
        let list = |name: &str, nullable: bool, values: ArrayRef| {
            let field = Arc::new(Field::new(name, values.data_type().clone(), nullable));
            ListArray::try_new(field, offsets.clone(), values, None)
                .map(|a| Arc::new(a) as ArrayRef)
                .map_err(|e| internal(e.to_string()))
        };
        Ok(vec![
            list("key", true, keys)?,
            list("count", false, Arc::new(Int64Array::from(counts)))?,
        ])
    }

    /// The final values of groups `ids` (NULL for no value).
    pub(super) fn evaluate(&self, ids: &[u32]) -> Result<ArrayRef> {
        let winners = ids
            .iter()
            .map(|g| match self.winners.get(g) {
                Some(&winner) => Ok(winner),
                None => self.winner(*g),
            })
            .collect::<Result<Vec<_>>>()?;
        self.rows.at(&winners, &self.arg_type)
    }

    /// The sample of pair `pair`.
    fn sample(&self, pair: usize) -> Result<Sample> {
        let batches = self.firsts.partition_point(|&f| f as usize <= pair);
        let batch = batches.checked_sub(1).ok_or_else(out_of_range)?;
        let first = self.firsts.get(batch).ok_or_else(out_of_range)?;
        let row = pair - *first as usize;
        match (u32::try_from(batch), u32::try_from(row)) {
            (Ok(batch), Ok(row)) => Ok((batch, row)),
            _ => Err(out_of_range()),
        }
    }

    /// The winning sample of group `g`, if it has a value.
    fn winner(&self, g: u32) -> Result<Option<Sample>> {
        let (mut top, mut tied, mut win) = (0, false, None);
        self.each_pair(g, |pair, sample| {
            let count = self.count(pair);
            if count > top {
                (top, tied, win) = (count, false, Some(sample));
            } else if count == top {
                tied = true;
            }
        })?;
        if !tied {
            return Ok(win);
        }
        if self.replays() {
            return self.replayed(g, top).map(Some);
        }
        Ok(Some(self.leader(g)?.win.1))
    }

    /// The first pair of group `g` with the greatest count `top`, in the slot
    /// order of the last of Spark's `tables`, each filled in the slot order
    /// of the one before. One table is held at a time.
    ///
    /// Only the first holds values as the call made them ([`generic_row`]).
    fn replayed(&self, g: u32, top: u64) -> Result<Sample> {
        let values = self.rows.values_of(g)?;
        let _turn = (values >= TURNS_FROM).then(|| lock(&self.turn));
        let mut keys: Vec<(u32, i32)> = Vec::with_capacity(values);
        let mut bytes = Vec::new();
        let mut done = Ok(());
        self.each_pair(g, |pair, (batch, row)| {
            if done.is_ok() {
                let key = self.first_hash(pair, (batch, row), &mut bytes);
                done = key.map(|key| keys.push(key));
            }
        })?;
        done?;
        let mut table = SparkTable::new();
        for n in 0..self.tables {
            if n == 1 && self.built != BuiltValue::Read {
                for key in &mut keys {
                    let pair = key.0 as usize;
                    *key = self.hash(pair, self.sample(pair)?, &mut bytes)?;
                }
            }
            table.clear();
            for &(key, hash) in &keys {
                table.insert(key, hash);
            }
            keys.clear();
            keys.extend(table.keys());
        }
        let mut keys = keys.into_iter().map(|(key, _)| key as usize);
        let pair = keys.find(|&pair| self.count(pair) == top);
        self.sample(pair.ok_or_else(out_of_range)?)
    }

    /// The key of `pair` in Spark's table and its `hashCode`; `bytes` is room
    /// for its value.
    fn hash(&self, pair: usize, sample: Sample, bytes: &mut Vec<u8>) -> Result<(u32, i32)> {
        let key = u32::try_from(pair).map_err(|_| out_of_range())?;
        let values = self.rows.values(sample.0)?;
        let hash = spark_hash(values, sample.1 as usize, &self.arg_type, bytes)?;
        Ok((key, hash))
    }

    /// [`hash`](Self::hash) in the first of an aggregation's tables.
    fn first_hash(&self, pair: usize, sample: Sample, bytes: &mut Vec<u8>) -> Result<(u32, i32)> {
        if self.built == BuiltValue::Read {
            return self.hash(pair, sample, bytes);
        }
        let key = u32::try_from(pair).map_err(|_| out_of_range())?;
        let values = self.rows.values(sample.0)?;
        let hash = generic_row::hash(values, sample.1 as usize, &self.built, bytes)?;
        Ok((key, hash))
    }

    /// The leader of group `g`, from all its pairs.
    fn leader(&self, g: u32) -> Result<Leader> {
        let mut leader = Leader {
            group: g,
            top: 0,
            win: (0, (0, 0)),
            at: 0,
            table: self.hashed.then(SparkTable::new),
            bytes: Vec::new(),
        };
        let mut done = Ok(());
        self.each_pair(g, |pair, sample| {
            if done.is_ok() {
                done = self.raise(&mut leader, pair, sample, true);
            }
        })?;
        done.map(|()| leader)
    }

    /// The count of `pair`, of the group of `leader`, rose; `new` when the
    /// leader does not know the pair yet.
    fn raise(&self, leader: &mut Leader, pair: usize, sample: Sample, new: bool) -> Result<()> {
        let count = self.count(pair);
        if count < leader.top && (!new || leader.table.is_none()) {
            return Ok(());
        }
        if let Some(table) = &mut leader.table {
            let (key, hash) = self.hash(pair, sample, &mut leader.bytes)?;
            let at = if new {
                table.insert(key, hash)
            } else {
                Some(table.find(key, hash))
            };
            let Some(at) = at else {
                // Every key moved.
                leader.top = leader.top.max(count);
                let top = leader.top;
                let (at, key) = table
                    .first(|key| self.count(key as usize) == top)
                    .ok_or_else(out_of_range)?;
                leader.at = at;
                leader.win = (key as usize, self.sample(key as usize)?);
                return Ok(());
            };
            if count > leader.top || (count == leader.top && at < leader.at) {
                (leader.top, leader.at, leader.win) = (count, at, (pair, sample));
            }
            return Ok(());
        }
        let wins = count > leader.top
            || match self.tiebreak {
                // Pairs are numbered as they were first seen.
                Tiebreak::Arbitrary => pair < leader.win.0,
                Tiebreak::Smallest => self.cmp((pair, sample), leader.win)?.is_lt(),
                Tiebreak::Largest => self.cmp((pair, sample), leader.win)?.is_gt(),
            };
        if wins {
            (leader.top, leader.win) = (count, (pair, sample));
        }
        Ok(())
    }

    /// Spark's value ordering of the pairs `a` and `b` of one group.
    fn cmp(&self, a: (usize, Sample), b: (usize, Sample)) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering;
        let (x, y) = (self.rows.values(a.1.0)?, self.rows.values(b.1.0)?);
        let (ar, br) = (a.1.1 as usize, b.1.1 as usize);
        Ok(match &self.arg_type {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Interval(IntervalUnit::YearMonth)
            | DataType::Duration(TimeUnit::Microsecond)
            | DataType::Boolean
            | DataType::Decimal64(..)
            | DataType::Decimal128(..) => int_key(x, ar)?.cmp(&int_key(y, br)?),
            DataType::Float32 | DataType::Float64 => {
                let (u, v) = (float_key(x, ar)?, float_key(y, br)?);
                match (u.is_nan(), v.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    (false, false) => u.partial_cmp(&v).unwrap_or(Ordering::Equal),
                }
            }
            DataType::Utf8 | DataType::Utf8View | DataType::Binary | DataType::BinaryView => {
                byte_key(x, ar)?.cmp(byte_key(y, br)?)
            }
            // Nested types have no value ordering here; their encoded keys
            // (after the one group's number) compare deterministically (no
            // golden pins it down).
            _ => self.seen.row(a.0).cmp(self.seen.row(b.0)),
        })
    }
}

/// The first value the lists of `l` span and how many they span.
fn span(l: &ListArray) -> (usize, usize) {
    let offsets = l.value_offsets();
    let first = offsets.first().copied().unwrap_or(0);
    let last = offsets.last().copied().unwrap_or(0);
    (
        usize::try_from(first).unwrap_or(0),
        usize::try_from(last.saturating_sub(first)).unwrap_or(0),
    )
}

fn out_of_range() -> krishiv_common::error::KrishivError {
    internal("a mode value out of range".to_owned())
}

/// Whether [`spark_hash`] knows the `hashCode` of type `t`.
fn has_hash(t: &DataType) -> bool {
    use DataType as T;
    matches!(
        t,
        T::Int8
            | T::Int16
            | T::Int32
            | T::Int64
            | T::Date32
            | T::Timestamp(TimeUnit::Microsecond, _)
            | T::Interval(IntervalUnit::YearMonth)
            | T::Duration(TimeUnit::Microsecond)
            | T::Boolean
            | T::Float32
            | T::Float64
            | T::Decimal64(..)
            | T::Decimal128(..)
            | T::Utf8
            | T::Utf8View
            | T::Binary
            | T::BinaryView
    ) || unsafe_row::known(t)
}

/// Spark's `hashCode` of one value of a type that [`has_hash`], for an
/// arbitrary mode tie-break (see the module docs); `bytes` is room for a
/// nested one.
fn spark_hash(col: &ArrayRef, row: usize, t: &DataType, bytes: &mut Vec<u8>) -> Result<i32> {
    debug_assert!(col.is_valid(row));
    Ok(match t {
        DataType::Int8 => i32::from(col.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => i32::from(col.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => col.as_primitive::<Int32Type>().value(row),
        DataType::Date32 => col.as_primitive::<Date32Type>().value(row),
        DataType::Int64 => long_hash(col.as_primitive::<Int64Type>().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            long_hash(col.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            col.as_primitive::<IntervalYearMonthType>().value(row)
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            long_hash(col.as_primitive::<DurationMicrosecondType>().value(row))
        }
        DataType::Boolean => {
            if col.as_boolean().value(row) {
                1231
            } else {
                1237
            }
        }
        DataType::Float32 => float_bits(col, row).cast_signed(),
        DataType::Float64 => double_hash(double_bits(col, row)),
        DataType::Decimal64(_, scale) => {
            let v = col.as_primitive::<Decimal64Type>().value(row);
            decimal_hash(i128::from(v), *scale)?
        }
        DataType::Decimal128(_, scale) => {
            decimal_hash(col.as_primitive::<Decimal128Type>().value(row), *scale)?
        }
        DataType::Utf8 => string_hash(col.as_string::<i32>().value(row).as_bytes()),
        DataType::Utf8View => string_hash(col.as_string_view().value(row).as_bytes()),
        DataType::Binary => binary_hash(col.as_binary::<i32>().value(row)),
        DataType::BinaryView => binary_hash(col.as_binary_view().value(row)),
        _ => unsafe_row::hash(col, row, bytes)?,
    })
}

/// The bits of the `float` `a[i]`, normalized (see the module docs).
fn float_bits(a: &ArrayRef, i: usize) -> u32 {
    let v = a.as_primitive::<Float32Type>().value(i);
    if v == 0.0 {
        0
    } else if v.is_nan() {
        0x7FC0_0000
    } else {
        v.to_bits()
    }
}

/// The bits of the `double` `a[i]`, normalized.
fn double_bits(a: &ArrayRef, i: usize) -> u64 {
    let v = a.as_primitive::<Float64Type>().value(i);
    if v == 0.0 {
        0
    } else if v.is_nan() {
        0x7FF8_0000_0000_0000
    } else {
        v.to_bits()
    }
}

/// `a[i]` as an `i128` (integral, boolean, decimal, date, timestamp).
fn int_key(a: &ArrayRef, i: usize) -> Result<i128> {
    let t = a.data_type();
    Ok(match t {
        DataType::Int8 => i128::from(a.as_primitive::<Int8Type>().value(i)),
        DataType::Int16 => i128::from(a.as_primitive::<Int16Type>().value(i)),
        DataType::Int32 => i128::from(a.as_primitive::<Int32Type>().value(i)),
        DataType::Date32 => i128::from(a.as_primitive::<Date32Type>().value(i)),
        DataType::Int64 => i128::from(a.as_primitive::<Int64Type>().value(i)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            i128::from(a.as_primitive::<TimestampMicrosecondType>().value(i))
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            i128::from(a.as_primitive::<IntervalYearMonthType>().value(i))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            i128::from(a.as_primitive::<DurationMicrosecondType>().value(i))
        }
        DataType::Boolean => i128::from(a.as_boolean().value(i)),
        DataType::Decimal64(..) => i128::from(a.as_primitive::<Decimal64Type>().value(i)),
        DataType::Decimal128(..) => a.as_primitive::<Decimal128Type>().value(i),
        _ => return Err(internal(format!("a mode key of type {t} as an integer"))),
    })
}

/// `a[i]` as an `f64`.
fn float_key(a: &ArrayRef, i: usize) -> Result<f64> {
    if *a.data_type() == DataType::Float32 {
        return Ok(f64::from(a.as_primitive::<Float32Type>().value(i)));
    }
    if *a.data_type() == DataType::Float64 {
        return Ok(a.as_primitive::<Float64Type>().value(i));
    }
    Err(internal(format!(
        "a mode key of type {} as a float",
        a.data_type()
    )))
}

/// `a[i]` as bytes (strings and binaries).
fn byte_key(a: &ArrayRef, i: usize) -> Result<&[u8]> {
    Ok(match a.data_type() {
        DataType::Utf8View => a.as_string_view().value(i).as_bytes(),
        DataType::Utf8 => a.as_string::<i32>().value(i).as_bytes(),
        DataType::BinaryView => a.as_binary_view().value(i),
        DataType::Binary => a.as_binary::<i32>().value(i),
        t => {
            return Err(internal(format!("a mode key of type {t} as bytes")));
        }
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;

    use super::*;

    fn acc() -> ModeAcc {
        ModeAcc::new(DataType::Int64, &AggregateFunction::Mode).unwrap()
    }

    fn ints(v: Vec<i64>) -> ArrayRef {
        Arc::new(Int64Array::from(v))
    }

    fn longs(n: i64, v: fn(i64) -> i64) -> ArrayRef {
        ints((0..n).map(v).collect())
    }

    /// `n` structs of a text, all different, the first a long one.
    fn records(n: usize) -> ArrayRef {
        let text = |i: usize| {
            let width = if i == 0 { 20_000 } else { 30 };
            format!("{i:0>width$}")
        };
        let texts = arrow_array::StringViewArray::from_iter_values((0..n).map(text));
        let field = arrow_schema::Field::new("s", DataType::Utf8View, true);
        Arc::new(arrow_array::StructArray::from(vec![(
            Arc::new(field),
            Arc::new(texts) as ArrayRef,
        )]))
    }

    fn floats(n: i64, v: fn(i64) -> f64) -> ArrayRef {
        Arc::new(arrow_array::Float64Array::from_iter_values((0..n).map(v)))
    }

    fn strings(n: i64, v: fn(i64) -> String) -> ArrayRef {
        Arc::new(arrow_array::StringViewArray::from_iter_values(
            (0..n).map(v),
        ))
    }

    fn decimals64(n: i64, scale: i8, v: fn(i64) -> i64) -> ArrayRef {
        let a = arrow_array::Decimal64Array::from_iter_values((0..n).map(v));
        Arc::new(a.with_precision_and_scale(18, scale).unwrap())
    }

    fn decimals(n: i64, scale: i8, v: fn(i128) -> i128) -> ArrayRef {
        let a = arrow_array::Decimal128Array::from_iter_values((0..i128::from(n)).map(v));
        Arc::new(a.with_precision_and_scale(38, scale).unwrap())
    }

    /// Distinct values, so every one ties. First Spark 4.2.0's picks of
    /// `mode(v) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT
    /// ROW)`, as the rows where the pick changes and the row of the new pick.
    /// Then those of a `GROUP BY` in two phases over one partition of the
    /// first rows, as how many rows and the row of the pick, the same on
    /// 4.2.0 and 4.3.0 (the decimals: on 3.5.7, 4.1.0 and 4.2.0). The binaries
    /// are 4.3.0's alone (4.2.0 has no fixed pick), with bytes over 0x7F. They
    /// cover collisions, tables that doubled up to five times, whether the key
    /// that fills a table moves with the others (the first case) and the tail
    /// bytes of a string.
    #[test]
    fn ties_pick_spark_s_value_in_every_frame() {
        type Picks = &'static [(u32, u32)];
        type Case = (i64, fn(i64) -> ArrayRef, Picks, Picks);
        let cases: &[Case] = &[
            (
                120,
                |n| longs(n, |i| i * 3_246_606 % 1_000_003),
                &[
                    (0, 0),
                    (1, 1),
                    (21, 21),
                    (44, 8),
                    (79, 79),
                    (89, 24),
                    (91, 91),
                    (108, 108),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 21),
                    (45, 8),
                    (46, 8),
                    (60, 8),
                    (89, 66),
                    (90, 24),
                    (91, 24),
                    (120, 108),
                ],
            ),
            (
                800,
                |n| longs(n, |i| i * 31_689 % 1_000_003),
                &[
                    (0, 0),
                    (1, 1),
                    (15, 15),
                    (89, 35),
                    (124, 124),
                    (179, 125),
                    (199, 199),
                    (290, 290),
                    (349, 349),
                    (358, 199),
                    (397, 397),
                    (572, 572),
                    (716, 397),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 15),
                    (45, 15),
                    (46, 15),
                    (60, 15),
                    (89, 15),
                    (90, 35),
                    (91, 35),
                    (200, 199),
                    (800, 397),
                ],
            ),
            (
                400,
                |n| longs(n, |i| i * 791_900_000_000_007 - 1_000_000_000_000_000),
                &[(0, 0), (1, 1), (4, 4), (18, 18), (44, 40), (358, 152)],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 40),
                    (45, 40),
                    (46, 40),
                    (60, 40),
                    (89, 40),
                    (90, 40),
                    (91, 40),
                    (200, 40),
                    (400, 152),
                ],
            ),
            (
                800,
                |n| floats(n, |i| (i * 160 % 1_009) as f64 / 8.0),
                &[
                    (0, 0),
                    (4, 4),
                    (5, 5),
                    (8, 8),
                    (15, 15),
                    (44, 2),
                    (89, 16),
                    (179, 2),
                    (358, 112),
                    (716, 257),
                ],
                &[
                    (1, 0),
                    (2, 0),
                    (44, 16),
                    (45, 2),
                    (46, 2),
                    (60, 15),
                    (89, 77),
                    (90, 16),
                    (91, 37),
                    (200, 2),
                    (800, 257),
                ],
            ),
            (
                800,
                |n| floats(n, |i| (i * 67 % 1_009) as f64 / 8.0),
                &[
                    (0, 0),
                    (3, 3),
                    (9, 9),
                    (17, 17),
                    (65, 65),
                    (89, 22),
                    (156, 156),
                    (179, 22),
                    (358, 177),
                    (403, 403),
                    (716, 177),
                ],
                &[
                    (1, 0),
                    (2, 0),
                    (44, 17),
                    (45, 17),
                    (46, 17),
                    (60, 17),
                    (89, 65),
                    (90, 22),
                    (91, 22),
                    (200, 22),
                    (800, 177),
                ],
            ),
            (
                400,
                |n| {
                    let v = |i: i64| f32::from(u16::try_from(i * 31 % 1_009).unwrap()) / 8.0;
                    Arc::new(arrow_array::Float32Array::from_iter_values((0..n).map(v)))
                },
                &[
                    (0, 0),
                    (3, 3),
                    (4, 4),
                    (34, 34),
                    (44, 2),
                    (89, 51),
                    (358, 143),
                ],
                &[
                    (1, 0),
                    (2, 0),
                    (44, 34),
                    (45, 2),
                    (46, 2),
                    (60, 51),
                    (89, 51),
                    (90, 51),
                    (91, 51),
                    (200, 51),
                    (400, 143),
                ],
            ),
            (
                400,
                |n| strings(n, |i| format!("é{}x", i * 7_919 % 100_003)),
                &[
                    (0, 0),
                    (1, 1),
                    (22, 22),
                    (38, 38),
                    (89, 25),
                    (179, 72),
                    (197, 197),
                    (242, 242),
                    (257, 257),
                    (347, 347),
                    (358, 257),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 38),
                    (45, 38),
                    (46, 38),
                    (60, 38),
                    (89, 38),
                    (90, 25),
                    (91, 25),
                    (200, 197),
                    (400, 257),
                ],
            ),
            (
                400,
                |n| strings(n, |i| format!("é{}x", i * 31_676 % 100_003)),
                &[
                    (0, 0),
                    (1, 1),
                    (2, 2),
                    (3, 3),
                    (8, 8),
                    (17, 17),
                    (26, 26),
                    (89, 74),
                    (201, 201),
                    (251, 251),
                    (358, 202),
                    (376, 376),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 26),
                    (45, 26),
                    (46, 26),
                    (60, 26),
                    (89, 26),
                    (90, 74),
                    (91, 74),
                    (200, 74),
                    (400, 376),
                ],
            ),
            (
                256,
                |n| {
                    Arc::new(arrow_array::Int8Array::from_iter_values(
                        (0..n).map(|i| i8::try_from(i - 128).unwrap()),
                    ))
                },
                &[
                    (0, 0),
                    (1, 1),
                    (5, 5),
                    (6, 6),
                    (7, 7),
                    (12, 12),
                    (21, 21),
                    (48, 48),
                    (179, 102),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 21),
                    (45, 21),
                    (46, 21),
                    (60, 48),
                    (89, 48),
                    (90, 48),
                    (91, 48),
                    (200, 102),
                    (256, 102),
                ],
            ),
            (
                400,
                |n| {
                    let v = |i: i64| u16::try_from(32_768 + i * 7_919 % 32_768).unwrap();
                    Arc::new(arrow_array::BinaryViewArray::from_iter_values(
                        (0..n).map(|i| v(i).to_be_bytes()),
                    ))
                },
                &[
                    (0, 0),
                    (1, 1),
                    (5, 5),
                    (6, 6),
                    (41, 41),
                    (44, 6),
                    (52, 52),
                    (89, 19),
                    (179, 6),
                    (189, 189),
                    (349, 349),
                    (358, 287),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 30),
                    (45, 6),
                    (46, 6),
                    (60, 26),
                    (89, 26),
                    (90, 19),
                    (91, 19),
                    (200, 52),
                    (400, 287),
                ],
            ),
            (
                400,
                |n| decimals64(n, 2, |i| i * 7_919 % 100_003),
                &[
                    (0, 0),
                    (2, 2),
                    (3, 3),
                    (21, 21),
                    (31, 31),
                    (89, 21),
                    (179, 142),
                    (283, 283),
                    (326, 326),
                    (358, 334),
                ],
                &[
                    (1, 0),
                    (2, 0),
                    (44, 31),
                    (45, 31),
                    (46, 31),
                    (60, 31),
                    (89, 31),
                    (90, 21),
                    (91, 21),
                    (200, 142),
                    (400, 334),
                ],
            ),
            (
                400,
                |n| decimals64(n, 6, |i| (i - 100) * 7_919 * 250_000),
                &[
                    (0, 0),
                    (1, 1),
                    (7, 7),
                    (44, 1),
                    (89, 3),
                    (104, 104),
                    (179, 3),
                    (285, 285),
                    (358, 95),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 7),
                    (45, 1),
                    (46, 1),
                    (60, 1),
                    (89, 1),
                    (90, 3),
                    (91, 3),
                    (200, 3),
                    (400, 95),
                ],
            ),
            (
                400,
                |n| decimals(n, 5, |i| (i - 100) * 791_900_000_000 * 1_000_003 * 100_000),
                &[
                    (0, 0),
                    (4, 4),
                    (9, 9),
                    (12, 12),
                    (13, 13),
                    (29, 29),
                    (38, 38),
                    (44, 44),
                    (55, 55),
                    (89, 44),
                    (168, 168),
                    (358, 20),
                ],
                &[
                    (1, 0),
                    (2, 0),
                    (44, 38),
                    (45, 44),
                    (46, 44),
                    (60, 55),
                    (89, 55),
                    (90, 44),
                    (91, 44),
                    (200, 168),
                    (400, 20),
                ],
            ),
            (
                400,
                |n| {
                    decimals(n, 6, |i| {
                        (i - 200) * 791_900_000_007 * 1_000_000_000_039 * 1_000
                    })
                },
                &[
                    (0, 0),
                    (1, 1),
                    (3, 3),
                    (8, 8),
                    (24, 24),
                    (36, 36),
                    (44, 24),
                    (57, 57),
                    (89, 24),
                    (161, 161),
                    (179, 111),
                    (211, 211),
                    (348, 348),
                    (358, 111),
                ],
                &[
                    (1, 0),
                    (2, 1),
                    (44, 24),
                    (45, 24),
                    (46, 24),
                    (60, 57),
                    (89, 57),
                    (90, 24),
                    (91, 24),
                    (200, 111),
                    (400, 111),
                ],
            ),
        ];
        for (case, &(n, values, changes, grouped)) in cases.iter().enumerate() {
            check_picks(&format!("case {case}"), &values(n), changes, grouped);
        }
    }

    /// Checks the picks among the distinct values `col`, as
    /// `ties_pick_spark_s_value_in_every_frame` lists them: those of the
    /// frames `changes`, then those of a `GROUP BY` of the first rows.
    pub(super) fn check_picks(
        case: &str,
        col: &ArrayRef,
        changes: &[(u32, u32)],
        grouped: &[(u32, u32)],
    ) {
        let n = u32::try_from(col.len()).unwrap();
        let mut want = Vec::new();
        for (k, &(from, pick)) in changes.iter().enumerate() {
            let to = changes.get(k + 1).map_or(n, |c| c.0);
            want.extend((from..to).map(|_| pick));
        }
        let want = arrow_select::take::take(col, &UInt32Array::from(want), None).unwrap();
        let t = col.data_type();
        let mut a = ModeAcc::new(t.clone(), &AggregateFunction::Mode).unwrap();
        a.resize(n as usize + 1);
        // In two batches: the leader goes on from one to the next.
        for (from, to) in [(0, n / 3), (n / 3, n)] {
            let parts = vec![0; (to - from) as usize];
            let snapshots: Vec<u32> = (from + 1..=to).collect();
            let run = Running {
                parts: &parts,
                snapshots: &snapshots,
            };
            let col = col.slice(from as usize, parts.len());
            a.fold(&parts, &col, &|_| true, Some(&run)).unwrap();
        }
        let every: Vec<u32> = (1..=n).collect();
        assert_eq!(&a.evaluate(&every).unwrap(), &want, "{case}, {t}");
        // A group of the first rows: a window's frame, then an aggregation.
        for &(len, pick) in grouped {
            let mut a = ModeAcc::new(t.clone(), &AggregateFunction::Mode).unwrap();
            a.resize(1);
            let groups = vec![0; len as usize];
            a.fold(&groups, &col.slice(0, len as usize), &|_| true, None)
                .unwrap();
            let got = a.evaluate(&[0]).unwrap();
            let frame = want.slice(len as usize - 1, 1);
            assert_eq!(&got, &frame, "{case}, {t}, {len}");
            a.in_phases();
            let got = a.evaluate(&[0]).unwrap();
            let pick = col.slice(pick as usize, 1);
            assert_eq!(&got, &pick, "{case}, {t}, {len} grouped");
        }
    }

    /// A running frame's winner is the one of the same rows folded alone,
    /// with repeated values, NULLs, two partitions in turn and a merge between
    /// the batches, for every tie-break and for a type without a hash.
    #[test]
    fn a_running_winner_is_the_winner_of_its_rows() {
        use AggregateFunction as F;
        let n = 900_u32;
        let v = |i: u32| i64::from(i * i % 83);
        let lists = (0..n).map(|i| Some(vec![Some(v(i))]));
        // A list of times has no hash here, so a tie keeps the first seen.
        let times = arrow_array::Time64NanosecondArray::from_iter_values((0..n).map(v));
        let time = arrow_schema::Field::new("element", times.data_type().clone(), true);
        let one = arrow_buffer::OffsetBuffer::from_lengths(vec![1; n as usize]);
        let times = ListArray::new(Arc::new(time), one, Arc::new(times), None);
        assert!(!has_hash(times.data_type()));
        let cols: [ArrayRef; 3] = [
            Arc::new(times),
            ints((0..n).map(v).collect()),
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists)),
        ];
        let valid = |i: usize| !i.is_multiple_of(7);
        for (f, col) in [F::Mode, F::ModeMin, F::ModeMax]
            .iter()
            .flat_map(|f| cols.iter().map(move |c| (f, c)))
        {
            let new = || ModeAcc::new(col.data_type().clone(), f).unwrap();
            let mut other = new();
            other.resize(1);
            other
                .fold(&[0; 5], &col.slice(40, 5), &|_| true, None)
                .unwrap();
            let state = other.state(&[0]).unwrap();
            let state: Vec<&ArrayRef> = state.iter().collect();
            let mut a = new();
            a.resize(n as usize + 2);
            let part = |i: u32| i / 100 % 2;
            for from in [0, n / 2] {
                let rows = from..from + n / 2;
                let parts: Vec<u32> = rows.clone().map(part).collect();
                let snapshots: Vec<u32> = rows.map(|i| i + 2).collect();
                let run = Running {
                    parts: &parts,
                    snapshots: &snapshots,
                };
                let at = from as usize;
                let half = col.slice(at, parts.len());
                a.fold(&parts, &half, &|i| valid(i + at), Some(&run))
                    .unwrap();
                a.merge(&[part(from + n / 2 - 1)], &state).unwrap();
            }
            for i in (0..n).step_by(13) {
                let mut alone = new();
                alone.resize(1);
                for from in [0, n / 2] {
                    let at = from as usize;
                    let end = (i + 1).min(from + n / 2).max(from) as usize;
                    let half = col.slice(at, end - at);
                    let mine =
                        |r: usize| valid(r + at) && part(u32::try_from(r + at).unwrap()) == part(i);
                    alone.fold(&vec![0; end - at], &half, &mine, None).unwrap();
                    let merged = i >= n / 2 && from == 0;
                    if merged && part(n / 2 - 1) == part(i) {
                        alone.merge(&[0], &state).unwrap();
                    }
                }
                let t = col.data_type();
                let got = a.evaluate(&[i + 2]).unwrap();
                assert_eq!(
                    &got,
                    &alone.evaluate(&[0]).unwrap(),
                    "{f:?} of {t}, row {i}"
                );
            }
        }
    }

    /// A snapshot a row costs no look at the rest of the group: 200,000 rows,
    /// all distinct, would be 20 billion looks.
    #[test]
    fn a_large_running_partition_is_linear() {
        use AggregateFunction as F;
        let n = 200_000_u32;
        for f in [F::Mode, F::ModeMin, F::ModeMax] {
            let mut a = ModeAcc::new(DataType::Int64, &f).unwrap();
            a.resize(n as usize + 1);
            let parts = vec![0; n as usize];
            let snapshots: Vec<u32> = (1..=n).collect();
            let run = Running {
                parts: &parts,
                snapshots: &snapshots,
            };
            a.fold(
                &parts,
                &ints((0..i64::from(n)).collect()),
                &|_| true,
                Some(&run),
            )
            .unwrap();
            let last = a.evaluate(&[n]).unwrap();
            assert_eq!(&last, &a.evaluate(&[0]).unwrap(), "{f:?}");
        }
    }

    /// Partial states merge: counts add, and the winner is the most
    /// frequent value across both.
    #[test]
    fn states_merge_and_evaluate() {
        let mut a = acc();
        a.resize(2);
        a.reserve(1);
        a.fold(&[0, 0, 0, 1], &ints(vec![5, 5, 7, 9]), &|_| true, None)
            .unwrap();
        let states = a.state(&[0, 1]).unwrap();
        let mut b = acc();
        b.resize(1);
        b.fold(&[0, 0], &ints(vec![7, 7]), &|_| true, None).unwrap();
        let refs: Vec<&ArrayRef> = states.iter().collect();
        b.merge(&[0, 0], &refs).unwrap();
        let out = b.evaluate(&[0]).unwrap();
        assert_eq!(out.as_primitive::<Int64Type>().value(0), 7);
    }

    /// The data buffers of a string mode state's key column: its list's
    /// child.
    fn key_buffers(states: &[ArrayRef]) -> usize {
        states[0]
            .as_list::<i32>()
            .values()
            .as_string_view()
            .data_buffers()
            .len()
    }

    /// A mode state over many groups keeps the buffer lists its groups
    /// share once, through two merge rounds (a per-group concatenation
    /// gave one buffer per group, then every group's whole list again).
    #[test]
    fn string_states_keep_their_buffer_count_through_merge_rounds() {
        let groups = 500_u32;
        let ids: Vec<u32> = (0..groups).collect();
        let mut a = ModeAcc::new(DataType::Utf8View, &AggregateFunction::Mode).unwrap();
        a.resize(groups as usize);
        a.reserve(1);
        let mut rows: Vec<u32> = Vec::new();
        let mut values: Vec<String> = Vec::new();
        for g in 0..groups {
            for k in 0..3 {
                rows.push(g);
                values.push(format!("group-{g:04}-value-{}-long-enough", k % 2));
            }
        }
        let col: ArrayRef = Arc::new(arrow_array::StringViewArray::from_iter_values(values));
        let bound = col.as_string_view().data_buffers().len();
        a.fold(&rows, &col, &|_| true, None).unwrap();
        let mut states = a.state(&ids).unwrap();
        let want = a.evaluate(&ids).unwrap();
        assert!(key_buffers(&states) <= bound, "{}", key_buffers(&states));
        for round in 0..2 {
            let mut next = ModeAcc::new(DataType::Utf8View, &AggregateFunction::Mode).unwrap();
            next.resize(groups as usize);
            let refs: Vec<&ArrayRef> = states.iter().collect();
            next.merge(&ids, &refs).unwrap();
            states = next.state(&ids).unwrap();
            assert!(
                key_buffers(&states) <= bound,
                "round {round}: {} buffers",
                key_buffers(&states)
            );
            assert_eq!(
                texts(&next.evaluate(&ids).unwrap()),
                texts(&want),
                "round {round}"
            );
        }
    }

    /// A state holds a group's keys in first-seen order, whatever repeats
    /// lie between them in the input.
    #[test]
    fn a_state_is_in_first_seen_order() {
        let mut a = acc();
        a.resize(1);
        a.reserve(1);
        a.fold(&[0, 0, 0], &ints(vec![1, 2, 3]), &|_| true, None)
            .unwrap();
        // 2 repeats between the new keys 4 and 5, 1 after them.
        a.fold(&[0; 5], &ints(vec![4, 2, 5, 1, 6]), &|_| true, None)
            .unwrap();
        let states = a.state(&[0]).unwrap();
        let keys = states[0].as_list::<i32>().value(0);
        let keys: Vec<i64> = keys.as_primitive::<Int64Type>().values().to_vec();
        assert_eq!(keys, [1, 2, 3, 4, 5, 6]);
        let counts = states[1].as_list::<i32>().value(0);
        let counts: Vec<i64> = counts.as_primitive::<Int64Type>().values().to_vec();
        assert_eq!(counts, [2, 2, 1, 1, 1, 1]);
    }

    /// Groups whose samples interleave across shared chunks: each group's
    /// keys, in its first-seen order, from one copy into the state.
    #[test]
    fn interleaved_groups_state_their_own_keys() {
        let mut a = acc();
        a.resize(2);
        a.reserve(2);
        a.fold(&[0, 1, 0, 1], &ints(vec![1, 2, 3, 4]), &|_| true, None)
            .unwrap();
        a.fold(&[1, 0, 1, 0], &ints(vec![5, 1, 2, 6]), &|_| true, None)
            .unwrap();
        let states = a.state(&[1, 0]).unwrap();
        let keys = |g: usize| -> Vec<i64> {
            let k = states[0].as_list::<i32>().value(g);
            k.as_primitive::<Int64Type>().values().to_vec()
        };
        assert_eq!(keys(0), [2, 4, 5]);
        assert_eq!(keys(1), [1, 3, 6]);
        assert!(a.state(&[]).unwrap()[0].is_empty());
    }

    fn texts(a: &ArrayRef) -> Vec<Option<String>> {
        a.as_string_view()
            .iter()
            .map(|v| v.map(str::to_owned))
            .collect()
    }

    /// A running fold gives each snapshot the winner after its row, and the
    /// group goes on counting behind it; a snapshot has no partial state.
    #[test]
    fn snapshots_hold_the_winner_after_their_row() {
        let mut a = ModeAcc::new(DataType::Int64, &AggregateFunction::ModeMin).unwrap();
        a.resize(6);
        let col: ArrayRef = Arc::new(Int64Array::from(vec![
            None,
            Some(7),
            Some(5),
            Some(7),
            Some(5),
            Some(5),
        ]));
        let run = Running {
            parts: &[0; 6],
            snapshots: &[1, 2, 3, 4, Running::NONE, 5],
        };
        a.fold(&[0; 6], &col, &|i| col.is_valid(i), Some(&run))
            .unwrap();
        let out = a.evaluate(&[1, 2, 3, 4, 5, 0]).unwrap();
        let want = vec![None, Some(7), Some(5), Some(7), Some(5), Some(5)];
        assert_eq!(out.as_primitive::<Int64Type>(), &Int64Array::from(want));
        assert!(a.state(&[0]).is_ok());
        assert!(a.state(&[1]).is_err());
        // An untyped NULL column still takes its snapshots.
        let nulls = arrow_array::new_null_array(&DataType::Null, 1);
        let run = Running {
            parts: &[0],
            snapshots: &[1],
        };
        a.fold(&[0], &nulls, &|_| false, Some(&run)).unwrap();
        assert_eq!(
            a.evaluate(&[1])
                .unwrap()
                .as_primitive::<Int64Type>()
                .value(0),
            5
        );
    }

    /// The window's price of a row covers a running fold whose every row is a
    /// new pair with a snapshot, over one partition or many.
    #[test]
    fn a_running_fold_is_within_its_price_a_row() {
        let wide = |i: i64| format!("{i:0>60}");
        let cols: [ArrayRef; 3] = [
            records(3_000),
            ints((0..3_000).collect()),
            Arc::new(arrow_array::StringViewArray::from_iter_values(
                (0..3_000).map(wide),
            )),
        ];
        for col in cols {
            for (n, parts) in [(1, 1), (9, 1), (3_000, 1), (3_000, 400)] {
                let col = col.slice(0, n as usize);
                let t = col.data_type().clone();
                let mut a = ModeAcc::new(t, &AggregateFunction::Mode).unwrap();
                a.resize((parts + n) as usize);
                let groups = a.size();
                let of: Vec<u32> = (0..n).map(|i| i % parts).collect();
                let snapshots: Vec<u32> = (parts..parts + n).collect();
                let run = Running {
                    parts: &of,
                    snapshots: &snapshots,
                };
                a.fold(&of, &col, &|_| true, Some(&run)).unwrap();
                // As `window::eval::snapshot_width`.
                let per = crate::aggregate::kept_bytes(&col).div_ceil(n as usize);
                let whole = Kept::whole(&col, false, true);
                let key = per.max(whole.encoded.div_ceil(n as usize));
                let width = per + key + whole.widest.div_ceil(n as usize);
                let price = n as usize * running_row_bytes(width.max(16));
                // A batch's handles and the least buffers.
                let held = a.size() - groups;
                assert!(
                    held <= price + RUNNING_BYTES + 1_024,
                    "{n} rows: {held} > {price}"
                );
            }
        }
    }

    /// The size of an aggregation's state holds the tables of a replay of its
    /// largest group; a window's, and one of an ordered form, has none.
    #[test]
    fn an_aggregation_s_size_holds_its_largest_replay() {
        for n in [1_u32, 2, 44, 45, 89, 90, 3_000] {
            let mut a = acc();
            a.resize(2);
            let groups: Vec<u32> = (0..=n).map(|i| u32::from(i == n)).collect();
            let col = longs(i64::from(n) + 1, |i| i);
            a.fold(&groups, &col, &|_| true, None).unwrap();
            let window = a.size();
            a.in_phases();
            let replay = a.size() - window;
            if n == 1 {
                assert_eq!(replay, 0);
                continue;
            }
            let mut table = SparkTable::new();
            for key in 0..n {
                table.insert(key, key.cast_signed());
            }
            // While the last doubling moved the keys, the old slots were there.
            let slots = match table.size() {
                table::FIRST_BYTES => table::FIRST_BYTES,
                size => size + size / 2,
            };
            let keys = n as usize * size_of::<(u32, i32)>();
            let held = slots + keys;
            assert!(replay >= held, "{n} values: {replay}");
            assert!(replay <= 4 * held, "{n} values: {replay}");
        }
        // A nested value is hashed in a buffer, which may double as it grows.
        for (n, buffers) in [(1, 0), (2, 1), (90, 1)] {
            let col = records(n);
            let mut a = ModeAcc::new(col.data_type().clone(), &AggregateFunction::Mode).unwrap();
            a.resize(1);
            a.fold(&vec![0; n], &col, &|_| true, None).unwrap();
            let window = a.size();
            a.in_phases();
            let widest = row_lens(&col).into_iter().max().unwrap();
            assert!(widest >= 20_000);
            let want = replay_bytes(n) + buffers * 2 * widest;
            assert_eq!(a.size() - window, want, "{n} values");
        }
        let mut a = ModeAcc::new(DataType::Int64, &AggregateFunction::ModeMin).unwrap();
        a.resize(1);
        a.fold(&[0; 9], &longs(9, |i| i), &|_| true, None).unwrap();
        let window = a.size();
        a.in_phases();
        assert_eq!(a.size(), window);
    }

    /// While a large group is replayed another waits, so that the one
    /// allowance in the size is enough; a small one doesn't.
    #[test]
    fn large_replays_take_turns() {
        let small = u32::try_from(TURNS_FROM).unwrap() - 1;
        let mut a = acc();
        a.resize(2);
        let groups: Vec<u32> = (0..2 * small + 1).map(|i| u32::from(i >= small)).collect();
        let col = longs(i64::from(2 * small + 1), |i| i);
        a.fold(&groups, &col, &|_| true, None).unwrap();
        assert!(!a.takes_turns(), "one table");
        a.in_phases();
        assert!(a.takes_turns());
        let mut few = acc();
        few.resize(1);
        let one = vec![0; small as usize];
        few.fold(&one, &col.slice(0, one.len()), &|_| true, None)
            .unwrap();
        few.in_phases();
        assert!(!few.takes_turns(), "small groups");
        let want = a.evaluate(&[1]).unwrap();
        let (send, got) = std::sync::mpsc::channel();
        std::thread::scope(|threads| {
            let turn = lock(&a.turn);
            a.evaluate(&[0]).unwrap();
            let a = &a;
            threads.spawn(move || send.send(a.evaluate(&[1]).unwrap()).unwrap());
            let wait = std::time::Duration::from_millis(50);
            assert!(got.recv_timeout(wait).is_err());
            drop(turn);
            assert_eq!(&got.recv().unwrap(), &want);
        });
    }

    /// A projection covers what the fold or merge after it holds.
    #[test]
    fn projections_cover_what_an_update_holds() {
        let again = arrow_array::UInt32Array::from_iter_values((0..3_000).map(|i| i % 700));
        let nested = arrow_select::take::take(&records(700), &again, None).unwrap();
        for col in [longs(3_000, |i| i % 700), nested] {
            let new = || ModeAcc::new(col.data_type().clone(), &AggregateFunction::Mode).unwrap();
            projections_cover(&col, new);
            projections_cover(&col, || {
                let mut a = new();
                a.in_phases();
                a
            });
        }
    }

    fn projections_cover(col: &ArrayRef, new: impl Fn() -> ModeAcc) {
        let groups: Vec<u32> = (0..3_000).map(|i| i % 11).collect();
        let mut a = new();
        let mut b = new();
        let ids: Vec<u32> = (0..11).collect();
        for new in [11, 0, 0] {
            let want = a.projected(new, Some(col), false);
            a.reserve(new);
            a.resize(11);
            a.fold(&groups, col, &|_| true, None).unwrap();
            assert!(a.size() <= want, "{} > {want}", a.size());
            let states = a.state(&ids).unwrap();
            let want = b.projected(new, Some(&states[0]), true);
            b.reserve(new);
            b.resize(11);
            b.merge(&ids, &states.iter().collect::<Vec<_>>()).unwrap();
            assert!(b.size() <= want, "{} > {want}", b.size());
        }
    }

    /// Misshapen folds and states are refused, not misread; an untyped NULL
    /// column folds nothing.
    #[test]
    fn misshapen_inputs_are_refused() {
        assert!(ModeAcc::new(DataType::Int64, &AggregateFunction::Count).is_err());
        let mut a = acc();
        a.resize(1);
        assert!(a.fold(&[0, 0], &ints(vec![1]), &|_| true, None).is_err());
        let nulls: ArrayRef = arrow_array::new_null_array(&DataType::Null, 1);
        a.fold(&[0], &nulls, &|_| true, None).unwrap();
        assert!(a.evaluate(&[0]).unwrap().is_null(0));
        let one = ints(vec![1]);
        assert!(a.merge(&[0], &[&one]).is_err());
        assert!(a.merge(&[0], &[&one, &one]).is_err());
        let states = a.state(&[0]).unwrap();
        let refs: Vec<&ArrayRef> = states.iter().collect();
        assert!(a.merge(&[0, 0], &refs).is_err());
        let list = Arc::clone(&states[0]);
        assert!(a.merge(&[0], &[&list, &one]).is_err());
        assert!(a.merge(&[0], &[&one, &list]).is_err());
    }
}
