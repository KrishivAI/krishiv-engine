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
//! Where several values share the greatest count, Spark's `Mode` keeps
//! the first in its hash map's slot order (`maxBy(_._2)` over an
//! `OpenHashMap`): the slot is `murmur3_32_fixed` (Guava, seed 0) of the
//! key's `hashCode`, in a table of capacity 64 grown past 70% full, with
//! linear probing. The key `hashCode` is the value's for integers (a
//! `Long` folds its halves), Spark's `Murmur3_x86_32` (seed 42) of the
//! bytes for strings, `Arrays.hashCode` for binaries, and the normalized
//! bits for floating point (`-0.0` reads as `0.0`, every NaN as the
//! canonical one, as `NormalizeFloatingNumbers` normalizes them).
//!
//! The accumulator counts by the shared grouping-key encoding (so `NaN`
//! equals `NaN` and `-0.0` equals `0.0`, as for grouping keys) and, for an
//! arbitrary tie-break, replays Spark's table over the tied keys in
//! first-seen order at evaluation: for key sets without collisions the
//! slot order (and the pick) does not depend on insertion order at all,
//! and the golden models never rehash. Only the tied keys are replayed,
//! so a tie in an input with more than 44 distinct values (where Spark's
//! table has grown) may pick another key than Spark; decimal keys hash
//! by their unscaled value, not by `Decimal.hashCode`. No golden covers
//! either case yet. The ordered forms (`ModeMin`,
//! `ModeMax`) pick the smallest or largest among the most frequent by
//! Spark's value ordering instead, and never touch the hash order.
//!
//! # Memory
//! First-seen samples share their input buffers; [`kept_bytes`] (as the
//! collect accumulator's reservation) bounds what an append keeps, and the
//! accumulator's reservation (made by the table from
//! [`ModeAcc::projected`] before folding) covers it with the pair table and
//! the counts. A running window frame's snapshot is the group's winner, not
//! a copy of its counts.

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
            AggregateFunction::Mode => Ok(Self::Arbitrary),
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

/// Guava's `murmur3_32_fixed` hash of one `int` (seed 0): what Spark's
/// `OpenHashSet` hashes every key's `hashCode` with.
fn murmur_fixed(h: i32) -> i32 {
    const C1: u32 = 0xcc9e2d51;
    const C2: u32 = 0x1b873593;
    let mut k = h.cast_unsigned();
    k = k.wrapping_mul(C1);
    k = k.rotate_left(15);
    k = k.wrapping_mul(C2);
    let mut h1 = k;
    h1 = h1.rotate_left(13);
    h1 = h1.wrapping_mul(5).wrapping_add(0xe6546b64);
    // `fmix(h1, 4)`.
    h1 ^= 4;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85ebca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2ae35);
    h1 ^= h1 >> 16;
    h1.cast_signed()
}

/// Spark's `Murmur3_x86_32.hashUnsafeBytes` (seed 42): `UTF8String`'s
/// `hashCode`.
fn murmur_bytes(data: &[u8]) -> i32 {
    const C1: u32 = 0xcc9e2d51;
    const C2: u32 = 0x1b873593;
    let mut h1: u32 = 42;
    let (words, tail) = data.as_chunks::<4>();
    for w in words {
        let mut k = u32::from_le_bytes(*w);
        k = k.wrapping_mul(C1);
        k = k.rotate_left(15);
        k = k.wrapping_mul(C2);
        h1 ^= k;
        h1 = h1.rotate_left(13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe6546b64);
    }
    if !tail.is_empty() {
        let mut k: u32 = 0;
        for (i, &b) in tail.iter().enumerate() {
            // `Platform.getByte` is signed and widened to int.
            k ^= i32::from(b.cast_signed()).cast_unsigned() << (8 * i);
        }
        k = k.wrapping_mul(C1);
        k = k.rotate_left(15);
        k = k.wrapping_mul(C2);
        h1 ^= k;
    }
    h1 ^= u32::try_from(data.len()).unwrap_or(u32::MAX);
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85ebca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2ae35);
    h1 ^= h1 >> 16;
    h1.cast_signed()
}

/// The winning key index of `hashes` with `counts` in Spark's slot order:
/// the first maximum count in ascending slot order, growing the table
/// past 70% full exactly as Spark's `OpenHashSet` grows it (a rehash
/// reinserts in slot order).
fn spark_pick(hashes: &[i32], counts: &[u64]) -> Option<usize> {
    if hashes.is_empty() {
        return None;
    }
    fn slot(slots: &[Option<usize>], hash: i32) -> usize {
        let mut pos = (murmur_fixed(hash).cast_unsigned() as usize) & (slots.len() - 1);
        while slots[pos].is_some() {
            pos = (pos + 1) & (slots.len() - 1);
        }
        pos
    }
    let mut slots: Vec<Option<usize>> = vec![None; 64];
    for key in 0..hashes.len() {
        if (key + 1) as f64 > slots.len() as f64 * 0.7 {
            let cap = slots.len() * 2;
            let old = std::mem::replace(&mut slots, vec![None; cap]);
            for s in old.into_iter().flatten() {
                let pos = slot(&slots, hashes[s]);
                slots[pos] = Some(s);
            }
        }
        let pos = slot(&slots, hashes[key]);
        slots[pos] = Some(key);
    }
    let mut best: Option<usize> = None;
    for s in slots.into_iter().flatten() {
        if best.is_none_or(|b| counts[s] > counts[b]) {
            best = Some(s);
        }
    }
    best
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
/// in a buffer that doubled. The rest: the pair's group and markers, its
/// offset, hash and count, each doubled, its link, three index buckets of five
/// bytes (a doubled table after a step) and the snapshot's winner.
pub(crate) fn running_row_bytes(width: usize) -> usize {
    let pair = 2 * (8 + 3 * size_of::<u64>()) + 2 * size_of::<u128>() + 4 * 5;
    width.saturating_mul(2).saturating_add(pair + WINNER_BYTES)
}

/// The per-group state of one `mode` aggregate.
#[derive(Debug)]
pub(super) struct ModeAcc {
    tiebreak: Tiebreak,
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
    /// The winner each snapshot group took.
    winners: HashMap<u32, Option<Sample>>,
}

impl ModeAcc {
    /// An accumulator of value type `arg` for `function` (`mode` and its
    /// ordered forms).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a value type the shared key
    /// encoding refuses.
    pub(super) fn new(arg: DataType, function: &AggregateFunction) -> Result<Self> {
        Ok(Self {
            tiebreak: Tiebreak::of(function)?,
            encoder: KeyEncoder::new(&[DataType::UInt32, arg.clone()])?,
            arg_type: arg,
            seed: HashSeed::new(Some(0)),
            seen: KeyTable::default(),
            counts: Vec::new(),
            rows: ChainedRows::default(),
            firsts: Vec::new(),
            winners: HashMap::new(),
        })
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
            + self.winners.len() * WINNER_BYTES
    }

    /// [`size`](Self::size) after [`resize`](Self::resize) to `new` more
    /// groups and an update with `arg`, or a merge of it when it holds
    /// `states` (twice its kept bytes: the kept samples plus the transient
    /// take and encode buffers).
    ///
    /// Not what snapshots add: a running window prices them, and the rows
    /// between them, by [`running_row_bytes`].
    pub(super) fn projected(&self, new: usize, arg: Option<&ArrayRef>, states: bool) -> usize {
        let kept = arg.map(|a| Kept::whole(a, states));
        self.projected_kept(new, kept.unwrap_or_default())
    }

    /// [`projected`](Self::projected) for a batch of which the values `kept`
    /// go to this accumulator.
    pub(super) fn projected_kept(&self, new: usize, kept: Kept) -> usize {
        let (rows, bytes) = (kept.values, kept.bytes.saturating_mul(2));
        // A pair's encoding is its value's with the group's 5 bytes.
        let pairs = bytes.saturating_add(rows.saturating_mul(8));
        self.rows
            .projected(new, rows, bytes)
            .saturating_add(self.seen.projected_size(rows, pairs))
            .saturating_add(grown(&self.counts, rows) * size_of::<u64>())
            .saturating_add(grown(&self.firsts, usize::from(rows > 0)) * size_of::<u32>())
            .saturating_add(self.winners.len() * WINNER_BYTES)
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
                batch = self.rows.push(narrowed(values, &fresh)?)?;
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
            if id == next {
                self.rows.link(g, batch, fresh)?;
                next += 1;
                fresh += 1;
            }
            let c = self.counts.get_mut(id).ok_or_else(out_of_range)?;
            *c = c.saturating_add(count(k));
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
            let winner = self.winner(from)?;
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

    /// The winning sample of group `g`, if it has a value.
    fn winner(&self, g: u32) -> Result<Option<Sample>> {
        // The pairs of the greatest count, in first-seen order.
        let mut top = 0;
        let mut tied: Vec<(usize, Sample)> = Vec::new();
        self.each_pair(g, |pair, sample| {
            let count = self.count(pair);
            if count > top {
                top = count;
                tied.clear();
            }
            if count == top {
                tied.push((pair, sample));
            }
        })?;
        let Some((&first, rest)) = tied.split_first() else {
            return Ok(None);
        };
        if rest.is_empty() {
            return Ok(Some(first.1));
        }
        if self.tiebreak == Tiebreak::Arbitrary {
            let hashes = tied
                .iter()
                .map(|&(_, (batch, row))| {
                    spark_hash(self.rows.values(batch)?, row as usize, &self.arg_type)
                })
                .collect::<Result<Vec<_>>>()?;
            let pick = spark_pick(&hashes, &vec![top; tied.len()]);
            return Ok(pick.and_then(|k| tied.get(k)).map(|t| t.1));
        }
        let mut win = first;
        for &other in rest {
            let ord = self.cmp(win, other)?;
            if (self.tiebreak == Tiebreak::Smallest && ord.is_gt())
                || (self.tiebreak == Tiebreak::Largest && ord.is_lt())
            {
                win = other;
            }
        }
        Ok(Some(win.1))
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

/// Spark's `hashCode` of one value for an arbitrary mode tie-break (see
/// the module docs); nested types hash to zero (their ties keep
/// first-seen order, which no golden pins down).
fn spark_hash(col: &ArrayRef, row: usize, t: &DataType) -> Result<i32> {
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
        DataType::Float32 => {
            let mut v = col.as_primitive::<Float32Type>().value(row);
            if v == 0.0 {
                v = 0.0;
            } else if v.is_nan() {
                v = f32::from_bits(0x7FC0_0000);
            }
            v.to_bits().cast_signed()
        }
        DataType::Float64 => {
            let mut v = col.as_primitive::<Float64Type>().value(row);
            if v == 0.0 {
                v = 0.0;
            } else if v.is_nan() {
                v = f64::from_bits(0x7FF8_0000_0000_0000);
            }
            double_hash(v.to_bits())
        }
        DataType::Decimal64(..) => long_hash(col.as_primitive::<Decimal64Type>().value(row)),
        DataType::Decimal128(..) => {
            let v = col.as_primitive::<Decimal128Type>().value(row);
            let lo = i64::try_from(v & 0xFFFF_FFFF).unwrap_or_default();
            let hi = i64::try_from((v >> 64) & 0xFFFF_FFFF).unwrap_or_default();
            long_hash(lo ^ hi)
        }
        DataType::Utf8 => murmur_bytes(col.as_string::<i32>().value(row).as_bytes()),
        DataType::Utf8View => murmur_bytes(col.as_string_view().value(row).as_bytes()),
        DataType::Binary => {
            let b = col.as_binary::<i32>().value(row);
            b.iter().fold(1_i32, |h, &x| {
                31_i32.wrapping_mul(h).wrapping_add(i32::from(x))
            })
        }
        DataType::BinaryView => {
            let b = col.as_binary_view().value(row);
            b.iter().fold(1_i32, |h, &x| {
                31_i32.wrapping_mul(h).wrapping_add(i32::from(x))
            })
        }
        _ => 0,
    })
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

    /// The pick has no winner for no keys, returns a key of 200 (more than
    /// the 44 a 64-slot table holds before it grows), and a strictly larger
    /// count wins whatever the slot order.
    #[test]
    fn spark_pick_survives_table_growth() {
        assert_eq!(spark_pick(&[], &[]), None);
        let hashes: Vec<i32> = (0..200).map(|k| long_hash(i64::from(k) * 7919)).collect();
        let counts = vec![1_u64; 200];
        let picked = spark_pick(&hashes, &counts).unwrap();
        assert!(picked < 200);
        // A strictly larger count always wins, whatever the slot order.
        let mut counts = counts;
        counts[137] = 2;
        assert_eq!(spark_pick(&hashes, &counts), Some(137));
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
        let cols: [ArrayRef; 2] = [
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
                let width = 2 * crate::aggregate::kept_bytes(&col).div_ceil(n as usize);
                let price = n as usize * running_row_bytes(width.max(16));
                // A batch's handles and the least buffers.
                let held = a.size() - groups;
                assert!(held <= price + 1_024, "{n} rows: {held} > {price}");
            }
        }
    }

    /// A projection covers what the fold or merge after it holds.
    #[test]
    fn projections_cover_what_an_update_holds() {
        let col = ints((0..3_000).map(|i| i % 700).collect());
        let groups: Vec<u32> = (0..3_000).map(|i| i % 11).collect();
        let mut a = acc();
        let mut b = acc();
        let ids: Vec<u32> = (0..11).collect();
        for new in [11, 0, 0] {
            let want = a.projected(new, Some(&col), false);
            a.reserve(new);
            a.resize(11);
            a.fold(&groups, &col, &|_| true, None).unwrap();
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
