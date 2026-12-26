// SPDX-License-Identifier: Apache-2.0
//! Direct-index probe of a small build (perf levers J1 and J2, TPC-DS q62,
//! q99, q14, q47, q57).
//!
//! A build of at most [`MAX_ROWS`] rows whose one key is an integer column
//! with values in a span of at most [`SPAN_PER_ROW`] slots a row (and at
//! most [`MAX_SLOTS`]) is probed through an array indexed by `key - min`:
//! each slot holds the partition and the newest build row of that key, the
//! row [`JoinTable::find_heads`] would return. A probe row then costs one
//! subtraction and one load: no key encoding, no hash, no index walk. Older
//! rows with the same key stay chained in their table
//! ([`JoinTable::next_of`]), so duplicates, marks and the emission of build
//! rows are those of the hashed path.
//!
//! Built once per build, by the first probe driver that reads the level-0
//! tables (`build.rs` `Level0::direct`, shared by every probe driver and
//! dropped with the tables), only when none of them spilled; a NULL probe key or one outside the span finds nothing,
//! as in the hashed path. Null-safe (`<=>`) keys and null-aware anti joins
//! keep the hashed path. `krishiv.exec.join.directIndex` switches it off.
//!
//! Large builds (lever J2): a build of more than [`SMALL_ROWS`] rows (J1's
//! cap) is refused from the range of its key ([`KeyRange`], folded by the
//! build sink as it stores rows: a span that does not fit, or whose slots
//! exceed the [`DirectBudget`]) before any per-row work, and is indexed
//! only once the probe drivers together have probed [`PROBE_FACTOR`] times
//! its rows on the hashed path (`probe.rs` `direct_index`), so a short
//! probe never pays for an index of a large build. The probe switches
//! between batches: a batch probed either way gives the same rows in the
//! same order.
//!
//! Memory: the slot array (8 bytes a slot) is reserved from the build's
//! consumer for the index's life (`Level0::direct_memory`), and the
//! build-time vectors ([`BUILD_BYTES_PER_ROW`] a row) while it is built; a
//! refused reservation keeps the hashed path. The span limit is four slots a row with a floor of 64 slots (a build of
//! fewer than 16 rows may span 64 values). What the index keeps (slots and
//! decoded payload) is bounded by its [`DirectBudget`]: for a build with a
//! spill scope, a thirty-second of the query's memory limit (at least J1's
//! 384 KiB, at most [`MAX_BUDGET_BYTES`], 72 MiB), so the index never holds
//! more than a small share of what the query's spilling operators can use.
//! Every build without a spill scope (such as the broadcast build shared by
//! a worker's tasks, `broadcast.rs`, which keeps its tables and memory for
//! the job's life and cannot give them back) keeps J1's limits: at most
//! [`SMALL_ROWS`] rows and 384 KiB of slots and payload together.
//!
//! Build payload (perf lever P3): a direct build whose level-0 tables hold
//! at most [`MAX_PAYLOAD_BYTES`] (and whose decoded payload fits the
//! budget) also has its payload decoded once into
//! Arrow columns ([`DirectPayload`]), every row of every table in table
//! then row order, with the decoder the probe would use per pair. A probe
//! then fills its build columns with an Arrow `take` by row instead of
//! decoding one payload row per output row: the same values, since they
//! come from the same decoder (a string view `take` copies the views and
//! shares the buffers). A taken view column whose buffers hold more than
//! 16 times the bytes its views use is compacted (`gc`), as the probe
//! side's selections are (`compact_sparse_views`), so a small output batch
//! is not charged downstream for the whole payload. The columns (one copy
//! per build) are reserved from the index's reservation for its life:
//! before the decode, an estimate of the columns ([`PayloadEstimate`]) and
//! of what the decode holds while it runs (the pair and row lists, builder
//! growth), trued up to the columns' size after it; a refused reservation
//! probes without them, decoding per pair.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, UInt32Array};
use arrow_schema::DataType;
use krishiv_memory::Reservation;

use super::keys::KeyCodec;
use super::table::{JoinTable, NONE, RowArena};
use crate::error::Result;
use crate::rows::RowSource;

/// The most build rows a direct index covers (lever J2; DuckDB's perfect
/// hash join takes a key range up to 2^20).
pub(crate) const MAX_ROWS: usize = 1 << 20;

/// The most build rows a direct index is made of at once (lever J1's cap):
/// a larger build needs its key range from the build ([`KeyRange`]) and a
/// probe of at least [`PROBE_FACTOR`] times its rows first.
pub(crate) const SMALL_ROWS: usize = 4096;

/// A build of more than [`SMALL_ROWS`] rows gets its index once the probe
/// drivers together have probed this many times its rows on the hashed
/// path: the index's making and the payload's decode (a pass over the
/// build each) then cost under a quarter of what the probe already did.
pub(crate) const PROBE_FACTOR: usize = 4;

/// The most slots a direct index holds per build row.
pub(crate) const SPAN_PER_ROW: usize = 4;

/// The most slots of a direct index (a small build with a sparse key keeps
/// the hashed path).
pub(crate) const MAX_SLOTS: usize = 1 << 20;

/// The most bytes the level-0 tables of a direct build may hold for its
/// payload to be decoded once ([`DirectPayload`]).
pub(crate) const MAX_PAYLOAD_BYTES: usize = 64 << 20;

/// The decoded payload's estimated bytes: the level-0 tables' held bytes
/// and this many bytes a row for the columns' offsets and views.
const PAYLOAD_BYTES_PER_ROW: usize = 16;

/// The bytes a row the payload decode holds while it runs, besides the
/// columns: its `(partition, row)` pair (16 B) and the row-byte slices the
/// decoder reads (32 B).
const PAYLOAD_TRANSIENT_PER_ROW: usize = 48;

/// J1's slot cap in bytes (16,384 slots), the floor of a [`DirectBudget`].
const J1_SLOT_BYTES: usize = 128 * 1024;

/// J1's payload cap in bytes, with [`J1_SLOT_BYTES`] the floor of a
/// [`DirectBudget`] and a shared build's whole budget.
const J1_PAYLOAD_BYTES: usize = 256 * 1024;

/// The most bytes a direct index keeps: [`MAX_SLOTS`] slots and
/// [`MAX_PAYLOAD_BYTES`] of payload.
pub(crate) const MAX_BUDGET_BYTES: usize = MAX_SLOTS * 8 + MAX_PAYLOAD_BYTES;

/// A build's direct index may keep at most this fraction of the query's
/// memory limit ([`DirectBudget::of_limit`]).
const BUDGET_SHARE: usize = 32;

/// What a build's direct index may keep for its life (module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectBudget {
    /// The most build rows.
    pub(crate) rows: usize,
    /// The most bytes of slots and decoded payload together.
    pub(crate) bytes: usize,
}

impl DirectBudget {
    /// The budget of a build that can spill, under a query memory limit of
    /// `limit` bytes (`None`: no limit).
    pub(crate) fn of_limit(limit: Option<usize>) -> Self {
        let share = limit.map_or(MAX_BUDGET_BYTES, |l| l / BUDGET_SHARE);
        Self {
            rows: MAX_ROWS,
            bytes: share.clamp(J1_SLOT_BYTES + J1_PAYLOAD_BYTES, MAX_BUDGET_BYTES),
        }
    }

    /// The budget of a build without a spill scope, which holds its memory
    /// for the job's life: lever J1's limits.
    pub(crate) fn unspillable() -> Self {
        Self {
            rows: SMALL_ROWS,
            bytes: J1_SLOT_BYTES + J1_PAYLOAD_BYTES,
        }
    }
}

/// An empty slot.
const EMPTY: u64 = u64::MAX;

/// The bytes a build row takes while the index is built: its partition and
/// row, its key bytes' slice, its decoded key and value.
const BUILD_BYTES_PER_ROW: usize = 64;

/// The direct index of one build: for key `k`, slot `k - min` holds
/// `partition << 32 | row`, or [`EMPTY`].
#[derive(Debug)]
pub(crate) struct Direct {
    min: i64,
    slots: Vec<u64>,
    /// The build columns decoded once, when the tables are small enough.
    payload: Option<Arc<DirectPayload>>,
    /// The slot array's and the payload's bytes, released when the index
    /// drops.
    memory: Reservation,
    /// What the index may keep, slots and payload together.
    budget: DirectBudget,
}

impl Direct {
    /// The direct index of `tables` (the level-0 partitions; `spilled` the
    /// mask of those spilled), when the build qualifies (module docs) and
    /// `memory` grants its bytes.
    pub(crate) fn of(
        tables: &[Option<JoinTable>],
        spilled: u64,
        codec: &KeyCodec,
        range: KeyRange,
        budget: DirectBudget,
        mut memory: Reservation,
    ) -> Option<Self> {
        if spilled != 0 || codec.null_safe().iter().any(|&s| s) {
            return None;
        }
        let layout = codec.layout()?;
        let rows: usize = tables.iter().flatten().map(|t| t.arena().len()).sum();
        if rows == 0 || rows > MAX_ROWS.min(budget.rows) {
            return None;
        }
        // Past lever J1's cap, refused from the build's key range before
        // any per-row work (lever J2).
        if rows > SMALL_ROWS && !range.fits(rows, budget) {
            return None;
        }
        let building = rows.saturating_mul(BUILD_BYTES_PER_ROW);
        memory.try_grow(building).ok()?;
        // Every indexed row's key bytes, with its partition and row.
        let mut at: Vec<(u32, u32)> = Vec::with_capacity(rows);
        let mut keys: Vec<&[u8]> = Vec::with_capacity(rows);
        for (p, t) in tables.iter().enumerate() {
            let Some(t) = t else { continue };
            let p = u32::try_from(p).ok()?;
            let arena = t.arena();
            for r in 0..u32::try_from(arena.len()).ok()? {
                if !arena.indexed(r) {
                    continue;
                }
                // Only row-layout key rows: arrow-row bytes (row layout
                // off, or a build column with no row arena) keep the
                // hashed path rather than being decoded as a layout row.
                keys.push(arena.layout_key_bytes(r)?);
                at.push((p, r));
            }
        }
        let cols = layout.decode(&keys).ok()?;
        let [col] = cols.as_slice() else {
            return None;
        };
        let values = int_values(col)?;
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        for v in values.iter().flatten() {
            min = min.min(*v);
            max = max.max(*v);
        }
        if min > max {
            return None;
        }
        let span = usize::try_from(max.checked_sub(min)?)
            .ok()?
            .checked_add(1)?;
        let slot_bytes = span.saturating_mul(std::mem::size_of::<u64>());
        if !span_fits(span, rows) || slot_bytes > budget.bytes {
            return None;
        }
        memory.try_grow(slot_bytes).ok()?;
        let mut slots = vec![EMPTY; span];
        // Rows in table order and, within a table, in row order: the last
        // row written to a slot is the newest of its key (a key lives in one
        // partition).
        for ((p, r), v) in at.iter().zip(&values) {
            let Some(v) = v else { continue };
            let i = usize::try_from(v - min).ok()?;
            *slots.get_mut(i)? = (u64::from(*p) << 32) | u64::from(*r);
        }
        drop((at, keys, values, cols));
        memory.shrink(building);
        Some(Self {
            min,
            slots,
            payload: None,
            memory,
            budget,
        })
    }

    /// This index with the build's payload decoded once by `decode`, when
    /// `estimate` says the tables may be decoded, the estimated columns fit
    /// the index's [`DirectBudget`] beside its slots, and its reservation
    /// grants the estimate (the columns and what the decode holds while it
    /// runs). The estimate is reserved before the decode, so the decode
    /// never holds bytes the pool has not granted, then trued up to the
    /// payload's size; a refusal before (`decode` does not run) or after
    /// keeps no payload.
    pub(crate) fn with_payload_of(
        mut self,
        estimate: Option<PayloadEstimate>,
        decode: impl FnOnce() -> Option<DirectPayload>,
    ) -> Self {
        let Some(estimate) = estimate else {
            return self;
        };
        let slots = self.slots.len().saturating_mul(std::mem::size_of::<u64>());
        if estimate.lasting.saturating_add(slots) > self.budget.bytes {
            return self;
        }
        let reserved = estimate.reserved();
        if self.memory.try_grow(reserved).is_err() {
            return self;
        }
        let payload = decode();
        let size = payload.as_ref().map_or(0, DirectPayload::memory_size);
        let fits = size.saturating_add(slots) <= self.budget.bytes
            && match size.checked_sub(reserved) {
                Some(extra) => self.memory.try_grow(extra).is_ok(),
                None => {
                    self.memory.shrink(reserved - size);
                    true
                }
            };
        if fits {
            self.payload = payload.map(Arc::new);
        } else {
            // Every refusal here still holds the whole estimate.
            self.memory.shrink(reserved);
        }
        self
    }

    /// The bytes this index holds in its reservation.
    #[cfg(test)]
    pub(crate) fn reserved(&self) -> usize {
        self.memory.size()
    }

    /// The build's decoded payload, when it was decoded.
    pub(crate) fn payload(&self) -> Option<&Arc<DirectPayload>> {
        self.payload.as_ref()
    }

    /// For each row of `col` (the probe's key column, in the build key's
    /// type), its build partition and newest matching row, or [`NONE`];
    /// `None` when `col` is not of an integer type this index reads.
    pub(crate) fn find(&self, col: &ArrayRef, heads: &mut [u32], parts: &mut [u8]) -> Option<()> {
        let n = col.len();
        if heads.len() != n || parts.len() != n {
            return None;
        }
        let mut put = |i: usize, v: i64| {
            let slot = v
                .checked_sub(self.min)
                .and_then(|d| usize::try_from(d).ok())
                .and_then(|d| self.slots.get(d))
                .copied()
                .unwrap_or(EMPTY);
            if slot != EMPTY {
                // The partition fits in a byte: at most 2^MAX_RADIX_BITS.
                parts[i] = u8::try_from(slot >> 32).unwrap_or(0);
                heads[i] = u32::try_from(slot & u64::from(u32::MAX)).unwrap_or(NONE);
            }
        };
        match col.data_type() {
            DataType::Int32 => {
                let a = col.as_primitive_opt::<Int32Type>()?;
                probe_each(a.values(), a.nulls(), |i, v| put(i, i64::from(v)));
            }
            DataType::Int64 => {
                let a = col.as_primitive_opt::<Int64Type>()?;
                probe_each(a.values(), a.nulls(), put);
            }
            _ => return None,
        }
        Some(())
    }
}

/// Whether a key span of `span` slots fits a direct index of `rows` build
/// rows: at most [`MAX_SLOTS`] and [`SPAN_PER_ROW`] slots a row (a build of
/// fewer than 16 rows may span 64).
fn span_fits(span: usize, rows: usize) -> bool {
    span <= MAX_SLOTS && span <= SPAN_PER_ROW.saturating_mul(rows.max(16))
}

/// The range of a build's one integer key over its non-NULL values, folded
/// by the build drivers as they sink (lever J2): a direct index of more than
/// [`SMALL_ROWS`] rows is refused from it before any per-row work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum KeyRange {
    /// No non-NULL key yet.
    #[default]
    Empty,
    /// The least and greatest key.
    Span(i64, i64),
    /// Not known: not one `Int32`/`Int64` key.
    Unknown,
}

impl KeyRange {
    /// The range of `col` (a build key column), [`KeyRange::Unknown`] when
    /// it is not an `Int32` or `Int64` column.
    pub(crate) fn of(col: &ArrayRef) -> Self {
        match col.data_type() {
            DataType::Int32 => col
                .as_primitive_opt::<Int32Type>()
                .map_or(Self::Unknown, |a| Self::fold(a.values(), a.nulls())),
            DataType::Int64 => col
                .as_primitive_opt::<Int64Type>()
                .map_or(Self::Unknown, |a| Self::fold(a.values(), a.nulls())),
            _ => Self::Unknown,
        }
    }

    fn fold<T: Copy + Into<i64>>(values: &[T], nulls: Option<&arrow_buffer::NullBuffer>) -> Self {
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        match nulls.filter(|n| n.null_count() > 0) {
            None => {
                for &v in values {
                    let v: i64 = v.into();
                    lo = lo.min(v);
                    hi = hi.max(v);
                }
            }
            Some(n) => {
                for i in n.valid_indices() {
                    if let Some(&v) = values.get(i) {
                        let v: i64 = v.into();
                        lo = lo.min(v);
                        hi = hi.max(v);
                    }
                }
            }
        }
        if lo > hi {
            Self::Empty
        } else {
            Self::Span(lo, hi)
        }
    }

    /// The range of both.
    #[must_use]
    pub(crate) fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
            (Self::Empty, r) | (r, Self::Empty) => r,
            (Self::Span(a, b), Self::Span(c, d)) => Self::Span(a.min(c), b.max(d)),
        }
    }

    /// Whether a direct index of `rows` build rows over this range may
    /// fit ([`span_fits`]) with its slots within `budget`'s bytes; an
    /// unknown or empty range does not.
    pub(crate) fn fits(self, rows: usize, budget: DirectBudget) -> bool {
        let Self::Span(lo, hi) = self else {
            return false;
        };
        hi.checked_sub(lo)
            .and_then(|d| usize::try_from(d).ok())
            .and_then(|d| d.checked_add(1))
            .is_some_and(|span| {
                span_fits(span, rows)
                    && span.saturating_mul(std::mem::size_of::<u64>()) <= budget.bytes
            })
    }
}

/// The bytes a payload decode of a direct build's tables takes
/// ([`Direct::with_payload_of`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PayloadEstimate {
    /// The decoded columns: the tables' held bytes and
    /// [`PAYLOAD_BYTES_PER_ROW`] a row.
    pub(crate) lasting: usize,
    /// What the decode holds while it runs besides the columns: the pair
    /// and row lists ([`PAYLOAD_TRANSIENT_PER_ROW`] a row) and as much again
    /// as the held bytes for builder growth.
    pub(crate) transient: usize,
}

impl PayloadEstimate {
    /// The estimate for `tables`; `None` when they hold more than
    /// [`MAX_PAYLOAD_BYTES`], so nothing is reserved for a payload
    /// [`DirectPayload::of`] would not decode.
    pub(crate) fn of(tables: &[Option<JoinTable>]) -> Option<Self> {
        let (mut held, mut rows) = (0usize, 0usize);
        for t in tables.iter().flatten() {
            held = held.saturating_add(t.arena().held_bytes());
            rows = rows.saturating_add(t.arena().len());
        }
        Self::of_sizes(held, rows)
    }

    /// [`of`](Self::of) over the tables' held bytes and rows.
    fn of_sizes(held: usize, rows: usize) -> Option<Self> {
        (held <= MAX_PAYLOAD_BYTES).then(|| Self {
            lasting: held.saturating_add(rows.saturating_mul(PAYLOAD_BYTES_PER_ROW)),
            transient: held.saturating_add(rows.saturating_mul(PAYLOAD_TRANSIENT_PER_ROW)),
        })
    }

    /// The bytes reserved before the decode.
    pub(crate) fn reserved(self) -> usize {
        self.lasting.saturating_add(self.transient)
    }
}

/// The build columns of every row of a direct build's level-0 tables,
/// decoded once (module docs, perf lever P3): row `r` of partition `p` is
/// row `base[p] + r` of each column.
#[derive(Debug)]
pub(crate) struct DirectPayload {
    /// Each partition's first row in `columns`; `None` for a partition
    /// without a table.
    base: Vec<Option<u32>>,
    /// Each partition's row count.
    len: Vec<u32>,
    columns: Vec<ArrayRef>,
}

impl DirectPayload {
    /// The payload of `tables`, decoded by `decode` from the pairs
    /// `(partition, row)` of every row in table then row order; `None`
    /// when the tables hold more than [`MAX_PAYLOAD_BYTES`].
    pub(crate) fn of(
        tables: &[Option<JoinTable>],
        decode: impl FnOnce(&[(usize, u32)]) -> Result<Vec<ArrayRef>>,
    ) -> Result<Option<Self>> {
        let held: usize = tables
            .iter()
            .flatten()
            .map(|t| t.arena().held_bytes())
            .sum();
        let lens: Vec<Option<usize>> = tables
            .iter()
            .map(|t| t.as_ref().map(|t| t.arena().len()))
            .collect();
        Self::of_lens(held, &lens, decode)
    }

    /// [`of`](Self::of) over the tables' held bytes and each partition's
    /// row count (`None`: no table).
    fn of_lens(
        held: usize,
        lens: &[Option<usize>],
        decode: impl FnOnce(&[(usize, u32)]) -> Result<Vec<ArrayRef>>,
    ) -> Result<Option<Self>> {
        if held > MAX_PAYLOAD_BYTES {
            return Ok(None);
        }
        let mut base = Vec::with_capacity(lens.len());
        let mut len = Vec::with_capacity(lens.len());
        let total = lens
            .iter()
            .flatten()
            .fold(0usize, |s, &n| s.saturating_add(n));
        let mut pairs = Vec::with_capacity(total);
        for (p, n) in lens.iter().enumerate() {
            let Some(n) = *n else {
                base.push(None);
                len.push(0);
                continue;
            };
            let (Ok(start), Ok(n)) = (u32::try_from(pairs.len()), u32::try_from(n)) else {
                return Ok(None);
            };
            base.push(Some(start));
            len.push(n);
            pairs.extend((0..n).map(|r| (p, r)));
        }
        let columns = decode(&pairs)?;
        Ok(Some(Self { base, len, columns }))
    }

    /// The build columns of the pairs `build` (partition, row), taken from
    /// the decoded columns; `None` when a pair is not one of its rows.
    pub(crate) fn columns(&self, build: &[(usize, u32)]) -> Result<Option<Vec<ArrayRef>>> {
        let mut ids = Vec::with_capacity(build.len());
        for &(p, r) in build {
            match self.id(p, r) {
                Some(id) => ids.push(id),
                None => return Ok(None),
            }
        }
        self.take(&UInt32Array::from(ids)).map(Some)
    }

    /// The decoded row of build row `r` of partition `p`, when it is one.
    #[inline]
    pub(crate) fn id(&self, p: usize, r: u32) -> Option<u32> {
        match (self.base.get(p).copied().flatten(), self.len.get(p)) {
            (Some(start), Some(&n)) if r < n => Some(start + r),
            _ => None,
        }
    }

    /// The build columns of the decoded rows `ids` (each one from
    /// [`id`](Self::id)).
    pub(crate) fn take(&self, ids: &UInt32Array) -> Result<Vec<ArrayRef>> {
        self.columns
            .iter()
            .map(|c| {
                arrow_select::take::take(c.as_ref(), ids, None)
                    .map(compact_sparse)
                    .map_err(|e| crate::error::internal(e.to_string()))
            })
            .collect()
    }

    /// The number of decoded rows (every row of every table).
    pub(crate) fn rows(&self) -> usize {
        self.columns.first().map_or(0, Array::len)
    }

    /// The bytes the decoded columns and the partition offsets hold.
    pub(crate) fn memory_size(&self) -> usize {
        let columns: usize = self.columns.iter().map(Array::get_array_memory_size).sum();
        columns
            + self.base.capacity() * std::mem::size_of::<Option<u32>>()
            + self.len.capacity() * std::mem::size_of::<u32>()
    }
}

/// `col` compacted (`gc`) when it is a view column whose data buffers hold
/// more than 16 times the bytes its views use (module docs).
fn compact_sparse(col: ArrayRef) -> ArrayRef {
    fn sparse(held: usize, used: usize) -> bool {
        held > used.saturating_mul(16)
    }
    match col.data_type() {
        DataType::Utf8View => {
            let a = col.as_string_view();
            let held = a.data_buffers().iter().map(arrow_buffer::Buffer::len).sum();
            if sparse(held, a.total_buffer_bytes_used()) {
                return Arc::new(a.gc());
            }
        }
        DataType::BinaryView => {
            let a = col.as_binary_view();
            let held = a.data_buffers().iter().map(arrow_buffer::Buffer::len).sum();
            if sparse(held, a.total_buffer_bytes_used()) {
                return Arc::new(a.gc());
            }
        }
        _ => {}
    }
    col
}

/// The arena of partition `p` of `tables`, for a payload decoder.
pub(crate) fn arena_of(tables: &[Option<JoinTable>], p: usize) -> Option<&RowArena> {
    tables.get(p).and_then(Option::as_ref).map(JoinTable::arena)
}

/// Calls `f(i, value)` for every non-NULL row `i`.
fn probe_each<T: Copy>(
    values: &[T],
    nulls: Option<&arrow_buffer::NullBuffer>,
    mut f: impl FnMut(usize, T),
) {
    match nulls {
        None => values.iter().enumerate().for_each(|(i, &v)| f(i, v)),
        Some(n) => values
            .iter()
            .enumerate()
            .filter(|(i, _)| n.is_valid(*i))
            .for_each(|(i, &v)| f(i, v)),
    }
}

/// The values of an integer key column as `i64`, NULL as `None`.
fn int_values(col: &ArrayRef) -> Option<Vec<Option<i64>>> {
    match col.data_type() {
        DataType::Int32 => Some(
            col.as_primitive_opt::<Int32Type>()?
                .iter()
                .map(|v| v.map(i64::from))
                .collect(),
        ),
        DataType::Int64 => Some(col.as_primitive_opt::<Int64Type>()?.iter().collect()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::{ArrayRef, Int64Array, StringViewArray};

    use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};

    use super::{
        Direct, DirectBudget, DirectPayload, JoinTable, KeyRange, MAX_BUDGET_BYTES,
        MAX_PAYLOAD_BYTES, MAX_ROWS, PayloadEstimate, SMALL_ROWS, compact_sparse,
    };
    use crate::error::Result;

    /// Column 0: the pair's partition * 100 + row; column 1: a view of
    /// 40-byte strings (not inlined).
    fn decode(pairs: &[(usize, u32)]) -> Result<Vec<ArrayRef>> {
        let ids: Vec<i64> = pairs
            .iter()
            .map(|&(p, r)| i64::try_from(p * 100).unwrap_or(0) + i64::from(r))
            .collect();
        let text: StringViewArray = ids.iter().map(|v| Some(format!("{v:0>40}"))).collect();
        Ok(vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(text) as ArrayRef,
        ])
    }

    fn ids(cols: &[ArrayRef]) -> Vec<i64> {
        cols[0]
            .as_primitive::<arrow_array::types::Int64Type>()
            .values()
            .to_vec()
    }

    #[test]
    fn pairs_map_to_their_rows_across_missing_partitions() -> Result<()> {
        let lens = [Some(3), None, Some(2), Some(0), Some(4)];
        let Some(payload) = DirectPayload::of_lens(0, &lens, decode)? else {
            panic!("a payload under the cap is decoded");
        };
        assert_eq!(payload.rows(), 9);
        let build = [(4, 3), (0, 0), (2, 1), (4, 0), (0, 2)];
        let Some(cols) = payload.columns(&build)? else {
            panic!("every pair is a row of the payload");
        };
        assert_eq!(ids(&cols), vec![403, 0, 201, 400, 2]);
        assert_eq!(cols[1].as_string_view().value(2), format!("{:0>40}", 201));
        Ok(())
    }

    #[test]
    fn a_pair_outside_the_payload_falls_back() -> Result<()> {
        let lens = [Some(3), None, Some(2)];
        let Some(payload) = DirectPayload::of_lens(0, &lens, decode)? else {
            panic!("a payload under the cap is decoded");
        };
        // A row past its partition, a partition without a table, one past
        // the last partition.
        for pair in [(0, 3), (1, 0), (3, 0)] {
            assert!(payload.columns(&[(0, 0), pair])?.is_none(), "{pair:?}");
        }
        Ok(())
    }

    #[test]
    fn a_payload_over_the_cap_is_not_decoded() -> Result<()> {
        let mut called = false;
        let over = DirectPayload::of_lens(MAX_PAYLOAD_BYTES + 1, &[Some(1)], |pairs| {
            called = true;
            decode(pairs)
        })?;
        assert!(over.is_none());
        assert!(!called, "an over-cap payload is never decoded");
        assert!(DirectPayload::of_lens(MAX_PAYLOAD_BYTES, &[Some(1)], decode)?.is_some());
        Ok(())
    }

    #[test]
    fn a_payload_without_columns_takes_none() -> Result<()> {
        let Some(payload) = DirectPayload::of_lens(0, &[Some(2)], |_| Ok(Vec::new()))? else {
            panic!("a payload under the cap is decoded");
        };
        assert_eq!(payload.columns(&[(0, 1)])?.map(|c| c.len()), Some(0));
        Ok(())
    }

    #[test]
    fn a_decode_error_is_returned() {
        let err = DirectPayload::of_lens(0, &[Some(1)], |_| {
            Err(crate::error::internal("bad payload".to_owned()))
        });
        assert!(err.is_err());
    }

    fn held(col: &ArrayRef) -> usize {
        col.as_string_view()
            .data_buffers()
            .iter()
            .map(arrow_buffer::Buffer::len)
            .sum()
    }

    #[test]
    fn a_small_take_of_views_does_not_pin_the_payload() -> Result<()> {
        let lens = [Some(4_000)];
        let Some(payload) = DirectPayload::of_lens(0, &lens, decode)? else {
            panic!("a payload under the cap is decoded");
        };
        let whole = held(&payload.columns[1]);
        let Some(one) = payload.columns(&[(0, 7)])? else {
            panic!("the pair is a row of the payload");
        };
        assert!(
            held(&one[1]) <= 64,
            "one row holds {} of {whole}",
            held(&one[1])
        );
        assert_eq!(one[1].as_string_view().value(0), format!("{:0>40}", 7));
        // A dense take keeps sharing the buffers.
        let all: Vec<(usize, u32)> = (0..4_000).map(|r| (0, r)).collect();
        let Some(dense) = payload.columns(&all)? else {
            panic!("the pairs are rows of the payload");
        };
        assert_eq!(held(&dense[1]), whole);
        Ok(())
    }

    #[test]
    fn other_columns_are_not_compacted() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(Arc::ptr_eq(&compact_sparse(Arc::clone(&col)), &col));
        let bin: ArrayRef = Arc::new(arrow_array::BinaryViewArray::from_iter_values(
            (0..1_000).map(|i| format!("{i:0>40}").into_bytes()),
        ));
        let one =
            arrow_select::take::take(bin.as_ref(), &arrow_array::UInt32Array::from(vec![3]), None)
                .map(compact_sparse);
        let Ok(one) = one else { panic!("take") };
        assert_eq!(
            one.as_binary_view().value(0),
            format!("{:0>40}", 3).as_bytes()
        );
        assert!(
            one.as_binary_view()
                .data_buffers()
                .iter()
                .map(arrow_buffer::Buffer::len)
                .sum::<usize>()
                <= 64
        );
    }

    #[test]
    fn key_ranges_fold_merge_and_gate_the_span() {
        use arrow_array::{Int32Array, StringArray};
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), None, Some(-3), Some(5)]));
        assert_eq!(KeyRange::of(&ints), KeyRange::Span(-3, 7));
        let nulls: ArrayRef = Arc::new(Int64Array::from(vec![None, None]));
        assert_eq!(KeyRange::of(&nulls), KeyRange::Empty);
        let sliced: ArrayRef = Arc::new(Int64Array::from(vec![100, 1, 2, 100]).slice(1, 2));
        assert_eq!(KeyRange::of(&sliced), KeyRange::Span(1, 2));
        let text: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        assert_eq!(KeyRange::of(&text), KeyRange::Unknown);

        let (a, b) = (KeyRange::Span(0, 10), KeyRange::Span(-5, 3));
        assert_eq!(a.merge(b), KeyRange::Span(-5, 10));
        assert_eq!(KeyRange::Empty.merge(b), b);
        assert_eq!(a.merge(KeyRange::Unknown), KeyRange::Unknown);

        // Four slots a row, at most MAX_SLOTS; unknown and empty never fit.
        let all = DirectBudget::of_limit(None);
        assert!(KeyRange::Span(0, 19_999).fits(5_000, all));
        assert!(!KeyRange::Span(0, 20_000).fits(5_000, all));
        assert!(!KeyRange::Span(0, 1 << 20).fits(1 << 20, all));
        assert!(!KeyRange::Span(i64::MIN, i64::MAX).fits(1 << 20, all));
        assert!(!KeyRange::Unknown.fits(10, all));
        assert!(!KeyRange::Empty.fits(10, all));
        // 20,000 slots (160,000 bytes) fit the 384 KiB floor of a 1 MiB
        // limit but not a 100 KiB budget; 12,800 slots (100 KiB) do.
        let floor = DirectBudget::of_limit(Some(1 << 20));
        assert_eq!(floor.bytes, 384 * 1024);
        assert!(KeyRange::Span(0, 19_999).fits(5_000, floor));
        let tight = DirectBudget {
            rows: MAX_ROWS,
            bytes: 100 * 1024,
        };
        assert!(!KeyRange::Span(0, 19_999).fits(5_000, tight));
        assert!(KeyRange::Span(0, 12_799).fits(5_000, tight));
    }

    /// An empty index holding a reservation of a pool limited to `limit`.
    fn index(limit: Option<usize>) -> Direct {
        let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", limit);
        let id = query.register("direct", None);
        Direct {
            min: 0,
            slots: Vec::new(),
            payload: None,
            memory: Reservation::new(query, id),
            budget: DirectBudget::of_limit(None),
        }
    }

    /// A reservation of a pool limited to `limit`, and that pool.
    fn reservation(limit: Option<usize>) -> (Reservation, Arc<dyn MemoryPool>) {
        let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", limit);
        let id = query.register("direct", None);
        (Reservation::new(Arc::clone(&query), id), query)
    }

    /// One row-layout table of the `Int64` keys `keys` (no NULLs), and its
    /// codec.
    fn table_of(keys: &[i64]) -> (Vec<Option<JoinTable>>, super::KeyCodec) {
        use super::super::keys::{Hashing, KeyCodec};
        use super::super::table::{ArenaFormat, RowArena, arena_schema};
        use arrow_array::{RecordBatch, UInt64Array};
        use krishiv_types::batch::Batch;
        let codec = KeyCodec::new(&[arrow_schema::DataType::Int64], vec![false])
            .unwrap_or_else(|e| panic!("{e}"));
        let Some(layout) = codec.layout().cloned() else {
            panic!("one Int64 key has a row layout");
        };
        let hashing = Hashing::new(Some(3), true);
        let col: ArrayRef = Arc::new(Int64Array::from(keys.to_vec()));
        let enc = codec
            .encode(&[col], &hashing)
            .unwrap_or_else(|e| panic!("{e}"));
        let schema = arena_schema(ArenaFormat::Rows {
            keys: &layout,
            payload: None,
            arrow_payload: false,
        })
        .unwrap_or_else(|e| panic!("{e}"));
        let idx: Vec<usize> = (0..keys.len()).collect();
        let mut cols: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from_iter_values(
            idx.iter().map(|&i| enc.hashes()[i]),
        ))];
        cols.extend(
            enc.arena_columns(Some(&layout), &idx)
                .unwrap_or_else(|e| panic!("{e}")),
        );
        let batch = Batch::new(
            RecordBatch::try_new(Arc::clone(&schema), cols).unwrap_or_else(|e| panic!("{e}")),
        );
        let arena = RowArena::over_chunks(&schema, &[batch]).unwrap_or_else(|e| panic!("{e}"));
        let table = JoinTable::build(arena, Some(&layout), hashing.g_seed())
            .unwrap_or_else(|e| panic!("{e}"));
        (vec![Some(table)], codec)
    }

    /// A dense build past J1's cap is indexed with a range that fits; a
    /// range that does not fit refuses it before anything is reserved or
    /// collected (lever J2), though its keys would fit; so does a budget
    /// below its slots, or J1's row cap for an unspillable build.
    #[test]
    fn a_large_build_is_refused_from_its_range_before_any_work() {
        let keys: Vec<i64> = (0..5_000).collect();
        let (tables, codec) = table_of(&keys);
        let fits = KeyRange::Span(0, 4_999);
        let spill = DirectBudget::of_limit(None);
        let (memory, _pool) = reservation(None);
        let Some(made) = Direct::of(&tables, 0, &codec, fits, spill, memory) else {
            panic!("a dense build past J1's cap is indexed");
        };
        assert_eq!(
            made.reserved(),
            5_000 * 8,
            "the slots only, after the build"
        );

        // The keys fit and the pool grants everything: only the range can
        // refuse these, and it does before the build-time vectors
        // (BUILD_BYTES_PER_ROW a row) are asked for.
        for range in [
            KeyRange::Span(0, 1 << 30),
            KeyRange::Unknown,
            KeyRange::Empty,
        ] {
            let (memory, pool) = reservation(None);
            assert!(Direct::of(&tables, 0, &codec, range, spill, memory).is_none());
            assert_eq!(pool.reserved(), 0, "{range:?}");
            assert_eq!(pool.peak_reserved(), 0, "{range:?}: nothing was reserved");
        }
        // The span check after the collection agrees with the range.
        let (memory, _pool) = reservation(None);
        let tight = DirectBudget {
            rows: MAX_ROWS,
            bytes: 5_000 * 8 - 1,
        };
        assert!(Direct::of(&tables, 0, &codec, fits, tight, memory).is_none());
        let (memory, _pool) = reservation(None);
        let shared = DirectBudget::unspillable();
        assert!(Direct::of(&tables, 0, &codec, fits, shared, memory).is_none());
        // A build within J1's cap needs no range.
        let small: Vec<i64> = (0..1_000).collect();
        let (tables, codec) = table_of(&small);
        let (memory, _pool) = reservation(None);
        let any = KeyRange::Unknown;
        assert!(Direct::of(&tables, 0, &codec, any, shared, memory).is_some());
    }

    #[test]
    fn the_budget_is_a_share_of_the_limit_between_j1s_caps_and_the_maximum() {
        let j1 = 384 * 1024;
        assert_eq!(DirectBudget::of_limit(None).bytes, MAX_BUDGET_BYTES);
        assert_eq!(
            DirectBudget::of_limit(Some(12 << 30)).bytes,
            MAX_BUDGET_BYTES
        );
        assert_eq!(DirectBudget::of_limit(Some(320 << 20)).bytes, 10 << 20);
        assert_eq!(DirectBudget::of_limit(Some(1 << 20)).bytes, j1);
        assert_eq!(DirectBudget::of_limit(None).rows, MAX_ROWS);
        let shared = DirectBudget::unspillable();
        assert_eq!((shared.rows, shared.bytes), (SMALL_ROWS, j1));
    }

    #[test]
    fn a_payload_estimate_counts_the_decode_and_stops_at_the_cap() {
        let Some(e) = PayloadEstimate::of_sizes(1_000, 10) else {
            panic!("under the cap");
        };
        assert_eq!(e.lasting, 1_000 + 10 * 16);
        assert_eq!(e.transient, 1_000 + 10 * 48);
        assert_eq!(e.reserved(), e.lasting + e.transient);
        assert!(PayloadEstimate::of_sizes(MAX_PAYLOAD_BYTES, 1).is_some());
        assert!(PayloadEstimate::of_sizes(MAX_PAYLOAD_BYTES + 1, 1).is_none());
    }

    /// Past the budget, before the decode (the estimate) or after it (the
    /// columns' size), the index keeps no payload and nothing reserved for
    /// it; no estimate (tables over the cap) runs no decode.
    #[test]
    fn a_payload_past_the_budget_is_left_out() -> Result<()> {
        let lens = [Some(40)];
        let small = |budget: usize| {
            let mut d = index(None);
            d.budget = DirectBudget {
                rows: MAX_ROWS,
                bytes: budget,
            };
            d
        };
        let mut ran = false;
        let over = small(RESERVED / 2).with_payload_of(
            Some(PayloadEstimate {
                lasting: RESERVED / 2 + 1,
                transient: 0,
            }),
            || {
                ran = true;
                None
            },
        );
        assert!(!ran, "refused before the decode");
        assert!(over.payload().is_none());
        assert_eq!(over.reserved(), 0);

        let Some(bytes) = DirectPayload::of_lens(0, &lens, decode)?.map(|p| p.memory_size()) else {
            panic!("decoded");
        };
        let after = small(bytes - 1).with_payload_of(
            Some(PayloadEstimate {
                lasting: 1,
                transient: 0,
            }),
            || DirectPayload::of_lens(0, &lens, decode).ok().flatten(),
        );
        assert!(after.payload().is_none(), "the columns are past the budget");
        assert_eq!(after.reserved(), 0);

        let mut ran = false;
        let none = index(None).with_payload_of(None, || {
            ran = true;
            None
        });
        assert!(!ran && none.payload().is_none() && none.reserved() == 0);
        Ok(())
    }

    /// What the tests reserve before a decode: 256 KiB.
    const ESTIMATE: PayloadEstimate = PayloadEstimate {
        lasting: 128 * 1024,
        transient: 128 * 1024,
    };
    const RESERVED: usize = 256 * 1024;

    #[test]
    fn the_payload_is_reserved_for_the_index_life_or_left_out() -> Result<()> {
        let lens = [Some(40), Some(24)];
        let Some(payload) = DirectPayload::of_lens(0, &lens, decode)? else {
            panic!("a payload under the cap is decoded");
        };
        let bytes = payload.memory_size();
        assert!(bytes > 64 * 40, "the payload holds its strings: {bytes}");
        let kept = index(None).with_payload_of(Some(ESTIMATE), || Some(payload));
        assert!(kept.payload().is_some());
        assert_eq!(kept.reserved(), bytes);

        // The estimate is reserved before the decode: a pool that grants
        // the payload's bytes but not the estimate decodes nothing.
        let mut ran = false;
        let refused = index(Some(RESERVED - 1)).with_payload_of(Some(ESTIMATE), || {
            ran = true;
            None
        });
        assert!(!ran, "refused before the decode");
        assert!(
            refused.payload().is_none(),
            "a refused reservation probes per pair"
        );
        assert_eq!(refused.reserved(), 0);

        // A decode that gives no payload keeps nothing reserved.
        let none = index(None).with_payload_of(Some(ESTIMATE), || None);
        assert!(none.payload().is_none());
        assert_eq!(none.reserved(), 0);
        Ok(())
    }

    #[test]
    fn a_payload_past_its_estimate_is_trued_up_or_refused_after_the_decode() -> Result<()> {
        // Long strings: the decoded columns hold more than the estimate.
        let wide = |pairs: &[(usize, u32)]| -> Result<Vec<ArrayRef>> {
            let text: StringViewArray = pairs
                .iter()
                .map(|&(_, r)| Some(format!("{r:0>200}")))
                .collect();
            Ok(vec![Arc::new(text) as ArrayRef])
        };
        let lens = [Some(2_000)];
        let payload = || DirectPayload::of_lens(0, &lens, wide).ok().flatten();
        let Some(bytes) = payload().map(|p| p.memory_size()) else {
            panic!("decoded");
        };
        assert!(bytes > RESERVED, "{bytes}");
        let kept = index(None).with_payload_of(Some(ESTIMATE), payload);
        assert!(kept.payload().is_some());
        assert_eq!(kept.reserved(), bytes);
        let refused = index(Some(bytes - 1)).with_payload_of(Some(ESTIMATE), payload);
        assert!(refused.payload().is_none());
        assert_eq!(refused.reserved(), 0);
        Ok(())
    }
}
