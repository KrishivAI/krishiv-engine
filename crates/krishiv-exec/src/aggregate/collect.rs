// SPDX-License-Identifier: Apache-2.0
//! The collect and vector accumulators: `collect_list`, `collect_set`
//! (`array_agg`, which the analyzer resolves as `collect_list`) and the
//! element-wise `vector_sum` / `vector_avg` over `ARRAY<FLOAT>`.
//!
//! A collect accumulator keeps the batches it folded with a chain of rows per
//! group ([`super::chained`]), in fold order; merging appends the states'
//! elements the same way, so partial states merge associatively and a partial
//! phase, an exchange and a final phase compose. `collect_set` additionally
//! keeps the encoded distinct (group, value) pairs, through the shared
//! grouping key encoding ([`crate::hash::KeyEncoder`], as grouping and
//! joining use it): NaN equals NaN and `-0.0` equals `0.0`, whatever the input
//! carrier (raw `Utf8` values are normalized to views on append, as the
//! planner types arguments). NULL elements are skipped by both; an empty group
//! is `[]`, never NULL.
//!
//! A vector accumulator keeps, per group, the running sums as `double`s
//! and the count of non-NULL vectors (`None` until a non-NULL vector
//! arrives, so all-NULL is NULL). Empty vectors count as non-NULL vectors
//! of dimension zero; any other dimension change across rows or states is
//! `VECTOR_DIMENSION_MISMATCH`. `vector_avg` divides by the count.
//! NULL elements inside a vector contribute nothing (they are skipped, as
//! NULL vectors are). Sums fold in input order within a partition and
//! merge in partition-index order, so results are deterministic. The
//! partial state is the sums with the count, so merging adds them
//! element-wise.
//!
//! Memory: kept batches share their inputs' buffers and the distinct pairs
//! live in one key table; [`kept_bytes`] bounds what an append keeps, and the
//! accumulator's reservation (made by the table from
//! [`CollectAcc::projected`] / [`VectorAcc::projected`] before folding)
//! covers it with the rows' links. Appends beyond the bound only
//! over-reserve, never leak: a failed fold drops its temporaries with the
//! call.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Float32Array, Float64Array, Int64Array, ListArray,
    OffsetSizeTrait, StringViewArray, UInt32Array,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};

use crate::error::{Result, internal};
use crate::hash::{HashSeed, KeyEncoder, KeyTable};
use krishiv_common::error::VectorDimensionMismatch;

use super::accumulator::Running;
use super::chained::{ChainedRows, narrowed};
use super::kept::Kept;

/// Whether `collect_set` dedups values of type `t`: the shared grouping
/// key encoding must order them. Floats nested inside arrays, structs,
/// maps or dictionaries have per-element normalization in Spark that the
/// encoder does not do; it refuses them rather than split groups.
pub(crate) fn collect_set_supported(t: &DataType) -> bool {
    KeyEncoder::new(std::slice::from_ref(t)).is_ok()
}

/// An upper bound of the bytes a kept copy of `a`'s values holds (validity
/// included). A slice counts only the rows it covers, at any depth: the
/// groups of a batch keep one slice each of the same buffers, so counting a
/// buffer in full would charge a batch once per group (a `collect_list` of a
/// struct over 200,000 keys asked for 2 GiB at once that way).
pub(crate) fn kept_bytes(a: &ArrayRef) -> usize {
    kept(a.as_ref())
}

/// [`kept_bytes`] of an array behind any pointer.
fn kept(a: &dyn Array) -> usize {
    use arrow_schema::DataType as T;
    let n = a.len();
    let values = match a.data_type() {
        T::Null => 0,
        T::Boolean => n.div_ceil(8),
        T::Utf8 => offsets_and_bytes(a.as_string::<i32>().value_offsets()),
        T::Binary => offsets_and_bytes(a.as_binary::<i32>().value_offsets()),
        T::LargeUtf8 => offsets_and_bytes(a.as_string::<i64>().value_offsets()),
        T::LargeBinary => offsets_and_bytes(a.as_binary::<i64>().value_offsets()),
        // Views hold short values inline (16 bytes each) and the lengths of
        // long ones: both, to stay an upper bound.
        T::Utf8View | T::BinaryView => n.saturating_mul(16).saturating_add(views_len(a)),
        T::FixedSizeBinary(size) => n.saturating_mul(usize::try_from(*size).unwrap_or(0)),
        T::List(_) => {
            let l = a.as_list::<i32>();
            elements(l.value_offsets(), l.values().as_ref())
        }
        T::LargeList(_) => {
            let l = a.as_list::<i64>();
            elements(l.value_offsets(), l.values().as_ref())
        }
        T::Map(..) => {
            let m = a.as_map();
            elements(m.value_offsets(), m.entries())
        }
        // Slicing these slices their children.
        T::Struct(_) => a
            .as_struct()
            .columns()
            .iter()
            .fold(0_usize, |sum, c| sum.saturating_add(kept(c.as_ref()))),
        T::FixedSizeList(..) => kept(a.as_fixed_size_list().values().as_ref()),
        // Any other fixed-width value; a carrier that shares values between
        // rows (a dictionary) counts them in full.
        t => match t.primitive_width() {
            Some(width) => n.saturating_mul(width),
            None => a.get_buffer_memory_size(),
        },
    };
    values.saturating_add(n.div_ceil(8))
}

/// The first and last of `offsets` (both 0 when degenerate).
fn bounds<O: OffsetSizeTrait>(offsets: &[O]) -> (usize, usize) {
    match (offsets.first(), offsets.last()) {
        (Some(s), Some(e)) => (s.as_usize(), e.as_usize()),
        _ => (0, 0),
    }
}

/// The bytes of `offsets` and of the value bytes they span.
fn offsets_and_bytes<O: OffsetSizeTrait>(offsets: &[O]) -> usize {
    let (s, e) = bounds(offsets);
    size_of_val(offsets).saturating_add(e.saturating_sub(s))
}

/// The bytes of `offsets` and [`kept`] of the elements of `values` they span.
fn elements<O: OffsetSizeTrait>(offsets: &[O], values: &dyn Array) -> usize {
    let (s, e) = bounds(offsets);
    let spanned = values.slice(s, e.saturating_sub(s));
    size_of_val(offsets).saturating_add(kept(spanned.as_ref()))
}

/// The summed lengths of a view array's values.
pub(super) fn views_len(a: &dyn Array) -> usize {
    match a.data_type() {
        DataType::Utf8View => a
            .as_string_view()
            .views()
            .iter()
            .map(|v| usize::try_from(v & 0xFFFF_FFFF).unwrap_or(0))
            .sum(),
        DataType::BinaryView => a
            .as_binary_view()
            .views()
            .iter()
            .map(|v| usize::try_from(v & 0xFFFF_FFFF).unwrap_or(0))
            .sum(),
        _ => 0,
    }
}

/// `chunk` on the accumulator's element type `elem`: raw string and binary
/// columns keep whatever carrier the input had, while states are views
/// (the planner types arguments as views). Anything else passes through;
/// a carrier that still disagrees fails when the chunks concatenate, never
/// silently.
pub(crate) fn normalize(chunk: ArrayRef, elem: &DataType) -> Result<ArrayRef> {
    if chunk.data_type() == elem {
        return Ok(chunk);
    }
    Ok(match (elem, chunk.data_type()) {
        (DataType::Utf8View, DataType::Utf8) => {
            Arc::new(StringViewArray::from(chunk.as_string::<i32>()))
        }
        (DataType::Utf8View, DataType::LargeUtf8) => {
            Arc::new(StringViewArray::from(chunk.as_string::<i64>()))
        }
        (DataType::BinaryView, DataType::Binary) => {
            Arc::new(BinaryViewArray::from(chunk.as_binary::<i32>()))
        }
        (DataType::BinaryView, DataType::LargeBinary) => {
            Arc::new(BinaryViewArray::from(chunk.as_binary::<i64>()))
        }
        _ => {
            return Err(internal(format!(
                "a collect value of {} for {elem}",
                chunk.data_type()
            )));
        }
    })
}

/// The per-group state of one collect aggregate: the values of every group in
/// fold order, with the distinct (group, value) pairs for the set.
#[derive(Debug)]
pub(crate) struct CollectAcc {
    /// The collected values.
    rows: ChainedRows,
    /// The set's encoding of (group, value), and the pairs seen.
    set: Option<(KeyEncoder, KeyTable)>,
    /// The hash seed of the distinct pairs (fixed: the hash is internal,
    /// never observable).
    seed: HashSeed,
    /// The accumulator's element type (states and results).
    elem: DataType,
}

impl CollectAcc {
    /// An accumulator of element type `element`, deduping when `set`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for an element type the shared key
    /// encoding refuses.
    pub(crate) fn new(element: DataType, set: bool) -> Result<Self> {
        let set = set
            .then(|| KeyEncoder::new(&[DataType::UInt32, element.clone()]))
            .transpose()?
            .map(|encoder| (encoder, KeyTable::default()));
        Ok(Self {
            rows: ChainedRows::default(),
            set,
            seed: HashSeed::new(Some(0)),
            elem: element,
        })
    }

    /// Whether it keeps each value once.
    pub(crate) fn is_set(&self) -> bool {
        self.set.is_some()
    }

    /// Every per-group vector as (length, capacity, element size).
    pub(crate) fn vecs(&self) -> Vec<(usize, usize, usize)> {
        self.rows.vecs()
    }

    /// Bytes held.
    pub(crate) fn size(&self) -> usize {
        self.rows.size() + self.set.as_ref().map_or(0, |(_, seen)| seen.memory_size())
    }

    /// [`size`](Self::size) after [`resize`](Self::resize) to `new` more
    /// groups and an update with `arg`, or a merge of it when it holds
    /// `states` (twice its kept bytes: the append plus the transient take
    /// and encode buffers).
    pub(crate) fn projected(&self, new: usize, arg: Option<&ArrayRef>, states: bool) -> usize {
        let kept = arg.map(|a| Kept::whole(a, states, self.set.is_some()));
        self.projected_kept(new, kept.unwrap_or_default())
    }

    /// [`projected`](Self::projected) for a batch of which the values `kept`
    /// go to this accumulator.
    pub(crate) fn projected_kept(&self, new: usize, kept: Kept) -> usize {
        let (rows, bytes) = (kept.values, kept.bytes.saturating_mul(2));
        let seen = self.set.as_ref().map_or(0, |(_, seen)| {
            let table = seen.projected_size(rows, kept.pair_bytes());
            table.saturating_add(kept.encoded)
        });
        self.rows.projected(new, rows, bytes).saturating_add(seen)
    }

    /// Adds groups up to `n` with empty states.
    pub(crate) fn resize(&mut self, n: usize) {
        self.rows.resize(n);
    }

    /// Reserves room for `new` more groups.
    pub(crate) fn reserve(&mut self, new: usize) {
        self.rows.reserve(new);
    }

    /// Folds the valid rows of `col` into `groups`, in row order, deduped for
    /// the set. With `run`, each snapshot takes the state after its row.
    pub(crate) fn update(
        &mut self,
        groups: &[u32],
        col: &ArrayRef,
        valid: &dyn Fn(usize) -> bool,
        run: Option<&Running<'_>>,
    ) -> Result<()> {
        if col.len() != groups.len() {
            return Err(internal(
                "a collect column of another length than the group ids".to_owned(),
            ));
        }
        let n = u32::try_from(groups.len())
            .map_err(|_| internal("a collect batch past 2^32 rows".to_owned()))?;
        // An untyped NULL column holds no values.
        let keep: Vec<u32> = if matches!(col.data_type(), DataType::Null) {
            Vec::new()
        } else {
            (0..n).filter(|&i| valid(i as usize)).collect()
        };
        let Some(run) = run else {
            return self.append(groups, col, keep);
        };
        // Link the rows one by one, so each snapshot sees the state after
        // its row: the batch is kept first, its rows join their groups here.
        let (batch, keep) = self.keep(groups, col, keep)?;
        let mut kept = (0_u32..).zip(&keep).peekable();
        for (i, &g) in (0_u32..).zip(groups) {
            if let Some((row, _)) = kept.next_if(|&(_, &at)| at == i) {
                self.rows.link(g, batch, row)?;
            }
            let i = i as usize;
            if let (Some(&to), Some(&from)) = (run.snapshots.get(i), run.parts.get(i))
                && to != Running::NONE
            {
                self.rows.snapshot(from, to)?;
            }
        }
        Ok(())
    }

    /// Merges one state column (lists of collected values) into `groups`.
    pub(crate) fn merge(&mut self, groups: &[u32], state: &ArrayRef) -> Result<()> {
        let Some(list) = state.as_any().downcast_ref::<ListArray>() else {
            return Err(internal(format!(
                "a collect state of another type than a list: {}",
                state.data_type()
            )));
        };
        if list.len() != groups.len() {
            return Err(internal(
                "a collect state of another length than the group ids".to_owned(),
            ));
        }
        // The elements of the lists, with a group each; the elements a NULL
        // list spans belong to none.
        let offsets = list.value_offsets();
        let first = offsets.first().copied().unwrap_or(0);
        let spanned = offsets.last().copied().unwrap_or(0).saturating_sub(first);
        let (first, spanned) = (
            usize::try_from(first).unwrap_or(0),
            usize::try_from(spanned).unwrap_or(0),
        );
        let mut of = Vec::with_capacity(spanned);
        let mut keep = Vec::with_capacity(spanned);
        for (i, (&g, w)) in groups.iter().zip(offsets.windows(2)).enumerate() {
            let len = w.first().zip(w.last()).map_or(0, |(s, e)| {
                usize::try_from(e.saturating_sub(*s)).unwrap_or(0)
            });
            let at = u32::try_from(of.len())
                .map_err(|_| internal("a collect state past 2^32 values".to_owned()))?;
            of.resize(of.len() + len, g);
            if list.is_valid(i) {
                keep.extend((at..).take(len));
            }
        }
        self.append(&of, &list.values().slice(first, spanned), keep)
    }

    /// Appends the rows `keep` (ascending) of `col` to their `groups`.
    fn append(&mut self, groups: &[u32], col: &ArrayRef, keep: Vec<u32>) -> Result<()> {
        let (batch, keep) = self.keep(groups, col, keep)?;
        if keep.len() == groups.len() {
            return self.rows.link_all(batch, groups.iter().copied());
        }
        let of = |&at: &u32| {
            let g = groups.get(at as usize).copied();
            g.ok_or_else(|| internal(format!("collect row {at} out of range")))
        };
        let of = keep.iter().map(of).collect::<Result<Vec<_>>>()?;
        self.rows.link_all(batch, of.into_iter())
    }

    /// Keeps the rows `keep` (ascending) of `col` as a batch, for the set
    /// without those whose group holds the value: the batch's number and the
    /// rows it has. The caller links them.
    fn keep(
        &mut self,
        groups: &[u32],
        col: &ArrayRef,
        mut keep: Vec<u32>,
    ) -> Result<(u32, Vec<u32>)> {
        if keep.is_empty() {
            return Ok((0, keep));
        }
        let mut values = normalize(narrowed(Arc::clone(col), &keep)?, &self.elem)?;
        if let Some((encoder, seen)) = &mut self.set {
            let of = keep.iter().map(|&i| groups.get(i as usize).copied());
            let of: ArrayRef = Arc::new(UInt32Array::from_iter(of));
            let pairs = encoder.encode(&[of, Arc::clone(&values)])?;
            let before = seen.len();
            let mut ids = Vec::with_capacity(keep.len());
            // At once, as the projection assumes.
            seen.reserve(pairs.num_rows(), pairs.iter().map(|r| r.data().len()).sum());
            let new = seen.find_or_insert(&pairs, &self.seed, &mut ids)?;
            if new == 0 {
                return Ok((0, Vec::new()));
            }
            // New ids are assigned in row order from the previous length: a
            // row is new exactly when its id is the next one.
            let mut next = before;
            let fresh: Vec<u32> = (0_u32..)
                .zip(&ids)
                .filter(|&(_, &id)| {
                    let is_new = id as usize == next;
                    next += usize::from(is_new);
                    is_new
                })
                .map(|(row, _)| row)
                .collect();
            values = narrowed(values, &fresh)?;
            keep = fresh
                .iter()
                .filter_map(|&row| keep.get(row as usize).copied())
                .collect();
        }
        Ok((self.rows.push(values)?, keep))
    }

    /// The collected values of groups `ids` one group after the other, with
    /// the list offsets that cut them into groups.
    pub(crate) fn gathered(&self, ids: &[u32]) -> Result<(Vec<i32>, ArrayRef)> {
        self.rows.gather(ids, &self.elem)
    }

    /// Calls `f` with every run of group `g` in fold order: the values of
    /// its batch and its rows there. Stops at the first error.
    pub(crate) fn each_run(
        &self,
        g: u32,
        mut f: impl FnMut(&ArrayRef, Range<usize>) -> Result<()>,
    ) -> Result<()> {
        let mut done = Ok(());
        self.rows.each_run(g, |batch, row, len| {
            if done.is_ok() {
                let rows = row as usize..row as usize + len as usize;
                done = self.rows.values(batch).and_then(|values| f(values, rows));
            }
        })?;
        done
    }

    /// The state column of groups `ids`: one list of the collected values
    /// per group (never NULL). The final values are the same lists.
    pub(crate) fn state(&self, ids: &[u32], result: &DataType) -> Result<ArrayRef> {
        let DataType::List(field) = result else {
            return Err(internal(format!(
                "a collect result of another type than an array: {result}"
            )));
        };
        let (offsets, child) = self.rows.gather(ids, field.data_type())?;
        ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            child,
            None,
        )
        .map_err(|e| internal(e.to_string()))
        .map(|a| Arc::new(a) as ArrayRef)
    }
}

/// The per-group state of one vector aggregate: running sums and the
/// count of non-NULL vectors (`None` until one arrives).
#[derive(Debug)]
pub(crate) struct VectorAcc {
    /// Running sums per group (`None`: no non-NULL vector yet).
    sums: Vec<Option<Vec<f64>>>,
    /// Non-NULL vectors per group (empty ones included).
    count: Vec<i64>,
    /// `vector_avg` (divide by the count) rather than `vector_sum`.
    avg: bool,
}

impl VectorAcc {
    /// An accumulator for `vector_avg` when `avg`, else `vector_sum`.
    pub(crate) fn new(avg: bool) -> Self {
        Self {
            sums: Vec::new(),
            count: Vec::new(),
            avg,
        }
    }

    /// The SQL name (for `VECTOR_DIMENSION_MISMATCH`).
    fn name(&self) -> &'static str {
        if self.avg { "vector_avg" } else { "vector_sum" }
    }

    /// Every per-group vector as (length, capacity, element size).
    pub(crate) fn vecs(&self) -> Vec<(usize, usize, usize)> {
        fn v<T>(x: &Vec<T>) -> (usize, usize, usize) {
            (x.len(), x.capacity(), size_of::<T>())
        }
        vec![v(&self.sums), v(&self.count)]
    }

    /// Bytes held (the sums live on the heap, past their `Vec` shells).
    pub(crate) fn size(&self) -> usize {
        let vecs: usize = self.vecs().iter().map(|(_, c, e)| c * e).sum();
        let sums: usize = self
            .sums
            .iter()
            .flatten()
            .map(|s| s.capacity() * size_of::<f64>())
            .sum();
        vecs + sums
    }

    /// [`size`](Self::size) after [`resize`](Self::resize) to `new` more
    /// groups and an update with `arg` (twice its kept bytes in `f64`
    /// sums, plus the transient buffers).
    pub(crate) fn projected(&self, new: usize, arg: Option<&ArrayRef>) -> usize {
        let vecs: usize = self
            .vecs()
            .iter()
            .map(|&(len, cap, e)| {
                let need = len.saturating_add(new);
                let c = if need <= cap {
                    cap
                } else {
                    need.max(cap * 2).max(if e == 1 { 8 } else { 4 })
                };
                c * e
            })
            .sum();
        let sums: usize = self
            .sums
            .iter()
            .flatten()
            .map(|s| s.capacity() * size_of::<f64>())
            .sum();
        let keep = arg.map(kept_bytes).unwrap_or(0).saturating_mul(2);
        vecs + sums + keep
    }

    /// Adds groups up to `n` with empty states.
    pub(crate) fn resize(&mut self, n: usize) {
        self.sums.resize_with(n, || None);
        self.count.resize(n, 0);
    }

    /// Reserves room for `new` more groups.
    pub(crate) fn reserve(&mut self, new: usize) {
        self.sums.reserve(new);
        self.count.reserve(new);
    }

    /// Folds the non-NULL vectors of `col` into `groups`, in order.
    pub(crate) fn update(
        &mut self,
        groups: &[u32],
        col: &ArrayRef,
        valid: &dyn Fn(usize) -> bool,
        run: Option<&Running<'_>>,
    ) -> Result<()> {
        if col.len() != groups.len() {
            return Err(internal(
                "a vector column of another length than the group ids".to_owned(),
            ));
        }
        if matches!(col.data_type(), DataType::Null) {
            if run.is_some() {
                // An untyped NULL column holds no values; snapshots still
                // copy the (empty) states.
                for (i, &g) in groups.iter().enumerate() {
                    let _ = g;
                    self.snapshot(run, i);
                }
            }
            return Ok(());
        }
        let Some(list) = col.as_any().downcast_ref::<ListArray>() else {
            return Err(internal(format!(
                "a vector of another type than a list: {}",
                col.data_type()
            )));
        };
        let Some(values) = list.values().as_primitive_opt::<Float32Type>() else {
            return Err(internal(format!(
                "a vector of another element type than float: {}",
                list.values().data_type()
            )));
        };
        let offsets = list.value_offsets();
        for (i, &g) in groups.iter().enumerate() {
            if valid(i) {
                let len = usize::try_from(list.value_length(i).max(0)).unwrap_or(0);
                let start = usize::try_from(offsets[i].max(0)).unwrap_or(0);
                // The child's null buffer is absolute (the child is never
                // sliced); `start` is absolute too.
                self.add(g as usize, start, len, values.values(), values.nulls())?;
            }
            self.snapshot(run, i);
        }
        Ok(())
    }

    /// Merges one state (sums with counts) into `groups`.
    pub(crate) fn merge(&mut self, groups: &[u32], states: &[&ArrayRef]) -> Result<()> {
        let [sums_col, count_col] = states else {
            return Err(internal(
                "a vector state of other columns than (sums, count)".to_owned(),
            ));
        };
        let Some(list) = sums_col.as_any().downcast_ref::<ListArray>() else {
            return Err(internal(format!(
                "a vector sums state of another type than a list: {}",
                sums_col.data_type()
            )));
        };
        let Some(values) = list.values().as_primitive_opt::<Float64Type>() else {
            return Err(internal(format!(
                "a vector sums state of another element type than double: {}",
                list.values().data_type()
            )));
        };
        if list.len() != groups.len() {
            return Err(internal(
                "a vector state of another length than the group ids".to_owned(),
            ));
        }
        let counts = counts_of(count_col)?;
        if counts.len() != groups.len() {
            return Err(internal(
                "a vector count state of another length than the group ids".to_owned(),
            ));
        }
        let nulls = sums_col.logical_nulls();
        let offsets = list.value_offsets();
        for (i, &g) in groups.iter().enumerate() {
            if nulls.as_ref().is_some_and(|n| !n.is_valid(i)) {
                continue;
            }
            let len = usize::try_from(list.value_length(i).max(0)).unwrap_or(0);
            let start = usize::try_from(offsets[i].max(0)).unwrap_or(0);
            self.add_state(
                g as usize,
                &values.values()[start..start.saturating_add(len).min(values.len())],
                counts[i],
            )?;
        }
        Ok(())
    }

    /// Adds one raw vector's values. A vector with a NULL element is left out whole (not summed,
    /// not counted, no dimension check), as Spark's `VectorAggregate.update` returns early on it.
    /// `values` is the absolute child array, `start` the vector's first
    /// element (both absolute, as the null buffer is). A dimension-zero
    /// state (only empty vectors so far) adopts the first non-empty
    /// dimension; empty vectors are otherwise neutral but counted.
    fn add(
        &mut self,
        g: usize,
        start: usize,
        len: usize,
        values: &[f32],
        nulls: Option<&arrow_buffer::NullBuffer>,
    ) -> Result<()> {
        let name = self.name();
        let end = start.saturating_add(len).min(values.len());
        if nulls.is_some_and(|n| (start..end).any(|k| n.is_null(k))) {
            return Ok(());
        }
        match &mut self.sums[g] {
            None => self.sums[g] = Some(vec![0.0; len]),
            // Neutral: only empty vectors so far.
            Some(s) if s.is_empty() && len != 0 => self.sums[g] = Some(vec![0.0; len]),
            Some(s) if !s.is_empty() && len != 0 && s.len() != len => {
                let held = s.len();
                return Err(dimension_mismatch(name, held, len));
            }
            _ => {}
        }
        let s = self.sums[g]
            .as_mut()
            .ok_or_else(|| internal("a vector group without sums".to_owned()))?;
        for (s, &v) in s.iter_mut().zip(&values[start..end]) {
            *s += f64::from(v);
        }
        self.count[g] = self.count[g].wrapping_add(1);
        Ok(())
    }

    /// Adds one state (sums with its count). A dimension-zero state is
    /// neutral, as for [`add`](Self::add).
    fn add_state(&mut self, g: usize, values: &[f64], count: i64) -> Result<()> {
        let len = values.len();
        let name = self.name();
        match &mut self.sums[g] {
            None => self.sums[g] = Some(vec![0.0; len]),
            Some(s) if s.is_empty() && len != 0 => self.sums[g] = Some(vec![0.0; len]),
            Some(s) if !s.is_empty() && len != 0 && s.len() != len => {
                return Err(dimension_mismatch(name, s.len(), len));
            }
            _ => {}
        }
        let s = self.sums[g]
            .as_mut()
            .ok_or_else(|| internal("a vector group without sums".to_owned()))?;
        for (s, &v) in s.iter_mut().zip(values) {
            *s += v;
        }
        self.count[g] = self.count[g].wrapping_add(count);
        Ok(())
    }

    /// Copies group `from`'s state to snapshot group `to` after row `i`
    /// (a running frame's snapshot; `None` when not running).
    fn snapshot(&mut self, run: Option<&Running<'_>>, i: usize) {
        if let Some(r) = run {
            let to = r.snapshots[i];
            if to != Running::NONE {
                let (to, from) = (to as usize, r.parts[i] as usize);
                self.sums[to] = self.sums[from].clone();
                self.count[to] = self.count[from];
            }
        }
    }

    /// The sums state column of groups `ids` (NULL: no non-NULL vector).
    /// The element field is `element` of `double`, non-nullable, as
    /// [`super::vector_sums_type`] lays the state out.
    pub(crate) fn state_sums(&self, ids: &[u32]) -> Result<ArrayRef> {
        let field = Arc::new(Field::new("element", DataType::Float64, false));
        let mut offsets = Vec::with_capacity(ids.len() + 1);
        offsets.push(0_i32);
        let dimensions = |&g: &u32| self.sums[g as usize].as_ref().map_or(0, Vec::len);
        let mut values = Vec::with_capacity(ids.iter().map(dimensions).sum());
        let mut validity = Vec::with_capacity(ids.len());
        let mut total = 0_i32;
        for i in ids {
            match &self.sums[*i as usize] {
                None => validity.push(false),
                Some(s) => {
                    validity.push(true);
                    values.extend_from_slice(s);
                    total =
                        total
                            .checked_add(i32::try_from(s.len()).map_err(|_| {
                                internal("a vector past 2^31 dimensions".to_owned())
                            })?)
                            .ok_or_else(|| internal("a vector past 2^31 dimensions".to_owned()))?;
                }
            }
            offsets.push(total);
        }
        let nulls = arrow_buffer::NullBuffer::from(validity);
        ListArray::try_new(
            field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(Float64Array::from(values)),
            Some(nulls),
        )
        .map_err(|e| internal(e.to_string()))
        .map(|a| Arc::new(a) as ArrayRef)
    }

    /// The count state column of groups `ids`.
    pub(crate) fn state_count(&self, ids: &[u32]) -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(
            ids.iter().map(|i| self.count[*i as usize]),
        ))
    }

    /// The final values of groups `ids`: element-wise sums, or means.
    pub(crate) fn evaluate(&self, ids: &[u32], result: &DataType) -> Result<ArrayRef> {
        let DataType::List(field) = result else {
            return Err(internal(format!(
                "a vector result of another type than an array: {result}"
            )));
        };
        let mut offsets = Vec::with_capacity(ids.len() + 1);
        offsets.push(0_i32);
        let mut values = Vec::new();
        let mut validity = Vec::with_capacity(ids.len());
        let mut total = 0_i32;
        for i in ids {
            match &self.sums[*i as usize] {
                None => validity.push(false),
                Some(s) => {
                    validity.push(true);
                    if self.avg {
                        #[expect(
                            clippy::cast_precision_loss,
                            reason = "Spark divides by the count as double"
                        )]
                        let n = self.count[*i as usize] as f64;
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "Spark's vectors are float, the sums double"
                        )]
                        values.extend(s.iter().map(|&v| (v / n) as f32));
                    } else {
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "the state holds the running sums as doubles"
                        )]
                        values.extend(s.iter().map(|&v| v as f32));
                    }
                    total =
                        total
                            .checked_add(i32::try_from(s.len()).map_err(|_| {
                                internal("a vector past 2^31 dimensions".to_owned())
                            })?)
                            .ok_or_else(|| internal("a vector past 2^31 dimensions".to_owned()))?;
                }
            }
            offsets.push(total);
        }
        let nulls = arrow_buffer::NullBuffer::from(validity);
        ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(Float32Array::from(values)),
            Some(nulls),
        )
        .map_err(|e| internal(e.to_string()))
        .map(|a| Arc::new(a) as ArrayRef)
    }
}

/// A `VECTOR_DIMENSION_MISMATCH` of `name` (`left` held, `right` incoming).
fn dimension_mismatch(
    name: &str,
    left: usize,
    right: usize,
) -> krishiv_common::error::KrishivError {
    VectorDimensionMismatch {
        function_name: format!("`{name}`"),
        left_dim: left.to_string(),
        right_dim: right.to_string(),
    }
    .into()
}

/// A `bigint` state column (the vector counts).
fn counts_of(a: &ArrayRef) -> Result<&[i64]> {
    a.as_primitive_opt::<Int64Type>()
        .map(|c| c.values().as_ref())
        .ok_or_else(|| internal(format!("count state of type {}", a.data_type())))
}

#[cfg(test)]
mod tests {
    use arrow_array::{BinaryArray, LargeBinaryArray, StringArray};
    use arrow_buffer::NullBuffer;

    use super::*;

    #[test]
    fn kept_bytes_counts_every_variable_width_carrier() {
        let binary: ArrayRef = Arc::new(BinaryArray::from_iter_values([b"ab".as_ref(), b"c"]));
        let large: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values([b"ab".as_ref(), b"c"]));
        let utf8: ArrayRef = Arc::new(StringArray::from(vec!["ab", "c"]));
        // `Binary` used to panic (read as `Utf8`); each counts the data.
        for (name, a) in [("binary", &binary), ("large", &large), ("utf8", &utf8)] {
            assert!(kept_bytes(a) >= 3, "{name}");
        }
    }

    /// A vector with a NULL element is left out whole (Spark 4.2.0 and 4.3.0 `VectorAggregate.update`
    /// return early): not summed, not counted. An empty vector is neutral even when the child
    /// array has NULLs: it reads none of the next vectors' slots (and none past the array).
    #[test]
    fn a_vector_with_a_null_element_is_left_out_whole() {
        // Child array: [1, NULL, | (empty) | 4, 5 | 7, 8].
        let values = [1.0_f32, 0.0, 4.0, 5.0, 7.0, 8.0];
        let nulls = NullBuffer::from(vec![true, false, true, true, true, true]);
        let mut v = VectorAcc::new(true);
        v.resize(1);
        v.add(0, 0, 2, &values, Some(&nulls)).unwrap();
        assert_eq!((v.sums[0].clone(), v.count[0]), (None, 0));
        v.add(0, 2, 0, &values, Some(&nulls)).unwrap();
        v.add(0, 2, 2, &values, Some(&nulls)).unwrap();
        v.add(0, 4, 2, &values, Some(&nulls)).unwrap();
        assert_eq!(v.sums[0], Some(vec![11.0, 13.0]));
        assert_eq!(v.count[0], 3);
        // A NULL-element vector of another dimension is skipped before the dimension check.
        let nulls = NullBuffer::from(vec![true, true, false]);
        v.add(0, 0, 3, &values[..3], Some(&nulls)).unwrap();
        assert_eq!(v.count[0], 3);
    }

    /// Every carrier of variable-width and nested values counts the bytes
    /// it keeps, never less than its values.
    #[test]
    fn kept_bytes_covers_views_fixed_binary_and_lists() {
        use arrow_array::{FixedSizeBinaryArray, LargeStringArray};
        let views: ArrayRef = Arc::new(StringViewArray::from(vec![
            "a",
            "a value longer than twelve bytes",
        ]));
        assert!(kept_bytes(&views) >= 32 + 33);
        let bviews: ArrayRef = Arc::new(BinaryViewArray::from(vec![b"ab".as_ref(), b"c"]));
        assert!(kept_bytes(&bviews) >= 32 + 3);
        let fixed: ArrayRef =
            Arc::new(FixedSizeBinaryArray::try_from_iter([[1_u8, 2], [3, 4]].into_iter()).unwrap());
        assert!(kept_bytes(&fixed) >= 4);
        let large: ArrayRef = Arc::new(LargeStringArray::from(vec!["ab", "c"]));
        assert!(kept_bytes(&large) >= 3);
        let child: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("e", DataType::Int64, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 4])),
            child,
            None,
        ));
        assert!(kept_bytes(&list) >= 32);
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(kept_bytes(&ints) >= 16);
    }

    /// One column of each nested or variable-width carrier, 1,000 rows.
    fn nested_columns() -> Vec<(&'static str, ArrayRef)> {
        use arrow_array::{FixedSizeListArray, LargeListArray, MapArray, StructArray};
        let n = 1000_i32;
        let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(0..i64::from(n)));
        let text = |i: i32| format!("a value of more than twelve bytes {i}");
        let views: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..n).map(text)));
        let utf8: ArrayRef = Arc::new(StringArray::from_iter_values((0..n).map(text)));
        let field = |name: &str, a: &ArrayRef| Field::new(name, a.data_type().clone(), true);
        let pair = StructArray::from(vec![
            (Arc::new(field("i", &ints)), Arc::clone(&ints)),
            (Arc::new(field("v", &views)), Arc::clone(&views)),
        ]);
        let nested: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::new(field("u", &utf8)), Arc::clone(&utf8)),
            (
                Arc::new(Field::new("p", pair.data_type().clone(), true)),
                Arc::new(pair) as ArrayRef,
            ),
        ]));
        let item = Arc::new(Field::new("e", nested.data_type().clone(), true));
        let list = ListArray::new(
            Arc::clone(&item),
            OffsetBuffer::from_lengths((0..n).map(|_| 1)),
            Arc::clone(&nested),
            None,
        );
        let large = LargeListArray::new(
            Arc::clone(&item),
            OffsetBuffer::from_lengths((0..n).map(|_| 1)),
            Arc::clone(&nested),
            None,
        );
        let fixed = FixedSizeListArray::new(item, 1, Arc::clone(&nested), None);
        let entries = StructArray::from(vec![
            (Arc::new(Field::new("key", DataType::Int64, false)), ints),
            (Arc::new(field("value", &views)), views),
        ]);
        let map = MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths((0..n).map(|_| 1)),
            entries,
            None,
            false,
        );
        vec![
            ("utf8", utf8),
            ("struct", nested),
            ("list", Arc::new(list)),
            ("large list", Arc::new(large)),
            ("fixed-size list", Arc::new(fixed)),
            ("map", Arc::new(map)),
        ]
    }

    /// The slices the groups of a batch keep are charged about what the
    /// batch is, not the batch's buffers once each: a `collect_list` of a
    /// struct over many keys asked for gigabytes for a batch of kilobytes.
    #[test]
    fn slices_of_a_nested_column_are_charged_their_own_rows() {
        for (name, a) in nested_columns() {
            let whole = kept_bytes(&a);
            let slices: usize = (0..a.len()).map(|i| kept_bytes(&a.slice(i, 1))).sum();
            assert!(slices >= whole / 2, "{name}: {slices} of {whole}");
            assert!(slices <= whole * 2, "{name}: {slices} of {whole}");
        }
    }

    /// A copy of a slice holds no more than the slice was charged.
    #[test]
    fn a_copied_slice_is_within_its_charge() {
        for (name, a) in nested_columns() {
            let slice = a.slice(100, 300);
            let copy = super::super::chunks::concat_chunks(
                &[slice.slice(0, 150), slice.slice(150, 150)],
                slice.data_type(),
            )
            .unwrap();
            let bytes = copy.to_data().get_slice_memory_size().unwrap();
            assert!(bytes >= 300 * 8, "{name}: {bytes}");
            assert!(kept_bytes(&slice) >= bytes, "{name}: {bytes}");
            let text = 300 * "a value of more than twelve bytes 100".len();
            assert!(kept_bytes(&slice) >= text, "{name}");
        }
    }

    /// A 256-bit decimal is 32 bytes.
    #[test]
    fn kept_bytes_of_a_wide_decimal() {
        let a: ArrayRef = Arc::new(arrow_array::Decimal256Array::from(vec![None, None]));
        assert!(kept_bytes(&a) >= 64);
    }

    /// Raw string and binary chunks convert to the view element type; any
    /// other pairing is refused rather than concatenated wrongly.
    #[test]
    fn normalize_converts_carriers_and_refuses_others() {
        use arrow_array::LargeStringArray;
        let utf8: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        let large: ArrayRef = Arc::new(LargeStringArray::from(vec!["a"]));
        let binary: ArrayRef = Arc::new(BinaryArray::from_iter_values([b"a".as_ref()]));
        let lbinary: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values([b"a".as_ref()]));
        for c in [&utf8, &large] {
            let out = normalize(Arc::clone(c), &DataType::Utf8View).unwrap();
            assert_eq!(out.data_type(), &DataType::Utf8View);
        }
        for c in [&binary, &lbinary] {
            let out = normalize(Arc::clone(c), &DataType::BinaryView).unwrap();
            assert_eq!(out.data_type(), &DataType::BinaryView);
        }
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        assert!(normalize(ints, &DataType::Utf8View).is_err());
    }

    fn list_of(values: Vec<i64>, offsets: Vec<i32>, nulls: Option<NullBuffer>) -> ArrayRef {
        Arc::new(ListArray::new(
            Arc::new(Field::new("e", DataType::Int64, true)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(Int64Array::from(values)),
            nulls,
        ))
    }

    /// Merging partial states appends the lists of the non-NULL rows to
    /// their groups, and refuses a state of another type or length.
    #[test]
    fn merge_appends_lists_and_refuses_misshapen_states() {
        let mut acc = CollectAcc::new(DataType::Int64, false).unwrap();
        acc.resize(2);
        // Rows: [1, 2], NULL, [], [3].
        let state = list_of(
            vec![1, 2, 3],
            vec![0, 2, 2, 2, 3],
            Some(NullBuffer::from(vec![true, false, true, true])),
        );
        acc.merge(&[0, 0, 1, 1], &state).unwrap();
        let out = acc
            .state(
                &[0, 1],
                &DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            )
            .unwrap();
        let out = out.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(out.value_length(0), 2);
        assert_eq!(out.value_length(1), 1);
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(acc.merge(&[0, 0], &ints).is_err());
        assert!(acc.merge(&[0], &state).is_err());
        assert!(acc.state(&[0], &DataType::Int64).is_err());
    }

    /// A column of another length than the group ids is refused; an untyped
    /// NULL column adds nothing.
    #[test]
    fn update_refuses_a_column_of_another_length() {
        let mut acc = CollectAcc::new(DataType::Int64, false).unwrap();
        acc.resize(1);
        let col: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(acc.update(&[0], &col, &|_| true, None).is_err());
        let nulls: ArrayRef = arrow_array::new_null_array(&DataType::Null, 2);
        acc.update(&[0, 0], &nulls, &|_| true, None).unwrap();
        let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        let state = acc.state(&[0], &list).unwrap();
        assert_eq!(state.as_list::<i32>().value_length(0), 0);
    }

    /// A state's child shares each input batch's data buffers once, however
    /// many groups and merge rounds it passes through (Arrow's `concat`
    /// appended a batch's list once per group chunk, so each round
    /// multiplied the list; a spilling `collect_list` reached 12 GB).
    #[test]
    fn view_states_keep_their_buffer_lists_through_merge_rounds() {
        let (groups, batches) = (400_u32, 10_u32);
        let list = DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true)));
        let mut acc = CollectAcc::new(DataType::Utf8View, false).unwrap();
        acc.resize(groups as usize);
        for b in 0..batches {
            let col: ArrayRef = Arc::new(StringViewArray::from_iter_values(
                (0..groups).map(|g| format!("batch-{b:02}-group-{g:04}-long-value")),
            ));
            let ids: Vec<u32> = (0..groups).collect();
            acc.update(&ids, &col, &|_| true, None).unwrap();
        }
        let ids: Vec<u32> = (0..groups).collect();
        let mut state = acc.state(&ids, &list).unwrap();
        let want = state
            .as_list::<i32>()
            .iter()
            .map(|l| {
                l.map(|v| {
                    v.as_string_view()
                        .iter()
                        .map(|s| s.map(str::to_owned))
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        for _ in 0..3 {
            let child = state
                .as_list::<i32>()
                .values()
                .as_string_view()
                .data_buffers()
                .len();
            assert!(child <= batches as usize, "{child} buffers");
            let mut next = CollectAcc::new(DataType::Utf8View, false).unwrap();
            next.resize(groups as usize);
            next.merge(&ids, &state).unwrap();
            state = next.state(&ids, &list).unwrap();
        }
        let child = state
            .as_list::<i32>()
            .values()
            .as_string_view()
            .data_buffers()
            .len();
        assert!(
            child <= batches as usize,
            "{child} buffers after the last round"
        );
        let got = state
            .as_list::<i32>()
            .iter()
            .map(|l| {
                l.map(|v| {
                    v.as_string_view()
                        .iter()
                        .map(|s| s.map(str::to_owned))
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(got, want);
    }
}
