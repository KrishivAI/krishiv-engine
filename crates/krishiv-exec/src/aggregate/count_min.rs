// SPDX-License-Identifier: Apache-2.0
//! `count_min_sketch(x, eps, confidence, seed)`: Spark's `CountMinSketchAgg` (`CountMinSketchAgg.scala`), over
//! `krishiv_functions::sketch::count_min`.
//!
//! Every group has the same shape, so the counters of all groups are one flat vector (`depth * width` per group,
//! charged as it grows) beside one total per group. NULLs are skipped. The partial state is the serialized sketch,
//! as the result is, so the partial, exchange and final phases need nothing else; a group of no value is the
//! sketch of nothing, never NULL.

use std::sync::Arc;

use arrow_array::builder::BinaryViewBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, BinaryArray};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_schema::DataType;
use krishiv_functions::sketch::count_min::{MAX_COEFFICIENT_BYTES, Shape};

use super::unsupported;
use crate::error::{Result, internal};

/// The bytes of sketches one data block of a result column holds, unless one sketch alone is larger.
const BLOCK_BYTES: usize = 2 << 20;

/// The per-group count-min sketches of one aggregate.
#[derive(Debug)]
pub(crate) struct CountMinAcc {
    shape: Shape,
    /// The values each group has counted.
    totals: Vec<i64>,
    /// `shape.cells()` per group, for the groups up to the last one touched; later groups are all zeros and
    /// get their counters on first use, after the memory for them was reserved (a global aggregate's one group
    /// exists before any input, so allocating it up front would bypass the budget).
    counters: Vec<i64>,
    /// How many groups exist.
    groups: usize,
}

impl CountMinAcc {
    /// An accumulator of `depth` rows of `width` counters; `KRISHIV_UNSUPPORTED_FEATURE` when the rows' hash
    /// coefficients alone would pass [`MAX_COEFFICIENT_BYTES`] (checked before they are allocated, so a decoded
    /// plan cannot ask for gigabytes).
    pub(crate) fn new(depth: u32, width: u32, seed: i32) -> Result<Self> {
        let shape = Shape::new(depth, width, seed).ok_or_else(|| {
            unsupported(format!(
                "count_min_sketch of {depth} rows (the limit is {})",
                MAX_COEFFICIENT_BYTES / size_of::<i64>()
            ))
        })?;
        Ok(Self {
            shape,
            totals: Vec::new(),
            counters: Vec::new(),
            groups: 0,
        })
    }

    /// The bytes one row's sketch takes as its own group (the partial aggregate's bypass builds one per input row).
    pub(crate) fn group_bytes(&self) -> usize {
        self.shape
            .cells()
            .saturating_add(1)
            .saturating_mul(size_of::<i64>())
    }

    /// Adds groups up to `n` with empty sketches.
    pub(crate) fn resize(&mut self, n: usize) {
        self.totals.resize(n, 0);
        self.groups = n;
    }

    /// Room for `new` more groups.
    pub(crate) fn reserve(&mut self, new: usize) {
        self.totals.reserve(new);
        let want = self
            .groups
            .saturating_add(new)
            .saturating_mul(self.shape.cells());
        self.counters
            .reserve(want.saturating_sub(self.counters.len()));
    }

    /// The shape's coefficient buffer, one `i64` per row.
    fn coefficient_bytes(&self) -> usize {
        self.shape.depth().saturating_mul(size_of::<i64>())
    }

    /// Bytes to charge: those held, and every group's whole matrix. A group that no value reaches (empty or all-NULL
    /// input) has no counters, but its output is as large as they would be: the matrix charged for it pays for that.
    /// The output of a group that has counters comes on top, where it is built ([`output_bound`](Self::output_bound)):
    /// charged here, every driver's table would pay for an output that only the last one writes.
    pub(crate) fn size(&self) -> usize {
        let matrices = self.groups.saturating_mul(self.shape.cells());
        self.totals
            .capacity()
            .saturating_add(self.counters.capacity().max(matrices))
            .saturating_mul(size_of::<i64>())
            .saturating_add(self.coefficient_bytes())
    }

    /// The bytes that writing group `g`'s output takes beyond [`size`](Self::size): a second copy of its counters, or
    /// nothing for a group without counters.
    pub(crate) fn output_bound(&self, g: u32) -> usize {
        let start = (g as usize).saturating_mul(self.shape.cells());
        if start < self.counters.len() {
            self.state_bound()
        } else {
            0
        }
    }

    /// The size after adding `new` groups, counting the capacity `Vec::reserve` may grow to (twice the current
    /// one, or the length needed).
    pub(crate) fn projected(&self, new: usize) -> usize {
        // `Vec::reserve` keeps a buffer that already fits and otherwise grows to the length needed or twice the
        // capacity.
        let grown = |len: usize, cap: usize| {
            if len <= cap {
                cap
            } else {
                len.max(cap.saturating_mul(2))
            }
        };
        let totals = self.totals.len().saturating_add(new);
        let counters = self
            .groups
            .saturating_add(new)
            .saturating_mul(self.shape.cells());
        let after = grown(totals, self.totals.capacity())
            .saturating_add(grown(counters, self.counters.capacity()))
            .saturating_mul(size_of::<i64>())
            .saturating_add(self.coefficient_bytes());
        self.size().max(after)
    }

    /// An upper bound of the serialized partial state of one group.
    pub(crate) fn state_bound(&self) -> usize {
        self.shape
            .cells()
            .saturating_add(self.shape.depth())
            .saturating_mul(size_of::<i64>())
            .saturating_add(24)
    }

    /// The shape beside group `g`'s total and counters.
    fn group(&mut self, g: usize) -> Result<(&Shape, &mut i64, &mut [i64])> {
        let cells = self.shape.cells();
        if g < self.groups {
            let end = g.saturating_add(1).saturating_mul(cells);
            if self.counters.len() < end {
                self.counters.resize(end, 0);
            }
        }
        let total = self.totals.get_mut(g);
        let counters = self
            .counters
            .get_mut(g.saturating_mul(cells)..g.saturating_add(1).saturating_mul(cells));
        match total.zip(counters) {
            Some((total, counters)) => Ok((&self.shape, total, counters)),
            None => Err(internal(
                "a count-min group past the accumulator's groups".to_owned(),
            )),
        }
    }

    /// Counts the rows of `groups` that are `valid` and not NULL, one `add` each.
    fn each<T>(
        &mut self,
        groups: &[u32],
        arg: &dyn Array,
        valid: impl Fn(usize) -> bool,
        value: impl Fn(usize) -> T,
        add: impl Fn(&Shape, &mut [i64], T),
    ) -> Result<()> {
        let nulls = arg.logical_nulls();
        for (i, &g) in groups.iter().enumerate() {
            if !valid(i) || nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                continue;
            }
            if self.shape.has_empty_rows() {
                return Err(unsupported(
                    "count_min_sketch with an infinite or NaN eps (Spark divides by zero)"
                        .to_owned(),
                ));
            }
            let (shape, total, counters) = self.group(g as usize)?;
            add(shape, counters, value(i));
            *total = total.wrapping_add(1);
        }
        Ok(())
    }

    /// Folds one batch of raw values. `valid` is false for a row the `FILTER` mask drops.
    pub(crate) fn update(
        &mut self,
        groups: &[u32],
        arg: &ArrayRef,
        valid: impl Fn(usize) -> bool,
    ) -> Result<()> {
        if arg.len() != groups.len() {
            return Err(internal(
                "a count-min input column of another length than the group ids".to_owned(),
            ));
        }
        macro_rules! integers {
            ($t:ty) => {{
                let a = arg.as_primitive::<$t>();
                self.each(groups, a, valid, |i| i64::from(a.value(i)), Shape::add_long)
            }};
        }
        macro_rules! bytes {
            ($a:expr) => {{
                let a = $a;
                self.each(
                    groups,
                    a,
                    valid,
                    |i| AsRef::<[u8]>::as_ref(a.value(i)),
                    Shape::add_bytes,
                )
            }};
        }
        match arg.data_type() {
            DataType::Null => Ok(()),
            DataType::Int8 => integers!(Int8Type),
            DataType::Int16 => integers!(Int16Type),
            DataType::Int32 => integers!(Int32Type),
            DataType::Int64 => integers!(Int64Type),
            DataType::Utf8 => bytes!(arg.as_string::<i32>()),
            DataType::LargeUtf8 => bytes!(arg.as_string::<i64>()),
            DataType::Utf8View => bytes!(arg.as_string_view()),
            DataType::Binary => bytes!(arg.as_binary::<i32>()),
            DataType::LargeBinary => bytes!(arg.as_binary::<i64>()),
            DataType::BinaryView => bytes!(arg.as_binary_view()),
            other => Err(internal(format!("count_min_sketch over {other:?}"))),
        }
    }

    /// Merges the partial-state sketches into `groups`. The state of a partition without a value gives its group no
    /// counters.
    pub(crate) fn merge(&mut self, groups: &[u32], states: &BinaryArray) -> Result<()> {
        if states.len() != groups.len() {
            return Err(internal(
                "a count-min state of another length than its groups".to_owned(),
            ));
        }
        for (row, &g) in groups.iter().enumerate() {
            if states.is_null(row) {
                continue;
            }
            let Some(state) = self.shape.read(states.value(row)) else {
                return Err(internal(
                    "a count-min state of another shape than its aggregate".to_owned(),
                ));
            };
            if state.is_empty() && (g as usize) < self.groups {
                continue;
            }
            let (_, total, counters) = self.group(g as usize)?;
            state.add_to(total, counters);
        }
        Ok(())
    }

    /// The serialized sketches of groups `ids`, one after the other, each [`Shape::serialized_bytes`] long. They are
    /// written once, into the buffer the output column keeps: a sketch can be as large as the query's memory.
    fn serialized(&self, ids: &[u32]) -> Result<Vec<u8>> {
        let cells = self.shape.cells();
        let mut out = Vec::with_capacity(ids.len().saturating_mul(self.shape.serialized_bytes()));
        for &i in ids {
            let at = i as usize;
            let Some(&total) = self.totals.get(at) else {
                return Err(internal(
                    "a count-min group past the accumulator's groups".to_owned(),
                ));
            };
            // A group never touched has only zeros.
            let counters = self
                .counters
                .get(at.saturating_mul(cells)..at.saturating_add(1).saturating_mul(cells));
            self.shape.serialize_into(total, counters, &mut out);
        }
        Ok(out)
    }

    /// The partial state of groups `ids`: the sketches as `binary`.
    pub(crate) fn state(&self, ids: &[u32]) -> Result<Vec<ArrayRef>> {
        let len = self.shape.serialized_bytes();
        // A `binary` column's offsets are 32-bit.
        if i32::try_from(ids.len().saturating_mul(len)).is_err() {
            return Err(unsupported(
                "count_min_sketch results of more than 2 GiB in one batch".to_owned(),
            ));
        }
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(len, ids.len()));
        let states = BinaryArray::try_new(offsets, Buffer::from_vec(self.serialized(ids)?), None)
            .map_err(|e| internal(e.to_string()))?;
        Ok(vec![Arc::new(states) as ArrayRef])
    }

    /// The result of groups `ids`: the sketches on the `binary` view carrier.
    pub(crate) fn evaluate(&self, ids: &[u32]) -> Result<ArrayRef> {
        let len = self.shape.serialized_bytes();
        let Some(view) = i32::try_from(len).ok().and_then(|n| u32::try_from(n).ok()) else {
            return Err(unsupported(
                "a count_min_sketch result of more than 2 GiB".to_owned(),
            ));
        };
        let mut out = BinaryViewBuilder::with_capacity(ids.len());
        for ids in ids.chunks((BLOCK_BYTES / len.max(1)).max(1)) {
            let block = out.append_block(Buffer::from_vec(self.serialized(ids)?));
            let mut at = 0_u32;
            for _ in ids {
                out.try_append_view(block, at, view)
                    .map_err(|e| internal(e.to_string()))?;
                at = at.saturating_add(view);
            }
        }
        Ok(Arc::new(out.finish()) as ArrayRef)
    }
}

#[cfg(test)]
mod tests;
