// SPDX-License-Identifier: Apache-2.0
//! What building the partial states of some groups takes, told before they are built.

use super::*;

/// The first block that a builder of a view column allocates for its values; each next one is twice as large, up to
/// [`VIEW_BLOCK_MAX`].
pub(crate) const VIEW_BLOCK: usize = 16 << 10;
/// The largest block of a view column, but for a longer value.
const VIEW_BLOCK_MAX: usize = 2 << 20;

/// The bytes that a column of `rows` values, `bytes` in all, allocates for them, beside the first [`VIEW_BLOCK`] of a
/// view column. One value is allocated as it is. A buffer that grows by doubling has twice the bytes. The blocks of a
/// view column but the last have that too, as a block ends at a value that does not fit; the last is at most twice the
/// one before it.
pub(crate) fn column_bound(bytes: usize, rows: usize) -> usize {
    if rows <= 1 {
        return bytes;
    }
    let last = bytes.saturating_mul(4).min(bytes.max(VIEW_BLOCK_MAX));
    bytes.saturating_mul(2).saturating_add(last)
}

/// The bytes that one row of type `ty` takes where it is NULL: its columns have a place for it all the same, and a
/// vector one for each of its elements.
fn null_row(ty: &DataType) -> usize {
    null_bits(ty).div_ceil(8)
}

/// [`null_row`] in bits, as the values and the validity of booleans are.
fn null_bits(ty: &DataType) -> usize {
    /// A view, or the offset of a list or a text.
    const PLACE: usize = 16;
    let bytes = match ty {
        DataType::Boolean => return 2,
        DataType::Struct(fields) => (fields.iter())
            .map(|f| null_bits(f.data_type()))
            .fold(0, usize::saturating_add)
            .div_ceil(8),
        DataType::FixedSizeList(f, n) => (null_bits(f.data_type()))
            .saturating_mul(usize::try_from(*n).unwrap_or(0))
            .div_ceil(8),
        DataType::FixedSizeBinary(n) => usize::try_from(*n).unwrap_or(0),
        _ => ty.primitive_width().unwrap_or(PLACE),
    };
    bytes.saturating_add(1).saturating_mul(8)
}

impl Accumulator {
    /// An upper bound of group `g`'s partial-state bytes where a state can be large (the Theta and count-min sketches, whose
    /// `binary` column must stay under 2 GiB); 0 for the other accumulators. See [`state_prefix`].
    pub(crate) fn state_bound(&self, g: u32) -> usize {
        match &self.kind {
            Kind::ThetaSketch(h) => h.state_bound(g),
            Kind::CountMin(c) => c.state_bound(),
            Kind::KllSketch(h) => h.state_bound(g),
            Kind::ApproxTopK(h) => h.state_bound(g),
            Kind::TupleSketch(h) => h.state_bound(g),
            _ => 0,
        }
    }

    /// The bytes that building group `g`'s partial state takes at its peak: a count-min sketch is written once, into
    /// the buffer its column keeps; the other large states are serialized first and then copied into the column.
    pub(crate) fn build_bound(&self, g: u32) -> usize {
        let copies = if matches!(self.kind, Kind::CountMin(_)) {
            1
        } else {
            2
        };
        self.state_bound(g).saturating_mul(copies)
    }

    /// The bytes that building the partial states of groups `ids` takes at its peak. An upper bound for the
    /// engine's own accumulators; an aggregate UDF tells only the bytes of its whole state, which one group may hold.
    pub(crate) fn states_bound(&self, ids: &[u32]) -> usize {
        /// A view, an offset and a validity byte per row, beside the value.
        const ROW: usize = 32;
        let sum = |of: &dyn Fn(u32) -> usize| {
            (ids.iter().map(|&g| of(g))).fold(0_usize, usize::saturating_add)
        };
        let fixed = (ids.len().saturating_mul(self.group_bytes() + ROW))
            .saturating_add(self.null_rows(ids.len()));
        let varying = match (self.copies_whole(), &self.kind) {
            (0, Kind::MinMax { values, .. } | Kind::Pick { values, .. }) => {
                column_bound(sum(&|g| values.heap_of(g)), ids.len())
            }
            (0, Kind::By { values, keys, .. }) => column_bound(
                sum(&|g| values.heap_of(g).saturating_add(keys.heap_of(g))),
                ids.len(),
            ),
            (0, _) => column_bound(sum(&|g| self.group_state_bound(g)), ids.len()),
            (copies, _) => self.size().saturating_mul(copies),
        };
        fixed.saturating_add(varying)
    }

    /// The bytes that building the partial state of group `g` takes at its peak, where the accumulator knows them by
    /// group and they can be large; else 0.
    fn group_state_bound(&self, g: u32) -> usize {
        match &self.kind {
            Kind::Exact(e) => e.state_bound(g),
            Kind::Approx(a) => a.state_bound(g),
            // A group without a value writes its registers too, and they are copied into their column.
            Kind::Hll(h) => h.registers().saturating_mul(2),
            Kind::Bitmap(_) => 2 * crate::aggregate::bitmap::NUM_BYTES,
            _ => self.build_bound(g),
        }
    }

    /// The bytes of the nested values of `rows` groups without one, and of the NULL row they are written from: the
    /// accumulator holds nothing for them. 0 for the accumulators without nested values.
    fn null_rows(&self, rows: usize) -> usize {
        let (value, key) = match &self.kind {
            Kind::MinMaxStruct { .. } | Kind::PickNested { .. } => (true, false),
            Kind::ByNested { keys, .. } => (true, matches!(keys, Values::Nested(_))),
            Kind::By { values, keys, .. } => (
                matches!(values, Values::Nested(_)),
                matches!(keys, Values::Nested(_)),
            ),
            Kind::MinMax { values, .. } | Kind::Pick { values, .. } => {
                (matches!(values, Values::Nested(_)), false)
            }
            _ => (false, false),
        };
        let value = if value { null_row(&self.result) } else { 0 };
        let key = match self.expr.by_types() {
            Some((_, ty)) if key => null_row(ty),
            _ => 0,
        };
        (value.saturating_add(key)).saturating_mul(rows.saturating_add(1))
    }

    /// The largest partial state of one of the `groups` groups, where the accumulator knows it; else 0.
    pub(crate) fn largest_state(&self, groups: usize) -> usize {
        match &self.kind {
            // The same for every group, and for the first one to come.
            Kind::CountMin(_) | Kind::Hll(_) | Kind::Bitmap(_) => self.group_state_bound(0),
            Kind::Exact(_)
            | Kind::Approx(_)
            | Kind::ThetaSketch(_)
            | Kind::KllSketch(_)
            | Kind::ApproxTopK(_)
            | Kind::TupleSketch(_) => (0..u32::try_from(groups).unwrap_or(u32::MAX))
                .map(|g| self.group_state_bound(g))
                .max()
                .unwrap_or(0),
            _ => self.null_rows(1),
        }
    }

    /// How many times [`size`](Self::size) the partial states of a few groups may take, where what one group holds is
    /// not known: it may be all of it. 0 for the other accumulators.
    pub(crate) fn copies_whole(&self) -> usize {
        match &self.kind {
            Kind::MinMaxStruct { .. }
            | Kind::PickNested { .. }
            | Kind::ByNested { .. }
            | Kind::Vector(_) => 1,
            // Rows of `Mode`, `ListAgg` and `Collect` that are scattered over many batches are collected first and then
            // put in order; a column of `Collect` also shares the buffers of the input's text while they have at most
            // twice the bytes of its values. The sketches are serialized first and then copied into the column. The
            // code of a UDF is not known: it may do the same.
            Kind::Mode(_)
            | Kind::ListAgg(_)
            | Kind::Collect(_)
            | Kind::Hist(_)
            | Kind::HllSketch(_)
            | Kind::Udf(_) => 2,
            Kind::MinMax { values, .. } | Kind::Pick { values, .. } => {
                usize::from(matches!(values, Values::Nested(_)))
            }
            Kind::By { values, keys, .. } => usize::from(
                matches!(values, Values::Nested(_)) || matches!(keys, Values::Nested(_)),
            ),
            _ => 0,
        }
    }
}
