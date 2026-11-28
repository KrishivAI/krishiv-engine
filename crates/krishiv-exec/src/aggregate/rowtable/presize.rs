// SPDX-License-Identifier: Apache-2.0
//! A thread-local table's one presize at its first adapt decision (perf gate
//! L5, C3).
//!
//! A table whose input keeps bringing new keys grows its rows, long-value
//! heap and accumulator states by doubling, one `Vec` reallocation at a time:
//! on ClickBench q33 and q34 about 13 GB and 7.4 GB of copies per run. Once
//! [`FIRST_ADAPT_ROWS`] input rows are in, the table knows the rate at which
//! its input makes rows and the bytes a row's long values take, so it
//! reserves, once, what [`PRESIZE_ROWS`] input rows at that rate need in
//! every partition. The reservation is a cost choice, taken only when the
//! pool grants its bytes ([`Table::reserve_room_if`](super::super::table::Table::reserve_room_if));
//! a refused one leaves the growth as it was.

use super::{ADAPT_ROWS, EARLY_RATE, FIRST_ADAPT_ROWS, RowTable};

/// Input rows a presize plans for, the first decision's included: 16 times
/// the rows the rate was measured over. A driver that sees fewer keeps the
/// rest as unused capacity (reserved, and not resident until written).
pub(crate) const PRESIZE_ROWS: usize = 16 * FIRST_ADAPT_ROWS;

/// Room one partition gets: new rows and new heap bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PartRoom {
    pub(crate) rows: usize,
    pub(crate) heap: usize,
}

impl RowTable {
    /// The room each partition gets from [`reserve_room`](Self::reserve_room), or
    /// `None` when it is not due: only once, between the first decision and
    /// the next, on a fixed or append-only table without a merge index or a
    /// direct path, whose input made rows for at least [`EARLY_RATE`] of its
    /// rows. A partition's share follows its rows so far.
    pub(crate) fn early_room(&self) -> Option<Vec<PartRoom>> {
        let a = self.adapt.as_ref()?;
        if a.presized
            || a.next != ADAPT_ROWS
            || a.rows < FIRST_ADAPT_ROWS
            || a.rows >= PRESIZE_ROWS
            || self.merge_index.is_some()
            || self.direct.is_some()
            || self.groups == 0
        {
            return None;
        }
        #[expect(clippy::cast_precision_loss, reason = "row counts in a ratio")]
        let rate = a.pushed as f64 / a.rows as f64;
        if rate < EARLY_RATE {
            return None;
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "a non-negative row count, at most PRESIZE_ROWS"
        )]
        let new = (rate.min(1.0) * (PRESIZE_ROWS - a.rows) as f64) as usize;
        let stride = self.stride;
        let groups = self.groups;
        Some(
            self.parts
                .iter()
                .map(|p| {
                    let len = p.rows.len() / stride;
                    let rows = new.saturating_mul(len).div_ceil(groups);
                    let heap = p.heap.len().saturating_mul(rows).div_ceil(len.max(1));
                    PartRoom { rows, heap }
                })
                .collect(),
        )
    }

    /// The bytes [`reserve_room`](Self::reserve_room) adds to the table for `room`.
    pub(crate) fn room_bytes(&self, room: &[PartRoom]) -> usize {
        let stride = self.stride;
        self.parts
            .iter()
            .zip(room)
            .map(|(p, r)| {
                let rows = added(p.rows.len(), p.rows.capacity(), r.rows * stride);
                let heap = added(p.heap.len(), p.heap.capacity(), r.heap);
                let accs: usize = p
                    .accs
                    .iter()
                    .map(|a| {
                        a.projected(r.rows, None, None, false)
                            .saturating_sub(a.size())
                    })
                    .sum();
                rows + heap + accs
            })
            .sum()
    }

    /// Reserves `room` in every partition (exactly: the bytes are
    /// [`room_bytes`](Self::room_bytes)) and marks the table presized.
    pub(crate) fn reserve_room(&mut self, room: &[PartRoom]) {
        let stride = self.stride;
        for (p, r) in self.parts.iter_mut().zip(room) {
            p.rows.reserve_exact(r.rows * stride);
            p.heap.reserve_exact(r.heap);
            for a in &mut p.accs {
                a.reserve(r.rows);
            }
        }
        self.mark_presized();
    }

    /// Marks the presize as taken or declined: it is offered once.
    pub(crate) fn mark_presized(&mut self) {
        if let Some(a) = self.adapt.as_mut() {
            a.presized = true;
        }
    }
}

/// Capacity bytes `reserve_exact(more)` adds to a `Vec` of `len` and `cap`.
fn added(len: usize, cap: usize, more: usize) -> usize {
    len.saturating_add(more).saturating_sub(cap)
}

#[cfg(test)]
mod tests;
