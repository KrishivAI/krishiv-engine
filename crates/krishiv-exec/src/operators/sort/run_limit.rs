// SPDX-License-Identifier: Apache-2.0
//! A window group limit applied where a merge of sorted batches makes its
//! order (the `Partial` mode of [`crate::window::WindowGroupLimit`], over a
//! whole run instead of one batch): rows past the limit within the run's part
//! of their partition are past it in the partition, so they are neither
//! gathered nor spilled.
//!
//! A partition's encoding is a prefix of the full key row. The encoding of
//! each column ends by itself (a fixed width, or a sentinel and block
//! lengths), so two rows are of one partition exactly when the bytes of the
//! one's partition prefix are equal in the other.

use std::sync::atomic::{AtomicU64, Ordering};

use arrow_schema::{DataType, Schema};

use super::merge::{Keyed, Slice};
use crate::window::{GroupLimitPlan, RankLike, Ranker};

/// Rows looked at before the limit is kept only if it drops enough.
const PROBE_ROWS: u64 = 1 << 20;

/// Where the partition's bytes end in a key row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PartitionEnd {
    /// After this many bytes: every partitioning column has a fixed width
    /// (0: no partitioning, one partition).
    At(usize),
    /// This many bytes before the row's end: every ordering column has a
    /// fixed width.
    Before(usize),
}

impl PartitionEnd {
    /// The length of the partition's bytes in `key`.
    fn of(self, key: &[u8]) -> usize {
        match self {
            Self::At(n) => n,
            Self::Before(n) => key.len().saturating_sub(n),
        }
    }
}

/// The limit of one sort's merges, and what it dropped so far.
#[derive(Debug)]
pub(crate) struct RunLimit {
    function: RankLike,
    limit: u64,
    end: PartitionEnd,
    rows_in: AtomicU64,
    rows_out: AtomicU64,
}

/// The bytes a key row takes for a column of type `t`, NULL or not; `None`
/// when they depend on the value.
fn fixed_key_bytes(t: &DataType) -> Option<usize> {
    match t {
        DataType::Boolean => Some(2),
        DataType::FixedSizeBinary(n) => usize::try_from(*n).ok().map(|n| n + 1),
        _ => t.primitive_width().map(|w| w + 1),
    }
}

impl RunLimit {
    /// The limit `plan` over runs of `schema`; `None` when neither its
    /// partitioning nor its ordering columns all have a fixed width.
    pub(crate) fn new(schema: &Schema, plan: &GroupLimitPlan) -> Option<Self> {
        let bytes = |columns: &mut dyn Iterator<Item = usize>| {
            columns
                .map(|c| fixed_key_bytes(schema.fields().get(c)?.data_type()))
                .sum::<Option<usize>>()
        };
        let end = match bytes(&mut plan.partition_by.iter().copied()) {
            Some(n) => PartitionEnd::At(n),
            None => PartitionEnd::Before(bytes(&mut plan.order_by.iter().map(|k| k.column))?),
        };
        Some(Self {
            function: plan.function,
            limit: plan.limit,
            end,
            rows_in: AtomicU64::new(0),
            rows_out: AtomicU64::new(0),
        })
    }

    /// Whether the runs so far lost too little to go on.
    pub(crate) fn off(&self) -> bool {
        let seen = self.rows_in.load(Ordering::Relaxed);
        let kept = self.rows_out.load(Ordering::Relaxed);
        seen >= PROBE_ROWS && kept.saturating_mul(20) > seen.saturating_mul(19)
    }

    /// Counts a run the caller took: `rows` looked at, `dropped` of them.
    pub(crate) fn count(&self, rows: usize, dropped: usize) {
        self.rows_out
            .fetch_add((rows - dropped) as u64, Ordering::Relaxed);
        self.rows_in.fetch_add(rows as u64, Ordering::Relaxed);
    }

    /// Drops from `keyed`, rows of `memory` in output order, those past the
    /// limit. Each row's prefix holds its key's bytes from `shared` on, which
    /// is how many leading bytes all the keys have in common: most rows are
    /// told apart without reading their keys again.
    pub(super) fn retain(&self, memory: &[Slice], shared: usize, keyed: &mut Vec<Keyed>) {
        let key = |k: &Keyed| memory[k.1 as usize].0.rows.row(k.2 as usize);
        let mut ranker = Ranker::new(self.function, self.limit);
        let peers = ranker.needs_peers();
        let mut prev: Option<Keyed> = None;
        // Where the current partition's bytes end in its keys.
        let mut end = 0;
        keyed.retain(|k| {
            let (part, peer) = match &prev {
                None => (true, true),
                Some(p) => {
                    let part = !same_partition(shared, end, p.0, k.0, || {
                        let (p, k) = (key(p).data(), key(k).data());
                        p.get(..end) == k.get(..end)
                    });
                    (part, peers && (part || p.0 != k.0 || key(p) != key(k)))
                }
            };
            if part {
                end = self.end.of(key(k).data());
            }
            prev = Some(*k);
            ranker.keep(part, peer)
        });
    }
}

/// A [`RunLimit`] over rows that come one by one in output order: the loser
/// tree's side of it.
#[derive(Debug)]
pub(super) struct RowLimit {
    ranker: Ranker,
    end: PartitionEnd,
    /// Where the current partition's bytes end in its keys.
    at: usize,
    /// The last row, as the merge names it.
    prev: Option<(usize, usize)>,
}

impl RowLimit {
    pub(super) fn new(limit: &RunLimit) -> Self {
        Self {
            ranker: Ranker::new(limit.function, limit.limit),
            end: limit.end,
            at: 0,
            prev: None,
        }
    }

    /// Whether the next row, `row` with key `key`, is within the limit;
    /// `key_of` gives the key of an earlier row.
    pub(super) fn keep<'a>(
        &mut self,
        row: (usize, usize),
        key: &[u8],
        key_of: impl Fn((usize, usize)) -> &'a [u8],
    ) -> bool {
        let (part, peer) = match self.prev {
            None => (true, true),
            Some(prev) => {
                let prev = key_of(prev);
                let part = prev.get(..self.at) != key.get(..self.at);
                (part, self.ranker.needs_peers() && (part || prev != key))
            }
        };
        if part {
            self.at = self.end.of(key);
        }
        self.prev = Some(row);
        self.ranker.keep(part, peer)
    }
}

/// Whether two keys have the same first `end` bytes, given their 16-byte
/// prefixes from byte `shared` on, before which they are equal; `keys`
/// compares them in full, for a partition past the prefixes. A key that ends
/// inside the prefix is zero-padded there: it cannot pass for a longer
/// partition, since no column's encoding is the start of another's.
fn same_partition(shared: usize, end: usize, a: u128, b: u128, keys: impl Fn() -> bool) -> bool {
    let rest = end.saturating_sub(shared);
    if rest == 0 {
        return true;
    }
    let differ = (a ^ b) >> (128 - 8 * rest.min(16));
    differ == 0 && (rest <= 16 || keys())
}

#[cfg(test)]
#[path = "run_limit_tests.rs"]
mod tests;
