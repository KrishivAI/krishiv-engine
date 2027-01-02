// SPDX-License-Identifier: Apache-2.0
//! `TopNOp`'s state: every input row in sort order, and the change in the rows a `LIMIT` / `OFFSET` keeps.

use std::collections::BTreeMap;

use krishiv_types::DataType;

use super::{OrderedBatch, OrderedSet, SortCode, split};
use crate::error::Result;
use crate::ivm::recompute::OutputRow;
use crate::ivm::weighted::{LateRetraction, PreparedDelta};
use crate::rows::norm_key::NormKeyEncoder;

/// The rows a top-N keeps of each partition, by position in sort order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowRange {
    /// Rows skipped (`OFFSET`).
    pub offset: u64,
    /// Rows kept after them (`LIMIT`); `None` for all.
    pub limit: Option<u64>,
}

/// A top-N per partition (a query's own `ORDER BY … LIMIT` has no partition columns).
///
/// `topn_rows` holds **every** input row, not only those kept: a retraction of a kept row brings in the next one.
/// Nothing else is stored; the rows emitted before are the kept range of the state before the Δ. An epoch reads
/// the first `offset + limit` rows of each partition its Δ touches, twice, whatever the state's size.
#[derive(Debug)]
pub struct TopN {
    rows: OrderedSet,
    range: RowRange,
}

impl TopN {
    /// The state of operator `operator_id`: state name `topn_rows.k1`, with `.c1` when a partition or sort string
    /// is collated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a type that is never a partition key.
    pub fn new(
        operator_id: u32,
        partition_types: &[DataType],
        sort: SortCode,
        range: RowRange,
    ) -> Result<Self> {
        let key = NormKeyEncoder::new(partition_types)?;
        Ok(Self {
            rows: OrderedSet::new(operator_id, "topn_rows", key, sort)?,
            range,
        })
    }

    /// The name of the state.
    #[must_use]
    pub fn state_name(&self) -> &str {
        self.rows.set.state_name()
    }

    /// The stored entries (layout: [`super`]), in key order.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.rows.set.entries()
    }

    /// Consolidates a Δ batch and checks it against the stored rows (check before emit).
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh` when a row's weight would go below zero;
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when a weight leaves `i64`; `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for a state key
    /// past the cap; `INTERNAL_ERROR` when the batch does not match the state. The state is unchanged.
    pub fn prepare(
        &self,
        batch: &OrderedBatch<'_>,
        policy: LateRetraction,
    ) -> Result<PreparedDelta> {
        self.rows.prepare(batch, policy, |_| true)
    }

    /// Integrates a prepared Δ and returns the change in the kept rows: partitions in key order, and in each the
    /// rows whose kept weight changed, in row order.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state.
    pub fn apply(&mut self, delta: &PreparedDelta) -> Result<Vec<OutputRow>> {
        let mut touched: Vec<&[u8]> = Vec::new();
        for (key, _, _) in delta.rows() {
            if touched.last() != Some(&key) {
                touched.push(key);
            }
        }
        let mut changes: Vec<BTreeMap<Vec<u8>, i64>> = Vec::with_capacity(touched.len());
        for key in &touched {
            let mut kept = BTreeMap::new();
            self.kept(key, -1, &mut kept)?;
            changes.push(kept);
        }
        self.rows.set.integrate(delta)?;
        let mut out = Vec::new();
        for (key, mut change) in touched.iter().zip(changes) {
            self.kept(key, 1, &mut change)?;
            out.extend(
                change
                    .into_iter()
                    .filter(|&(_, weight)| weight != 0)
                    .map(|(row, weight)| OutputRow { row, weight }),
            );
        }
        Ok(out)
    }

    /// Adds `sign` times the kept rows of partition `key` to `into`.
    fn kept(&self, key: &[u8], sign: i64, into: &mut BTreeMap<Vec<u8>, i64>) -> Result<()> {
        let mut skip = self.range.offset;
        let mut left = self.range.limit.unwrap_or(u64::MAX);
        for (rest, weight) in self.rows.set.probe(key) {
            if left == 0 {
                break;
            }
            let copies = weight.unsigned_abs();
            let skipped = copies.min(skip);
            skip -= skipped;
            let taken = (copies - skipped).min(left);
            if taken == 0 {
                continue;
            }
            // Without a limit the count only bounds the loop, so it does not run down.
            if self.range.limit.is_some() {
                left -= taken;
            }
            // `taken` is at most a stored weight, an `i64`; old and new are both positive, so their difference
            // stays in `i64`.
            let taken = i64::try_from(taken).map_err(|_| self.rows.set.weight_overflow())?;
            let entry = into.entry(split(rest)?.row.to_vec()).or_insert(0);
            *entry += sign * taken;
        }
        Ok(())
    }
}
