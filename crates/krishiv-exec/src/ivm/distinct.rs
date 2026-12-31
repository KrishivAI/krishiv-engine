// SPDX-License-Identifier: Apache-2.0
//! The state of `DistinctOp` (0.4 M1 design §2 rows "Union (distinct)", "SELECT DISTINCT" and the one-set
//! distinct aggregate, §3 states `distinct` and `distinct_rep`, r6 R1 representatives; engine commit 5c, pure: no
//! state backend, no epochs).
//!
//! `DistinctOp` keys a whole row (`SELECT DISTINCT`, `UNION`) or a one-set distinct aggregate's `(g, args)` and
//! emits only the zero crossings of a key: `+1` when it first appears, `-1` when its last row disappears.
//!
//! - `distinct`: `norm(key) ‖ RowValue(key)` → weight, every float in the row normalized (Spark plans `DISTINCT`
//!   as an aggregate grouped by its columns and normalizes a one-set distinct aggregate's arguments as grouping
//!   keys), so only collation variants remain variants; a NULL is a value.
//! - `distinct_rep`: `norm(key)` → the emitted representative, `RowValue(key)`.
//!
//! Both are a [`KeyVariants`] (check before emit, the R1 representative rule); [`DistinctRows::apply`] emits a
//! key's representative changes: `+1` when it appears, `-1` when it disappears, and `-1` the stored representative
//! then `+1` the first remaining variant when the stored variant's weight reaches zero and the key survives.

use arrow_array::ArrayRef;
use krishiv_types::DataType;

use super::recompute::OutputRow;
use super::variants::{KeyVariants, VariantsState};
use super::weighted::{LateRetraction, PreparedDelta};
use crate::error::Result;
use crate::rows::norm_key::NormKeyEncoder;

/// `DistinctOp`'s state: the `distinct` multiset and the `distinct_rep` representatives.
#[derive(Debug)]
pub struct DistinctRows {
    variants: KeyVariants,
    rep_state_name: String,
}

impl DistinctRows {
    /// The state of operator `operator_id` over key columns of `key_types` (a whole row, or `g` then `args`):
    /// state names `distinct.k1` and `distinct_rep.k1`, with `.c1` when a key string is collated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no key column or a type that is never a key.
    pub fn new(operator_id: u32, key_types: &[DataType]) -> Result<Self> {
        let variants = KeyVariants::new(operator_id, key_types, VariantsState::Distinct)?;
        let rep_state_name = variants.encoder().state_name("distinct_rep");
        Ok(Self {
            variants,
            rep_state_name,
        })
    }

    /// The `distinct` state name.
    #[must_use]
    pub fn distinct_state_name(&self) -> &str {
        self.variants.state_name()
    }

    /// The `distinct_rep` state name.
    #[must_use]
    pub fn rep_state_name(&self) -> &str {
        &self.rep_state_name
    }

    /// The `distinct` entries: (`norm(key)` ‖ `RowValue(key)`, weight), in key order.
    pub fn rows(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.variants.rows()
    }

    /// The `distinct_rep` entries: (`norm(key)`, the emitted representative), in key order.
    pub fn reps(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.variants.reps()
    }

    /// The key encoder, for the `norm(key)` of the keys to load.
    #[must_use]
    pub fn encoder(&self) -> &NormKeyEncoder {
        self.variants.encoder()
    }

    /// Takes a stored `distinct` entry, as [`KeyVariants::load_row`].
    pub fn load_row(&mut self, state_key: Vec<u8>, weight: i64) {
        self.variants.load_row(state_key, weight);
    }

    /// Takes a stored `distinct_rep` entry, as [`KeyVariants::load_rep`].
    pub fn load_rep(&mut self, norm_key: Vec<u8>, rep: Vec<u8>) {
        self.variants.load_rep(norm_key, rep);
    }

    /// The weight of a `distinct` entry after [`Self::apply`]; `0` when it left.
    #[must_use]
    pub fn weight(&self, state_key: &[u8]) -> i64 {
        self.variants.weight(state_key)
    }

    /// The representative of `norm_key`, if the key has a row.
    #[must_use]
    pub fn rep(&self, norm_key: &[u8]) -> Option<&[u8]> {
        self.variants.rep(norm_key)
    }

    /// Consolidates a Δ batch (the key columns, one weight per row) and checks it against `distinct` (check before
    /// emit), as [`KeyVariants::prepare`].
    ///
    /// # Errors
    /// As [`KeyVariants::prepare`]; the state is unchanged on every error.
    pub fn prepare(
        &self,
        columns: &[ArrayRef],
        weights: &[i64],
        policy: LateRetraction,
    ) -> Result<PreparedDelta> {
        self.variants.prepare(columns, weights, policy)
    }

    /// Integrates a prepared Δ and returns the zero crossings and representative changes of the keys it touches,
    /// as `RowValue(key)` with weight `-1` or `+1`, in key order, a key's `-1` before its `+1`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state; the entries before the bad one are then integrated
    /// (the epoch is aborted and its state discarded).
    pub fn apply(&mut self, delta: &PreparedDelta) -> Result<Vec<OutputRow>> {
        let mut output = Vec::new();
        for change in self.variants.apply(delta)? {
            if !change.changed() {
                continue;
            }
            if let Some(row) = change.before {
                output.push(OutputRow { row, weight: -1 });
            }
            if let Some(row) = change.after {
                output.push(OutputRow { row, weight: 1 });
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests;
