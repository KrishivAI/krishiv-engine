// SPDX-License-Identifier: Apache-2.0
//! The state of `DistinctOp` (0.4 M1 design §2 rows "Union (distinct)", "SELECT DISTINCT" and the one-set
//! distinct aggregate, §3 states `distinct` and `distinct_rep`, r6 R1 representatives; engine commit 5c, pure: no
//! state backend, no epochs).
//!
//! `DistinctOp` keys a whole row (`SELECT DISTINCT`, `UNION`) or a one-set distinct aggregate's `(g, args)` and
//! emits only the zero crossings of a key: `+1` when it first appears, `-1` when its last row disappears.
//!
//! - `distinct` ([`super::weighted::WeightedSet`]): `norm(key) ‖ RowValue(key)` → weight. Every float in the row is
//!   normalized (`-0.0` → `0.0`, NaN → the canonical NaN, nested ones too): Spark plans `DISTINCT` as an
//!   aggregate grouped by its columns and normalizes a one-set distinct aggregate's arguments as grouping keys
//!   (Spark 4.2.0 `SparkStrategies.scala` `normalizedNamedDistinctExpressions`), so only collation variants
//!   remain variants. A NULL is a value, never dropped. A key's weight is the sum over its prefix.
//! - `distinct_rep`: `norm(key)` → the emitted representative, `RowValue(key)`.
//!
//! [`DistinctRows::prepare`] consolidates and checks a Δ before anything is emitted (check before emit: a row whose
//! stored weight plus its Δ weight goes below zero is late, per `krishiv.ivm.lateRetraction`).
//! [`DistinctRows::apply`] integrates it and, per touched key (R1): a key that appears emits `+1` its first variant
//! in key order and stores it; while the stored variant's weight stays above zero nothing is emitted, even when a
//! variant that sorts before it arrives; when the stored variant's weight reaches zero the operator emits `-1` it
//! and, if the key survives, `+1` the first remaining variant, which it stores; a key that disappears is deleted.

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use krishiv_types::DataType;

use super::recompute::OutputRow;
use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, normalize_floats};

/// `DistinctOp`'s state: the `distinct` multiset and the `distinct_rep` representatives.
#[derive(Debug)]
pub struct DistinctRows {
    encoder: NormKeyEncoder,
    rows: WeightedSet,
    rep_state_name: String,
    reps: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl DistinctRows {
    /// The state of operator `operator_id` over key columns of `key_types` (a whole row, or `g` then `args`):
    /// state names `distinct.k1` and `distinct_rep.k1`, with `.c1` when a key string is collated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no key column or a type that is never a key.
    pub fn new(operator_id: u32, key_types: &[DataType]) -> Result<Self> {
        if key_types.is_empty() {
            return Err(internal(format!(
                "distinct state of operator {operator_id} with no key column"
            )));
        }
        let encoder = NormKeyEncoder::new(key_types)?;
        let rows = WeightedSet::new(operator_id, encoder.state_name("distinct"));
        let rep_state_name = encoder.state_name("distinct_rep");
        Ok(Self {
            encoder,
            rows,
            rep_state_name,
            reps: BTreeMap::new(),
        })
    }

    /// The `distinct` state name.
    #[must_use]
    pub fn distinct_state_name(&self) -> &str {
        self.rows.state_name()
    }

    /// The `distinct_rep` state name.
    #[must_use]
    pub fn rep_state_name(&self) -> &str {
        &self.rep_state_name
    }

    /// The `distinct` entries: (`norm(key)` ‖ `RowValue(key)`, weight), in key order.
    pub fn rows(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.rows.entries()
    }

    /// The `distinct_rep` entries: (`norm(key)`, the emitted representative), in key order.
    pub fn reps(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.reps.iter().map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    /// Consolidates a Δ batch (the key columns, one weight per row) and checks it against `distinct` (check before
    /// emit). A NULL is a value.
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh` when a row's weight would go below zero;
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when the Δ's weights for one row, or that sum plus the stored weight, leave
    /// `i64`; `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for a state key past the cap; `INTERNAL_ERROR` when the columns
    /// do not match the key types or the weights, or a row type has no `RowValue` encoding. The state is unchanged
    /// on every error.
    pub fn prepare(
        &self,
        columns: &[ArrayRef],
        weights: &[i64],
        policy: LateRetraction,
    ) -> Result<PreparedDelta> {
        let num_rows = weights.len();
        if columns.len() != self.encoder.types().len()
            || columns.iter().any(|c| c.len() != num_rows)
        {
            return Err(internal(format!(
                "distinct {}: {} key columns and rows of other lengths than {num_rows} weights",
                self.rows.state_name(),
                columns.len()
            )));
        }
        let norm = self.encoder.encode(columns, num_rows)?;
        let normalized = columns
            .iter()
            .map(normalize_floats)
            .collect::<Result<Vec<_>>>()?;
        let mut delta = PreparedDelta::default();
        for (row, (key, &weight)) in norm.into_iter().zip(weights).enumerate() {
            self.rows.add(&mut delta, key, &normalized, row, weight)?;
        }
        self.rows.check(&mut delta, policy)?;
        Ok(delta)
    }

    /// Integrates a prepared Δ and returns the zero crossings and representative changes of the keys it touches,
    /// as `RowValue(key)` with weight `-1` or `+1`, in key order, a key's `-1` before its `+1`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state; nothing is then changed.
    pub fn apply(&mut self, delta: &PreparedDelta) -> Result<Vec<OutputRow>> {
        self.rows.integrate(delta)?;
        let mut output = Vec::new();
        let mut last: Option<&[u8]> = None;
        for (norm_key, _, _) in delta.rows() {
            if last == Some(norm_key) {
                continue;
            }
            last = Some(norm_key);
            let previous = self.reps.get(norm_key);
            if previous.is_some_and(|p| {
                self.rows
                    .probe(norm_key)
                    .any(|(row, _)| row == p.as_slice())
            }) {
                continue;
            }
            let first = self
                .rows
                .probe(norm_key)
                .next()
                .map(|(row, _)| row.to_vec());
            if previous == first.as_ref() {
                continue;
            }
            if let Some(old) = self.reps.remove(norm_key) {
                output.push(OutputRow {
                    row: old,
                    weight: -1,
                });
            }
            if let Some(new) = first {
                output.push(OutputRow {
                    row: new.clone(),
                    weight: 1,
                });
                self.reps.insert(norm_key.to_vec(), new);
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests;
