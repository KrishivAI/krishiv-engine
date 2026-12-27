// SPDX-License-Identifier: Apache-2.0
//! The state of `ServeIndexOp` (0.4 M5 design §1 and §3, test 7; pure: no state backend, no epochs).
//!
//! A `PRIMARY KEY` materialized view ends its plan in `ServeIndexOp`, which keeps the view's current rows by key:
//! `pk`: `norm(pk)` → the full output row, `RowValue v1`. A Δ passes through unchanged, except that a `-1` row
//! carries the **stored** row, so the sink and a downstream view see the value that was emitted (§3, a
//! non-deterministic non-key column is not recomputed on a retraction).
//!
//! [`ServeIndex::apply`] checks the whole Δ before it changes anything. Per key, with `plus` the `+1` weight and
//! `minus` the `-1` weight of the Δ: a key present needs `minus == 1` and `plus <= 1` (a `+1` over a present key
//! that is not retracted in the same Δ is a duplicate), an absent key needs `minus == 0` and `plus <= 1`. Anything
//! else means the key was not unique or the state diverged from the table: `KRISHIV_MV_TABLE_STATE_MISMATCH`, never
//! served silently.

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use krishiv_common::error::{KrishivError, KrishivMvTableStateMismatch};
use krishiv_types::DataType;

use super::recompute::OutputRow;
use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, check_state_key_len};

/// One key's part of a Δ: rows at `+1`, rows at `-1`, the `+1` row.
type KeyDelta<'a> = (u32, u32, Option<&'a Vec<u8>>);

/// `ServeIndexOp`'s state: the `pk` rows.
#[derive(Debug)]
pub struct ServeIndex {
    operator_id: u32,
    mv_name: String,
    encoder: NormKeyEncoder,
    state_name: String,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl ServeIndex {
    /// The index of view `mv_name`, operator `operator_id`, keyed by columns of `pk_types`: state name `pk.k1`
    /// (`.c1` when a key string is collated).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no key column or a type that is never a key.
    pub fn new(operator_id: u32, mv_name: &str, pk_types: &[DataType]) -> Result<Self> {
        if pk_types.is_empty() {
            return Err(internal(format!(
                "serve index of {mv_name}: a PRIMARY KEY has at least one column"
            )));
        }
        let encoder = NormKeyEncoder::new(pk_types)?;
        let state_name = encoder.state_name("pk");
        Ok(Self {
            operator_id,
            mv_name: mv_name.to_owned(),
            encoder,
            state_name,
            rows: BTreeMap::new(),
        })
    }

    /// The `pk` state name.
    #[must_use]
    pub fn state_name(&self) -> &str {
        &self.state_name
    }

    /// The stored entries: (`norm(pk)`, the row), in key order.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    /// The stored row of a key, if present.
    #[must_use]
    pub fn get(&self, norm_key: &[u8]) -> Option<&[u8]> {
        self.rows.get(norm_key).map(Vec::as_slice)
    }

    fn mismatch(&self, reason: String) -> KrishivError {
        KrishivMvTableStateMismatch {
            mv_name: self.mv_name.clone(),
            count: "1".to_owned(),
            reason,
        }
        .into()
    }

    /// Integrates a Δ and returns it as the sink receives it: the same rows in the same order, a `-1` row
    /// replaced by the stored row of its key. `pk` are the key columns, `rows` the `RowValue v1` of each full
    /// output row and `weights` its weight (`+1` or `-1`).
    ///
    /// # Errors
    /// `KRISHIV_MV_TABLE_STATE_MISMATCH` for a `+1` over a present key not retracted in the Δ, two `+1` for one
    /// key, a weight other than `+1` or `-1`, or a `-1` for an absent key or a second `-1` for one key;
    /// `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for a state key past the cap; `INTERNAL_ERROR` when the columns, rows
    /// and weights do not match. The state is unchanged on every error.
    pub fn apply(
        &mut self,
        pk: &[ArrayRef],
        rows: &[Vec<u8>],
        weights: &[i64],
    ) -> Result<Vec<OutputRow>> {
        let n = weights.len();
        if pk.len() != self.encoder.types().len()
            || rows.len() != n
            || pk.iter().any(|c| c.len() != n)
        {
            return Err(internal(format!(
                "serve index {}: {} key columns and {} rows do not match {n} weights",
                self.state_name,
                pk.len(),
                rows.len()
            )));
        }
        let keys = self.encoder.encode(pk, n)?;
        // Per key: (rows at +1, rows at -1) and the last +1 row, in input order.
        let mut per_key: BTreeMap<&[u8], KeyDelta<'_>> = BTreeMap::new();
        for ((key, row), &weight) in keys.iter().zip(rows).zip(weights) {
            check_state_key_len(key.len(), self.operator_id, &self.state_name)?;
            let entry = per_key.entry(key.as_slice()).or_default();
            match weight {
                1 => {
                    entry.0 = entry.0.saturating_add(1);
                    entry.2 = Some(row);
                }
                -1 => entry.1 = entry.1.saturating_add(1),
                other => {
                    return Err(self.mismatch(format!(
                        "the serving index received a row of weight {other}, a keyed view holds one row per key"
                    )));
                }
            }
        }
        for (key, &(plus, minus, _)) in &per_key {
            let present = self.rows.contains_key(*key);
            let reason = match (present, plus, minus) {
                (_, 2.., _) => Some("two rows for one primary key in one refresh"),
                (_, _, 2..) => Some("two retractions for one primary key in one refresh"),
                (true, 1, 0) => Some("a row for a primary key that is already present"),
                (false, _, 1) => Some("a retraction for a primary key that is not present"),
                _ => None,
            };
            if let Some(reason) = reason {
                return Err(self.mismatch(format!("{reason} ({})", self.state_name)));
            }
        }
        let output = rows
            .iter()
            .zip(&keys)
            .zip(weights)
            .map(|((row, key), &weight)| OutputRow {
                row: if weight < 0 {
                    self.rows.get(key).cloned().unwrap_or_else(|| row.clone())
                } else {
                    row.clone()
                },
                weight,
            })
            .collect();
        for (key, (plus, minus, row)) in per_key {
            if minus == 1 {
                self.rows.remove(key);
            }
            if let (1, Some(row)) = (plus, row) {
                self.rows.insert(key.to_vec(), row.clone());
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests;
