// SPDX-License-Identifier: Apache-2.0
//! The variants of a key and its emitted representative (0.4 M1 design §3, r6 R1), shared by `DistinctOp`
//! (states `distinct` and `distinct_rep`, [`super::distinct`]) and `IncAggregateOp` (state `agg_keys`; the
//! representative is stored in the group's `agg` value, [`super::agg_state::GroupState::rep`]). Pure: no state
//! backend, no epochs.
//!
//! - The multiset (`WeightedSet` (`super::weighted`)): `norm(key) ‖ RowValue(key)` → weight. Every float in the key
//!   is normalized (`-0.0` → `0.0`, NaN → the canonical NaN, nested ones too), as Spark emits a grouping key
//!   (Spark 4.2.0 `NormalizeFloatingNumbers`; a one-set distinct aggregate's arguments too, `SparkStrategies.scala`
//!   `normalizedNamedDistinctExpressions`), so only collation variants remain variants. A NULL is a value, never
//!   dropped. A key's weight is the sum over its prefix.
//! - The representatives: `norm(key)` → the emitted representative, `RowValue(key)`.
//!
//! [`KeyVariants::prepare`] consolidates and checks a Δ before anything is emitted (check before emit: a row whose
//! stored weight plus its Δ weight goes below zero is late, per `krishiv.ivm.lateRetraction`).
//! [`KeyVariants::apply`] integrates it and, per touched key (R1): a key that appears gets its first variant in key
//! order as representative; while the stored variant's weight stays above zero the representative stays, even when
//! a variant that sorts before it arrives; when the stored variant's weight reaches zero and the key survives, the
//! first remaining variant becomes the representative; a key that disappears has none. It returns every touched
//! key's representative before and after, so `DistinctOp` emits only the changes and `IncAggregateOp` retracts its
//! previous output row with the representative it carried.
//!
//! The representatives map here is in memory. For `agg_keys` the design stores the representative only in the
//! group's `agg` value (§3's state table has no `agg_keys` representative state): the operator that wraps this
//! takes the `before` representative from the `agg` value, so no second persisted copy appears.

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use krishiv_types::DataType;

use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, normalize_floats};

/// One touched key's representative before and after a Δ ([`KeyVariants::apply`]): `None` while the key has no
/// row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepChange {
    /// `norm(key)`.
    pub norm_key: Vec<u8>,
    /// The representative stored before the Δ, `RowValue(key)`.
    pub before: Option<Vec<u8>>,
    /// The representative stored after it.
    pub after: Option<Vec<u8>>,
}

impl RepChange {
    /// Whether the representative changed (the key appeared, disappeared or lost its stored variant).
    #[must_use]
    pub fn changed(&self) -> bool {
        self.before != self.after
    }
}

/// Which operator's state a [`KeyVariants`] is: it names the state and fixes what `warn_drop` does (§3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VariantsState {
    /// `DistinctOp`'s `distinct` (its representatives are `distinct_rep`): it holds rows, so `warn_drop` clamps a
    /// late variant to its stored weight and counts the excess.
    Distinct,
    /// `IncAggregateOp`'s `agg_keys`: the aggregate holds no rows and cannot tell which input row was late, so a
    /// late variant is `KRISHIV_IVM_LATE_RETRACTION` under every policy; under `warn_drop` it acts as
    /// `full_refresh` (the refresher counts the event).
    AggKeys,
}

impl VariantsState {
    /// The state's base name.
    #[must_use]
    pub fn base(self) -> &'static str {
        match self {
            Self::Distinct => "distinct",
            Self::AggKeys => "agg_keys",
        }
    }

    /// The policy this state's check applies for the configured `policy`.
    #[must_use]
    pub fn policy(self, policy: LateRetraction) -> LateRetraction {
        match (self, policy) {
            (Self::AggKeys, LateRetraction::WarnDrop) => LateRetraction::FullRefresh,
            (_, policy) => policy,
        }
    }
}

/// A key's variants (a weighted multiset of `RowValue(key)` per `norm(key)`) and its emitted representative.
#[derive(Debug)]
pub struct KeyVariants {
    of: VariantsState,
    encoder: NormKeyEncoder,
    rows: WeightedSet,
    reps: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl KeyVariants {
    /// The variants of operator `operator_id`'s keys of `key_types`, in state `<base>.k1` (`.c1` added when a key
    /// string is collated), `base` from `of`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no key column or a type that is never a key.
    pub fn new(operator_id: u32, key_types: &[DataType], of: VariantsState) -> Result<Self> {
        let base = of.base();
        if key_types.is_empty() {
            return Err(internal(format!(
                "{base} state of operator {operator_id} with no key column"
            )));
        }
        let encoder = NormKeyEncoder::new(key_types)?;
        let rows = WeightedSet::new(operator_id, encoder.state_name(base));
        Ok(Self {
            of,
            encoder,
            rows,
            reps: BTreeMap::new(),
        })
    }

    /// The key encoder (types, collation, state names of the states beside this one).
    #[must_use]
    pub fn encoder(&self) -> &NormKeyEncoder {
        &self.encoder
    }

    /// The multiset's state name.
    #[must_use]
    pub fn state_name(&self) -> &str {
        self.rows.state_name()
    }

    /// The multiset's entries: (`norm(key)` ‖ `RowValue(key)`, weight), in key order.
    pub fn rows(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.rows.entries()
    }

    /// The representatives: (`norm(key)`, `RowValue(key)`), in key order.
    pub fn reps(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.reps.iter().map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    /// Takes a stored entry of the multiset, so a wrapper that loads only the keys a Δ touches can check and
    /// integrate it. Every entry of a touched key must be loaded before [`Self::prepare`].
    pub fn load_row(&mut self, state_key: Vec<u8>, weight: i64) {
        self.rows.load(state_key, weight);
    }

    /// Takes the stored representative of `norm_key`.
    pub fn load_rep(&mut self, norm_key: Vec<u8>, rep: Vec<u8>) {
        self.reps.insert(norm_key, rep);
    }

    /// The weight of a state key, `norm(key)` ‖ `RowValue(key)`; `0` when there is no entry.
    #[must_use]
    pub fn weight(&self, state_key: &[u8]) -> i64 {
        self.rows.weight(state_key).unwrap_or(0)
    }

    /// The representative of `norm_key`, if the key has a row.
    #[must_use]
    pub fn rep(&self, norm_key: &[u8]) -> Option<&[u8]> {
        self.reps.get(norm_key).map(Vec::as_slice)
    }

    /// Consolidates a Δ batch (the key columns, one weight per row) and checks it against the multiset (check
    /// before emit) under [`VariantsState::policy`]. A NULL is a value.
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh` (for `agg_keys` under every policy) when a
    /// row's weight would go below zero;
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
                "{}: {} key columns and rows of other lengths than {num_rows} weights",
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
        self.rows.check(&mut delta, self.of.policy(policy))?;
        Ok(delta)
    }

    /// Integrates a prepared Δ and returns every key it touches with its representative before and after (R1), in
    /// key order. A key whose Δ weights net to zero per variant is not touched and keeps its representative
    /// ([`Self::rep`]): `IncAggregateOp` still re-emits such a group when its values change (`+(b, 5)`,
    /// `-(b, 3)`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state; the entries before the bad one are then
    /// integrated (the epoch is aborted and its state discarded).
    pub fn apply(&mut self, delta: &PreparedDelta) -> Result<Vec<RepChange>> {
        self.rows.integrate(delta)?;
        let mut changes = Vec::new();
        let mut last: Option<&[u8]> = None;
        for (norm_key, _, _) in delta.rows() {
            if last == Some(norm_key) {
                continue;
            }
            last = Some(norm_key);
            let before = self.reps.get(norm_key).cloned();
            let kept = before.as_ref().is_some_and(|p| {
                self.rows
                    .probe(norm_key)
                    .any(|(row, _)| row == p.as_slice())
            });
            let after = if kept {
                before.clone()
            } else {
                self.rows
                    .probe(norm_key)
                    .next()
                    .map(|(row, _)| row.to_vec())
            };
            match &after {
                Some(rep) => {
                    self.reps.insert(norm_key.to_vec(), rep.clone());
                }
                None => {
                    self.reps.remove(norm_key);
                }
            }
            changes.push(RepChange {
                norm_key: norm_key.to_vec(),
                before,
                after,
            });
        }
        Ok(changes)
    }
}

#[cfg(test)]
mod tests;
