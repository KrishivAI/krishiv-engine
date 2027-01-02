// SPDX-License-Identifier: Apache-2.0
//! The state of `RecomputeGroupsOp` (0.4 M1 design §2 rows "SUM over float/double; AVG over float/double; VAR/STDDEV",
//! "MIN/MAX" (ADR 0017 update 2026-12-23) and "first/last/any_value/collect_*", R10 one rule per node, §3 states `groups` and `out`; engine commit 7a,
//! pure: no state backend, no epochs).
//!
//! An aggregate node with a call that has no invertible state (`recompute_touched_groups(float_aggregate |
//! order_dependent_aggregate | non_linear_aggregate)`) keeps each group's whole input multiset and re-evaluates the aggregates of every
//! group a Δ touches:
//!
//! - `groups` (`WeightedSet` (`super::weighted`)): `norm(g) ‖ RowValue(g, args)` → weight. The group-key part of
//!   the row is stored with every float normalized (`-0.0` → `0.0`, NaN → the canonical NaN, nested ones too;
//!   §3 r6 R2, r7 nit), as Spark emits a group key; the argument part keeps its values bit-exact (`collect_list`
//!   keeps `-0.0`). Unlike a join arrangement, a NULL group key is a group, never dropped.
//! - `out`: `norm(g)` → the last emitted output row (`RowValue v1`, §3.1), needed for the `-1`.
//!
//! [`RecomputeGroups::prepare`] consolidates and checks a Δ before anything is emitted (check before emit, §3:
//! a row whose stored weight plus its Δ weight goes below zero is late, per `krishiv.ivm.lateRetraction`).
//! [`RecomputeGroups::apply`] integrates it, then evaluates each touched group over its rows **in state-key
//! order, never arrival order**, so order-dependent aggregates (`first`, `last`, `collect_*`) give the same answer
//! on a replay (§5.4 replay determinism). A group whose rows are gone emits `-1` its stored row and is deleted
//! (a global aggregate, no group columns, is evaluated over no rows instead: Spark gives one row over an empty
//! input; the task owning `kg(())` passes `touch_global` so epoch 0 over an empty source emits it); a group
//! whose new row differs emits `-1` the old (if any) and `+1` the new; an unchanged row emits nothing. The
//! evaluator receives the stored previous row, so it can keep the emitted group-key representative while that
//! variant is still among the rows (§3 r6 R1); the rows it receives carry every collation variant.

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use krishiv_types::DataType;

use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, normalize_floats};

/// One touched group as the evaluator sees it.
#[derive(Debug)]
pub struct Group<'a> {
    /// `norm(g)`, the group's lookup prefix.
    pub norm_key: &'a [u8],
    /// The group's input rows, `RowValue(g, args)` (group-key floats normalized), with their weights (each
    /// > 0), in state-key order. Empty only for a global aggregate whose input is empty.
    pub rows: Vec<(&'a [u8], i64)>,
    /// The output row emitted for the group before this Δ, if any.
    pub previous: Option<&'a [u8]>,
}

/// One output change: `RowValue v1` of an output row and its weight, `-1` or `+1`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OutputRow {
    /// The output row, as the evaluator built it.
    pub row: Vec<u8>,
    /// `-1` (the previous row) or `+1` (the new one); an operator with many output rows per key sums the
    /// weights of equal rows.
    pub weight: i64,
}

/// `RecomputeGroupsOp`'s state: the `groups` multiset and the `out` rows.
#[derive(Debug)]
pub struct RecomputeGroups {
    encoder: NormKeyEncoder,
    groups: WeightedSet,
    out_state_name: String,
    out: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl RecomputeGroups {
    /// The state of operator `operator_id` grouping by `group_types` (none for a global aggregate): state names
    /// `groups.k1` and `out.k1`, with `.c1` when a group-key string is collated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a type that is never a grouping key.
    pub fn new(operator_id: u32, group_types: &[DataType]) -> Result<Self> {
        let encoder = NormKeyEncoder::new(group_types)?;
        let groups = WeightedSet::new(operator_id, encoder.state_name("groups"));
        let out_state_name = encoder.state_name("out");
        Ok(Self {
            encoder,
            groups,
            out_state_name,
            out: BTreeMap::new(),
        })
    }

    /// The `groups` state name.
    #[must_use]
    pub fn groups_state_name(&self) -> &str {
        self.groups.state_name()
    }

    /// The `out` state name.
    #[must_use]
    pub fn out_state_name(&self) -> &str {
        &self.out_state_name
    }

    /// The `groups` entries: (`norm(g)` ‖ `RowValue(g, args)`, weight), in key order.
    pub fn groups(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.groups.entries()
    }

    /// The `out` entries: (`norm(g)`, last emitted row), in key order.
    pub fn out(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.out.iter().map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    /// The encoder of the group key.
    #[must_use]
    pub fn encoder(&self) -> &NormKeyEncoder {
        &self.encoder
    }

    /// Loads a stored `groups` entry.
    pub fn load_row(&mut self, state_key: Vec<u8>, weight: i64) {
        self.groups.load(state_key, weight);
    }

    /// Loads the stored `out` row of a group.
    pub fn load_out(&mut self, norm_key: Vec<u8>, row: Vec<u8>) {
        self.out.insert(norm_key, row);
    }

    /// The weight of a `groups` entry, zero when there is none.
    #[must_use]
    pub fn weight(&self, state_key: &[u8]) -> i64 {
        self.groups.weight(state_key)
    }

    /// The last emitted row of a group.
    #[must_use]
    pub fn out_row(&self, norm_key: &[u8]) -> Option<&[u8]> {
        self.out.get(norm_key).map(Vec::as_slice)
    }

    /// Consolidates a Δ batch (`group` the group-key columns, `args` the aggregate argument columns, one weight
    /// per row) and checks it against `groups` (check before emit). A NULL group key is a group.
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh` when a row's weight would go below zero;
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when the Δ's weights for one row, or that sum plus the stored weight,
    /// leave `i64`; `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for a state key past the cap; `INTERNAL_ERROR` when the
    /// columns do not match the group types or the weights, or a row type has no `RowValue` encoding. The state
    /// is unchanged on every error.
    pub fn prepare(
        &self,
        group: &[ArrayRef],
        args: &[ArrayRef],
        weights: &[i64],
        policy: LateRetraction,
    ) -> Result<PreparedDelta> {
        let num_rows = weights.len();
        if group.len() != self.encoder.types().len()
            || group.iter().chain(args).any(|c| c.len() != num_rows)
        {
            return Err(internal(format!(
                "recompute groups {}: {} group columns and rows of other lengths than {num_rows} weights",
                self.groups.state_name(),
                group.len()
            )));
        }
        let norm = self.encoder.encode(group, num_rows)?;
        let mut columns = group
            .iter()
            .map(normalize_floats)
            .collect::<Result<Vec<_>>>()?;
        columns.extend(args.iter().cloned());
        let mut delta = PreparedDelta::default();
        for (row, (key, &weight)) in norm.into_iter().zip(weights).enumerate() {
            self.groups.add(&mut delta, key, &columns, row, weight)?;
        }
        self.groups.check(&mut delta, policy)?;
        Ok(delta)
    }

    /// Integrates a prepared Δ into `groups`, re-evaluates every group it touches with `eval` (which returns
    /// the group's output row as `RowValue v1`) and returns the output changes in group-key order, a group's
    /// `-1` before its `+1`. `out` changes only after every evaluation succeeded.
    ///
    /// `touch_global` evaluates a global aggregate's one group even when the Δ does not name it, so epoch 0 over
    /// an empty source emits Spark's one row (design §2, r5 F15); an unchanged row still emits nothing. Only
    /// the task that owns `kg(())` ([`EMPTY_KEY_GROUP`](krishiv_kernels::hash::routing::EMPTY_KEY_GROUP), §2 r6
    /// R8) passes `true`, so the global row is emitted once; it is explicit, never inferred from an empty `out`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state, or `touch_global` on a state with group
    /// columns; an error of `eval`. `groups` is then left integrated (the epoch is aborted and its state
    /// discarded).
    pub fn apply(
        &mut self,
        delta: &PreparedDelta,
        touch_global: bool,
        mut eval: impl FnMut(&Group<'_>) -> Result<Vec<u8>>,
    ) -> Result<Vec<OutputRow>> {
        let global = self.encoder.types().is_empty();
        if touch_global && !global {
            return Err(internal(format!(
                "recompute groups {}: touch_global on a state with group columns",
                self.groups.state_name()
            )));
        }
        self.groups.integrate(delta)?;
        // The touched groups in key order: the Δ's rows are sorted by state key, so equal norm keys are adjacent.
        let mut touched: Vec<&[u8]> = Vec::new();
        for (norm_key, _, _) in delta.rows() {
            if touched.last() != Some(&norm_key) {
                touched.push(norm_key);
            }
        }
        if touch_global && touched.is_empty() {
            // A key of no columns is the empty `norm` key.
            touched.push(&[]);
        }
        let mut output = Vec::new();
        // (norm(g), the new row or `None` for a vanished group), in group-key order.
        let mut changes: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        for norm_key in touched {
            let previous = self.out.get(norm_key).map(Vec::as_slice);
            let rows: Vec<(&[u8], i64)> = self.groups.probe(norm_key).collect();
            let next = if rows.is_empty() && !global {
                None
            } else {
                Some(eval(&Group {
                    norm_key,
                    rows,
                    previous,
                })?)
            };
            if previous == next.as_deref() {
                continue;
            }
            if let Some(old) = previous {
                output.push(OutputRow {
                    row: old.to_vec(),
                    weight: -1,
                });
            }
            if let Some(new) = &next {
                output.push(OutputRow {
                    row: new.clone(),
                    weight: 1,
                });
            }
            changes.push((norm_key.to_vec(), next));
        }
        for (norm_key, next) in changes {
            match next {
                Some(row) => self.out.insert(norm_key, row),
                None => self.out.remove(&norm_key),
            };
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests;
