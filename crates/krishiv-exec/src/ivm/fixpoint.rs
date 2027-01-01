// SPDX-License-Identifier: Apache-2.0
//! The incremental recursive CTE (0.4 row 10, P6-T014; pure): the driver of a `UNION ALL` loop's change and the
//! join state inside the recursive term.
//!
//! A `UNION ALL` recursion is stratified by its level: `L0` is the anchor, `L(i+1) = step(L(i))`, and the result
//! is the sum of all levels. The number of ways a row is derived is its weight, so a retraction needs no
//! delete-and-rederive pass: the change of a level is the term's delta over the change of the level below,
//! `ΔL(i+1) = Δstep(ΔL(i), ΔB)` with the base tables `B` the term reads. Every state that depends on the loop is
//! kept per level; a base table's arrangement is the same for all levels and is stored once.
//!
//! [`LoopState::refresh`] runs the levels in order. It stops at the first level that did not change when no base
//! table changed, or above the old and the new depth when one did, so an epoch costs the changed derivations
//! and not the whole recursion. The term must be strict: an empty level gives an empty next one (a union branch
//! that does not read the loop would not be), which the classifier checks.
//!
//! The limits are Spark's, with the batch loop's errors (`crate::loops`): a level whose rows would start a round
//! past `spark.sql.cteRecursionLevelLimit`, and more rows in all than `spark.sql.cteRecursionRowLimit`. So a
//! change that closes a cycle fails as the query itself does, and never runs away.

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use arrow_schema::Fields;
use krishiv_common::error::{
    KrishivError, KrishivIvmLateRetraction, KrishivIvmWeightOverflow, RecursionLevelLimitExceeded,
    RecursionRowLimitExceeded,
};
use krishiv_types::DataType;

use super::arrangement::{JoinKey, JoinedRow};
use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, is_null_value};
use crate::rows::row_value::{decode_rows, encode_row};

/// The state name of the levels' weights, in errors.
const LEVELS: &str = "loop_levels.k1";

/// The change of one level, or of the whole result: `RowValue v1` → non-zero weight.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoopDelta {
    rows: BTreeMap<Vec<u8>, i64>,
}

impl LoopDelta {
    /// The change with the rows of `columns`, one weight each, consolidated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for columns of another length than the weights or a type with no `RowValue` encoding;
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when a row's weights leave `i64`.
    pub fn from_columns(operator_id: u32, columns: &[ArrayRef], weights: &[i64]) -> Result<Self> {
        if columns.iter().any(|c| c.len() != weights.len()) {
            return Err(internal(format!(
                "a loop's change: columns of another length than {} weights",
                weights.len()
            )));
        }
        let mut delta = Self::default();
        for (row, &weight) in weights.iter().enumerate() {
            let mut encoded = Vec::new();
            encode_row(columns, row, &mut encoded).map_err(|e| internal(e.to_string()))?;
            delta.add(operator_id, encoded, weight)?;
        }
        Ok(delta)
    }

    /// Adds `weight` of the encoded `row`.
    ///
    /// # Errors
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when the row's weight leaves `i64`.
    pub fn add(&mut self, operator_id: u32, row: Vec<u8>, weight: i64) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        match self.rows.entry(row) {
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(weight);
            }
            std::collections::btree_map::Entry::Occupied(mut e) => {
                let next = e
                    .get()
                    .checked_add(weight)
                    .ok_or_else(|| overflow(operator_id))?;
                if next == 0 {
                    e.remove();
                } else {
                    e.insert(next);
                }
            }
        }
        Ok(())
    }

    /// Whether nothing changed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The changed rows with their weights, in `RowValue` order.
    pub fn rows(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.rows.iter().map(|(r, &w)| (r.as_slice(), w))
    }

    /// The changed rows as columns of type `fields`, and their weights.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a row does not decode under `fields`.
    pub fn to_columns(&self, fields: &Fields) -> Result<(Vec<ArrayRef>, Vec<i64>)> {
        let rows: Vec<&[u8]> = self.rows.keys().map(Vec::as_slice).collect();
        let columns = decode_rows(fields, &rows).map_err(|e| internal(e.to_string()))?;
        Ok((columns, self.rows.values().copied().collect()))
    }

    /// The sum of the weights.
    fn total(&self) -> i128 {
        self.rows.values().map(|&w| i128::from(w)).sum()
    }
}

/// `KRISHIV_IVM_WEIGHT_OVERFLOW` for the loop.
fn overflow(operator_id: u32) -> KrishivError {
    KrishivIvmWeightOverflow {
        operator_id: operator_id.to_string(),
        state_name: LEVELS.to_owned(),
    }
    .into()
}

/// The recursive term of a loop, as the driver sees it.
pub trait LoopTerm {
    /// Whether a base table the term reads changed in this epoch: then every level with rows is run again.
    fn base_changed(&self) -> bool;

    /// The change of level `level + 1`, given the change `delta` of level `level` (it may be empty).
    ///
    /// # Errors
    /// Those of the term's operators.
    fn step(&mut self, level: u32, delta: &LoopDelta) -> Result<LoopDelta>;
}

/// The bounds of a recursion, as the batch loop reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopBounds {
    /// The most rounds after the anchor (`spark.sql.cteRecursionLevelLimit`, or the query's `MAX RECURSION LEVEL`).
    pub level: u32,
    /// The most rows of all levels (`spark.sql.cteRecursionRowLimit`).
    pub rows: u64,
}

/// `DeltaLoopOp`'s own state: how many rows each level has.
#[derive(Debug)]
pub struct LoopState {
    operator_id: u32,
    levels: Vec<u64>,
}

impl LoopState {
    /// The empty state of operator `operator_id`.
    #[must_use]
    pub fn new(operator_id: u32) -> Self {
        Self {
            operator_id,
            levels: Vec::new(),
        }
    }

    /// The state of operator `operator_id` whose levels have `levels` rows, the anchor's first.
    #[must_use]
    pub fn from_levels(operator_id: u32, levels: Vec<u64>) -> Self {
        Self {
            operator_id,
            levels,
        }
    }

    /// The number of rows of each level, up to the last one that has any.
    #[must_use]
    pub fn levels(&self) -> &[u64] {
        &self.levels
    }

    /// The change of the loop's result for the change `anchor` of its first level, consolidated.
    ///
    /// After an error the state and the term's are part way through the epoch and must be dropped, as a failed
    /// refresh does.
    ///
    /// # Errors
    /// `RECURSION_LEVEL_LIMIT_EXCEEDED` and `RECURSION_ROW_LIMIT_EXCEEDED` when the changed recursion passes
    /// `bounds`; those of the term; `KRISHIV_IVM_WEIGHT_OVERFLOW`; `KRISHIV_IVM_LATE_RETRACTION` when a level would have
    /// fewer than no rows (a change of rows the loop never had).
    pub fn refresh(
        &mut self,
        anchor: LoopDelta,
        term: &mut dyn LoopTerm,
        bounds: LoopBounds,
    ) -> Result<LoopDelta> {
        let mut epoch = self.begin(term.base_changed(), bounds);
        let mut delta = anchor;
        while let Some(level) = epoch.enter(&delta)? {
            delta = term.step(level, &delta)?;
        }
        epoch.finish()
    }

    /// An epoch whose levels the caller enters in order, when the recursive term cannot run as a [`LoopTerm`].
    /// `base_changed` is [`LoopTerm::base_changed`].
    pub fn begin(&mut self, base_changed: bool, bounds: LoopBounds) -> LoopEpoch<'_> {
        LoopEpoch {
            state: self,
            base_changed,
            bounds,
            below: 0,
            at: 0,
            out: LoopDelta::default(),
        }
    }
}

/// One epoch of a loop, entered level by level ([`LoopState::begin`]).
///
/// It changes the [`LoopState`] as it goes: after an error the state must be dropped.
#[derive(Debug)]
pub struct LoopEpoch<'a> {
    state: &'a mut LoopState,
    base_changed: bool,
    bounds: LoopBounds,
    /// The rows of the levels entered so far.
    below: u64,
    /// The next level.
    at: usize,
    out: LoopDelta,
}

impl LoopEpoch<'_> {
    /// Takes the change `delta` of the next level, the anchor's first. Returns that level, over whose change the term
    /// gives the next one's; `None` when neither it nor a level above it can change.
    ///
    /// # Errors
    /// Those of [`LoopState::refresh`], except the term's.
    pub fn enter(&mut self, delta: &LoopDelta) -> Result<Option<u32>> {
        let at = self.at;
        let old = self.state.levels.get(at).copied().unwrap_or(0);
        if delta.is_empty() && (old == 0 || !self.base_changed) {
            return Ok(None);
        }
        let rows = i128::from(old) + delta.total();
        if rows < 0 {
            // A level's count has no row that `warn_drop` could drop, so this is an error under every policy.
            return Err(KrishivIvmLateRetraction {
                operator_id: self.state.operator_id.to_string(),
                state_name: LEVELS.to_owned(),
            }
            .into());
        }
        let rows = u64::try_from(rows).map_err(|_| too_many_rows(self.bounds))?;
        match self.state.levels.get_mut(at) {
            Some(level) => *level = rows,
            None => self.state.levels.push(rows),
        }
        self.below = self
            .below
            .checked_add(rows)
            .ok_or_else(|| too_many_rows(self.bounds))?;
        let level = u32::try_from(at).unwrap_or(u32::MAX);
        // Checked level by level, so a new cycle stops here and not after its rows filled the memory.
        check(self.below, (rows > 0).then_some(level), self.bounds)?;
        for (row, weight) in delta.rows() {
            self.out.add(self.state.operator_id, row.to_vec(), weight)?;
        }
        self.at += 1;
        Ok(Some(level))
    }

    /// The change of the loop's result, after [`Self::enter`] gave `None`.
    ///
    /// # Errors
    /// The limits' errors, as in [`LoopState::refresh`].
    pub fn finish(self) -> Result<LoopDelta> {
        let levels = &mut self.state.levels;
        while levels.last() == Some(&0) {
            levels.pop();
        }
        // The levels above the last changed one count too, and the bounds may have been lowered since.
        let rows = levels
            .iter()
            .try_fold(0_u64, |n, &l| n.checked_add(l))
            .ok_or_else(|| too_many_rows(self.bounds))?;
        let last = levels.len().checked_sub(1);
        check(
            rows,
            last.map(|l| u32::try_from(l).unwrap_or(u32::MAX)),
            self.bounds,
        )?;
        Ok(self.out)
    }
}

/// The error of a loop with more rows than `bounds` allow, or than a `u64` counts.
fn too_many_rows(bounds: LoopBounds) -> KrishivError {
    RecursionRowLimitExceeded {
        row_limit: bounds.rows.to_string(),
    }
    .into()
}

/// The batch loop's checks: `rows` in all so far, and `level` with rows, which starts round `level + 1`.
fn check(rows: u64, level: Option<u32>, bounds: LoopBounds) -> Result<()> {
    if rows > bounds.rows {
        return Err(too_many_rows(bounds));
    }
    if level.is_some_and(|l| l >= bounds.level) {
        return Err(RecursionLevelLimitExceeded {
            level_limit: bounds.level.to_string(),
        }
        .into());
    }
    Ok(())
}

/// What an input of a join in the recursive term is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopSide {
    /// Rows derived from the loop: another set at every level.
    Loop,
    /// Rows of base tables only: the same at every level.
    Base,
}

/// The change of one input at one level: the key columns, the projected rows, one weight per row.
#[derive(Debug, Clone, Copy)]
pub struct SideRows<'a> {
    /// The key columns, in key order.
    pub keys: &'a [ArrayRef],
    /// The projected row.
    pub rows: &'a [ArrayRef],
    /// One weight per row.
    pub weights: &'a [i64],
}

/// One input's arrangement: `level (4 bytes, big-endian; a loop's only) ‖ norm(key) ‖ RowValue(row)` → weight.
#[derive(Debug)]
struct Side {
    kind: LoopSide,
    set: WeightedSet,
}

impl Side {
    /// The lookup prefix of `norm` at `level`.
    fn prefix(&self, level: u32, norm: &[u8]) -> Vec<u8> {
        let mut key = match self.kind {
            LoopSide::Loop => level.to_be_bytes().to_vec(),
            LoopSide::Base => Vec::new(),
        };
        key.extend_from_slice(norm);
        key
    }

    /// The `norm(key)` of a prepared entry's lookup prefix.
    fn norm<'a>(&self, prefix: &'a [u8]) -> &'a [u8] {
        match self.kind {
            LoopSide::Loop => prefix.get(size_of::<u32>()..).unwrap_or(&[]),
            LoopSide::Base => prefix,
        }
    }

    /// The rows of `delta`, each joined with this side's rows of its key at `level`; `delta_input` is the input
    /// `delta` belongs to, `from` its side.
    fn probe(
        &self,
        level: u32,
        delta: &PreparedDelta,
        from: &Side,
        delta_input: usize,
        out: &mut Vec<JoinedRow>,
    ) -> Result<()> {
        for (key, row, weight) in delta.rows() {
            let prefix = self.prefix(level, from.norm(key));
            for (stored, stored_weight) in self.set.probe(&prefix) {
                let mut rows = vec![row.to_vec(), stored.to_vec()];
                if delta_input == 1 {
                    rows.swap(0, 1);
                }
                let weight = weight
                    .checked_mul(stored_weight)
                    .ok_or_else(|| self.set.weight_overflow())?;
                out.push(JoinedRow { rows, weight });
            }
        }
        Ok(())
    }
}

/// An inner equi-join inside a recursive term, over the loop's rows on one side or on both.
///
/// An epoch is [`begin`](Self::begin) with the change of the base input, one [`step`](Self::step) per level in
/// order, then [`end`](Self::end). The base input takes its change before the first level, so a level is
/// `ΔL ⋈ B' + L ⋈ ΔB` with the level's old rows `L`: each new pair of rows meets exactly once.
#[derive(Debug)]
pub struct LoopJoin {
    encoder: NormKeyEncoder,
    keys: Vec<JoinKey>,
    sides: [Side; 2],
    /// The base input's change of the running epoch, already in its arrangement.
    base: PreparedDelta,
}

impl LoopJoin {
    /// The empty state of operator `operator_id`, joined on `keys`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a key type that is never a join key, or when no input reads the loop.
    pub fn new(operator_id: u32, keys: &[JoinKey], kinds: [LoopSide; 2]) -> Result<Self> {
        if kinds == [LoopSide::Base; 2] {
            return Err(internal(format!(
                "loop join {operator_id}: no input reads the loop"
            )));
        }
        let types: Vec<DataType> = keys.iter().map(|k| k.data_type.clone()).collect();
        let encoder = NormKeyEncoder::new(&types)?;
        let side = |input: usize, kind: LoopSide| {
            let base = match kind {
                LoopSide::Loop => format!("loop_{input}"),
                LoopSide::Base => format!("arr_{input}_0"),
            };
            Side {
                kind,
                set: WeightedSet::new(operator_id, encoder.state_name(&base)),
            }
        };
        let sides = [side(0, kinds[0]), side(1, kinds[1])];
        Ok(Self {
            encoder,
            keys: keys.to_vec(),
            sides,
            base: PreparedDelta::default(),
        })
    }

    /// The base input, if the join has one.
    fn base_input(&self) -> Option<usize> {
        self.sides.iter().position(|s| s.kind == LoopSide::Base)
    }

    /// Whether the base input changed in the running epoch.
    #[must_use]
    pub fn base_changed(&self) -> bool {
        !self.base.is_empty()
    }

    /// The state names of the two inputs' arrangements.
    #[must_use]
    pub fn state_names(&self) -> [&str; 2] {
        [
            self.sides[0].set.state_name(),
            self.sides[1].set.state_name(),
        ]
    }

    /// The number of rows stored for each input (distinct ones, over all levels).
    #[must_use]
    pub fn stored(&self) -> [usize; 2] {
        [
            self.sides[0].set.entries().count(),
            self.sides[1].set.entries().count(),
        ]
    }

    /// Starts an epoch with the change of the base input.
    ///
    /// # Errors
    /// The errors of a late retraction under `policy`, of a weight overflow and of a too large state key;
    /// `INTERNAL_ERROR` for columns that do not match the key, or when both inputs read the loop.
    pub fn begin(&mut self, base: &SideRows<'_>, policy: LateRetraction) -> Result<()> {
        let Some(input) = self.base_input() else {
            return Err(internal(
                "a loop join of the loop with itself has no base input".into(),
            ));
        };
        let delta = self.prepare(input, 0, base, policy)?;
        self.sides[input].set.integrate(&delta)?;
        self.base = delta;
        Ok(())
    }

    /// The change of the join at `level`, given the change of each input that reads the loop (`None` for the
    /// base input), not consolidated. A joined row holds input 0's row, then input 1's.
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` when a level would give up a row it does not have; the other errors of
    /// [`begin`](Self::begin).
    pub fn step(
        &mut self,
        level: u32,
        changes: [Option<&SideRows<'_>>; 2],
    ) -> Result<Vec<JoinedRow>> {
        let mut prepared = Vec::with_capacity(2);
        for (input, change) in changes.iter().enumerate() {
            prepared.push(match (self.sides[input].kind, change) {
                (LoopSide::Loop, Some(rows)) => {
                    Some(self.prepare(input, level, rows, LateRetraction::Error)?)
                }
                (LoopSide::Base, None) => None,
                _ => {
                    return Err(internal(format!(
                        "a loop join's level {level}: input {input} does not match its change"
                    )));
                }
            });
        }
        // The input that takes its change first: the base one took it in `begin`.
        let first = self.base_input().unwrap_or(1);
        let other = 1 - first;
        if let Some(delta) = &prepared[first] {
            self.sides[first].set.integrate(delta)?;
        }
        let first_delta = prepared[first].as_ref().unwrap_or(&self.base);
        let other_delta = prepared[other].as_ref().unwrap_or(&self.base);
        let mut out = Vec::new();
        let (a, b) = (&self.sides[first], &self.sides[other]);
        a.probe(level, other_delta, b, other, &mut out)?;
        b.probe(level, first_delta, a, first, &mut out)?;
        self.sides[other].set.integrate(other_delta)?;
        Ok(out)
    }

    /// Ends the epoch.
    pub fn end(&mut self) {
        self.base = PreparedDelta::default();
    }

    /// Consolidates the change of `input` at `level` and checks it against the state; a row with NULL in an `=`
    /// key joins nothing and is dropped.
    fn prepare(
        &self,
        input: usize,
        level: u32,
        change: &SideRows<'_>,
        policy: LateRetraction,
    ) -> Result<PreparedDelta> {
        let side = &self.sides[input];
        let num_rows = change.weights.len();
        let columns = || change.keys.iter().chain(change.rows);
        if change.keys.len() != self.keys.len() || columns().any(|c| c.len() != num_rows) {
            return Err(internal(format!(
                "state {}: {} key columns and rows of other lengths than {num_rows} weights",
                side.set.state_name(),
                change.keys.len()
            )));
        }
        let norm = self.encoder.encode(change.keys, num_rows)?;
        let mut delta = PreparedDelta::default();
        for (row, (key, &weight)) in norm.into_iter().zip(change.weights).enumerate() {
            let dropped = change
                .keys
                .iter()
                .zip(&self.keys)
                .any(|(c, k)| !k.null_safe && is_null_value(c.as_ref(), row));
            if dropped {
                delta.null_keys_dropped += 1;
                continue;
            }
            let prefix = side.prefix(level, &key);
            side.set.add(&mut delta, prefix, change.rows, row, weight)?;
        }
        side.set.check(&mut delta, policy)?;
        Ok(delta)
    }
}

#[cfg(test)]
mod tests;
