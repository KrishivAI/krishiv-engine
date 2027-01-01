// SPDX-License-Identifier: Apache-2.0
//! Which rows of a join input have a match: the part of an outer, semi or anti join that is not the inner join.
//!
//! A row `l` of the preserved side has a count, the summed weight of the other side's rows that match it. A semi
//! join shows `l` while the count is above zero ([`Keep::Matched`]). An anti join shows it while the count is zero
//! ([`Keep::Unmatched`]), and so does the NULL-padded part of an outer join: `LEFT OUTER` is the inner join plus
//! the unmatched left rows, `FULL OUTER` that plus the unmatched right rows. The change of an epoch is
//! `w' · shown(count') − w · shown(count)` for each row, `w` its weight in the preserved input.
//!
//! - Without a residual condition every row of a join key has the same count, which the other side's arrangement
//!   already holds: [`key_matches`] needs no state.
//! - With a residual condition the count differs per row, and [`MatchCounts`] keeps it: state `mc_<input>`,
//!   `norm(key) ‖ RowValue(row)` → count; an absent entry is a count of 0. [`candidate_pairs`] gives the pairs
//!   whose residual the caller evaluates, [`MatchCounts::apply`] the change and the counts to write.
//!
//! Both read the two arrangements as they were before the epoch, so they run before
//! [`delta_join`](super::arrangement::delta_join), which integrates the deltas. A row whose key has a NULL under `=`
//! matches nothing and is in no arrangement: [`Arrangement::null_key_rows`] returns those rows, and the caller
//! passes them on as unmatched. No state holds them, so a retraction of one that was never inserted is not noticed.

use std::collections::BTreeMap;

use arrow_array::{Array, ArrayRef, BooleanArray};

use super::arrangement::{Arrangement, JoinedRow};
use super::weighted::{PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::is_null_value;
use crate::rows::row_value::encode_row;

/// Which rows of the preserved side are shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// The rows with a match: a semi join.
    Matched,
    /// The rows without one: an anti join, and the NULL-padded rows of an outer join.
    Unmatched,
}

impl Keep {
    fn shows(self, count: i64) -> bool {
        match self {
            Self::Matched => count > 0,
            Self::Unmatched => count == 0,
        }
    }
}

/// A row of the preserved side alone, in the form [`joined_columns`](super::arrangement::joined_columns) decodes
/// with that one input.
fn alone(row: &[u8], weight: i64) -> JoinedRow {
    JoinedRow {
        rows: vec![row.to_vec()],
        weight,
    }
}

/// The changes of one join key: the preserved side's rows, and the summed weight of the other side's.
#[derive(Default)]
struct KeyChange<'a> {
    rows: Vec<(&'a [u8], i64)>,
    other: i64,
}

/// The change of the shown rows of `side` in an equi-join without a residual condition, in state-key order.
///
/// Both arrangements are read as they were before the deltas.
///
/// # Errors
/// `KRISHIV_IVM_WEIGHT_OVERFLOW` when a count or a weight leaves `i64`; `INTERNAL_ERROR` when a count is below zero.
pub fn key_matches(
    side: &Arrangement,
    side_delta: &PreparedDelta,
    other: &Arrangement,
    other_delta: &PreparedDelta,
    keep: Keep,
) -> Result<Vec<JoinedRow>> {
    let mut changes: BTreeMap<&[u8], KeyChange<'_>> = BTreeMap::new();
    for (norm, row, weight) in side_delta.rows() {
        changes.entry(norm).or_default().rows.push((row, weight));
    }
    for (norm, _, weight) in other_delta.rows() {
        let change = changes.entry(norm).or_default();
        change.other = change
            .other
            .checked_add(weight)
            .ok_or_else(|| other.weight_overflow())?;
    }
    let mut out = Vec::new();
    for (norm, change) in changes {
        let old = other
            .probe(norm)
            .try_fold(0_i64, |sum, (_, w)| sum.checked_add(w))
            .ok_or_else(|| other.weight_overflow())?;
        let new = old
            .checked_add(change.other)
            .ok_or_else(|| other.weight_overflow())?;
        if new < 0 {
            return Err(internal(format!(
                "arrangement {}: a join key has {new} rows after its changes",
                other.state_name()
            )));
        }
        match (keep.shows(old), keep.shows(new)) {
            (false, false) => {}
            (true, true) => out.extend(change.rows.iter().map(|&(row, w)| alone(row, w))),
            (true, false) => {
                for (row, w) in side.probe(norm) {
                    let gone = w.checked_neg().ok_or_else(|| side.weight_overflow())?;
                    out.push(alone(row, gone));
                }
            }
            (false, true) => {
                let mut rows: BTreeMap<&[u8], i64> = side.probe(norm).collect();
                for (row, w) in change.rows {
                    let total = rows.entry(row).or_insert(0);
                    *total = total.checked_add(w).ok_or_else(|| side.weight_overflow())?;
                }
                out.extend(
                    rows.into_iter()
                        .filter(|&(_, w)| w != 0)
                        .map(|(row, w)| alone(row, w)),
                );
            }
        }
    }
    Ok(out)
}

/// Pairs of equal keys whose residual condition decides the match counts of an epoch.
#[derive(Debug, Default)]
pub struct CandidatePairs {
    /// The pairs, their rows in input order; a pair's weight is the change it makes to the preserved row's count.
    pub pairs: Vec<JoinedRow>,
    /// For each pair the preserved row it counts for, an index into `owners`.
    owner_of: Vec<usize>,
    /// The preserved rows' state keys, with the length of their `norm` prefix.
    owners: Vec<(Vec<u8>, usize)>,
}

/// The pairs whose residual condition [`MatchCounts::apply`] needs: a new row of `side` with every row `other` holds
/// after the epoch, and each row `side` keeps with every changed row of `other`.
///
/// A new row never meets a row of `other` that left: the residual condition of such a pair could fail (an ANSI error)
/// where the batch answer has no such pair.
///
/// `side_index` is the place of `side` among the two inputs, 0 or 1. Both arrangements are read as they were before
/// the deltas.
///
/// # Errors
/// `KRISHIV_IVM_WEIGHT_OVERFLOW` when a weight leaves `i64`.
pub fn candidate_pairs(
    side: &Arrangement,
    side_delta: &PreparedDelta,
    other: &Arrangement,
    other_delta: &PreparedDelta,
    side_index: usize,
) -> Result<CandidatePairs> {
    // Per key: the rows present after the epoch, each with whether it is new.
    let mut keys: BTreeMap<&[u8], BTreeMap<&[u8], bool>> = BTreeMap::new();
    let mut changed: BTreeMap<&[u8], Vec<(&[u8], i64)>> = BTreeMap::new();
    for (norm, row, weight) in other_delta.rows() {
        changed.entry(norm).or_default().push((row, weight));
    }
    for &norm in changed.keys() {
        let rows = side.probe(norm).map(|(row, _)| (row, false)).collect();
        keys.insert(norm, rows);
    }
    for (norm, row, weight) in side_delta.rows() {
        let old = side.weight(&state_key(norm, row));
        let new = old
            .checked_add(weight)
            .ok_or_else(|| side.weight_overflow())?;
        let rows = keys.entry(norm).or_default();
        if new == 0 {
            rows.remove(row);
        } else if old == 0 {
            rows.insert(row, true);
        }
    }
    let mut out = CandidatePairs::default();
    for (norm, rows) in keys {
        let changes = changed.get(norm).map_or(&[][..], Vec::as_slice);
        let mut held: BTreeMap<&[u8], i64> = BTreeMap::new();
        if rows.values().any(|&is_new| is_new) {
            held.extend(other.probe(norm));
            for &(row, weight) in changes {
                let total = held.entry(row).or_insert(0);
                *total = total
                    .checked_add(weight)
                    .ok_or_else(|| other.weight_overflow())?;
            }
            held.retain(|_, weight| *weight != 0);
        }
        let held: Vec<(&[u8], i64)> = held.into_iter().collect();
        for (row, is_new) in rows {
            let owner = out.owners.len();
            let others = if is_new { held.as_slice() } else { changes };
            for &(other_row, weight) in others {
                let mut pair = vec![row.to_vec(), other_row.to_vec()];
                if side_index != 0 {
                    pair.reverse();
                }
                out.pairs.push(JoinedRow { rows: pair, weight });
                out.owner_of.push(owner);
            }
            out.owners.push((state_key(norm, row), norm.len()));
        }
    }
    Ok(out)
}

fn state_key(norm: &[u8], row: &[u8]) -> Vec<u8> {
    [norm, row].concat()
}

/// The match counts of one preserved input of a join with a residual condition.
#[derive(Debug)]
pub struct MatchCounts {
    set: WeightedSet,
}

impl MatchCounts {
    /// The empty counts of the rows `side` holds, `side` being input `input` of its join.
    pub fn new(side: &Arrangement, input: usize) -> Self {
        let name = side.encoder().state_name(&format!("mc_{input}"));
        Self {
            set: WeightedSet::new(side.operator_id(), name),
        }
    }

    /// The state's name.
    pub fn state_name(&self) -> &str {
        self.set.state_name()
    }

    /// Loads a stored count, as [`Arrangement::load_row`] a stored row.
    pub fn load(&mut self, state_key: Vec<u8>, count: i64) {
        self.set.load(state_key, count);
    }

    /// The counts, in state-key order.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.set.entries()
    }

    /// The count of the row with this state key.
    pub fn count(&self, state_key: &[u8]) -> i64 {
        self.set.weight(state_key)
    }

    /// The change of the shown rows of `side`, in state-key order, and the changes of the counts, which
    /// [`MatchCounts::integrate`] takes. `matched` is the residual condition over `candidates.pairs`; NULL is no
    /// match. `side` is read as it was before `side_delta`.
    ///
    /// # Errors
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when a count or a weight leaves `i64`; `INTERNAL_ERROR` when a count is below
    /// zero, a row without copies has a count, or `matched` has another length than the pairs.
    pub fn apply(
        &self,
        candidates: &CandidatePairs,
        matched: &BooleanArray,
        side: &Arrangement,
        side_delta: &PreparedDelta,
        keep: Keep,
    ) -> Result<(Vec<JoinedRow>, PreparedDelta)> {
        if matched.len() != candidates.pairs.len() {
            return Err(internal(format!(
                "state {}: {} residual results for {} pairs",
                self.state_name(),
                matched.len(),
                candidates.pairs.len()
            )));
        }
        // State key → (length of its norm prefix, change of the weight, change of the count).
        let mut rows: BTreeMap<&[u8], (usize, i64, i64)> = side_delta
            .entries
            .iter()
            .map(|(key, &(norm_len, weight))| (key.as_slice(), (norm_len, weight, 0)))
            .collect();
        for (at, (pair, &owner)) in candidates
            .pairs
            .iter()
            .zip(&candidates.owner_of)
            .enumerate()
        {
            if matched.is_null(at) || !matched.value(at) {
                continue;
            }
            let (key, norm_len) = candidates
                .owners
                .get(owner)
                .ok_or_else(|| internal("a candidate pair without its row".to_string()))?;
            let (_, _, count) = rows.entry(key).or_insert((*norm_len, 0, 0));
            *count = count
                .checked_add(pair.weight)
                .ok_or_else(|| self.set.weight_overflow())?;
        }
        let mut out = Vec::new();
        let mut counts = PreparedDelta::default();
        for (key, (norm_len, weight, count)) in rows {
            let old_weight = side.weight(key);
            let new_weight = old_weight
                .checked_add(weight)
                .ok_or_else(|| side.weight_overflow())?;
            let old_count = self.count(key);
            // The count of a row that leaves goes with it.
            let new_count = if new_weight == 0 {
                0
            } else {
                old_count
                    .checked_add(count)
                    .ok_or_else(|| self.set.weight_overflow())?
            };
            if new_count < 0 || (old_weight == 0 && old_count != 0) {
                return Err(internal(format!(
                    "state {}: a row of weight {old_weight} goes from {old_count} to {new_count} matches",
                    self.state_name()
                )));
            }
            let shown = |weight: i64, count: i64| if keep.shows(count) { weight } else { 0 };
            let change = shown(new_weight, new_count)
                .checked_sub(shown(old_weight, old_count))
                .ok_or_else(|| side.weight_overflow())?;
            if change != 0 {
                let row = key.get(norm_len..).ok_or_else(|| {
                    internal("a state key shorter than its norm prefix".to_string())
                })?;
                out.push(alone(row, change));
            }
            if new_count != old_count {
                // Neither is negative, so this cannot overflow.
                let change = new_count - old_count;
                counts.entries.insert(key.to_vec(), (norm_len, change));
            }
        }
        Ok((out, counts))
    }

    /// Adds the changes [`MatchCounts::apply`] returned; a count that reaches zero is deleted.
    ///
    /// # Errors
    /// As [`Arrangement::integrate`].
    pub fn integrate(&mut self, counts: &PreparedDelta) -> Result<()> {
        self.set.integrate(counts)
    }
}

impl Arrangement {
    /// The rows [`Arrangement::prepare`] leaves out, those with a NULL in a key column compared by `=`, each once
    /// with its summed weight. On the preserved side of a join they are unmatched rows.
    ///
    /// # Errors
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when a sum leaves `i64`; `INTERNAL_ERROR` for columns of other lengths or a row
    /// that cannot be encoded.
    pub fn null_key_rows(
        &self,
        keys: &[ArrayRef],
        rows: &[ArrayRef],
        weights: &[i64],
    ) -> Result<Vec<JoinedRow>> {
        if keys.len() != self.keys().len()
            || keys.iter().chain(rows).any(|c| c.len() != weights.len())
        {
            return Err(internal(format!(
                "arrangement {}: {} key columns and rows of other lengths than {} weights",
                self.state_name(),
                keys.len(),
                weights.len()
            )));
        }
        let mut out: BTreeMap<Vec<u8>, i64> = BTreeMap::new();
        for (row, &weight) in weights.iter().enumerate() {
            let null = keys
                .iter()
                .zip(self.keys())
                .any(|(c, k)| !k.null_safe && is_null_value(c.as_ref(), row));
            if !null {
                continue;
            }
            let mut encoded = Vec::new();
            encode_row(rows, row, &mut encoded).map_err(|e| internal(e.to_string()))?;
            let total = out.entry(encoded).or_insert(0);
            *total = total
                .checked_add(weight)
                .ok_or_else(|| self.weight_overflow())?;
        }
        Ok(out
            .into_iter()
            .filter(|&(_, w)| w != 0)
            .map(|(row, w)| alone(&row, w))
            .collect())
    }
}

#[cfg(test)]
mod tests;
