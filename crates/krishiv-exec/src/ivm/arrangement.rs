// SPDX-License-Identifier: Apache-2.0
//! The join arrangement of `DeltaJoinOp` and the 2-way delta-join terms over two of them (0.4 M1 design §2
//! "Delta join", §3 `ArrangeOp`; engine commit 6a, pure: no state backend, no epochs).
//!
//! An [`Arrangement`] is one input of a join under one key tuple (state `arr_<i>_<k>`): a weighted multiset of
//! the input's projected rows, keyed `norm(join key) ‖ RowValue(projected row)` with an `i64` weight, an entry
//! deleted when its weight reaches zero. The key part is `norm v1` ([`crate::rows::norm_key`]: collation keys,
//! floats normalized), so join equality is Spark's; the row part is the row **bit-exact** (a join emits its
//! children's rows: `-0.0` and NaN payloads stay). Here the state is a `BTreeMap`, the test double of the S0
//! state handle the krishiv-stream operator wraps after S1; every key is checked against
//! [`MAX_STATE_KEY_BYTES`](crate::rows::norm_key::MAX_STATE_KEY_BYTES).
//!
//! **NULL keys (§2 r6 R4, r7 nit).** A row with a NULL in any `=` key column is dropped before it is arranged,
//! probed or routed, and so is its retraction: never a late retraction. A `<=>` column keeps NULL as a key value.
//! A key class that mixes `=` and `<=>` edges is `=` on every input: the caller passes it so.
//!
//! **Check before emit (§2 r5 F13, §3).** [`Arrangement::prepare`] consolidates a Δ batch per full key and
//! checks each negative weight against the stored one before anything is emitted or integrated: a row whose
//! weight would go below zero is a late retraction, handled per `krishiv.ivm.lateRetraction`
//! ([`LateRetraction`]): `error` and `full_refresh` fail with `KRISHIV_IVM_LATE_RETRACTION` (the refresher maps
//! the class to a full refresh), `warn_drop` clamps the Δ to the stored weight (the entry is deleted) and
//! counts the excess.
//!
//! **Terms (§2).** [`delta_join`] evaluates `ΔL ⋈ R` (R as it stood), integrates ΔL, then `L' ⋈ ΔR`, then
//! integrates ΔR: each pair of new rows meets exactly once, so the output is `L'⋈R' − L⋈R`. Both Δs are checked
//! before either term runs, so a late retraction leaves both arrangements and the output untouched.

use std::collections::BTreeMap;
use std::ops::Bound;

use arrow_array::{Array, ArrayRef};
use krishiv_common::error::{KrishivError, KrishivIvmLateRetraction, KrishivIvmWeightOverflow};
use krishiv_types::DataType;

use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, check_state_key_len, is_null_value, prefix_successor};
use crate::rows::row_value::encode_row;

/// `krishiv.ivm.lateRetraction`: what a refresh does with a retraction its state does not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LateRetraction {
    /// Drop the late part, warn and count it (`ivm_late_retractions_dropped`).
    WarnDrop,
    /// Fail with `KRISHIV_IVM_LATE_RETRACTION` (the default).
    Error,
    /// Fail with `KRISHIV_IVM_LATE_RETRACTION`; the refresher then refreshes in full
    /// (`late_retraction_full_refresh`).
    FullRefresh,
}

impl LateRetraction {
    /// The value of the config key, as the registry stores it (lower case).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a value the registry does not accept.
    pub fn from_config(value: &str) -> Result<Self> {
        match value {
            "warn_drop" => Ok(Self::WarnDrop),
            "error" => Ok(Self::Error),
            "full_refresh" => Ok(Self::FullRefresh),
            other => Err(internal(format!(
                "krishiv.ivm.lateRetraction value {other:?} is not one the registry accepts"
            ))),
        }
    }
}

/// One equi-join key column: its type and whether its edge is `<=>` (NULL is a key value) or `=` (a NULL drops
/// the row).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKey {
    /// The key column's Spark type.
    pub data_type: DataType,
    /// `true` for `<=>`; a key class with any `=` edge is `false` on every input.
    pub null_safe: bool,
}

/// A Δ batch after [`Arrangement::prepare`]: consolidated per full state key, NULL `=` keys dropped, checked
/// against the arrangement, so [`Arrangement::integrate`] cannot meet a late retraction.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PreparedDelta {
    /// Full state key → (length of its `norm(key)` prefix, non-zero weight).
    entries: BTreeMap<Vec<u8>, (usize, i64)>,
    /// Rows dropped for a NULL in an `=` key column.
    null_keys_dropped: u64,
    /// The weight `warn_drop` dropped from late retractions.
    late_retractions_dropped: u64,
}

impl PreparedDelta {
    /// Rows dropped for a NULL `=` key.
    #[must_use]
    pub fn null_keys_dropped(&self) -> u64 {
        self.null_keys_dropped
    }

    /// The retracted weight `warn_drop` dropped (counted in `ivm_late_retractions_dropped`).
    #[must_use]
    pub fn late_retractions_dropped(&self) -> u64 {
        self.late_retractions_dropped
    }

    /// Whether no row is left to integrate or probe.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entries as (`norm(key)`, `RowValue(row)`, weight), in state-key order.
    pub fn rows(&self) -> impl Iterator<Item = (&[u8], &[u8], i64)> {
        self.entries
            .iter()
            .map(|(k, &(n, w))| (k.get(..n).unwrap_or(&[]), k.get(n..).unwrap_or(&[]), w))
    }
}

/// One input's arrangement under one key tuple (state `arr_<i>_<k>`).
#[derive(Debug)]
pub struct Arrangement {
    operator_id: u32,
    state_name: String,
    encoder: NormKeyEncoder,
    keys: Vec<JoinKey>,
    entries: BTreeMap<Vec<u8>, i64>,
}

impl Arrangement {
    /// The arrangement of input `input` under key tuple `key_index` of operator `operator_id`: state name
    /// `arr_<input>_<key_index>.k1`, with `.c1` when a key string is collated.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a key type that is never a join key.
    pub fn new(operator_id: u32, input: usize, key_index: usize, keys: &[JoinKey]) -> Result<Self> {
        let types: Vec<DataType> = keys.iter().map(|k| k.data_type.clone()).collect();
        let encoder = NormKeyEncoder::new(&types)?;
        let state_name = encoder.state_name(&format!("arr_{input}_{key_index}"));
        Ok(Self {
            operator_id,
            state_name,
            encoder,
            keys: keys.to_vec(),
            entries: BTreeMap::new(),
        })
    }

    /// The state name.
    #[must_use]
    pub fn state_name(&self) -> &str {
        &self.state_name
    }

    /// The key tuple: each column's type and `=` / `<=>` edge.
    #[must_use]
    pub fn keys(&self) -> &[JoinKey] {
        &self.keys
    }

    /// The stored entries: (`norm(key)` ‖ `RowValue(row)`, weight), in key order.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.entries.iter().map(|(k, &w)| (k.as_slice(), w))
    }

    /// Consolidates a Δ batch (`keys` the key columns, `rows` the projected row, one weight per row) and checks
    /// it against this arrangement (check before emit).
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh` when a row's weight would go below zero;
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` when the Δ's weights for one row, or that sum plus the stored weight,
    /// leave `i64`; `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for a state key past the cap; `INTERNAL_ERROR` when the
    /// columns do not match the key types or the weights, or a row type has no `RowValue` encoding. The
    /// arrangement is unchanged on every error.
    pub fn prepare(
        &self,
        keys: &[ArrayRef],
        rows: &[ArrayRef],
        weights: &[i64],
        policy: LateRetraction,
    ) -> Result<PreparedDelta> {
        let num_rows = weights.len();
        if keys.len() != self.keys.len() || keys.iter().chain(rows).any(|c| c.len() != num_rows) {
            return Err(internal(format!(
                "arrangement {}: {} key columns and rows of other lengths than {num_rows} weights",
                self.state_name,
                keys.len()
            )));
        }
        let norm = self.encoder.encode(keys, num_rows)?;
        let mut delta = PreparedDelta::default();
        for (row, (key, &weight)) in norm.into_iter().zip(weights).enumerate() {
            let null_dropped = keys
                .iter()
                .zip(&self.keys)
                .any(|(c, k)| !k.null_safe && is_null_value(c.as_ref(), row));
            if null_dropped {
                delta.null_keys_dropped += 1;
                continue;
            }
            if weight == 0 {
                continue;
            }
            let prefix = key.len();
            let mut full = key;
            encode_row(rows, row, &mut full).map_err(|e| internal(e.to_string()))?;
            check_state_key_len(full.len(), self.operator_id, &self.state_name)?;
            let entry = delta.entries.entry(full).or_insert((prefix, 0));
            entry.1 = entry
                .1
                .checked_add(weight)
                .ok_or_else(|| self.weight_overflow())?;
        }
        delta.entries.retain(|_, (_, w)| *w != 0);
        self.check(&mut delta, policy)?;
        Ok(delta)
    }

    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` for this arrangement (ADR 0017 `Batch` update item 6).
    fn weight_overflow(&self) -> KrishivError {
        KrishivIvmWeightOverflow {
            operator_id: self.operator_id.to_string(),
            state_name: self.state_name.clone(),
        }
        .into()
    }

    /// Check before emit: every weight against the stored one. A negative one that would go below zero is a
    /// late retraction; a sum past `i64` is `KRISHIV_IVM_WEIGHT_OVERFLOW`, so a prepared Δ always integrates.
    fn check(&self, delta: &mut PreparedDelta, policy: LateRetraction) -> Result<()> {
        let mut dropped: u64 = 0;
        for (key, (_, weight)) in &mut delta.entries {
            let stored = self.entries.get(key).copied().unwrap_or(0);
            match stored.checked_add(*weight) {
                Some(w) if w >= 0 => continue,
                // Positive past `i64::MAX` (a negative weight cannot overflow upward from `stored >= 0`).
                None if *weight > 0 => return Err(self.weight_overflow()),
                _ => {}
            }
            if policy != LateRetraction::WarnDrop {
                return Err(KrishivError::from(KrishivIvmLateRetraction {
                    operator_id: self.operator_id.to_string(),
                    state_name: self.state_name.clone(),
                }));
            }
            // `stored + weight < 0` with `stored >= 0`: the excess is `-(stored + weight)`, at most |weight|.
            dropped = dropped.saturating_add(weight.unsigned_abs() - stored.unsigned_abs());
            *weight = -stored;
        }
        delta.entries.retain(|_, (_, w)| *w != 0);
        delta.late_retractions_dropped = dropped;
        if dropped > 0 {
            tracing::warn!(
                operator_id = self.operator_id,
                state_name = %self.state_name,
                dropped,
                "incremental refresh dropped late retractions (krishiv.ivm.lateRetraction = warn_drop)"
            );
        }
        Ok(())
    }

    /// Adds a checked Δ to the stored weights; an entry whose weight reaches zero is deleted.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a weight overflows `i64` or goes below zero (a Δ prepared against another state).
    pub fn integrate(&mut self, delta: &PreparedDelta) -> Result<()> {
        for (key, &(_, weight)) in &delta.entries {
            let stored = self.entries.get(key).copied().unwrap_or(0);
            let next = stored
                .checked_add(weight)
                .filter(|w| *w >= 0)
                .ok_or_else(|| {
                    internal(format!(
                        "arrangement {}: weight {stored} + {weight} leaves the stored range",
                        self.state_name
                    ))
                })?;
            if next == 0 {
                self.entries.remove(key);
            } else {
                self.entries.insert(key.clone(), next);
            }
        }
        Ok(())
    }

    /// The rows stored under `norm_key`, with their weights: one prefix range `[norm(k), succ(norm(k)))`.
    pub fn probe<'a>(&'a self, norm_key: &'a [u8]) -> impl Iterator<Item = (&'a [u8], i64)> + 'a {
        let end = prefix_successor(norm_key).map_or(Bound::Unbounded, Bound::Excluded);
        self.entries
            .range::<[u8], _>((Bound::Included(norm_key), end.as_ref().map(Vec::as_slice)))
            .map(move |(k, &w)| (k.get(norm_key.len()..).unwrap_or(&[]), w))
    }
}

/// One joined row of a delta-join term: the left and right `RowValue`s and the product weight.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct JoinedRow {
    /// The left input's projected row, `RowValue v1`, bit-exact.
    pub left: Vec<u8>,
    /// The right input's projected row, `RowValue v1`, bit-exact.
    pub right: Vec<u8>,
    /// The joined row's weight, `w_left * w_right`.
    pub weight: i64,
}

/// The 2-way delta join of one epoch (§2): `ΔL ⋈ R`, integrate ΔL, `L' ⋈ ΔR`, integrate ΔR. Both Δs were
/// prepared against `left` and `right` as they stand, so neither can be late here. The output is not
/// consolidated: a pair met by both terms appears twice.
///
/// The two sides must have the same key tuple: `norm v1` bytes compare raw, so an `int` key never equals a
/// `bigint` one and a `<=>` side keeps NULL keys an `=` side drops (the planner coerces both sides to one type,
/// and a key class with any `=` edge is `=` on every input, §2 r7).
///
/// # Errors
/// `INTERNAL_ERROR` when the sides' key types or `=` / `<=>` edges differ (before anything is integrated) or a
/// Δ was prepared against another state; `KRISHIV_IVM_WEIGHT_OVERFLOW` (naming the probed arrangement) when a
/// product weight `w_left * w_right` leaves `i64`. The arrangements are then left as the failing step found
/// them (the epoch is aborted and its state discarded).
pub fn delta_join(
    left: &mut Arrangement,
    right: &mut Arrangement,
    delta_left: &PreparedDelta,
    delta_right: &PreparedDelta,
) -> Result<Vec<JoinedRow>> {
    if left.keys != right.keys {
        return Err(internal(format!(
            "delta join of {} and {}: the sides' key tuples differ ({:?} and {:?})",
            left.state_name, right.state_name, left.keys, right.keys
        )));
    }
    let mut out = Vec::new();
    term(delta_left, right, &mut out, |d, s, w| (d, s, w))?;
    left.integrate(delta_left)?;
    term(delta_right, left, &mut out, |d, s, w| (s, d, w))?;
    right.integrate(delta_right)?;
    Ok(out)
}

/// One term: the Δ rows probe `other` by their `norm(key)` prefix, one range scan per distinct key (the Δ is in
/// key order, so rows of one key are adjacent; §3); `order` places the Δ row and the stored row on their sides.
fn term(
    delta: &PreparedDelta,
    other: &Arrangement,
    out: &mut Vec<JoinedRow>,
    order: impl for<'a> Fn(&'a [u8], &'a [u8], i64) -> (&'a [u8], &'a [u8], i64),
) -> Result<()> {
    let mut probed: Option<&[u8]> = None;
    let mut matches: Vec<(&[u8], i64)> = Vec::new();
    for (key, row, weight) in delta.rows() {
        if probed != Some(key) {
            matches.clear();
            matches.extend(other.probe(key));
            probed = Some(key);
        }
        for &(stored, stored_weight) in &matches {
            let product = weight
                .checked_mul(stored_weight)
                .ok_or_else(|| other.weight_overflow())?;
            let (left, right, weight) = order(row, stored, product);
            out.push(JoinedRow {
                left: left.to_vec(),
                right: right.to_vec(),
                weight,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
