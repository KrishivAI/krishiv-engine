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
//! checks every weight against the stored one before anything is emitted or integrated: a row whose
//! weight would go below zero is a late retraction, handled per `krishiv.ivm.lateRetraction`
//! ([`LateRetraction`]): `error` and `full_refresh` fail with `KRISHIV_IVM_LATE_RETRACTION` (the refresher maps
//! the class to a full refresh), `warn_drop` clamps the Δ to the stored weight (the entry is deleted) and
//! counts the excess.
//!
//! **Terms (§2).** [`delta_join`] joins `n >= 2` inputs on one key tuple: for i = 1..n, `ΔRi` probes the
//! inputs `j < i` with this epoch's Δ integrated and `j > i` as they stood, then `ΔRi` is integrated (for n = 2:
//! `ΔL ⋈ R`, integrate ΔL, `L' ⋈ ΔR`, integrate ΔR). Each tuple of new rows meets exactly once, so the output
//! is `R1'⋈…⋈Rn' − R1⋈…⋈Rn`. Every Δ is checked before any term runs, so a late retraction leaves all
//! arrangements and the output untouched.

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

/// One joined row of a delta-join term: each input's `RowValue`, in input order, and the product weight.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct JoinedRow {
    /// Input `i`'s projected row at index `i`, `RowValue v1`, bit-exact.
    pub rows: Vec<Vec<u8>>,
    /// The joined row's weight, the product of the inputs' weights.
    pub weight: i64,
}

/// Whether two key tuples give the same `norm v1` bytes for equal keys: the same `=` / `<=>` edges, and types
/// equal but for nested nullability, field names and field metadata (none of which reaches the bytes; Spark
/// joins such keys without a cast, `sameType`). Collation is part of a string leaf's type, so it counts.
fn same_key_tuple(a: &[JoinKey], b: &[JoinKey]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.null_safe == y.null_safe && x.data_type.equals_structurally(&y.data_type, true)
        })
}

/// The delta join of one epoch over `n >= 2` inputs joined on one key tuple (§2): for i = 1..n in order, term
/// i is `ΔRi` probing every other input's arrangement, `j < i` with this epoch's Δ already integrated and
/// `j > i` as it stood, then `ΔRi` is integrated. Each tuple of new rows meets exactly once, so the output is
/// `R1'⋈…⋈Rn' − R1⋈…⋈Rn` (for n = 2: `ΔL ⋈ R`, then `L' ⋈ ΔR`). Every Δ was prepared against its input as
/// it stood, so none can be late here. The output is not consolidated: a tuple met by two terms appears twice.
///
/// `probe_order` is a permutation of the inputs (E06: smallest estimated fan-out first): term i probes the
/// others in that order and stops at the first with no row for the key. It changes the work, never the
/// output.
///
/// Every input must have the same key tuple: the same edges, and types equal but for nested nullability and
/// field names, which never reach the bytes (Spark joins such keys without a cast). `norm v1` bytes compare
/// raw, so an `int` key never equals a `bigint` one and a `<=>` side keeps NULL keys an `=` side drops (the
/// planner coerces the inputs to one type, and a key class with any `=` edge is `=` on every input, §2 r7).
///
/// # Errors
/// `INTERNAL_ERROR` when fewer than two inputs are given, the Δs or `probe_order` do not match the inputs,
/// the key tuples differ (all before anything is integrated), or a Δ was prepared against another state;
/// `KRISHIV_IVM_WEIGHT_OVERFLOW` (naming the probed arrangement) when a product weight leaves `i64`. The
/// arrangements are then left as the failing step found them (the epoch is aborted and its state discarded).
pub fn delta_join(
    inputs: &mut [&mut Arrangement],
    deltas: &[&PreparedDelta],
    probe_order: &[usize],
) -> Result<Vec<JoinedRow>> {
    let n = inputs.len();
    let names = || {
        inputs
            .iter()
            .map(|a| a.state_name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut seen = vec![false; n];
    let permutation = probe_order.len() == n
        && probe_order
            .iter()
            .all(|&j| j < n && !std::mem::replace(&mut seen[j], true));
    if n < 2 || deltas.len() != n || !permutation {
        return Err(internal(format!(
            "delta join of {}: {n} inputs, {} deltas, probe order {probe_order:?}",
            names(),
            deltas.len()
        )));
    }
    if let Some(other) = inputs
        .iter()
        .find(|a| !same_key_tuple(&inputs[0].keys, &a.keys))
    {
        return Err(internal(format!(
            "delta join of {}: the inputs' key tuples differ ({:?} and {:?})",
            names(),
            inputs[0].keys,
            other.keys
        )));
    }
    let mut out = Vec::new();
    for (i, delta) in deltas.iter().enumerate() {
        term(i, delta, inputs, probe_order, &mut out)?;
        inputs[i].integrate(delta)?;
    }
    Ok(out)
}

/// Term i: the Δ rows probe every other input by their `norm(key)` prefix, one range scan per input and
/// distinct key (the Δ is in key order, so rows of one key are adjacent; §3), and emit the cross product of
/// the matches.
fn term(
    i: usize,
    delta: &PreparedDelta,
    inputs: &[&mut Arrangement],
    probe_order: &[usize],
    out: &mut Vec<JoinedRow>,
) -> Result<()> {
    let others: Vec<usize> = probe_order.iter().copied().filter(|&j| j != i).collect();
    let mut probed: Option<&[u8]> = None;
    // Per other input (in `others` order), its rows under the probed key; empty when some input has none.
    let mut matches: Vec<Vec<(&[u8], i64)>> = Vec::new();
    for (key, row, weight) in delta.rows() {
        if probed != Some(key) {
            matches.clear();
            for &j in &others {
                let rows: Vec<_> = inputs[j].probe(key).collect();
                if rows.is_empty() {
                    matches.clear();
                    break;
                }
                matches.push(rows);
            }
            probed = Some(key);
        }
        if matches.is_empty() {
            continue;
        }
        // An odometer over the matches: `at[m]` indexes `matches[m]`.
        let mut at = vec![0_usize; matches.len()];
        loop {
            let mut rows = vec![Vec::new(); inputs.len()];
            rows[i] = row.to_vec();
            let mut product = weight;
            for (m, &j) in others.iter().enumerate() {
                let (stored, stored_weight) = matches[m][at[m]];
                product = product
                    .checked_mul(stored_weight)
                    .ok_or_else(|| inputs[j].weight_overflow())?;
                rows[j] = stored.to_vec();
            }
            out.push(JoinedRow {
                rows,
                weight: product,
            });
            let Some(m) = (0..at.len()).rev().find(|&m| at[m] + 1 < matches[m].len()) else {
                break;
            };
            at[m] += 1;
            at[m + 1..].fill(0);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
