// SPDX-License-Identifier: Apache-2.0
//! The weighted multiset under the per-row IVM states (0.4 M1 design §3): a join arrangement's `arr_<i>_<k>`
//! ([`super::arrangement`]), `RecomputeGroupsOp`'s `groups` ([`super::recompute`]) and `TemporalFilterOp`'s
//! pending and live rows ([`super::temporal`]).
//!
//! A `WeightedSet` maps `norm(key) ‖ RowValue(row)` to an `i64` weight, an entry deleted when its weight
//! reaches zero. A Δ batch is consolidated per full state key into a [`PreparedDelta`] and checked against the
//! stored weights before anything is emitted or integrated (check before emit, §2 r5 F13, §3): a row whose
//! weight would go below zero is a late retraction, handled per `krishiv.ivm.lateRetraction`
//! ([`LateRetraction`]): `error` and `full_refresh` fail with `KRISHIV_IVM_LATE_RETRACTION` (the refresher maps
//! the class to a full refresh), `warn_drop` clamps the Δ to the stored weight (the entry is deleted) and counts
//! the excess. A weight sum past `i64` is `KRISHIV_IVM_WEIGHT_OVERFLOW`, so a prepared Δ always integrates.
//! Here the state is a `BTreeMap`, the test double of the S0 state handle the krishiv-stream operator wraps
//! after S1; every key is checked against [`MAX_STATE_KEY_BYTES`](crate::rows::norm_key::MAX_STATE_KEY_BYTES).

use std::collections::BTreeMap;
use std::ops::Bound;

use arrow_array::ArrayRef;
use krishiv_common::error::{KrishivError, KrishivIvmLateRetraction, KrishivIvmWeightOverflow};

use crate::error::{Result, internal};
use crate::rows::norm_key::{check_state_key_len, prefix_successor};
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

/// A Δ batch after a `prepare`: consolidated per full state key and checked against its state, so integrating
/// it cannot meet a late retraction.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PreparedDelta {
    /// Full state key → (length of its `norm(key)` prefix, non-zero weight).
    pub(super) entries: BTreeMap<Vec<u8>, (usize, i64)>,
    /// Rows dropped for a NULL in an `=` key column (a join arrangement only).
    pub(super) null_keys_dropped: u64,
    /// The weight `warn_drop` dropped from late retractions.
    pub(super) late_retractions_dropped: u64,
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

/// One per-row state: `norm(key) ‖ RowValue(row)` → weight.
#[derive(Debug)]
pub(super) struct WeightedSet {
    operator_id: u32,
    state_name: String,
    entries: BTreeMap<Vec<u8>, i64>,
}

impl WeightedSet {
    pub(super) fn new(operator_id: u32, state_name: String) -> Self {
        Self {
            operator_id,
            state_name,
            entries: BTreeMap::new(),
        }
    }

    pub(super) fn state_name(&self) -> &str {
        &self.state_name
    }

    pub(super) fn operator_id(&self) -> u32 {
        self.operator_id
    }

    /// The stored entries: (`norm(key)` ‖ `RowValue(row)`, weight), in key order.
    pub(super) fn entries(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.entries.iter().map(|(k, &w)| (k.as_slice(), w))
    }

    /// Takes a stored entry, `norm(key)` ‖ `RowValue(row)` and its weight, replacing any held one.
    pub(super) fn load(&mut self, state_key: Vec<u8>, weight: i64) {
        if weight != 0 {
            self.entries.insert(state_key, weight);
        }
    }

    /// The weight of a full state key, `0` when there is no entry.
    pub(super) fn weight(&self, state_key: &[u8]) -> i64 {
        self.entries.get(state_key).copied().unwrap_or(0)
    }

    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` for this state (ADR 0017 `Batch` update item 6).
    pub(super) fn weight_overflow(&self) -> KrishivError {
        KrishivIvmWeightOverflow {
            operator_id: self.operator_id.to_string(),
            state_name: self.state_name.clone(),
        }
        .into()
    }

    /// Adds row `row` of `rows` with `weight` under the lookup prefix `norm` to `delta` (a zero weight adds
    /// nothing).
    ///
    /// # Errors
    /// `KRISHIV_IVM_STATE_KEY_TOO_LARGE` for a state key past the cap; `KRISHIV_IVM_WEIGHT_OVERFLOW` when the Δ's
    /// weights for one state key leave `i64`; `INTERNAL_ERROR` for a row type with no `RowValue` encoding.
    pub(super) fn add(
        &self,
        delta: &mut PreparedDelta,
        norm: Vec<u8>,
        rows: &[ArrayRef],
        row: usize,
        weight: i64,
    ) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        let (prefix, mut full) = (norm.len(), norm);
        encode_row(rows, row, &mut full).map_err(|e| internal(e.to_string()))?;
        self.add_entry(delta, prefix, full, weight)
    }

    /// [`add`](Self::add) for a row that is already `RowValue v1`.
    ///
    /// # Errors
    /// `KRISHIV_IVM_STATE_KEY_TOO_LARGE` and `KRISHIV_IVM_WEIGHT_OVERFLOW`, as `add`.
    pub(super) fn add_encoded(
        &self,
        delta: &mut PreparedDelta,
        norm: Vec<u8>,
        row: &[u8],
        weight: i64,
    ) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        let (prefix, mut full) = (norm.len(), norm);
        full.extend_from_slice(row);
        self.add_entry(delta, prefix, full, weight)
    }

    /// Adds `weight` to the state key `full`, whose first `prefix` bytes are the lookup prefix.
    fn add_entry(
        &self,
        delta: &mut PreparedDelta,
        prefix: usize,
        full: Vec<u8>,
        weight: i64,
    ) -> Result<()> {
        check_state_key_len(full.len(), self.operator_id, &self.state_name)?;
        let entry = delta.entries.entry(full).or_insert((prefix, 0));
        entry.1 = entry
            .1
            .checked_add(weight)
            .ok_or_else(|| self.weight_overflow())?;
        Ok(())
    }

    /// Drops the entries that consolidated to zero, then checks every weight against the stored one (check
    /// before emit). A negative one that would go below zero is a late retraction; a sum past `i64` is
    /// `KRISHIV_IVM_WEIGHT_OVERFLOW`.
    ///
    /// # Errors
    /// `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh`; `KRISHIV_IVM_WEIGHT_OVERFLOW`.
    pub(super) fn check(&self, delta: &mut PreparedDelta, policy: LateRetraction) -> Result<()> {
        delta.entries.retain(|_, (_, w)| *w != 0);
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
    pub(super) fn integrate(&mut self, delta: &PreparedDelta) -> Result<()> {
        for (key, &(_, weight)) in &delta.entries {
            let stored = self.entries.get(key).copied().unwrap_or(0);
            let next = stored
                .checked_add(weight)
                .filter(|w| *w >= 0)
                .ok_or_else(|| {
                    internal(format!(
                        "state {}: weight {stored} + {weight} leaves the stored range",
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

    /// Removes and returns the entries whose key starts with `last` or sorts before it, in key order (the rows
    /// due at a time, [`super::temporal`]).
    pub(super) fn take_through(&mut self, last: &[u8]) -> BTreeMap<Vec<u8>, i64> {
        let rest = prefix_successor(last)
            .map(|end| self.entries.split_off(&end))
            .unwrap_or_default();
        std::mem::replace(&mut self.entries, rest)
    }

    /// Stores a key the state does not hold, with a positive weight.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key is already stored.
    pub(super) fn insert(&mut self, key: Vec<u8>, weight: i64) -> Result<()> {
        if self.entries.insert(key, weight).is_some() {
            return Err(internal(format!(
                "state {}: a moved row is already stored",
                self.state_name
            )));
        }
        Ok(())
    }

    /// The rows stored under `norm_key`, with their weights, in key order: one prefix range
    /// `[norm(k), succ(norm(k)))`.
    pub(super) fn probe<'a>(
        &'a self,
        norm_key: &'a [u8],
    ) -> impl Iterator<Item = (&'a [u8], i64)> + 'a {
        let end = prefix_successor(norm_key).map_or(Bound::Unbounded, Bound::Excluded);
        self.entries
            .range::<[u8], _>((Bound::Included(norm_key), end.as_ref().map(Vec::as_slice)))
            .map(move |(k, &w)| (k.get(norm_key.len()..).unwrap_or(&[]), w))
    }

    /// The entries whose full state key is at least `from` and below `to` (`None`: to the end), in key order.
    /// Empty when `to` is not above `from`.
    pub(super) fn range<'a>(
        &'a self,
        from: &[u8],
        to: Option<&[u8]>,
    ) -> impl DoubleEndedIterator<Item = (&'a [u8], i64)> + 'a {
        // `BTreeMap::range` panics on a start above its end.
        let end = match to {
            Some(to) => Bound::Excluded(to.max(from)),
            None => Bound::Unbounded,
        };
        self.entries
            .range::<[u8], _>((Bound::Included(from), end))
            .map(|(k, &w)| (k.as_slice(), w))
    }
}
