// SPDX-License-Identifier: Apache-2.0
//! The state of `TemporalFilterOp` (0.4 ivm-time): rows that become visible, or stop being visible, because the
//! refresh time moved and not because their source changed. Pure: no state backend, no epochs.
//!
//! A filter that compares a column with the clock (`ts > now() - INTERVAL 1 HOUR`) is, for one row, an interval
//! of refresh times: the row is visible at `t` iff `from <= t < until`. The planner computes both bounds from the
//! row, in microseconds; this module never sees the predicate.
//!
//! - `temporal_pending.t1`: `enc(from) ‖ enc(until) ‖ RowValue(row)` → weight, the rows not visible yet;
//! - `temporal_live.t1`: `enc(until) ‖ RowValue(row)` → weight, the visible rows that will expire.
//!
//! `enc` is the big-endian `i64` with its sign bit flipped, so the rows due at `t` are one range at the front of
//! each state and a refresh costs the Δ plus the rows that cross a bound. A visible row that never expires
//! (`until` is `i64::MAX`) is not stored: it passes through, as in a filter without a clock.
//!
//! The bounds are a function of the row, so the columns given to [`TemporalRows::prepare`] must include every
//! column they were computed from: that is what sends a retraction to the state its insert went to.

use arrow_array::{Array, ArrayRef, Int64Array};

use super::recompute::OutputRow;
use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};

/// The bytes of one encoded time.
const TIME_BYTES: usize = 8;

/// `t` in an encoding whose byte order is the order of the times.
fn enc(t: i64) -> [u8; TIME_BYTES] {
    (t.cast_unsigned() ^ (1 << 63)).to_be_bytes()
}

/// A Δ batch checked against a [`TemporalRows`] for one refresh time.
#[derive(Debug, PartialEq, Eq)]
pub struct TemporalDelta {
    previous: Option<i64>,
    time: i64,
    pending: PreparedDelta,
    live: PreparedDelta,
    /// Visible rows that never expire.
    through: PreparedDelta,
}

impl TemporalDelta {
    /// The refresh time the Δ was prepared for.
    #[must_use]
    pub fn time(&self) -> i64 {
        self.time
    }

    /// The retracted weight `warn_drop` dropped (counted in `ivm_late_retractions_dropped`).
    #[must_use]
    pub fn late_retractions_dropped(&self) -> u64 {
        self.pending
            .late_retractions_dropped()
            .saturating_add(self.live.late_retractions_dropped())
    }
}

/// `TemporalFilterOp`'s state: the pending rows, the live rows and the time of the last refresh.
#[derive(Debug)]
pub struct TemporalRows {
    pending: WeightedSet,
    live: WeightedSet,
    last_time: Option<i64>,
}

impl TemporalRows {
    /// The empty state of operator `operator_id`.
    #[must_use]
    pub fn new(operator_id: u32) -> Self {
        Self {
            pending: WeightedSet::new(operator_id, "temporal_pending.t1".to_owned()),
            live: WeightedSet::new(operator_id, "temporal_live.t1".to_owned()),
            last_time: None,
        }
    }

    /// The state name of the rows not visible yet.
    #[must_use]
    pub fn pending_state_name(&self) -> &str {
        self.pending.state_name()
    }

    /// The state name of the visible rows that will expire.
    #[must_use]
    pub fn live_state_name(&self) -> &str {
        self.live.state_name()
    }

    /// The pending entries: (`enc(from)` ‖ `enc(until)` ‖ `RowValue(row)`, weight), in key order.
    pub fn pending(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.pending.entries()
    }

    /// The live entries: (`enc(until)` ‖ `RowValue(row)`, weight), in key order.
    pub fn live(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.live.entries()
    }

    /// The time of the last refresh applied, `None` before the first.
    #[must_use]
    pub fn last_time(&self) -> Option<i64> {
        self.last_time
    }

    /// Consolidates a Δ batch for a refresh at `time` and checks it against the state (check before emit).
    ///
    /// `from` and `until` hold one bound per row; `None` means that side has no bound. A row with a NULL bound
    /// (the comparison is NULL) or an empty interval is never visible and is dropped. So is a row whose `until`
    /// has passed: its state entry, if any, expires in this refresh, so its retraction is not late. A retraction of
    /// a row that never expires is not checked, as in any filter without state.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a `time` before the last refresh or inputs of different lengths; otherwise as
    /// [`LateRetraction`] describes, with `KRISHIV_IVM_WEIGHT_OVERFLOW` and `KRISHIV_IVM_STATE_KEY_TOO_LARGE`.
    /// The state is unchanged on every error.
    pub fn prepare(
        &self,
        time: i64,
        from: Option<&Int64Array>,
        until: Option<&Int64Array>,
        columns: &[ArrayRef],
        weights: &[i64],
        policy: LateRetraction,
    ) -> Result<TemporalDelta> {
        if let Some(last) = self.last_time
            && time < last
        {
            return Err(internal(format!(
                "temporal filter: refresh time {time} is before the last refresh at {last}"
            )));
        }
        let lengths = columns
            .iter()
            .map(Array::len)
            .chain([from, until].into_iter().flatten().map(Array::len));
        for len in lengths {
            if len != weights.len() {
                return Err(internal(format!(
                    "temporal filter: a column of {len} rows with {} weights",
                    weights.len()
                )));
            }
        }
        let mut delta = TemporalDelta {
            previous: self.last_time,
            time,
            pending: PreparedDelta::default(),
            live: PreparedDelta::default(),
            through: PreparedDelta::default(),
        };
        // Before the first refresh nothing is visible, so every row with a lower bound starts as pending.
        let seen = self.last_time.unwrap_or(i64::MIN);
        for (row, &weight) in weights.iter().enumerate() {
            let (Some(from), Some(until)) =
                (bound(from, row, i64::MIN), bound(until, row, i64::MAX))
            else {
                continue;
            };
            if until != i64::MAX && (until <= from || until <= time) {
                continue;
            }
            if from > seen {
                let mut key = Vec::with_capacity(2 * TIME_BYTES);
                key.extend_from_slice(&enc(from));
                key.extend_from_slice(&enc(until));
                self.pending
                    .add(&mut delta.pending, key, columns, row, weight)?;
            } else if until == i64::MAX {
                self.live
                    .add(&mut delta.through, Vec::new(), columns, row, weight)?;
            } else {
                self.live
                    .add(&mut delta.live, enc(until).to_vec(), columns, row, weight)?;
            }
        }
        self.pending.check(&mut delta.pending, policy)?;
        self.live.check(&mut delta.live, policy)?;
        delta.through.entries.retain(|_, (_, w)| *w != 0);
        Ok(delta)
    }

    /// Integrates a prepared Δ, moves the state to its time and returns the change of the visible rows as
    /// `RowValue(row)` with its weight: first the rows that expired, then those that became visible, then the Δ
    /// of rows that already were. No row is in two of the three.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state (the epoch is aborted and its state discarded).
    pub fn apply(&mut self, delta: &TemporalDelta) -> Result<Vec<OutputRow>> {
        if delta.previous != self.last_time {
            return Err(internal(format!(
                "temporal filter: a change prepared after the refresh at {:?} applied after {:?}",
                delta.previous, self.last_time
            )));
        }
        self.pending.integrate(&delta.pending)?;
        self.live.integrate(&delta.live)?;
        let now = enc(delta.time);
        let mut output = Vec::new();
        for (key, weight) in self.live.take_through(&now) {
            // A stored weight is positive, so its negation cannot overflow.
            output.push(OutputRow {
                row: tail(&key, TIME_BYTES)?.to_vec(),
                weight: -weight,
            });
        }
        for (key, weight) in self.pending.take_through(&now) {
            let live_key = tail(&key, TIME_BYTES)?;
            let row = tail(live_key, TIME_BYTES)?;
            // Both bounds passed since the last refresh: the row was never visible at a refresh.
            let open = live_key.starts_with(&enc(i64::MAX));
            if !open && (live_key.starts_with(&now) || live_key < now.as_slice()) {
                continue;
            }
            output.push(OutputRow {
                row: row.to_vec(),
                weight,
            });
            if !open {
                self.live.insert(live_key.to_vec(), weight)?;
            }
        }
        for (_, row, weight) in delta.live.rows().chain(delta.through.rows()) {
            output.push(OutputRow {
                row: row.to_vec(),
                weight,
            });
        }
        self.last_time = Some(delta.time);
        Ok(output)
    }
}

/// The bound of `row`: `open` without a bound column, `None` for NULL.
fn bound(bounds: Option<&Int64Array>, row: usize, open: i64) -> Option<i64> {
    match bounds {
        None => Some(open),
        Some(b) => b.is_valid(row).then(|| b.value(row)),
    }
}

/// `key` without its first `n` bytes.
fn tail(key: &[u8], n: usize) -> Result<&[u8]> {
    key.get(n..)
        .ok_or_else(|| internal("temporal filter: a state key shorter than its times".to_owned()))
}

#[cfg(test)]
mod tests;
