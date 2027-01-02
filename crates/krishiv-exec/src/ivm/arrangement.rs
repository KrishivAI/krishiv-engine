// SPDX-License-Identifier: Apache-2.0
//! The join arrangement of `DeltaJoinOp` and the n-way delta-join terms over `n >= 2` of them on one key tuple
//! (0.4 M1 design §2 "Delta join", §3 `ArrangeOp`; engine commits 6a and 6b, pure: no state backend, no epochs).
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
//! **Check before emit (§2 r5 F13, §3; the shared [`super::weighted`] multiset).** [`Arrangement::prepare`]
//! consolidates a Δ batch per full key and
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
//!
//! **Chains (§2, commit 6c).** An n-way join over more than one key class is a chain of 2-way delta joins:
//! [`joined_columns`] turns a link's output into columns (each input's projected row, in input order) with its
//! weights, and link m arranges that batch under its own key (its [`Arrangement::prepare`] consolidates equal
//! rows), so each link's intermediate result is materialized once, in the next link's left arrangement.

use arrow_array::ArrayRef;
use arrow_schema::Fields;
use krishiv_common::error::KrishivError;
use krishiv_types::DataType;

use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, is_null_value};
use crate::rows::row_value::{RowValueError, decode_rows};

/// One equi-join key column: its type and whether its edge is `<=>` (NULL is a key value) or `=` (a NULL drops
/// the row).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKey {
    /// The key column's Spark type.
    pub data_type: DataType,
    /// `true` for `<=>`; a key class with any `=` edge is `false` on every input.
    pub null_safe: bool,
}

/// One input's arrangement under one key tuple (state `arr_<i>_<k>`).
#[derive(Debug)]
pub struct Arrangement {
    encoder: NormKeyEncoder,
    keys: Vec<JoinKey>,
    set: WeightedSet,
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
            encoder,
            keys: keys.to_vec(),
            set: WeightedSet::new(operator_id, state_name),
        })
    }

    /// The state name.
    #[must_use]
    pub fn state_name(&self) -> &str {
        self.set.state_name()
    }

    /// The key tuple: each column's type and `=` / `<=>` edge.
    #[must_use]
    pub fn keys(&self) -> &[JoinKey] {
        &self.keys
    }

    /// The key encoder, for the `norm(key)` of the keys to load.
    #[must_use]
    pub fn encoder(&self) -> &NormKeyEncoder {
        &self.encoder
    }

    /// Takes a stored entry: `norm(key)` ‖ `RowValue(row)` and its weight.
    pub fn load_row(&mut self, state_key: Vec<u8>, weight: i64) {
        self.set.load(state_key, weight);
    }

    /// The weight of an entry after [`Self::integrate`]; `0` when it left.
    #[must_use]
    pub fn weight(&self, state_key: &[u8]) -> i64 {
        self.set.weight(state_key)
    }

    /// The stored entries: (`norm(key)` ‖ `RowValue(row)`, weight), in key order.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], i64)> {
        self.set.entries()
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
                self.state_name(),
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
            self.set.add(&mut delta, key, rows, row, weight)?;
        }
        self.set.check(&mut delta, policy)?;
        Ok(delta)
    }

    /// The operator the state belongs to.
    #[must_use]
    pub fn operator_id(&self) -> u32 {
        self.set.operator_id()
    }

    /// `KRISHIV_IVM_WEIGHT_OVERFLOW` for this arrangement.
    #[must_use]
    pub fn weight_overflow(&self) -> KrishivError {
        self.set.weight_overflow()
    }

    /// Adds a checked Δ to the stored weights; an entry whose weight reaches zero is deleted.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a weight overflows `i64` or goes below zero (a Δ prepared against another state).
    pub fn integrate(&mut self, delta: &PreparedDelta) -> Result<()> {
        self.set.integrate(delta)
    }

    /// The rows stored under `norm_key`, with their weights: one prefix range `[norm(k), succ(norm(k)))`.
    pub fn probe<'a>(&'a self, norm_key: &'a [u8]) -> impl Iterator<Item = (&'a [u8], i64)> + 'a {
        self.set.probe(norm_key)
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
/// it stood, so none can be late here.
///
/// The output has every joined row once, with its net weight, and none of weight zero. Two terms can meet one
/// tuple with opposite weights (a row inserted on one side while its match on the other is deleted), and a
/// condition or an expression above the join must not see a pair that neither snapshot has: in ANSI mode it could
/// raise an error the batch answer does not.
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
/// `KRISHIV_IVM_WEIGHT_OVERFLOW` (naming the probed arrangement) when a product or net weight leaves `i64`. The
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
            .map(|a| a.state_name())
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
    // One term never meets a tuple twice: its delta and the arrangements hold each row once.
    if deltas.iter().filter(|d| d.rows().next().is_some()).count() > 1 {
        out = net_rows(out).ok_or_else(|| inputs[0].weight_overflow())?;
    }
    Ok(out)
}

/// `rows` with the weights of equal rows added up and the rows of net weight zero left out; `None` when a net
/// weight leaves `i64`.
fn net_rows(mut rows: Vec<JoinedRow>) -> Option<Vec<JoinedRow>> {
    rows.sort_unstable();
    let mut net: Vec<JoinedRow> = Vec::with_capacity(rows.len());
    let mut total = 0_i128;
    for row in rows {
        match net.last_mut() {
            Some(last) if last.rows == row.rows => total += i128::from(row.weight),
            last => {
                if let Some(last) = last {
                    last.weight = i64::try_from(total).ok()?;
                }
                total = i128::from(row.weight);
                net.push(row);
            }
        }
    }
    if let Some(last) = net.last_mut() {
        last.weight = i64::try_from(total).ok()?;
    }
    net.retain(|row| row.weight != 0);
    Some(net)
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

/// The output of delta-join terms as columns (§2 "Chains"): input 0's projected fields, then input 1's, and so
/// on, one row per [`JoinedRow`] in order, and the joined rows' weights. A chain link's output is this batch:
/// the next link arranges it, the last link's goes to the sink. `fields[i]` is input i's projected row type,
/// the type its `RowValue`s were encoded with. `key_group` is the key group the rows were probed under (the
/// operator decodes one key group's output at a time); it only names a corrupt value.
///
/// # Errors
/// `KRISHIV_IVM_STATE_CORRUPT` naming input i's arrangement when one of input i's `RowValue`s does not decode
/// under `fields[i]` (in term i that row is the epoch's Δ row, which input i's arrangement holds after the term);
/// `INTERNAL_ERROR` when `fields` or a joined row's rows do not match `inputs`, or when `fields[i]` has a type
/// with no `RowValue` encoding (no stored row can have it: a caller bug, not corrupt state).
pub fn joined_columns(
    rows: &[JoinedRow],
    inputs: &[&Arrangement],
    fields: &[Fields],
    key_group: u16,
) -> Result<(Vec<ArrayRef>, Vec<i64>)> {
    if fields.len() != inputs.len() || rows.iter().any(|r| r.rows.len() != inputs.len()) {
        return Err(internal(format!(
            "joined rows of {}: {} inputs, {} row types, joined rows of {:?} inputs",
            inputs
                .iter()
                .map(|a| a.state_name())
                .collect::<Vec<_>>()
                .join(", "),
            inputs.len(),
            fields.len(),
            rows.iter()
                .map(|r| r.rows.len())
                .find(|&n| n != inputs.len())
        )));
    }
    let mut columns = Vec::new();
    for (i, (input, fields)) in inputs.iter().zip(fields).enumerate() {
        let values: Vec<&[u8]> = rows.iter().map(|r| r.rows[i].as_slice()).collect();
        let decoded = decode_rows(fields, &values).map_err(|e| match e {
            RowValueError::Unsupported(_) => internal(format!(
                "joined rows of {}: input {i}'s row type {e}",
                input.state_name()
            )),
            e => e.into_state_corrupt(input.set.operator_id(), input.state_name(), key_group),
        })?;
        columns.extend(decoded);
    }
    Ok((columns, rows.iter().map(|r| r.weight).collect()))
}

#[cfg(test)]
mod tests;
