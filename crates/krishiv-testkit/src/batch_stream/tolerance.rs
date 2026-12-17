// SPDX-License-Identifier: Apache-2.0
//! The floating-point tolerance of the batch == stream invariant (ADR 0017 update 2026-12-17, P4-T049).
//!
//! A batch SUM/AVG over `DOUBLE` adds in Spark's order, one rounding per addition; the incremental path keeps an
//! exact accumulator (`krishiv_kernels::float_sum`) and rounds once. The two may differ by the recursive-summation
//! error of the batch path, never by more:
//!
//! `|batch - stream| <= MAX_ULPS * ulp(max(|batch|, |stream|)) + gamma(n) * S`, with
//! `gamma(n) = n*u / (1 - n*u)`, `u = 2^-53` (Higham, *Accuracy and Stability of Numerical Algorithms*, 2nd ed.,
//! eq. 4.4), `n` the most terms any group adds and `S` a bound on `sum |x_i|` of any group. `S / |sum|` is the
//! condition number, so the bound is ULP-tight for well-conditioned sums and grows only with cancellation. For AVG
//! pass `S` already divided by the group's count. Non-finite values compare exactly (NaN equals NaN, an infinity
//! only its own sign); every column not declared floating point compares exactly as text.
//!
//! **Known difference, outside any tolerance:** when Spark's running sum overflows to ±Inf but the exact sum is
//! finite (`[MAX, MAX, -MAX]`: Spark `Infinity`, the retracting [`ExactSum`](krishiv_kernels::float_sum::ExactSum)
//! `MAX`), the two results differ and the oracle reports the group. The insert-only `CompensatedSum` keeps
//! Spark's sticky overflow and agrees. This is the ADR 0017 update 2026-12-17's stated exception; the test
//! `overflow_then_cancel_is_a_reported_difference` pins it.

use std::collections::BTreeMap;

use super::{MultisetDiff, Row, multiset_diff};

/// Unit roundoff of IEEE binary64, `2^-53`.
const UNIT_ROUNDOFF: f64 = 1.0 / 9_007_199_254_740_992.0;

/// Tolerance of one floating-point result column.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FloatTolerance {
    /// The most terms any one group adds (`n`).
    pub terms: u64,
    /// An upper bound on `sum |x_i|` of any one group (`S`); for AVG, divided by the group's count.
    pub abs_sum: f64,
}

impl FloatTolerance {
    /// ULPs allowed on top of the summation bound: one final rounding of each side and one AVG division each.
    pub const MAX_ULPS: f64 = 4.0;

    /// A tolerance for sums of at most `terms` terms whose absolute values add to at most `abs_sum`.
    #[must_use]
    pub fn summation(terms: u64, abs_sum: f64) -> Self {
        Self { terms, abs_sum }
    }

    /// `gamma(n)`, infinite once `n * u >= 1` (no bound left).
    #[must_use]
    pub fn gamma(&self) -> f64 {
        #[expect(
            clippy::cast_precision_loss,
            reason = "n is a term count; its rounding is far below u"
        )]
        let nu = self.terms as f64 * UNIT_ROUNDOFF;
        if nu >= 1.0 {
            f64::INFINITY
        } else {
            nu / (1.0 - nu)
        }
    }

    /// The largest allowed `|a - b|` for two finite results `a` and `b`.
    #[must_use]
    pub fn bound(&self, a: f64, b: f64) -> f64 {
        let m = a.abs().max(b.abs());
        let ulp = m.next_up() - m;
        Self::MAX_ULPS * ulp + self.gamma() * self.abs_sum.abs()
    }

    /// True when the two values agree within the tolerance.
    #[must_use]
    pub fn accepts_values(&self, a: f64, b: f64) -> bool {
        if a.is_nan() || b.is_nan() {
            return a.is_nan() && b.is_nan();
        }
        if a.is_infinite() || b.is_infinite() {
            return a == b;
        }
        (a - b).abs() <= self.bound(a, b)
    }

    /// True when two text cells agree: both NULL, equal text, or both numbers within the tolerance.
    #[must_use]
    pub fn accepts(&self, a: Option<&str>, b: Option<&str>) -> bool {
        match (a, b) {
            (None, None) => true,
            (Some(a), Some(b)) if a == b => true,
            (Some(a), Some(b)) => match (a.parse::<f64>(), b.parse::<f64>()) {
                (Ok(a), Ok(b)) => self.accepts_values(a, b),
                _ => false,
            },
            _ => false,
        }
    }
}

/// How one result column is compared.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColumnCompare {
    /// Equal text (every non-floating-point column, and floating-point columns the query keeps exact).
    Exact,
    /// A floating-point aggregate within [`FloatTolerance`].
    Float(FloatTolerance),
}

fn float_at(columns: &[ColumnCompare], i: usize) -> Option<&FloatTolerance> {
    match columns.get(i) {
        Some(ColumnCompare::Float(t)) => Some(t),
        _ => None,
    }
}

/// The exact part of a row: its width and every cell not declared floating point.
fn exact_key(row: &Row, columns: &[ColumnCompare]) -> (usize, Row) {
    let cells = row
        .iter()
        .enumerate()
        .filter(|(i, _)| float_at(columns, *i).is_none())
        .map(|(_, c)| c.clone())
        .collect();
    (row.len(), cells)
}

fn floats_accept(a: &Row, b: &Row, columns: &[ColumnCompare]) -> bool {
    a.iter()
        .zip(b)
        .enumerate()
        .all(|(i, (x, y))| match float_at(columns, i) {
            Some(t) => t.accepts(x.as_deref(), y.as_deref()),
            None => true,
        })
}

fn recount(rows: Vec<Row>) -> Vec<(Row, usize)> {
    let mut counts: BTreeMap<Row, usize> = BTreeMap::new();
    for r in rows {
        *counts.entry(r).or_default() += 1;
    }
    counts.into_iter().collect()
}

/// [`multiset_diff`] with floating-point columns compared within their tolerance.
///
/// Rows equal as text pair first; each remaining batch row then pairs with the first remaining stream row that has
/// the same exact cells and floating-point cells within tolerance. Columns past `columns.len()` are exact.
#[must_use]
pub fn multiset_diff_with(
    batch: &[Row],
    stream: &[Row],
    columns: &[ColumnCompare],
) -> MultisetDiff {
    let exact = multiset_diff(batch, stream);
    if exact.is_empty() || columns.iter().all(|c| *c == ColumnCompare::Exact) {
        return exact;
    }
    let expand = |rows: Vec<(Row, usize)>| -> Vec<Row> {
        rows.into_iter()
            .flat_map(|(r, n)| std::iter::repeat_n(r, n))
            .collect()
    };
    let stream_rest = expand(exact.only_in_stream);
    let mut buckets: BTreeMap<(usize, Row), Vec<&Row>> = BTreeMap::new();
    for r in &stream_rest {
        buckets.entry(exact_key(r, columns)).or_default().push(r);
    }
    let mut only_in_batch = Vec::new();
    for b in expand(exact.only_in_batch) {
        let bucket = buckets.get_mut(&exact_key(&b, columns));
        let pos = bucket
            .as_ref()
            .and_then(|rows| rows.iter().position(|s| floats_accept(&b, s, columns)));
        match (bucket, pos) {
            (Some(rows), Some(pos)) => {
                rows.swap_remove(pos);
            }
            _ => only_in_batch.push(b),
        }
    }
    let only_in_stream = buckets.into_values().flatten().cloned().collect();
    MultisetDiff {
        only_in_batch: recount(only_in_batch),
        only_in_stream: recount(only_in_stream),
    }
}

#[cfg(test)]
mod tests;
