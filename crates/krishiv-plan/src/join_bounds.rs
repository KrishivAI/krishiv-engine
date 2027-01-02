// SPDX-License-Identifier: Apache-2.0
//! The state bounds of a stream-stream join: which rows of each side's state can be evicted at a given
//! watermark, as Spark 4.2.0 derives them (S13 part A, `design/0.4-S13-stream-joins.md` D4).
//!
//! Ported from Spark v4.2.0: `StreamingJoinHelper.getStateValueWatermark` and `collectTerms`
//! (`sql/catalyst/.../analysis/StreamingJoinHelper.scala`), `getStateWatermarkPredicates`
//! (`sql/core/.../stateful/join/StreamingSymmetricHashJoinHelper.scala`) and the watermark-range test of
//! `UnsupportedOperationChecker.checkForStreamStreamJoinWatermark`.
//!
//! The input is a summary of a join condition: the conjuncts that compare times, each side a sum of signed
//! [`TimeTerm`]s (`rt - INTERVAL 5 SECONDS` is a sum). Spark reads two forms of the condition:
//! - [`watermark_bound`] takes the **analyzed** condition, as Spark's checker runs on the analyzed plan:
//!   `x BETWEEN a AND b` is still a [`Conjunct::Between`] there (`Between` is `RuntimeReplaceable`, replaced
//!   only by the optimizer), solved on `x` itself, so `CAST(lt AS LONG) BETWEEN CAST(rt AS LONG) - 5 AND ...`
//!   bounds both sides (the `interval_cast_long` cells of the goldens' support matrix). The streaming check of the
//!   analyzer builds this summary (`analyzer/stream_join.rs`).
//! - [`state_cleanup`] takes the **optimized** condition, as the physical join does: `ReplaceExpressions` has
//!   rewritten `x BETWEEN a AND b` into `a <= x AND x <= b`, with a non-column `x` moved into a derived column
//!   that carries no watermark, which is why that condition evicts only one side's state.
//!
//! The rules the Spark 4.2.0 goldens show (`tests/spark-golden/streaming/join/README.md` rules 6-9):
//! - a join key that carries the watermark gives both sides a key bound at the eviction watermark;
//! - otherwise a side that has a watermark column gets a value bound when some conjunct solves for it
//!   against the other side's watermark: `state op other + c` gives `wm + c`, one millisecond less for a
//!   non-strict comparison, and the smallest over the conjuncts;
//! - otherwise the side's state never expires.

use crate::{AttrId, JoinKind};

/// A side of a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinSide {
    /// The left input.
    Left,
    /// The right input.
    Right,
}

impl JoinSide {
    /// The other side.
    #[must_use]
    pub fn other(self) -> Self {
        match self {
            JoinSide::Left => JoinSide::Right,
            JoinSide::Right => JoinSide::Left,
        }
    }
}

/// One term of a time expression, as Spark's `collectTerms` keeps it. Values are microseconds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TimeTerm {
    /// A column of one input (through any numeric or timestamp cast). `id` tells columns of a side apart;
    /// `watermark` is whether it carries the event-time watermark (Spark's delay key).
    Column {
        /// The input the column belongs to.
        side: JoinSide,
        /// The column.
        id: AttrId,
        /// The column carries the watermark.
        watermark: bool,
    },
    /// A day-time interval, or a calendar interval without months, in microseconds.
    Interval(i64),
    /// A numeric literal: a number of seconds (Spark multiplies it by 10^6).
    Number(f64),
    /// A timestamp literal, in microseconds (Spark multiplies its microseconds by 10^6 again; kept as is).
    Timestamp(i64),
    /// Anything else (a function call, a calendar interval with months, a non-numeric cast): the conjunct
    /// gives no bound.
    Unsupported,
}

/// A term with its sign.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SignedTerm {
    /// The term is subtracted.
    pub negated: bool,
    /// The term.
    pub term: TimeTerm,
}

impl SignedTerm {
    /// `+term`.
    #[must_use]
    pub fn plus(term: TimeTerm) -> Self {
        Self {
            negated: false,
            term,
        }
    }

    /// `-term`.
    #[must_use]
    pub fn minus(term: TimeTerm) -> Self {
        Self {
            negated: true,
            term,
        }
    }

    fn negate(self) -> Self {
        Self {
            negated: !self.negated,
            term: self.term,
        }
    }

    /// Spark's `ExpressionSet` keeps one of two equal terms; floats compare by bits there too.
    fn same(&self, other: &Self) -> bool {
        self.negated == other.negated
            && match (self.term, other.term) {
                (TimeTerm::Number(a), TimeTerm::Number(b)) => a.to_bits() == b.to_bits(),
                (a, b) => a == b,
            }
    }
}

/// A comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Comparison {
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
}

/// One conjunct of the join condition.
#[derive(Debug, Clone, PartialEq)]
pub enum Conjunct {
    /// `lhs op rhs`, each side a sum of terms.
    Compare {
        /// The operator.
        op: Comparison,
        /// The left operand.
        lhs: Vec<SignedTerm>,
        /// The right operand.
        rhs: Vec<SignedTerm>,
    },
    /// `input BETWEEN lower AND upper` of the analyzed condition (Spark's `Between`).
    Between {
        /// The tested operand.
        input: Vec<SignedTerm>,
        /// The lower bound.
        lower: Vec<SignedTerm>,
        /// The upper bound.
        upper: Vec<SignedTerm>,
    },
    /// Any other conjunct (an equality, a predicate on non-time columns): gives no bound.
    Other,
}

/// What the bounds need besides the condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinInputs {
    /// The left input has a column that carries the watermark.
    pub left_watermark: bool,
    /// The right input has a column that carries the watermark.
    pub right_watermark: bool,
    /// A join key carries the watermark (Spark's `isWatermarkInJoinKeys`); `Some(true)` when it is a window
    /// (eviction then reads the window's end).
    pub watermark_key: Option<bool>,
}

impl JoinInputs {
    fn has_watermark(&self, side: JoinSide) -> bool {
        match side {
            JoinSide::Left => self.left_watermark,
            JoinSide::Right => self.right_watermark,
        }
    }
}

/// How one side's state is evicted at a barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateCleanup {
    /// Rows whose join key's time (a window key: its end) is at or below `upto_us` go (Spark's
    /// `JoinStateKeyWatermarkPredicate`).
    Key {
        /// The bound, microseconds: the eviction watermark.
        upto_us: i64,
        /// The key is a window: compare its end.
        window: bool,
    },
    /// Rows whose event time is at or below `upto_us` go (Spark's `JoinStateValueWatermarkPredicate`).
    Value {
        /// The bound, microseconds: the state value watermark.
        upto_us: i64,
    },
}

/// The state value watermark of `state` in milliseconds: the largest event time no future row of the other
/// side can match, or `None` when no conjunct bounds it (Spark's `getStateValueWatermark`).
#[must_use]
pub fn state_value_watermark(
    conjuncts: &[Conjunct],
    inputs: &JoinInputs,
    state: JoinSide,
    event_watermark_ms: i64,
) -> Option<i64> {
    if !inputs.has_watermark(state.other()) {
        return None;
    }
    conjuncts
        .iter()
        .filter_map(|c| {
            let (op, lhs, rhs) = match c {
                Conjunct::Compare { op, lhs, rhs } => (op, lhs, rhs),
                // Spark: `lower <= input` first, else `input <= upper`.
                Conjunct::Between {
                    input,
                    lower,
                    upper,
                } => {
                    return solve_less_than(lower, input, state, event_watermark_ms)
                        .or_else(|| solve_less_than(input, upper, state, event_watermark_ms))
                        .map(one_less);
                }
                Conjunct::Other => return None,
            };
            match op {
                Comparison::Lt => solve_less_than(lhs, rhs, state, event_watermark_ms),
                Comparison::Le => {
                    solve_less_than(lhs, rhs, state, event_watermark_ms).map(one_less)
                }
                Comparison::Gt => solve_less_than(rhs, lhs, state, event_watermark_ms),
                Comparison::Ge => {
                    solve_less_than(rhs, lhs, state, event_watermark_ms).map(one_less)
                }
            }
        })
        .min()
}

/// Spark's `_ - 1` on a `Long`, which wraps: a bound far below any time saturates at `i64::MIN` in the double
/// conversion, and one less is then `i64::MAX`.
fn one_less(ms: i64) -> i64 {
    ms.wrapping_sub(1)
}

/// Spark's `watermarkMs * 1000` on a `Long` (`WatermarkSupport.watermarkExpression`), which wraps.
fn micros(ms: i64) -> i64 {
    ms.wrapping_mul(1000)
}

/// Spark's `getStateWatermarkFromLessThenPredicate` for `lhs < rhs`: canonicalize to `lhs - rhs < 0`, require
/// exactly one term of `state`, negated, and evaluate the rest with the other side's watermark column
/// replaced by the watermark.
fn solve_less_than(
    lhs: &[SignedTerm],
    rhs: &[SignedTerm],
    state: JoinSide,
    event_watermark_ms: i64,
) -> Option<i64> {
    let mut columns: Vec<(JoinSide, AttrId)> = Vec::new();
    for t in lhs.iter().chain(rhs) {
        if let TimeTerm::Column { side, id, .. } = t.term
            && !columns.contains(&(side, id))
        {
            columns.push((side, id));
        }
    }
    let count = |s: JoinSide| columns.iter().filter(|(side, _)| *side == s).count();
    if count(state) > 1 || count(state.other()) > 1 {
        return None;
    }
    // collectTerms gives nothing at all when any term is unsupported.
    if lhs
        .iter()
        .chain(rhs)
        .any(|t| t.term == TimeTerm::Unsupported)
    {
        return None;
    }
    let mut terms: Vec<SignedTerm> = Vec::new();
    for t in lhs.iter().copied().chain(rhs.iter().map(|t| t.negate())) {
        if !terms.iter().any(|k| k.same(&t)) {
            terms.push(t);
        }
    }
    let is_state =
        |t: &SignedTerm| matches!(t.term, TimeTerm::Column { side, .. } if side == state);
    let mut constraint = terms.iter().filter(|t| is_state(t));
    let (Some(c), None) = (constraint.next(), constraint.next()) else {
        return None;
    };
    if !c.negated {
        return None;
    }
    let mut sum: Option<f64> = None;
    #[expect(
        clippy::cast_precision_loss,
        reason = "Spark evaluates these terms as doubles"
    )]
    for t in terms.iter().filter(|t| !is_state(t)) {
        let v = match t.term {
            TimeTerm::Column {
                watermark: true, ..
            } => event_watermark_ms as f64 * 1000.0,
            // A column without the watermark cannot be evaluated: Spark's eval fails and the conjunct is skipped.
            TimeTerm::Column {
                watermark: false, ..
            }
            | TimeTerm::Unsupported => return None,
            TimeTerm::Interval(us) => us as f64,
            TimeTerm::Number(n) => n * 1_000_000.0,
            TimeTerm::Timestamp(us) => us as f64 * 1_000_000.0,
        };
        let v = if t.negated { -v } else { v };
        sum = Some(sum.map_or(v, |s| s + v));
    }
    // `reduceLeft` of an empty set throws: no term besides the constraint gives no bound.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Spark's `toLong` of a double"
    )]
    sum.map(|s| (s / 1000.0) as i64)
}

/// The eviction of each side at `eviction_watermark_ms`, as Spark's `getStateWatermarkPredicates`:
/// `[left, right]`, `None` where that side's state never expires.
#[must_use]
pub fn state_cleanup(
    conjuncts: &[Conjunct],
    inputs: &JoinInputs,
    eviction_watermark_ms: i64,
) -> [Option<StateCleanup>; 2] {
    [JoinSide::Left, JoinSide::Right].map(|side| {
        if let Some(window) = inputs.watermark_key {
            return Some(StateCleanup::Key {
                upto_us: micros(eviction_watermark_ms),
                window,
            });
        }
        if !inputs.has_watermark(side) {
            return None;
        }
        state_value_watermark(conjuncts, inputs, side, eviction_watermark_ms).map(|ms| {
            StateCleanup::Value {
                upto_us: micros(ms),
            }
        })
    })
}

/// Whether a stream-stream join of `kind` can expire the state it must keep, as Spark's
/// `checkForStreamStreamJoinWatermark` decides: a watermark in the join keys, or a value bound on the
/// preserved side (either side for a full outer join). Inner and cross joins need none, and
/// the other kinds are not joins of two streams.
#[must_use]
pub fn watermark_bound(kind: JoinKind, conjuncts: &[Conjunct], inputs: &JoinInputs) -> bool {
    if inputs.watermark_key.is_some() {
        return true;
    }
    // Spark probes with a watermark of 1,000,000 ms; any value that solves is enough.
    let bounded = |side| state_value_watermark(conjuncts, inputs, side, 1_000_000).is_some();
    match kind {
        JoinKind::Inner | JoinKind::Cross => true,
        JoinKind::LeftOuter | JoinKind::LeftSemi => bounded(JoinSide::Left),
        JoinKind::RightOuter => bounded(JoinSide::Right),
        JoinKind::FullOuter => bounded(JoinSide::Left) || bounded(JoinSide::Right),
        JoinKind::LeftAnti
        | JoinKind::Existence(_)
        | JoinKind::Single
        | JoinKind::LateralInner
        | JoinKind::LateralLeft => false,
    }
}

#[cfg(test)]
mod tests;
