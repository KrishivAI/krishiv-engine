// SPDX-License-Identifier: Apache-2.0
//! Whether an outer or semi join of two streams can ever finish a row: Spark's `checkForStreamStreamJoinWatermark`
//! (4.2.0) on the analyzed condition, which this summarizes for [`crate::join_bounds`] as Spark's
//! `isWatermarkInJoinKeys` and `collectTerms` (`StreamingJoinHelper`) read it.

use std::collections::HashSet;

use krishiv_types::DataType;

use super::coerce::is_numeric;
use super::streaming::any_expr;
use crate::event_time::EventTimes;
use crate::function::Builtin;
use crate::join_bounds::{
    Comparison, Conjunct, JoinInputs, JoinSide, SignedTerm, TimeTerm, watermark_bound,
};
use crate::{
    AttrId, BoundColumn, Expr, ExprNode, FunctionId, JoinKind, Literal, LogicalPlan, ResolvedExpr,
};

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// The columns of the two sides of a join, and those that carry a watermark.
struct Sides {
    left: HashSet<AttrId>,
    right: HashSet<AttrId>,
    marked: HashSet<AttrId>,
}

/// Whether the join of the streams `left` and `right`, relations of `root`, on `on` has a watermark in its keys, or one
/// that bounds the state of the rows it must keep.
pub(super) fn bounded(
    root: &LogicalPlan,
    (left, right): (&LogicalPlan, &LogicalPlan),
    kind: JoinKind,
    on: Option<&Expr>,
) -> bool {
    let times = EventTimes::of(root);
    let mut marked = HashSet::new();
    let mut columns = |p: &LogicalPlan| -> HashSet<AttrId> {
        let output = p.resolved_output().unwrap_or_default();
        marked.extend((output.iter().map(|c| c.id)).filter(|id| times.delay_ms(p, *id).is_some()));
        output.iter().map(|c| c.id).collect()
    };
    let (left, right) = (columns(left), columns(right));
    let sides = Sides {
        left,
        right,
        marked,
    };
    let mut parts = Vec::new();
    if let Some(on) = on {
        split(on, &mut parts);
    }
    let has_mark = |side: &HashSet<AttrId>| !side.is_disjoint(&sides.marked);
    let inputs = JoinInputs {
        left_watermark: has_mark(&sides.left),
        right_watermark: has_mark(&sides.right),
        // Only whether there is one counts here.
        watermark_key: parts.iter().any(|e| sides.marked_key(e)).then_some(false),
    };
    let conjuncts: Vec<_> = parts.iter().map(|e| sides.conjunct(e)).collect();
    watermark_bound(kind, &conjuncts, &inputs)
}

fn split<'a>(e: &'a Expr, parts: &mut Vec<&'a Expr>) {
    let mut pending = vec![e];
    while let Some(e) = pending.pop() {
        match call(e) {
            Some((Builtin::And, args)) => pending.extend(args.iter().rev().map(|a| &**a)),
            _ => parts.push(e),
        }
    }
}

fn call(e: &Expr) -> Option<(Builtin, &[std::sync::Arc<Expr>])> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => match f.id {
            FunctionId::Builtin(b) => Some((b, &f.args)),
            _ => None,
        },
        _ => None,
    }
}

fn column(e: &Expr) -> Option<&BoundColumn> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c),
        _ => None,
    }
}

impl Sides {
    /// Whether `e` is an equality of the sides of which one is a column with a watermark. Spark makes other keys of
    /// `<=>`, which carry none.
    fn marked_key(&self, e: &Expr) -> bool {
        let Some((Builtin::Eq, [a, b])) = call(e) else {
            return false;
        };
        let across = |a: &Expr, b: &Expr| within(a, &self.left) && within(b, &self.right);
        (across(a, b) || across(b, a))
            && ([a, b].into_iter()).any(|e| column(e).is_some_and(|c| self.marked.contains(&c.id)))
    }

    fn conjunct(&self, e: &Expr) -> Conjunct {
        let (op, a, b) = match call(e) {
            Some((Builtin::Between, [input, lower, upper])) => {
                return Conjunct::Between {
                    input: self.terms(input),
                    lower: self.terms(lower),
                    upper: self.terms(upper),
                };
            }
            Some((Builtin::Lt, [a, b])) => (Comparison::Lt, a, b),
            Some((Builtin::LtEq, [a, b])) => (Comparison::Le, a, b),
            Some((Builtin::Gt, [a, b])) => (Comparison::Gt, a, b),
            Some((Builtin::GtEq, [a, b])) => (Comparison::Ge, a, b),
            _ => return Conjunct::Other,
        };
        Conjunct::Compare {
            op,
            lhs: self.terms(a),
            rhs: self.terms(b),
        }
    }

    /// The sum `e` is, as Spark's `collectTerms` reads it.
    fn terms(&self, e: &Expr) -> Vec<SignedTerm> {
        let mut terms = Vec::new();
        let mut pending = vec![(e, false)];
        while let Some((e, negated)) = pending.pop() {
            match (&e.node, call(e)) {
                (
                    _,
                    Some((
                        Builtin::Add | Builtin::TimestampAddInterval | Builtin::CalendarAdd,
                        [a, b, ..],
                    )),
                ) => pending.extend([(&**b, negated), (&**a, negated)]),
                (_, Some((Builtin::Subtract | Builtin::CalendarSubtract, [a, b, ..]))) => {
                    pending.extend([(&**b, !negated), (&**a, negated)]);
                }
                (_, Some((Builtin::Negative | Builtin::CalendarNegate, [a, ..]))) => {
                    pending.push((a, !negated));
                }
                (ExprNode::Cast { expr, to, .. }, _) if times_or_numbers(to) => {
                    pending.push((expr, negated));
                }
                _ => terms.push(SignedTerm {
                    negated,
                    term: self.term(e),
                }),
            }
        }
        terms
    }

    fn term(&self, e: &Expr) -> TimeTerm {
        if let Some(c) = column(e) {
            let side = if self.left.contains(&c.id) {
                JoinSide::Left
            } else {
                JoinSide::Right
            };
            return TimeTerm::Column {
                side,
                id: c.id,
                watermark: self.marked.contains(&c.id),
            };
        }
        let ExprNode::Literal(literal) = &e.node else {
            return TimeTerm::Unsupported;
        };
        match literal {
            Literal::DayTimeInterval { micros, .. } => TimeTerm::Interval(*micros),
            Literal::CalendarInterval {
                months: 0,
                days,
                micros,
            } => (i64::from(*days).checked_mul(MICROS_PER_DAY))
                .and_then(|days| days.checked_add(*micros))
                .map_or(TimeTerm::Unsupported, TimeTerm::Interval),
            Literal::Timestamp(micros) => TimeTerm::Timestamp(*micros),
            _ => number(literal).map_or(TimeTerm::Unsupported, TimeTerm::Number),
        }
    }
}

fn within(e: &Expr, side: &HashSet<AttrId>) -> bool {
    any_expr(e, &|e| column(e).is_some())
        && !any_expr(e, &|e| column(e).is_some_and(|c| !side.contains(&c.id)))
}

/// Whether Spark reads through a cast to `to`: a number or a `TIMESTAMP`.
fn times_or_numbers(to: &DataType) -> bool {
    is_numeric(to) || *to == DataType::Timestamp
}

#[expect(
    clippy::cast_precision_loss,
    reason = "Spark casts the literal to a double"
)]
fn number(literal: &Literal) -> Option<f64> {
    Some(match literal {
        Literal::Byte(v) => f64::from(*v),
        Literal::Short(v) => f64::from(*v),
        Literal::Integer(v) => f64::from(*v),
        Literal::Long(v) => *v as f64,
        Literal::Float(v) => f64::from(*v),
        Literal::Double(v) => *v,
        Literal::Decimal {
            unscaled,
            data_type,
        } => *unscaled as f64 / 10_f64.powi(i32::from(data_type.scale())),
        _ => return None,
    })
}
