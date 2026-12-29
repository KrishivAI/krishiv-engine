// SPDX-License-Identifier: Apache-2.0
//! Temporal filters: the bounds a filter over the clock puts on the time each row is visible
//! (design `0.4-ivm-temporal-filters.md`).
//!
//! `ts > current_timestamp() - INTERVAL '1' HOUR` holds for a row up to one hour after its `ts`, so
//! the row's visibility is an interval of refresh times known from the row alone. [`temporal_filter`]
//! finds those intervals; the temporal operator keeps each row until its interval ends.
//!
//! Only the clock's side is inverted. The other side is evaluated as written, so what it raises
//! (an overflow, a bad cast) is raised as in a full refresh.

use std::sync::Arc;

use krishiv_plan::{Builtin, Expr, ExprNode, FunctionId, Literal, ResolvedExpr, ResolvedFunction};
use krishiv_types::DataType;

use super::classify::is_clock;
use crate::expr;

const DAY_US: i64 = 86_400_000_000;

/// The longest shift of the clock's side that is inverted, in days: a longer one could overflow the
/// addition the query itself does, which must fail as it does there.
const MAX_SHIFT_DAYS: i64 = 36_500_000;

/// The unit of a [`TemporalBound`]'s value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundUnit {
    /// A `TIMESTAMP`: microseconds since the epoch.
    Micros,
    /// A `DATE`: days since the epoch.
    Days,
}

impl BoundUnit {
    /// The unit in microseconds.
    #[must_use]
    pub const fn micros(self) -> i64 {
        match self {
            Self::Micros => 1,
            Self::Days => DAY_US,
        }
    }
}

/// One end of a row's visibility: the refresh time `value * unit + offset_us`.
#[derive(Clone, Debug)]
pub struct TemporalBound {
    /// The clock-free side of the comparison, as written. A NULL makes the row never visible.
    pub value: Arc<Expr>,
    /// The unit of `value`.
    pub unit: BoundUnit,
    /// What is added to the value, in microseconds.
    pub offset_us: i64,
}

impl TemporalBound {
    /// The refresh time of a value, in microseconds since the epoch, saturated to `i64`.
    #[must_use]
    pub fn at(&self, value: i64) -> i64 {
        // In `i128`, so only the result saturates: a product past `i64` may come back with the offset.
        let at = i128::from(value) * i128::from(self.unit.micros()) + i128::from(self.offset_us);
        i64::try_from(at).unwrap_or(if at < 0 { i64::MIN } else { i64::MAX })
    }
}

/// A filter over the clock as bounds: a row is kept at refresh time `t` when `residual` holds, every
/// `from <= t` and `t <` every `until`.
#[derive(Clone, Debug)]
pub struct TemporalFilter {
    /// The first times the row is visible; the latest one counts.
    pub from: Vec<TemporalBound>,
    /// The times the row stops being visible; the earliest one counts.
    pub until: Vec<TemporalBound>,
    /// The conjuncts that do not read the clock.
    pub residual: Option<Arc<Expr>>,
}

/// The bounds of `predicate`, or `None` when it does not read the clock or reads it in a form that
/// has none: the view then refreshes in full.
///
/// `zone_offset_us` is the session zone's offset from UTC when it is the same at all times, `None`
/// for a zone whose offset changes. There, `current_date()` and whole days added to the clock move
/// backwards when the local clock is set back, so a row could become visible twice.
#[must_use]
pub fn temporal_filter(
    predicate: &Arc<Expr>,
    zone_offset_us: Option<i64>,
) -> Option<TemporalFilter> {
    let mut filter = TemporalFilter {
        from: Vec::new(),
        until: Vec::new(),
        residual: None,
    };
    let mut rest = Vec::new();
    for conjunct in expr::conjuncts(predicate) {
        if reads_clock(&conjunct)? {
            bound(&conjunct, zone_offset_us, &mut filter)?;
        } else {
            rest.push(conjunct);
        }
    }
    if filter.from.is_empty() && filter.until.is_empty() {
        return None;
    }
    filter.residual = expr::and_all(rest);
    Some(filter)
}

/// Whether `e` reads the clock; `None` when it holds a subquery, which could read it unseen.
fn reads_clock(e: &Expr) -> Option<bool> {
    if expr::has_subquery(e) {
        return None;
    }
    let mut stack = vec![e];
    while let Some(x) = stack.pop() {
        if matches!(&x.node, ExprNode::Resolved(ResolvedExpr::Function(f)) if is_clock(f)) {
            return Some(true);
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
    Some(false)
}

/// The clock's side of a comparison: the clock plus `shift` units.
struct Clock {
    unit: BoundUnit,
    shift: i64,
    /// The zone offset the unit's boundaries are at: 0 for an instant.
    zone_us: i64,
}

/// Adds the bounds of one conjunct that reads the clock.
fn bound(e: &Expr, zone_offset_us: Option<i64>, filter: &mut TemporalFilter) -> Option<()> {
    let (op, args, _) = expr::builtin(e)?;
    let [left, right] = args else { return None };
    // As `value op clock`.
    let (value, op, clock) = match (clock(left, zone_offset_us), clock(right, zone_offset_us)) {
        (None, Some(c)) => (left, op, c),
        (Some(c), None) => (right, mirrored(op), c),
        _ => return None,
    };
    let of_unit = match expr::data_type(value)? {
        DataType::Timestamp => clock.unit == BoundUnit::Micros,
        DataType::Date => clock.unit == BoundUnit::Days,
        _ => false,
    };
    if !of_unit
        || reads_clock(value)?
        || !expr::is_deterministic(value)
        || expr::has_outer_reference(value)
    {
        return None;
    }
    // The first time the clock's side is at least `value + units`.
    let reached = |units: i64| -> Option<TemporalBound> {
        let offset_us = units
            .checked_sub(clock.shift)?
            .checked_mul(clock.unit.micros())?
            .checked_sub(clock.zone_us)?;
        Some(TemporalBound {
            value: Arc::clone(value),
            unit: clock.unit,
            offset_us,
        })
    };
    match op {
        Builtin::Gt => filter.until.push(reached(0)?),
        Builtin::GtEq => filter.until.push(reached(1)?),
        Builtin::LtEq => filter.from.push(reached(0)?),
        Builtin::Lt => filter.from.push(reached(1)?),
        // The clock is never NULL, so in a filter `<=>` is `=`.
        Builtin::Eq | Builtin::EqNullSafe => {
            filter.from.push(reached(0)?);
            filter.until.push(reached(1)?);
        }
        _ => return None,
    }
    Some(())
}

/// `op` with its operands swapped.
fn mirrored(op: Builtin) -> Builtin {
    match op {
        Builtin::Gt => Builtin::Lt,
        Builtin::GtEq => Builtin::LtEq,
        Builtin::Lt => Builtin::Gt,
        Builtin::LtEq => Builtin::GtEq,
        other => other,
    }
}

/// `e` as the clock plus a constant, when that never decreases as time passes.
fn clock(e: &Arc<Expr>, zone_offset_us: Option<i64>) -> Option<Clock> {
    let e = unwrapped(e);
    if let Some((Builtin::TimestampAddInterval, [base, interval], _)) = expr::builtin(e) {
        let base = clock(base, zone_offset_us)?;
        let shift = base.shift.checked_add(day_time_micros(interval)?)?;
        // Whole days move on the local clock, the rest is elapsed time.
        let elapsed = shift.unsigned_abs() < DAY_US.unsigned_abs() && base.shift == 0;
        let inverts = base.unit == BoundUnit::Micros
            && (elapsed || zone_offset_us.is_some())
            && shift.unsigned_abs() / DAY_US.unsigned_abs() < MAX_SHIFT_DAYS.unsigned_abs();
        return inverts.then_some(Clock { shift, ..base });
    }
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
        return None;
    };
    match registry_name(f)?.as_str() {
        "current_timestamp" | "now" if f.data_type == DataType::Timestamp => Some(Clock {
            unit: BoundUnit::Micros,
            shift: 0,
            zone_us: 0,
        }),
        "current_date" | "curdate" => Some(Clock {
            unit: BoundUnit::Days,
            shift: 0,
            zone_us: zone_offset_us?,
        }),
        name @ ("date_add" | "date_sub") => {
            let [base, days] = f.args.as_slice() else {
                return None;
            };
            let base = clock(base, zone_offset_us)?;
            let days = whole_days(days)?;
            let days = if name == "date_sub" { -days } else { days };
            let shift = base.shift.checked_add(days)?;
            (base.unit == BoundUnit::Days && shift.abs() < MAX_SHIFT_DAYS)
                .then_some(Clock { shift, ..base })
        }
        _ => None,
    }
}

/// `e` without aliases and casts to its own type, which coercion puts around `current_timestamp()`.
fn unwrapped(e: &Arc<Expr>) -> &Arc<Expr> {
    let e = expr::strip_alias(e);
    match &e.node {
        ExprNode::Cast { expr, to, .. } if expr::data_type(expr).as_ref() == Some(to) => {
            unwrapped(expr)
        }
        _ => e,
    }
}

fn registry_name(f: &ResolvedFunction) -> Option<String> {
    matches!(f.id, FunctionId::Registry { .. }).then(|| f.id.name().to_ascii_lowercase())
}

/// The microseconds of a constant day-time interval.
fn day_time_micros(e: &Arc<Expr>) -> Option<i64> {
    let e = unwrapped(e);
    match &e.node {
        ExprNode::Literal(Literal::DayTimeInterval { micros, .. }) => Some(*micros),
        _ => match expr::builtin(e)? {
            (Builtin::Negative, [x], _) => day_time_micros(x)?.checked_neg(),
            _ => None,
        },
    }
}

/// A constant number of days: an integer, or the days of a day-time interval.
fn whole_days(e: &Arc<Expr>) -> Option<i64> {
    let e = unwrapped(e);
    match &e.node {
        ExprNode::Literal(Literal::Byte(v)) => Some(i64::from(*v)),
        ExprNode::Literal(Literal::Short(v)) => Some(i64::from(*v)),
        ExprNode::Literal(Literal::Integer(v)) => Some(i64::from(*v)),
        _ => match expr::builtin(e)? {
            (Builtin::Negative, [x], _) => whole_days(x)?.checked_neg(),
            (Builtin::ExtractAnsiIntervalDays, [x], _) => Some(day_time_micros(x)? / DAY_US),
            _ => None,
        },
    }
}
