// SPDX-License-Identifier: Apache-2.0
//! The value of a `RANGE` frame bound in its ordering key's units, and the bounds of interval ordering keys.

use std::sync::Arc;

use arrow_array::{Array, Decimal128Array, Int64Array};
use krishiv_common::error::{
    ArithmeticOverflow, DatatypeMismatchRangeFrameInvalidType,
    DatatypeMismatchSpecifiedWindowFrameUnacceptedType, KrishivError,
};
use krishiv_kernels::interval_cast::{CastNames, number_to_day_time, number_to_year_month};
use krishiv_types::interval_parse::{cast_to_day_time, cast_to_year_month};
use krishiv_types::{DataType as T, DayTimeField, YearMonthField};

use crate::analyzer::bind::unsupported;
use crate::analyzer::resolve::Resolver;
use crate::analyzer::{AnalysisError, Constant};
use crate::{Expr, ExprNode, Literal, Origin};

/// Spark's `expectedType` of a `RANGE` frame bound.
pub(super) const RANGE_BOUND_TYPES: &str =
    "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\")";

pub(super) const MICROS_PER_DAY: i64 = 86_400_000_000;

/// A `RANGE` frame bound's value in the units of its ordering key: whole
/// numbers (integers, dates, and decimals unscaled) or floating point.
#[derive(Clone, Debug)]
pub(super) enum RangeValue {
    Int(i128),
    Float(f64),
    /// A year-month interval over a date, timestamp or year-month interval key: months, with the interval type's fields
    /// (the bound stays an interval literal; the executor moves the key by months).
    Months(
        i32,
        krishiv_types::YearMonthField,
        krishiv_types::YearMonthField,
    ),
    /// A day-time interval over a timestamp or day-time interval key: microseconds, with the interval type's fields (the bound stays an
    /// interval literal, so a stored plan analyzes again; the executor adds whole days on the zone's clock).
    DayTime(
        i64,
        krishiv_types::DayTimeField,
        krishiv_types::DayTimeField,
    ),
}

impl RangeValue {
    pub(super) fn above(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a > b,
            // Spark orders NaN above every other value (and equal to itself).
            (Self::Float(a), Self::Float(b)) => (a.is_nan() && !b.is_nan()) || a > b,
            (Self::Months(a, ..), Self::Months(b, ..)) => a > b,
            (Self::DayTime(a, ..), Self::DayTime(b, ..)) => a > b,
            _ => false,
        }
    }

    /// The literal of the key's type (`None` past that type's range).
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a double bound narrowed to a FLOAT key, as Spark's cast does"
    )]
    pub(super) fn literal(&self, key: &krishiv_types::DataType) -> Option<Literal> {
        use krishiv_types::DataType as T;
        Some(match (self, key) {
            (Self::Int(v), T::Byte) => Literal::Byte(i8::try_from(*v).ok()?),
            (Self::Int(v), T::Short) => Literal::Short(i16::try_from(*v).ok()?),
            (Self::Int(v), T::Long) => Literal::Long(i64::try_from(*v).ok()?),
            (Self::Int(v), T::Decimal(d)) => Literal::Decimal {
                unscaled: *v,
                data_type: *d,
            },
            (Self::Int(v), _) => Literal::Integer(i32::try_from(*v).ok()?),
            (Self::DayTime(micros, start, end), _) => Literal::DayTimeInterval {
                micros: *micros,
                start: *start,
                end: *end,
            },
            (Self::Months(months, start, end), _) => Literal::YearMonthInterval {
                months: *months,
                start: *start,
                end: *end,
            },
            (Self::Float(v), T::Float) => Literal::Float(*v as f32),
            (Self::Float(v), _) => Literal::Double(*v),
        })
    }
}

/// Whether `t` is an interval type of the same family as the interval `key`.
fn same_family(t: &T, key: &T) -> bool {
    matches!(
        (t, key),
        (T::YearMonthInterval { .. }, T::YearMonthInterval { .. })
            | (T::DayTimeInterval { .. }, T::DayTimeInterval { .. })
    )
}

/// Whether Spark casts a bound of type `t` to the type of the interval `key`: integers, decimals and intervals of
/// the key's family. A bound it does not cast keeps its own type in `SPECIFIED_WINDOW_FRAME_DIFF_TYPES`.
pub(super) fn casts_to_interval(t: &T, key: &T) -> bool {
    matches!(t, T::Byte | T::Short | T::Integer | T::Long | T::Decimal(_)) || same_family(t, key)
}

/// Where a bound of an interval ordering key is reported: the window specification, the frame, and `lower` or `upper`.
pub(super) struct BoundText {
    pub(super) spec: String,
    pub(super) frame: String,
    pub(super) location: &'static str,
}

impl Resolver<'_> {
    /// The bound `x` (of type `bt`) with a constant computed from literals replaced by its value: an integer
    /// expression (`1 + 0`, `CAST(1 AS INT)`) or an interval cast of a literal (`CAST(1 AS INTERVAL MONTH)`), kept
    /// under its `PRECEDING` negation. Any other expression, and a NULL value, is returned as written.
    pub(super) fn constant_bound(&self, x: &Arc<Expr>, bt: &T) -> Result<Arc<Expr>, KrishivError> {
        if let Some(inner) = crate::expr::negated(x) {
            let value = self.constant_bound(inner, bt)?;
            return Ok(if Arc::ptr_eq(&value, inner) {
                Arc::clone(x)
            } else {
                Arc::new(Expr::function(
                    crate::Builtin::Negative.name(),
                    vec![(*value).clone()],
                ))
            });
        }
        if let ExprNode::Cast { expr, to, .. } = &x.node
            && to == bt
            && matches!(to, T::YearMonthInterval { .. } | T::DayTimeInterval { .. })
            && let ExprNode::Literal(l) = &expr.node
            && !matches!(l, Literal::String(_))
            && let Some(from) = l.data_type()
            && let Some(value) = cast_to_interval(expr, &from, to, false)
        {
            return Ok(interval_literal(value?, to).unwrap_or_else(|| Arc::clone(x)));
        }
        let computed = match &x.node {
            ExprNode::Cast { expr, .. } => {
                !matches!(&expr.node, ExprNode::Literal(Literal::String(_)))
            }
            ExprNode::Function(_) | ExprNode::Resolved(_) => true,
            _ => false,
        };
        if !computed || !matches!(bt, T::Integer | T::Long) {
            return Ok(Arc::clone(x));
        }
        Ok(match self.fold(x, self.ctx.conf.ansi) {
            Some(Constant::Integral(v)) if *bt == T::Long => {
                Arc::new(Expr::literal(Literal::Long(v)))
            }
            Some(Constant::Integral(v)) => i32::try_from(v).map_or_else(
                |_| Arc::clone(x),
                |v| Arc::new(Expr::literal(Literal::Integer(v))),
            ),
            Some(Constant::Error(e)) => return Err(e),
            _ => Arc::clone(x),
        })
    }

    /// The value of the bound `x` (of type `bt`) over an ordering key of the interval type `key`: Spark casts it to
    /// the key's type. An integer counts the type's last field, a decimal is exact to the microsecond (or month), an
    /// interval of finer fields is truncated and a string after `FOLLOWING` is parsed; a cast past the type's range
    /// raises whatever the ANSI mode.
    pub(super) fn interval_key_bound(
        &self,
        x: &Arc<Expr>,
        bt: &T,
        key: &T,
        text: BoundText,
        origin: Origin,
    ) -> Result<RangeValue, AnalysisError> {
        if !casts_to_interval(bt, key) && !matches!(bt, T::String) {
            // Another interval family, a float or a NULL cannot be cast; any other type is not a bound at all.
            if matches!(
                bt,
                T::Float
                    | T::Double
                    | T::Null
                    | T::YearMonthInterval { .. }
                    | T::DayTimeInterval { .. }
                    | T::CalendarInterval
            ) {
                return Err(AnalysisError::new(
                    DatatypeMismatchRangeFrameInvalidType {
                        sql_expr: text.spec,
                        order_spec_type: format!("\"{}\"", key.sql()),
                        value_boundary_type: format!("\"{}\"", bt.sql()),
                    },
                    origin,
                ));
            }
            return Err(AnalysisError::new(
                DatatypeMismatchSpecifiedWindowFrameUnacceptedType {
                    sql_expr: text.frame,
                    location: text.location.to_owned(),
                    expr_type: format!("\"{}\"", bt.sql()),
                    expected_type: RANGE_BOUND_TYPES.to_owned(),
                },
                origin,
            ));
        }
        let literal_needed =
            || unsupported("RANGE window frame bounds other than literals", origin);
        // `n PRECEDING` is `UnaryMinus(n)`: the minimum of an integer type has no negation, which raises under ANSI
        // and stays the minimum otherwise.
        let x = match crate::expr::negated(x) {
            Some(inner) if is_integral_minimum(inner) => {
                if self.ctx.conf.ansi {
                    let overflow = ArithmeticOverflow {
                        message: "overflow".to_owned(),
                        alternative: String::new(),
                        config: "\"spark.sql.ansi.enabled\"".to_owned(),
                    };
                    return Err(AnalysisError::new(overflow, origin));
                }
                inner
            }
            _ => x,
        };
        let value = cast_to_interval(x, bt, key, false)
            .ok_or_else(literal_needed)?
            .map_err(|e| AnalysisError::new(e, origin))?;
        match key {
            T::DayTimeInterval { start, end } => Ok(RangeValue::DayTime(value, *start, *end)),
            T::YearMonthInterval { start, end } => i32::try_from(value)
                .map(|m| RangeValue::Months(m, *start, *end))
                .map_err(|_| literal_needed()),
            _ => Err(literal_needed()),
        }
    }
}

/// Whether `x` is the literal minimum of an integer type.
fn is_integral_minimum(x: &Expr) -> bool {
    matches!(
        x.node,
        ExprNode::Literal(
            Literal::Byte(i8::MIN)
                | Literal::Short(i16::MIN)
                | Literal::Integer(i32::MIN)
                | Literal::Long(i64::MIN)
        )
    )
}

/// The interval literal of `value` (months or microseconds) in the interval type `to`.
fn interval_literal(value: i64, to: &T) -> Option<Arc<Expr>> {
    let literal = match to {
        T::YearMonthInterval { start, end } => Literal::YearMonthInterval {
            months: i32::try_from(value).ok()?,
            start: *start,
            end: *end,
        },
        T::DayTimeInterval { start, end } => Literal::DayTimeInterval {
            micros: value,
            start: *start,
            end: *end,
        },
        _ => return None,
    };
    Some(Arc::new(Expr::literal(literal)))
}

/// The size of a year-month type's end field, in months.
const fn month_unit(end: YearMonthField) -> i64 {
    match end {
        YearMonthField::Year => 12,
        YearMonthField::Month => 1,
    }
}

/// The size of a day-time type's end field, in microseconds.
const fn micro_unit(end: DayTimeField) -> i64 {
    match end {
        DayTimeField::Day => MICROS_PER_DAY,
        DayTimeField::Hour => 3_600_000_000,
        DayTimeField::Minute => 60_000_000,
        DayTimeField::Second => 1_000_000,
    }
}

/// The bound `x` (a literal of type `bt`, negated for `PRECEDING`) cast to the interval type `key`, in the key's
/// carrier (months or microseconds), as Spark casts `UnaryMinus(x)`; `None` for anything but a literal.
fn cast_to_interval(
    x: &Arc<Expr>,
    bt: &T,
    key: &T,
    negate: bool,
) -> Option<Result<i64, KrishivError>> {
    if let Some(inner) = crate::expr::negated(x) {
        return cast_to_interval(inner, bt, key, !negate);
    }
    let ExprNode::Literal(l) = &x.node else {
        return None;
    };
    let signed = |v: i64| if negate { v.checked_neg() } else { Some(v) };
    // An interval of the key's family: itself when the types are equal, else truncated to the key's last field.
    let truncated = |v: i64, unit: i64| Ok(if bt == key { v } else { v - v % unit });
    match (l, key) {
        (Literal::DayTimeInterval { micros, .. }, T::DayTimeInterval { end, .. }) => {
            Some(truncated(signed(*micros)?, micro_unit(*end)))
        }
        (Literal::YearMonthInterval { months, .. }, T::YearMonthInterval { end, .. }) => {
            Some(truncated(signed((*months).into())?, month_unit(*end)))
        }
        (Literal::String(text), T::DayTimeInterval { start, end }) if !negate => {
            Some(cast_to_day_time(text, *start, *end))
        }
        (Literal::String(text), T::YearMonthInterval { start, end }) if !negate => {
            Some(cast_to_year_month(text, *start, *end).map(i64::from))
        }
        (Literal::Byte(v), _) => {
            number_to_interval(&Int64Array::from(vec![signed((*v).into())?]), bt, key)
        }
        (Literal::Short(v), _) => {
            number_to_interval(&Int64Array::from(vec![signed((*v).into())?]), bt, key)
        }
        (Literal::Integer(v), _) => {
            number_to_interval(&Int64Array::from(vec![signed((*v).into())?]), bt, key)
        }
        (Literal::Long(v), _) => number_to_interval(&Int64Array::from(vec![signed(*v)?]), bt, key),
        (
            Literal::Decimal {
                unscaled,
                data_type,
            },
            _,
        ) => {
            let v = if negate {
                unscaled.checked_neg()?
            } else {
                *unscaled
            };
            let a = Decimal128Array::from(vec![v])
                .with_precision_and_scale(
                    data_type.precision(),
                    i8::try_from(data_type.scale()).ok()?,
                )
                .ok()?;
            number_to_interval(&a, bt, key)
        }
        _ => None,
    }
}

/// The one number `a` (of Spark type `bt`) as the interval type `key`: it counts the key's last field.
fn number_to_interval(a: &dyn Array, bt: &T, key: &T) -> Option<Result<i64, KrishivError>> {
    let (from, to) = (bt.sql(), key.sql());
    let text = |v: i64| v.to_string();
    let names = CastNames {
        from: &from,
        to: &to,
        text: &text,
    };
    let value = match key {
        T::DayTimeInterval { end, .. } => {
            number_to_day_time(a, micro_unit(*end), false, names).map(|out| out.value(0))
        }
        T::YearMonthInterval { end, .. } => number_to_year_month(a, month_unit(*end), false, names)
            .map(|out| i64::from(out.value(0))),
        _ => return None,
    };
    Some(value.map_err(KrishivError::from))
}
