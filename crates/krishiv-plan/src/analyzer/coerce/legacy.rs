// SPDX-License-Identifier: Apache-2.0
//! How a string meets another type with `spark.sql.ansi.enabled` off
//! (Spark's `TypeCoercion`, not `AnsiTypeCoercion`).
//!
//! A collated string beside a number (`('a' COLLATE UTF8_LCASE) = 1`) is refused as a collated
//! comparison (`KRISHIV_UNSUPPORTED_FEATURE`); Spark casts the string to the number.

use krishiv_types::DataType;

use super::{Arg, Mismatch, is_ansi_interval, is_numeric};

/// The type a binary comparison casts to when one side is a string and the
/// other another atomic type (`findCommonTypeForBinaryComparison`, v4.3.0):
/// the other side's type, so text that is no value of it compares as NULL,
/// except that a decimal with a fraction meets the string as a `double`.
/// `None` for any other pair, which widens as usual; an ANSI interval is
/// refused before this, and a calendar interval is no comparable type
/// (Spark's atomic-type promotion leaves it out).
pub(super) fn comparison_type(a: &Arg<'_>, b: &Arg<'_>) -> Option<DataType> {
    use DataType as T;
    let ((Some(T::String), Some(other)) | (Some(other), Some(T::String))) = (a.ty, b.ty) else {
        return None;
    };
    match other {
        T::Decimal(d) if d.scale() > 0 => Some(T::Double),
        T::String
        | T::Null
        | T::Array(_)
        | T::Map(_)
        | T::Struct(_)
        | T::Variant
        | T::CalendarInterval
        | T::Geometry { .. }
        | T::Geography { .. } => None,
        t if t.is_collated_string() => None,
        t => Some(t.clone()),
    }
}

/// The casts of `=` and `<=>` between a boolean and a number with ANSI off
/// (Spark's `BooleanEqualityTypeCoercion`, v4.2.0): the boolean becomes the
/// number's type. `None` for any other pair. Spark first folds a comparison
/// with a numeric literal 0 or 1 into the boolean itself (`b = 1` is `b`,
/// `b <=> 0` is `b IS NOT NULL AND NOT b`); the cast gives the same values.
pub(super) fn boolean_equality(a: &Arg<'_>, b: &Arg<'_>) -> Option<Vec<Option<DataType>>> {
    match (a.ty, b.ty) {
        (Some(DataType::Boolean), Some(n)) if is_numeric(n) => Some(vec![Some(n.clone()), None]),
        (Some(n), Some(DataType::Boolean)) if is_numeric(n) => Some(vec![None, Some(n.clone())]),
        _ => None,
    }
}

/// Whether one of two operands is a string and the other satisfies `other`,
/// with ANSI off.
pub(super) fn legacy_string_beside(
    a: &Arg<'_>,
    b: &Arg<'_>,
    ansi: bool,
    other: fn(&DataType) -> bool,
) -> bool {
    !ansi
        && match (a.ty, b.ty) {
            (Some(DataType::String), Some(t)) | (Some(t), Some(DataType::String)) => other(t),
            _ => false,
        }
}

/// Strings meet other types differently with ANSI off. An interval takes the
/// string's type where types widen (`legacy_string_type`).
pub(super) fn legacy_strings(args: &[Arg<'_>], ansi: bool) -> Result<(), Mismatch> {
    let strings = args
        .iter()
        .filter(|a| matches!(a.ty, Some(DataType::String)))
        .count();
    let intervals = args.iter().any(|a| a.ty.is_some_and(is_ansi_interval));
    if !ansi
        && !intervals
        && strings > 0
        && strings < args.iter().filter(|a| a.ty.is_some()).count()
    {
        return Err(Mismatch::Unsupported(
            "implicit string casts with spark.sql.ansi.enabled off",
        ));
    }
    Ok(())
}

/// Without ANSI a string meets numbers, dates and timestamps as a string
/// (and no other type): `Some(Some(string))` or `Some(None)` for no common
/// type; `None` when no argument is a string.
pub(super) fn legacy_string_type(args: &[Arg<'_>]) -> Option<Option<Option<DataType>>> {
    use DataType as T;
    let typed: Vec<&DataType> = args.iter().filter_map(|a| a.ty).collect();
    if !typed.contains(&&T::String) {
        return None;
    }
    let promotes = |t: &&DataType| {
        is_numeric(t)
            || is_ansi_interval(t)
            || matches!(
                t,
                T::String
                    | T::Date
                    | T::Timestamp
                    | T::TimestampNtz
                    | T::TimestampNanos { .. }
                    | T::TimestampNtzNanos { .. }
            )
    };
    Some(typed.iter().all(promotes).then_some(Some(T::String)))
}
