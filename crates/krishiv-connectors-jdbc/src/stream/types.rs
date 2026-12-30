// SPDX-License-Identifier: Apache-2.0
//! Which column of the target takes which column of the query, and the check of every value.
//!
//! A value the server would refuse fails in the task that stages it. Found later, at the group
//! commit, it would stop the query at an epoch that is already recorded as complete.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, BooleanArray};
use tokio_postgres::types::Type;

use super::statement::KeyForm;
use crate::dialect::ColumnType;
use crate::write::encode::string;
use crate::write::postgres::wire::declared;

/// The type of a column as the catalog holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetType {
    /// `typname`, or nothing for a type outside `pg_catalog`: a domain, an enum, an extension's.
    pub name: Option<String>,
    /// `atttypmod`.
    pub modifier: i32,
    /// `format_type`, for messages and casts.
    pub text: String,
}

/// What a value must meet beyond its Arrow type.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Rule {
    /// Nothing: the target holds every value.
    Any,
    /// A whole number between the two.
    Between(i64, i64),
    /// `numeric(precision, scale)`, for a value of the scale `from`.
    Numeric {
        from: i32,
        precision: i32,
        scale: i32,
    },
    /// Text without a NUL character; past `most` characters only spaces.
    Text {
        most: Option<usize>,
    },
    Uuid,
    Date,
    Timestamp,
    /// The rule of the elements.
    List(Box<Rule>),
}

/// How a column of the query goes into a column of the target.
#[derive(Debug, Clone, PartialEq)]
pub struct Fitting {
    /// The type the parameter is declared with.
    pub declared: Type,
    /// When two values are one key; nothing if the column cannot be in the key.
    pub key: Option<KeyForm>,
    rule: Rule,
}

/// Why a value does not go into the target. It never holds the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ValueError {
    /// The column has no nulls.
    #[error("a null, and the column is NOT NULL")]
    Null,
    /// The number does not fit.
    #[error("a number outside the range of the column")]
    Range,
    /// The text is longer than the column.
    #[error("a text longer than the column")]
    Length,
    /// PostgreSQL has no text with a NUL character.
    #[error("a text with a NUL character")]
    Nul,
    /// Not the text of a `uuid`.
    #[error("a text that is no uuid")]
    Uuid,
    /// The array is not of the column's type.
    #[error("a value of another type than the column's")]
    Mismatch,
}

/// The first day PostgreSQL holds is 4714-11-24 BC and the last is in the year 5874897. The text of
/// an old date follows the Julian calendar, some weeks off, so both ends keep a margin.
const FIRST_DAY: i32 = -2_440_588 + 60;
const LAST_DAY: i32 = 2_145_042_905 - 60;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// How `source` goes into `target`, or nothing if the query must cast it first.
#[must_use]
pub fn fit(source: &ColumnType, target: &TargetType) -> Option<Fitting> {
    let name = target.name.as_deref()?;
    if let ColumnType::Array(element) = source {
        // The server reads the text of an array by the target's type.
        let (rule, _) = scalar(element, name.strip_prefix('_')?, target.modifier)?;
        if matches!(**element, ColumnType::Binary) {
            return None;
        }
        return Some(Fitting {
            declared: Type::UNKNOWN,
            key: None,
            rule: Rule::List(Box::new(rule)),
        });
    }
    let (rule, key) = scalar(source, name, target.modifier)?;
    let declared = match rule {
        Rule::Uuid => Type::UNKNOWN,
        _ => declared(Some(source)),
    };
    Some(Fitting {
        declared,
        key,
        rule,
    })
}

fn scalar(source: &ColumnType, target: &str, modifier: i32) -> Option<(Rule, Option<KeyForm>)> {
    let exact = Some(KeyForm::Exact);
    let found = match (target, source) {
        ("int2" | "int4" | "int8", _) => (between(target, source)?, exact),
        ("bool", ColumnType::Boolean)
        | ("bytea", ColumnType::Binary)
        | ("float4", ColumnType::Byte | ColumnType::Short)
        | ("float8", ColumnType::Byte | ColumnType::Short | ColumnType::Int) => (Rule::Any, exact),
        ("float4", ColumnType::Float) | ("float8", ColumnType::Float | ColumnType::Double) => {
            (Rule::Any, Some(KeyForm::Float))
        }
        ("numeric", _) => numeric(source, modifier)?,
        ("text", _) if is_text(source) => (Rule::Text { most: None }, exact),
        ("varchar", _) if is_text(source) => {
            let most = length(modifier);
            (
                Rule::Text { most },
                most.map_or(exact, |n| Some(KeyForm::Limited(n))),
            )
        }
        ("bpchar", _) if is_text(source) => {
            let most = length(modifier);
            (Rule::Text { most }, Some(KeyForm::Padded))
        }
        ("uuid", ColumnType::String) => (Rule::Uuid, Some(KeyForm::Uuid)),
        ("date", ColumnType::Date) => (Rule::Date, exact),
        // Only the type without a zone change keeps two moments apart in every zone, and only at
        // full precision.
        ("timestamptz", ColumnType::Timestamp) | ("timestamp", ColumnType::TimestampNtz) => {
            let full = matches!(modifier, -1 | 6);
            (Rule::Timestamp, if full { exact } else { None })
        }
        ("timestamp", ColumnType::Timestamp) | ("timestamptz", ColumnType::TimestampNtz) => {
            (Rule::Timestamp, None)
        }
        _ => return None,
    };
    Some(found)
}

fn is_text(source: &ColumnType) -> bool {
    matches!(
        source,
        ColumnType::String | ColumnType::Char(_) | ColumnType::Varchar(_)
    )
}

/// The `n` of `varchar(n)` and `char(n)`; the modifier counts its own four bytes.
fn length(modifier: i32) -> Option<usize> {
    usize::try_from(modifier.checked_sub(4)?).ok()
}

/// The bytes of a whole number type.
fn width(source: &ColumnType) -> Option<u32> {
    match source {
        ColumnType::Byte => Some(1),
        ColumnType::Short => Some(2),
        ColumnType::Int => Some(4),
        ColumnType::Long => Some(8),
        _ => None,
    }
}

fn between(target: &str, source: &ColumnType) -> Option<Rule> {
    let (bytes, low, high) = match target {
        "int2" => (2, i64::from(i16::MIN), i64::from(i16::MAX)),
        "int4" => (4, i64::from(i32::MIN), i64::from(i32::MAX)),
        _ => (8, i64::MIN, i64::MAX),
    };
    Some(if width(source)? <= bytes {
        Rule::Any
    } else {
        Rule::Between(low, high)
    })
}

fn numeric(source: &ColumnType, modifier: i32) -> Option<(Rule, Option<KeyForm>)> {
    let from = match source {
        ColumnType::Decimal(_, scale) => i32::from(*scale),
        _ => width(source).map(|_| 0)?,
    };
    if modifier < 4 {
        return Some((Rule::Any, Some(KeyForm::Exact)));
    }
    let packed = modifier - 4;
    let precision = (packed >> 16) & 0xffff;
    // Eleven bits with a sign, since PostgreSQL 15.
    let scale = ((packed & 0x7ff) ^ 1024) - 1024;
    let rule = Rule::Numeric {
        from,
        precision,
        scale,
    };
    // A smaller scale rounds, and two values may become one.
    Some((rule, (scale >= from).then_some(KeyForm::Exact)))
}

impl Fitting {
    /// Checks the values of a batch. `skip` marks rows whose value is not sent.
    ///
    /// # Errors
    /// The first [`ValueError`].
    pub fn check(
        &self,
        array: &dyn Array,
        not_null: bool,
        skip: Option<&BooleanArray>,
    ) -> Result<(), ValueError> {
        if matches!(self.rule, Rule::Any) && !(not_null && array.logical_null_count() > 0) {
            return Ok(());
        }
        let nulls = array.logical_nulls();
        for row in 0..array.len() {
            if skip.is_some_and(|skip| row < skip.len() && skip.is_valid(row) && skip.value(row)) {
                continue;
            }
            if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
                if not_null {
                    return Err(ValueError::Null);
                }
                continue;
            }
            self.rule.check(array, row)?;
        }
        Ok(())
    }
}

impl Rule {
    fn check(&self, array: &dyn Array, row: usize) -> Result<(), ValueError> {
        let good = match self {
            Self::Any => true,
            Self::Between(low, high) => {
                let value = whole(array, row).ok_or(ValueError::Mismatch)?;
                (*low..=*high).contains(&value)
            }
            Self::Numeric {
                from,
                precision,
                scale,
            } => {
                let value = whole(array, row)
                    .map(i128::from)
                    .or_else(|| Some(array.as_primitive_opt::<Decimal128Type>()?.value(row)))
                    .ok_or(ValueError::Mismatch)?;
                fits_numeric(value.unsigned_abs(), *from, *precision, *scale)
            }
            Self::Text { most } => {
                let text = string(array, row).ok_or(ValueError::Mismatch)?;
                return check_text(text, *most);
            }
            Self::Uuid => {
                let text = string(array, row).ok_or(ValueError::Mismatch)?;
                return if is_uuid(text) {
                    Ok(())
                } else {
                    Err(ValueError::Uuid)
                };
            }
            Self::Date => {
                let days = array
                    .as_primitive_opt::<Date32Type>()
                    .ok_or(ValueError::Mismatch)?
                    .value(row);
                (FIRST_DAY..=LAST_DAY).contains(&days)
            }
            Self::Timestamp => {
                let micros = array
                    .as_primitive_opt::<TimestampMicrosecondType>()
                    .ok_or(ValueError::Mismatch)?
                    .value(row);
                // The last moment 64 bits of microseconds reach is before the server's last one.
                micros >= i64::from(FIRST_DAY) * MICROS_PER_DAY
            }
            Self::List(element) => {
                let values = if let Some(list) = array.as_list_opt::<i32>() {
                    list.value(row)
                } else {
                    array
                        .as_list_opt::<i64>()
                        .ok_or(ValueError::Mismatch)?
                        .value(row)
                };
                return (0..values.len())
                    .filter(|index| values.is_valid(*index))
                    .try_for_each(|index| element.check(&values, index));
            }
        };
        if good { Ok(()) } else { Err(ValueError::Range) }
    }
}

fn whole(array: &dyn Array, row: usize) -> Option<i64> {
    if let Some(values) = array.as_primitive_opt::<Int64Type>() {
        return Some(values.value(row));
    }
    if let Some(values) = array.as_primitive_opt::<Int32Type>() {
        return Some(values.value(row).into());
    }
    if let Some(values) = array.as_primitive_opt::<Int16Type>() {
        return Some(values.value(row).into());
    }
    Some(array.as_primitive_opt::<Int8Type>()?.value(row).into())
}

/// Whether `value` / 10^`from` fits once it is rounded, half away from zero, to `scale`.
fn fits_numeric(value: u128, from: i32, precision: i32, scale: i32) -> bool {
    let dropped = from.saturating_sub(scale);
    let (rounded, added) = match u32::try_from(dropped) {
        // The target has more places: the value gets zeros at its end.
        Err(_) | Ok(0) => (value, scale.saturating_sub(from)),
        // No value of 38 digits reaches half of 10^39.
        Ok(dropped) => match 10_u128.checked_pow(dropped) {
            Some(unit) => (value / unit + u128::from(value % unit >= unit / 2), 0),
            None => (0, 0),
        },
    };
    let digits = rounded
        .checked_ilog10()
        .map_or(0, |log| i32::try_from(log).unwrap_or(i32::MAX - 1) + 1);
    digits == 0 || digits.saturating_add(added) <= precision
}

fn check_text(text: &str, most: Option<usize>) -> Result<(), ValueError> {
    if text.contains('\0') {
        return Err(ValueError::Nul);
    }
    let Some(most) = most.filter(|most| text.len() > *most) else {
        return Ok(());
    };
    // The server cuts off spaces past the end, and refuses anything else there.
    if text.chars().skip(most).all(|c| c == ' ') {
        Ok(())
    } else {
        Err(ValueError::Length)
    }
}

/// The forms `uuid_in` reads: 32 hex digits, a hyphen allowed after every fourth, braces around it.
fn is_uuid(text: &str) -> bool {
    let text = match text.strip_prefix('{') {
        Some(rest) => match rest.strip_suffix('}') {
            Some(inner) => inner,
            None => return false,
        },
        None => text,
    };
    let mut digits = 0_u32;
    let mut after_hyphen = false;
    for byte in text.bytes() {
        if byte.is_ascii_hexdigit() {
            digits += 1;
            after_hyphen = false;
        } else if byte == b'-'
            && !after_hyphen
            && digits.is_multiple_of(4)
            && (4..32).contains(&digits)
        {
            after_hyphen = true;
        } else {
            return false;
        }
    }
    digits == 32
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
