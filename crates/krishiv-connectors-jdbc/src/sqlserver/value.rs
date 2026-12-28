// SPDX-License-Identifier: Apache-2.0
//! One value of an insert as a typed parameter of SQL Server.
//!
//! Dates and decimals are sent as their own types: the server reads a date's text by the language of
//! the login, and `DATETIME` refuses text with more than three digits of a second.

use std::borrow::Cow;

use tiberius::ColumnData;
use tiberius::numeric::Numeric;
use tiberius::time::{Date, DateTime2, Time};

use crate::clock::days_from_civil;
use crate::dialect::ColumnType;
use crate::write::encode::Parameter;
use crate::write::session::ServerError;

/// Days from 0001-01-01, the first day of SQL Server's dates, to 1970-01-01.
const FIRST_DAY: i64 = 719_162;
/// The most digits a `numeric` has.
const MAX_PRECISION: usize = 38;

/// `parameter` for a column of type `column`.
pub(super) fn value<'a>(
    parameter: &'a Parameter<'a>,
    column: Option<&ColumnType>,
) -> Result<ColumnData<'a>, ServerError> {
    Ok(match parameter {
        // The server converts a missing text to every type but binary.
        Parameter::Null if matches!(column, Some(ColumnType::Binary)) => ColumnData::Binary(None),
        Parameter::Null => ColumnData::String(None),
        Parameter::Boolean(value) => ColumnData::Bit(Some(*value)),
        Parameter::Int(value) => ColumnData::I32(Some(*value)),
        Parameter::Long(value) => ColumnData::I64(Some(*value)),
        Parameter::Float(value) => ColumnData::F32(Some(*value)),
        Parameter::Double(value) => ColumnData::F64(Some(*value)),
        Parameter::Str(value) => ColumnData::String(Some(Cow::Borrowed(*value))),
        Parameter::Bytes(value) => ColumnData::Binary(Some(Cow::Borrowed(*value))),
        Parameter::Text(text) => match column {
            Some(ColumnType::Decimal(..)) => match numeric(text) {
                Some(number) => ColumnData::Numeric(Some(number)),
                None => ColumnData::String(Some(Cow::Borrowed(text))),
            },
            Some(ColumnType::Date) => ColumnData::Date(Some(date(text).ok_or_else(out_of_range)?)),
            Some(
                ColumnType::Timestamp | ColumnType::TimestampNtz | ColumnType::TimestampNanos(_),
            ) => ColumnData::DateTime2(Some(timestamp(text).ok_or_else(out_of_range)?)),
            _ => ColumnData::String(Some(Cow::Borrowed(text))),
        },
    })
}

fn out_of_range() -> ServerError {
    let text = "a date or time is outside the years 1 to 9999 SQL Server can hold";
    ServerError::new(text.to_owned(), None, None, text)
}

/// The number written as `text`, or `None` when a `numeric` cannot hold it with all its digits.
fn numeric(text: &str) -> Option<Numeric> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let all_digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    if whole.is_empty() || !all_digits(whole) || !all_digits(fraction) {
        return None;
    }
    // The driver counts one digit before the point even for 0.5.
    if whole.trim_start_matches('0').len().max(1) + fraction.len() > MAX_PRECISION {
        return None;
    }
    let unscaled: i128 = format!("{whole}{fraction}").parse().ok()?;
    let unscaled = if text.starts_with('-') {
        -unscaled
    } else {
        unscaled
    };
    // The driver panics on a scale of 38, which the check above rules out.
    Some(Numeric::new_with_scale(
        unscaled,
        u8::try_from(fraction.len()).ok()?,
    ))
}

/// Reads `yyyy-MM-dd`.
fn date(text: &str) -> Option<Date> {
    let mut parts = text.splitn(3, '-');
    let year: i64 = number(parts.next()?)?;
    let month: i64 = number(parts.next()?)?;
    let day: i64 = number(parts.next()?)?;
    let valid = (1..=9999).contains(&year) && (1..=12).contains(&month) && (1..=31).contains(&day);
    let days = days_from_civil(year, month, day) + FIRST_DAY;
    valid
        .then(|| u32::try_from(days).ok().map(Date::new))
        .flatten()
}

/// Reads `yyyy-MM-dd HH:mm:ss`, then at most six digits of a second.
fn timestamp(text: &str) -> Option<DateTime2> {
    let (day, time) = text.split_once(' ')?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut parts = time.splitn(3, ':');
    let hour: u64 = number(parts.next()?)?;
    let minute: u64 = number(parts.next()?)?;
    let second: u64 = number(parts.next()?)?;
    if hour > 23 || minute > 59 || second > 59 || fraction.len() > 6 {
        return None;
    }
    // The unit is 100 ns, so seven digits.
    let part: u64 = number(&format!("{fraction:0<7}"))?;
    let ticks = ((hour * 60 + minute) * 60 + second) * 10_000_000 + part;
    Some(DateTime2::new(date(day)?, Time::new(ticks, 7)))
}

/// Digits only: `parse` alone would take a sign.
fn number<T: std::str::FromStr>(text: &str) -> Option<T> {
    text.bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| text.parse().ok())
        .flatten()
}

#[cfg(test)]
#[path = "value_tests.rs"]
mod tests;
