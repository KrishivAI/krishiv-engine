// SPDX-License-Identifier: Apache-2.0
//! Values as text, the way Spark's text-based file sources (CSV, JSON) read
//! and write them: Java's number parsers and renderings, which differ from
//! `CAST` (no trimming of integers, no `inf` literals, `BigDecimal` rounding),
//! and Spark's default date and timestamp grammars. Datetime patterns are in
//! [`crate::datetime_pattern`].

use krishiv_common::error::KrishivError;

use crate::cast::TimeZoneRules;
use crate::cast::datetime::{local_to_utc, utc_to_local};
use crate::cast::text::{BigDec, java_float_string, parse_date, parse_decimal, utf16_digit};
use crate::cast::timestamp::{Parsed, Zone, parse};

/// Java's `Long.parseLong`: an optional sign, then decimal digits (any BMP
/// Unicode `Nd` digit, as `Character.digit(char)` on UTF-16 units: a supplementary-plane digit is none); no whitespace.
#[must_use]
pub fn java_parse_long(s: &str) -> Option<i64> {
    let (negative, digits) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() {
        return None;
    }
    let mut v: i128 = 0;
    for c in digits.chars() {
        v = v
            .checked_mul(10)?
            .checked_add(i128::from(utf16_digit(c)?))?;
        if v > i128::from(i64::MAX).saturating_add(1) {
            return None;
        }
    }
    i64::try_from(if negative { v.checked_neg()? } else { v }).ok()
}

/// Java's `Integer.parseInt` / `Short.parseShort` / `Byte.parseByte` for an
/// integral type of `bits` bits.
#[must_use]
pub fn java_parse_integral(s: &str, bits: u32) -> Option<i64> {
    let v = java_parse_long(s)?;
    if bits >= 64 {
        return Some(v);
    }
    let bound = 1_i64.checked_shl(bits.saturating_sub(1))?;
    (v >= bound.saturating_neg() && v < bound).then_some(v)
}

/// Java's `Double.parseDouble` (leading and trailing characters `<= ' '`
/// are ignored).
#[must_use]
pub fn java_parse_double(s: &str) -> Option<f64> {
    crate::cast::text::parse_java_float(java_trim(s))
}

/// Java's `Float.parseFloat`, rounding the decimal once to `f32`.
#[must_use]
pub fn java_parse_float(s: &str) -> Option<f32> {
    crate::cast::text::parse_java_float(java_trim(s))
}

fn java_trim(s: &str) -> &str {
    s.trim_matches(|c: char| c <= ' ')
}

/// `new java.math.BigDecimal(s)` (no whitespace allowed) rounded
/// `HALF_UP` to `scale`, as an unscaled value of at most `precision`
/// digits; `None` when `s` is not a decimal or the value does not fit.
#[must_use]
pub fn java_parse_decimal(s: &str, precision: u8, scale: u8) -> Option<i128> {
    if s.is_empty() || s.chars().any(|c| c <= ' ') {
        return None;
    }
    let d: BigDec = parse_decimal(s)?;
    let v = d.to_scale(scale)?;
    let v = v.to_i128()?;
    let limit = 10_i128.checked_pow(u32::from(precision))?;
    (v.checked_abs()? < limit).then_some(v)
}

/// Java's `Double.toString`.
#[must_use]
pub fn java_double_string(v: f64) -> String {
    java_float_string(v, v.is_nan(), v.is_infinite().then_some(v < 0.0))
}

/// Java's `Float.toString`.
#[must_use]
pub fn java_float_string32(v: f32) -> String {
    java_float_string(v, v.is_nan(), v.is_infinite().then_some(v < 0.0))
}

/// Java's `BigDecimal.toString` of `unscaled × 10^-scale`: plain unless the
/// adjusted exponent is below -6 (`1E-10`, `-1.5E-7`, `0E-10`).
#[must_use]
pub fn java_decimal_string(unscaled: i128, scale: i8) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    let n = i64::try_from(digits.len()).unwrap_or(i64::MAX);
    let scale = i64::from(scale);
    let adjusted = n.saturating_sub(1).saturating_sub(scale);
    if scale >= 0 && adjusted >= -6 {
        if scale == 0 {
            return format!("{sign}{digits}");
        }
        let scale = usize::try_from(scale).unwrap_or(0);
        return if digits.len() > scale {
            let (int, frac) = digits.split_at(digits.len().saturating_sub(scale));
            format!("{sign}{int}.{frac}")
        } else {
            format!(
                "{sign}0.{}{digits}",
                "0".repeat(scale.saturating_sub(digits.len()))
            )
        };
    }
    let (first, rest) = digits.split_at(1);
    let exp_sign = if adjusted > 0 { "+" } else { "" };
    if rest.is_empty() {
        format!("{sign}{first}E{exp_sign}{adjusted}")
    } else {
        format!("{sign}{first}.{rest}E{exp_sign}{adjusted}")
    }
}

/// Spark's `DateTimeUtils.stringToDate` (the default date grammar of the
/// CSV and JSON readers): days since the epoch, or `None`.
#[must_use]
pub fn spark_string_to_date(s: &str) -> Option<i32> {
    parse_date(s.as_bytes())
}

/// A date as Spark's `DateFormatter` prints it: `yyyy-MM-dd`, a `+` before years above 9999.
#[must_use]
pub fn spark_date_to_string(days: i32) -> String {
    let mut out = String::new();
    crate::cast::datetime::format_date(i64::from(days), &mut out);
    out
}

/// The instant `micros` as Spark's fraction formatter prints it in `zone` (no zone for a
/// `TIMESTAMP_NTZ`): the fraction without trailing zeros.
#[must_use]
pub fn spark_timestamp_to_string(micros: i64, zone: Option<&dyn TimeZoneRules>) -> String {
    let mut out = String::new();
    crate::cast::datetime::format_timestamp_in_zone(micros, zone, &mut out);
    out
}

/// Spark's `DateTimeUtils.stringToTimestamp` (the default timestamp
/// grammar of the CSV and JSON readers) as an instant: a zone or offset in
/// `s`, else `session`. A time of day without a date (`10:00`) is on
/// `today` (days since the epoch in the session zone), as in Spark. A zone
/// id the database cannot resolve reads as no timestamp, as in Spark's
/// lenient readers.
///
/// # Errors
/// None at present: an unmatched string or unresolvable zone is
/// `Ok(None)`.
pub fn spark_string_to_timestamp(
    s: &str,
    session: &dyn TimeZoneRules,
    today: i32,
) -> Result<Option<i64>, KrishivError> {
    let parsed = match parse(s.as_bytes()) {
        Parsed::NeedsClock(_) => {
            let time = s.trim_matches(|c: char| c <= ' ' || c == '\u{7f}');
            let time = time.strip_prefix('T').unwrap_or(time);
            let mut text = String::new();
            crate::cast::datetime::format_date(i64::from(today), &mut text);
            text.push('T');
            text.push_str(time);
            parse(text.as_bytes())
        }
        p => p,
    };
    match parsed {
        Parsed::At(local, Zone::Session) => Ok(local_to_utc(local, session)),
        Parsed::At(local, Zone::Offset(o)) => Ok(i64::from(o)
            .checked_mul(1_000_000)
            .and_then(|d| local.checked_sub(d))),
        // A zone id the database cannot resolve reads as no timestamp, as
        // in Spark's lenient readers.
        Parsed::At(local, Zone::Region(id)) => {
            let Ok(zone) = crate::datetime::resolve_zone(&id) else {
                return Ok(None);
            };
            Ok(local_to_utc(local, &zone))
        }
        Parsed::NeedsClock(_) | Parsed::Malformed => Ok(None),
    }
}

/// Today's date (days since the epoch) at the instant `start_micros` in the
/// zone a time-of-day string names, else in `session`: Spark reads
/// `T10:00-12:00` on the date it is at `-12:00`, not in the session zone.
pub(crate) fn today_in_zone(
    zone: &Zone,
    session: &dyn TimeZoneRules,
    start_micros: i64,
) -> Option<i32> {
    let secs = start_micros.div_euclid(1_000_000);
    let offset = match zone {
        Zone::Session => session.offset_at_utc(secs),
        Zone::Offset(o) => *o,
        Zone::Region(id) => crate::datetime::resolve_zone(id).ok()?.offset_at_utc(secs),
    };
    let local = secs.checked_add(i64::from(offset))?;
    i32::try_from(local.div_euclid(86_400)).ok()
}

/// Spark's `stringToTimestampWithoutTimeZone(s, allowTimeZone = false)`
/// (the readers' default `TIMESTAMP_NTZ` grammar): the local date-time, or
/// `None` when malformed, when `s` names a zone, or for a bare time of day.
#[must_use]
pub fn spark_string_to_timestamp_ntz(s: &str) -> Option<i64> {
    match parse(s.as_bytes()) {
        Parsed::At(local, Zone::Session) => Some(local),
        _ => None,
    }
}

/// The nanoseconds (0..=999) within the microsecond that a timestamp string in the readers'
/// default grammar names: its fraction's digits 7 to 9 (later ones dropped), for a bare time of day
/// too. With [`spark_string_to_timestamp`] or [`spark_string_to_timestamp_ntz`] it reads a
/// nanosecond timestamp (Spark 4.3 `stringToTimestampLTZNanos` / `stringToTimestampNTZNanos`).
#[must_use]
pub fn timestamp_string_sub_micros(s: &str) -> u16 {
    crate::cast::timestamp::parse_nanos(s.as_bytes()).1
}

/// `10^(9 - precision)`: the step of a nanosecond timestamp of `precision` (7..=9) digits.
fn nanos_step(precision: u8) -> i64 {
    match precision {
        7 => 100,
        8 => 10,
        _ => 1,
    }
}

/// A nanosecond timestamp floored to `precision` (Spark 4.3 `instantToTimestampNanos`), split into
/// its microseconds (the floor) and the nanoseconds (0..=999) within that microsecond: what the
/// pattern formatters print.
#[must_use]
pub fn split_timestamp_nanos(nanos: i64, precision: u8) -> (i64, u16) {
    // The step divides 1,000, so flooring the nanoseconds within the microsecond never leaves the
    // carrier (Spark's `epochNanosToTimestampNanos`).
    let micros = nanos.checked_div_euclid(1_000).unwrap_or(0);
    let rest = nanos.checked_rem_euclid(1_000).unwrap_or(0);
    let rest = rest.wrapping_sub(rest.checked_rem_euclid(nanos_step(precision)).unwrap_or(0));
    (micros, u16::try_from(rest).unwrap_or(0))
}

/// Microseconds and the nanoseconds within them as one nanosecond timestamp floored to
/// `precision`; `None` past the `i64` nanosecond carrier (1677-09-21 to 2262-04-11).
#[must_use]
pub fn timestamp_nanos_of(micros: i64, rest: u16, precision: u8) -> Option<i64> {
    // Composed and floored in `i128`, then range-checked: the first partial microsecond of the
    // carrier (`micros * 1_000` below `i64::MIN`, the rest bringing it back) is representable.
    let n = i128::from(micros)
        .checked_mul(1_000)?
        .checked_add(i128::from(rest.min(999)))?;
    let floored = n.checked_sub(n.checked_rem_euclid(i128::from(nanos_step(precision)))?)?;
    i64::try_from(floored).ok()
}

/// Today's date (days since the epoch) in `zone` at the UTC instant
/// `now_micros`.
#[must_use]
pub fn today_in(now_micros: i64, zone: &dyn TimeZoneRules) -> i32 {
    let local = utc_to_local(now_micros, zone).unwrap_or(now_micros);
    i32::try_from(local.div_euclid(86_400_000_000)).unwrap_or(0)
}

/// A boolean option of Spark's CSV, JSON or XML options read with Scala's
/// `toBoolean` (`multiLine`, `enableDateTimeParsingFallback`, every JSON
/// flag, XML `prefersDecimal`): Java's `equalsIgnoreCase` against `true` and
/// `false`, not trimmed. Anything else is a plain
/// `IllegalArgumentException` in Spark (no error class; Spark 4.2.1 and
/// 4.3.0 runs), here `KRISHIV_INVALID_FORMAT_OPTION_VALUE`.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` naming `format` and `name`.
pub fn option_to_boolean(format: &str, name: &str, value: &str) -> Result<bool, KrishivError> {
    if java_equals_ignore_case(value, "true") {
        Ok(true)
    } else if java_equals_ignore_case(value, "false") {
        Ok(false)
    } else {
        Err(krishiv_common::error::KrishivInvalidFormatOptionValue {
            value: format!("'{value}'"),
            option: format!("\"{name}\""),
            format: format!("\"{format}\""),
            reason: "it is neither true nor false".to_owned(),
        }
        .into())
    }
}

/// A boolean option read with `CSVOptions.getBool` / `XmlOptions.getBool`
/// (`header`, `quoteAll`, `escapeQuotes`, `ignoreLeadingWhiteSpace`, XML
/// `excludeAttribute`, ...): the value lower-cased with `Locale.ROOT` must be
/// `true` or `false` (not trimmed), else `_LEGACY_ERROR_TEMP_2147` naming the
/// option (Spark 4.2.1 and 4.3.0 runs).
///
/// # Errors
/// `_LEGACY_ERROR_TEMP_2147`.
pub fn option_get_bool(name: &str, value: &str) -> Result<bool, KrishivError> {
    match value.to_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(krishiv_common::error::LegacyErrorTemp2147 {
            param_name: name.to_owned(),
        }
        .into()),
    }
}

/// A boolean option of a data source that reads it through Spark's
/// `DataSourceOptions` cast (Avro's `ignoreExtension` and
/// `positionalFieldMatching`): Java's `equalsIgnoreCase` against `true` and
/// `false`, not trimmed, as `toBoolean`; anything else is
/// `STDS_INVALID_OPTION_VALUE.WITH_MESSAGE` with `Cannot cast value '<v>' to
/// Boolean.` (Spark 4.2.1 and 4.3.0 runs,
/// `tests/fixtures/spark-<v>/file-bool-options.json`).
///
/// # Errors
/// `STDS_INVALID_OPTION_VALUE.WITH_MESSAGE` naming `name`.
pub fn option_source_boolean(name: &str, value: &str) -> Result<bool, KrishivError> {
    if java_equals_ignore_case(value, "true") {
        Ok(true)
    } else if java_equals_ignore_case(value, "false") {
        Ok(false)
    } else {
        Err(krishiv_common::error::StdsInvalidOptionValueWithMessage {
            option_name: name.to_owned(),
            message: format!("Cannot cast value '{value}' to Boolean."),
        }
        .into())
    }
}

/// Java's `String.equalsIgnoreCase` for an ASCII lower-case `word`: equal
/// UTF-16 lengths, and each pair of units equal after `Character.toUpperCase`
/// or, failing that, `Character.toLowerCase` of the upper-cased ones (so the
/// long s `\u{17f}` matches `s`, and the Kelvin sign `\u{212a}` matches `k`).
fn java_equals_ignore_case(value: &str, word: &str) -> bool {
    if value.encode_utf16().count() != word.len() || value.chars().count() != word.len() {
        return false;
    }
    value.chars().zip(word.chars()).all(|(a, b)| {
        if a == b {
            return true;
        }
        let upper = |c: char| {
            let mut it = c.to_uppercase();
            match (it.next(), it.next()) {
                (Some(u), None) => u,
                _ => c,
            }
        };
        let lower = |c: char| {
            let mut it = c.to_lowercase();
            match (it.next(), it.next()) {
                (Some(l), None) => l,
                _ => c,
            }
        };
        let (ua, ub) = (upper(a), upper(b));
        ua == ub || lower(ua) == lower(ub)
    })
}

#[cfg(test)]
mod tests;
