// SPDX-License-Identifier: Apache-2.0
//! The bytes of one Hive text field as a value: `LazySimpleSerDe`'s casts, which are neither Spark's
//! `CAST` nor the CSV reader's. Checked against `tests/fixtures/spark-{3.5.9,4.2.0}/hive-text.json`.

use std::borrow::Cow;

use arrow_schema::Field;
use krishiv_kernels::datetime_pattern::legacy::rebase_julian_days;
use krishiv_kernels::text::{java_parse_double, java_parse_float, java_parse_integral};

use crate::csv::convert::{Kind, Val};
use crate::error::{Result, unsupported};
use crate::text::{Charset, spark_type_name};

/// The metadata key of a field declared `CHAR(n)` or `VARCHAR(n)`, as in Spark's own field metadata.
pub(crate) const CHAR_VARCHAR_KEY: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// The digits a `HiveDecimal` holds, before and after the point together.
const HIVE_DECIMAL_DIGITS: usize = 38;

/// The type of a scalar field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Cell {
    Bool,
    Int(u32),
    F32,
    F64,
    Decimal(u8, u8),
    Str,
    /// Cut to the length and padded to it.
    Char(usize),
    /// Cut to the length.
    Varchar(usize),
    Bin,
    Date,
    Timestamp,
}

impl Cell {
    /// The type of `f`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a type a Hive text table cannot hold.
    pub(super) fn of(f: &Field) -> Result<Self> {
        let refused = || {
            unsupported(format!(
                "a Hive text table with a column of type {}",
                spark_type_name(f.data_type())
            ))
        };
        Ok(match Kind::of(f.data_type()).map_err(|_| refused())? {
            Kind::Bool => Self::Bool,
            Kind::Int(bits) => Self::Int(bits),
            Kind::F32 => Self::F32,
            Kind::F64 => Self::F64,
            Kind::Decimal(p, s) => Self::Decimal(p, u8::try_from(s).map_err(|_| refused())?),
            Kind::Str => match f.metadata().get(CHAR_VARCHAR_KEY) {
                None => Self::Str,
                Some(declared) => char_varchar(declared).ok_or_else(refused)?,
            },
            Kind::Bin => Self::Bin,
            Kind::Date => Self::Date,
            Kind::Timestamp => Self::Timestamp,
            _ => return Err(refused()),
        })
    }

    /// The value of a field's `raw` bytes, or `None` when they are not one. `escape` is the byte
    /// `ESCAPED BY` names: only text columns take it out, so an escaped number is no number.
    pub(super) fn read(self, raw: &[u8], escape: Option<u8>) -> Option<Val> {
        let text = || Charset::Utf8.decode(raw);
        match self {
            Self::Bool if raw.eq_ignore_ascii_case(b"true") => Some(Val::Bool(true)),
            Self::Bool if raw.eq_ignore_ascii_case(b"false") => Some(Val::Bool(false)),
            Self::Int(bits) => integer(raw, bits).map(Val::I64),
            Self::F32 if maybe_number(raw) => java_parse_float(&text()).map(Val::F32),
            Self::F64 if maybe_number(raw) => java_parse_double(&text()).map(Val::F64),
            Self::Bool | Self::F32 | Self::F64 => None,
            Self::Decimal(p, s) => decimal(raw, p, s).map(Val::I128),
            Self::Str => Some(Val::Text(string(raw, escape))),
            Self::Char(n) => {
                let s = string(raw, escape);
                let mut out: String = s.chars().take(n).collect();
                out.truncate(out.trim_end_matches(' ').len());
                let have = out.chars().count();
                out.extend(std::iter::repeat_n(' ', n.saturating_sub(have)));
                Some(Val::Text(out))
            }
            Self::Varchar(n) => Some(Val::Text(string(raw, escape).chars().take(n).collect())),
            Self::Bin => Some(Val::Bytes(binary(raw))),
            Self::Date => date(&text()).map(Val::I64),
            // Hive reads the text as ASCII, so another alphabet's digits are none here, unlike in a date.
            Self::Timestamp => std::str::from_utf8(raw)
                .ok()
                .filter(|s| s.is_ascii())
                .and_then(timestamp)
                .map(Val::I64),
        }
    }
}

/// `CHAR(n)` or `VARCHAR(n)`, in any case.
fn char_varchar(declared: &str) -> Option<Cell> {
    let declared = declared.trim().to_ascii_lowercase();
    let (name, rest) = declared.split_once('(')?;
    let n: usize = rest.strip_suffix(')')?.trim().parse().ok()?;
    match name.trim() {
        "char" | "character" => Some(Cell::Char(n)),
        "varchar" => Some(Cell::Varchar(n)),
        _ => None,
    }
}

/// `raw` without its escapes: `n` and `r` after the escape are the line end characters, any other byte
/// stands for itself, and an escape that ends the field stays.
pub(super) fn unescape(raw: &[u8], escape: Option<u8>) -> Cow<'_, [u8]> {
    let Some(escape) = escape.filter(|e| raw.contains(e)) else {
        return Cow::Borrowed(raw);
    };
    let mut out = Vec::with_capacity(raw.len());
    let mut bytes = raw.iter().copied();
    while let Some(b) = bytes.next() {
        if b != escape {
            out.push(b);
            continue;
        }
        out.push(match bytes.next() {
            Some(b'n') => b'\n',
            Some(b'r') => b'\r',
            Some(other) => other,
            None => escape,
        });
    }
    Cow::Owned(out)
}

fn string(raw: &[u8], escape: Option<u8>) -> String {
    Charset::Utf8.decode(&unescape(raw, escape)).into_owned()
}

/// Hive's `LazyUtils.isNumberMaybe`, asked before any parse: one or two bytes without a digit, and four
/// that start with `N` (so `NaN` and a space, too), are no number.
fn maybe_number(raw: &[u8]) -> bool {
    match raw {
        [_] | [_, _] => raw.iter().any(u8::is_ascii_digit),
        [] | [b'N', _, _, _] => false,
        _ => true,
    }
}

/// Hive's `LazyLong.parseLong` and its narrower forms: an optional sign and digits; a fraction is checked
/// and dropped.
fn integer(raw: &[u8], bits: u32) -> Option<i64> {
    if !maybe_number(raw) {
        return None;
    }
    let (negative, digits) = match raw {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, raw),
    };
    let (whole, fraction) = match digits.iter().position(|&b| b == b'.') {
        Some(at) => (digits.get(..at)?, digits.get(at + 1..)?),
        None => (digits, &[][..]),
    };
    if !fraction.iter().all(u8::is_ascii_digit) {
        return None;
    }
    // Summed below zero, where the smallest value fits.
    let mut v: i64 = 0;
    for b in whole {
        let digit = b.is_ascii_digit().then(|| i64::from(b - b'0'))?;
        v = v.checked_mul(10)?.checked_sub(digit)?;
    }
    let v = if negative { v } else { v.checked_neg()? };
    let bound = 1_i64.checked_shl(bits.saturating_sub(1))?;
    (bits >= 64 || (v >= bound.saturating_neg() && v < bound)).then_some(v)
}

/// A `HiveDecimal` of the text, rounded half up into `DECIMAL(precision, scale)`.
///
/// Hive rounds three times: the digits as written to 38, the value after the exponent to the scale that
/// leaves 38 digits, and that to the column's scale. The integer part as written has at most 38 digits,
/// whatever the exponent.
fn decimal(raw: &[u8], precision: u8, scale: u8) -> Option<i128> {
    let (negative, body) = match raw {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, raw),
    };
    let (mantissa, exponent) = match body.iter().position(|b| matches!(b, b'e' | b'E')) {
        Some(at) => (body.get(..at)?, exponent(body.get(at + 1..)?)?),
        None => (body, 0),
    };
    let (whole, fraction) = match mantissa.iter().position(|&b| b == b'.') {
        Some(at) => (mantissa.get(..at)?, mantissa.get(at + 1..)?),
        None => (mantissa, &[][..]),
    };
    let digits = |s: &[u8]| s.iter().all(u8::is_ascii_digit);
    if (whole.is_empty() && fraction.is_empty()) || !digits(whole) || !digits(fraction) {
        return None;
    }
    let zeros = whole.iter().take_while(|&&b| b == b'0').count();
    let whole = whole.get(zeros..)?;
    let room = HIVE_DECIMAL_DIGITS.checked_sub(whole.len())?;
    let kept = fraction.get(..room).unwrap_or(fraction);
    let up = fraction.get(room).is_some_and(|&b| b >= b'5');
    let v = whole.iter().chain(kept).try_fold(0_i128, |v, b| {
        v.checked_mul(10)?.checked_add(i128::from(b - b'0'))
    })?;
    let v = v.checked_add(i128::from(up))?;
    if v == 0 {
        return Some(0);
    }
    let most = i32::try_from(HIVE_DECIMAL_DIGITS).ok()?;
    let held_scale = i32::try_from(kept.len()).ok()?.checked_sub(exponent)?;
    let (v, held_scale) = if held_scale < 0 {
        (v.checked_mul(ten_to(-held_scale)?)?, 0)
    } else {
        (v, held_scale)
    };
    let integral = i32::try_from(v.checked_ilog10()?).ok()? + 1 - held_scale;
    if integral > most {
        return None;
    }
    let held = held_scale.min(most - integral.max(0));
    // Spark 4.2.0 and 3.5.9: 99999999999999999999999999999999999999e-76 is 0, not 1e-38.
    let v = match held_scale - held {
        38.. => 0,
        dropped => half_up(v, dropped)?,
    };
    let scale = i32::from(scale);
    let v = if scale >= held {
        v.checked_mul(ten_to(scale - held)?)?
    } else {
        half_up(v, held - scale)?
    };
    (v < ten_to(i32::from(precision))?).then_some(if negative { -v } else { v })
}

/// The number after an `e`, with an optional sign; Hive takes none of three digits or more.
fn exponent(raw: &[u8]) -> Option<i32> {
    let (sign, digits) = match raw {
        [b'-', rest @ ..] => (-1, rest),
        [b'+', rest @ ..] => (1, rest),
        _ => (1, raw),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let v = digits
        .iter()
        .fold(0_i32, |v, b| (v * 10 + i32::from(b - b'0')).min(100));
    (v < 100).then_some(sign * v)
}

fn ten_to(power: i32) -> Option<i128> {
    10_i128.checked_pow(u32::try_from(power).ok()?)
}

/// `v` without its last `digits` digits (at most 38), half up.
fn half_up(v: i128, digits: i32) -> Option<i128> {
    if digits == 0 {
        return Some(v);
    }
    let unit = ten_to(digits)?;
    Some(v / unit + i128::from(v % unit >= unit / 2))
}

/// Hive's `LazyBinary`: base64 when every byte could be of it, else the bytes themselves; also the bytes
/// themselves when nothing decodes.
fn binary(raw: &[u8]) -> Vec<u8> {
    let sextet = |b: u8| {
        Some(match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        })
    };
    let could_be =
        |b: &u8| matches!(b, b'=' | b' ' | b'\n' | b'\r' | b'\t') || sextet(*b).is_some();
    if !raw.iter().all(could_be) {
        return raw.to_vec();
    }
    let mut out = Vec::with_capacity(raw.len() / 4 * 3 + 2);
    let (mut held, mut bits) = (0_u32, 0_u32);
    // The first `=` ends the data.
    for six in raw
        .iter()
        .take_while(|&&b| b != b'=')
        .filter_map(|&b| sextet(b))
    {
        held = (held << 6 | u32::from(six)) & 0xffff;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.extend((held >> bits).to_le_bytes().first());
        }
    }
    if out.is_empty() { raw.to_vec() } else { out }
}

/// `yyyy-[m]m-[d]d` with a month of 1 to 12 and a day of 1 to 31, as `java.sql.Date` and `Timestamp`
/// split it: the day the label names in the calendar those classes keep, days since the epoch.
fn label(s: &str) -> Option<i64> {
    let mut parts = s.splitn(3, '-');
    let mut part = |least: usize, most: usize| {
        let p = parts.next()?;
        let len = p.encode_utf16().count();
        (least..=most).contains(&len).then_some(p)
    };
    let (y, m, d) = (part(4, 4)?, part(1, 2)?, part(1, 2)?);
    let int = |s| java_parse_integral(s, 32);
    let (y, m, d) = (int(y)?, int(m)?, int(d)?);
    ((1..=12).contains(&m) && (1..=31).contains(&d)).then(|| hybrid_day(y, m, d))
}

/// The day of a label in the calendar that is Julian up to 1582-10-04 and Gregorian from 1582-10-15. A day
/// the month lacks runs into the next month; the ten labels in the gap are read as Julian.
fn hybrid_day(y: i64, m: i64, d: i64) -> i64 {
    let shift = (14 - m) / 12;
    let (y1, m1) = (y + 4800 - shift, m + 12 * shift - 3);
    let day = d + (153 * m1 + 2) / 5 + 365 * y1 + y1.div_euclid(4) - 2_440_588;
    if (y, m, d) < (1582, 10, 15) {
        day - 32_083
    } else {
        day - y1.div_euclid(100) + y1.div_euclid(400) - 32_045
    }
}

/// `java.sql.Date.valueOf`, then Spark's change of calendar, which keeps the label.
fn date(s: &str) -> Option<i64> {
    label(s).map(rebase_julian_days)
}

/// `java.sql.Timestamp.valueOf` with UTC for the JVM's zone, in microseconds: hours, minutes and seconds
/// past their range run over, digits past the sixth are cut.
fn timestamp(s: &str) -> Option<i64> {
    let s = s.trim_matches(|c: char| c <= ' ');
    let (day, time) = s.split_once(' ')?;
    let day = label(day)?;
    let mut parts = time.splitn(3, ':');
    let int = |s| java_parse_integral(s, 32);
    let (hour, minute, rest) = (int(parts.next()?)?, int(parts.next()?)?, parts.next()?);
    let (second, micros) = match rest.split_once('.') {
        None => (int(rest)?, 0),
        Some((second, fraction)) => {
            let len = fraction.encode_utf16().count();
            if !(1..=9).contains(&len) || fraction.starts_with(['+', '-']) {
                return None;
            }
            let scale = 10_i64.checked_pow(u32::try_from(9 - len).ok()?)?;
            (int(second)?, int(fraction)?.checked_mul(scale)? / 1000)
        }
    };
    let seconds = hour * 3600 + minute * 60 + second;
    let day = rebase_julian_days(day + seconds.div_euclid(86_400));
    day.checked_mul(86_400)?
        .checked_add(seconds.rem_euclid(86_400))?
        .checked_mul(1_000_000)?
        .checked_add(micros)
}
