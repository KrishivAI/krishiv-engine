// SPDX-License-Identifier: Apache-2.0
//! A cell value as a value of the column's type.
//!
//! Typed cells convert by value: a number reads into a numeric column (into
//! an integer column only when whole and in range), a date-time into a
//! `DATE` (its day), `TIMESTAMP_NTZ` (as written) or `TIMESTAMP` (as a wall
//! time in `timeZone`); a plain number into a date or timestamp column is an
//! Excel serial date (1900 date system). Text cells (numbers stored as text
//! included) are parsed as Spark parses text: numbers in Java's grammar,
//! `true`/`false`, dates under `dateFormat`, `TIMESTAMP_NTZ` under
//! `timestampNTZFormat`. Every column type reads the cell's text form
//! ([`display`]) into `STRING`. A value that does not convert, an error cell
//! and an impossible date read NULL, as Spark's default `PERMISSIVE` mode
//! reads malformed values.

use krishiv_common::error::KrishivError;
use krishiv_kernels::text::{
    java_double_string, java_parse_decimal, java_parse_double, java_parse_float,
    java_parse_integral,
};

use super::workbook::{Grid, Value};
use crate::csv::convert::{Kind, Val};
use crate::text::Datetimes;

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Excel's last serial date (9999-12-31) plus one.
const SERIAL_END: f64 = 2_958_466.0;

/// The text Excel would show for `v`, near enough: whole numbers without a
/// fraction, other numbers as Java prints a double, `true`/`false`, dates
/// as `yyyy-MM-dd`, date-times as `yyyy-MM-dd HH:mm:ss[.SSS]`, durations as
/// `[h]:mm:ss[.SSS]`. `None` for error cells and impossible dates.
pub(crate) fn display(grid: &Grid, v: &Value) -> Option<String> {
    Some(match v {
        Value::Number(x) => number_text(*x),
        Value::Text(_) | Value::Shared(_) => grid.text(v)?.to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::DateTime(Some(m)) => date_time_text(*m)?,
        Value::Duration(d) => duration_text(*d),
        Value::DateTime(None) | Value::Error => return None,
    })
}

fn number_text(x: f64) -> String {
    if x.fract() == 0.0 && x.abs() < 1e15 {
        format!("{x:.0}")
    } else {
        java_double_string(x)
    }
}

fn date_time_text(micros: i64) -> Option<String> {
    let t = chrono::DateTime::from_timestamp_micros(micros)?.naive_utc();
    Some(if micros.rem_euclid(MICROS_PER_DAY) == 0 {
        t.format("%Y-%m-%d").to_string()
    } else if micros.rem_euclid(1_000_000) == 0 {
        t.format("%Y-%m-%d %H:%M:%S").to_string()
    } else {
        t.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
    })
}

fn duration_text(days: f64) -> String {
    let millis = (days * 86_400_000.0).round();
    let sign = if millis < 0.0 { "-" } else { "" };
    let millis = millis.abs();
    let h = (millis / 3_600_000.0).floor();
    let m = (millis % 3_600_000.0 / 60_000.0).floor();
    let s = (millis % 60_000.0 / 1000.0).floor();
    let ms = millis % 1000.0;
    if ms == 0.0 {
        format!("{sign}{h:.0}:{m:02.0}:{s:02.0}")
    } else {
        format!("{sign}{h:.0}:{m:02.0}:{s:02.0}.{ms:03.0}")
    }
}

/// The local microseconds of an Excel serial date in the 1900 date system.
fn serial_micros(x: f64) -> Option<i64> {
    if !(0.0..SERIAL_END).contains(&x) {
        return None;
    }
    let d = calamine::ExcelDateTime::new(x, calamine::ExcelDateTimeType::DateTime, false);
    let (y, mo, day, h, mi, s, ms) = d.to_ymd_hms_milli();
    let date = chrono::NaiveDate::from_ymd_opt(i32::from(y), u32::from(mo), u32::from(day))?;
    let days = i64::from(chrono::Datelike::num_days_from_ce(&date)) - 719_163;
    Some(
        days * MICROS_PER_DAY
            + (i64::from(h) * 3600 + i64::from(mi) * 60 + i64::from(s)) * 1_000_000
            + i64::from(ms) * 1000,
    )
}

/// The local microseconds a cell stands for as a date-time, if any.
fn local_micros(v: &Value) -> Option<i64> {
    match v {
        Value::DateTime(m) => *m,
        Value::Number(x) => serial_micros(*x),
        _ => None,
    }
}

/// `v` as a value of `kind` (see the module docs).
///
/// # Errors
/// Only failures of the conversion itself (a time zone that cannot be
/// used), never a value that does not convert.
pub(crate) fn convert(
    grid: &Grid,
    v: &Value,
    kind: &Kind,
    dt: &Datetimes,
) -> Result<Val, KrishivError> {
    let text = grid.text(v);
    let null = Ok(Val::Null);
    match kind {
        Kind::Str => Ok(display(grid, v).map_or(Val::Null, Val::Text)),
        Kind::Bool => Ok(match (v, text) {
            (Value::Bool(b), _) => Val::Bool(*b),
            (_, Some(t)) if t.trim().eq_ignore_ascii_case("true") => Val::Bool(true),
            (_, Some(t)) if t.trim().eq_ignore_ascii_case("false") => Val::Bool(false),
            _ => Val::Null,
        }),
        Kind::Int(bits) => Ok(match (v, text) {
            (Value::Number(x), _) => {
                // A whole number prints exactly; the parse checks the range.
                if x.fract() == 0.0 && x.is_finite() {
                    java_parse_integral(&format!("{x:.0}"), *bits).map_or(Val::Null, Val::I64)
                } else {
                    Val::Null
                }
            }
            (_, Some(t)) => java_parse_integral(t.trim(), *bits).map_or(Val::Null, Val::I64),
            _ => Val::Null,
        }),
        Kind::F32 => Ok(match (v, text) {
            // Rust prints a double that reads back as itself; Java's
            // `Float.parseFloat` rounds it once.
            (Value::Number(x), _) => java_parse_float(&format!("{x}")).map_or(Val::Null, Val::F32),
            (_, Some(t)) => java_parse_float(t).map_or(Val::Null, Val::F32),
            _ => Val::Null,
        }),
        Kind::F64 => Ok(match (v, text) {
            (Value::Number(x), _) => Val::F64(*x),
            (_, Some(t)) => java_parse_double(t).map_or(Val::Null, Val::F64),
            _ => Val::Null,
        }),
        Kind::Decimal(p, s) => {
            let Ok(s) = u8::try_from(*s) else {
                return null;
            };
            let digits = match (v, text) {
                (Value::Number(x), _) if x.is_finite() => format!("{x}"),
                (_, Some(t)) => t.trim().to_owned(),
                _ => return null,
            };
            Ok(java_parse_decimal(&digits, *p, s).map_or(Val::Null, Val::I128))
        }
        Kind::Date => Ok(match (local_micros(v), text) {
            (Some(m), _) => Val::I64(m.div_euclid(MICROS_PER_DAY)),
            (None, Some(t)) => dt
                .parse_date(t)?
                .map_or(Val::Null, |d| Val::I64(i64::from(d))),
            _ => Val::Null,
        }),
        Kind::TimestampNtz => Ok(match (local_micros(v), text) {
            (Some(m), _) => Val::I64(m),
            (None, Some(t)) => dt.parse_ntz(t)?.map_or(Val::Null, Val::I64),
            _ => Val::Null,
        }),
        Kind::Timestamp => {
            let wall = match (local_micros(v), text) {
                (Some(m), _) => date_time_text(m),
                (None, Some(t)) => Some(t.to_owned()),
                _ => None,
            };
            Ok(match wall {
                Some(w) => dt.parse_timestamp(w.as_str())?.map_or(Val::Null, Val::I64),
                None => Val::Null,
            })
        }
        _ => null,
    }
}

/// Whether a column of `kind` can be read from Excel cells.
pub(crate) fn supported(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Str
            | Kind::Bool
            | Kind::Int(_)
            | Kind::F32
            | Kind::F64
            | Kind::Decimal(..)
            | Kind::Date
            | Kind::TimestampNtz
            | Kind::Timestamp
            | Kind::Null
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn texts() {
        let g = Grid::default();
        assert_eq!(display(&g, &Value::Number(42.0)).unwrap(), "42");
        assert_eq!(display(&g, &Value::Number(-0.0)).unwrap(), "-0");
        assert_eq!(display(&g, &Value::Number(1.5)).unwrap(), "1.5");
        assert_eq!(display(&g, &Value::Number(1e20)).unwrap(), "1.0E20");
        assert_eq!(display(&g, &Value::Bool(true)).unwrap(), "true");
        assert_eq!(
            display(&g, &Value::DateTime(Some(19_000 * MICROS_PER_DAY))).unwrap(),
            "2022-01-08"
        );
        assert_eq!(
            display(&g, &Value::DateTime(Some(MICROS_PER_DAY + 3_723_000_000))).unwrap(),
            "1970-01-02 01:02:03"
        );
        assert_eq!(
            display(&g, &Value::DateTime(Some(1_500))).unwrap(),
            "1970-01-01 00:00:00.001"
        );
        assert_eq!(display(&g, &Value::Duration(1.5)).unwrap(), "36:00:00");
        assert_eq!(display(&g, &Value::Duration(-0.5)).unwrap(), "-12:00:00");
        assert!(display(&g, &Value::Error).is_none());
        assert!(display(&g, &Value::DateTime(None)).is_none());
    }

    #[test]
    fn serials() {
        // 1900-01-01 is serial 1; 1900-03-01 is 61 (Excel counts a 1900-02-29).
        assert_eq!(serial_micros(1.0), Some(-25_567 * MICROS_PER_DAY));
        assert_eq!(serial_micros(61.0), Some(-25_508 * MICROS_PER_DAY));
        assert_eq!(serial_micros(60.0), None);
        assert_eq!(
            serial_micros(45_943.5),
            Some((20_374 * 24 + 12) * 3_600_000_000)
        );
        assert_eq!(serial_micros(-1.0), None);
        assert_eq!(serial_micros(SERIAL_END), None);
    }
}
