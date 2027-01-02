// SPDX-License-Identifier: Apache-2.0
//! Iceberg's JSON single-value serialisation (table spec appendix D, "JSON
//! single-value serialization"), as a REST catalog writes partition values and
//! column bounds in the answers of a server-planned scan, read into the binary
//! form the rest of the planner uses ([`super::bounds::encode`]).

use krishiv_io::ScalarValue;
use serde_json::Value;

use super::bounds::encode;
use super::entry::PartitionValue;
use super::types::IcebergType;

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// The partition value `v` of type `ty`; `None` when `v` is not a value of it.
/// A type Spark cannot read ([`super::bounds::decode`] has no value for it)
/// and an unknown one (`ty` is `None`) give [`PartitionValue::Unreadable`].
pub(crate) fn partition_value(v: &Value, ty: Option<&IcebergType>) -> Option<PartitionValue> {
    use IcebergType as T;
    if v.is_null() {
        return Some(PartitionValue::Null);
    }
    match ty {
        None
        | Some(
            T::Time | T::TimestampNs | T::TimestamptzNs | T::Unknown | T::Geometry | T::Geography,
        ) => Some(PartitionValue::Unreadable),
        Some(ty) => Some(PartitionValue::Value(encode(&scalar(v, ty)?, ty)?)),
    }
}

/// The column bound `v` of type `ty` in the binary form of a manifest's
/// bounds, or `None` when it cannot be told what it says (the file is then
/// kept by this bound).
///
/// The REST spec has typed values here; Java's client library writes the
/// manifest's bytes as hex. The two forms cannot be told apart for text and
/// for whole decimals (`"10"`, `"CAFE"`), so a text of hex digits only is no
/// bound of those types: a wrong bound would drop rows.
pub(crate) fn bound(v: &Value, ty: &IcebergType) -> Option<Vec<u8>> {
    use IcebergType as T;
    if let Value::String(s) = v
        && !matches!(ty, T::Fixed(_) | T::Binary)
        && let Some(bytes) = hex(s)
    {
        return match ty {
            T::String | T::Decimal { .. } => None,
            // Neither form of these types is ambiguous: a typed value is no
            // string, or has a `-` in it.
            _ => super::bounds::decode(&bytes, ty).map(|_| bytes),
        };
    }
    encode(&scalar(v, ty)?, ty)
}

/// `v` as a value of `ty`.
fn scalar(v: &Value, ty: &IcebergType) -> Option<ScalarValue> {
    use IcebergType as T;
    Some(match ty {
        T::Boolean => ScalarValue::Boolean(v.as_bool()?),
        T::Int => ScalarValue::Int32(i32::try_from(v.as_i64()?).ok()?),
        T::Long => ScalarValue::Int64(v.as_i64()?),
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the text is the shortest one of a float, so narrowing gives that float"
        )]
        T::Float => ScalarValue::Float32(float(v)? as f32),
        T::Double => ScalarValue::Float64(float(v)?),
        T::Decimal { precision, scale } => ScalarValue::Decimal128 {
            unscaled: decimal(v.as_str()?, *precision, *scale)?,
            precision: *precision,
            scale: i8::try_from(*scale).ok()?,
        },
        T::Date => ScalarValue::Date32(i32::try_from(date(v.as_str()?)?).ok()?),
        T::Timestamp => ScalarValue::TimestampMicros(timestamp(v.as_str()?)?),
        T::Timestamptz => {
            let s = v.as_str()?;
            let utc = s.strip_suffix("+00:00").or_else(|| s.strip_suffix('Z'))?;
            ScalarValue::TimestampMicros(timestamp(utc)?)
        }
        T::String | T::Uuid => ScalarValue::Utf8(v.as_str()?.to_owned()),
        T::Fixed(len) => {
            let bytes = hex(v.as_str()?)?;
            if u64::try_from(bytes.len()).ok()? != *len {
                return None;
            }
            ScalarValue::Binary(bytes)
        }
        T::Binary => ScalarValue::Binary(hex(v.as_str()?)?),
        T::Time | T::TimestampNs | T::TimestamptzNs | T::Unknown | T::Geometry | T::Geography => {
            return None;
        }
    })
}

/// A JSON number, or the text JSON has no number for.
fn float(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => match s.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        _ => v.as_f64(),
    }
}

/// The bytes of a text of hex digit pairs (either case).
fn hex(s: &str) -> Option<Vec<u8>> {
    let (pairs, rest) = s.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    pairs
        .iter()
        .map(|[hi, lo]| Some(digit(*hi)? << 4 | digit(*lo)?))
        .collect()
}

/// A decimal text (`"123.4500"`, `"2E+20"`) at `scale`; `None` when it needs
/// more digits than the type has.
fn decimal(s: &str, precision: u8, scale: u8) -> Option<i128> {
    let (mantissa, exponent) = match s.split_once(['E', 'e']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (negative, digits) = match mantissa.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, mantissa.strip_prefix('+').unwrap_or(mantissa)),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let mut unscaled: i128 = 0;
    for b in whole.bytes().chain(fraction.bytes()) {
        if !b.is_ascii_digit() {
            return None;
        }
        unscaled = unscaled
            .checked_mul(10)?
            .checked_add(i128::from(b - b'0'))?;
    }
    let shift = exponent
        .checked_sub(i32::try_from(fraction.len()).ok()?)?
        .checked_add(i32::from(scale))?;
    let power = 10_i128.checked_pow(shift.unsigned_abs());
    unscaled = match (unscaled, power) {
        (0, _) => 0,
        (n, Some(p)) if shift >= 0 => n.checked_mul(p)?,
        (n, Some(p)) if n % p == 0 => n / p,
        _ => return None,
    };
    if unscaled >= 10_i128.checked_pow(u32::from(precision))? {
        return None;
    }
    Some(if negative { -unscaled } else { unscaled })
}

/// The days since the epoch of an ISO date (a year of more than four digits
/// has a sign, as Java writes it).
fn date(s: &str) -> Option<i64> {
    let (negative, digits) = match s.as_bytes().first()? {
        b'-' => (true, s.get(1..)?),
        b'+' => (false, s.get(1..)?),
        _ => (false, s),
    };
    let mut parts = digits.split('-');
    let (year, month, day) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || !(4..=9).contains(&year.len()) {
        return None;
    }
    let year = number(year)?;
    let year = if negative { -year } else { year };
    let (month, day) = (two_digits(month)?, two_digits(day)?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=days_in_month).contains(&day) {
        return None;
    }
    // The proleptic Gregorian day count, in years that start in March.
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let of_era = y.rem_euclid(400);
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}

/// The microseconds since the epoch of `<date>T<HH:MM[:SS[.fraction]]>`.
fn timestamp(s: &str) -> Option<i64> {
    let (day, time) = s.split_once('T')?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut parts = time.split(':');
    let (hour, minute) = (two_digits(parts.next()?)?, two_digits(parts.next()?)?);
    let second = parts.next().map_or(Some(0), two_digits)?;
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    // Digits past the microsecond must be zeros: nothing is rounded away.
    let (micros, rest) = fraction.split_at_checked(6).unwrap_or((fraction, ""));
    if rest.bytes().any(|b| b != b'0') {
        return None;
    }
    let micros = match micros {
        "" => 0,
        m => number(m)? * 10_i64.pow(6 - u32::try_from(m.len()).ok()?),
    };
    let of_day = ((hour * 60 + minute) * 60 + second) * 1_000_000 + micros;
    date(day)?.checked_mul(MICROS_PER_DAY)?.checked_add(of_day)
}

/// Decimal digits only (no sign).
fn number(s: &str) -> Option<i64> {
    s.bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| s.parse().ok())?
}

fn two_digits(s: &str) -> Option<i64> {
    (s.len() == 2).then(|| number(s))?
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::plan::bounds::decode;

    fn read(v: &Value, ty: &IcebergType) -> Option<ScalarValue> {
        match partition_value(v, Some(ty))? {
            PartitionValue::Value(bytes) => decode(&bytes, ty),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_specs_examples_are_read() {
        use IcebergType as T;
        let micros = ScalarValue::TimestampMicros;
        for (value, ty, expected) in [
            (json!(true), T::Boolean, ScalarValue::Boolean(true)),
            (json!(34), T::Int, ScalarValue::Int32(34)),
            (json!(34), T::Long, ScalarValue::Int64(34)),
            (json!(0.1), T::Float, ScalarValue::Float32(0.1)),
            (json!(1.0), T::Double, ScalarValue::Float64(1.0)),
            (json!("2017-11-16"), T::Date, ScalarValue::Date32(17_486)),
            (json!("1969-12-31"), T::Date, ScalarValue::Date32(-1)),
            (json!("2000-02-29"), T::Date, ScalarValue::Date32(11_016)),
            (
                json!("2017-11-16T22:31:08.123456"),
                T::Timestamp,
                micros(1_510_871_468_123_456),
            ),
            (
                json!("2017-11-16T22:31:08.123+00:00"),
                T::Timestamptz,
                micros(1_510_871_468_123_000),
            ),
            (
                json!("iceberg"),
                T::String,
                ScalarValue::Utf8("iceberg".into()),
            ),
            (
                json!("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
                T::Uuid,
                ScalarValue::Utf8("f79c3e09-677c-4bbd-a479-3f349cb785e7".into()),
            ),
            (
                json!("000102ff"),
                T::Fixed(4),
                ScalarValue::Binary(vec![0, 1, 2, 255]),
            ),
            (
                json!("000102FF"),
                T::Binary,
                ScalarValue::Binary(vec![0, 1, 2, 255]),
            ),
        ] {
            assert_eq!(read(&value, &ty), Some(expected), "{value} as {ty:?}");
        }
    }

    #[test]
    fn decimals_are_read_at_the_types_scale() {
        for (text, scale, expected) in [
            ("14.20", 2, Some(1420)),
            ("-14.20", 2, Some(-1420)),
            ("14.2", 2, Some(1420)),
            ("14.200", 2, Some(1420)),
            ("14.201", 2, None),
            ("2E+3", 0, Some(2000)),
            ("0E-40", 0, Some(0)),
            ("1E+30", 0, None),
            ("", 0, None),
            (".", 0, None),
            ("1x", 0, None),
        ] {
            assert_eq!(decimal(text, 9, scale), expected, "{text}");
        }
    }

    #[test]
    fn a_value_of_another_type_is_none() {
        use IcebergType as T;
        for (value, ty) in [
            (json!("1"), T::Int),
            (json!(3_000_000_000_i64), T::Int),
            (json!(1.5), T::Long),
            (json!("2023-02-29"), T::Date),
            (json!("2023-13-01"), T::Date),
            (json!("2023-01-01T00:00:00"), T::Timestamptz),
            (json!("2023-01-01T00:00:00+00:00"), T::Timestamp),
            (json!("2023-01-01T24:00:00"), T::Timestamp),
            (json!("2023-01-01T00:00:00.0000001"), T::Timestamp),
            (json!("0001"), T::Fixed(3)),
            (json!("abc"), T::Binary),
            (json!("no-uuid"), T::Uuid),
        ] {
            assert_eq!(
                partition_value(&value, Some(&ty)),
                None,
                "{value} as {ty:?}"
            );
        }
    }

    #[test]
    fn nulls_and_types_without_a_spark_value() {
        let of = |v: Value, ty| partition_value(&v, ty);
        assert_eq!(of(json!(null), None), Some(PartitionValue::Null));
        assert_eq!(of(json!(1), None), Some(PartitionValue::Unreadable));
        assert_eq!(
            of(json!("10:00:00"), Some(&IcebergType::Time)),
            Some(PartitionValue::Unreadable)
        );
        // The v3 types that are never compared. A catalog may write their bounds as text, hex or an
        // object: none is a bound.
        for ty in &[
            IcebergType::Unknown,
            IcebergType::Geometry,
            IcebergType::Geography,
        ] {
            assert_eq!(of(json!(null), Some(ty)), Some(PartitionValue::Null));
            for v in [json!("POINT (1 2)"), json!("0101"), json!({ "x": 1.0 })] {
                let value = of(v.clone(), Some(ty));
                assert_eq!(value, Some(PartitionValue::Unreadable), "{v}");
                assert_eq!(bound(&v, ty), None, "{v}");
            }
        }
    }

    #[test]
    fn a_bound_that_could_be_either_form_is_dropped() {
        use IcebergType as T;
        assert_eq!(bound(&json!(7), &T::Int), Some(vec![7, 0, 0, 0]));
        assert_eq!(bound(&json!("07000000"), &T::Int), Some(vec![7, 0, 0, 0]));
        assert_eq!(bound(&json!("0700"), &T::Int), None);
        assert_eq!(
            bound(&json!("1970-01-02"), &T::Date),
            Some(vec![1, 0, 0, 0])
        );
        assert_eq!(bound(&json!("01000000"), &T::Date), Some(vec![1, 0, 0, 0]));
        assert_eq!(bound(&json!("zebra"), &T::String), Some(b"zebra".to_vec()));
        assert_eq!(bound(&json!("CAFE"), &T::String), None);
        let decimal = |scale| T::Decimal {
            precision: 9,
            scale,
        };
        assert_eq!(bound(&json!("1.0"), &decimal(1)), Some(vec![10]));
        assert_eq!(bound(&json!("10"), &decimal(0)), None);
        assert_eq!(bound(&json!("0A"), &T::Binary), Some(vec![10]));
    }
}
