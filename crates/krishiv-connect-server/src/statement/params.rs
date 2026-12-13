// SPDX-License-Identifier: Apache-2.0
//! The statement API's `parameters` (HQ10, engine row HQ-E4): named (`:name`) and positional (`?`)
//! values, each a JSON scalar or `{"value": .., "type": ..}`, turned into the literals
//! `Session::bind_sql_args` writes into the text, as Spark Connect's parameterised `SqlCommand`
//! does. Values only, never identifiers; no value is ever spliced as text by this module.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_plan::{Expr, Literal, SqlArgs};
use krishiv_types::{DataType, DecimalType};
use serde_json::{Map, Value};

use super::model::RequestError;

/// The most parameters one statement takes.
pub(crate) const MAX_PARAMETERS: usize = 1024;

/// The types a parameter may name (`type`), for the refusal's text.
const TYPES: &str = "BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, DECIMAL(p,s), STRING, \
                     DATE, TIMESTAMP, TIMESTAMP_NTZ";

fn invalid(reason: impl Into<String>) -> RequestError {
    RequestError::Invalid(reason.into())
}

/// The `parameters` field: an array is positional, an object is named, absent or null is none.
///
/// # Errors
/// [`RequestError::Invalid`] naming the first parameter that is wrong.
pub(crate) fn parse_parameters(value: Option<&Value>) -> Result<SqlArgs, RequestError> {
    match value {
        None | Some(Value::Null) => Ok(SqlArgs::None),
        Some(Value::Array(items)) => {
            if items.len() > MAX_PARAMETERS {
                return Err(too_many());
            }
            items
                .iter()
                .enumerate()
                .map(|(i, v)| entry(v).map_err(|e| at(&format!("parameters[{i}]"), e)))
                .collect::<Result<Vec<_>, _>>()
                .map(SqlArgs::Positional)
        }
        Some(Value::Object(items)) => {
            if items.len() > MAX_PARAMETERS {
                return Err(too_many());
            }
            let mut named = BTreeMap::new();
            for (name, v) in items {
                if !is_name(name) {
                    return Err(invalid(format!(
                        "the parameter name {name:?} must be letters, digits and underscores, not starting with a digit"
                    )));
                }
                named.insert(
                    name.clone(),
                    entry(v).map_err(|e| at(&format!("parameters.{name}"), e))?,
                );
            }
            Ok(SqlArgs::Named(named))
        }
        Some(_) => Err(invalid(
            "parameters must be an array (positional) or an object (named)",
        )),
    }
}

fn too_many() -> RequestError {
    invalid(format!("at most {MAX_PARAMETERS} parameters"))
}

fn at(place: &str, error: RequestError) -> RequestError {
    match error {
        RequestError::Invalid(reason) => invalid(format!("{place}: {reason}")),
        other => other,
    }
}

fn is_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// One parameter: a bare JSON scalar, or an object with `value` and optionally `type`.
fn entry(value: &Value) -> Result<Arc<Expr>, RequestError> {
    let literal = match value {
        Value::Object(m) => typed(m)?,
        scalar => untyped(scalar)?,
    };
    Ok(Arc::new(Expr::literal(literal)))
}

/// A value with no type: a string, boolean or number is the Spark literal that text would be
/// (`INT` when it fits, else `BIGINT`; a fraction or exponent is `DOUBLE`).
fn untyped(value: &Value) -> Result<Literal, RequestError> {
    match value {
        Value::Null => Ok(Literal::Null(None)),
        Value::Bool(b) => Ok(Literal::Boolean(*b)),
        Value::String(s) => Ok(Literal::String(s.clone())),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i32::try_from(i).map_or(Literal::Long(i), Literal::Integer))
            } else if n.is_u64() {
                Err(invalid(
                    "an integer past BIGINT needs {\"value\": \"..\", \"type\": \"DECIMAL(p,s)\"}",
                ))
            } else {
                n.as_f64()
                    .map(Literal::Double)
                    .ok_or_else(|| invalid("a number that is not finite"))
            }
        }
        Value::Array(_) | Value::Object(_) => {
            Err(invalid("a value must be a string, number, boolean or null"))
        }
    }
}

fn typed(m: &Map<String, Value>) -> Result<Literal, RequestError> {
    for key in m.keys() {
        if key != "value" && key != "type" {
            return Err(invalid(format!("unknown field {key}")));
        }
    }
    let Some(value) = m.get("value") else {
        return Err(invalid("an object parameter needs a value"));
    };
    let Some(ty) = m.get("type") else {
        return untyped(value);
    };
    let Some(ty) = ty.as_str() else {
        return Err(invalid("type must be a string"));
    };
    let ty = ty.trim().to_ascii_uppercase();
    if value.is_null() {
        return null_of(&ty).map(|t| Literal::Null(Some(t)));
    }
    let text = match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => return Err(invalid("a value must be a string, number, boolean or null")),
    };
    match ty.as_str() {
        "BOOLEAN" => match text.to_ascii_lowercase().as_str() {
            "true" => Ok(Literal::Boolean(true)),
            "false" => Ok(Literal::Boolean(false)),
            _ => Err(invalid(format!("{text:?} is not a BOOLEAN"))),
        },
        "TINYINT" | "BYTE" => int(&text, &ty).and_then(|i| {
            i8::try_from(i)
                .map(Literal::Byte)
                .map_err(|_| out_of_range(&text, &ty))
        }),
        "SMALLINT" | "SHORT" => int(&text, &ty).and_then(|i| {
            i16::try_from(i)
                .map(Literal::Short)
                .map_err(|_| out_of_range(&text, &ty))
        }),
        "INT" | "INTEGER" => int(&text, &ty).and_then(|i| {
            i32::try_from(i)
                .map(Literal::Integer)
                .map_err(|_| out_of_range(&text, &ty))
        }),
        "BIGINT" | "LONG" => int(&text, &ty).map(Literal::Long),
        "FLOAT" | "REAL" => text
            .trim()
            .parse::<f32>()
            .map(Literal::Float)
            .map_err(|_| invalid(format!("{text:?} is not a FLOAT"))),
        "DOUBLE" => text
            .trim()
            .parse::<f64>()
            .map(Literal::Double)
            .map_err(|_| invalid(format!("{text:?} is not a DOUBLE"))),
        "STRING" => Ok(Literal::String(text)),
        "DATE" => parse_date(text.trim()).map(Literal::Date),
        "TIMESTAMP" | "TIMESTAMP_LTZ" => parse_timestamp(text.trim(), true).map(Literal::Timestamp),
        "TIMESTAMP_NTZ" => parse_timestamp(text.trim(), false).map(Literal::TimestampNtz),
        other => match decimal_type(other)? {
            Some(dt) => decimal(&text, dt),
            None => Err(unsupported(other)),
        },
    }
}

fn unsupported(ty: &str) -> RequestError {
    invalid(format!(
        "the type {ty} is not supported; use one of {TYPES}"
    ))
}

fn out_of_range(text: &str, ty: &str) -> RequestError {
    invalid(format!("{text:?} is out of range for {ty}"))
}

/// The type of a typed `NULL`.
fn null_of(ty: &str) -> Result<DataType, RequestError> {
    Ok(match ty {
        "BOOLEAN" => DataType::Boolean,
        "TINYINT" | "BYTE" => DataType::Byte,
        "SMALLINT" | "SHORT" => DataType::Short,
        "INT" | "INTEGER" => DataType::Integer,
        "BIGINT" | "LONG" => DataType::Long,
        "FLOAT" | "REAL" => DataType::Float,
        "DOUBLE" => DataType::Double,
        "STRING" => DataType::String,
        "DATE" => DataType::Date,
        "TIMESTAMP" | "TIMESTAMP_LTZ" => DataType::Timestamp,
        "TIMESTAMP_NTZ" => DataType::TimestampNtz,
        other => match decimal_type(other)? {
            Some(dt) => DataType::Decimal(dt),
            None => return Err(unsupported(other)),
        },
    })
}

fn int(text: &str, ty: &str) -> Result<i64, RequestError> {
    text.trim()
        .parse::<i64>()
        .map_err(|_| invalid(format!("{text:?} is not a {ty}")))
}

/// `DECIMAL(p,s)` (spaces allowed) as its type, `None` when `ty` is not a decimal at all.
fn decimal_type(ty: &str) -> Result<Option<DecimalType>, RequestError> {
    let Some(rest) = ty
        .strip_prefix("DECIMAL")
        .or_else(|| ty.strip_prefix("DEC"))
    else {
        return Ok(None);
    };
    let rest = rest.trim();
    let inner = rest
        .strip_prefix('(')
        .and_then(|r| r.strip_suffix(')'))
        .ok_or_else(|| invalid("a decimal type is written DECIMAL(precision,scale)"))?;
    let (p, s) = inner.split_once(',').unwrap_or((inner, "0"));
    let parse = |t: &str| {
        t.trim()
            .parse::<u32>()
            .map_err(|_| invalid("a decimal's precision and scale are whole numbers"))
    };
    DecimalType::try_new(parse(p)?, parse(s)?)
        .map(Some)
        .map_err(|_| invalid("a decimal's precision is 1 to 38 and its scale 0 to the precision"))
}

/// The decimal `text` with exactly the type's scale or fewer fraction digits.
fn decimal(text: &str, dt: DecimalType) -> Result<Literal, RequestError> {
    let bad = || {
        invalid(format!(
            "{text:?} is not a DECIMAL({},{})",
            dt.precision(),
            dt.scale()
        ))
    };
    let t = text.trim();
    let (negative, digits) = match t.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let all_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if (whole.is_empty() && fraction.is_empty()) || !all_digits(whole) || !all_digits(fraction) {
        return Err(bad());
    }
    if fraction.len() > usize::from(dt.scale()) {
        return Err(invalid(format!(
            "{text:?} has more fraction digits than DECIMAL({},{}) holds",
            dt.precision(),
            dt.scale()
        )));
    }
    let padded = format!(
        "{whole}{fraction:0<width$}",
        width = usize::from(dt.scale())
    );
    let trimmed = padded.trim_start_matches('0');
    if trimmed.len() > usize::from(dt.precision()) {
        return Err(invalid(format!(
            "{text:?} has more digits than DECIMAL({},{}) holds",
            dt.precision(),
            dt.scale()
        )));
    }
    let magnitude: i128 = if trimmed.is_empty() {
        0
    } else {
        trimmed.parse().map_err(|_| bad())?
    };
    Ok(Literal::Decimal {
        unscaled: if negative { -magnitude } else { magnitude },
        data_type: dt,
    })
}

/// Days since 1970-01-01 of `YYYY-MM-DD` (proleptic Gregorian, years 0001 to 9999).
fn parse_date(text: &str) -> Result<i32, RequestError> {
    let bad = || invalid(format!("{text:?} is not a DATE (YYYY-MM-DD)"));
    let mut parts = text.split('-');
    let (Some(y), Some(m), Some(d), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad());
    };
    let number = |s: &str, width: usize| {
        (s.len() == width && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse::<i64>().ok())
            .flatten()
    };
    let (Some(y), Some(m), Some(d)) = (number(y, 4), number(m, 2), number(d, 2)) else {
        return Err(bad());
    };
    if !(1..=9999).contains(&y) || !(1..=12).contains(&m) || d < 1 || d > days_in_month(y, m) {
        return Err(bad());
    }
    i32::try_from(days_from_civil(y, m, d)).map_err(|_| bad())
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        2 if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Howard Hinnant's `days_from_civil`.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Microseconds since the epoch of `YYYY-MM-DD[ T]HH:MM:SS[.f]` with, for a `TIMESTAMP`, an
/// optional `Z` or `+HH:MM` offset (none: UTC); a `TIMESTAMP_NTZ` takes no offset.
fn parse_timestamp(text: &str, with_zone: bool) -> Result<i64, RequestError> {
    let bad = || {
        invalid(format!(
            "{text:?} is not a timestamp (YYYY-MM-DD HH:MM:SS[.ffffff]{})",
            if with_zone { "[Z|+HH:MM]" } else { "" }
        ))
    };
    let (date, rest) = text.split_once([' ', 'T']).ok_or_else(bad)?;
    let days = i64::from(parse_date(date)?);
    let (clock, offset) = if let Some(c) = rest.strip_suffix('Z') {
        (c, 0)
    } else if let Some(at) = rest.rfind(['+', '-']).filter(|&at| at > 0) {
        let (c, o) = rest.split_at(at);
        let sign = if o.starts_with('-') { -1 } else { 1 };
        let (h, m) = o[1..].split_once(':').ok_or_else(bad)?;
        let (h, m) = (
            h.parse::<i64>().map_err(|_| bad())?,
            m.parse::<i64>().map_err(|_| bad())?,
        );
        if h > 18 || m > 59 || h * 60 + m > 18 * 60 {
            return Err(bad());
        }
        (c, sign * (h * 3600 + m * 60))
    } else {
        (rest, 0)
    };
    if !with_zone && clock.len() != rest.len() {
        return Err(bad());
    }
    let (hms, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    let mut parts = hms.split(':');
    let (Some(h), Some(mi), Some(s), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad());
    };
    let two = |t: &str| {
        (t.len() == 2 && t.bytes().all(|b| b.is_ascii_digit()))
            .then(|| t.parse::<i64>().ok())
            .flatten()
    };
    let (Some(h), Some(mi), Some(s)) = (two(h), two(mi), two(s)) else {
        return Err(bad());
    };
    if h > 23
        || mi > 59
        || s > 59
        || fraction.len() > 6
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(bad());
    }
    let micros = if fraction.is_empty() {
        0
    } else {
        format!("{fraction:0<6}")
            .parse::<i64>()
            .map_err(|_| bad())?
    };
    let seconds = days * 86_400 + h * 3600 + mi * 60 + s - offset;
    Ok(seconds * 1_000_000 + micros)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn lit(v: &Value) -> Literal {
        match parse_parameters(Some(&json!([v]))).unwrap() {
            SqlArgs::Positional(mut a) => match &a.remove(0).node {
                krishiv_plan::ExprNode::Literal(l) => l.clone(),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        }
    }

    fn refused(v: &Value) -> String {
        match parse_parameters(Some(v)) {
            Err(RequestError::Invalid(r)) => r,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn an_array_is_positional_an_object_named_and_absent_is_none() {
        assert!(matches!(parse_parameters(None).unwrap(), SqlArgs::None));
        assert!(matches!(
            parse_parameters(Some(&json!([1, "a"]))).unwrap(),
            SqlArgs::Positional(a) if a.len() == 2
        ));
        assert!(matches!(
            parse_parameters(Some(&json!({"x": 1}))).unwrap(),
            SqlArgs::Named(m) if m.contains_key("x")
        ));
        assert!(refused(&json!(5)).contains("array"));
    }

    #[test]
    fn bare_values_are_the_literals_their_text_would_be() {
        assert_eq!(lit(&json!(7)), Literal::Integer(7));
        assert_eq!(lit(&json!(5_000_000_000_i64)), Literal::Long(5_000_000_000));
        assert_eq!(lit(&json!(1.5)), Literal::Double(1.5));
        assert_eq!(lit(&json!("a'b")), Literal::String("a'b".into()));
        assert_eq!(lit(&json!(true)), Literal::Boolean(true));
        assert_eq!(lit(&json!(null)), Literal::Null(None));
        assert!(refused(&json!([[1]])).contains("parameters[0]"));
    }

    #[test]
    fn typed_values_are_checked_against_their_type() {
        assert_eq!(
            lit(&json!({"value": "12", "type": "tinyint"})),
            Literal::Byte(12)
        );
        assert!(refused(&json!([{"value": 300, "type": "TINYINT"}])).contains("out of range"));
        assert!(refused(&json!([{"value": "x", "type": "INT"}])).contains("not a INT"));
        assert_eq!(
            lit(&json!({"value": "-12.50", "type": "DECIMAL(10, 2)"})),
            Literal::Decimal {
                unscaled: -1250,
                data_type: DecimalType::try_new(10, 2).unwrap()
            }
        );
        assert!(refused(&json!([{"value": "1.234", "type": "DECIMAL(5,2)"}])).contains("fraction"));
        assert!(refused(&json!([{"value": "123456", "type": "DECIMAL(5,2)"}])).contains("digits"));
        assert!(refused(&json!([{"value": 1, "type": "ARRAY<INT>"}])).contains("not supported"));
        assert_eq!(
            lit(&json!({"value": null, "type": "DATE"})),
            Literal::Null(Some(DataType::Date))
        );
    }

    #[test]
    fn dates_and_timestamps_read_as_utc_unless_they_name_an_offset() {
        assert_eq!(
            lit(&json!({"value": "1970-01-02", "type": "DATE"})),
            Literal::Date(1)
        );
        assert_eq!(
            lit(&json!({"value": "2000-03-01", "type": "DATE"})),
            Literal::Date(11_017)
        );
        assert!(refused(&json!([{"value": "2001-02-29", "type": "DATE"}])).contains("not a DATE"));
        assert_eq!(
            lit(&json!({"value": "1970-01-01 00:00:01.5", "type": "TIMESTAMP"})),
            Literal::Timestamp(1_500_000)
        );
        assert_eq!(
            lit(&json!({"value": "1970-01-01T01:00:00+01:00", "type": "TIMESTAMP"})),
            Literal::Timestamp(0)
        );
        assert_eq!(
            lit(&json!({"value": "1970-01-01 00:00:00", "type": "TIMESTAMP_NTZ"})),
            Literal::TimestampNtz(0)
        );
        assert!(
            refused(&json!([{"value": "1970-01-01 00:00:00Z", "type": "TIMESTAMP_NTZ"}]))
                .contains("not a timestamp")
        );
    }

    #[test]
    fn names_are_plain_identifiers_and_the_count_is_bounded() {
        assert!(refused(&json!({"a b": 1})).contains("parameter name"));
        assert!(refused(&json!({"1a": 1})).contains("parameter name"));
        let many: Vec<Value> = (0..=MAX_PARAMETERS).map(|i| json!(i)).collect();
        assert!(refused(&Value::Array(many)).contains("at most"));
    }
}
