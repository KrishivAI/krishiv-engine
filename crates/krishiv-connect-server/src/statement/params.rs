// SPDX-License-Identifier: Apache-2.0
//! The statement API's `parameters` (HQ10, engine row HQ-E4): named (`:name`) and positional (`?`)
//! values, each a JSON scalar or `{"value": .., "type": ..}`, turned into the literals
//! `Session::bind_sql_args` writes into the text, as Spark Connect's parameterised `SqlCommand`
//! does. Values only, never identifiers; no value is ever spliced as text by this module.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_plan::{Expr, ExprNode, Literal, SqlArgs, TypedLiteralKind};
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
            let mut folded = std::collections::BTreeSet::new();
            for (name, v) in items {
                if !is_name(name) {
                    return Err(invalid(format!(
                        "the parameter name {name:?} must be letters, digits and underscores, not starting with a digit"
                    )));
                }
                // Spark matches names ignoring case by default: two that differ only in case would
                // silently keep one.
                if !folded.insert(name.to_ascii_lowercase()) {
                    return Err(invalid(format!(
                        "the parameter name {name:?} repeats another that differs only in case"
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
    let node = match value {
        Value::Object(m) => typed(m)?,
        scalar => ExprNode::Literal(untyped(scalar)?),
    };
    Ok(Arc::new(Expr::new(node)))
}

/// A value with no type: a string and a boolean are `STRING` and `BOOLEAN`; a whole number is `INT` when it
/// fits, else `BIGINT`; a number with a fraction or exponent is `DOUBLE` (this API's rule, not Spark's text
/// rule, where `1.5` is a decimal: send `{"value": "1.5", "type": "DECIMAL(2,1)"}` for that).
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

fn typed(m: &Map<String, Value>) -> Result<ExprNode, RequestError> {
    for key in m.keys() {
        if key != "value" && key != "type" {
            return Err(invalid(format!("unknown field {key}")));
        }
    }
    let Some(value) = m.get("value") else {
        return Err(invalid("an object parameter needs a value"));
    };
    let Some(ty) = m.get("type") else {
        return untyped(value).map(ExprNode::Literal);
    };
    let Some(ty) = ty.as_str() else {
        return Err(invalid("type must be a string"));
    };
    let ty = ty.trim().to_ascii_uppercase();
    if value.is_null() {
        return null_of(&ty).map(|t| ExprNode::Literal(Literal::Null(Some(t))));
    }
    let text = match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => return Err(invalid("a value must be a string, number, boolean or null")),
    };
    let kind = match ty.as_str() {
        "DATE" => Some(TypedLiteralKind::Date),
        "TIMESTAMP" | "TIMESTAMP_LTZ" => Some(TypedLiteralKind::Timestamp),
        "TIMESTAMP_NTZ" => Some(TypedLiteralKind::TimestampNtz),
        _ => None,
    };
    if let Some(kind) = kind {
        return datetime(kind, &text);
    }
    scalar(&ty, &text).map(ExprNode::Literal)
}

/// The literal of a non-datetime typed value.
fn scalar(ty: &str, text: &str) -> Result<Literal, RequestError> {
    match ty {
        "BOOLEAN" => match text.to_ascii_lowercase().as_str() {
            "true" => Ok(Literal::Boolean(true)),
            "false" => Ok(Literal::Boolean(false)),
            _ => Err(invalid(format!("{text:?} is not a BOOLEAN"))),
        },
        "TINYINT" | "BYTE" => int(text, ty).and_then(|i| {
            i8::try_from(i)
                .map(Literal::Byte)
                .map_err(|_| out_of_range(text, ty))
        }),
        "SMALLINT" | "SHORT" => int(text, ty).and_then(|i| {
            i16::try_from(i)
                .map(Literal::Short)
                .map_err(|_| out_of_range(text, ty))
        }),
        "INT" | "INTEGER" => int(text, ty).and_then(|i| {
            i32::try_from(i)
                .map(Literal::Integer)
                .map_err(|_| out_of_range(text, ty))
        }),
        "BIGINT" | "LONG" => int(text, ty).map(Literal::Long),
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
        "STRING" => Ok(Literal::String(text.to_owned())),
        other => match decimal_type(other)? {
            Some(dt) => decimal(text, dt),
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
    if !rest.is_empty() && !rest.starts_with('(') {
        // `DECADE` and the like: not a decimal at all.
        return Ok(None);
    }
    if rest.is_empty() {
        // Spark reads a bare DECIMAL as DECIMAL(10,0).
        return DecimalType::try_new(10, 0)
            .map(Some)
            .map_err(|_| invalid("a decimal type is written DECIMAL(precision,scale)"));
    }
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

/// A `DATE`, `TIMESTAMP` or `TIMESTAMP_NTZ` parameter: the text as the engine's own literal reads it
/// (`DATE '..'`, `TIMESTAMP '..'`), so Spark's accepted forms and the session time zone apply exactly as
/// they do for a literal written in the statement. Only the shape is checked here (short printable text);
/// a value the literal refuses fails the statement with the engine's own error.
fn datetime(kind: TypedLiteralKind, text: &str) -> Result<ExprNode, RequestError> {
    let text = text.trim();
    if text.is_empty()
        || text.len() > 64
        || !text.bytes().all(|b| b == b' ' || b.is_ascii_graphic())
    {
        return Err(invalid(format!(
            "{text:?} is not a date or timestamp (short printable text such as 2026-12-13 or 2026-12-13 09:00:00)"
        )));
    }
    Ok(ExprNode::TypedLiteral {
        kind,
        value: text.to_owned(),
    })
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
    fn dates_and_timestamps_are_the_engines_own_typed_literals() {
        let node = |v: &Value| match parse_parameters(Some(&json!([v]))).unwrap() {
            SqlArgs::Positional(mut a) => a.remove(0).node.clone(),
            other => panic!("{other:?}"),
        };
        for (ty, kind) in [
            ("DATE", TypedLiteralKind::Date),
            ("timestamp", TypedLiteralKind::Timestamp),
            ("TIMESTAMP_NTZ", TypedLiteralKind::TimestampNtz),
        ] {
            let ExprNode::TypedLiteral { kind: k, value } =
                node(&json!({"value": " 2026-12-13 09:00 ", "type": ty}))
            else {
                panic!("{ty}");
            };
            assert_eq!((k, value.as_str()), (kind, "2026-12-13 09:00"));
        }
        assert!(refused(&json!([{"value": "", "type": "DATE"}])).contains("not a date"));
    }

    #[test]
    fn names_differing_only_in_case_and_decade_are_refused() {
        let e = parse_parameters(Some(&json!({"A": 1, "a": 2}))).unwrap_err();
        assert!(format!("{e:?}").contains("differs only in case"), "{e:?}");
        let e = parse_parameters(Some(&json!([{"value": "1", "type": "DECADE"}]))).unwrap_err();
        assert!(format!("{e:?}").contains("not supported"), "{e:?}");
    }

    #[test]
    fn a_bare_decimal_is_decimal_10_0() {
        assert_eq!(
            lit(&json!({"value": "123", "type": "DECIMAL"})),
            Literal::Decimal {
                unscaled: 123,
                data_type: DecimalType::try_new(10, 0).unwrap()
            }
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
