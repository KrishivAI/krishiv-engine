// SPDX-License-Identifier: Apache-2.0
//! `read-restrictions` of a `loadTable` answer (Iceberg REST spec at `apache-iceberg-1.12.0`, `ReadRestrictions`)
//! checked against the schema a read uses, as the analyzer's [`ReadRestriction`].
//!
//! It fails closed: the spec has a reader fail the query when it cannot apply a restriction, so an unknown key,
//! action, predicate or type, a field id the schema lacks, a nested field and a constant that does not fit its
//! column all refuse the read. The refusal says which part Krishiv does not apply, never the filter, the mask or a
//! constant.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_connectors_iceberg::plan::{IcebergField, IcebergFieldType, IcebergType};
use krishiv_plan::Literal;
use krishiv_plan::analyzer::{
    ColumnMask, FixedShape, MaskAction, PredicateOp, ReadRestriction, RowPredicate,
};
use krishiv_types::DecimalType;
use serde_json::{Map, Value};

use super::types::RawRestrictions;

/// The part of a restriction that is not applied, as the error's `feature` names it.
pub(crate) type Refusal = &'static str;

const SHAPE: Refusal = "Iceberg REST read restrictions of an unknown form";
const ACTION: Refusal = "an Iceberg REST column projection of an unknown action";
const ACTION_TYPE: Refusal =
    "an Iceberg REST column projection whose action does not take the column's type";
const FIELD: Refusal = "an Iceberg REST column projection of a nested field or of a field the schema read does not have";
const DUPLICATE: Refusal = "two Iceberg REST column projections of one field";
const FILTER: Refusal = "an Iceberg REST row filter of an unsupported form";
const FILTER_FIELD: Refusal =
    "an Iceberg REST row filter on a nested field or on a field the schema read does not have";
const FILTER_VALUE: Refusal =
    "an Iceberg REST row filter whose constant does not fit the column's type";

/// The deepest row filter read.
const MAX_DEPTH: usize = 100;

/// `raw` over `fields`, the columns of the schema the read uses.
pub(crate) fn parse(
    raw: &RawRestrictions,
    fields: &[IcebergField],
) -> Result<ReadRestriction, Refusal> {
    let Value::Object(m) = &raw.0 else {
        return Err(SHAPE);
    };
    let mut out = ReadRestriction::default();
    for (key, v) in m {
        match (key.as_str(), v) {
            ("required-row-filter" | "required-column-projections", Value::Null) => {}
            ("required-column-projections", Value::Array(list)) => out.masks = masks(list, fields)?,
            ("required-row-filter", v) => {
                out.row_filter = Some(predicate(v, fields, MAX_DEPTH)?)
                    .filter(|p| *p != RowPredicate::Always(true));
            }
            _ => return Err(SHAPE),
        }
    }
    Ok(out)
}

fn masks(list: &[Value], fields: &[IcebergField]) -> Result<BTreeMap<String, ColumnMask>, Refusal> {
    let mut seen = BTreeSet::new();
    let mut out = BTreeMap::new();
    for item in list {
        let Value::Object(m) = item else {
            return Err(SHAPE);
        };
        let id = m.get("field-id").and_then(Value::as_i64).ok_or(SHAPE)?;
        let action = m.get("action").and_then(Value::as_str).ok_or(SHAPE)?;
        if m.len() != 2 {
            return Err(SHAPE);
        }
        if !seen.insert(id) {
            return Err(DUPLICATE);
        }
        // Only a whole column is masked: this refuses a map's key, which the spec does too, and a mask inside
        // a column that is masked itself.
        let field = by_id(id, fields).ok_or(FIELD)?;
        if out
            .insert(field.name.clone(), mask(action, field)?)
            .is_some()
        {
            return Err(FIELD);
        }
    }
    Ok(out)
}

fn by_id(id: i64, fields: &[IcebergField]) -> Option<&IcebergField> {
    fields.iter().find(|f| i64::from(f.id) == id)
}

/// `action` for `field`, if the action's "Applicable to" list has the field's type.
fn mask(action: &str, field: &IcebergField) -> Result<ColumnMask, Refusal> {
    use IcebergType as T;
    let ty = match &field.ty {
        IcebergFieldType::Primitive(t) => Some(t),
        _ => None,
    };
    let (action, takes) = match action {
        "replace-with-null" => {
            return if field.required {
                Err(ACTION_TYPE)
            } else {
                Ok(ColumnMask::Null)
            };
        }
        "mask-to-fixed-value" => (MaskAction::FixedValue(shape(&field.ty)?), true),
        "mask-alphanum" => (MaskAction::Alphanum, ty == Some(&T::String)),
        "show-first-4" => (MaskAction::ShowFirst4, ty == Some(&T::String)),
        "show-last-4" => (MaskAction::ShowLast4, ty == Some(&T::String)),
        "truncate-to-year" => (
            MaskAction::TruncateToYear,
            ty.is_some_and(is_date_or_timestamp),
        ),
        "truncate-to-month" => (
            MaskAction::TruncateToMonth,
            ty.is_some_and(is_date_or_timestamp),
        ),
        "sha-256-global" => (MaskAction::Sha256Global, ty.is_some_and(is_hashed)),
        "sha-256-query-local" => (MaskAction::Sha256QueryLocal, ty.is_some_and(is_hashed)),
        _ => return Err(ACTION),
    };
    if takes {
        Ok(ColumnMask::Apply(action))
    } else {
        Err(ACTION_TYPE)
    }
}

fn is_date_or_timestamp(t: &IcebergType) -> bool {
    matches!(
        t,
        IcebergType::Date | IcebergType::Timestamp | IcebergType::Timestamptz
    )
}

/// The types of the `sha-256` actions: not `uuid` or `fixed(n)`, which read as a string and a binary.
fn is_hashed(t: &IcebergType) -> bool {
    matches!(
        t,
        IcebergType::String | IcebergType::Int | IcebergType::Long | IcebergType::Binary
    )
}

/// What `mask-to-fixed-value` puts in place of a value of type `t`, for the types whose value the Spark type
/// alone does not tell.
fn shape(t: &IcebergFieldType) -> Result<FixedShape, Refusal> {
    Ok(match t {
        IcebergFieldType::Primitive(IcebergType::Uuid) => FixedShape::Uuid,
        IcebergFieldType::Primitive(IcebergType::Fixed(n)) => {
            FixedShape::Fixed(u32::try_from(*n).map_err(|_| ACTION_TYPE)?)
        }
        IcebergFieldType::Variant => FixedShape::Variant,
        IcebergFieldType::Struct(fields) => FixedShape::Struct(
            fields
                .iter()
                .map(|f| shape(&f.ty))
                .collect::<Result<_, _>>()?,
        ),
        IcebergFieldType::Primitive(_)
        | IcebergFieldType::List(_)
        | IcebergFieldType::Map { .. } => FixedShape::Default,
    })
}

/// Refuses an object with a key outside `keys`.
fn only(m: &Map<String, Value>, keys: &[&str]) -> Result<(), Refusal> {
    if m.keys().all(|k| keys.contains(&k.as_str())) {
        Ok(())
    } else {
        Err(FILTER)
    }
}

fn predicate(v: &Value, fields: &[IcebergField], depth: usize) -> Result<RowPredicate, Refusal> {
    let depth = depth.checked_sub(1).ok_or(FILTER)?;
    let m = match v {
        Value::Bool(b) => return Ok(RowPredicate::Always(*b)),
        Value::Object(m) => m,
        _ => return Err(FILTER),
    };
    let not = |p| RowPredicate::Not(Box::new(p));
    let part = |key: &str| predicate(m.get(key).ok_or(FILTER)?, fields, depth);
    let kind = m.get("type").and_then(Value::as_str).ok_or(FILTER)?;
    Ok(match kind {
        "true" | "false" => {
            only(m, &["type"])?;
            RowPredicate::Always(kind == "true")
        }
        "and" | "or" => {
            only(m, &["type", "left", "right"])?;
            let parts = vec![part("left")?, part("right")?];
            if kind == "and" {
                RowPredicate::And(parts)
            } else {
                RowPredicate::Or(parts)
            }
        }
        "not" => {
            only(m, &["type", "child"])?;
            not(part("child")?)
        }
        "is-null" | "not-null" | "is-nan" | "not-nan" => {
            only(m, &["type", "child", "term"])?;
            let field = column(either(m, "child", "term")?, fields)?;
            let name = field.name.clone();
            match kind {
                "is-null" => RowPredicate::IsNull(name),
                "not-null" => not(RowPredicate::IsNull(name)),
                _ if !matches!(&field.ty, IcebergFieldType::Primitive(t) if t.is_float()) => {
                    return Err(FILTER);
                }
                "is-nan" => RowPredicate::IsNan(name),
                _ => not(RowPredicate::IsNan(name)),
            }
        }
        "in" | "not-in" => {
            only(m, &["type", "child", "term", "values"])?;
            let field = column(either(m, "child", "term")?, fields)?;
            let set = RowPredicate::In {
                column: field.name.clone(),
                values: literals(m.get("values").ok_or(FILTER)?, field)?,
            };
            if kind == "in" { set } else { not(set) }
        }
        "lt" | "lt-eq" | "gt" | "gt-eq" | "eq" | "not-eq" | "starts-with" | "not-starts-with" => {
            only(m, &["type", "left", "right", "term", "value"])?;
            comparison(
                kind,
                either(m, "left", "term")?,
                either(m, "right", "value")?,
                fields,
            )?
        }
        _ => return Err(FILTER),
    })
}

/// The operand under `key` or its deprecated spelling `old`, which must not both be there.
fn either<'v>(m: &'v Map<String, Value>, key: &str, old: &str) -> Result<&'v Value, Refusal> {
    match (m.get(key), m.get(old)) {
        (Some(v), None) | (None, Some(v)) => Ok(v),
        _ => Err(FILTER),
    }
}

/// The column of a bound reference (`{"type": "reference", "id": n}`): the spec has a restriction use field ids,
/// so a name is refused, as is a function of a column.
fn column<'f>(v: &Value, fields: &'f [IcebergField]) -> Result<&'f IcebergField, Refusal> {
    let Value::Object(m) = v else {
        return Err(FILTER);
    };
    if m.get("type").and_then(Value::as_str) != Some("reference") || m.len() != 2 {
        return Err(FILTER);
    }
    let id = m.get("id").and_then(Value::as_i64).ok_or(FILTER)?;
    by_id(id, fields).ok_or(FILTER_FIELD)
}

fn is_reference(v: &Value) -> bool {
    v.get("type").and_then(Value::as_str) == Some("reference")
}

fn comparison(
    kind: &str,
    left: &Value,
    right: &Value,
    fields: &[IcebergField],
) -> Result<RowPredicate, Refusal> {
    let flipped = !is_reference(left);
    let (reference, constant) = if flipped {
        (right, left)
    } else {
        (left, right)
    };
    let field = column(reference, fields)?;
    let name = field.name.clone();
    if let "starts-with" | "not-starts-with" = kind {
        // A `uuid` reads as a string, but `starts-with` takes only strings.
        if flipped || field.ty != IcebergFieldType::Primitive(IcebergType::String) {
            return Err(FILTER);
        }
        let Literal::String(prefix) = literal(constant, field)? else {
            return Err(FILTER_VALUE);
        };
        let starts = RowPredicate::StartsWith {
            column: name,
            prefix,
        };
        return Ok(if kind == "starts-with" {
            starts
        } else {
            RowPredicate::Not(Box::new(starts))
        });
    }
    let op = match (kind, flipped) {
        ("eq" | "not-eq", _) => PredicateOp::Eq,
        ("lt", false) | ("gt", true) => PredicateOp::Lt,
        ("lt-eq", false) | ("gt-eq", true) => PredicateOp::LtEq,
        ("gt", false) | ("lt", true) => PredicateOp::Gt,
        ("gt-eq", false) | ("lt-eq", true) => PredicateOp::GtEq,
        _ => return Err(FILTER),
    };
    let compare = RowPredicate::Compare {
        op,
        column: name,
        value: literal(constant, field)?,
    };
    Ok(if kind == "not-eq" {
        RowPredicate::Not(Box::new(compare))
    } else {
        compare
    })
}

fn literals(v: &Value, field: &IcebergField) -> Result<Vec<Literal>, Refusal> {
    match v {
        Value::Array(list) => list.iter().map(|v| literal(v, field)).collect(),
        Value::Object(m) => {
            only(m, &["type", "values", "data-type"])?;
            let (Some("literals"), Some(Value::Array(list)), Some(of)) = (
                m.get("type").and_then(Value::as_str),
                m.get("values"),
                m.get("data-type"),
            ) else {
                return Err(FILTER);
            };
            list.iter().map(|v| typed(v, Some(of), field)).collect()
        }
        _ => Err(FILTER),
    }
}

/// A constant compared with `field`: a bare value, or a `literal` object with or without its type.
fn literal(v: &Value, field: &IcebergField) -> Result<Literal, Refusal> {
    let Value::Object(m) = v else {
        return typed(v, None, field);
    };
    only(m, &["type", "value", "data-type"])?;
    if m.get("type").and_then(Value::as_str) != Some("literal") {
        return Err(FILTER);
    }
    typed(m.get("value").ok_or(FILTER)?, m.get("data-type"), field)
}

/// `v`, declared to be `of`, as a constant of `field`'s type.
fn typed(v: &Value, of: Option<&Value>, field: &IcebergField) -> Result<Literal, Refusal> {
    let IcebergFieldType::Primitive(to) = &field.ty else {
        return Err(FILTER_VALUE);
    };
    let of = match of {
        None => to.clone(),
        Some(of) => of
            .as_str()
            .and_then(primitive)
            .filter(|of| promotes(of, to))
            .ok_or(FILTER_VALUE)?,
    };
    value(v, &of)
        .and_then(|l| widened(l, to))
        .ok_or(FILTER_VALUE)
}

/// A primitive type as Iceberg's JSON names it.
fn primitive(name: &str) -> Option<IcebergType> {
    Some(match name {
        "boolean" => IcebergType::Boolean,
        "int" => IcebergType::Int,
        "long" => IcebergType::Long,
        "float" => IcebergType::Float,
        "double" => IcebergType::Double,
        "date" => IcebergType::Date,
        "timestamp" => IcebergType::Timestamp,
        "timestamptz" => IcebergType::Timestamptz,
        "string" => IcebergType::String,
        "uuid" => IcebergType::Uuid,
        "binary" => IcebergType::Binary,
        _ => {
            if let Some(n) = name.strip_prefix("fixed[") {
                IcebergType::Fixed(n.strip_suffix(']')?.trim().parse().ok()?)
            } else {
                let (p, s) = name
                    .strip_prefix("decimal(")?
                    .strip_suffix(')')?
                    .split_once(',')?;
                IcebergType::Decimal {
                    precision: p.trim().parse().ok()?,
                    scale: s.trim().parse().ok()?,
                }
            }
        }
    })
}

/// Whether a constant of type `of` is one of type `to` (Iceberg's type promotion).
fn promotes(of: &IcebergType, to: &IcebergType) -> bool {
    use IcebergType as T;
    match (of, to) {
        (T::Int, T::Long) | (T::Float, T::Double) => true,
        (
            T::Decimal { precision, scale },
            T::Decimal {
                precision: p,
                scale: s,
            },
        ) => scale == s && precision <= p,
        _ => of == to,
    }
}

/// `l`, a constant of a type that promotes to `to`, in `to`.
fn widened(l: Literal, to: &IcebergType) -> Option<Literal> {
    Some(match (l, to) {
        (Literal::Integer(v), IcebergType::Long) => Literal::Long(v.into()),
        (Literal::Float(v), IcebergType::Double) => Literal::Double(v.into()),
        (Literal::Decimal { unscaled, .. }, IcebergType::Decimal { precision, scale }) => {
            Literal::Decimal {
                unscaled,
                data_type: decimal(*precision, *scale)?,
            }
        }
        (l, _) => l,
    })
}

fn decimal(precision: u8, scale: u8) -> Option<DecimalType> {
    DecimalType::try_new(precision.into(), scale.into()).ok()
}

/// The single value `v` of type `t` (the spec's `PrimitiveTypeValue`); `None` when it is not one.
fn value(v: &Value, t: &IcebergType) -> Option<Literal> {
    Some(match t {
        IcebergType::Boolean => Literal::Boolean(v.as_bool()?),
        IcebergType::Int => Literal::Integer(i32::try_from(v.as_i64()?).ok()?),
        IcebergType::Long => Literal::Long(v.as_i64()?),
        IcebergType::Float => {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "Iceberg reads a float constant as a double and rounds it"
            )]
            let f = v.as_f64()? as f32;
            f.is_finite().then_some(Literal::Float(f))?
        }
        IcebergType::Double => {
            let f = v.as_f64()?;
            f.is_finite().then_some(Literal::Double(f))?
        }
        IcebergType::Decimal { precision, scale } => Literal::Decimal {
            unscaled: unscaled(v.as_str()?, *precision, *scale)?,
            data_type: decimal(*precision, *scale)?,
        },
        IcebergType::Date => Literal::Date(i32::try_from(days(v.as_str()?)?).ok()?),
        IcebergType::Timestamp => Literal::TimestampNtz(micros(v.as_str()?)?),
        IcebergType::Timestamptz => {
            Literal::Timestamp(micros(v.as_str()?.strip_suffix("+00:00")?)?)
        }
        IcebergType::String => Literal::String(v.as_str()?.to_owned()),
        IcebergType::Uuid => {
            let s = v.as_str()?;
            // The column reads as lower-case text, and is compared as such.
            let uuid = s.len() == 36
                && s.bytes().enumerate().all(|(i, b)| {
                    if matches!(i, 8 | 13 | 18 | 23) {
                        b == b'-'
                    } else {
                        b.is_ascii_hexdigit()
                    }
                });
            uuid.then(|| Literal::String(s.to_ascii_lowercase()))?
        }
        IcebergType::Fixed(n) => {
            let bytes = hex(v.as_str()?)?;
            (u64::try_from(bytes.len()).ok()? == *n).then_some(Literal::Binary(bytes))?
        }
        IcebergType::Binary => Literal::Binary(hex(v.as_str()?)?),
        // `time` and the nanosecond timestamps are not read at all.
        _ => return None,
    })
}

fn hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    s.as_bytes()
        .chunks(2)
        .map(|pair| {
            let digit = |b: u8| char::from(b).to_digit(16);
            u8::try_from(digit(pair[0])? * 16 + digit(pair[1])?).ok()
        })
        .collect()
}

/// `s` (`-123.4500`) times ten to the `scale`, exact, within `precision` digits.
fn unscaled(s: &str, precision: u8, scale: u8) -> Option<i128> {
    let (negative, digits) = match s.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, s),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, "0"));
    let is_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !is_digits(whole) || !is_digits(fraction) {
        return None;
    }
    let fraction = fraction.trim_end_matches('0');
    if fraction.len() > usize::from(scale) {
        return None;
    }
    let text = format!("{whole}{fraction:0<width$}", width = usize::from(scale));
    let text = text.trim_start_matches('0');
    if text.len() > usize::from(precision) {
        return None;
    }
    let n = if text.is_empty() {
        0
    } else {
        text.parse::<i128>().ok()?
    };
    Some(if negative { -n } else { n })
}

/// A number of exactly `len` digits.
fn digits(s: &str, len: usize) -> Option<i64> {
    (s.len() == len && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

/// Days since 1970-01-01 of `YYYY-MM-DD`.
fn days(s: &str) -> Option<i64> {
    let mut parts = s.split('-');
    let (y, m, d) = (
        digits(parts.next()?, 4)?,
        digits(parts.next()?, 2)?,
        digits(parts.next()?, 2)?,
    );
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let length = match m {
        2 => 28 + i64::from(leap),
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if parts.next().is_some() || !(1..=length).contains(&d) {
        return None;
    }
    // Howard Hinnant's `days_from_civil`: years start in March.
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let of_era = y.rem_euclid(400);
    let of_year = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    Some(era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468)
}

/// Microseconds since the epoch of `YYYY-MM-DDTHH:MM:SS[.ffffff]`.
fn micros(s: &str) -> Option<i64> {
    let (date, time) = s.split_once('T')?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let mut parts = time.split(':');
    let (h, m, sec) = (
        digits(parts.next()?, 2)?,
        digits(parts.next()?, 2)?,
        digits(parts.next()?, 2)?,
    );
    if parts.next().is_some() || h > 23 || m > 59 || sec > 59 {
        return None;
    }
    if fraction.is_empty() || fraction.len() > 6 {
        return None;
    }
    let fraction = digits(&format!("{fraction:0<6}"), 6)?;
    Some(((days(date)? * 24 + h) * 60 + m) * 60_000_000 + sec * 1_000_000 + fraction)
}

#[cfg(test)]
#[path = "restrictions_tests.rs"]
mod tests;
