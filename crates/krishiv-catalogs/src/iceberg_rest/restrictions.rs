// SPDX-License-Identifier: Apache-2.0
//! `read-restrictions` of a `loadTable` answer, read strictly (Iceberg REST spec 1.12.0, `ReadRestrictions`).
//!
//! They decide which rows and columns the caller may see, so nothing is skipped: an unknown key, action,
//! expression or literal form refuses the whole table ([`Refused`]), never just the part not understood. This
//! module knows the JSON only; `declared::restrictions` binds the field ids and types to a table's schema.
//!
//! A row filter names columns by field id. A name, a transform and `apply` are refused, and so is a comparison of
//! two columns or of two literals. The deprecated spellings (`term`/`value`, `{"type": "true"}`) are read.
//!
//! No error and no `Debug` output holds anything of the restrictions: their text would tell the caller what is
//! hidden from them.

use std::collections::BTreeMap;
use std::fmt;

use serde_json::{Map, Value};

/// How deep a row filter may nest. A deeper one is refused, so the walks over it may recurse.
const MAX_DEPTH: usize = 64;

/// Why restrictions are refused: a fixed text, so that it cannot hold a part of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Refused(pub(crate) &'static str);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

/// What a column shows in place of its values.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// `mask-alphanum`
    MaskAlphanum,
    /// `mask-to-fixed-value`
    MaskToFixedValue,
    /// `replace-with-null`
    ReplaceWithNull,
    /// `show-first-4`
    ShowFirst4,
    /// `show-last-4`
    ShowLast4,
    /// `truncate-to-year`
    TruncateToYear,
    /// `truncate-to-month`
    TruncateToMonth,
    /// `sha-256-global`
    Sha256Global,
    /// `sha-256-query-local`
    Sha256QueryLocal,
}

impl Action {
    pub(crate) const ALL: [Self; 9] = [
        Self::MaskAlphanum,
        Self::MaskToFixedValue,
        Self::ReplaceWithNull,
        Self::ShowFirst4,
        Self::ShowLast4,
        Self::TruncateToYear,
        Self::TruncateToMonth,
        Self::Sha256Global,
        Self::Sha256QueryLocal,
    ];

    /// The action's name in the spec.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::MaskAlphanum => "mask-alphanum",
            Self::MaskToFixedValue => "mask-to-fixed-value",
            Self::ReplaceWithNull => "replace-with-null",
            Self::ShowFirst4 => "show-first-4",
            Self::ShowLast4 => "show-last-4",
            Self::TruncateToYear => "truncate-to-year",
            Self::TruncateToMonth => "truncate-to-month",
            Self::Sha256Global => "sha-256-global",
            Self::Sha256QueryLocal => "sha-256-query-local",
        }
    }
}

/// A test of one column.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Test {
    /// `is-null`
    Null,
    /// `is-nan`
    Nan,
}

/// A comparison of a column (left) with a constant (right).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Comparison {
    /// `eq`
    Eq,
    /// `lt`
    Lt,
    /// `lt-eq`
    LtEq,
    /// `gt`
    Gt,
    /// `gt-eq`
    GtEq,
    /// `starts-with`
    StartsWith,
}

/// A constant: its JSON scalar (never null) and the type it was given, if any.
#[derive(Clone, PartialEq)]
pub(crate) struct Constant {
    /// A boolean, a number or a string.
    pub(crate) value: Value,
    /// `data-type`.
    pub(crate) data_type: Option<String>,
}

/// A row filter. Predicates are two-valued in the spec, so `not-eq` is `Not(Eq)` and `not-null` is `Not(Null)`,
/// and so on, over a null column too.
#[derive(Clone, PartialEq)]
pub(crate) enum Predicate {
    /// `true` or `false`
    Always(bool),
    /// `and`
    And(Box<Self>, Box<Self>),
    /// `or`
    Or(Box<Self>, Box<Self>),
    /// `not`, and the negated form of the leaves below
    Not(Box<Self>),
    /// A test of the column with this field id.
    Test(Test, i32),
    /// A comparison of the column with this field id.
    Compare(Comparison, i32, Constant),
    /// `in`
    In(i32, Vec<Constant>),
}

/// The restrictions of one `loadTable` answer, which hold for the caller that asked and for nobody else.
#[derive(Clone, PartialEq, Default)]
pub(crate) struct ReadRestrictions {
    /// Field id → what the column shows.
    pub(crate) projections: BTreeMap<i32, Action>,
    /// The rows to keep, decided on the original values; `None` keeps all.
    pub(crate) row_filter: Option<Predicate>,
}

impl fmt::Debug for ReadRestrictions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadRestrictions").finish_non_exhaustive()
    }
}

impl ReadRestrictions {
    /// Whether nothing is restricted.
    pub(crate) fn is_empty(&self) -> bool {
        self.projections.is_empty() && self.row_filter.is_none()
    }

    /// The restrictions of a `read-restrictions` value; an absent, null or empty one restricts nothing.
    ///
    /// # Errors
    /// [`Refused`] for anything the spec does not define or Krishiv does not read.
    pub(crate) fn from_json(v: Option<&Value>) -> Result<Self, Refused> {
        let mut out = Self::default();
        let m = match v {
            None | Some(Value::Null) => return Ok(out),
            Some(Value::Object(m)) => m,
            Some(_) => return Err(Refused("the read restrictions are not an object")),
        };
        for (key, v) in m {
            match (key.as_str(), v) {
                ("required-column-projections" | "required-row-filter", Value::Null) => {}
                ("required-column-projections", Value::Array(items)) => {
                    for item in items {
                        let (id, action) = projection(item)?;
                        if out.projections.insert(id, action).is_some() {
                            return Err(Refused("two projections of one column"));
                        }
                    }
                }
                ("required-row-filter", v) => {
                    out.row_filter = match predicate(v, 0)? {
                        Predicate::Always(true) => None,
                        p => Some(p),
                    };
                }
                _ => return Err(Refused("an unknown read restriction")),
            }
        }
        Ok(out)
    }
}

fn projection(v: &Value) -> Result<(i32, Action), Refused> {
    let m = object(v, "a column projection is not an object")?;
    only(m, &["action", "field-id"])?;
    let name = text(m, "action").ok_or(Refused("a column projection has no action"))?;
    let action = Action::ALL
        .into_iter()
        .find(|a| a.name() == name)
        .ok_or(Refused("an unknown column projection"))?;
    let id = m
        .get("field-id")
        .and_then(field_id)
        .ok_or(Refused("a column projection has no field id"))?;
    Ok((id, action))
}

fn predicate(v: &Value, depth: usize) -> Result<Predicate, Refused> {
    if depth >= MAX_DEPTH {
        return Err(Refused("the row filter nests too deeply"));
    }
    if let Value::Bool(b) = v {
        return Ok(Predicate::Always(*b));
    }
    let m = object(v, "a predicate is not an object")?;
    let kind = text(m, "type").ok_or(Refused("a predicate has no type"))?;
    let part = |key: &str| {
        let v = m.get(key).ok_or(Refused("a predicate has no operand"))?;
        predicate(v, depth + 1).map(Box::new)
    };
    let not = |p: Predicate| Predicate::Not(Box::new(p));
    let compare = |op| comparison(m, op);
    Ok(match kind {
        "true" | "false" => {
            only(m, &["type"])?;
            Predicate::Always(kind == "true")
        }
        "and" | "or" => {
            only(m, &["type", "left", "right"])?;
            let (left, right) = (part("left")?, part("right")?);
            if kind == "and" {
                Predicate::And(left, right)
            } else {
                Predicate::Or(left, right)
            }
        }
        "not" => {
            only(m, &["type", "child"])?;
            Predicate::Not(part("child")?)
        }
        "is-null" => test(m, Test::Null)?,
        "not-null" => not(test(m, Test::Null)?),
        "is-nan" => test(m, Test::Nan)?,
        "not-nan" => not(test(m, Test::Nan)?),
        "eq" => compare(Comparison::Eq)?,
        "not-eq" => not(compare(Comparison::Eq)?),
        "lt" => compare(Comparison::Lt)?,
        "lt-eq" => compare(Comparison::LtEq)?,
        "gt" => compare(Comparison::Gt)?,
        "gt-eq" => compare(Comparison::GtEq)?,
        "starts-with" => compare(Comparison::StartsWith)?,
        "not-starts-with" => not(compare(Comparison::StartsWith)?),
        "in" => set(m)?,
        "not-in" => not(set(m)?),
        _ => return Err(Refused("an unknown predicate")),
    })
}

fn test(m: &Map<String, Value>, test: Test) -> Result<Predicate, Refused> {
    only(m, &["type", "child", "term"])?;
    Ok(Predicate::Test(
        test,
        reference(either(m, "child", "term")?)?,
    ))
}

fn set(m: &Map<String, Value>) -> Result<Predicate, Refused> {
    only(m, &["type", "child", "term", "values"])?;
    let id = reference(either(m, "child", "term")?)?;
    let values = match m.get("values") {
        Some(Value::Array(items)) => items.iter().map(constant).collect::<Result<_, _>>()?,
        Some(Value::Object(typed)) => {
            only(typed, &["type", "values", "data-type"])?;
            let (Some("literals"), Some(data_type), Some(Value::Array(items))) = (
                text(typed, "type"),
                text(typed, "data-type"),
                typed.get("values"),
            ) else {
                return Err(Refused("a set of values that is not understood"));
            };
            items
                .iter()
                .map(|v| scalar(v, Some(data_type)))
                .collect::<Result<_, _>>()?
        }
        _ => return Err(Refused("a set of values that is not understood")),
    };
    Ok(Predicate::In(id, values))
}

fn comparison(m: &Map<String, Value>, op: Comparison) -> Result<Predicate, Refused> {
    only(m, &["type", "left", "right", "term", "value"])?;
    let left = either(m, "left", "term")?;
    let right = either(m, "right", "value")?;
    if is_reference(left) {
        return Ok(Predicate::Compare(op, reference(left)?, constant(right)?));
    }
    // The constant stands first: `5 < c` is `c > 5`.
    let op = match op {
        Comparison::Eq => Comparison::Eq,
        Comparison::Lt => Comparison::Gt,
        Comparison::LtEq => Comparison::GtEq,
        Comparison::Gt => Comparison::Lt,
        Comparison::GtEq => Comparison::LtEq,
        Comparison::StartsWith => return Err(Refused("a prefix test of a constant")),
    };
    Ok(Predicate::Compare(op, reference(right)?, constant(left)?))
}

fn is_reference(v: &Value) -> bool {
    v.get("type").and_then(Value::as_str) == Some("reference")
}

/// The field id of a bound reference.
fn reference(v: &Value) -> Result<i32, Refused> {
    let m = object(v, "a predicate over something other than a column")?;
    if !is_reference(v) {
        return Err(Refused("a predicate over something other than a column"));
    }
    only(m, &["type", "id"])?;
    m.get("id")
        .and_then(field_id)
        .ok_or(Refused("a column reference without a field id"))
}

/// A literal: a bare value or a `literal` object.
fn constant(v: &Value) -> Result<Constant, Refused> {
    let Value::Object(m) = v else {
        return scalar(v, None);
    };
    only(m, &["type", "value", "data-type"])?;
    let (Some("literal"), Some(value)) = (text(m, "type"), m.get("value")) else {
        return Err(Refused("a literal that is not understood"));
    };
    match m.get("data-type") {
        None => scalar(value, None),
        Some(Value::String(t)) => scalar(value, Some(t)),
        Some(_) => Err(Refused("a literal type that is not understood")),
    }
}

/// A null constant is refused, as the spec has it: a predicate over one would never be what was meant.
fn scalar(v: &Value, data_type: Option<&str>) -> Result<Constant, Refused> {
    match v {
        Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(Constant {
            value: v.clone(),
            data_type: data_type.map(str::to_owned),
        }),
        _ => Err(Refused("a literal that is not understood")),
    }
}

/// The operand under its key or its deprecated key; both at once would be ambiguous.
fn either<'a>(
    m: &'a Map<String, Value>,
    key: &str,
    deprecated: &str,
) -> Result<&'a Value, Refused> {
    match (m.get(key), m.get(deprecated)) {
        (Some(v), None) | (None, Some(v)) => Ok(v),
        (None, None) => Err(Refused("a predicate has no operand")),
        (Some(_), Some(_)) => Err(Refused("a predicate names one operand twice")),
    }
}

fn field_id(v: &Value) -> Option<i32> {
    v.as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .filter(|n| *n >= 0)
}

fn object<'a>(v: &'a Value, otherwise: &'static str) -> Result<&'a Map<String, Value>, Refused> {
    v.as_object().ok_or(Refused(otherwise))
}

fn text<'a>(m: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    m.get(key).and_then(Value::as_str)
}

/// Refuses a key that is not one of `keys`: it could change what the rest means.
fn only(m: &Map<String, Value>, keys: &[&str]) -> Result<(), Refused> {
    if m.keys().all(|k| keys.contains(&k.as_str())) {
        Ok(())
    } else {
        Err(Refused("an unknown key in the read restrictions"))
    }
}

#[cfg(test)]
#[path = "restrictions_tests.rs"]
mod tests;
