// SPDX-License-Identifier: Apache-2.0
//! The filter sent to a REST catalog with a scan-planning request, as the spec's `Expression` JSON.
//!
//! The catalog uses it to leave out files. Our own filter stays above the scan, so the one rule is
//! that the filter sent keeps every row ours keeps: it may be wider, never narrower. It is built from
//! [`Pred`] (Iceberg's semantics of Spark's predicate):
//! - A part the spec cannot express (a non-binary collation, `contains`, a runtime filter, an unknown
//!   column, a literal without one sure JSON form) is left out of an `and`; an `or` that holds one is
//!   left out whole.
//! - No `not` is ever sent: `Pred` has pushed it to the leaves. A catalog would turn `not (x < 1)`
//!   into `x >= 1`, which loses the NaN rows.
//! - Spark holds NaN above every number. Iceberg's bounds leave NaN out, so a file whose bounds say
//!   "nothing above 5" can hold NaN: `>`, `>=` and `<>` of a float column send `or is-nan`.
//! - `-0.0` equals `0.0` in Spark and is below it in Iceberg, and a catalog may lose the sign. A
//!   comparison that includes zero sends the nearest normal number on the other side instead.
//! - A predicate that is always false is left out too: no row is lost, and the spec has two forms of
//!   it that older catalogs do not both read.
//!
//! The form is the older one (`term` a column name, `value` a bare literal), which every version of
//! the spec reads. Columns are named by their dotted path; one with a dot inside a name is ambiguous
//! and is left out.

use krishiv_io::{ColumnPath, PushdownExpr, ScalarValue};
use serde_json::{Value, json};

use super::single_value::json_value;
use super::strict::{Leaf, Pred};
use super::types::{IcebergType, SchemaField};

/// The most predicates and list values one conjunct may send. A longer one is left out: it would make
/// the request large, and a catalog prunes little with it.
const MAX_TERMS: usize = 1_000;

/// The filter to send for the conjuncts `filters` of a scan of `fields`, with `None` when no part of
/// them can be sent.
pub(crate) fn rest_filter<'a>(
    filters: impl IntoIterator<Item = &'a PushdownExpr>,
    fields: &[SchemaField],
) -> Option<Value> {
    let parts = filters
        .into_iter()
        .flat_map(|f| match Pred::from_spark(f) {
            Pred::And(xs) => xs,
            p => vec![p],
        })
        .filter(|p| terms(p) <= MAX_TERMS)
        .filter_map(|p| sent(&p, fields))
        .collect();
    join("and", parts)
}

/// The dotted name of `column`, when it names one column only.
pub(crate) fn field_name(column: &ColumnPath) -> Option<String> {
    let parts = &column.0;
    (!parts.iter().any(|p| p.is_empty() || p.contains('.'))).then(|| parts.join("."))
}

fn terms(p: &Pred) -> usize {
    match p {
        Pred::And(xs) | Pred::Or(xs) => xs.iter().map(terms).sum(),
        Pred::Leaf(_, Leaf::In(vs) | Leaf::NotIn(vs)) => vs.len(),
        _ => 1,
    }
}

/// `p` or something wider, `None` for no restriction.
fn sent(p: &Pred, fields: &[SchemaField]) -> Option<Value> {
    match p {
        Pred::Const(_) | Pred::Unknown => None,
        Pred::And(xs) => join("and", xs.iter().filter_map(|x| sent(x, fields)).collect()),
        Pred::Or(xs) => join(
            "or",
            xs.iter()
                .filter(|x| !matches!(x, Pred::Const(false)))
                .map(|x| sent(x, fields))
                .collect::<Option<_>>()?,
        ),
        Pred::Leaf(column, leaf) => {
            let field = fields.iter().find(|f| f.path == *column)?;
            sent_leaf(&field_name(column)?, &field.ty, leaf)
        }
    }
}

/// The spec's `and` and `or` take two sides: `parts` as a tree of little depth, because a catalog
/// reads it by recursion.
fn join(op: &str, mut parts: Vec<Value>) -> Option<Value> {
    while parts.len() > 1 {
        let mut next = Vec::with_capacity(parts.len().div_ceil(2));
        let mut rest = parts.into_iter();
        while let Some(left) = rest.next() {
            next.push(match rest.next() {
                Some(right) => json!({"type": op, "left": left, "right": right}),
                None => left,
            });
        }
        parts = next;
    }
    parts.pop()
}

fn sent_leaf(name: &str, ty: &IcebergType, leaf: &Leaf) -> Option<Value> {
    let unary = |op: &str| json!({"type": op, "term": name});
    let compare = |op: &str, v: &ScalarValue| {
        Some(json!({"type": op, "term": name, "value": json_value(v, ty)?}))
    };
    let or_nan = |p: Value| {
        if ty.is_float() {
            join("or", vec![p, unary("is-nan")])
        } else {
            Some(p)
        }
    };
    // Text order is not the order of uuids in every writer's bounds.
    let ordered = *ty != IcebergType::Uuid;
    let near_zero = || {
        join(
            "and",
            vec![
                compare("gt-eq", &beside_zero(ty, true)?)?,
                compare("lt-eq", &beside_zero(ty, false)?)?,
            ],
        )
    };
    match leaf {
        Leaf::IsNull => Some(unary("is-null")),
        Leaf::NotNull => Some(unary("not-null")),
        Leaf::IsNaN => ty.is_float().then(|| unary("is-nan")),
        Leaf::NotNaN => ty.is_float().then(|| unary("not-nan")),
        Leaf::Lt(v) if ordered => compare("lt", &plain_zero(v)),
        Leaf::LtEq(v) if ordered => {
            let v = if is_zero(v) {
                beside_zero(ty, false)?
            } else {
                v.clone()
            };
            compare("lt-eq", &v)
        }
        Leaf::Gt(v) if ordered => {
            // `> 0` must keep nothing at or below zero, so either sign of zero is right.
            or_nan(compare("gt", &plain_zero(v))?)
        }
        Leaf::GtEq(v) if ordered => {
            let v = if is_zero(v) {
                beside_zero(ty, true)?
            } else {
                v.clone()
            };
            or_nan(compare("gt-eq", &v)?)
        }
        Leaf::Eq(v) if is_zero(v) => near_zero(),
        Leaf::Eq(v) => compare("eq", v),
        Leaf::NotEq(v) => or_nan(compare("not-eq", &plain_zero(v))?),
        Leaf::In(vs) => {
            let (zeros, rest): (Vec<_>, Vec<_>) = vs.iter().partition(|v| is_zero(v));
            let mut any = Vec::new();
            if !rest.is_empty() {
                let values = rest
                    .into_iter()
                    .map(|v| json_value(v, ty))
                    .collect::<Option<Vec<_>>>()?;
                any.push(json!({"type": "in", "term": name, "values": values}));
            }
            if !zeros.is_empty() {
                any.push(near_zero()?);
            }
            join("or", any)
        }
        Leaf::StartsWith(p) if *ty == IcebergType::String => {
            compare("starts-with", &ScalarValue::Utf8(p.clone()))
        }
        Leaf::NotStartsWith(p) if *ty == IcebergType::String => {
            compare("not-starts-with", &ScalarValue::Utf8(p.clone()))
        }
        _ => None,
    }
}

/// Whether `v` is a floating-point zero of either sign.
fn is_zero(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Float32(x) => *x == 0.0,
        ScalarValue::Float64(x) => *x == 0.0,
        _ => false,
    }
}

/// `v` with the sign of a zero dropped.
fn plain_zero(v: &ScalarValue) -> ScalarValue {
    match v {
        ScalarValue::Float32(x) if *x == 0.0 => ScalarValue::Float32(0.0),
        ScalarValue::Float64(x) if *x == 0.0 => ScalarValue::Float64(0.0),
        _ => v.clone(),
    }
}

/// The smallest normal number below or above zero, as a value of the float type `ty`.
fn beside_zero(ty: &IcebergType, below: bool) -> Option<ScalarValue> {
    let sign = if below { -1.0 } else { 1.0 };
    match ty {
        IcebergType::Float => Some(ScalarValue::Float32(sign * f32::MIN_POSITIVE)),
        IcebergType::Double => Some(ScalarValue::Float64(f64::from(sign) * f64::MIN_POSITIVE)),
        _ => None,
    }
}

#[cfg(test)]
#[path = "rest_filter_tests.rs"]
mod tests;
