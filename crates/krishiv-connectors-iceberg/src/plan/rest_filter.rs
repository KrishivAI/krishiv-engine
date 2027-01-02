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
//!
//! The names are those of the snapshot's own schema ([`SnapshotNames`]), and the request says so: the
//! catalog's current schema can be newer than the one this read was analyzed with, and there a name
//! can be another column.
//!
//! The filter is kept as a [`Tree`] of [`Atom`]s next to its JSON, to check what a catalog says is
//! left of it (`residual.rs`).

use std::collections::HashMap;

use krishiv_io::{ColumnPath, PushdownExpr, ScalarValue};
use serde_json::{Value, json};

use super::single_value::json_value;
use super::strict::{Leaf, Pred};
use super::types::{IcebergType, SchemaField};

/// The most predicates and list values one conjunct may send. A longer one is left out: it would make
/// the request large, and a catalog prunes little with it.
const MAX_TERMS: usize = 1_000;

/// A filter in `and`, `or` and leaves. No node has fewer than two children or a child of its own kind
/// when it is built with [`Tree::and`] and [`Tree::or`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Tree<A> {
    And(Vec<Tree<A>>),
    Or(Vec<Tree<A>>),
    Leaf(A),
}

impl<A> Tree<A> {
    /// All of `parts`, `None` when there is none.
    pub(crate) fn and(parts: impl IntoIterator<Item = Self>) -> Option<Self> {
        let parts = parts.into_iter().flat_map(|p| match p {
            Self::And(xs) => xs,
            p => vec![p],
        });
        Self::node(parts.collect(), Self::And)
    }

    /// Any of `parts`, `None` when there is none.
    pub(crate) fn or(parts: impl IntoIterator<Item = Self>) -> Option<Self> {
        let parts = parts.into_iter().flat_map(|p| match p {
            Self::Or(xs) => xs,
            p => vec![p],
        });
        Self::node(parts.collect(), Self::Or)
    }

    fn node(mut parts: Vec<Self>, make: fn(Vec<Self>) -> Self) -> Option<Self> {
        if parts.len() > 1 {
            Some(make(parts))
        } else {
            parts.pop()
        }
    }
}

/// One comparison of the filter sent.
#[derive(Debug, Clone)]
pub(crate) struct Atom {
    /// The spec's name of the operator.
    pub(crate) op: &'static str,
    /// The column's name in the snapshot's schema.
    pub(crate) term: String,
    /// The literal, for `in` the array of them.
    pub(crate) value: Option<Value>,
    /// The column in the schema read.
    pub(crate) column: ColumnPath,
    /// The column's field id, the same in both schemas.
    pub(crate) field_id: i32,
    /// What the comparison keeps, or more.
    pub(crate) leaf: Leaf,
    /// The column's type, the same in both schemas.
    pub(crate) ty: IcebergType,
}

impl Atom {
    fn json(&self) -> Value {
        match &self.value {
            None => json!({"type": self.op, "term": self.term}),
            Some(vs) if self.op == "in" => {
                json!({"type": self.op, "term": self.term, "values": vs})
            }
            Some(v) => json!({"type": self.op, "term": self.term, "value": v}),
        }
    }
}

impl Tree<Atom> {
    /// The filter as the spec's `Expression`. Its `and` and `or` take two sides: the parts are a tree
    /// of little depth, because a catalog reads it by recursion.
    pub(crate) fn json(&self) -> Value {
        match self {
            Self::And(xs) => balanced("and", xs),
            Self::Or(xs) => balanced("or", xs),
            Self::Leaf(a) => a.json(),
        }
    }
}

fn balanced(op: &str, parts: &[Tree<Atom>]) -> Value {
    match parts {
        [one] => one.json(),
        _ => {
            let (left, right) = parts.split_at(parts.len().div_ceil(2));
            json!({"type": op, "left": balanced(op, left), "right": balanced(op, right)})
        }
    }
}

/// The columns of a read by their names in the schema its snapshot was written with, matched by field
/// id: a rename keeps the id, and a new column with an old name has another one.
#[derive(Debug, Clone, Default)]
pub(crate) struct SnapshotNames(HashMap<ColumnPath, SnapshotName>);

#[derive(Debug, Clone)]
struct SnapshotName {
    dotted: String,
    same_type: bool,
}

impl SnapshotNames {
    /// The names of the columns `read` in the schema `recorded` with the snapshot. A column it lacks,
    /// or that no dotted name is sure for, has none.
    pub(crate) fn new<T: PartialEq>(
        read: impl IntoIterator<Item = (i32, ColumnPath, T)>,
        recorded: impl IntoIterator<Item = (i32, ColumnPath, T)>,
    ) -> Self {
        let by_id: HashMap<i32, (ColumnPath, T)> = recorded
            .into_iter()
            .map(|(id, path, ty)| (id, (path, ty)))
            .collect();
        Self(
            read.into_iter()
                .filter_map(|(id, path, ty)| {
                    let (recorded, recorded_ty) = by_id.get(&id)?;
                    let name = SnapshotName {
                        dotted: dotted(recorded)?,
                        same_type: *recorded_ty == ty,
                    };
                    Some((path, name))
                })
                .collect(),
        )
    }

    /// The names of a snapshot read with its own schema.
    #[cfg(test)]
    pub(crate) fn unchanged(fields: &[SchemaField]) -> Self {
        let all = || fields.iter().map(|f| (f.id, f.path.clone(), f.ty.clone()));
        Self::new(all(), all())
    }

    /// The name of `column`.
    pub(crate) fn name(&self, column: &ColumnPath) -> Option<&str> {
        self.0.get(column).map(|n| n.dotted.as_str())
    }

    /// The name of `column` when a literal of its type means the same in both schemas.
    fn comparable(&self, column: &ColumnPath) -> Option<&str> {
        self.0
            .get(column)
            .filter(|n| n.same_type)
            .map(|n| n.dotted.as_str())
    }
}

/// The dotted name of `column`, when it names one column only.
fn dotted(column: &ColumnPath) -> Option<String> {
    let parts = &column.0;
    (!parts.iter().any(|p| p.is_empty() || p.contains('.'))).then(|| parts.join("."))
}

/// The filter to send for the conjuncts `filters` of a scan of `fields`, whose snapshot calls them
/// `names`, with `None` when no part of them can be sent.
pub(crate) fn rest_filter<'a>(
    filters: impl IntoIterator<Item = &'a PushdownExpr>,
    fields: &[SchemaField],
    names: &SnapshotNames,
) -> Option<Tree<Atom>> {
    let mut written = Vec::new();
    for f in filters {
        conjuncts(f, &mut written);
    }
    Tree::and(
        written
            .into_iter()
            .map(Pred::from_spark)
            // Before it is taken apart: `NOT IN` is an `and` of one part per value.
            .filter(|p| terms(p) <= MAX_TERMS)
            .filter_map(|p| sent(&p, fields, names)),
    )
}

/// The conjuncts of `e` as they are written.
fn conjuncts<'a>(e: &'a PushdownExpr, out: &mut Vec<&'a PushdownExpr>) {
    match e {
        PushdownExpr::And(xs) => xs.iter().for_each(|x| conjuncts(x, out)),
        e => out.push(e),
    }
}

fn terms(p: &Pred) -> usize {
    match p {
        Pred::And(xs) | Pred::Or(xs) => xs.iter().map(terms).sum(),
        Pred::Leaf(_, Leaf::In(vs) | Leaf::NotIn(vs)) => vs.len(),
        _ => 1,
    }
}

/// `p` or something wider, `None` for no restriction.
fn sent(p: &Pred, fields: &[SchemaField], names: &SnapshotNames) -> Option<Tree<Atom>> {
    match p {
        Pred::Const(_) | Pred::Unknown => None,
        Pred::And(xs) => Tree::and(xs.iter().filter_map(|x| sent(x, fields, names))),
        Pred::Or(xs) => Tree::or(
            xs.iter()
                .filter(|x| !matches!(x, Pred::Const(false)))
                .map(|x| sent(x, fields, names))
                .collect::<Option<Vec<_>>>()?,
        ),
        Pred::Leaf(column, leaf) => {
            let field = fields.iter().find(|f| f.path == *column)?;
            sent_leaf(names.comparable(column)?, field, leaf)
        }
    }
}

fn sent_leaf(name: &str, field: &SchemaField, leaf: &Leaf) -> Option<Tree<Atom>> {
    let ty = &field.ty;
    let atom = |op: &'static str, value: Option<Value>, leaf: Leaf| {
        Tree::Leaf(Atom {
            op,
            term: name.to_owned(),
            value,
            column: field.path.clone(),
            field_id: field.id,
            leaf,
            ty: ty.clone(),
        })
    };
    let unary = |op, leaf| atom(op, None, leaf);
    let compare = |op, v: ScalarValue, leaf: fn(ScalarValue) -> Leaf| {
        Some(atom(op, Some(json_value(&v, ty)?), leaf(v)))
    };
    let or_nan = |p| {
        if ty.is_float() {
            Tree::or([p, unary("is-nan", Leaf::IsNaN)])
        } else {
            Some(p)
        }
    };
    // Text order is not the order of uuids in every writer's bounds.
    let ordered = *ty != IcebergType::Uuid;
    let near_zero = || {
        Tree::and([
            compare("gt-eq", beside_zero(ty, true)?, Leaf::GtEq)?,
            compare("lt-eq", beside_zero(ty, false)?, Leaf::LtEq)?,
        ])
    };
    match leaf {
        Leaf::IsNull => Some(unary("is-null", Leaf::IsNull)),
        Leaf::NotNull => Some(unary("not-null", Leaf::NotNull)),
        Leaf::IsNaN => ty.is_float().then(|| unary("is-nan", Leaf::IsNaN)),
        Leaf::NotNaN => ty.is_float().then(|| unary("not-nan", Leaf::NotNaN)),
        Leaf::Lt(v) if ordered => compare("lt", plain_zero(v), Leaf::Lt),
        Leaf::LtEq(v) if ordered => {
            let v = if is_zero(v) {
                beside_zero(ty, false)?
            } else {
                v.clone()
            };
            compare("lt-eq", v, Leaf::LtEq)
        }
        Leaf::Gt(v) if ordered => {
            // `> 0` must keep nothing at or below zero, so either sign of zero is right.
            or_nan(compare("gt", plain_zero(v), Leaf::Gt)?)
        }
        Leaf::GtEq(v) if ordered => {
            let v = if is_zero(v) {
                beside_zero(ty, true)?
            } else {
                v.clone()
            };
            or_nan(compare("gt-eq", v, Leaf::GtEq)?)
        }
        Leaf::Eq(v) if is_zero(v) => near_zero(),
        Leaf::Eq(v) => compare("eq", v.clone(), Leaf::Eq),
        Leaf::NotEq(v) => or_nan(compare("not-eq", plain_zero(v), Leaf::NotEq)?),
        Leaf::In(vs) => {
            let (zeros, rest): (Vec<_>, Vec<_>) = vs.iter().cloned().partition(is_zero);
            let mut any = Vec::new();
            if !rest.is_empty() {
                let values = rest
                    .iter()
                    .map(|v| json_value(v, ty))
                    .collect::<Option<Vec<_>>>()?;
                any.push(atom("in", Some(Value::from(values)), Leaf::In(rest)));
            }
            if !zeros.is_empty() {
                any.push(near_zero()?);
            }
            Tree::or(any)
        }
        Leaf::StartsWith(p) if *ty == IcebergType::String => Some(atom(
            "starts-with",
            Some(Value::from(p.as_str())),
            leaf.clone(),
        )),
        Leaf::NotStartsWith(p) if *ty == IcebergType::String => Some(atom(
            "not-starts-with",
            Some(Value::from(p.as_str())),
            leaf.clone(),
        )),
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
