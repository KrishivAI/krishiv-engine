// SPDX-License-Identifier: Apache-2.0
//! What a catalog says is left of the filter sent, for one data file (`residual-filter` of a scan
//! task).
//!
//! Krishiv's own filter stays above the scan and is never wider than the one sent, so a residual
//! filter that follows from the filter sent adds nothing. Another one names rows the catalog wants
//! removed, which the query would show. So it is proven to follow, or the plan is refused:
//! - The residual filter is the filter sent, in any nesting of its `and` and `or`.
//! - Or it is that filter with the parts left out that the file decides: a comparison that holds for
//!   no row of the file, by its partition, counts and bounds, is false there. One that holds for
//!   every row needs no proof, because what is left asks for less.
//! - `false` says that no row of the file matches: the file is not read.
//!
//! Comparisons are the same when their operator, column and literals are; a literal is compared as
//! a value of the column's type, since catalogs write dates and decimals in more than one way. A
//! literal that names its own type is read as that type first: `0.1` as a `float` is another number
//! than `0.1` as a `double`. Both
//! forms of the spec are read: `left` and `right`, or `child`, with a reference by name or field id,
//! and the older `term` and `value`, which Java's client library writes.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};

use serde_json::Value;

use super::entry::ContentFile;
use super::rest_filter::{Atom, Tree};
use super::single_value::{json_value, scalar};
use super::strict::{Leaf, Pred, RowFilter};
use super::types::{IcebergType, PartitionSpecs, SchemaField};
use krishiv_io::ScalarValue;

/// The comparisons of one residual filter with the filter sent before it is refused: a catalog's
/// answer must not decide how long a plan takes.
const MAX_STEPS: usize = 1 << 22;

/// The filter a request sent, and what is needed to judge a file by it.
#[derive(Debug)]
pub(crate) struct SentFilter {
    tree: Tree<Atom>,
    json: Value,
    fields: Vec<SchemaField>,
}

impl SentFilter {
    /// `tree`, sent for a scan of `fields`.
    pub(crate) fn new(tree: Tree<Atom>, fields: &[SchemaField]) -> Self {
        Self {
            json: tree.json(),
            tree,
            fields: fields.to_vec(),
        }
    }
}

/// Whether `file` is still to be read when `residual` is left of `sent` for it.
///
/// # Errors
/// What is wrong with a residual filter that is not proven to follow from `sent`.
pub(crate) fn still_read(
    residual: Option<&Value>,
    sent: Option<&SentFilter>,
    file: &ContentFile,
    specs: &PartitionSpecs,
) -> Result<bool, &'static str> {
    let Some(residual) = residual else {
        return Ok(true);
    };
    if residual.is_null() {
        return Err("a residual filter that is null");
    }
    if sent.is_some_and(|s| s.json == *residual) {
        return Ok(true);
    }
    let left = parse(residual).ok_or("a residual filter of an unknown form")?;
    match (left, sent) {
        (Left::Const(true), _) => Ok(true),
        (_, None) => Err("a residual filter, and no filter was sent"),
        (Left::Const(false), Some(_)) => Ok(false),
        (Left::Filter(left), Some(sent)) => {
            let mut proof = Proof {
                file: without_text_bounds(file, &sent.fields),
                fields: &sent.fields,
                specs,
                dead: HashMap::new(),
                steps: Cell::new(MAX_STEPS),
            };
            if proof.follows(&sent.tree, &left) {
                Ok(true)
            } else {
                Err("a residual filter that does not follow from the filter sent")
            }
        }
    }
}

/// `file` without the bounds of its text and binary columns: they can be cut short, and an answer
/// does not say where.
fn without_text_bounds(file: &ContentFile, fields: &[SchemaField]) -> ContentFile {
    let mut file = file.clone();
    for f in fields {
        if matches!(
            f.ty,
            IcebergType::String | IcebergType::Binary | IcebergType::Fixed(_)
        ) {
            file.lower_bounds.remove(&f.id);
            file.upper_bounds.remove(&f.id);
        }
    }
    file
}

/// A parsed residual filter.
enum Left {
    Const(bool),
    Filter(Tree<Compare>),
}

/// How a comparison names its column.
enum Column {
    /// By its name in the snapshot's schema.
    Name(String),
    Id(i32),
}

/// A comparison as the catalog wrote it.
struct Compare {
    op: String,
    column: Column,
    values: Vec<Literal>,
}

/// A literal as the catalog wrote it.
struct Literal {
    value: Value,
    /// The type it names; without one it is in the form of the column.
    ty: Option<IcebergType>,
}

/// `v` in any form of the spec without a `not`, which is never sent.
fn parse(v: &Value) -> Option<Left> {
    if let Some(b) = v.as_bool() {
        return Some(Left::Const(b));
    }
    let op = v
        .get("type")?
        .as_str()?
        .to_ascii_lowercase()
        .replace('_', "-");
    match op.as_str() {
        "true" => Some(Left::Const(true)),
        "false" => Some(Left::Const(false)),
        "literal" => v.get("value")?.as_bool().map(Left::Const),
        "and" | "or" => {
            // The constant that decides the node, and the one that leaves it to the other side.
            let decides = op == "or";
            let mut parts = Vec::new();
            for side in ["left", "right"] {
                match parse(v.get(side)?)? {
                    Left::Const(b) if b == decides => return Some(Left::Const(b)),
                    Left::Const(_) => {}
                    Left::Filter(t) => parts.push(t),
                }
            }
            let tree = if decides {
                Tree::or(parts)
            } else {
                Tree::and(parts)
            };
            Some(tree.map_or(Left::Const(!decides), Left::Filter))
        }
        "is-null" | "not-null" | "is-nan" | "not-nan" => {
            Some(compare(op, column(v, "child")?, Vec::new()))
        }
        "lt" | "lt-eq" | "gt" | "gt-eq" | "eq" | "not-eq" | "starts-with" | "not-starts-with" => {
            let column = column(v, "left")?;
            let value = match (v.get("right"), v.get("value")) {
                (Some(value), None) if v.get("left").is_some() => value,
                (None, Some(value)) if v.get("term").is_some() => value,
                _ => return None,
            };
            Some(compare(op, column, vec![literal(value)?]))
        }
        "in" => {
            let values = v.get("values")?;
            let values = match values.get("type") {
                // One type for all, which the spec requires, and bare values.
                Some(ty) if ty == "literals" => {
                    let ty = named_type(values.get("data-type")?)?;
                    let typed = |v: &Value| Literal {
                        value: v.clone(),
                        ty: Some(ty.clone()),
                    };
                    values
                        .get("values")?
                        .as_array()?
                        .iter()
                        .map(typed)
                        .collect()
                }
                _ => values
                    .as_array()?
                    .iter()
                    .map(literal)
                    .collect::<Option<_>>()?,
            };
            Some(compare(op, column(v, "child")?, values))
        }
        _ => None,
    }
}

fn compare(op: String, column: Column, values: Vec<Literal>) -> Left {
    Left::Filter(Tree::Leaf(Compare { op, column, values }))
}

/// The column of the predicate `v`: a reference under `key`, or in the older form a name or a
/// reference under `term`. A predicate with both says two things.
fn column(v: &Value, key: &str) -> Option<Column> {
    let reference = match (v.get(key), v.get("term")) {
        (None, Some(Value::String(name))) => return Some(Column::Name(name.clone())),
        (Some(reference), None) | (None, Some(reference)) => reference,
        _ => return None,
    };
    if reference.get("type")?.as_str()? != "reference" {
        return None;
    }
    // Java's client library calls the name `term`.
    match ["name", "term", "id"].map(|k| reference.get(k)) {
        [Some(name), None, None] | [None, Some(name), None] => {
            Some(Column::Name(name.as_str()?.to_owned()))
        }
        [None, None, Some(id)] => Some(Column::Id(i32::try_from(id.as_i64()?).ok()?)),
        _ => None,
    }
}

/// A literal is bare or an object with its value and, when it says so, its type. `None` for a type
/// that is not known.
fn literal(v: &Value) -> Option<Literal> {
    Some(
        match (v.get("type").and_then(Value::as_str), v.get("value")) {
            (Some("literal"), Some(inner)) => Literal {
                value: inner.clone(),
                ty: match v.get("data-type") {
                    Some(ty) => Some(named_type(ty)?),
                    None => None,
                },
            },
            _ => Literal {
                value: v.clone(),
                ty: None,
            },
        },
    )
}

fn named_type(v: &Value) -> Option<IcebergType> {
    IcebergType::from_name(v.as_str()?)
}

/// The search for a proof, for one file.
struct Proof<'a> {
    file: ContentFile,
    fields: &'a [SchemaField],
    specs: &'a PartitionSpecs,
    /// The comparisons already judged, by address: the filter sent outlives the proof.
    dead: HashMap<*const Atom, bool>,
    steps: Cell<usize>,
}

impl Proof<'_> {
    /// Whether every row of the file that `sent` keeps is kept by `left`. `false` when unsure.
    fn follows(&mut self, sent: &Tree<Atom>, left: &Tree<Compare>) -> bool {
        if !self.step(1) {
            return false;
        }
        match (sent, left) {
            (Tree::Leaf(a), left) => self.is_part(a, left) || self.is_dead(a),
            (sent, Tree::And(ls)) => ls.iter().all(|l| self.follows(sent, l)),
            (Tree::Or(ss), left) => ss.iter().all(|s| self.follows(s, left)),
            (Tree::And(ss), left) => {
                ss.iter().any(|s| self.follows(s, left))
                    || matches!(left, Tree::Or(ls) if ls.iter().any(|l| self.follows(sent, l)))
            }
        }
    }

    /// Whether `left` holds when `atom` does, by its form alone.
    fn is_part(&self, atom: &Atom, left: &Tree<Compare>) -> bool {
        match left {
            Tree::And(ls) => ls.iter().all(|l| self.is_part(atom, l)),
            Tree::Or(ls) => ls.iter().any(|l| self.is_part(atom, l)),
            Tree::Leaf(c) => self.same(atom, c),
        }
    }

    fn same(&self, atom: &Atom, left: &Compare) -> bool {
        let values = match &atom.value {
            None => &[],
            Some(Value::Array(vs)) => vs.as_slice(),
            Some(v) => std::slice::from_ref(v),
        };
        let column = match &left.column {
            Column::Name(name) => *name == atom.term,
            Column::Id(id) => *id == atom.field_id,
        };
        // `eq` is an `in` of one value, which a list may repeat.
        let any_of = |op: &str| matches!(op, "eq" | "in");
        let sets = any_of(atom.op) && any_of(&left.op);
        if !self.step(1)
            || !column
            || !(sets || atom.op == left.op)
            || !self.step(values.len().saturating_add(left.values.len()))
        {
            return false;
        }
        // The values sent are in canonical form already.
        let Some(theirs) = left
            .values
            .iter()
            .map(|v| canonical(v, &atom.ty))
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        theirs == values
            || (sets
                && values.iter().collect::<HashSet<_>>() == theirs.iter().collect::<HashSet<_>>())
    }

    /// Whether `atom` holds for no row of the file.
    fn is_dead(&mut self, atom: &Atom) -> bool {
        let key = std::ptr::from_ref(atom);
        if let Some(known) = self.dead.get(&key) {
            return *known;
        }
        let holds = |leaf: Leaf| {
            let pred = Pred::Leaf(atom.column.clone(), leaf);
            RowFilter::new(pred, self.fields, self.specs)
        };
        let dead = !holds(atom.leaf.clone()).rows_might_match(&self.file)
            || opposite(&atom.leaf).is_some_and(|l| holds(l).rows_must_match(&self.file));
        self.dead.insert(key, dead);
        dead
    }

    /// Counts `n` steps; `false` when they are used up.
    fn step(&self, n: usize) -> bool {
        let left = self.steps.get().saturating_sub(n);
        self.steps.set(left);
        left > 0
    }
}

/// What holds for a row exactly when `leaf` does not, of the leaves whose absence the inclusive side
/// cannot see.
fn opposite(leaf: &Leaf) -> Option<Leaf> {
    Some(match leaf {
        Leaf::IsNull => Leaf::NotNull,
        Leaf::NotNull => Leaf::IsNull,
        Leaf::IsNaN => Leaf::NotNaN,
        Leaf::NotNaN => Leaf::IsNaN,
        Leaf::NotEq(v) => Leaf::Eq(v.clone()),
        Leaf::NotIn(vs) => Leaf::In(vs.clone()),
        Leaf::NotStartsWith(p) => Leaf::StartsWith(p.clone()),
        _ => return None,
    })
}

/// `literal` as the filter sent writes a value of `ty`, a column's type. `None` when it is no value
/// of it, or names another type that does not hold the same numbers: a catalog may round then.
/// Days and microseconds are read as numbers too.
fn canonical(literal: &Literal, ty: &IcebergType) -> Option<Value> {
    use IcebergType as T;
    let v = &literal.value;
    if let Some(named) = literal.ty.as_ref().filter(|named| *named != ty) {
        let value = scalar(v, named)?;
        match (named, ty, value) {
            (T::Float, T::Double, ScalarValue::Float32(x)) => {
                return json_value(&ScalarValue::Float64(f64::from(x)), ty);
            }
            (T::Int | T::Long, T::Int | T::Long, _) | (T::Decimal { .. }, T::Decimal { .. }, _) => {
            }
            _ => return None,
        }
    }
    let value = match (ty, v.as_i64()) {
        (IcebergType::Date, Some(days)) => ScalarValue::Date32(i32::try_from(days).ok()?),
        (IcebergType::Timestamp | IcebergType::Timestamptz, Some(micros)) => {
            ScalarValue::TimestampMicros(micros)
        }
        _ => scalar(v, ty)?,
    };
    json_value(&value, ty)
}

#[cfg(test)]
#[path = "residual_tests.rs"]
mod tests;
