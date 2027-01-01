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
//! a value of the column's type, since catalogs write dates and decimals in more than one way.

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

/// A comparison as the catalog wrote it.
struct Compare {
    op: String,
    term: String,
    values: Vec<Value>,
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
        "is-null" | "not-null" | "is-nan" | "not-nan" => compare(&op, v, Vec::new()),
        "lt" | "lt-eq" | "gt" | "gt-eq" | "eq" | "not-eq" | "starts-with" | "not-starts-with" => {
            let value = literal(v.get("value")?);
            compare(&op, v, vec![value])
        }
        "in" => {
            let values: Vec<_> = v.get("values")?.as_array()?.iter().map(literal).collect();
            compare(&op, v, values)
        }
        _ => None,
    }
}

fn compare(op: &str, v: &Value, values: Vec<Value>) -> Option<Left> {
    let term = v.get("term")?;
    let term = match term.as_str() {
        Some(name) => name,
        None if term.get("type")?.as_str()? == "reference" => term.get("term")?.as_str()?,
        None => return None,
    };
    let op = single(op, &values).to_owned();
    Some(Left::Filter(Tree::Leaf(Compare {
        op,
        term: term.to_owned(),
        values,
    })))
}

/// `in` of one value is `eq`.
fn single<'a>(op: &'a str, values: &[Value]) -> &'a str {
    if op == "in" && values.len() == 1 {
        "eq"
    } else {
        op
    }
}

/// A literal is bare or an object with its value.
fn literal(v: &Value) -> Value {
    match (v.get("type").and_then(Value::as_str), v.get("value")) {
        (Some("literal"), Some(inner)) => inner.clone(),
        _ => v.clone(),
    }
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
        if !self.step(1)
            || atom.term != left.term
            || single(atom.op, values) != left.op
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
            || (left.op == "in"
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

/// `v` as the filter sent writes a value of `ty`. Days and microseconds are read as numbers too.
fn canonical(v: &Value, ty: &IcebergType) -> Option<Value> {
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
