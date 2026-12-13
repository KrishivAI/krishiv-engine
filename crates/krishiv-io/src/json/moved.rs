// SPDX-License-Identifier: Apache-2.0
//! A record whose map caught `timeParserPolicy=EXCEPTION`'s upgrade error
//! from inside a struct or list value, read as Spark reads it: the parser
//! stays inside that value and the converters above read on from there
//! (`krishiv_kernels::json::cursor`). The decoder reads the record again
//! here when [`JsonConverter::moved`] is set, or when the read in place met
//! the upgrade error (the walk decides whether Spark reaches it).

use std::cell::RefCell;

use krishiv_common::error::KrishivError;
use krishiv_kernels::json::cursor::{self, Got, Leaf, Tok};

use super::convert::{JsonConverter, NonString};
use super::decode::{JVal, shown_name};
use super::nested::{Fail, NVal, Shape};
use crate::csv::convert::{Kind, Val};

/// The record's values as Spark's converters read them over one cursor:
/// one per column slot (`None` when the root never set it), and whether a
/// member failed (the record is malformed). `column` gives a member name's
/// slot and shape.
///
/// # Errors
/// The error of a value that fails the query (the upgrade error outside a
/// map, an unknown time zone), when the root reaches it.
pub(crate) fn record<'s>(
    conv: &JsonConverter<'_>,
    fields: &[(String, JVal)],
    column: &dyn Fn(&str) -> Option<(usize, &'s Shape)>,
    slots: usize,
    raw: &str,
) -> Result<(Vec<Option<NVal>>, bool), KrishivError> {
    let mut toks = vec![Tok::Start(true)];
    let mut nodes: Vec<Option<&JVal>> = vec![None];
    for (name, v) in fields {
        toks.push(Tok::Name(name));
        nodes.push(None);
        flatten(v, &mut toks, &mut nodes);
    }
    toks.push(Tok::End(true));
    nodes.push(None);
    // The column shape and the cursor's shape of each column a member name
    // of the record names, at any depth (the root reads names inside other
    // objects once the parser moved), by slot.
    let mut shapes: Vec<Option<(&Shape, cursor::Shape<&Shape>)>> =
        (0..slots).map(|_| None).collect();
    for name in toks.iter().filter_map(|t| match t {
        Tok::Name(n) => Some(*n),
        _ => None,
    }) {
        if let Some((slot, shape)) = column(name)
            && let Some(s) = shapes.get_mut(slot)
            && s.is_none()
        {
            *s = Some((shape, of(shape)));
        }
    }
    let by_name = |name: &str| {
        let (slot, _) = column(name)?;
        Some((slot, &shapes.get(slot)?.as_ref()?.1))
    };
    // The last one only: the error that leaves the root ends the walk.
    let raised = RefCell::new(None);
    let mut leaf = |shape: &&Shape, node: usize| {
        // A string column at a closing bracket reads its text under exact
        // string parsing (the file's bytes); Jackson's generator fails to
        // copy it otherwise (`JacksonParser`'s string converter, `case
        // other`; Spark 4.3.0 run of probe 8).
        if matches!(toks.get(node), Some(Tok::End(_))) {
            return if conv.text == NonString::Exact {
                Leaf::Converts
            } else {
                Leaf::Fails
            };
        }
        match conv.value(shape, None, nodes.get(node).copied().flatten(), raw) {
            Ok(_) | Err(Fail::Partial(..)) => Leaf::Converts,
            Err(Fail::Whole(_)) => Leaf::Fails,
            Err(Fail::Fatal(e)) => {
                *raised.borrow_mut() = Some((node, e));
                Leaf::Raises
            }
        }
    };
    let root = cursor::walk(&toks, &by_name, &mut leaf);
    // The query fails with the error of the scalar that left the root, not
    // with an earlier one a map caught (Spark 4.3.0: "Fail to parse
    // '33/01/2020'" for `{"m":{"a":{"d":"32/01/2020"},"t":"33/01/2020"}}`).
    if let Some(at) = root.raised
        && let Some((_, e)) = raised.into_inner().filter(|(n, _)| *n == at)
    {
        return Err(e);
    }
    let mut out: Vec<Option<NVal>> = (0..slots).map(|_| None).collect();
    let read = Reader {
        conv,
        toks: &toks,
        nodes: &nodes,
        raw,
    };
    for (_, slot, got) in &root.members {
        if let (Some(got), Some(Some((shape, _))), Some(o)) =
            (got, shapes.get(*slot), out.get_mut(*slot))
        {
            *o = Some(read.value(got, shape));
        }
    }
    Ok((out, root.failed()))
}

/// What [`flatten`] has left to append, last first.
enum Work<'v> {
    Value(&'v JVal),
    Name(&'v str),
    End(bool),
}

/// The most bytes [`record`] holds beside the tree of a record of `values` values and `text_len` bytes of text:
/// reserved with the tree.
pub(super) fn size(values: usize, text_len: usize) -> usize {
    use std::mem::size_of;
    // A value has at most a name, itself or its start, and an end; a vector's capacity is at most twice its length
    // (four at least). What the converters read, its values and their copy into the row hold one entry a value.
    let token = size_of::<Tok<'_>>() + size_of::<Option<&JVal>>() + size_of::<Work<'_>>();
    let read = 2 * size_of::<(usize, usize, Option<Got>)>() + 4 * size_of::<(String, NVal)>();
    values
        .saturating_add(2)
        .saturating_mul(2 * 3 * token + read)
        .saturating_add(text_len.saturating_mul(2))
}

/// Appends a value's tokens and nodes. Iterative: a document may nest up to the reader's depth limit.
fn flatten<'v>(v: &'v JVal, toks: &mut Vec<Tok<'v>>, nodes: &mut Vec<Option<&'v JVal>>) {
    let mut work = vec![Work::Value(v)];
    while let Some(w) = work.pop() {
        match w {
            Work::Name(name) => {
                toks.push(Tok::Name(name));
                nodes.push(None);
            }
            Work::End(object) => {
                toks.push(Tok::End(object));
                nodes.push(None);
            }
            Work::Value(v @ JVal::Object(fields, ..)) => {
                toks.push(Tok::Start(true));
                nodes.push(Some(v));
                work.push(Work::End(true));
                for (name, v) in fields.iter().rev() {
                    work.push(Work::Value(v));
                    work.push(Work::Name(name));
                }
            }
            Work::Value(v @ JVal::Array(items, _)) => {
                toks.push(Tok::Start(false));
                nodes.push(Some(v));
                work.push(Work::End(false));
                work.extend(items.iter().rev().map(Work::Value));
            }
            Work::Value(v @ JVal::Null) => {
                toks.push(Tok::Null);
                nodes.push(Some(v));
            }
            Work::Value(v) => {
                toks.push(Tok::Value);
                nodes.push(Some(v));
            }
        }
    }
}

/// The cursor's shape of a column shape.
fn of(shape: &Shape) -> cursor::Shape<&Shape> {
    match shape {
        Shape::Leaf(kind, _) => cursor::Shape::Leaf {
            leaf: shape,
            string: matches!(kind, Kind::Str),
        },
        Shape::Struct(fields, _) => {
            cursor::Shape::of_struct(fields.iter().map(|(n, s)| (n.clone(), of(s))).collect())
        }
        Shape::List(element) => cursor::Shape::List(Box::new(of(element))),
        Shape::Map(value) => cursor::Shape::Map(Box::new(of(value))),
    }
}

/// Values of what the converters read.
struct Reader<'a, 'v> {
    conv: &'a JsonConverter<'a>,
    toks: &'a [Tok<'v>],
    nodes: &'a [Option<&'v JVal>],
    raw: &'a str,
}

impl Reader<'_, '_> {
    /// The value `got` read as `shape`: a failed struct member leaves the
    /// field's earlier value (or null).
    fn value(&self, got: &Got, shape: &Shape) -> NVal {
        match (got, shape) {
            // A string read at a closing bracket: its text.
            (Got::Leaf(node), _) => match self.toks.get(*node) {
                Some(Tok::End(true)) => NVal::Leaf(Val::Text("}".to_owned())),
                Some(Tok::End(false)) => NVal::Leaf(Val::Text("]".to_owned())),
                _ => match self.conv.value(
                    shape,
                    None,
                    self.nodes.get(*node).copied().flatten(),
                    self.raw,
                ) {
                    Ok(v) | Err(Fail::Partial(v, _)) => v,
                    Err(Fail::Whole(_) | Fail::Fatal(_)) => NVal::Null,
                },
            },
            (Got::Struct(members), Shape::Struct(fields, _)) => {
                let mut out = vec![NVal::Null; fields.len()];
                for (i, got) in members {
                    if let (Some(got), Some((_, field)), Some(o)) =
                        (got, fields.get(*i), out.get_mut(*i))
                    {
                        *o = self.value(got, field);
                    }
                }
                NVal::Struct(out)
            }
            (Got::List(items), Shape::List(element)) => {
                NVal::List(items.iter().map(|g| self.value(g, element)).collect())
            }
            (Got::Map(entries), Shape::Map(value)) => NVal::Map(
                entries
                    .iter()
                    .map(|(k, g)| {
                        let key = match self.toks.get(*k) {
                            Some(Tok::Name(n)) => shown_name(n, self.conv.keyed_names).into_owned(),
                            _ => String::new(),
                        };
                        (key, self.value(g, value))
                    })
                    .collect(),
            ),
            _ => NVal::Null,
        }
    }
}
