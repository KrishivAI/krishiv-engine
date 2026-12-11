// SPDX-License-Identifier: Apache-2.0
//! Spark's JSON converters over one shared parser cursor, for a record where
//! `timeParserPolicy=EXCEPTION`'s upgrade error left that cursor inside a
//! value.
//!
//! Spark 4.3.0's `JacksonParser` reads a record with one Jackson parser that
//! the nested converters share. A struct converter (`convertObject`)
//! rethrows a `SparkUpgradeException`, a list converter (`convertArray`)
//! catches only partial results, but a map converter (`convertMap`) catches
//! every `NonFatal` error, the upgrade error too, and calls `skipChildren`,
//! which does nothing when the parser stands on a scalar. So when the error
//! comes from inside a struct or list that is a map's value, the parser is
//! still inside that value: the map reads on from there and ends at the
//! inner value's closing brace, then fails its key and value count check
//! (`ArrayBasedMapData`), and the converters above it read on from the
//! wrong place too. Later members of the enclosing objects read `NULL`, or
//! the value of another object's member of the same name (Spark 4.3.0 run of
//! `tests/scripts/probe_time_parser_exception_5.scala`:
//! `{"m":{"a":{"d":"32/01/2020"},"x":7},"x":1}` reads `x` as 7).
//!
//! [`walk`] replays the converters over the record's tokens with those
//! rules and returns what each one read ([`Got`]); the JSON file reader turns
//! that into values, and `from_json` into a JSON text its reader reads to the
//! same values. Callers walk a record whose map caught an upgrade error
//! from a nested value, or whose read in place met an upgrade error (the
//! walk decides whether Spark's converters reach it); in any other record
//! the cursor never leaves its place and the readers' own rules give the
//! same values.

use std::collections::HashMap;

/// One token of a record, as Jackson returns them. A token's position in the
/// slice is its node: a scalar's node is its value, an object's or array's
/// start node its whole text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tok<'t> {
    /// `{` (`true`) or `[`.
    Start(bool),
    /// `}` (`true`) or `]`.
    End(bool),
    /// A member name.
    Name(&'t str),
    /// A scalar other than `null`.
    Value,
    /// `null`.
    Null,
}

/// What a column (or a part of one) reads.
#[derive(Debug)]
pub enum Shape<L> {
    /// A scalar of the caller's leaf type; `string` when it is a string,
    /// which reads an object or array as its text.
    Leaf {
        /// The caller's leaf type.
        leaf: L,
        /// Whether the leaf is a string.
        string: bool,
    },
    /// A struct: its fields, and each name's position (the first field of a
    /// name).
    Struct(Vec<(String, Shape<L>)>, HashMap<String, usize>),
    /// An array of the element shape.
    List(Box<Shape<L>>),
    /// A map with string keys, of the value shape.
    Map(Box<Shape<L>>),
}

impl<L> Shape<L> {
    /// A struct shape of `fields`.
    #[must_use]
    pub fn of_struct(fields: Vec<(String, Self)>) -> Self {
        let mut index = HashMap::with_capacity(fields.len());
        for (i, (n, _)) in fields.iter().enumerate() {
            index.entry(n.clone()).or_insert(i);
        }
        Self::Struct(fields, index)
    }
}

/// How a scalar converts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Leaf {
    /// It converts.
    Converts,
    /// It does not (the converter throws a `NonFatal` error).
    Fails,
    /// It raises `timeParserPolicy=EXCEPTION`'s upgrade error, or an error
    /// that fails the query in any mode.
    Raises,
}

/// What a converter read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Got {
    /// JSON `null`.
    Null,
    /// The scalar (or, for a string, the object or array) at this node.
    Leaf(usize),
    /// A struct's members in the order read: the field and its value, or
    /// `None` when the member failed (the struct keeps any earlier value of
    /// the field, and is a partial result).
    Struct(Vec<(usize, Option<Got>)>),
    /// A list's elements.
    List(Vec<Got>),
    /// A map's entries: the node of each key's name and its value.
    Map(Vec<(usize, Got)>),
}

impl Got {
    /// Whether a member failed anywhere inside.
    #[must_use]
    pub fn failed(&self) -> bool {
        match self {
            Self::Null | Self::Leaf(_) => false,
            Self::Struct(ms) => ms.iter().any(|(_, v)| v.as_ref().is_none_or(Self::failed)),
            Self::List(vs) => vs.iter().any(Self::failed),
            Self::Map(kv) => kv.iter().any(|(_, v)| v.failed()),
        }
    }
}

/// What the root converter read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Root {
    /// The root's members in the order read: the column's name node, its
    /// shape's position among the caller's columns, and its value (`None`
    /// when the member failed; the column keeps any earlier value).
    pub members: Vec<(usize, usize, Option<Got>)>,
    /// The scalar whose error left the root, which fails the query: the
    /// members after it are not read.
    pub raised: Option<usize>,
}

impl Root {
    /// Whether a member failed: the record is malformed.
    #[must_use]
    pub fn failed(&self) -> bool {
        self.members
            .iter()
            .any(|(_, _, v)| v.as_ref().is_none_or(Got::failed))
    }
}

/// Why a converter stopped.
enum Fault {
    /// A `NonFatal` error: struct and map converters catch it.
    Fails,
    /// An error a struct converter rethrows (the upgrade error), at a node.
    Raises(usize),
}

/// One parsing context: an object (`true`) or array, and the name node of
/// the object's current member.
struct Context {
    object: bool,
    name: Option<usize>,
}

/// The converters and the parser they share.
struct Cursor<'t, 'f, L> {
    toks: &'t [Tok<'t>],
    /// The current token's node; `toks.len()` past the end.
    at: usize,
    contexts: Vec<Context>,
    leaf: &'f mut dyn FnMut(&L, usize) -> Leaf,
}

/// The shape of the column a member name reads, and its position among the
/// caller's columns.
pub type Columns<'c, 's, L> = &'c dyn Fn(&str) -> Option<(usize, &'s Shape<L>)>;

/// Replays the root converter over a record's tokens (`toks[0]` is the
/// record's `{`): `column` gives the shape of the column a name reads, and
/// its position, and `leaf` how the scalar (or a string's object) at a
/// node converts to a leaf type.
pub fn walk<'s, L: 's>(
    toks: &[Tok<'_>],
    column: Columns<'_, 's, L>,
    leaf: &mut dyn FnMut(&L, usize) -> Leaf,
) -> Root {
    let mut c = Cursor {
        toks,
        at: 0,
        contexts: vec![Context {
            object: true,
            name: None,
        }],
        leaf,
    };
    let mut root = Root {
        members: Vec::new(),
        raised: None,
    };
    while c.next_until(true) {
        let named = c
            .current_name()
            .and_then(|n| Some((n, column(c.name_text(n)?)?)));
        let Some((name, (col, shape))) = named else {
            c.skip_children();
            continue;
        };
        match c.convert(shape) {
            Ok(v) => root.members.push((name, col, Some(v))),
            Err(Fault::Fails) => {
                root.members.push((name, col, None));
                c.skip_children();
            }
            Err(Fault::Raises(node)) => {
                root.raised = Some(node);
                break;
            }
        }
    }
    root
}

impl<L> Cursor<'_, '_, L> {
    fn cur(&self) -> Option<Tok<'_>> {
        self.toks.get(self.at).copied()
    }

    /// `nextToken`.
    fn next_token(&mut self) -> Option<Tok<'_>> {
        self.at = self.at.saturating_add(1).min(self.toks.len());
        let t = self.toks.get(self.at).copied()?;
        match t {
            Tok::Start(object) => self.contexts.push(Context { object, name: None }),
            Tok::End(_) => {
                self.contexts.pop();
            }
            Tok::Name(_) => {
                if let Some(c) = self.contexts.last_mut() {
                    c.name = Some(self.at);
                }
            }
            Tok::Value | Tok::Null => {}
        }
        Some(t)
    }

    /// The text of the name at `node`.
    fn name_text(&self, node: usize) -> Option<&str> {
        match self.toks.get(node) {
            Some(Tok::Name(n)) => Some(n),
            _ => None,
        }
    }

    /// `currentName`'s node: an object's start takes the name of the context
    /// around it; a value in an array has none.
    fn current_name(&self) -> Option<usize> {
        let at = match self.cur() {
            Some(Tok::Start(_)) => self.contexts.len().checked_sub(2)?,
            _ => self.contexts.len().checked_sub(1)?,
        };
        let c = self.contexts.get(at)?;
        if c.object { c.name } else { None }
    }

    /// `skipChildren`: past the end of the current object or array; nothing
    /// on any other token.
    fn skip_children(&mut self) {
        if !matches!(self.cur(), Some(Tok::Start(_))) {
            return;
        }
        let mut depth = 1_usize;
        loop {
            match self.next_token() {
                None => return,
                Some(Tok::Start(_)) => depth = depth.saturating_add(1),
                Some(Tok::End(_)) => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return;
                    }
                }
                Some(_) => {}
            }
        }
    }

    /// `nextUntil`: the next token, unless it is the end it stops on (or
    /// there is none).
    fn next_until(&mut self, object: bool) -> bool {
        match self.next_token() {
            None => false,
            Some(Tok::End(o)) => o != object,
            Some(_) => true,
        }
    }

    /// A scalar's conversion at the current node.
    fn scalar(&mut self, leaf: &L) -> Result<Got, Fault> {
        let node = self.at;
        match (self.leaf)(leaf, node) {
            Leaf::Converts => Ok(Got::Leaf(node)),
            Leaf::Fails => Err(Fault::Fails),
            Leaf::Raises => Err(Fault::Raises(node)),
        }
    }

    /// A value converter (`makeConverter`'s `parseJsonToken`), from the
    /// current token: a member name is first stepped over.
    fn convert(&mut self, shape: &Shape<L>) -> Result<Got, Fault> {
        while let Some(Tok::Name(_)) = self.cur() {
            self.next_token();
        }
        let Some(t) = self.cur() else {
            return Ok(Got::Null);
        };
        match (shape, t) {
            (_, Tok::Null) => Ok(Got::Null),
            (Shape::Struct(fields, index), Tok::Start(true)) => self.object(fields, index),
            (Shape::Map(value), Tok::Start(true)) => self.map(value),
            (Shape::List(element), Tok::Start(false)) => self.array(element),
            // A string copies an object's or array's text, to its end.
            (Shape::Leaf { leaf, string: true }, Tok::Start(_)) => {
                let got = self.scalar(leaf);
                self.skip_children();
                got
            }
            // A string takes any token (`case other`), a closing bracket the
            // parser stands on too: with exact string parsing over the
            // file's bytes its text (`]`), otherwise Jackson's generator
            // fails to copy it. The caller's `leaf` answers which.
            (Shape::Leaf { leaf, string: true }, Tok::End(_))
            | (Shape::Leaf { leaf, .. }, Tok::Value) => self.scalar(leaf),
            _ => Err(Fault::Fails),
        }
    }

    /// `convertObject` of a nested struct: a failed member is caught and
    /// skipped, the upgrade error rethrown.
    fn object(
        &mut self,
        fields: &[(String, Shape<L>)],
        index: &HashMap<String, usize>,
    ) -> Result<Got, Fault> {
        let mut members = Vec::new();
        while self.next_until(true) {
            let i = self
                .current_name()
                .and_then(|n| self.name_text(n))
                .and_then(|n| index.get(n))
                .copied();
            let Some((i, (_, shape))) = i.and_then(|i| Some((i, fields.get(i)?))) else {
                self.skip_children();
                continue;
            };
            match self.convert(shape) {
                Ok(v) => members.push((i, Some(v))),
                Err(Fault::Fails) => {
                    members.push((i, None));
                    self.skip_children();
                }
                Err(raised @ Fault::Raises(_)) => return Err(raised),
            }
        }
        Ok(Got::Struct(members))
    }

    /// `convertMap`: every value error is caught and skipped, and then fails
    /// the whole map (its key and value counts differ).
    fn map(&mut self, value: &Shape<L>) -> Result<Got, Fault> {
        let mut entries = Vec::new();
        let mut whole = false;
        while self.next_until(true) {
            let key = self.current_name();
            match self.convert(value) {
                Ok(v) => match key {
                    Some(k) => entries.push((k, v)),
                    // A value read outside an object has no key (Spark's key
                    // is null): not modelled, the map fails.
                    None => whole = true,
                },
                Err(Fault::Fails | Fault::Raises(_)) => {
                    whole = true;
                    self.skip_children();
                }
            }
        }
        if whole {
            Err(Fault::Fails)
        } else {
            Ok(Got::Map(entries))
        }
    }

    /// `convertArray`: only partial results are caught.
    fn array(&mut self, element: &Shape<L>) -> Result<Got, Fault> {
        let mut items = Vec::new();
        while self.next_until(false) {
            items.push(self.convert(element)?);
        }
        Ok(Got::List(items))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tokens of a small JSON text whose scalars are single words: a word
    /// `bad` raises, `no` fails, anything else converts.
    fn toks(text: &str) -> Vec<Tok<'_>> {
        let mut out = Vec::new();
        let words = text
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter(|w| !w.is_empty());
        for w in words {
            out.push(match w {
                "{" => Tok::Start(true),
                "}" => Tok::End(true),
                "[" => Tok::Start(false),
                "]" => Tok::End(false),
                "null" => Tok::Null,
                w if w.ends_with(':') => Tok::Name(w.trim_end_matches(':')),
                _ => Tok::Value,
            });
        }
        out
    }

    fn leaf() -> Shape<()> {
        Shape::Leaf {
            leaf: (),
            string: false,
        }
    }

    fn run(text: &str, cols: &[(&str, Shape<()>)]) -> Root {
        let words: Vec<&str> = text
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter(|w| !w.is_empty())
            .collect();
        let t = toks(text);
        let column = |n: &str| {
            cols.iter()
                .position(|(c, _)| *c == n)
                .and_then(|i| Some((i, &cols.get(i)?.1)))
        };
        walk(&t, &column, &mut |(), node| match words.get(node) {
            Some(&"bad") => Leaf::Raises,
            Some(&"no") => Leaf::Fails,
            _ => Leaf::Converts,
        })
    }

    fn map_of_struct() -> Shape<()> {
        Shape::Map(Box::new(Shape::of_struct(vec![("d".to_owned(), leaf())])))
    }

    #[test]
    fn a_map_left_inside_its_value_ends_the_record() {
        // {"m":{"a":{"d":bad}},"x":1}: x is never read.
        let r = run(
            "{ m: { a: { d: bad } } x: 1 }",
            &[("m", map_of_struct()), ("x", leaf())],
        );
        assert_eq!(r.members, vec![(1, 0, None)]);
        assert!(r.failed());
        assert_eq!(r.raised, None);
    }

    #[test]
    fn the_root_reads_another_objects_member() {
        // {"m":{"a":{"d":bad},"x":7},"x":1}: x reads 7.
        let r = run(
            "{ m: { a: { d: bad } x: 7 } x: 1 }",
            &[("m", map_of_struct()), ("x", leaf())],
        );
        assert_eq!(r.members, vec![(1, 0, None), (8, 1, Some(Got::Leaf(9)))]);
    }

    #[test]
    fn a_list_in_a_map_reads_on_inside_the_list() {
        // {"m":{"a":[bad,"01/02/2020"]},"x":1}: the map reads the rest of
        // the list as its values, ends at its own brace; x reads 1.
        let m = Shape::Map(Box::new(Shape::List(Box::new(leaf()))));
        let r = run("{ m: { a: [ bad ok ] } x: 1 }", &[("m", m), ("x", leaf())]);
        assert_eq!(r.members, vec![(1, 0, None), (9, 1, Some(Got::Leaf(10)))]);
    }

    #[test]
    fn a_struct_around_the_map_ends_early() {
        // {"s":{"m":{"a":{"d":bad}},"y":2},"x":1}: s is [null, null], x NULL.
        let s = Shape::of_struct(vec![
            ("m".to_owned(), map_of_struct()),
            ("y".to_owned(), leaf()),
        ]);
        let r = run(
            "{ s: { m: { a: { d: bad } } y: 2 } x: 1 }",
            &[("s", s), ("x", leaf())],
        );
        assert_eq!(r.members, vec![(1, 0, Some(Got::Struct(vec![(0, None)])))]);
        assert!(r.failed());
    }

    #[test]
    fn an_upgrade_outside_a_map_raises() {
        let s = Shape::of_struct(vec![("d".to_owned(), leaf())]);
        let r = run("{ s: { d: bad } x: 1 }", &[("s", s), ("x", leaf())]);
        assert_eq!(r.raised, Some(4));
        assert!(r.members.is_empty());
    }

    #[test]
    fn a_failing_member_is_caught_in_place() {
        let s = Shape::of_struct(vec![("d".to_owned(), leaf()), ("e".to_owned(), leaf())]);
        let r = run("{ s: { d: no e: 1 } x: 2 }", &[("s", s), ("x", leaf())]);
        assert_eq!(
            r.members,
            vec![
                (
                    1,
                    0,
                    Some(Got::Struct(vec![(0, None), (1, Some(Got::Leaf(6)))]))
                ),
                (8, 1, Some(Got::Leaf(9))),
            ]
        );
    }
}
