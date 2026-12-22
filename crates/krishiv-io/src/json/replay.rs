// SPDX-License-Identifier: Apache-2.0
//! A record holding a string that cannot be decoded, replayed through
//! Spark's converters, so the record is kept or lost as Spark keeps or
//! loses it.
//!
//! Spark 4.3.0's `JacksonParser` reads a record with one Jackson parser that
//! nested converters share (`convertObject`, `convertMap`, `convertArray`).
//! A string that fails at its last character fails twice: once where it is
//! read (or skipped), and once more at its closing quote, where the parser
//! expected a comma. A struct or map converter catches a failure inside a
//! member's value and reads on, but the next token it asks for is outside
//! its `try`, so the stray quote throws out of it; the converter above
//! catches that as its own member's failure and reads on from the same
//! parser, which is still inside the inner object. A list converter catches
//! only partial results. The record is lost when a failure leaves the root
//! converter. The replay walks the record's tokens with the converters the
//! schema gives and applies each one's catch rule.
//!
//! Not replayed: the values the converters return. A column whose value
//! failed is null here, and the members the root reads after it lost its
//! place (Spark takes them as columns when their names match) are not read
//! ("A string that fails inside a nested value of a JSON record" in
//! `docs/concepts/known-differences.md`). A scalar converts when the
//! record's converter takes it (`converts`); one that does not throws out of
//! a list (a list converter does not catch it), so the struct or map above
//! skips the rest of the list.

use std::collections::HashMap;

use super::decode::{Broken, JVal};
use super::nested::Shape;
use crate::csv::convert::Kind;

/// One Jackson token of the record.
#[derive(Debug, Clone, Copy)]
enum Tok<'v> {
    /// `{` (`true`) or `[`.
    Start(bool),
    /// `}` (`true`) or `]`.
    End(bool),
    /// A member name.
    Name(&'v str),
    /// A scalar.
    Value(&'v JVal),
}

/// Why a converter stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// A parse failure (Jackson's `JsonParseException`).
    Parse,
    /// A value of another type (Spark's `CannotParseJSONFieldException`).
    Conv,
    /// A partial result: a struct, map or list with a failed value
    /// (Spark's `PartialValueException`).
    Partial,
    /// A string with an encoded surrogate that a converter read: the whole
    /// record is lost.
    Lost,
}

/// One parsing context: an object (`true`) or array, and the name of the
/// object's current member.
struct Context<'v> {
    object: bool,
    name: Option<&'v str>,
}

/// The parser the converters share.
struct Jackson<'v> {
    toks: Vec<Tok<'v>>,
    /// The next token to return.
    next: usize,
    /// The current token.
    cur: Option<Tok<'v>>,
    /// The current token is a string that fails and was not read yet.
    incomplete: bool,
    /// A failed string's closing quote is next: the parser fails there.
    stray: bool,
    contexts: Vec<Context<'v>>,
    /// Whether a scalar converts to a leaf of a kind and Spark type name.
    converts: &'v dyn Fn(&Kind, &str, &JVal) -> bool,
}

/// How the root reads one of the record's members.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Member {
    /// Not in its place: the root never reaches its name, or reads it as
    /// another object's member. Its column is not set.
    Unread,
    /// Its value fails, or leaves the parser outside it: the column keeps the
    /// value of an earlier member of the name, or is null.
    Null,
    /// Read as a column: its value converts, or converts in part (a struct,
    /// map or list holding a failed value), as the converters read it.
    Read,
}

/// How the root object's members read, when the record is kept.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Replay {
    /// Each member's reading.
    pub members: Vec<Member>,
    /// Whether a member failed: the record is malformed, with the columns
    /// read.
    pub partial: bool,
}

/// Replays a record whose root object has `fields`, with `column` giving the
/// shape of each column the schema reads by name and `converts` whether a
/// scalar converts to a leaf (its kind and Spark type name): `None` when the
/// record is lost.
pub(crate) fn record<'s>(
    fields: &[(String, JVal)],
    column: impl Fn(&str) -> Option<&'s Shape>,
    converts: &dyn Fn(&Kind, &str, &JVal) -> bool,
) -> Option<Replay> {
    let mut toks = vec![Tok::Start(true)];
    // The member of each token the root reads in its place (a member's name
    // and the first token of its value), and the token after each value.
    let mut member = vec![None];
    let mut after = Vec::with_capacity(fields.len());
    for (n, (name, v)) in fields.iter().enumerate() {
        toks.push(Tok::Name(name));
        member.push(Some(n));
        member.push(Some(n));
        flatten(v, &mut toks);
        member.resize(toks.len(), None);
        after.push(toks.len());
    }
    toks.push(Tok::End(true));
    let mut p = Jackson {
        toks,
        next: 1,
        cur: Some(Tok::Start(true)),
        incomplete: false,
        stray: false,
        contexts: vec![
            Context {
                object: false,
                name: None,
            },
            Context {
                object: true,
                name: None,
            },
        ],
        converts,
    };
    let mut r = Replay {
        members: vec![Member::Unread; fields.len()],
        partial: false,
    };
    p.root(&column, &member, &after, &mut r).ok().map(|()| r)
}

/// Appends a value's tokens.
fn flatten<'v>(v: &'v JVal, out: &mut Vec<Tok<'v>>) {
    match v {
        JVal::Object(fields, ..) => {
            out.push(Tok::Start(true));
            for (name, v) in fields {
                out.push(Tok::Name(name));
                flatten(v, out);
            }
            out.push(Tok::End(true));
        }
        JVal::Array(items, _) => {
            out.push(Tok::Start(false));
            for v in items {
                flatten(v, out);
            }
            out.push(Tok::End(false));
        }
        _ => out.push(Tok::Value(v)),
    }
}

/// Whether a scalar is a string Jackson fails in.
fn fails(v: &JVal) -> bool {
    matches!(v, JVal::Broken(how) if *how != Broken::Surrogate)
}

impl<'v> Jackson<'v> {
    /// `nextToken`: a string that fails and was not read is skipped, which
    /// fails; then its closing quote fails.
    fn next_token(&mut self) -> Result<Option<Tok<'v>>, Fault> {
        if self.incomplete {
            self.fail_string();
            return Err(Fault::Parse);
        }
        if self.stray {
            self.stray = false;
            return Err(Fault::Parse);
        }
        let Some(&t) = self.toks.get(self.next) else {
            self.cur = None;
            return Ok(None);
        };
        self.next += 1;
        self.cur = Some(t);
        match t {
            Tok::Start(object) => self.contexts.push(Context { object, name: None }),
            Tok::End(_) => {
                self.contexts.pop();
            }
            Tok::Name(name) => {
                if let Some(c) = self.contexts.last_mut() {
                    c.name = Some(name);
                }
            }
            Tok::Value(v) => self.incomplete = fails(v),
        }
        Ok(Some(t))
    }

    /// `currentName`: an object's start takes the name of the context
    /// around it; a value in an array has none.
    fn current_name(&self) -> Option<&'v str> {
        let at = match self.cur {
            Some(Tok::Start(_)) => self.contexts.len().checked_sub(2)?,
            _ => self.contexts.len().checked_sub(1)?,
        };
        let c = self.contexts.get(at)?;
        if c.object { c.name } else { None }
    }

    /// The current string fails: a closing quote right after the failing
    /// character is stray ([`Broken::Quote`], [`Broken::ItemQuote`]); after
    /// one that fails earlier the parser reads on at the comma.
    fn fail_string(&mut self) {
        self.incomplete = false;
        self.stray = matches!(
            self.cur,
            Some(Tok::Value(JVal::Broken(Broken::Quote | Broken::ItemQuote)))
        );
    }

    /// `getText` of the current string.
    fn read_string(&mut self) -> Result<(), Fault> {
        match self.cur {
            Some(Tok::Value(JVal::Broken(Broken::Surrogate))) => Err(Fault::Lost),
            Some(Tok::Value(_)) if self.incomplete => {
                self.fail_string();
                Err(Fault::Parse)
            }
            _ => Ok(()),
        }
    }

    /// `skipChildren`: past the end of the current object or array.
    fn skip_children(&mut self) -> Result<(), Fault> {
        if !matches!(self.cur, Some(Tok::Start(_))) {
            return Ok(());
        }
        let mut depth = 1usize;
        loop {
            match self.next_token()? {
                None => return Ok(()),
                Some(Tok::Start(_)) => depth += 1,
                Some(Tok::End(_)) => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(());
                    }
                }
                Some(_) => {}
            }
        }
    }

    /// `nextUntil`: the next token, unless it is the end it stops on.
    fn next_until(&mut self, object: bool) -> Result<bool, Fault> {
        Ok(match self.next_token()? {
            None => false,
            Some(Tok::End(o)) => o != object,
            Some(_) => true,
        })
    }

    /// A value converter of `shape` (`parseJsonToken`), from the current
    /// token.
    fn convert(&mut self, shape: &Shape) -> Result<(), Fault> {
        while let Some(Tok::Name(..)) = self.cur {
            self.next_token()?;
        }
        let Some(t) = self.cur else {
            return Ok(());
        };
        match (shape, t) {
            (_, Tok::Value(JVal::Null)) => Ok(()),
            (Shape::Struct(fields, index), Tok::Start(true)) => self.object(fields, index),
            (Shape::Map(value), Tok::Start(true)) => self.map(value),
            (Shape::List(element), Tok::Start(false)) => self.array(element),
            // A string reads a string, and copies the text of anything
            // else, skipping it.
            (Shape::Leaf(Kind::Str, target), Tok::Value(v)) => {
                self.read_string()?;
                self.converted(&Kind::Str, target, v)
            }
            (Shape::Leaf(Kind::Str, _), _) => self.skip_children(),
            // Another type reads a string's text (its length when it does
            // not take strings) and fails on anything it does not take.
            (_, Tok::Value(v @ (JVal::Str(..) | JVal::Broken(_)))) => {
                self.read_string()?;
                match (shape, v) {
                    (Shape::Leaf(kind, target), _) => self.converted(kind, target, v),
                    (_, JVal::Broken(_)) => Ok(()),
                    _ => Err(Fault::Conv),
                }
            }
            (Shape::Leaf(kind, target), Tok::Value(v)) => self.converted(kind, target, v),
            _ => Err(Fault::Conv),
        }
    }

    /// A scalar the leaf's converter read: [`Fault::Conv`] when it does not
    /// convert (`failedConversion`, or a value of the token that is not one
    /// of the type).
    fn converted(&self, kind: &Kind, target: &str, v: &JVal) -> Result<(), Fault> {
        if matches!(v, JVal::Broken(_)) || (self.converts)(kind, target, v) {
            Ok(())
        } else {
            Err(Fault::Conv)
        }
    }

    /// Records a caught failure of a struct or map member: partial results
    /// are kept, anything else is skipped past.
    fn caught(&mut self, fault: Fault) -> Result<(), Fault> {
        match fault {
            Fault::Partial => Ok(()),
            Fault::Lost => Err(Fault::Lost),
            Fault::Parse | Fault::Conv => self.skip_children(),
        }
    }

    /// `convertObject` of a nested struct.
    fn object(
        &mut self,
        fields: &[(String, Shape)],
        index: &HashMap<String, usize>,
    ) -> Result<(), Fault> {
        let mut bad = false;
        while self.next_until(true)? {
            match self.current_name().and_then(|n| index.get(n)) {
                Some(&i) => {
                    if let Err(fault) = self.convert(&fields[i].1) {
                        bad = true;
                        self.caught(fault)?;
                    }
                }
                None => self.skip_children()?,
            }
        }
        if bad { Err(Fault::Partial) } else { Ok(()) }
    }

    /// `convertMap`.
    fn map(&mut self, value: &Shape) -> Result<(), Fault> {
        let mut bad = false;
        while self.next_until(true)? {
            if let Err(fault) = self.convert(value) {
                bad = true;
                self.caught(fault)?;
            }
        }
        if bad { Err(Fault::Partial) } else { Ok(()) }
    }

    /// `convertArray`: only partial results are caught.
    fn array(&mut self, element: &Shape) -> Result<(), Fault> {
        let mut bad = false;
        while self.next_until(false)? {
            match self.convert(element) {
                Ok(()) => {}
                Err(Fault::Partial) => bad = true,
                Err(fault) => return Err(fault),
            }
        }
        if bad { Err(Fault::Partial) } else { Ok(()) }
    }

    /// `convertObject` of the root, noting how each member reads: an
    /// error out of it loses the record.
    fn root<'s>(
        &mut self,
        column: &impl Fn(&str) -> Option<&'s Shape>,
        member: &[Option<usize>],
        after: &[usize],
        r: &mut Replay,
    ) -> Result<(), Fault> {
        while self.next_until(true)? {
            let at = member.get(self.next - 1).copied().flatten();
            let Some(shape) = self.current_name().and_then(column) else {
                self.skip_children()?;
                continue;
            };
            let got = self.convert(shape);
            let in_place =
                |p: &Self, n: usize| after.get(n) == Some(&p.next) && !p.stray && !p.incomplete;
            if let Some(n) = at
                && let Some(m) = r.members.get_mut(n)
            {
                *m = match got {
                    // A scalar that does not convert is read in place, so the
                    // column's own conversion gives the record its cause.
                    Ok(()) | Err(Fault::Partial | Fault::Conv) if in_place(self, n) => Member::Read,
                    _ => Member::Null,
                };
            }
            if let Err(fault) = got {
                r.partial = true;
                self.caught(fault)?;
            }
        }
        Ok(())
    }
}
