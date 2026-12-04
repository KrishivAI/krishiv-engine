// SPDX-License-Identifier: Apache-2.0
//! The JSON tokenizer and decoder: records (one per line, or spanning lines
//! with `multiLine`) into batches, with Spark's parse modes,
//! `columnNameOfCorruptRecord` and option handling.
//!
//! The tokenizer parses a record's text into owned values (like the CSV
//! decoder's owned tokens), so a huge line holds only its own bytes plus one
//! batch. Objects and arrays are parsed with an explicit stack (never
//! recursion), keep the span of their text (a string column holds it
//! exactly, as Spark does) and may nest [`MAX_NESTING_DEPTH`] deep, as
//! Jackson allows. Values convert through `super::convert` (scalars) and
//! `super::nested` (structs, arrays, maps).

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use krishiv_common::error::{
    ErrorClass, InvalidJsonRootField, KrishivError, MalformedRecordInParsingWithoutSuggestion,
};
use krishiv_kernels::datetime_pattern::Purpose;

use super::convert::{JsonConverter, NonString};
use super::nested::{Fail, NVal, Shape, build, size_of};
use super::options::{JsonOptions, Mode, Syntax};
use super::utf8::Mark;
use crate::csv::convert::{Column, Kind, Val};
use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::io::ByteRange;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};
use crate::text::reader::{LineReader, ReadChunk, WholeReader};
use crate::text::{BATCH_ROWS, Charset, Datetimes, TextMetadata};

/// Why a record is not a flat object: always the record's defect, never a
/// bug, so every arm maps to malformed-record handling.
pub(crate) type Reason = &'static str;

/// One scalar of a flat JSON object.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum JVal {
    Null,
    Bool(bool),
    /// The raw number text and whether it is fractional (`1.5`, `1e3`,
    /// `NaN`): fractional numbers never read as integers or dates.
    Num(String, bool),
    /// An unescaped string.
    Str(String),
    /// An object: its members as written (duplicates included: a struct
    /// takes the last, a map keeps every one, as Spark does) and where its
    /// text is in the record (a string column holds that text exactly as
    /// written, as Spark's exact string parsing does).
    Object(Vec<(String, JVal)>, Span),
    /// An array: its elements and where its text is in the record.
    Array(Vec<JVal>, Span),
    /// A string Jackson cannot decode.
    Broken(Broken),
}

/// How a string cannot be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Broken {
    /// It fails at a character, and Jackson reads on after it.
    Failed,
    /// As `Failed`, and the string's closing quote follows: the parser fails
    /// there a second time and reads on after the quote.
    Quote,
    /// As `Quote`, for an array's element. A string field of a struct or map
    /// whose text holds it (Spark copies that text) fails and cuts the
    /// record at that member; a top-level column, a skipped member, a field
    /// of another type or a list element read as itself loses the whole
    /// record, and so does a second failed string after it in the same
    /// struct or map when a member reaches it through arrays alone (Spark 4.3.0,
    /// `research/qa/probes/2026-12-03-s4-r-3-json-arr-quote.scala` and
    /// `2026-12-03-s4-r-3-json-arr-quote-second.scala`).
    ItemQuote,
    /// An encoded surrogate, which only reading the string finds.
    Surrogate,
}

impl JVal {
    /// Whether the value holds a string that cannot be decoded, the ones
    /// with surrogates only when `surrogates`.
    fn broken(&self, surrogates: bool) -> bool {
        match self {
            Self::Broken(how) => surrogates || *how != Broken::Surrogate,
            Self::Object(fields, _) => fields.iter().any(|(_, v)| v.broken(surrogates)),
            Self::Array(items, _) => items.iter().any(|v| v.broken(surrogates)),
            _ => false,
        }
    }

    /// Whether the value holds a [`Broken::Quote`] string.
    fn stray_quote(&self) -> bool {
        match self {
            Self::Broken(how) => *how == Broken::Quote,
            Self::Object(fields, _) => fields.iter().any(|(_, v)| v.stray_quote()),
            Self::Array(items, _) => items.iter().any(Self::stray_quote),
            _ => false,
        }
    }

    /// Whether the value holds a [`Broken::ItemQuote`] string.
    fn item_quote(&self) -> bool {
        match self {
            Self::Broken(how) => *how == Broken::ItemQuote,
            Self::Object(fields, _) => fields.iter().any(|(_, v)| v.item_quote()),
            Self::Array(items, _) => items.iter().any(Self::item_quote),
            _ => false,
        }
    }

    /// Whether the value holds a string whose closing quote the parser
    /// fails at a second time ([`Broken::Quote`] or [`Broken::ItemQuote`]).
    fn quoted(&self) -> bool {
        self.stray_quote() || self.item_quote()
    }

    /// Whether an object, read as a struct or map, loses its record: a
    /// member that is a [`Broken::Quote`] string with a failed string in a
    /// later member, or a failed string anywhere after a
    /// [`Broken::ItemQuote`] one (in document order) that a member reaches
    /// through arrays alone. A nested object is the scope of the array
    /// strings within it ([`Self::nested_second_failure`] checks it on its
    /// own): Spark keeps `{"x":{"q":["\x01"]},"y":"\x01"}` and loses
    /// `{"x":[["\x01"]],"y":"\x01"}`. A failed string inside a nested object
    /// ends the walk: Spark reads nothing after the object it failed in, so
    /// it keeps `{"x":[{"q":["\x01"]},["\x01"]],"y":"\x01"}` (Spark 4.3.0,
    /// `research/qa/probes/2026-12-03-s4-r-3-json-arr-quote-scope.scala`,
    /// `2026-12-04-s4-r-3-json-arr-quote-scope-depth.scala` `J1`-`J4`).
    fn second_failure(&self) -> bool {
        /// Where the walk is after a value.
        #[derive(PartialEq)]
        enum Walk {
            /// Read on.
            On,
            /// A failed string after a counted array string: the record is lost.
            Lost,
            /// The walk stopped inside a nested object; nothing after it counts.
            Stop,
        }
        /// `counts`: whether an [`Broken::ItemQuote`] string here is reached
        /// from the object's member through arrays alone.
        fn walk(v: &JVal, seen: &mut bool, counts: bool) -> Walk {
            match v {
                JVal::Broken(Broken::Surrogate) => Walk::On,
                JVal::Broken(how) => {
                    if *seen {
                        return Walk::Lost;
                    }
                    *seen = counts && *how == Broken::ItemQuote;
                    Walk::On
                }
                JVal::Object(..) if v.broken(false) => {
                    if *seen {
                        Walk::Lost
                    } else {
                        Walk::Stop
                    }
                }
                JVal::Array(items, _) => items
                    .iter()
                    .map(|v| walk(v, seen, counts))
                    .find(|w| *w != Walk::On)
                    .unwrap_or(Walk::On),
                _ => Walk::On,
            }
        }
        let Self::Object(members, _) = self else {
            return false;
        };
        let mut seen = false;
        members
            .iter()
            .position(|(_, v)| *v == Self::Broken(Broken::Quote))
            .is_some_and(|i| members[i + 1..].iter().any(|(_, v)| v.broken(false)))
            || members
                .iter()
                .map(|(_, v)| walk(v, &mut seen, true))
                .find(|w| *w != Walk::On)
                == Some(Walk::Lost)
    }

    /// Whether a [`Broken::Quote`] or [`Broken::ItemQuote`] string is the
    /// value or is reached from it through arrays alone.
    fn quote_through_arrays(&self) -> bool {
        match self {
            Self::Broken(how) => matches!(how, Broken::Quote | Broken::ItemQuote),
            Self::Array(items, _) => items.iter().any(Self::quote_through_arrays),
            _ => false,
        }
    }

    /// Whether an object within the value (the value included) loses its
    /// record by [`Self::second_failure`].
    fn nested_second_failure(&self) -> bool {
        self.second_failure()
            || match self {
                Self::Object(fields, _) => fields.iter().any(|(_, v)| v.nested_second_failure()),
                Self::Array(items, _) => items.iter().any(Self::nested_second_failure),
                _ => false,
            }
    }
}

/// Byte offsets of a nested value's text within its record's text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Span {
    pub start: usize,
    pub end: usize,
}

impl Span {
    /// The value's text in `record` (empty when the span does not fit, which
    /// a record parsed from that text never gives).
    pub(crate) fn text(self, record: &str) -> &str {
        record.get(self.start..self.end).unwrap_or("")
    }
}

/// Jackson's default `StreamReadConstraints.maxNestingDepth`: a record
/// nested deeper (the top-level value is depth 1) is malformed.
pub(crate) const MAX_NESTING_DEPTH: usize = 1000;

/// A JSON object of one record: field names in order with their values,
/// duplicates included (the last one wins when the record is read).
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct JObject {
    pub fields: Vec<(String, JVal)>,
}

/// A top-level JSON value: an object (one row), a non-empty array (Spark
/// reads each element as a row), or anything else (a scalar), which the
/// malformed-record path handles.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Top {
    Object(JObject),
    /// The elements of a top-level array (an empty array has no rows).
    Array(Vec<JVal>),
    /// A scalar top-level value.
    Other(JVal),
}

impl Top {
    /// The value for inference, where one string that cannot be decoded
    /// makes the record corrupt.
    pub(crate) fn whole(self) -> Result<Self, Reason> {
        let broken = match &self {
            Self::Object(o) => o.fields.iter().any(|(_, v)| v.broken(true)),
            Self::Array(items) => items.iter().any(|v| v.broken(true)),
            Self::Other(v) => v.broken(true),
        };
        if broken {
            return Err("a string that cannot be decoded");
        }
        Ok(self)
    }
}

/// How a value holding a string that cannot be decoded reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Reads {
    /// As converted (a string of its own is null).
    Converted,
    /// The column is null.
    Null,
    /// The column is null and the members after it are not read: Spark goes
    /// on inside the object it failed in, whose end ends the record (the
    /// members it would still take from that object are not read here).
    Cut,
    /// The whole record is null.
    Whole,
}

/// Where a value's [`Reads::Cut`] comes from, which decides the containers
/// in which it loses the record when a later member, element or value holds
/// a failed string: Spark reads on inside the object it failed in and fails
/// a second time there (Spark 4.3.0,
/// `research/qa/probes/2026-12-03-s4-r-3-json-arr-quote-scope.scala` and
/// `-scope-nested.scala`, `2026-12-04-s4-r-3-json-arr-quote-scope-depth.scala`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Origin {
    /// A string field copying the text of an object a stray quote breaks,
    /// also inside arrays: it counts in no container (`G1`-`G5`, `D4`-`D6`,
    /// `D10`, `D11`).
    Copy,
    /// A string field of the value: its own string, or the text it copies
    /// when the stray quote is reached through arrays alone. A struct, list
    /// or map value cut so counts in the struct or map around it (`N1`,
    /// `N4`, `P1`, `P3`, `F2a`, `F2b`) and in a list that is a struct's field
    /// or a map's value, nested lists included (`P6`, `P7`, `R1`-`R5`), not
    /// in a list column (`K12`, `D1`-`D3`); the field itself counts in
    /// none (`F1a`, `F1e`).
    Field,
    /// A struct, list or map field of the value, cut by a `Field` or
    /// `Nested` origin: it also counts in a list column (`H1`, `D8`).
    Nested,
}

impl Reads {
    /// How a column's value reads.
    fn of(shape: &Shape, v: &JVal) -> Self {
        Self::within(shape, v, false).0
    }

    /// How a value reads and where a `Cut` comes from ([`Origin`]);
    /// `member` when it is a struct's field or a map's value, or an element
    /// of a list that is one.
    fn within(shape: &Shape, v: &JVal, member: bool) -> (Self, Origin) {
        // After a stray quote Spark skips the rest of the object, where a
        // second string that fails ends the record.
        if v.second_failure() {
            return (Self::Whole, Origin::Field);
        }
        // A struct or map member's string field over a container whose text
        // a stray quote breaks: the converter copying that text fails,
        // cutting the record there (probe 5 `Sarr`, probe 6 `Sxobj`), unless
        // an object in that text fails a second time. A field of another
        // type does not copy the text and loses the record. The last value
        // says whether a `Cut` counts against later members.
        let field = |shape: &Shape, v: &'_ JVal| match shape {
            Shape::Leaf(Kind::Str, _) if !matches!(v, JVal::Broken(_)) && v.quoted() => {
                if v.nested_second_failure() {
                    (Self::Whole, Origin::Field, false)
                } else if v.quote_through_arrays() {
                    (Self::Cut, Origin::Field, false)
                } else {
                    (Self::Cut, Origin::Copy, false)
                }
            }
            Shape::Leaf(..) => {
                let (reads, origin) = Self::within(shape, v, true);
                (reads, origin, false)
            }
            _ => match Self::within(shape, v, true) {
                (reads, Origin::Copy) => (reads, Origin::Copy, false),
                (reads, _) => (reads, Origin::Nested, true),
            },
        };
        match (shape, v) {
            (_, JVal::Broken(Broken::Surrogate | Broken::ItemQuote)) => {
                (Self::Whole, Origin::Field)
            }
            (_, JVal::Broken(Broken::Quote)) => (Self::Cut, Origin::Field),
            (Shape::Struct(shapes, index), JVal::Object(members, _)) => {
                Self::in_order(members.iter().map(|(k, v)| {
                    let reads = match index.get(k) {
                        Some(&i) => return (field(&shapes[i].1, v), v),
                        None if v.quoted() => Self::Whole,
                        None if v.broken(false) => Self::Cut,
                        None => Self::Converted,
                    };
                    ((reads, Origin::Field, false), v)
                }))
            }
            (Shape::List(e), JVal::Array(items, _)) => {
                let leaf = matches!(**e, Shape::Leaf(..));
                Self::in_order(items.iter().map(|v| {
                    let (reads, origin) = Self::within(e, v, member);
                    let counts = !leaf
                        && if member {
                            origin >= Origin::Field
                        } else {
                            origin == Origin::Nested
                        };
                    ((reads, origin, counts), v)
                }))
            }
            (Shape::Map(e), JVal::Object(members, _)) => {
                Self::in_order(members.iter().map(|(_, v)| (field(e, v), v)))
            }
            (Shape::Leaf(..), _) if v.quoted() => (Self::Whole, Origin::Field),
            (Shape::Leaf(..), JVal::Object(..)) if v.broken(false) => (Self::Cut, Origin::Field),
            (Shape::Leaf(..), JVal::Array(..)) if v.broken(false) => (Self::Null, Origin::Field),
            // A value its shape does not read as a container: the parse
            // fails at the stray quote.
            _ if v.item_quote() => (Self::Whole, Origin::Field),
            _ => (Self::Converted, Origin::Field),
        }
    }

    /// How a container's members read, in order: the most of them, or
    /// `Whole` when one that counts read `Cut` and a later one holds a
    /// failed string; with the most [`Origin`] of the ones that read `Cut`.
    fn in_order<'v>(
        members: impl Iterator<Item = ((Self, Origin, bool), &'v JVal)>,
    ) -> (Self, Origin) {
        let mut cut = false;
        let mut most = Self::Converted;
        let mut origin = Origin::Copy;
        for ((reads, from, counts), v) in members {
            if cut && v.broken(false) {
                return (Self::Whole, Origin::Field);
            }
            cut |= counts && reads == Self::Cut;
            if reads == Self::Cut {
                origin = origin.max(from);
            }
            most = most.max(reads);
        }
        (most, origin)
    }
}

/// The text of a line, or of a file read whole (`multiLine`).
pub(crate) struct WholeText {
    text: String,
    /// A line its named charset does not decode, which Spark then does not
    /// parse (a file read whole has U+FFFD there).
    malformed: bool,
    /// The places Jackson's decoder differs at (`utf8.rs`).
    marks: Vec<(usize, Mark)>,
    /// The value read last holds a string that cannot be decoded.
    failed: bool,
}

impl WholeText {
    /// `body` decoded from `charset`: without an `encoding`, UTF-8 as
    /// Jackson's byte parser reads it.
    pub(crate) fn of(o: &JsonOptions, charset: Charset, body: &[u8]) -> Self {
        let (text, marks) = if charset == Charset::Utf8 && !o.charset_named {
            match std::str::from_utf8(body) {
                Ok(s) => (s.to_owned(), Vec::new()),
                Err(_) => super::utf8::decode(body),
            }
        } else {
            (charset.decode(body).into_owned(), Vec::new())
        };
        Self {
            text,
            malformed: false,
            marks,
            failed: false,
        }
    }

    /// The bytes [`Self::of`] builds beside `body` when it is malformed
    /// UTF-8 read without an `encoding`: the text and its marks.
    pub(crate) fn malformed_size(o: &JsonOptions, charset: Charset, body: &[u8]) -> Option<usize> {
        let marked =
            charset == Charset::Utf8 && !o.charset_named && std::str::from_utf8(body).is_err();
        marked.then(|| {
            let (text, marks) = super::utf8::sizes(body);
            text.saturating_add(marks.saturating_mul(std::mem::size_of::<(usize, Mark)>()))
        })
    }

    /// A line's `bytes`.
    pub(crate) fn line(o: &JsonOptions, bytes: &[u8]) -> Self {
        let malformed = o.charset_named
            && match o.charset {
                Charset::Utf8 => std::str::from_utf8(bytes).is_err(),
                Charset::Ascii => !bytes.is_ascii(),
                _ => false,
            };
        if malformed {
            return Self {
                text: Charset::Utf8.decode(bytes).into_owned(),
                malformed,
                marks: Vec::new(),
                failed: false,
            };
        }
        Self::of(o, o.charset, bytes)
    }

    /// The text.
    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    /// The first value of a line.
    pub(crate) fn parse_line(&mut self, syntax: Syntax) -> Result<Top, Reason> {
        if self.malformed {
            return Err("malformed input");
        }
        let mut c = Cur {
            marks: &self.marks,
            ..Cur::new(&self.text, 0, syntax)
        };
        let top = parse_top(&mut c, &self.text);
        self.failed = c.failed;
        top
    }

    /// The bytes it holds.
    pub(crate) fn size(&self) -> usize {
        self.text.capacity() + self.marks.capacity() * std::mem::size_of::<(usize, Mark)>()
    }

    /// Its first value, `None` in a file of white space.
    pub(crate) fn record(&mut self, syntax: Syntax) -> Result<Option<Top>, Reason> {
        let mut c = Cur {
            marks: &self.marks,
            ..Cur::new(&self.text, 0, syntax)
        };
        let next = next_value(&mut c, &self.text);
        self.failed = c.failed;
        next
    }
}

/// The scanner's settings live in `super::options` ([`Syntax`]): the
/// tokenizer, decoder and options share the one struct.
/// The bytes of a record, with a cursor.
struct Cur<'t> {
    b: &'t [u8],
    pos: usize,
    /// Where the record starts in `b`: spans are relative to it.
    base: usize,
    syntax: Syntax,
    marks: &'t [(usize, Mark)],
    /// The high surrogate read last and where it ends: a low one there makes
    /// a pair with it.
    high: Option<(usize, u32)>,
    /// The string just parsed cannot be decoded (see [`JVal::Broken`]).
    broken: Option<Broken>,
    /// A string before the cursor cannot be decoded.
    failed: bool,
}

impl<'t> Cur<'t> {
    fn new(text: &'t str, pos: usize, syntax: Syntax) -> Self {
        Self {
            b: text.as_bytes(),
            pos,
            base: pos,
            syntax,
            marks: &[],
            high: None,
            broken: None,
            failed: false,
        }
    }
}

impl Cur<'_> {
    /// A string Jackson fails in, up to the cursor: a double-quoted value is
    /// read when it is asked for, so its record may read on; a name and a
    /// single-quoted string fail the record. So does a second failure:
    /// reading the string already failed at a surrogate.
    fn fail_string(
        &mut self,
        quote: u8,
        in_name: bool,
        read: String,
        reason: Reason,
    ) -> Result<String, Reason> {
        if in_name || quote != b'"' || self.broken.is_some() {
            return Err(reason);
        }
        self.broken = Some(Broken::Failed);
        Ok(read)
    }

    /// Appends the surrogate `unit` read from `start` to the cursor: a pair
    /// with the one before it, else `?`, as Java writes it.
    fn push_surrogate(&mut self, start: usize, unit: u32, out: &mut String) {
        if let Some((end, high)) = self.high.take()
            && end == start
            && unit >= 0xDC00
            && let Some(ch) = char::from_u32(0x1_0000 + ((high - 0xD800) << 10) + (unit - 0xDC00))
        {
            out.pop();
            out.push(ch);
            return;
        }
        if unit < 0xDC00 {
            self.high = Some((self.pos, unit));
        }
        out.push('?');
    }

    /// The mark at the cursor.
    fn mark(&self) -> Option<Mark> {
        let i = self.marks.binary_search_by_key(&self.pos, |m| m.0).ok()?;
        self.marks.get(i).map(|m| m.1)
    }

    fn at(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }

    /// Skips white space and, when allowed, comments.
    fn skip_gap(&mut self) {
        loop {
            match self.at() {
                Some(b' ' | b'\t' | b'\n' | b'\r') => self.pos += 1,
                Some(b'/') if self.syntax.comments => match self.b.get(self.pos + 1).copied() {
                    Some(b'/') => {
                        self.pos += 2;
                        while !matches!(self.at(), None | Some(b'\n' | b'\r')) {
                            self.pos += 1;
                        }
                    }
                    Some(b'*') => {
                        self.pos += 2;
                        loop {
                            match self.at() {
                                None => return,
                                Some(b'*') if self.b.get(self.pos + 1).copied() == Some(b'/') => {
                                    self.pos += 2;
                                    break;
                                }
                                Some(_) => self.pos += 1,
                            }
                        }
                    }
                    _ => return,
                },
                _ => return,
            }
        }
    }
}

/// Whether `c` may start a bare field name.
fn name_start(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_' || c == b'$'
}

/// Whether `c` may continue a bare field name.
fn name_char(c: u8) -> bool {
    name_start(c) || c.is_ascii_digit()
}

/// `####` as a `u32`, for `\u` escapes.
fn hex4(b: &[u8]) -> Option<u32> {
    if b.len() < 4 {
        return None;
    }
    let mut v = 0_u32;
    for c in &b[..4] {
        v = v.checked_mul(16)?.checked_add(u32::from(match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => return None,
        }))?;
    }
    Some(v)
}

/// Appends the `\uXXXX` escape at `c.pos` (c is on the `u`). A lone surrogate reads as `?` in a
/// value, as Spark's strings keep it; in a field name it leaves the record malformed (Spark 4.2 and
/// later) unless an `encoding` is named. `false` for an escape that is not one, read up to and with the
/// character that is no hex digit.
fn push_unicode(
    c: &mut Cur<'_>,
    text: &str,
    out: &mut String,
    in_name: bool,
) -> Result<bool, Reason> {
    let Some(v) = c.b.get(c.pos + 1..c.pos + 5).and_then(hex4) else {
        c.pos += 1;
        while c.at().is_some_and(|b| b.is_ascii_hexdigit()) {
            c.pos += 1;
        }
        // The character that is no digit is read; of one that is not ASCII
        // Jackson reads the first byte only, when it parses bytes.
        if c.at().is_some_and(|b| b >= 0x80) && !c.syntax.named {
            return Err("bad unicode escape");
        }
        c.pos += char_len(c, text)?;
        return Ok(false);
    };
    let start = c.pos - 1;
    c.pos += 5;
    let low = || {
        let escape = c.b.get(c.pos..c.pos + 6)?.strip_prefix(b"\\u")?;
        hex4(escape).filter(|lo| (0xDC00..0xE000).contains(lo))
    };
    let v = match v {
        0xD800..0xDC00 if let Some(lo) = low() => {
            c.pos += 6;
            0x1_0000 + ((v - 0xD800) << 10) + (lo - 0xDC00)
        }
        0xD800..0xE000 if in_name && !c.syntax.named && !c.syntax.surrogates => {
            return Err("lone surrogate");
        }
        0xD800..0xE000 => {
            c.push_surrogate(start, v, out);
            return Ok(true);
        }
        _ => v,
    };
    let Some(ch) = char::from_u32(v) else {
        return Err("bad unicode escape");
    };
    out.push(ch);
    Ok(true)
}

/// The length of the character at the cursor.
fn char_len(c: &Cur<'_>, text: &str) -> Result<usize, Reason> {
    text.get(c.pos..)
        .and_then(|rest| rest.chars().next())
        .map(char::len_utf8)
        .ok_or("truncated string")
}

/// A quoted string starting at `c.pos` (on the quote); ends after the
/// closing quote. A double-quoted value Jackson fails in (a control
/// character, an escape that is none, a malformed byte) is `c.broken` and
/// ends after the character it fails at, where Jackson reads on.
fn parse_quoted(c: &mut Cur<'_>, text: &str, in_name: bool) -> Result<String, Reason> {
    let quote = c.at().ok_or("truncated string")?;
    if quote != b'"' && !(quote == b'\'' && c.syntax.single_quotes) {
        return Err("expected a string");
    }
    c.pos += 1;
    let mut out = String::new();
    loop {
        let b = c.at().ok_or("truncated string")?;
        if b == quote {
            c.pos += 1;
            return Ok(out);
        }
        if b == b'\\' {
            c.pos += 1;
            match c.at().ok_or("truncated string")? {
                b'"' => {
                    out.push('"');
                    c.pos += 1;
                }
                b'\'' => {
                    out.push('\'');
                    c.pos += 1;
                }
                b'\\' => {
                    out.push('\\');
                    c.pos += 1;
                }
                b'/' => {
                    out.push('/');
                    c.pos += 1;
                }
                b'b' => {
                    out.push('\u{8}');
                    c.pos += 1;
                }
                b'f' => {
                    out.push('\u{c}');
                    c.pos += 1;
                }
                b'n' => {
                    out.push('\n');
                    c.pos += 1;
                }
                b'r' => {
                    out.push('\r');
                    c.pos += 1;
                }
                b't' => {
                    out.push('\t');
                    c.pos += 1;
                }
                b'u' => {
                    if !push_unicode(c, text, &mut out, in_name)? {
                        return c.fail_string(quote, in_name, out, "bad unicode escape");
                    }
                }
                other => {
                    if c.syntax.backslash_any {
                        if other < 0x80 {
                            out.push(char::from(other));
                            c.pos += 1;
                        } else {
                            let rest = text.get(c.pos..).ok_or("truncated string")?;
                            let mut chars = rest.chars();
                            let Some(ch) = chars.next() else {
                                return Err("truncated string");
                            };
                            out.push(ch);
                            c.pos += ch.len_utf8();
                        }
                    } else {
                        c.pos += char_len(c, text)?;
                        return c.fail_string(quote, in_name, out, "bad escape");
                    }
                }
            }
            continue;
        }
        if b < 0x20 && !c.syntax.unquoted_controls {
            c.pos += 1;
            return c.fail_string(quote, in_name, out, "unescaped control character");
        }
        if b < 0x80 {
            out.push(char::from(b));
            c.pos += 1;
        } else {
            let rest = text.get(c.pos..).ok_or("truncated string")?;
            let mut chars = rest.chars();
            let Some(ch) = chars.next() else {
                return Err("truncated string");
            };
            let mark = c.mark();
            let start = c.pos;
            c.pos += ch.len_utf8();
            match mark {
                None => out.push(ch),
                Some(Mark::Char(ch)) => out.push(ch),
                Some(Mark::Surrogate(unit)) if c.syntax.surrogates => {
                    c.push_surrogate(start, unit, &mut out);
                }
                Some(Mark::Surrogate(_)) if !in_name && quote == b'"' => {
                    c.broken = Some(Broken::Surrogate);
                }
                Some(_) => return c.fail_string(quote, in_name, out, "malformed UTF-8"),
            }
        }
    }
}

/// A string value starting at `c.pos`.
fn parse_string(c: &mut Cur<'_>, text: &str) -> Result<JVal, Reason> {
    let s = parse_quoted(c, text, false)?;
    Ok(match c.broken.take() {
        Some(how) => {
            c.failed = true;
            JVal::Broken(how)
        }
        None => JVal::Str(s),
    })
}

/// A number starting at `c.pos`: its end and whether it is fractional.
/// Jackson's non-numeric tokens (`allowNonNumericNumbers`, Spark's default)
/// count as fractional.
fn parse_number(c: &mut Cur<'_>) -> Result<(usize, bool), Reason> {
    let start = c.pos;
    let sign = c.at().filter(|b| matches!(b, b'-' | b'+'));
    if sign.is_some() {
        c.pos += 1;
    }
    let words = match sign {
        Some(_) => ["INF", "Infinity"],
        None => ["NaN", "Infinity"],
    };
    for word in words {
        if !c.syntax.non_numeric {
            break;
        }
        if let Some(rest) = c.b.get(c.pos..)
            && rest.len() >= word.len()
            && &rest[..word.len()] == word.as_bytes()
        {
            c.pos += word.len();
            return Ok((c.pos, true));
        }
    }
    if sign == Some(b'+') {
        return Err("bad number");
    }
    match c.at() {
        Some(b'0') => {
            c.pos += 1;
            if c.at().is_some_and(|d| d.is_ascii_digit()) && !c.syntax.leading_zeros {
                return Err("leading zeros");
            }
            while c.at().is_some_and(|d| d.is_ascii_digit()) {
                c.pos += 1;
            }
        }
        Some(d) if d.is_ascii_digit() => {
            while c.at().is_some_and(|d| d.is_ascii_digit()) {
                c.pos += 1;
            }
        }
        _ => return Err("bad number"),
    }
    let mut float = false;
    if c.at() == Some(b'.') {
        float = true;
        c.pos += 1;
        if !c.at().is_some_and(|d| d.is_ascii_digit()) {
            return Err("bad number");
        }
        while c.at().is_some_and(|d| d.is_ascii_digit()) {
            c.pos += 1;
        }
    }
    if matches!(c.at(), Some(b'e' | b'E')) {
        float = true;
        c.pos += 1;
        if matches!(c.at(), Some(b'+' | b'-')) {
            c.pos += 1;
        }
        if !c.at().is_some_and(|d| d.is_ascii_digit()) {
            return Err("bad number");
        }
        while c.at().is_some_and(|d| d.is_ascii_digit()) {
            c.pos += 1;
        }
    }
    if c.pos == start || (c.pos == start + 1 && c.b.get(start).copied() == Some(b'-')) {
        return Err("bad number");
    }
    Ok((c.pos, float))
}

/// A literal (`true`, `false`, `null`) starting at `c.pos`.
fn parse_literal(c: &mut Cur<'_>) -> Result<JVal, Reason> {
    for (word, v) in [
        ("true", JVal::Bool(true)),
        ("false", JVal::Bool(false)),
        ("null", JVal::Null),
    ] {
        if let Some(rest) = c.b.get(c.pos..)
            && rest.len() >= word.len()
            && &rest[..word.len()] == word.as_bytes()
        {
            c.pos += word.len();
            return Ok(v);
        }
    }
    Err("bad literal")
}

/// Whether the scalar at the cursor ends here (white space, a structural
/// character, a comment start, or the end of the text).
fn scalar_end(c: &Cur<'_>) -> bool {
    match c.at() {
        None | Some(b' ' | b'\t' | b'\n' | b'\r' | b',' | b'}' | b']' | b':') => true,
        Some(b'/') if c.syntax.comments => true,
        _ => false,
    }
}

/// A scalar value starting at `c.pos`.
fn parse_scalar(c: &mut Cur<'_>, text: &str) -> Result<JVal, Reason> {
    match c.at() {
        None => Err("truncated value"),
        Some(b'"') => parse_string(c, text),
        Some(b'\'') => {
            if !c.syntax.single_quotes {
                return Err("unexpected character");
            }
            parse_string(c, text)
        }
        Some(b'-' | b'+' | b'0'..=b'9' | b'N' | b'I') => {
            let start = c.pos;
            let (end, float) = parse_number(c)?;
            if !scalar_end(c) {
                return Err("bad number");
            }
            let raw = text.get(start..end).ok_or("truncated value")?;
            Ok(JVal::Num(raw.to_owned(), float))
        }
        Some(b't' | b'f' | b'n') => {
            let v = parse_literal(c)?;
            if !scalar_end(c) {
                return Err("bad literal");
            }
            Ok(v)
        }
        Some(_) => Err("unexpected character"),
    }
}

/// An open container of [`parse_value`]'s explicit stack.
enum Frame {
    /// An object: its start, its members so far and the name of the member
    /// whose value is being parsed.
    Object {
        start: usize,
        fields: Vec<(String, JVal)>,
        name: String,
    },
    /// An array: its start and its elements so far.
    Array { start: usize, items: Vec<JVal> },
}

/// The name and colon of an object member (the cursor is before the name).
fn member_name(c: &mut Cur<'_>, text: &str) -> Result<String, Reason> {
    let name = parse_name(c, text)?;
    c.skip_gap();
    if c.at() != Some(b':') {
        return Err("expected a colon");
    }
    c.pos += 1;
    Ok(name)
}

/// One value starting at `c.pos`, inside `outer` open containers (the
/// top-level object is one). Containers are parsed with an explicit stack,
/// never recursion, and a value nested deeper than
/// [`MAX_NESTING_DEPTH`] is malformed (Jackson's limit).
fn parse_value(c: &mut Cur<'_>, text: &str, outer: usize) -> Result<JVal, Reason> {
    let mut stack: Vec<Frame> = Vec::new();
    loop {
        c.skip_gap();
        // A value starts here: open a container or read a scalar.
        let mut value = match c.at() {
            Some(open @ (b'{' | b'[')) => {
                if outer + stack.len() + 1 > MAX_NESTING_DEPTH {
                    return Err("too deeply nested");
                }
                let start = c.pos - c.base;
                c.pos += 1;
                c.skip_gap();
                let close = if open == b'{' { b'}' } else { b']' };
                if c.at() == Some(close) {
                    c.pos += 1;
                    let span = Span {
                        start,
                        end: c.pos - c.base,
                    };
                    if open == b'{' {
                        JVal::Object(Vec::new(), span)
                    } else {
                        JVal::Array(Vec::new(), span)
                    }
                } else {
                    stack.push(if open == b'{' {
                        Frame::Object {
                            start,
                            fields: Vec::new(),
                            name: member_name(c, text)?,
                        }
                    } else {
                        Frame::Array {
                            start,
                            items: Vec::new(),
                        }
                    });
                    continue;
                }
            }
            _ => parse_scalar(c, text)?,
        };
        // A value is complete: add it to its container, closing every
        // container that ends after it.
        loop {
            let Some(top) = stack.last_mut() else {
                return Ok(value);
            };
            match top {
                Frame::Object { fields, name, .. } => {
                    fields.push((std::mem::take(name), value));
                }
                Frame::Array { items, .. } => items.push(value),
            }
            c.skip_gap();
            // The closing quote of a member that failed at its last
            // character: Jackson fails there and reads on after it.
            if c.at() == Some(b'"') {
                let last = match &mut *top {
                    Frame::Object { fields, .. } => {
                        fields.last_mut().map(|(_, v)| (v, Broken::Quote))
                    }
                    Frame::Array { items, .. } => items.last_mut().map(|v| (v, Broken::ItemQuote)),
                };
                if let Some((JVal::Broken(how @ Broken::Failed), stray)) = last {
                    *how = stray;
                    c.pos += 1;
                    c.skip_gap();
                }
            }
            match (c.at(), &mut *top) {
                (Some(b','), Frame::Object { name, .. }) => {
                    c.pos += 1;
                    *name = member_name(c, text)?;
                    break;
                }
                (Some(b','), Frame::Array { .. }) => {
                    c.pos += 1;
                    break;
                }
                (Some(b'}'), Frame::Object { .. }) | (Some(b']'), Frame::Array { .. }) => {
                    c.pos += 1;
                    let end = c.pos - c.base;
                    value = match stack.pop() {
                        Some(Frame::Object { start, fields, .. }) => {
                            JVal::Object(fields, Span { start, end })
                        }
                        Some(Frame::Array { start, items }) => {
                            JVal::Array(items, Span { start, end })
                        }
                        None => return Err("unexpected bracket"),
                    };
                }
                (None, _) => return Err("truncated value"),
                (Some(_), _) => return Err("expected a comma"),
            }
        }
    }
}

/// A field name starting at `c.pos`.
fn parse_name(c: &mut Cur<'_>, text: &str) -> Result<String, Reason> {
    c.skip_gap();
    match c.at() {
        Some(b'"') => parse_quoted(c, text, true),
        Some(b'\'') => {
            if !c.syntax.single_quotes {
                return Err("expected a field name");
            }
            parse_quoted(c, text, true)
        }
        Some(b) if c.syntax.unquoted_names && name_start(b) => {
            let start = c.pos;
            while c.at().is_some_and(name_char) {
                c.pos += 1;
            }
            text.get(start..c.pos)
                .map(str::to_owned)
                .ok_or("truncated name")
        }
        Some(_) => Err("expected a field name"),
        None => Err("truncated object"),
    }
}

/// The members of the `{` at `c.pos` (the cursor is on `{`); ends after
/// `}`.
fn parse_members(c: &mut Cur<'_>, text: &str) -> Result<JObject, Reason> {
    c.pos += 1;
    let mut fields: Vec<(String, JVal)> = Vec::new();
    c.skip_gap();
    if c.at() == Some(b'}') {
        c.pos += 1;
        return Ok(JObject { fields });
    }
    loop {
        let name = member_name(c, text)?;
        let value = parse_value(c, text, 1)?;
        fields.push((name, value));
        c.skip_gap();
        match c.at() {
            Some(b',') => c.pos += 1,
            Some(b'}') => {
                c.pos += 1;
                return Ok(JObject { fields });
            }
            Some(_) => return Err("expected a comma"),
            None => return Err("truncated object"),
        }
    }
}

/// The top-level value at `c.pos`: an object, an array or anything else.
fn parse_top(c: &mut Cur<'_>, text: &str) -> Result<Top, Reason> {
    c.skip_gap();
    match c.at() {
        None => Err("empty record"),
        Some(b'{') => Ok(Top::Object(parse_members(c, text)?)),
        Some(_) => match parse_value(c, text, 0)? {
            JVal::Array(items, _) => Ok(Top::Array(items)),
            v => Ok(Top::Other(v)),
        },
    }
}

/// Whether a line holds nothing but white space and, when allowed, closed comments: Spark's parser
/// reads no token from it, so it gives no record. A block comment left open is a malformed record.
pub(crate) fn no_record(line: &str, syntax: Syntax) -> bool {
    let mut rest = line;
    loop {
        rest = rest.trim_start_matches([' ', '\t', '\r', '\n']);
        if rest.is_empty() {
            return true;
        }
        if !syntax.comments {
            return false;
        }
        rest = if let Some(body) = rest.strip_prefix("//") {
            body.find(['\n', '\r']).map_or("", |i| &body[i..])
        } else if let Some((_, after)) = rest.strip_prefix("/*").and_then(|b| b.split_once("*/")) {
            after
        } else {
            return false;
        };
    }
}

/// One line of JSON-lines text: its first top-level value. Anything after
/// it is never read, as Spark's parser stops after the record's value (so
/// `{"a":1},` in a pretty-printed array is a record).
#[cfg(test)]
pub(crate) fn parse_line(text: &str, syntax: Syntax) -> Result<Top, Reason> {
    let mut c = Cur::new(text, 0, syntax);
    parse_top(&mut c, text)
}

/// The next top-level value of multi-line text from `pos`: the value and
/// the position after it, or `None` at the end of the text.
#[cfg(test)]
pub(crate) fn parse_next(
    text: &str,
    pos: usize,
    syntax: Syntax,
) -> Result<Option<(Top, usize)>, Reason> {
    let mut c = Cur::new(text, pos, syntax);
    Ok(next_value(&mut c, text)?.map(|top| (top, c.pos)))
}

/// The next top-level value at the cursor.
fn next_value(c: &mut Cur<'_>, text: &str) -> Result<Option<Top>, Reason> {
    c.skip_gap();
    if c.pos >= c.b.len() {
        return Ok(None);
    }
    parse_top(c, text).map(Some)
}

/// The rows a record of a line before the split counts, as the main loop
/// counts them: one per element of a top-level array of objects (none for
/// `[]`), else one (a record, malformed or not). The first value byte is
/// found past comments too, when `allowComments` is on.
fn prefix_rows(line: &mut WholeText, syntax: Syntax) -> i64 {
    let mut c = Cur::new(&line.text, 0, syntax);
    c.skip_gap();
    if c.at() != Some(b'[') {
        return 1;
    }
    match line.parse_line(syntax) {
        Ok(Top::Array(items))
            if items
                .iter()
                .all(|v| matches!(v, JVal::Object(..)) && !v.quoted()) =>
        {
            i64::try_from(items.len()).unwrap_or(i64::MAX)
        }
        _ => 1,
    }
}

/// The cause Spark gives a top-level value that is not an object (or a
/// top-level array element that is not one): `INVALID_JSON_ROOT_FIELD` for
/// `null`, none it classifies otherwise.
fn root_cause(v: &JVal) -> Option<KrishivError> {
    matches!(v, JVal::Null).then(|| InvalidJsonRootField {}.into())
}

/// A malformed record in `FAILFAST` mode: `MALFORMED_RECORD_IN_PARSING`
/// caused by the classified error, like the CSV decoder. A string that is
/// not a float is its own error (Spark's `FailureSafeParser` raises
/// `CANNOT_PARSE_STRING_AS_DATATYPE` for it).
fn fail_fast(raw: &str, cause: Option<KrishivError>) -> FormatError {
    if let Some(c) = &cause
        && c.error_class() == ErrorClass::MalformedRecordInParsingCannotParseStringAsDatatype
    {
        return FormatError::Failed(c.clone());
    }
    let e: KrishivError = MalformedRecordInParsingWithoutSuggestion {
        bad_record: raw.to_owned(),
        fail_fast_mode: "FAILFAST".to_owned(),
    }
    .into();
    FormatError::Failed(match cause {
        Some(c) => e.with_cause(c),
        None => e,
    })
}

/// What one output column is.
enum Out {
    /// The column of malformed records.
    Corrupt,
    /// A value from the record's field `slot`.
    Data { slot: usize, shape: Shape },
    /// `_metadata.row_index`: the record's position among the file's rows.
    RowIndex,
}

enum Source {
    Lines(LineReader),
    Whole {
        reader: WholeReader,
        text: Option<WholeText>,
        planned: Plan,
        /// The file's one record has gone out.
        done: bool,
    },
}

/// What decoding a malformed file will hold beside its bytes.
#[derive(Clone, Copy)]
enum Plan {
    /// Not looked at, or nothing.
    Unknown,
    /// Its size, which the framework is asked to reserve.
    Asked(usize),
    /// Its size, reserved.
    Reserved(usize),
}

/// The next record of a source: its top-level value (or why it has none)
/// with the raw text of the record.
enum Next {
    /// The value, the text it was parsed from and, when that is not the
    /// record's text, the record's text.
    Record(Result<Top, Reason>, String, Option<String>),
    NeedData(Range<u64>),
    /// Memory is to be reserved before the next step.
    Reserve,
    End,
}

pub(crate) struct JsonDecoder {
    source: Source,
    syntax: Syntax,
    o: JsonOptions,
    dt: Datetimes,
    outs: Vec<Out>,
    columns: Vec<Builder>,
    schema: SchemaRef,
    /// Names of the data columns, for field lookup.
    data_names: Vec<String>,
    /// Field name to data-column index.
    index: HashMap<String, usize>,
    /// How a string column reads what is not a string.
    text: NonString,
    /// The record being read holds a string that cannot be decoded.
    undecoded: bool,
    /// Reads the lines before a split that starts after byte 0, to count
    /// the rows `_metadata.row_index` continues from (line mode only).
    prefix: Option<LineReader>,
    /// Rows accepted so far in the file, prefix included.
    row_no: i64,
    /// Rows of a top-level array not yet in a batch, each with its
    /// malformed cause (`Some`) when the array was partial.
    pending: VecDeque<(Vec<NVal>, Option<Option<KrishivError>>)>,
    /// The text of the array the pending rows came from.
    pending_raw: String,
    /// The approximate size of the pending rows.
    pending_held: usize,
    rows: usize,
    held_text: usize,
    done: bool,
    /// A reader error held back while the rows read before it are returned.
    failed: Option<FormatError>,
    metrics: ScanUnitMetrics,
}

impl JsonDecoder {
    pub(crate) fn new(
        m: &Arc<dyn crate::format::FileMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &crate::options::FormatOptions,
    ) -> FormatResult<Self> {
        let m: TextMetadata = crate::text::downcast(m)?;
        let opts = JsonOptions::new(o, false)?;
        let dt = Datetimes::new(o, Purpose::Parse)?;
        let schema = req.output_schema()?;
        let table = &req.table_schema;
        let data: Vec<&str> = table
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|n| *n != opts.corrupt_column)
            .collect();
        let mut outs = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for f in schema.fields() {
            if f.name() == ROW_INDEX_COLUMN {
                outs.push(Out::RowIndex);
            } else if f.name() == &opts.corrupt_column {
                outs.push(Out::Corrupt);
            } else {
                let slot = data
                    .iter()
                    .position(|n| *n == f.name())
                    .ok_or_else(|| internal(format!("no column {}", f.name())))?;
                let shape = Shape::of(f)?;
                columns.push(if shape.is_leaf() {
                    Builder::Flat(Column::new(f.data_type())?)
                } else {
                    Builder::Nested(Vec::new(), f.data_type().clone())
                });
                outs.push(Out::Data { slot, shape });
                continue;
            }
            columns.push(Builder::Flat(Column::new(f.data_type())?));
        }
        let data_names: Vec<String> = data.iter().map(|s| (*s).to_owned()).collect();
        let index = data_names
            .iter()
            .enumerate()
            .map(|(i, n)| (n.clone(), i))
            .collect();
        let split = units.units.first().map_or(ByteRange::new(0, 0), |u| {
            ByteRange::new(u.bytes.start, u.bytes.end)
        });
        let source = if opts.multi_line {
            Source::Whole {
                reader: WholeReader::new(m.size, split).compressed(m.codec),
                text: None,
                planned: Plan::Unknown,
                done: false,
            }
        } else {
            Source::Lines(
                LineReader::new(m.size, split, true, opts.line_sep.clone()).compressed(m.codec),
            )
        };
        let metrics = ScanUnitMetrics {
            units: units.units.len() as u64,
            ..ScanUnitMetrics::default()
        };
        let prefix =
            (req.metadata_cols.row_index && split.start > 0 && !opts.multi_line).then(|| {
                LineReader::new(
                    m.size,
                    ByteRange::new(0, split.start),
                    true,
                    opts.line_sep.clone(),
                )
            });
        let compact = opts.charset_named || !opts.exact_strings;
        Ok(Self {
            syntax: Syntax::from(&opts),
            o: opts,
            dt,
            outs,
            columns,
            schema,
            data_names,
            index,
            source,
            prefix,
            row_no: 0,
            undecoded: false,
            text: if compact {
                NonString::Compact
            } else {
                NonString::Exact
            },
            pending: VecDeque::new(),
            pending_raw: String::new(),
            pending_held: 0,
            rows: 0,
            held_text: 0,
            done: units.units.is_empty(),
            failed: None,
            metrics,
        })
    }

    fn next(&mut self) -> FormatResult<Next> {
        loop {
            if self.prefix.is_some() {
                let prefix = self.prefix.as_mut().ok_or_else(|| {
                    FormatError::Other(internal("a JSON prefix reader is missing"))
                })?;
                match prefix.next_line()? {
                    ReadChunk::NeedData(range) => return Ok(Next::NeedData(range)),
                    ReadChunk::End => {
                        self.prefix = None;
                        continue;
                    }
                    ReadChunk::Line(bytes, offset) => {
                        // Prefix rows are counted exactly as the main loop
                        // counts them: blank and comment lines carry no record.
                        let bytes = if offset == 0 {
                            bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&bytes)
                        } else {
                            &bytes[..]
                        };
                        let mut line = WholeText::line(&self.o, bytes);
                        if no_record(line.text(), self.syntax) {
                            continue;
                        }
                        self.row_no += prefix_rows(&mut line, self.syntax);
                        continue;
                    }
                }
            }
            match &mut self.source {
                Source::Lines(main) => match main.next_line()? {
                    ReadChunk::NeedData(range) => return Ok(Next::NeedData(range)),
                    ReadChunk::End => return Ok(Next::End),
                    ReadChunk::Line(bytes, offset) => {
                        let bytes = if offset == 0 {
                            bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&bytes)
                        } else {
                            &bytes[..]
                        };
                        let mut line = WholeText::line(&self.o, bytes);
                        if no_record(line.text(), self.syntax) {
                            continue;
                        }
                        let parsed = line.parse_line(self.syntax);
                        self.undecoded = line.failed;
                        // The marks stand for other bytes than the text's.
                        let raw = (!line.marks.is_empty())
                            .then(|| Charset::Utf8.decode(bytes).into_owned());
                        return Ok(Next::Record(parsed, line.text, raw));
                    }
                },
                Source::Whole {
                    reader,
                    text,
                    planned,
                    done,
                } => {
                    // The file is one record: its first value, as Spark's
                    // `JacksonParser` reads one root from the whole stream;
                    // whatever follows it is not read. The record's text
                    // (the corrupt column) is the whole file's bytes as
                    // UTF-8, as Spark's: the decoded text when that is the
                    // same, else its own text, made only when it can be shown.
                    if *done {
                        return Ok(Next::End);
                    }
                    let mut raw = None;
                    if text.is_none() {
                        if let Some(r) = reader.need() {
                            return Ok(Next::NeedData(r));
                        }
                        let shown = self.o.mode == Mode::FailFast
                            || self.outs.iter().any(|o| matches!(o, Out::Corrupt));
                        // The text and the marks of a malformed file are
                        // reserved before they are built: a step without
                        // ranges has the framework ask for them.
                        match planned {
                            Plan::Unknown => {
                                let size = reader.whole().and_then(|bytes| {
                                    let (charset, body) = self.o.whole_file(bytes);
                                    let size = WholeText::malformed_size(&self.o, charset, body)?;
                                    let raw = if shown {
                                        Charset::Utf8.decoded_len(bytes)
                                    } else {
                                        0
                                    };
                                    Some(size.saturating_add(raw))
                                });
                                if let Some(size) = size {
                                    *planned = Plan::Asked(size);
                                    return Ok(Next::Reserve);
                                }
                            }
                            Plan::Asked(_) => return Ok(Next::Reserve),
                            Plan::Reserved(_) => {}
                        }
                        match reader.take() {
                            Some(bytes) => {
                                *planned = Plan::Unknown;
                                let (charset, body) = self.o.whole_file(&bytes);
                                let whole = WholeText::of(&self.o, charset, body);
                                if self.text == NonString::Exact && charset != Charset::Utf8 {
                                    self.text = NonString::Malformed;
                                }
                                let same = charset == Charset::Utf8
                                    && body.len() == bytes.len()
                                    && whole.marks.is_empty();
                                if shown && !same {
                                    raw = Some(Charset::Utf8.decode(&bytes).into_owned());
                                }
                                *text = Some(whole);
                            }
                            None => return Ok(Next::End),
                        }
                    }
                    let Some(mut t) = text.take() else {
                        return Ok(Next::End);
                    };
                    *done = true;
                    let record = t.record(self.syntax);
                    self.undecoded = t.failed;
                    return Ok(match record {
                        Ok(None) => Next::End,
                        Ok(Some(top)) => Next::Record(Ok(top), t.text, raw),
                        Err(reason) => Next::Record(Err(reason), t.text, raw),
                    });
                }
            }
        }
    }

    /// One record into the builders: an object is a row, a top-level
    /// array a row per element (Spark reads arrays of objects as rows).
    /// `text` is what `parsed` was parsed from, `raw` the record's text.
    fn add(&mut self, text: &str, raw: &str, parsed: &Result<Top, Reason>) -> FormatResult<()> {
        let Ok(top) = parsed else {
            return self.malformed(raw, None);
        };
        match top {
            Top::Object(o) => {
                let Some((vals, bad)) = self.row(&o.fields, text)? else {
                    return self.malformed(raw, None);
                };
                match bad {
                    Some(cause) => self.malformed_with(raw, cause, vals),
                    None => {
                        self.accept(vals);
                        Ok(())
                    }
                }
            }
            Top::Array(items) => {
                // The rows of an array are lost with the string.
                if self.undecoded && items.iter().any(JVal::quoted) {
                    return self.malformed(raw, None);
                }
                let mut rows = Vec::with_capacity(items.len());
                let mut bad: Option<Option<KrishivError>> = None;
                for item in items {
                    // An element that is not an object makes the whole
                    // record malformed, with no rows; Spark's cause is
                    // `INVALID_JSON_ROOT_FIELD` for `null`, unclassified
                    // otherwise.
                    let JVal::Object(fields, _) = item else {
                        return self.malformed(raw, root_cause(item));
                    };
                    let Some((vals, b)) = self.row(fields, text)? else {
                        return self.malformed(raw, None);
                    };
                    if let Some(cause) = b
                        && bad.is_none()
                    {
                        // Spark passes an array's partial cause on
                        // unconverted: only a string that is not a float
                        // keeps its class.
                        bad = Some(cause.filter(|c| {
                            c.error_class()
                                == ErrorClass::MalformedRecordInParsingCannotParseStringAsDatatype
                        }));
                    }
                    rows.push(vals);
                }
                // Every row of the array is kept (with the record's text when
                // it is partial); the rows go out over later steps, a batch
                // at a time.
                self.pending_raw = raw.to_owned();
                for vals in rows {
                    self.pending_held += vals.iter().map(size_of).sum::<usize>();
                    self.pending.push_back((vals, bad.clone()));
                }
                Ok(())
            }
            Top::Other(v) => {
                let cause = root_cause(v);
                self.malformed(raw, cause)
            }
        }
    }

    /// The pending rows of a top-level array, until the batch is full.
    fn drain_pending(&mut self) -> FormatResult<()> {
        while self.rows < BATCH_ROWS {
            let Some((vals, bad)) = self.pending.pop_front() else {
                break;
            };
            self.pending_held = self
                .pending_held
                .saturating_sub(vals.iter().map(size_of).sum::<usize>());
            match bad {
                Some(cause) => {
                    let raw = std::mem::take(&mut self.pending_raw);
                    let r = self.malformed_with(&raw, cause, vals);
                    self.pending_raw = raw;
                    r?;
                }
                None => self.accept(vals),
            }
        }
        if self.pending.is_empty() {
            self.pending_raw = String::new();
            self.pending_held = 0;
        }
        Ok(())
    }

    /// The output values of one object, and the first cause when a value
    /// did not convert (`Some(None)`: malformed without a cause). `None` when
    /// a string that cannot be decoded leaves the whole record null.
    #[expect(clippy::type_complexity, reason = "one private caller pair")]
    fn row(
        &self,
        fields: &[(String, JVal)],
        raw: &str,
    ) -> FormatResult<Option<(Vec<NVal>, Option<Option<KrishivError>>)>> {
        let conv = JsonConverter {
            dt: &self.dt,
            non_numeric: self.o.syntax.non_numeric,
            text: self.text,
        };
        // Each record field to its data-column slot (later duplicates
        // already won in the parser).
        let mut slots: Vec<Option<&JVal>> = vec![None; self.data_names.len()];
        let mut bad: Option<Option<KrishivError>> = None;
        // Spark keeps a duplicate member's earlier failure: the record is
        // malformed even when a later one converts.
        for (name, v) in fields {
            let slot = self.index.get(name).copied();
            if self.undecoded && v.broken(true) {
                let shape = self.outs.iter().find_map(|o| match o {
                    Out::Data { slot: s, shape } if Some(*s) == slot => Some(shape),
                    _ => None,
                });
                let reads = match shape {
                    Some(shape) => Reads::of(shape, v),
                    // Skipped, where an encoded surrogate is not found.
                    None if v.broken(false) => Reads::Whole,
                    None => Reads::Converted,
                };
                if reads == Reads::Whole {
                    return Ok(None);
                }
                if shape.is_some() {
                    bad = Some(None);
                }
                if reads > Reads::Converted {
                    if let Some(i) = slot {
                        slots[i] = None;
                    }
                    if reads == Reads::Cut {
                        break;
                    }
                    continue;
                }
            }
            if let Some(i) = slot {
                slots[i] = Some(v);
            }
        }
        let mut vals: Vec<NVal> = Vec::with_capacity(self.outs.len());
        for out in &self.outs {
            vals.push(match out {
                // The corrupt text and the row index are set later.
                Out::Corrupt | Out::RowIndex => NVal::Null,
                Out::Data { slot, shape } => {
                    match conv.value(shape, &self.data_names[*slot], slots[*slot], raw) {
                        Ok(v) => v,
                        Err(Fail::Partial(v, cause)) => {
                            if bad.is_none() {
                                bad = Some(cause);
                            }
                            v
                        }
                        Err(Fail::Whole(cause)) => {
                            if bad.is_none() {
                                bad = Some(cause);
                            }
                            NVal::Null
                        }
                        // A conversion that cannot be done at all (an
                        // unknown time zone) fails the scan even in
                        // PERMISSIVE.
                        Err(Fail::Fatal(e)) => return Err(FormatError::Other(e)),
                    }
                }
            });
        }
        Ok(Some((vals, bad)))
    }

    /// Accepted rows: counted and appended (rows before the split are
    /// counted by the prefix reader and never get here).
    fn accept(&mut self, vals: Vec<NVal>) {
        // `_metadata.row_index`: the row's place among the file's rows,
        // given when it is accepted (each row of a top-level array has its
        // own).
        let index = self.row_no;
        self.row_no += 1;
        for ((col, v), out) in self.columns.iter_mut().zip(vals).zip(&self.outs) {
            let v = if matches!(out, Out::RowIndex) {
                NVal::Leaf(Val::I64(index))
            } else {
                v
            };
            match col {
                Builder::Flat(c) => match &v {
                    NVal::Leaf(x) => {
                        if let Val::Text(s) = x {
                            self.held_text += s.len();
                        }
                        c.append(x);
                    }
                    _ => c.append_null(),
                },
                Builder::Nested(buf, _) => {
                    self.held_text += size_of(&v);
                    buf.push(v);
                }
            }
        }
        self.rows += 1;
    }

    /// A malformed record without a conversion error.
    fn malformed(&mut self, raw: &str, cause: Option<KrishivError>) -> FormatResult<()> {
        let vals = vec![NVal::Null; self.outs.len()];
        self.malformed_with(raw, cause, vals)
    }

    /// A malformed record with its (mostly null) values.
    fn malformed_with(
        &mut self,
        raw: &str,
        cause: Option<KrishivError>,
        mut vals: Vec<NVal>,
    ) -> FormatResult<()> {
        match self.o.mode {
            // A dropped record still holds its place in the file's row
            // numbering (the prefix count above counts every record).
            Mode::DropMalformed => {
                self.row_no += 1;
                Ok(())
            }
            Mode::FailFast => Err(fail_fast(raw, cause)),
            Mode::Permissive => {
                for (out, v) in self.outs.iter().zip(&mut vals) {
                    if matches!(out, Out::Corrupt) {
                        *v = NVal::Leaf(Val::Text(raw.to_owned()));
                    }
                }
                self.accept(vals);
                Ok(())
            }
        }
    }

    fn batch(&mut self) -> FormatResult<RecordBatch> {
        let arrays: Vec<ArrayRef> = self
            .columns
            .iter_mut()
            .map(|c| match c {
                Builder::Flat(c) => Ok(c.finish()),
                Builder::Nested(buf, dt) => build(dt, std::mem::take(buf)),
            })
            .collect::<Result<_, KrishivError>>()
            .map_err(FormatError::Other)?;
        let rows = std::mem::take(&mut self.rows);
        self.held_text = 0;
        self.metrics.rows += rows as u64;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| FormatError::Corrupt(e.to_string()))
    }
}

/// The builder of one output column.
enum Builder {
    /// A scalar column.
    Flat(Column),
    /// A struct, array or map column: the batch's values, built at the end
    /// of the batch.
    Nested(Vec<NVal>, arrow_schema::DataType),
}

impl Decoder for JsonDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if let Some(e) = self.failed.take() {
            self.done = true;
            return Err(e);
        }
        if self.done {
            return Ok(Step::Done);
        }
        loop {
            self.drain_pending()?;
            if self.rows >= BATCH_ROWS {
                return Ok(Step::Batch(self.batch()?));
            }
            let next = match self.next() {
                Ok(next) => next,
                // The rows read before a reader error (a compressed stream
                // that breaks) are returned first, as Spark's scan has handed
                // them on before the error reaches it.
                Err(e) if self.rows > 0 => {
                    self.failed = Some(e);
                    return Ok(Step::Batch(self.batch()?));
                }
                Err(e) => return Err(e),
            };
            match next {
                Next::NeedData(r) => return Ok(Step::NeedData(vec![r])),
                Next::Reserve => return Ok(Step::NeedData(Vec::new())),
                Next::Record(parsed, text, raw) => {
                    self.add(&text, raw.as_deref().unwrap_or(&text), &parsed)?;
                    self.drain_pending()?;
                    if self.rows >= BATCH_ROWS {
                        return Ok(Step::Batch(self.batch()?));
                    }
                }
                Next::End => {
                    self.done = true;
                    return if self.rows > 0 {
                        Ok(Step::Batch(self.batch()?))
                    } else {
                        Ok(Step::Done)
                    };
                }
            }
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        if let Source::Whole { planned, .. } = &mut self.source
            && let Plan::Asked(size) = *planned
        {
            *planned = Plan::Reserved(size);
        }
        for (range, bytes) in data {
            self.metrics.bytes_pushed += bytes.len() as u64;
            match (&mut self.prefix, &mut self.source) {
                (Some(p), _) => p.push(&range, &bytes)?,
                (None, Source::Lines(r)) => r.push(&range, &bytes)?,
                (None, Source::Whole { reader, .. }) => reader.push(&range, &bytes)?,
            }
        }
        Ok(())
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        match (&self.prefix, &self.source) {
            (Some(p), _) => p.upcoming(max_bytes),
            (None, Source::Lines(r)) => r.upcoming(max_bytes),
            (None, Source::Whole { reader, .. }) => reader.upcoming(max_bytes),
        }
    }

    fn buffered_bytes(&self) -> usize {
        let source = match &self.source {
            Source::Lines(r) => r.buffered_bytes(),
            Source::Whole {
                reader,
                text,
                planned,
                ..
            } => {
                let planned = match planned {
                    Plan::Unknown => 0,
                    Plan::Asked(size) | Plan::Reserved(size) => *size,
                };
                reader.buffered_bytes() + planned + text.as_ref().map_or(0, WholeText::size)
            }
        };
        source
            + self.prefix.as_ref().map_or(0, LineReader::buffered_bytes)
            + self.held_text
            + self.pending_held
            + self.pending_raw.len()
            + self.rows * 8 * self.columns.len()
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
