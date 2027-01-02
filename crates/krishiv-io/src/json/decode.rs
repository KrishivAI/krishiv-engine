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
use krishiv_common::error::{ErrorClass, InvalidJsonRootField, KrishivError};
use krishiv_kernels::datetime_pattern::{Purpose, is_parse_by_new_parser};
use krishiv_types::bad_record::BadRecord;

use super::convert::{Cause, JsonConverter, NonString};
use super::count::{no_record, prefix_rows};
use super::moved;
use super::nested::{Fail, NVal, Shape, build, first, size_of};
use super::options::{JsonOptions, Mode, Syntax};
use super::replay;
use super::utf8::Mark;
use crate::bad_record::{Kept, keeps_bad, malformed};
use crate::csv::convert::{Column, Kind, Val};
use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::io::ByteRange;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};
use crate::text::reader::{LineReader, LineRoom, ReadChunk, WholeReader};
use crate::text::{BATCH_ROWS, Charset, Datetimes, TextMetadata};

/// Why a record is not a flat object: always the record's defect, never a
/// bug, so every arm maps to malformed-record handling.
pub(crate) type Reason = &'static str;

/// What a lone surrogate is in the text a datetime pattern reads (the kernels' JSON reader's own).
pub(crate) use krishiv_kernels::json::LONE_SURROGATE;

/// One scalar of a flat JSON object.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum JVal {
    Null,
    Bool(bool),
    /// The raw number text and whether it is fractional (`1.5`, `1e3`,
    /// `NaN`): fractional numbers never read as integers or dates.
    Num(String, bool),
    /// An unescaped string, a lone surrogate read as `?`, and, when it
    /// holds one, where its lone surrogates are ([`Cur::lone_text`]).
    Str(String, Option<Box<Lone>>),
    /// An object: its members as written (duplicates included: a struct
    /// takes the last, a map keeps every one, as Spark does), their names
    /// keyed ([`keyed_name`]), and where its text is in the record (a string
    /// column holds that text exactly as written, as Spark's exact string
    /// parsing does).
    Object(Vec<(String, JVal)>, Span),
    /// An array: its elements and where its text is in the record.
    Array(Vec<JVal>, Span),
    /// A string Jackson cannot decode.
    Broken(Broken),
}

/// The first character of the range that stands for the lone surrogates of
/// a member name: U+F0000 for U+D800 through U+F07FF for U+DFFF (Unicode's
/// supplementary private use area A).
const LONE_NAME_BASE: u32 = 0xF_0000;

/// A member name as it is matched and inferred: each `?` that stands for a
/// lone surrogate (at the byte offsets of `units`) becomes the character of
/// [`LONE_NAME_BASE`] for its unit. Spark's Java name keeps the surrogate, so
/// such a member never matches a field named `?` and infers a field of its
/// own (Spark 3.5.10 runs); an inferred field keeps this name, as an Arrow
/// name cannot hold a surrogate.
fn keyed_name(name: String, units: &[(usize, u32)]) -> String {
    if units.is_empty() {
        return name;
    }
    let mut out = String::with_capacity(name.len() + 3 * units.len());
    let mut from = 0;
    for &(at, unit) in units {
        out.push_str(name.get(from..at).unwrap_or_default());
        out.push(char::from_u32(LONE_NAME_BASE + (unit - 0xD800)).unwrap_or('?'));
        from = at + 1;
    }
    out.push_str(name.get(from..).unwrap_or_default());
    out
}

/// The lone surrogate a character of a [`keyed_name`] stands for, when the
/// read keys its names (`keyed`, [`Syntax::keyed_names`]); otherwise none:
/// a name read so never holds a stand-in, only the real character.
pub(crate) fn lone_unit(c: char, keyed: bool) -> Option<u32> {
    let v = u32::from(c);
    (keyed && (LONE_NAME_BASE..LONE_NAME_BASE + 0x800).contains(&v))
        .then(|| v - LONE_NAME_BASE + 0xD800)
}

/// A name as Spark shows it in UTF-8 (a map key): each lone surrogate of a
/// [`keyed_name`] (when `keyed`) as `?`.
pub(crate) fn shown_name(key: &str, keyed: bool) -> std::borrow::Cow<'_, str> {
    if !key.chars().any(|c| lone_unit(c, keyed).is_some()) {
        return std::borrow::Cow::Borrowed(key);
    }
    key.chars()
        .map(|c| {
            if lone_unit(c, keyed).is_some() {
                '?'
            } else {
                c
            }
        })
        .collect()
}

/// The lone surrogates of a string read as `?`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Lone {
    /// The text a user's datetime pattern reads: each `?` that stands for a
    /// lone surrogate is [`LONE_SURROGATE`], which no pattern matches, as
    /// none matches the surrogate in Spark's Java string (Spark 4.2.0 and
    /// 4.3.0 runs).
    pub(crate) pattern: Box<str>,
    /// Each such `?`: its byte offset in the string and the surrogate's
    /// UTF-16 unit, which Jackson's generator writes as an escape.
    pub(crate) units: Box<[(usize, u32)]>,
}

/// How a string cannot be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Broken {
    /// It fails at a character, and Jackson reads on after it.
    Failed,
    /// As `Failed`, and the string's closing quote follows: the parser fails
    /// there a second time and reads on after the quote.
    Quote,
    /// As `Quote`, for an array's element. Whether a record holding one is
    /// kept or lost, and which columns it keeps, comes from replaying
    /// Spark's converters over it (`replay.rs`).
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
            Self::Object(fields, ..) => fields.iter().any(|(_, v)| v.broken(surrogates)),
            Self::Array(items, _) => items.iter().any(|v| v.broken(surrogates)),
            _ => false,
        }
    }

    /// Whether the value holds a [`Broken::Quote`] string.
    fn stray_quote(&self) -> bool {
        match self {
            Self::Broken(how) => *how == Broken::Quote,
            Self::Object(fields, ..) => fields.iter().any(|(_, v)| v.stray_quote()),
            Self::Array(items, _) => items.iter().any(Self::stray_quote),
            _ => false,
        }
    }

    /// Whether the value holds a [`Broken::ItemQuote`] string.
    fn item_quote(&self) -> bool {
        match self {
            Self::Broken(how) => *how == Broken::ItemQuote,
            Self::Object(fields, ..) => fields.iter().any(|(_, v)| v.item_quote()),
            Self::Array(items, _) => items.iter().any(Self::item_quote),
            _ => false,
        }
    }

    /// Whether the value holds a string whose closing quote the parser
    /// fails at a second time ([`Broken::Quote`] or [`Broken::ItemQuote`]).
    pub(super) fn quoted(&self) -> bool {
        self.stray_quote() || self.item_quote()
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
/// duplicates included (the last one that converts wins when the record is read).
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct JObject {
    /// The members, their names keyed ([`keyed_name`]).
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
    /// What the value read last held before its syntax error.
    cut: Option<JVal>,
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
            cut: None,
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

    /// The bytes [`Self::line`], the record's raw text (built when the line
    /// has marks) and the value tree parsed from it hold beside `bytes`.
    pub(crate) fn line_size(o: &JsonOptions, bytes: &[u8]) -> usize {
        let named_malformed = o.charset_named
            && match o.charset {
                Charset::Utf8 => std::str::from_utf8(bytes).is_err(),
                Charset::Ascii => !bytes.is_ascii(),
                _ => false,
            };
        if named_malformed {
            return Charset::Utf8.decoded_len(bytes);
        }
        let (built, text) = match Self::malformed_size(o, o.charset, bytes) {
            Some(marked) => (marked, Charset::Utf8.decoded_len(bytes)),
            None => (0, o.charset.decoded_len(bytes)),
        };
        built
            .saturating_add(text)
            .saturating_add(super::tree_size::record_size(o, o.charset, bytes, text))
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
                cut: None,
            };
        }
        Self::of(o, o.charset, bytes)
    }

    /// The text.
    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    /// Whether its first value is an array.
    pub(super) fn opens_array(&self, syntax: Syntax) -> bool {
        let mut c = Cur::new(&self.text, 0, syntax);
        c.skip_gap();
        c.at() == Some(b'[')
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
        self.cut = c.cut;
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
        self.cut = c.cut;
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
    /// Where the string being read holds a `?` for a lone surrogate (byte
    /// offsets in it) and the surrogate's unit: a user's datetime pattern
    /// reads the surrogate there.
    lone: Vec<(usize, u32)>,
    /// The string just parsed cannot be decoded (see [`JVal::Broken`]).
    broken: Option<Broken>,
    /// A string before the cursor cannot be decoded.
    failed: bool,
    /// The object or array read up to a syntax error.
    cut: Option<JVal>,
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
            lone: Vec::new(),
            broken: None,
            failed: false,
            cut: None,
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

    /// The lone surrogates of the string `s` just read; `None` when it
    /// holds none.
    fn lone_text(&mut self, s: &str) -> Option<Box<Lone>> {
        if self.lone.is_empty() {
            return None;
        }
        let mut out = String::with_capacity(s.len() + 2 * self.lone.len());
        let mut from = 0;
        for &(at, _) in &self.lone {
            out.push_str(s.get(from..at)?);
            out.push(LONE_SURROGATE);
            from = at + 1;
        }
        out.push_str(s.get(from..)?);
        let units = std::mem::take(&mut self.lone).into_boxed_slice();
        Some(Box::new(Lone {
            pattern: out.into_boxed_str(),
            units,
        }))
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
            self.lone.pop();
            out.push(ch);
            return;
        }
        if unit < 0xDC00 {
            self.high = Some((self.pos, unit));
        }
        self.lone.push((out.len(), unit));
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
    c.lone.clear();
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
        None => {
            let lone = c.lone_text(&s);
            JVal::Str(s, lone)
        }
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
pub(crate) enum Frame {
    /// An object: its start, its members so far and the (keyed) name of the
    /// member whose value is being parsed.
    Object {
        start: usize,
        fields: Vec<(String, JVal)>,
        name: String,
    },
    /// An array: its start and its elements so far.
    Array { start: usize, items: Vec<JVal> },
}

/// The keyed name ([`keyed_name`]) and colon of an object member (the
/// cursor is before the name).
fn member_name(c: &mut Cur<'_>, text: &str) -> Result<String, Reason> {
    // An unquoted name reads no string: no units of a string before it.
    c.lone.clear();
    let name = parse_name(c, text)?;
    let name = keyed_name(name, &c.lone);
    c.lone.clear();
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
    let value = parse_frames(c, text, outer, &mut stack);
    if value.is_err() {
        let end = c.pos - c.base;
        c.cut = stack.into_iter().rev().fold(None, |inner, frame| {
            Some(match frame {
                Frame::Object {
                    start,
                    mut fields,
                    name,
                } => {
                    fields.extend(inner.map(|v| (name, v)));
                    JVal::Object(fields, Span { start, end })
                }
                Frame::Array { start, mut items } => {
                    items.extend(inner);
                    JVal::Array(items, Span { start, end })
                }
            })
        });
    }
    value
}

/// [`parse_value`], its open containers on `stack`.
fn parse_frames(
    c: &mut Cur<'_>,
    text: &str,
    outer: usize,
    stack: &mut Vec<Frame>,
) -> Result<JVal, Reason> {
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
    let start = c.pos - c.base;
    let mut fields = Vec::new();
    if let Err(reason) = parse_fields(c, text, &mut fields) {
        let end = c.pos - c.base;
        c.cut = Some(JVal::Object(fields, Span { start, end }));
        return Err(reason);
    }
    Ok(JObject { fields })
}

/// [`parse_members`] into `fields`, with what a member held before its syntax error.
fn parse_fields(
    c: &mut Cur<'_>,
    text: &str,
    fields: &mut Vec<(String, JVal)>,
) -> Result<(), Reason> {
    c.pos += 1;
    c.skip_gap();
    if c.at() == Some(b'}') {
        c.pos += 1;
        return Ok(());
    }
    loop {
        let name = member_name(c, text)?;
        let mut value = match parse_value(c, text, 1) {
            Ok(value) => value,
            Err(reason) => {
                fields.extend(c.cut.take().map(|v| (name, v)));
                return Err(reason);
            }
        };
        c.skip_gap();
        // The closing quote of a member that failed at its last character:
        // Jackson fails there and reads on after it, so the replay decides
        // whether the record's converter ever reaches the member.
        if c.at() == Some(b'"')
            && let JVal::Broken(how @ Broken::Failed) = &mut value
        {
            *how = Broken::Quote;
            c.pos += 1;
            c.skip_gap();
        }
        fields.push((name, value));
        match c.at() {
            Some(b',') => c.pos += 1,
            Some(b'}') => {
                c.pos += 1;
                return Ok(());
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
    FormatError::Failed(malformed(raw, cause))
}

/// What one output column is.
enum Out {
    /// The column of malformed records.
    Corrupt,
    /// The value of the record's member of the column's name.
    Data { shape: Shape },
    /// `_metadata.row_index`: the record's position among the file's rows.
    RowIndex,
    /// The rescued data column.
    Rescued,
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
    /// Member name to the place of its column in `outs`.
    index: HashMap<String, usize>,
    /// How a string column reads what is not a string.
    text: NonString,
    /// The record being read holds a string that cannot be decoded.
    undecoded: bool,
    /// Set when a field outside the table schema fails the read.
    unknown: Option<super::unknown::UnknownFields>,
    /// Finds the rescued data, with a rescued data column.
    rescue: Option<super::rescue::Rescue>,
    /// What a malformed record held before its syntax error.
    cut: Option<JVal>,
    /// Reads the lines before a split that starts after byte 0, to count
    /// the rows `_metadata.row_index` continues from (line mode only).
    prefix: Option<LineReader>,
    /// Rows accepted so far in the file, prefix included.
    row_no: i64,
    /// Rows of a top-level array not yet in a batch, each with whether the
    /// array was partial (never in `FAILFAST`, which failed at once).
    pending: VecDeque<(Vec<NVal>, bool)>,
    /// The text of the array the pending rows came from.
    pending_raw: String,
    /// The approximate size of the pending rows.
    pending_held: usize,
    rows: usize,
    held_text: usize,
    /// A line of the active line reader (the prefix reader while it
    /// lasts) with its text, reserved before the text is built.
    line_room: LineRoom,
    done: bool,
    /// A reader error held back while the rows read before it are returned.
    failed: Option<FormatError>,
    metrics: ScanUnitMetrics,
    kept: Kept,
}

impl JsonDecoder {
    pub(crate) fn new(
        m: &Arc<dyn crate::format::FileMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &crate::options::FormatOptions,
    ) -> FormatResult<Self> {
        let m: TextMetadata = crate::text::downcast(m)?;
        let mut opts = JsonOptions::new(o, false)?;
        let dt = Datetimes::new(o, Purpose::Parse)?;
        let schema = req.output_schema()?;
        let table = &req.table_schema;
        let mut index = HashMap::with_capacity(schema.fields().len());
        let mut outs = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for f in schema.fields() {
            if f.name() == ROW_INDEX_COLUMN {
                outs.push(Out::RowIndex);
            } else if f.name() == &opts.corrupt_column {
                outs.push(Out::Corrupt);
            } else if (o.rescued_data()).is_some_and(|r| r.column() == f.name()) {
                outs.push(Out::Rescued);
            } else {
                if table.column_with_name(f.name()).is_none() {
                    return Err(internal(format!("no column {}", f.name())).into());
                }
                let shape = Shape::of(f)?;
                columns.push(if shape.is_leaf() {
                    Builder::Flat(Column::new(f.data_type())?)
                } else {
                    Builder::Nested(Vec::new(), f.data_type().clone())
                });
                index.insert(f.name().clone(), outs.len());
                outs.push(Out::Data { shape });
                continue;
            }
            columns.push(Builder::Flat(Column::new(f.data_type())?));
        }
        opts.replays = crate::text::exception_parser(o)
            && (outs.iter()).any(|o| matches!(o, Out::Data { shape, .. } if shape.dated()));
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
        let unknown = (o.unknown_fields_error())
            .then(|| super::unknown::UnknownFields::new(req, &opts))
            .transpose()?;
        let rescue = (o.rescued_data()).map(|r| super::rescue::Rescue::new(req, &opts, r));
        Ok(Self {
            syntax: Syntax::from(&opts),
            o: opts,
            dt,
            outs,
            columns,
            schema,
            index,
            source,
            prefix,
            row_no: 0,
            undecoded: false,
            unknown,
            rescue,
            cut: None,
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
            line_room: LineRoom::default(),
            done: units.units.is_empty(),
            failed: None,
            metrics,
            kept: Kept::new(keeps_bad(o)),
        })
    }

    fn next(&mut self) -> FormatResult<Next> {
        loop {
            if self.prefix.is_some() {
                let prefix = self.prefix.as_mut().ok_or_else(|| {
                    FormatError::Other(internal("a JSON prefix reader is missing"))
                })?;
                let o = &self.o;
                let Some(chunk) = self
                    .line_room
                    .next(prefix, |b| WholeText::line_size(o, b))?
                else {
                    return Ok(Next::Reserve);
                };
                match chunk {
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
                Source::Lines(main) => {
                    let o = &self.o;
                    match self.line_room.next(main, |b| WholeText::line_size(o, b))? {
                        None => return Ok(Next::Reserve),
                        Some(ReadChunk::NeedData(range)) => return Ok(Next::NeedData(range)),
                        Some(ReadChunk::End) => return Ok(Next::End),
                        Some(ReadChunk::Line(bytes, offset)) => {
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
                            self.cut = line.cut.take();
                            // The marks stand for other bytes than the text's.
                            let raw = (!line.marks.is_empty())
                                .then(|| Charset::Utf8.decode(bytes).into_owned());
                            return Ok(Next::Record(parsed, line.text, raw));
                        }
                    }
                }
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
                        // The decoded text (with the marks of a malformed
                        // file), the shown text and the value tree parsed
                        // from the text are reserved before they
                        // are built, beside the bytes: a step without ranges
                        // has the framework ask for them.
                        match planned {
                            Plan::Unknown => {
                                let size = reader.whole().map(|bytes| {
                                    let (charset, body) = self.o.whole_file(bytes);
                                    let malformed =
                                        WholeText::malformed_size(&self.o, charset, body);
                                    // The shown text is built unless it is
                                    // the decoded text (`same` below).
                                    let same = charset == Charset::Utf8
                                        && body.len() == bytes.len()
                                        && malformed.is_none();
                                    let raw = if shown && !same {
                                        Charset::Utf8.decoded_len(bytes)
                                    } else {
                                        0
                                    };
                                    let decoded = charset.decoded_len(body);
                                    malformed
                                        .unwrap_or(decoded)
                                        .saturating_add(raw)
                                        .saturating_add(super::tree_size::record_size(
                                            &self.o, charset, body, decoded,
                                        ))
                                });
                                if let Some(size) = size.filter(|s| *s > 0) {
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
                    self.cut = t.cut.take();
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
            self.raise_before_cut(text)?;
            return self.malformed(raw, None);
        };
        if let Some(unknown) = self.unknown.as_ref().filter(|_| !self.undecoded) {
            unknown.check(top)?;
        }
        match top {
            Top::Object(o) => {
                let Some((vals, bad)) = self.row(&o.fields, text)? else {
                    return self.malformed(raw, None);
                };
                match bad {
                    Some(cause) => {
                        let cause = cause.filter(|_| self.o.mode == Mode::FailFast);
                        let cause = cause.map(|c| c.error(text));
                        self.malformed_with(raw, cause, vals)
                    }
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
                let mut bad: Option<Option<Cause<'_>>> = None;
                for item in items {
                    // An element that is not an object makes the whole
                    // record malformed, with no rows; Spark's cause is
                    // `INVALID_JSON_ROOT_FIELD` for `null`, unclassified
                    // otherwise.
                    let JVal::Object(fields, ..) = item else {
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
                        bad = Some(cause.filter(|c| matches!(c, Cause::NotAFloat(..))));
                    }
                    rows.push(vals);
                }
                if self.o.mode == Mode::FailFast
                    && let Some(cause) = bad
                {
                    return Err(fail_fast(raw, cause.map(|c| c.error(text))));
                }
                // Every row of the array is kept (with the record's text when
                // it is partial); the rows go out over later steps, a batch
                // at a time.
                let partial = bad.is_some();
                self.pending_raw = raw.to_owned();
                for vals in rows {
                    self.pending_held += vals.iter().map(size_of).sum::<usize>();
                    self.pending.push_back((vals, partial));
                }
                Ok(())
            }
            Top::Other(v) => {
                let cause = root_cause(v);
                self.malformed(raw, cause)
            }
        }
    }

    /// The upgrade error of a value before a record's syntax error: Spark converts each value before its parser
    /// reads on, so that error comes first (`tests/scripts/probe_time_parser_exception_9.scala`).
    fn raise_before_cut(&mut self, text: &str) -> FormatResult<()> {
        let cut = self.cut.take();
        if !self.o.replays || self.undecoded {
            return Ok(());
        }
        let rows = match &cut {
            Some(JVal::Array(items, _)) => items,
            Some(v) => std::slice::from_ref(v),
            None => &[],
        };
        for row in rows {
            let JVal::Object(fields, ..) = row else {
                break;
            };
            self.row(fields, text)?;
        }
        Ok(())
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
            if bad {
                let raw = std::mem::take(&mut self.pending_raw);
                let r = self.malformed_with(&raw, None, vals);
                self.pending_raw = raw;
                r?;
            } else {
                self.accept(vals);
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
    fn row<'r>(
        &'r self,
        fields: &'r [(String, JVal)],
        raw: &str,
    ) -> FormatResult<Option<(Vec<NVal>, Option<Option<Cause<'r>>>)>> {
        let conv = JsonConverter {
            dt: &self.dt,
            non_numeric: self.o.syntax.non_numeric,
            text: self.text,
            keyed_names: self.o.syntax.keyed_names(),
            moved: std::cell::Cell::new(false),
            rescuing: self.rescue.is_some(),
        };
        let mut bad: Option<Option<Cause<'r>>> = None;
        // The output column a member name gives, and its shape.
        let column = |name: &str| {
            let at = self.index.get(name).copied()?;
            match self.outs.get(at)? {
                Out::Data { shape } => Some((at, shape)),
                Out::Corrupt | Out::RowIndex | Out::Rescued => None,
            }
        };
        // A record with a string that cannot be decoded is kept or lost as
        // Spark's converters keep or lose it (`replay`).
        let replay = if self.undecoded && fields.iter().any(|(_, v)| v.broken(true)) {
            let converts = |kind: &Kind, target: &str, v: &JVal| {
                conv.convert(kind, None, target, Some(v), raw).is_ok()
            };
            let Some(r) = replay::record(fields, |name| Some(column(name)?.1), &converts) else {
                return Ok(None);
            };
            Some(r)
        } else {
            None
        };
        // The values read in place may not be what Spark's one parser reads,
        // so the walk below decides: the read met the upgrade error (the
        // parser may have moved before it reaches that value: a map earlier in
        // the document caught one from inside its value).
        let mut walk = false;
        // Each member converts in document order, as Spark's parser reaches
        // it. Of a repeated member the last value that converts stays, and one
        // that fails makes the record malformed
        // (`REPEATED` in `tests/scripts/gen_json_nested_goldens.py`). The corrupt
        // text and the row index are set later.
        let mut vals = vec![NVal::Null; self.outs.len()];
        // The members whose values are rescued rather than malformed.
        let mut lost = Vec::new();
        for (n, (name, v)) in fields.iter().enumerate() {
            let Some((at, shape)) = column(name) else {
                continue;
            };
            if let Some(r) = &replay
                && r.members.get(n) != Some(&replay::Member::Read)
            {
                continue;
            }
            match conv.value(shape, Some(name), Some(v), raw) {
                Ok(v) => vals[at] = v,
                Err(Fail::Partial(v, _)) if self.rescue.is_some() => {
                    vals[at] = v;
                    lost.push(n);
                }
                Err(Fail::Whole(_)) if self.rescue.is_some() => {
                    vals[at] = NVal::Null;
                    lost.push(n);
                }
                Err(Fail::Partial(v, cause)) => {
                    vals[at] = v;
                    first(&mut bad, cause);
                }
                Err(Fail::Whole(cause)) => first(&mut bad, cause),
                // The upgrade error read in place does not end the record:
                // the walk (`moved::record`) decides. So a later member's
                // other fatal error returns first, not in Spark's document
                // order; both fail the query.
                Err(Fail::Fatal(e)) if replay.is_none() && is_parse_by_new_parser(&e) => {
                    walk = true;
                }
                // A conversion that cannot be done at all (an unknown time
                // zone) fails the scan even in PERMISSIVE.
                Err(Fail::Fatal(e)) => return Err(FormatError::Other(e)),
            }
        }
        // A map caught the upgrade error inside its value: Spark's parser
        // stayed there, and the converters above read on from there. The
        // walk is in document order and reads a record that did not move as
        // the read in place does, so it also decides whether an upgrade error
        // met in place is reached (it raises it) or skipped. A record that
        // also needed a replay (an undecodable string) keeps the replay's
        // read: the replay already reads the record token by token as
        // Spark's parser does, so the moved re-read is not run over it.
        if replay.is_none() && (conv.moved.get() || walk) {
            let (read, failed) = moved::record(&conv, fields, &column, self.outs.len(), raw)
                .map_err(FormatError::Other)?;
            vals = read.into_iter().map(|v| v.unwrap_or(NVal::Null)).collect();
            // The first pass's cause comes first (Spark's `badRecordException.orElse`).
            if failed {
                bad = Some(bad.flatten());
            }
        }
        // A partial replay makes the record malformed; a column's own cause,
        // when one gave it, comes first (Spark's `badRecordException.orElse`).
        if bad.is_none() && replay.as_ref().is_some_and(|r| r.partial) {
            bad = Some(None);
        }
        if let Some(rescue) = &self.rescue
            && bad.is_none()
            && let Some(at) = self.outs.iter().position(|o| matches!(o, Out::Rescued))
        {
            let converted = |n: usize| {
                let read = |r: &replay::Replay| r.members.get(n) == Some(&replay::Member::Read);
                let name = &fields.get(n)?.0;
                (replay.as_ref().is_none_or(read))
                    .then(|| column(name).is_some() && !lost.contains(&n))
            };
            let text =
                (rescue.record(&conv, fields, converted, raw)).map_err(FormatError::Other)?;
            vals[at] = text.map_or(NVal::Null, |t| NVal::Leaf(Val::Text(t)));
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
                let at = u64::try_from(self.row_no).ok();
                self.row_no += 1;
                self.metrics.bad_records += 1;
                self.kept.text(raw, at, cause)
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
            // The held line is inside its room (the prefix reader's too:
            // it runs only in line mode).
            Source::Lines(r) => r.buffered_bytes() + self.line_room.room(),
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

    fn take_bad_records(&self) -> Vec<BadRecord> {
        self.kept.take()
    }
}
