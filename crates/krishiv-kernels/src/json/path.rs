// SPDX-License-Identifier: Apache-2.0
//! The navigation queries: `get_json_object` (JSONPath lookup),
//! `json_array_length` (top-level array length) and `json_object_keys`
//! (top-level object keys).
//!
//! All three read with the lexer flags of Spark's shared Jackson factory
//! ([`LexerFlags::path_functions`]): single-quoted strings and unescaped
//! control characters are allowed, nothing else beyond JSON. Malformed text
//! is a SQL `NULL`; only the first JSON value is read.
//!
//! Paths are Spark's `JsonPathParser` grammar ([`parse_path`]) and the lookup
//! is its `GetJsonObjectEvaluator`, a single streaming pass that writes the
//! matches as it reads (Spark 4.2.0 and 4.3.0 agree; the expected values in
//! the tests are from a 4.3.0 run). Its rules are Hive's:
//!
//! * a string matched with no `[*]` before it is written bare, anything else
//!   as compact JSON (a number as Jackson prints the parsed value);
//! * a matched `null` object field is no match; a `null` array element is the
//!   text `null`;
//! * `[*]` writes an array of its matches, but a single match loses the
//!   brackets, and two adjacent `[*]` steps flatten one level of arrays;
//! * a field name matches its first occurrence that yields a match.
//!
//! The structural queries need no path: a top-level array's length, or a
//! top-level object's keys in document order.

use std::sync::Arc;

use arrow_array::builder::{ArrayBuilder, Int32Builder, StringViewBuilder};
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowType, Field};
use krishiv_common::error::KrishivError;

use super::parse::{
    Error as ParseError, Lexer, LexerFlags, RawKey, RawStr, Token, no_thread_error, on_own_stack,
    per_row,
};
use super::write::{push_quoted, push_quoted_escaping_surrogates};

/// Looks `path` up in each row's JSON text.
///
/// # Errors
/// `INTERNAL_ERROR` when a deeply nested row cannot start the thread it is read on.
pub fn get_json_object(json: &StringArray, path: &StringArray) -> Result<ArrayRef, KrishivError> {
    super::parse::per_batch::<ArrayRef>(json, || {
        let flags = LexerFlags::path_functions();
        let mut out = Vec::with_capacity(json.len());
        for i in 0..json.len() {
            let steps = if json.is_null(i) || path.is_null(i) {
                None
            } else {
                parse_path(path.value(i))
            };
            let value = match steps {
                None => None,
                Some(steps) => {
                    let text = json.value(i);
                    match per_row(text, || {
                        lookup(Lexer::new(text, flags), &steps).ok_or(ParseError::Malformed)
                    }) {
                        Ok(v) => Some(v),
                        Err(ParseError::NoThread) => return Err(no_thread_error()),
                        Err(ParseError::Malformed | ParseError::TooDeep) => None,
                    }
                }
            };
            out.push(value);
        }
        Ok(Arc::new(StringArray::from(out)))
    })
}

/// The length of each row's top-level JSON array (`NULL` otherwise).
///
/// # Errors
/// `INTERNAL_ERROR` when a deeply nested row cannot start the thread it is read on.
pub fn json_array_length(json: &StringArray) -> Result<ArrayRef, KrishivError> {
    super::parse::per_batch::<ArrayRef>(json, || {
        let flags = LexerFlags::path_functions();
        let mut out = Int32Builder::new();
        for i in 0..json.len() {
            if json.is_null(i) {
                out.append_null();
                continue;
            }
            let text = json.value(i);
            match per_row(text, || array_length(&mut Lexer::new(text, flags))) {
                Ok(n) => out.append_value(n),
                Err(ParseError::NoThread) => return Err(no_thread_error()),
                Err(ParseError::Malformed | ParseError::TooDeep) => out.append_null(),
            }
        }
        Ok(Arc::new(out.finish()))
    })
}

/// The keys of each row's top-level JSON object (`NULL` otherwise).
pub fn json_object_keys(json: &StringArray) -> Result<ArrayRef, KrishivError> {
    super::parse::per_batch::<ArrayRef>(json, || {
        use krishiv_common::error::InternalError;
        let flags = LexerFlags::path_functions();
        let mut items = StringViewBuilder::new();
        let mut offsets = vec![0_i32];
        let mut valid = Vec::with_capacity(json.len());
        for i in 0..json.len() {
            if json.is_null(i) {
                let last = offsets.last().copied().ok_or_else(|| InternalError {
                    message: "a JSON object-keys column without a base offset".to_owned(),
                })?;
                offsets.push(last);
                valid.push(false);
                continue;
            }
            let text = json.value(i);
            match per_row(text, || object_keys(&mut Lexer::new(text, flags))) {
                Ok(keys) => {
                    for key in keys {
                        items.append_value(&key);
                    }
                    let next = i32::try_from(items.len()).map_err(|_| InternalError {
                        message: "a JSON object-keys column past the 32-bit offset limit"
                            .to_owned(),
                    })?;
                    offsets.push(next);
                    valid.push(true);
                }
                Err(ParseError::NoThread) => return Err(no_thread_error()),
                Err(ParseError::Malformed | ParseError::TooDeep) => {
                    let last = offsets.last().copied().ok_or_else(|| InternalError {
                        message: "a JSON object-keys column without a base offset".to_owned(),
                    })?;
                    offsets.push(last);
                    valid.push(false);
                }
            }
        }
        let field = Arc::new(Field::new("element", ArrowType::Utf8View, false));
        let nulls = if valid.iter().all(|v| *v) {
            None
        } else {
            Some(NullBuffer::from(valid))
        };
        arrow_array::ListArray::try_new(
            field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(items.finish()),
            nulls,
        )
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(|e| {
            krishiv_common::error::InternalError {
                message: e.to_string(),
            }
            .into()
        })
    })
}

/// One path step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Step {
    /// `.name` or `['name']`.
    Field(String),
    /// `[index]`.
    Index(usize),
    /// `[*]`.
    Wildcard,
    /// `.*` or `['*']`: Spark parses it, and it matches nothing.
    AnyKey,
}

/// Parses a JSONPath as Spark's `JsonPathParser` does; `None` for a bad path.
///
/// The grammar is a Scala `RegexParsers` one, which fixes where white space may
/// stand: before a multi-character literal (`.*`, `['`, `']`), before a name
/// or an index, and at the end of the path; not before `$`, `.`, `[`, `*` or
/// `]`. A name is everything up to the next `.` or `[` (or `'` in brackets),
/// with no escapes, so trailing spaces belong to it.
pub(super) fn parse_path(path: &str) -> Option<Vec<Step>> {
    let mut rest = path.strip_prefix('$')?;
    let mut steps = Vec::new();
    while let Some((step, after)) = path_step(rest) {
        steps.push(step);
        rest = after;
    }
    skip_space(rest).is_empty().then_some(steps)
}

/// `text` without the leading characters of Java's `\s`.
fn skip_space(text: &str) -> &str {
    text.trim_start_matches([' ', '\t', '\n', '\u{b}', '\u{c}', '\r'])
}

/// The step at the start of `text` and what follows it: the alternatives in
/// Spark's order (wildcard, `.name`, `['name']`, `[subscript]`).
fn path_step(text: &str) -> Option<(Step, &str)> {
    let spaced = skip_space(text);
    if let Some(rest) = spaced
        .strip_prefix(".*")
        .or_else(|| spaced.strip_prefix("['*']"))
    {
        return Some((Step::AnyKey, rest));
    }
    if let Some(after_dot) = text.strip_prefix('.') {
        let name = skip_space(after_dot);
        let end = name.find(['.', '[']).unwrap_or(name.len());
        let (name, rest) = name.split_at(end);
        return (!name.is_empty()).then(|| (Step::Field(name.to_owned()), rest));
    }
    if let Some(quoted) = spaced.strip_prefix("['") {
        let name = skip_space(quoted);
        let end = name.find('\'')?;
        let (name, rest) = name.split_at(end);
        if !name.is_empty()
            && let Some(rest) = skip_space(rest).strip_prefix("']")
        {
            return Some((Step::Field(name.to_owned()), rest));
        }
    }
    let inner = text.strip_prefix('[')?;
    if let Some(rest) = inner.strip_prefix("*]") {
        return Some((Step::Wildcard, rest));
    }
    let digits = skip_space(inner);
    let end = digits
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(digits.len());
    let (digits, rest) = digits.split_at(end);
    // Spark reads the index as a `long`; a larger one does not parse.
    let index = digits.parse::<i64>().ok()?;
    let rest = rest.strip_prefix(']')?;
    Some((Step::Index(usize::try_from(index).ok()?), rest))
}

/// How matches are written, set by the `[*]` steps passed on the way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Style {
    /// No `[*]` yet: a matched string is written bare.
    Raw,
    /// Below a `[*]`: JSON text.
    Quoted,
    /// Below two adjacent `[*]`: JSON text, a matched array's elements alone.
    Flatten,
}

/// The output of one lookup, separating values as Jackson's generator does: a
/// comma inside an array, a space between two values at the root.
struct Generator {
    text: String,
    /// The values written in each open array; the first entry is the root's.
    counts: Vec<usize>,
    /// The result's generator writes UTF-8, which Jackson escapes a character
    /// outside the Basic Multilingual Plane in (`\\uD83D\\uDE00`) when copying
    /// a string; the buffer behind a `[*]` writes it as it is.
    utf8: bool,
}

impl Generator {
    fn new(utf8: bool) -> Self {
        Self {
            text: String::new(),
            counts: vec![0],
            utf8,
        }
    }

    /// The separator before the next value.
    fn separate(&mut self) {
        let nested = self.counts.len() > 1;
        if let Some(count) = self.counts.last_mut() {
            if *count > 0 {
                self.text.push(if nested { ',' } else { ' ' });
            }
            *count = count.saturating_add(1);
        }
    }

    fn start_array(&mut self) {
        self.separate();
        self.text.push('[');
        self.counts.push(0);
    }

    fn end_array(&mut self) {
        self.counts.pop();
        self.text.push(']');
    }

    /// One value already written as text.
    fn value(&mut self, text: &str) {
        self.separate();
        self.text.push_str(text);
    }
}

/// The text `steps` selects in the first value of the lexer's document;
/// `None` (a SQL `NULL`) for no match or malformed text.
fn lookup(mut lexer: Lexer<'_>, steps: &[Step]) -> Option<String> {
    // Jackson refuses a root number that is not followed by white space.
    let mut ahead = lexer;
    if let Ok(Some(Token::Num(..))) = ahead.next()
        && ahead
            .text()
            .as_bytes()
            .get(ahead.pos)
            .is_some_and(|b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
    {
        return None;
    }
    let mut out = Generator::new(true);
    evaluate(&mut lexer, &mut out, Style::Raw, steps, 0)
        .ok()?
        .then_some(out.text)
}

/// Reads the value at the cursor (`depth` containers deep), writing what
/// `steps` selects in it to `out`; whether anything matched.
fn evaluate(
    lexer: &mut Lexer<'_>,
    out: &mut Generator,
    style: Style,
    steps: &[Step],
    depth: usize,
) -> Result<bool, ParseError> {
    on_own_stack(depth, || evaluate_here(lexer, out, style, steps, depth))
}

/// [`evaluate`] on the current stack.
fn evaluate_here(
    lexer: &mut Lexer<'_>,
    out: &mut Generator,
    style: Style,
    steps: &[Step],
    depth: usize,
) -> Result<bool, ParseError> {
    if depth > super::parse::MAX_JSON_DEPTH {
        return Err(ParseError::TooDeep);
    }
    let Some(first) = lexer.peek()? else {
        return Err(ParseError::Malformed);
    };
    let deeper = depth.saturating_add(1);
    match (first, steps.split_first()) {
        (Token::Str(raw), None) if style == Style::Raw => {
            lexer.next()?;
            let text = lexer.unescape(raw).ok_or(ParseError::Malformed)?;
            // Written as is, with no separator.
            out.text.push_str(&text);
            Ok(true)
        }
        (Token::OpenBracket, None) if style == Style::Flatten => {
            lexer.next()?;
            let mut matched = false;
            elements(lexer, |lexer, _| {
                matched |= evaluate(lexer, out, style, steps, deeper)?;
                Ok(())
            })?;
            Ok(matched)
        }
        (_, None) => {
            out.separate();
            copy(lexer, &mut out.text, out.utf8, depth)?;
            Ok(true)
        }
        (Token::OpenBrace, Some((Step::Field(want), rest))) => {
            lexer.next()?;
            evaluate_object(lexer, out, style, want, rest, deeper)
        }
        (Token::OpenBracket, Some((Step::Wildcard, rest))) => {
            lexer.next()?;
            evaluate_wildcard(lexer, out, style, rest, deeper)
        }
        (Token::OpenBracket, Some((Step::Index(want), rest))) => {
            lexer.next()?;
            // An index before a `[*]` yields several matches.
            let style = match rest.first() {
                Some(Step::Wildcard) => Style::Quoted,
                _ => style,
            };
            let mut matched = false;
            elements(lexer, |lexer, index| {
                if index == *want {
                    matched = evaluate(lexer, out, style, rest, deeper)?;
                    Ok(())
                } else {
                    lexer.skip_value_at(deeper)
                }
            })?;
            Ok(matched)
        }
        _ => {
            lexer.skip_value_at(depth)?;
            Ok(false)
        }
    }
}

/// [`evaluate`] for the field `want` of the object whose `{` was just read.
#[inline(never)]
fn evaluate_object(
    lexer: &mut Lexer<'_>,
    out: &mut Generator,
    style: Style,
    want: &str,
    rest: &[Step],
    depth: usize,
) -> Result<bool, ParseError> {
    let mut matched = false;
    if lexer.eat(Token::CloseBrace)? {
        return Ok(matched);
    }
    loop {
        // A key with a lone surrogate equals no path name.
        let hit = match lexer.raw_key()? {
            RawKey::Quoted(raw) => lexer.unescape(raw).is_some_and(|name| name == want),
            RawKey::Bare(word) => word == want,
        };
        lexer.skip_trivia()?;
        if !lexer.eat(Token::Colon)? {
            return Err(ParseError::Malformed);
        }
        if hit && !matched && lexer.peek()? != Some(Token::Null) {
            matched = evaluate(lexer, out, style, rest, depth)?;
        } else {
            lexer.skip_value_at(depth)?;
        }
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            continue;
        }
        if lexer.eat(Token::CloseBrace)? {
            return Ok(matched);
        }
        return Err(ParseError::Malformed);
    }
}

/// [`evaluate`] for `[*]` over the array whose `[` was just read.
#[inline(never)]
fn evaluate_wildcard(
    lexer: &mut Lexer<'_>,
    out: &mut Generator,
    style: Style,
    rest: &[Step],
    depth: usize,
) -> Result<bool, ParseError> {
    let mut matched = false;
    // `[*][*]`: one array of the matches below this level's elements.
    if let Some((Step::Wildcard, rest)) = rest.split_first() {
        out.start_array();
        elements(lexer, |lexer, _| {
            matched |= evaluate(lexer, out, Style::Flatten, rest, depth)?;
            Ok(())
        })?;
        out.end_array();
        return Ok(matched);
    }
    if style == Style::Quoted {
        out.start_array();
        elements(lexer, |lexer, _| {
            matched |= evaluate(lexer, out, style, rest, depth)?;
            Ok(())
        })?;
        out.end_array();
        return Ok(matched);
    }
    // The first `[*]`: buffer the matches, and drop the brackets around a
    // single one.
    let below = match style {
        Style::Flatten => Style::Flatten,
        Style::Raw | Style::Quoted => Style::Quoted,
    };
    let mut buffer = Generator::new(false);
    let mut matches = 0_usize;
    buffer.start_array();
    elements(lexer, |lexer, _| {
        if evaluate(lexer, &mut buffer, below, rest, depth)? {
            matches = matches.saturating_add(1);
        }
        Ok(())
    })?;
    buffer.end_array();
    let text = buffer.text.as_str();
    match matches {
        0 => Ok(false),
        1 => {
            let inner = text
                .strip_prefix('[')
                .and_then(|t| t.strip_suffix(']'))
                .unwrap_or(text);
            out.value(inner);
            Ok(true)
        }
        _ => {
            out.value(text);
            Ok(true)
        }
    }
}

/// Calls `each` at every element (with its index) of the array whose `[` was
/// just read; `each` reads the element.
fn elements<'a>(
    lexer: &mut Lexer<'a>,
    mut each: impl FnMut(&mut Lexer<'a>, usize) -> Result<(), ParseError>,
) -> Result<(), ParseError> {
    if lexer.eat(Token::CloseBracket)? {
        return Ok(());
    }
    let mut index = 0_usize;
    loop {
        each(lexer, index)?;
        index = index.saturating_add(1);
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            continue;
        }
        if lexer.eat(Token::CloseBracket)? {
            return Ok(());
        }
        return Err(ParseError::Malformed);
    }
}

/// Copies the value at the cursor into `text` as compact JSON, as Jackson's
/// `copyCurrentStructure` writes it.
fn copy(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    utf8: bool,
    depth: usize,
) -> Result<(), ParseError> {
    on_own_stack(depth, || copy_here(lexer, text, utf8, depth))
}

/// [`copy`] on the current stack.
fn copy_here(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    utf8: bool,
    depth: usize,
) -> Result<(), ParseError> {
    if depth > super::parse::MAX_JSON_DEPTH {
        return Err(ParseError::TooDeep);
    }
    match lexer.next()? {
        Some(Token::Null) => text.push_str("null"),
        Some(Token::Bool(true)) => text.push_str("true"),
        Some(Token::Bool(false)) => text.push_str("false"),
        Some(Token::Num(raw, _)) => text.push_str(&render_number(raw)),
        Some(Token::Str(raw)) => copy_string(lexer, raw, text, utf8)?,
        Some(Token::OpenBracket) => return copy_array(lexer, text, utf8, depth.saturating_add(1)),
        Some(Token::OpenBrace) => return copy_object(lexer, text, utf8, depth.saturating_add(1)),
        None | Some(_) => return Err(ParseError::Malformed),
    }
    Ok(())
}

/// [`copy`] for a string value or an object key.
fn copy_string(
    lexer: &Lexer<'_>,
    raw: RawStr<'_>,
    text: &mut String,
    utf8: bool,
) -> Result<(), ParseError> {
    if utf8 {
        let units = raw.utf16().ok_or(ParseError::Malformed)?;
        push_quoted_escaping_surrogates(&units, text);
    } else {
        push_quoted(&lexer.unescape(raw).ok_or(ParseError::Malformed)?, text);
    }
    Ok(())
}

/// [`copy`] for the array whose `[` was just read. Its own function so that
/// the frames of the walk, up to `MAX_JSON_DEPTH` (1000) deep, fit the 2 MiB
/// stack of a test or worker thread, also in sanitizer and debug builds.
#[inline(never)]
fn copy_array(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    utf8: bool,
    depth: usize,
) -> Result<(), ParseError> {
    text.push('[');
    elements(lexer, |lexer, index| {
        if index > 0 {
            text.push(',');
        }
        copy(lexer, text, utf8, depth)
    })?;
    text.push(']');
    Ok(())
}

/// [`copy`] for the object whose `{` was just read (see [`copy_array`]).
#[inline(never)]
fn copy_object(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    utf8: bool,
    depth: usize,
) -> Result<(), ParseError> {
    text.push('{');
    if !lexer.eat(Token::CloseBrace)? {
        loop {
            match lexer.raw_key()? {
                RawKey::Quoted(raw) => copy_string(lexer, raw, text, utf8)?,
                RawKey::Bare(word) => push_quoted(word, text),
            }
            lexer.skip_trivia()?;
            if !lexer.eat(Token::Colon)? {
                return Err(ParseError::Malformed);
            }
            text.push(':');
            copy(lexer, text, utf8, depth)?;
            lexer.skip_trivia()?;
            if lexer.eat(Token::Comma)? {
                text.push(',');
                continue;
            }
            if lexer.eat(Token::CloseBrace)? {
                break;
            }
            return Err(ParseError::Malformed);
        }
    }
    text.push('}');
    Ok(())
}

/// A captured number as Jackson renders the parsed value: a floating-point
/// number as Java's `Double.toString` (an overflow as the quoted infinity),
/// an integer as written, except that `-0` is `0` (a huge integer stays
/// exact, as Jackson's `BigInteger` does).
fn render_number(raw: &str) -> String {
    if raw.bytes().any(|b| b == b'.' || b == b'e' || b == b'E')
        && let Some(v) = crate::text::java_parse_double(raw)
    {
        let text = crate::text::java_double_string(v);
        return if v.is_finite() {
            text
        } else {
            format!("\"{text}\"")
        };
    }
    if raw == "-0" {
        return "0".to_owned();
    }
    raw.to_owned()
}

/// One value, owned (`JSON_TABLE`'s row texts).
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Owned {
    /// JSON `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// A number as written.
    Num(String),
    /// A string value.
    Str(String),
    /// An array.
    Array(Vec<Owned>),
    /// An object.
    Object(Vec<(String, Owned)>),
}

/// The value at the cursor, materialized, nested `depth` deep.
pub(super) fn capture(lexer: &mut Lexer<'_>, depth: usize) -> Result<Owned, ParseError> {
    on_own_stack(depth, || capture_here(lexer, depth))
}

/// [`capture`] on the current stack.
fn capture_here(lexer: &mut Lexer<'_>, depth: usize) -> Result<Owned, ParseError> {
    if depth > super::parse::MAX_JSON_DEPTH {
        return Err(ParseError::TooDeep);
    }
    let deeper = depth.saturating_add(1);
    match lexer.next()? {
        Some(Token::Null) => Ok(Owned::Null),
        Some(Token::Bool(b)) => Ok(Owned::Bool(b)),
        Some(Token::Num(raw, _)) => Ok(Owned::Num(raw.to_owned())),
        Some(Token::Str(raw)) => Ok(Owned::Str(
            lexer.unescape(raw).ok_or(ParseError::Malformed)?,
        )),
        Some(Token::OpenBracket) => capture_array(lexer, deeper),
        Some(Token::OpenBrace) => capture_object(lexer, deeper),
        None | Some(_) => Err(ParseError::Malformed),
    }
}

/// The elements of a JSON array after its `[`, nested `deeper` deep. Its own function so that
/// [`capture`]'s frame stays small: the walk recurses up to `MAX_JSON_DEPTH` (1000) deep and must
/// fit the 2 MiB stack of a test or worker thread, also in sanitizer and debug builds.
#[inline(never)]
fn capture_array(lexer: &mut Lexer<'_>, deeper: usize) -> Result<Owned, ParseError> {
    let mut items = Vec::new();
    if lexer.eat(Token::CloseBracket)? {
        return Ok(Owned::Array(items));
    }
    loop {
        items.push(capture(lexer, deeper)?);
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            continue;
        }
        if lexer.eat(Token::CloseBracket)? {
            break;
        }
        return Err(ParseError::Malformed);
    }
    Ok(Owned::Array(items))
}

/// The fields of a JSON object after its `{`, nested `deeper` deep (see [`capture_array`]).
#[inline(never)]
fn capture_object(lexer: &mut Lexer<'_>, deeper: usize) -> Result<Owned, ParseError> {
    let mut fields = Vec::new();
    if lexer.eat(Token::CloseBrace)? {
        return Ok(Owned::Object(fields));
    }
    loop {
        let name = match lexer.raw_key()? {
            RawKey::Quoted(raw) => lexer.unescape(raw).ok_or(ParseError::Malformed)?,
            RawKey::Bare(word) => word.to_owned(),
        };
        lexer.skip_trivia()?;
        if !lexer.eat(Token::Colon)? {
            return Err(ParseError::Malformed);
        }
        fields.push((name, capture(lexer, deeper)?));
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            continue;
        }
        if lexer.eat(Token::CloseBrace)? {
            break;
        }
        return Err(ParseError::Malformed);
    }
    Ok(Owned::Object(fields))
}

/// The length of the top-level array: `Err` for anything else.
fn array_length(lexer: &mut Lexer<'_>) -> Result<i32, ParseError> {
    if !matches!(lexer.next()?, Some(Token::OpenBracket)) {
        return Err(ParseError::Malformed);
    }
    let mut count = 0_i32;
    if lexer.eat(Token::CloseBracket)? {
        return Ok(count);
    }
    loop {
        lexer.skip_value()?;
        count = count.checked_add(1).ok_or(ParseError::Malformed)?;
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            continue;
        }
        if lexer.eat(Token::CloseBracket)? {
            break;
        }
        return Err(ParseError::Malformed);
    }
    Ok(count)
}

/// The keys of the top-level object: `Err` for anything else.
fn object_keys(lexer: &mut Lexer<'_>) -> Result<Vec<String>, ParseError> {
    if !matches!(lexer.next()?, Some(Token::OpenBrace)) {
        return Err(ParseError::Malformed);
    }
    let mut keys = Vec::new();
    if lexer.eat(Token::CloseBrace)? {
        return Ok(keys);
    }
    loop {
        let key = match lexer.raw_key()? {
            // Java writes a lone surrogate as `?` when Spark encodes the key.
            RawKey::Quoted(raw) => char::decode_utf16(raw.utf16().ok_or(ParseError::Malformed)?)
                .map(|c| c.unwrap_or('?'))
                .collect(),
            RawKey::Bare(word) => word.to_owned(),
        };
        keys.push(key);
        lexer.skip_trivia()?;
        if !lexer.eat(Token::Colon)? {
            return Err(ParseError::Malformed);
        }
        lexer.skip_value()?;
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            continue;
        }
        if lexer.eat(Token::CloseBrace)? {
            break;
        }
        return Err(ParseError::Malformed);
    }
    Ok(keys)
}
