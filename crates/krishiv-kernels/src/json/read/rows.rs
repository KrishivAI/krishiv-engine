// SPDX-License-Identifier: Apache-2.0
//! `from_json`'s row loop, and the second reading of a record whose map
//! caught `timeParserPolicy=EXCEPTION`'s upgrade error from inside a struct
//! or list value: Spark's parser stays inside that value, and the converters
//! above the map read on from there ([`super::super::cursor`]; Spark 4.3.0
//! run of `tests/scripts/probe_time_parser_exception_5.scala`). [`rewrite`]
//! walks the record's tokens with those rules and writes a JSON text the
//! reader reads to the values Spark's converters read: a member that failed
//! is `null` there, and the record is malformed.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use arrow_array::builder::StringViewBuilder;
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Fields};
use krishiv_common::error::{
    InternalError, KrishivError, MalformedRecordInParsingCannotParseJsonArraysAsStructs,
    MalformedRecordInParsingWithoutSuggestion,
};

use super::super::JsonOptions;
use super::super::cursor::{self, Got, Leaf, Tok};
use super::super::options::ParseMode;
use super::super::parse::{Error as ParseError, Lexer, RawKey, Token, per_row};
use super::{Builder, Ctx, Fault, Scalar, append_malformed, is_upgrade, read_top, read_value};
use crate::cast::TimeZoneRules;
use crate::text::today_in;

/// Reads `json` into `target`, one row per string.
///
/// `PERMISSIVE` (the default) maps malformed input to a struct of `NULL`s
/// for a struct target and to `NULL` otherwise (a struct field catches a
/// failure and is `NULL` instead), and fills the corrupt-record column (see
/// the module docs); `FAILFAST` fails the whole read with
/// `MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION`.
///
/// A record whose map caught `timeParserPolicy=EXCEPTION`'s upgrade error
/// from inside a struct or list value is read a second time, as Spark's
/// converters read it over one parser ([`super::super::cursor`]): its
/// values come from a JSON text `rewrite` writes from what they read.
///
/// # Errors
/// A read or rewrite failure, including a malformed record under
/// `FAILFAST`; `PERMISSIVE` turns malformed records into nulls.
pub fn read_json(
    json: &StringArray,
    target: &ArrowType,
    opts: &JsonOptions,
    zone: &dyn TimeZoneRules,
    query_start_micros: i64,
) -> Result<ArrayRef, KrishivError> {
    let ctx = Ctx {
        opts,
        zone,
        today: today_in(query_start_micros, zone),
        malformed: AtomicBool::new(false),
        moved: AtomicBool::new(false),
        raises: opts.exception_check.is_some() && dated(target),
        probing: AtomicBool::new(false),
    };
    let mut rewrites = HashMap::new();
    // At most one pass per row: a pass that ends without a new rewrite is
    // the last.
    for _ in 0..=json.len() {
        let pass = read_rows(json, target, &ctx, &rewrites, query_start_micros)?;
        let mut added = !pass.walked.is_empty();
        rewrites.extend(pass.walked);
        for i in pass.moved {
            if rewrites.contains_key(&i) {
                continue;
            }
            if let Some(text) = rewrite(json.value(i), target, &ctx)? {
                rewrites.insert(i, text);
                added = true;
            }
        }
        // A later pass reads every row of the batch again, not only the
        // moved ones or the rows that met the upgrade error in place and the
        // walk did not reach: deliberate, as building the column from two
        // passes would cost more code than this rare path (EXCEPTION with the
        // upgrade error inside a map) is worth.
        match pass.out {
            Some(out) if !added => return Ok(out),
            _ => {}
        }
    }
    Err(InternalError {
        message: "from_json: the reads of moved records did not settle".to_owned(),
    }
    .into())
}

/// Whether a date or timestamp is read somewhere in `t`.
fn dated(t: &ArrowType) -> bool {
    match t {
        ArrowType::Date32 | ArrowType::Timestamp(..) => true,
        ArrowType::Struct(fields) => fields.iter().any(|f| dated(f.data_type())),
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::Map(f, _) => dated(f.data_type()),
        _ => false,
    }
}

/// The bad record a `FAILFAST` error names: the row `PERMISSIVE` reads from
/// `text` (Spark's partial result), printed as Spark prints a result row.
fn partial_row(
    text: &str,
    target: &ArrowType,
    ctx: &Ctx<'_>,
    query_start_micros: i64,
) -> Result<String, KrishivError> {
    let partial = JsonOptions {
        mode: ParseMode::Permissive,
        ..ctx.opts.clone()
    };
    let record = StringArray::from(vec![text]);
    let row = read_json(&record, target, &partial, ctx.zone, query_start_micros)?;
    Ok(super::super::row_text::partial_row(&row))
}

/// One reading of a batch.
struct Pass {
    /// The column; `None` when a row met the upgrade error that the walk
    /// does not reach: the pass dropped what it built, and the next one
    /// reads that row from [`Pass::walked`].
    out: Option<ArrayRef>,
    /// The rows whose map caught the upgrade error from inside its value.
    moved: Vec<usize>,
    /// Rewrites of rows that met the upgrade error in place, which the walk
    /// does not reach.
    walked: HashMap<usize, (String, bool)>,
}

/// The rows of `json` read into `target`, a row of `rewrites` from its
/// rewritten text (and malformed when that says so): see [`Pass`].
fn read_rows(
    json: &StringArray,
    target: &ArrowType,
    ctx: &Ctx<'_>,
    rewrites: &HashMap<usize, (String, bool)>,
    query_start_micros: i64,
) -> Result<Pass, KrishivError> {
    let opts = ctx.opts;
    let mut out = Builder::for_type(target)?;
    let mut moved = Vec::new();
    let mut walked = HashMap::new();
    let fail_fast = matches!(opts.mode, ParseMode::FailFast);
    // The corrupt-record column: the last top-level field of that name (a
    // string, which the caller checks).
    let corrupt = match target {
        ArrowType::Struct(fields) => fields
            .iter()
            .rposition(|f| f.name() == opts.corrupt_column_name())
            .filter(|&i| {
                fields
                    .get(i)
                    .is_some_and(|f| f.data_type() == &ArrowType::Utf8View)
            }),
        _ => None,
    };
    let mut records = corrupt.map(|_| StringViewBuilder::with_capacity(json.len()));
    for i in 0..json.len() {
        ctx.malformed.store(false, Relaxed);
        ctx.moved.store(false, Relaxed);
        if json.is_null(i) {
            out.append_null().map_err(|e| match e {
                Fault::Internal(e) => e,
                // Appending `NULL` never reads a value, so a row can neither
                // poison nor seal here.
                Fault::Poison | Fault::Sealed => InternalError {
                    message: "appending a NULL JSON row poisoned it".to_owned(),
                }
                .into(),
            })?;
            if let Some(records) = records.as_mut() {
                records.append_null();
            }
            continue;
        }
        let text = json.value(i);
        let rewritten = rewrites.get(&i);
        let read = rewritten.map_or(text, |(t, _)| t.as_str());
        let got = per_row(read, || {
            read_top(&mut Lexer::new(read, opts.lexer()), &mut out, ctx)
        });
        // A record that fails is malformed, unless the converters, read in
        // document order over Spark's one parser, reach an error that fails
        // the query first: a value before a syntax error (in any mode), or,
        // in `FAILFAST`, one after the value read in place in schema order.
        if (fail_fast || ctx.raises)
            && rewritten.is_none()
            && matches!(got, Err(Fault::Poison | Fault::Sealed))
        {
            rewrite(text, target, ctx)?;
        }
        // The upgrade error read in place: Spark's parser may have moved
        // before it (a map earlier in the document caught one from inside
        // its value), so the walk decides. It raises the error when the
        // converters reach it; otherwise the row reads from its rewrite.
        if rewritten.is_none()
            && let Err(Fault::Internal(e)) = &got
            && is_upgrade(e)
            && let Some((text_read, failed)) = rewrite(text, target, ctx)?
        {
            if fail_fast && failed {
                return Err(MalformedRecordInParsingWithoutSuggestion {
                    bad_record: partial_row(text, target, ctx, query_start_micros)?,
                    fail_fast_mode: "FAILFAST".to_owned(),
                }
                .into());
            }
            walked.insert(i, (text_read, failed));
            // The row stopped part way, so what was built is dropped: the
            // pass reads on to find the other such rows, and the next pass
            // builds the column.
            out = Builder::for_type(target)?;
            records = corrupt.map(|_| StringViewBuilder::with_capacity(json.len()));
            continue;
        }
        match got {
            Err(Fault::Poison | Fault::Sealed)
                if fail_fast
                    && matches!(out, Builder::Struct { .. })
                    && super::root_is_array(text, opts) =>
            {
                return Err(MalformedRecordInParsingCannotParseJsonArraysAsStructs {
                    bad_record: text.to_owned(),
                    fail_fast_mode: "FAILFAST".to_owned(),
                }
                .into());
            }
            Err(Fault::Poison | Fault::Sealed) if fail_fast => {
                return Err(MalformedRecordInParsingWithoutSuggestion {
                    bad_record: partial_row(text, target, ctx, query_start_micros)?,
                    fail_fast_mode: "FAILFAST".to_owned(),
                }
                .into());
            }
            // A row that read: complete.
            Ok(()) => {}
            // A row that sealed itself as `NULL`: complete.
            Err(Fault::Sealed) => ctx.malformed.store(true, Relaxed),
            Err(Fault::Poison) => {
                ctx.malformed.store(true, Relaxed);
                append_malformed(&mut out).map_err(|e| match e {
                    Fault::Internal(e) => e,
                    // A poisoned row appends nothing, so the fallback
                    // cannot seal either.
                    Fault::Poison | Fault::Sealed => InternalError {
                        message: "a poisoned JSON row poisoned its fallback".to_owned(),
                    }
                    .into(),
                })?;
            }
            Err(Fault::Internal(e)) => return Err(e),
        }
        if rewritten.is_some_and(|&(_, failed)| failed) {
            ctx.malformed.store(true, Relaxed);
        }
        if ctx.moved.load(Relaxed) {
            moved.push(i);
        }
        if let Some(records) = records.as_mut() {
            records.append_option(ctx.malformed.load(Relaxed).then_some(text));
        }
    }
    if !walked.is_empty() {
        return Ok(Pass {
            out: None,
            moved,
            walked,
        });
    }
    // The corrupt-record column replaces the `NULL`s its builder collected.
    if let (Some(index), Some(records), Builder::Struct { children, .. }) =
        (corrupt, records, &mut out)
        && let Some(child) = children.get_mut(index)
    {
        *child = Builder::Scalar(Scalar::Str(records));
    }
    Ok(Pass {
        out: Some(out.finish(target)?),
        moved,
        walked,
    })
}

/// One token of a record, owning its name.
enum Raw {
    Start(bool),
    End(bool),
    Name(String),
    Value,
    Null,
}

/// A record's tokens and each one's text span (an object's or array's start
/// spans its whole text).
#[derive(Default)]
struct Tokens {
    raw: Vec<Raw>,
    spans: Vec<(usize, usize)>,
}

impl Tokens {
    fn push(&mut self, t: Raw, span: (usize, usize)) -> usize {
        self.raw.push(t);
        self.spans.push(span);
        self.raw.len().saturating_sub(1)
    }

    /// Lexes one value, the cursor before it.
    fn value(&mut self, lx: &mut Lexer<'_>, depth: usize) -> Result<(), ParseError> {
        if depth > super::super::parse::MAX_JSON_DEPTH {
            return Err(ParseError::TooDeep);
        }
        lx.skip_trivia()?;
        let start = lx.pos;
        match lx.peek()? {
            Some(Token::OpenBrace) => {
                lx.next()?;
                let at = self.push(Raw::Start(true), (start, start));
                if !lx.eat_byte(b'}')? {
                    loop {
                        lx.skip_trivia()?;
                        let key = lx.pos;
                        let name = match lx.raw_key()? {
                            RawKey::Quoted(raw) => lx.unescape(raw).ok_or(ParseError::Malformed)?,
                            RawKey::Bare(word) => word.to_owned(),
                        };
                        self.push(Raw::Name(name), (key, lx.pos));
                        lx.skip_trivia()?;
                        if !lx.eat(Token::Colon)? {
                            return Err(ParseError::Malformed);
                        }
                        self.value(lx, depth.saturating_add(1))?;
                        lx.skip_trivia()?;
                        if lx.eat(Token::Comma)? {
                            continue;
                        }
                        if lx.eat(Token::CloseBrace)? {
                            break;
                        }
                        return Err(ParseError::Malformed);
                    }
                }
                self.close(at, true, lx.pos);
            }
            Some(Token::OpenBracket) => {
                lx.next()?;
                let at = self.push(Raw::Start(false), (start, start));
                if !lx.eat_byte(b']')? {
                    loop {
                        self.value(lx, depth.saturating_add(1))?;
                        lx.skip_trivia()?;
                        if lx.eat(Token::Comma)? {
                            continue;
                        }
                        if lx.eat(Token::CloseBracket)? {
                            break;
                        }
                        return Err(ParseError::Malformed);
                    }
                }
                self.close(at, false, lx.pos);
            }
            Some(Token::Null) => {
                lx.next()?;
                self.push(Raw::Null, (start, lx.pos));
            }
            Some(_) => {
                lx.next()?;
                self.push(Raw::Value, (start, lx.pos));
            }
            None => return Err(ParseError::Malformed),
        }
        Ok(())
    }

    /// Ends the object or array that starts at `at`, at `end`.
    fn close(&mut self, at: usize, object: bool, end: usize) {
        if let Some(span) = self.spans.get_mut(at) {
            span.1 = end;
        }
        self.push(Raw::End(object), (end, end));
    }
}

/// The cursor's shape of a field.
fn shape_of(f: &Field) -> cursor::Shape<&Field> {
    match f.data_type() {
        // A calendar interval is one string.
        t if krishiv_types::arrow::is_calendar_struct(t) => leaf_of(f),
        ArrowType::Struct(fields) => cursor::Shape::of_struct(
            fields
                .iter()
                .map(|c| (c.name().clone(), shape_of(c)))
                .collect(),
        ),
        ArrowType::List(e) | ArrowType::LargeList(e) => cursor::Shape::List(Box::new(shape_of(e))),
        ArrowType::Map(entries, _) => match entries.data_type() {
            ArrowType::Struct(kv) if kv.len() == 2 => match kv.get(1) {
                Some(v) => cursor::Shape::Map(Box::new(shape_of(v))),
                None => leaf_of(f),
            },
            _ => leaf_of(f),
        },
        _ => leaf_of(f),
    }
}

fn leaf_of(f: &Field) -> cursor::Shape<&Field> {
    cursor::Shape::Leaf {
        leaf: f,
        string: matches!(
            f.data_type(),
            ArrowType::Utf8View | ArrowType::Utf8 | ArrowType::LargeUtf8
        ),
    }
}

/// A struct target's record `text` as a JSON text that reads to the values
/// Spark's converters read over one parser, and whether a member failed
/// (the record is malformed). `None` when `target` is not a struct or the
/// text does not lex (the row reads as before).
///
/// # Errors
/// The error of a value that fails the query (the upgrade error outside a
/// map), when the converters reach it: for any target, and in a text that
/// does not lex when the value comes before the syntax error (Spark 3.5.7,
/// 4.2.1 and 4.3.0 runs of `tests/scripts/probe_time_parser_exception_9.scala`).
fn rewrite(
    text: &str,
    target: &ArrowType,
    ctx: &Ctx<'_>,
) -> Result<Option<(String, bool)>, KrishivError> {
    let object = text
        .trim_start_matches([' ', '\t', '\r', '\n'])
        .starts_with('{');
    // Another target reads as the one member of a root object.
    let wrapped: Fields = match target {
        ArrowType::Struct(_) => Fields::empty(),
        // An object is the one element of a top-level array of structs.
        ArrowType::List(e) if object && matches!(e.data_type(), ArrowType::Struct(_)) => {
            vec![e.as_ref().clone().with_name("")].into()
        }
        t => vec![Field::new("", t.clone(), true)].into(),
    };
    let (fields, wraps) = match target {
        ArrowType::Struct(fields) => (fields, false),
        _ => (&wrapped, true),
    };
    let got = per_row(text, || -> Result<_, Fault> {
        let mut tokens = Tokens::default();
        if wraps {
            tokens.push(Raw::Start(true), (0, 0));
            tokens.push(Raw::Name(String::new()), (0, 0));
        }
        // The tokens before a syntax error: Spark converts their values
        // before its parser meets the error.
        let lexed = tokens
            .value(&mut Lexer::new(text, ctx.opts.lexer()), 0)
            .is_ok();
        if !matches!(tokens.raw.first(), Some(Raw::Start(true))) {
            return Ok(None);
        }
        let corrupt = ctx.opts.corrupt_column_name();
        let shapes: Vec<(usize, &Field, cursor::Shape<&Field>)> = fields
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() != corrupt)
            .map(|(i, f)| (i, &**f, shape_of(f)))
            .collect();
        let column = |name: &str| {
            shapes
                .iter()
                .find(|(_, f, _)| f.name() == name)
                .map(|(i, _, s)| (*i, s))
        };
        let toks: Vec<Tok<'_>> = tokens
            .raw
            .iter()
            .map(|r| match r {
                Raw::Start(o) => Tok::Start(*o),
                Raw::End(o) => Tok::End(*o),
                Raw::Name(n) => Tok::Name(n),
                Raw::Value => Tok::Value,
                Raw::Null => Tok::Null,
            })
            .collect();
        let raised = RefCell::new(Vec::new());
        let mut leaf = |f: &&Field, node: usize| {
            // A string at a closing bracket: `from_json` has no file bytes,
            // so Jackson's generator fails to copy the token (Spark 4.3.0).
            if matches!(tokens.raw.get(node), Some(Raw::End(_))) {
                return Leaf::Fails;
            }
            let Some(body) = span_text(text, &tokens, node) else {
                return Leaf::Fails;
            };
            let Ok(mut scratch) = Builder::for_field(f) else {
                return Leaf::Fails;
            };
            match read_value(&mut Lexer::new(body, ctx.opts.lexer()), &mut scratch, ctx) {
                Ok(()) => Leaf::Converts,
                Err(Fault::Poison | Fault::Sealed) => Leaf::Fails,
                Err(Fault::Internal(e)) => {
                    raised.borrow_mut().push((node, e));
                    Leaf::Raises
                }
            }
        };
        let root = cursor::walk(&toks, &column, &mut leaf);
        // The error of the scalar that left the root, not an earlier one a map
        // caught (see `moved::record`).
        if let Some(at) = root.raised
            && let Some((_, e)) = raised.into_inner().into_iter().rfind(|(n, _)| *n == at)
        {
            return Err(Fault::Internal(e));
        }
        if wraps || !lexed {
            return Ok(None);
        }
        // The value each column ends with: a failed member keeps the earlier one.
        let mut last: Vec<Option<&Got>> = vec![None; fields.len()];
        for (_, col, got) in &root.members {
            if let (Some(got), Some(l)) = (got, last.get_mut(*col)) {
                *l = Some(got);
            }
        }
        let mut out = String::from("{");
        for (f, got) in fields.iter().zip(&last) {
            if let Some(got) = got {
                member(&mut out, f.name());
                write_got(&mut out, got, f, text, &tokens);
            }
        }
        out.push('}');
        Ok(Some((out, root.failed())))
    });
    match got {
        Ok(r) => Ok(r),
        Err(Fault::Internal(e)) => Err(e),
        Err(Fault::Poison | Fault::Sealed) => Ok(None),
    }
}

/// The text of the token at `node`.
fn span_text<'t>(text: &'t str, tokens: &Tokens, node: usize) -> Option<&'t str> {
    let &(a, b) = tokens.spans.get(node)?;
    text.get(a..b)
}

/// Starts a member named `name` (after a comma unless it is the first).
fn member(out: &mut String, name: &str) {
    if !out.ends_with('{') {
        out.push(',');
    }
    out.push('"');
    for c in name.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if u32::from(c) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push_str("\":");
}

/// Writes what a converter read as `f`.
fn write_got(out: &mut String, got: &Got, f: &Field, text: &str, tokens: &Tokens) {
    match (got, f.data_type()) {
        (Got::Leaf(node), _) => out.push_str(span_text(text, tokens, *node).unwrap_or("null")),
        (Got::Struct(members), ArrowType::Struct(fields)) => {
            let mut last: Vec<Option<&Got>> = vec![None; fields.len()];
            for (i, got) in members {
                if let (Some(got), Some(l)) = (got, last.get_mut(*i)) {
                    *l = Some(got);
                }
            }
            out.push('{');
            for (f, got) in fields.iter().zip(&last) {
                if let Some(got) = got {
                    member(out, f.name());
                    write_got(out, got, f, text, tokens);
                }
            }
            out.push('}');
        }
        (Got::List(items), ArrowType::List(e) | ArrowType::LargeList(e)) => {
            out.push('[');
            for (n, got) in items.iter().enumerate() {
                if n > 0 {
                    out.push(',');
                }
                write_got(out, got, e, text, tokens);
            }
            out.push(']');
        }
        (Got::Map(entries), ArrowType::Map(kv, _)) => {
            let value = match kv.data_type() {
                ArrowType::Struct(kv) => kv.get(1),
                _ => None,
            };
            out.push('{');
            for (n, (key, got)) in entries.iter().enumerate() {
                if n > 0 {
                    out.push(',');
                }
                out.push_str(span_text(text, tokens, *key).unwrap_or("\"\""));
                out.push(':');
                match value {
                    Some(v) => write_got(out, got, v, text, tokens),
                    None => out.push_str("null"),
                }
            }
            out.push('}');
        }
        _ => out.push_str("null"),
    }
}
