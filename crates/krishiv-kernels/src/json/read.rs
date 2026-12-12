// SPDX-License-Identifier: Apache-2.0
//! The streaming `from_json` reader: one JSON text per row straight into
//! Arrow builders, following the target Arrow type.
//!
//! A conversion failure poisons only the value that holds it: a struct
//! field catches it and is `NULL`, while an array element or map value
//! nulls the whole array or map (as Spark's `JacksonParser` does; the
//! goldens pin `[{"a": 1}, 2]` to `NULL` but `{"d": "02-29"}` to a null
//! field). A nested value of the wrong shape for a struct, array or map
//! (anything but an object, array and object) is such a failure; JSON
//! `null` is `NULL`. Empty input is `NULL`; anything after the first JSON
//! value is ignored.
//!
//! At the top level, a struct target reads a malformed document (a value
//! that is not an object, JSON `null` included) as a struct of `NULL`s, and
//! an array of structs reads an object as its one element.
//!
//! A record with any failure is malformed: `FAILFAST` raises, and
//! `PERMISSIVE` writes the record's text into the top-level struct's
//! corrupt-record column (`columnNameOfCorruptRecord`, by default
//! `_corrupt_record`), which is never read from the document and is `NULL`
//! for a good record.
//!
//! Scalar conversions are strict except the documented ones: strings parse
//! to dates, timestamps and timestamp-ntz values (in the session zone, as
//! the CSV and JSON readers do; without a `dateFormat` a date also reads a
//! day count), to binary through base64 and to decimals as Spark's
//! `en-US` decimal parser (commas dropped); an integer reads into a
//! timestamp as seconds since the epoch and into a `tinyint` from -128 to
//! 255 (Jackson's byte range, wrapping); a `STRING` field accepts any JSON
//! token and yields its JSON text (numbers, booleans and strings as
//! written, nested arrays and objects as compact JSON), as Spark's
//! `JacksonParser` does for `StringType`. Otherwise a string is never read
//! as a number or boolean, and a float or boolean never as an integral. Of
//! duplicate object keys the last one that reads wins for structs; map
//! entries keep document order (duplicates kept).

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::builder::ArrayBuilder;
use arrow_array::builder::{
    BinaryViewBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    DurationMicrosecondBuilder, Float32Builder, Float64Builder, Int8Builder, Int16Builder,
    Int32Builder, Int64Builder, IntervalYearMonthBuilder, StringViewBuilder,
    Time64NanosecondBuilder, TimestampMicrosecondBuilder, TimestampNanosecondBuilder,
};
use arrow_array::{Array, ArrayRef, NullArray, StringArray};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowType, Field, FieldRef, Fields, IntervalUnit, TimeUnit};
use krishiv_common::error::{
    InternalError, KrishivError, MalformedRecordInParsingCannotParseJsonArraysAsStructs,
    MalformedRecordInParsingCannotParseStringAsDatatype, MalformedRecordInParsingWithoutSuggestion,
};
use krishiv_types::interval_parse::{cast_to_day_time, cast_to_year_month, parse_string};
use krishiv_types::{DataType as SparkType, DayTimeField, YearMonthField};

use super::JsonOptions;
use super::base64;
use super::options::ParseMode;
use super::parse::{Error as ParseError, Lexer, RawKey, RawStr, Token, non_numeric_value};
use crate::cast::TimeZoneRules;
use crate::text::{
    java_double_string, java_parse_double, spark_string_to_date, spark_string_to_timestamp,
    spark_string_to_timestamp_ntz, timestamp_nanos_of, timestamp_string_sub_micros, today_in,
};

/// Reads `json` into `target`, one row per string.
///
/// `PERMISSIVE` (the default) maps malformed input to a struct of `NULL`s
/// for a struct target and to `NULL` otherwise (a struct field catches a
/// failure and is `NULL` instead), and fills the corrupt-record column (see
/// the module docs); `FAILFAST` fails the whole read with
/// `MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION`.
pub fn read_json(
    json: &StringArray,
    target: &ArrowType,
    opts: &JsonOptions,
    zone: &dyn TimeZoneRules,
    query_start_micros: i64,
) -> Result<ArrayRef, KrishivError> {
    let mut out = Builder::for_type(target)?;
    let today = today_in(query_start_micros, zone);
    let ctx = Ctx {
        opts,
        zone,
        today,
        malformed: AtomicBool::new(false),
        probing: AtomicBool::new(false),
        not_a_float: Mutex::new(None),
    };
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
        if fail_fast {
            *ctx.not_a_float
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = None;
        }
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
        match super::parse::per_row(text, || {
            read_top(&mut Lexer::new(text, opts.lexer()), &mut out, &ctx)
        }) {
            Err(Fault::Poison | Fault::Sealed)
                if fail_fast
                    && matches!(out, Builder::Struct { .. })
                    && root_is_array(text, opts) =>
            {
                return Err(MalformedRecordInParsingCannotParseJsonArraysAsStructs {
                    bad_record: text.to_owned(),
                    fail_fast_mode: "FAILFAST".to_owned(),
                }
                .into());
            }
            // A string that is not a float for a float or double field is its own error
            // (Spark's `StringAsDataTypeException`, raised as is).
            Err(Fault::Poison | Fault::Sealed) if fail_fast && let Some(f) = ctx.take_note() => {
                return Err(MalformedRecordInParsingCannotParseStringAsDatatype {
                    bad_record: text.to_owned(),
                    fail_fast_mode: "FAILFAST".to_owned(),
                    field_value: format!(
                        "'{}'",
                        f.value.replace('\\', "\\\\").replace('\'', "\\'")
                    ),
                    field_name: krishiv_common::names::to_sql_id(&f.field)?,
                    target_type: f.target.to_owned(),
                    input_type: "StringType".to_owned(),
                }
                .into());
            }
            Err(Fault::Poison | Fault::Sealed) if fail_fast => {
                let partial = JsonOptions {
                    mode: ParseMode::Permissive,
                    ..opts.clone()
                };
                let record = StringArray::from(vec![text]);
                let row = read_json(&record, target, &partial, zone, query_start_micros)?;
                return Err(MalformedRecordInParsingWithoutSuggestion {
                    bad_record: super::row_text::partial_row(&row),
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
        if let Some(records) = records.as_mut() {
            records.append_option(ctx.malformed.load(Relaxed).then_some(text));
        }
    }
    // The corrupt-record column replaces the `NULL`s its builder collected.
    if let (Some(index), Some(records), Builder::Struct { children, .. }) =
        (corrupt, records, &mut out)
        && let Some(child) = children.get_mut(index)
    {
        *child = Builder::Scalar(Scalar::Str(records));
    }
    out.finish(target)
}

/// Whether the root value of `text` is an array, as the parser reads it (past whitespace and, with
/// `allowComments`, comments).
fn root_is_array(text: &str, opts: &JsonOptions) -> bool {
    let mut lexer = Lexer::new(text, opts.lexer());
    lexer.skip_trivia().is_ok() && matches!(lexer.peek(), Ok(Some(Token::OpenBracket)))
}

/// A malformed record in `PERMISSIVE` mode: a struct target reads as a struct
/// of `NULL`s, as Spark does (`'nope'`, a truncated document and a bad escape
/// all read as `{null, null}`), anything else as `NULL`. Nothing of the row
/// is appended before it poisons, so the columns stay aligned.
fn append_malformed(out: &mut Builder) -> Result<(), Fault> {
    let Builder::Struct {
        children, valid, ..
    } = out
    else {
        return out.append_null();
    };
    for child in children.iter_mut() {
        child.append_null()?;
    }
    valid.push(true);
    Ok(())
}

/// What reading one value can report.
enum Fault {
    /// A conversion failure with nothing appended: the enclosing array, map
    /// or row is `NULL` (a struct field catches it and is `NULL` instead).
    Poison,
    /// A failed list or map sealed itself as `NULL`: the junk it appended
    /// before failing lies inside its own `NULL` range, so the row is
    /// complete and the caller must not append again. A struct field, a
    /// list element and the top level all treat this as a finished `NULL`;
    /// only `FAILFAST` still fails the row.
    Sealed,
    /// An unreachable state (a kernel called with a type it does not
    /// read).
    Internal(KrishivError),
}

impl From<ParseError> for Fault {
    fn from(e: ParseError) -> Self {
        match e {
            ParseError::NoThread => Self::Internal(super::parse::no_thread_error()),
            ParseError::Malformed | ParseError::TooDeep => Self::Poison,
        }
    }
}

impl From<Poison> for Fault {
    fn from(_: Poison) -> Self {
        Self::Poison
    }
}

/// A conversion failure (maps to [`Fault::Poison`]).
struct Poison;

/// Unreachable states (a kernel called with a type it does not read).
fn internal(message: String) -> Fault {
    Fault::Internal(InternalError { message }.into())
}

/// The parsing context: options, session zone and today.
struct Ctx<'a> {
    opts: &'a JsonOptions,
    zone: &'a dyn TimeZoneRules,
    today: i32,
    /// Whether any value of the current record failed to read.
    malformed: AtomicBool,
    /// Whether the value being read is thrown away: only whether it reads matters
    /// ([`last_readable`]).
    probing: AtomicBool,
    /// `FAILFAST`: the first quoted string a float or double field could not read.
    not_a_float: Mutex<Option<NotAFloat>>,
}

/// A string that is not a float, noted for the error `FAILFAST` raises.
struct NotAFloat {
    value: String,
    /// The struct field it was read for.
    field: String,
    /// `DoubleType` or `FloatType` (Spark's `DataType.toString`).
    target: &'static str,
}

impl Ctx<'_> {
    /// Takes the note of the row, if one was made.
    fn take_note(&self) -> Option<NotAFloat> {
        self.not_a_float
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// Notes the string a float or double struct field refused (`FAILFAST` only). Only a field whose
    /// own value is a non-empty string counts (Spark's `StringAsDataTypeException`): an array element,
    /// a map value or an empty string is an ordinary bad record (for an array element Spark 4.2.1 fails with a raw
    /// `NullPointerException`; this crate raises the ordinary error instead). `span` is the field's value in `text`.
    fn note_not_a_float(&self, field: &Field, builder: &Builder, span: (usize, usize), text: &str) {
        if !matches!(self.opts.mode, ParseMode::FailFast) {
            return;
        }
        let target = match builder {
            Builder::Scalar(Scalar::F32(_)) => "FloatType",
            Builder::Scalar(Scalar::F64(_)) => "DoubleType",
            _ => return,
        };
        let Some(body) = text.get(span.0..span.1) else {
            return;
        };
        let mut lexer = Lexer::new(body, self.opts.lexer());
        let Ok(Some(Token::Str(raw))) = lexer.next() else {
            return;
        };
        let Some(value) = raw.unescape_value(self.opts.allow_backslash_escaping_any) else {
            return;
        };
        if value.is_empty() {
            return;
        }
        self.not_a_float
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| NotAFloat {
                value,
                field: field.name().clone(),
                target,
            });
    }
}

/// One row's value at the top level: empty input is `NULL`; anything else is
/// read against `target`, and JSON `null` is a malformed record. A failure
/// or unparseable text poisons the row; [`append_malformed`] decides what a
/// poisoned row reads as.
fn read_top(lexer: &mut Lexer<'_>, out: &mut Builder, ctx: &Ctx<'_>) -> Result<(), Fault> {
    lexer.skip_trivia()?;
    match lexer.peek() {
        Ok(None) => {
            out.append_null()?;
            Ok(())
        }
        Err(_) | Ok(Some(Token::Null)) => Err(Poison.into()),
        Ok(Some(token)) => match out {
            Builder::Struct { .. } => {
                read_struct(lexer, out, ctx, Some(ctx.opts.corrupt_column_name()))
            }
            // An object is the one element of a top-level array of structs.
            Builder::List {
                offsets,
                values,
                valid,
                ..
            } if matches!(token, Token::OpenBrace)
                && matches!(**values, Builder::Struct { .. }) =>
            {
                read_value(lexer, values, ctx)?;
                offsets.push(values.len_total()?);
                valid.push(true);
                Ok(())
            }
            _ => read_value(lexer, out, ctx),
        },
    }
}

/// One JSON value into `out` (the cursor is before its first token).
fn read_value(lexer: &mut Lexer<'_>, out: &mut Builder, ctx: &Ctx<'_>) -> Result<(), Fault> {
    match out {
        Builder::Null { .. } => {
            lexer.skip_value()?;
            out.append_null()?;
            Ok(())
        }
        Builder::Struct { .. } => read_struct(lexer, out, ctx, None),
        Builder::List { .. } | Builder::Map { .. } => read_nested(lexer, out, ctx),
        Builder::Scalar(scalar) => read_scalar_token(lexer, scalar, ctx),
    }
}

/// A struct: an object fills its fields by name (missing is `NULL`, a
/// failing value is `NULL` in `PERMISSIVE` mode and poisons the row in
/// `FAILFAST` mode, the last duplicate that reads wins); JSON `null` is a
/// `NULL` struct and anything else a failure. The top-level struct passes the
/// corrupt-record column's name: fields of that name are not read.
fn read_struct(
    lexer: &mut Lexer<'_>,
    out: &mut Builder,
    ctx: &Ctx<'_>,
    corrupt: Option<&str>,
) -> Result<(), Fault> {
    let Builder::Struct {
        fields,
        children,
        valid,
    } = out
    else {
        return Err(internal("a struct value for a struct builder".to_owned()));
    };
    if corrupt.is_none() && matches!(lexer.peek()?, Some(Token::Null)) {
        // A JSON `null` is a `NULL` struct, as an array element or a field
        // (Spark's `JacksonParser` returns `null` for a `VALUE_NULL` token
        // before any converter looks at it).
        lexer.skip_value()?;
        return out.append_null();
    }
    if !matches!(lexer.peek()?, Some(Token::OpenBrace)) {
        return Err(Poison.into());
    }
    lexer.next()?;
    // The value spans of this object, in order; the last span wins a
    // duplicate key.
    let mut spans: Vec<(String, usize, usize)> = Vec::new();
    loop {
        if lexer.eat_byte(b'}')? {
            break;
        }
        let key = match lexer.raw_key()? {
            RawKey::Quoted(raw) => lexer.unescape(raw).ok_or(Poison)?,
            RawKey::Bare(word) => word.to_owned(),
        };
        lexer.skip_trivia()?;
        if !lexer.eat(Token::Colon)? {
            return Err(Poison.into());
        }
        let start = lexer.pos;
        lexer.skip_value()?;
        spans.push((key, start, lexer.pos));
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            continue;
        }
        if lexer.eat(Token::CloseBrace)? {
            break;
        }
        return Err(Poison.into());
    }
    let text = lexer.text();
    // `FAILFAST` raises for the first failing value in document order (Spark's `convertObject` converts
    // every occurrence of a key where it stands and keeps the first exception). Without a repeated key
    // that is the fields in the order their keys appear (a field with no key cannot fail); with one, every
    // span is first read in document order into a scratch builder, and the real read then cannot fail.
    // Other modes read in schema order, as the failures there are per field.
    let mut order: Vec<usize> = (0..fields.len()).collect();
    if matches!(ctx.opts.mode, ParseMode::FailFast) {
        let mut seen = std::collections::HashSet::new();
        let repeated = spans.iter().any(|(key, ..)| {
            corrupt != Some(key.as_str())
                && fields.iter().any(|f| f.name() == key)
                && !seen.insert(key.as_str())
        });
        if repeated {
            for (key, start, end) in &spans {
                let Some(field) = fields
                    .iter()
                    .find(|f| f.name() == key && corrupt != Some(key.as_str()))
                else {
                    continue;
                };
                let mut scratch = Builder::for_field(field).map_err(Fault::Internal)?;
                let outer = ctx.probing.swap(true, Relaxed);
                let read = read_span(&mut scratch, (*start, *end), text, ctx);
                ctx.probing.store(outer, Relaxed);
                match read {
                    Ok(()) => {}
                    Err(Fault::Internal(e)) => return Err(Fault::Internal(e)),
                    Err(Fault::Poison | Fault::Sealed) => {
                        ctx.note_not_a_float(field, &scratch, (*start, *end), text);
                        return Err(Poison.into());
                    }
                }
            }
            // Under a probe the value is thrown away and only whether it reads matters: every span
            // just read, so reading them again at every level of nested duplicates would double the
            // work per level.
            if ctx.probing.load(Relaxed) {
                valid.push(true);
                return Ok(());
            }
        } else {
            order.sort_by_cached_key(|&i| {
                fields
                    .get(i)
                    .and_then(|f| spans.iter().position(|(key, ..)| key == f.name()))
                    .unwrap_or(usize::MAX)
            });
        }
    }
    for i in order {
        let (Some(field), Some(child)) = (fields.get(i), children.get_mut(i)) else {
            continue;
        };
        if corrupt.is_some_and(|name| name == field.name()) {
            child.append_null()?;
            continue;
        }
        let matching = spans
            .iter()
            .filter(|(key, ..)| key == field.name())
            .map(|&(_, start, end)| (start, end))
            .collect();
        read_field(field, child, matching, text, ctx)?;
    }
    valid.push(true);
    Ok(())
}

/// One field of a struct from the value `spans` of its key (missing: `NULL`).
///
/// Of a duplicated key the last value that reads wins. A struct or scalar that fails appends nothing, so
/// its last span is read straight into `child`; a failing list or map seals itself, so its spans are all
/// tried first.
fn read_field(
    field: &Field,
    child: &mut Builder,
    mut spans: Vec<(usize, usize)>,
    text: &str,
    ctx: &Ctx<'_>,
) -> Result<(), Fault> {
    let (span, earlier) = if spans.len() < 2 {
        (spans.pop(), None)
    } else if matches!(child, Builder::List { .. } | Builder::Map { .. }) {
        let last = last_readable(field, spans, text, ctx)?;
        // Under a probe the span has just been read and the value would be thrown away: reading it
        // again at every level of nested duplicates doubles the work per level.
        (last.filter(|_| !ctx.probing.load(Relaxed)), None)
    } else {
        let tail = spans.pop();
        (tail, last_readable(field, spans, text, ctx)?)
    };
    let Some(span) = span else {
        return child.append_null();
    };
    let fail_fast = matches!(ctx.opts.mode, ParseMode::FailFast);
    match read_span(child, span, text, ctx) {
        Ok(()) => Ok(()),
        Err(Fault::Poison | Fault::Sealed) if fail_fast => {
            ctx.note_not_a_float(field, child, span, text);
            Err(Poison.into())
        }
        // The field sealed itself as `NULL`: it is complete.
        Err(Fault::Sealed) => {
            ctx.malformed.store(true, Relaxed);
            Ok(())
        }
        Err(Fault::Poison) => {
            ctx.malformed.store(true, Relaxed);
            match earlier.filter(|_| !ctx.probing.load(Relaxed)) {
                Some(span) => read_span(child, span, text, ctx),
                None => child.append_null(),
            }
        }
        Err(Fault::Internal(e)) => Err(Fault::Internal(e)),
    }
}

/// The value in `text[start..end]` into `out`.
fn read_span(
    out: &mut Builder,
    (start, end): (usize, usize),
    text: &str,
    ctx: &Ctx<'_>,
) -> Result<(), Fault> {
    let body = text.get(start..end).ok_or(Poison)?;
    read_value(&mut Lexer::new(body, ctx.opts.lexer()), out, ctx)
}

/// Of a duplicated key's value `spans`, the last that reads as `field` (a
/// partial struct reads; a failed value leaves the earlier one). Every span
/// is read, each into a builder of its own that is thrown away, so a failure
/// anywhere marks the record.
fn last_readable(
    field: &Field,
    spans: Vec<(usize, usize)>,
    text: &str,
    ctx: &Ctx<'_>,
) -> Result<Option<(usize, usize)>, Fault> {
    let mut last = None;
    for span in spans {
        let mut scratch = Builder::for_field(field).map_err(Fault::Internal)?;
        let outer = ctx.probing.swap(true, Relaxed);
        let read = read_span(&mut scratch, span, text, ctx);
        ctx.probing.store(outer, Relaxed);
        match read {
            Ok(()) => last = Some(span),
            Err(Fault::Poison | Fault::Sealed) => {
                if matches!(ctx.opts.mode, ParseMode::FailFast) {
                    ctx.note_not_a_float(field, &scratch, span, text);
                    return Err(Poison.into());
                }
                ctx.malformed.store(true, Relaxed);
            }
            Err(Fault::Internal(e)) => return Err(Fault::Internal(e)),
        }
    }
    Ok(last)
}

/// An array or map: the shape must match, else the value is `NULL` in
/// `PERMISSIVE` mode and poisons the row in `FAILFAST` mode.
fn read_nested(lexer: &mut Lexer<'_>, out: &mut Builder, ctx: &Ctx<'_>) -> Result<(), Fault> {
    match lexer.peek()? {
        Some(Token::OpenBracket) if matches!(out, Builder::List { .. }) => {
            read_list(lexer, out, ctx)
        }
        Some(Token::OpenBrace) if matches!(out, Builder::Map { .. }) => read_map(lexer, out, ctx),
        Some(Token::Null) => {
            lexer.next()?;
            out.append_null()?;
            Ok(())
        }
        _ => Err(Poison.into()),
    }
}

/// An array's elements; a failing element nulls the whole array in
/// `PERMISSIVE` mode and poisons the row in `FAILFAST` mode.
fn read_list(lexer: &mut Lexer<'_>, out: &mut Builder, ctx: &Ctx<'_>) -> Result<(), Fault> {
    // Borrow `values` for the base length first, then re-borrow `out` for
    // offsets: the borrow checker needs the split.
    let base = match out {
        Builder::List { values, .. } => values.len_total()?,
        _ => return Err(internal("a list value for a list builder".to_owned())),
    };
    let Builder::List {
        offsets, values, ..
    } = out
    else {
        return Err(internal("a list value for a list builder".to_owned()));
    };
    lexer.next()?;
    let mut ok = true;
    if lexer.eat(Token::CloseBracket)? {
        offsets.push(base);
        out.set_valid(true);
        return Ok(());
    }
    loop {
        match read_value(lexer, values, ctx) {
            Ok(()) => {}
            // A sealed element is already a `NULL` inside this row's range:
            // the row still fails, without appending again.
            Err(Fault::Sealed | Fault::Poison) => {
                ok = false;
                break;
            }
            Err(Fault::Internal(e)) => return Err(Fault::Internal(e)),
        }
        if lexer.skip_trivia().is_err() {
            ok = false;
            break;
        }
        match lexer.eat(Token::Comma) {
            Ok(true) => continue,
            Ok(false) => {}
            Err(_) => {
                ok = false;
                break;
            }
        }
        match lexer.eat(Token::CloseBracket) {
            Ok(true) => break,
            Ok(false) => {}
            Err(_) => {
                ok = false;
                break;
            }
        }
        ok = false;
        break;
    }
    if !ok {
        if matches!(ctx.opts.mode, ParseMode::FailFast) {
            return Err(Poison.into());
        }
        // Seal the row as `NULL`: values appended before the failure fall
        // inside its range, which is `NULL` and so never read. Draining is
        // best-effort (the caller aborts, so the cursor is never used).
        offsets.push(values.len_total()?);
        out.set_valid(false);
        let _ = drain_to_close(lexer, b']');
        return Err(Fault::Sealed);
    }
    offsets.push(values.len_total()?);
    out.set_valid(true);
    Ok(())
}

/// Drains the rest of an array (`]`) or object (`}`) after a failure.
fn drain_to_close(lexer: &mut Lexer<'_>, close: u8) -> Result<(), Fault> {
    let mut depth = 1_usize;
    loop {
        match lexer.next()? {
            None => return Err(Poison.into()),
            Some(Token::OpenBrace) if close == b'}' => depth = depth.saturating_add(1),
            Some(Token::OpenBracket) if close == b']' => depth = depth.saturating_add(1),
            Some(Token::CloseBrace) if close == b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Ok(());
                }
            }
            Some(Token::CloseBracket) if close == b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Ok(());
                }
            }
            Some(_) => {}
        }
    }
}

/// A map's entries; a failing key or value nulls the whole map in
/// `PERMISSIVE` mode and poisons the row in `FAILFAST` mode. Duplicate
/// keys are kept, in document order (as Spark does).
fn read_map(lexer: &mut Lexer<'_>, out: &mut Builder, ctx: &Ctx<'_>) -> Result<(), Fault> {
    let base = match out {
        Builder::Map { values, .. } => values.len_total()?,
        _ => return Err(internal("a map value for a map builder".to_owned())),
    };
    let Builder::Map {
        offsets,
        keys,
        values,
        ..
    } = out
    else {
        return Err(internal("a map value for a map builder".to_owned()));
    };
    lexer.next()?;
    let mut ok = true;
    if lexer.eat_byte(b'}')? {
        offsets.push(base);
        out.set_valid(true);
        return Ok(());
    }
    loop {
        let key = match lexer.raw_key() {
            Ok(RawKey::Quoted(raw)) => match lexer.unescape(raw) {
                Some(key) => key,
                None => {
                    ok = false;
                    break;
                }
            },
            Ok(RawKey::Bare(word)) => word.to_owned(),
            Err(_) => {
                ok = false;
                break;
            }
        };
        if lexer.skip_trivia().is_err() {
            ok = false;
            break;
        }
        match lexer.eat(Token::Colon) {
            Ok(true) => {}
            Ok(false) | Err(_) => {
                ok = false;
                break;
            }
        }
        // The key converts first (a bad key fails before the value is
        // read); the converted key is appended whatever the value does, so
        // keys and values stay aligned and a failing value only needs a
        // `NULL` slot to keep them there.
        let Ok(key) = convert_key(&key, keys) else {
            ok = false;
            break;
        };
        append_key(keys, key);
        match read_value(lexer, values, ctx) {
            Ok(()) => {}
            // A sealed value is already a `NULL` slot: the row still
            // fails, without appending again.
            Err(Fault::Sealed) => {
                ok = false;
                break;
            }
            Err(Fault::Poison) => {
                values.append_null()?;
                ok = false;
                break;
            }
            Err(Fault::Internal(e)) => return Err(Fault::Internal(e)),
        }
        if lexer.skip_trivia().is_err() {
            ok = false;
            break;
        }
        match lexer.eat(Token::Comma) {
            Ok(true) => continue,
            Ok(false) => {}
            Err(_) => {
                ok = false;
                break;
            }
        }
        match lexer.eat(Token::CloseBrace) {
            Ok(true) => break,
            Ok(false) => {}
            Err(_) => {
                ok = false;
                break;
            }
        }
        ok = false;
        break;
    }
    if !ok {
        if matches!(ctx.opts.mode, ParseMode::FailFast) {
            return Err(Poison.into());
        }
        // Seal the row as `NULL`: entries appended before the failure fall
        // inside its range, which is `NULL` and so never read. Draining is
        // best-effort (the caller aborts, so the cursor is never used).
        offsets.push(values.len_total()?);
        out.set_valid(false);
        let _ = drain_to_close(lexer, b'}');
        return Err(Fault::Sealed);
    }
    offsets.push(values.len_total()?);
    out.set_valid(true);
    Ok(())
}

/// One converted map key.
enum Key {
    /// A boolean.
    Bool(bool),
    /// An integral key.
    I64(i64),
    /// A floating-point key.
    F64(f64),
    /// A decimal key (already fitted).
    Decimal(i128),
    /// A string key.
    Str(String),
    /// A date key.
    Date(i32),
    /// A binary key.
    Binary(Vec<u8>),
}

/// Converts one map key (always a JSON string) for the key builder. A key
/// is never a timestamp or nested value in Spark's JSON maps.
fn convert_key(text: &str, keys: &Builder) -> Result<Key, Poison> {
    let Builder::Scalar(scalar) = keys else {
        return Err(Poison);
    };
    match scalar {
        Scalar::Str(_) => Ok(Key::Str(text.to_owned())),
        Scalar::Bool(_) => match text {
            "true" => Ok(Key::Bool(true)),
            "false" => Ok(Key::Bool(false)),
            _ => Err(Poison),
        },
        Scalar::I8(_) => text
            .parse::<i8>()
            .map(|n| Key::I64(i64::from(n)))
            .map_err(|_| Poison),
        Scalar::I16(_) => text
            .parse::<i16>()
            .map(|n| Key::I64(i64::from(n)))
            .map_err(|_| Poison),
        Scalar::I32(_) => text
            .parse::<i32>()
            .map(|n| Key::I64(i64::from(n)))
            .map_err(|_| Poison),
        Scalar::I64(_) => text.parse::<i64>().map(Key::I64).map_err(|_| Poison),
        Scalar::F32(_) | Scalar::F64(_) => java_parse_double(text).map(Key::F64).ok_or(Poison),
        Scalar::Decimal(_, p, s) => decimal_from_text(text, *p, *s)
            .map(Key::Decimal)
            .ok_or(Poison),
        Scalar::Date(_) => spark_string_to_date(text).map(Key::Date).ok_or(Poison),
        Scalar::Binary(_) => base64::decode(text).map(Key::Binary).ok_or(Poison),
        Scalar::Time(_)
        | Scalar::Timestamp { .. }
        | Scalar::TimestampNanos { .. }
        | Scalar::YearMonth { .. }
        | Scalar::DayTime { .. }
        | Scalar::Calendar(_) => Err(Poison),
    }
}

/// Appends a converted key (ranges were validated at conversion).
fn append_key(keys: &mut Builder, key: Key) {
    let Builder::Scalar(scalar) = keys else {
        return;
    };
    match (scalar, key) {
        (Scalar::Str(b), Key::Str(v)) => b.append_value(&v),
        (Scalar::Bool(b), Key::Bool(v)) => b.append_value(v),
        (Scalar::I8(b), Key::I64(v)) => b.append_value(i8::try_from(v).unwrap_or(i8::MIN)),
        (Scalar::I16(b), Key::I64(v)) => b.append_value(i16::try_from(v).unwrap_or(i16::MIN)),
        (Scalar::I32(b), Key::I64(v)) => b.append_value(i32::try_from(v).unwrap_or(i32::MIN)),
        (Scalar::I64(b), Key::I64(v)) => b.append_value(v),
        (Scalar::F32(b), Key::F64(v)) => b.append_value(f32_from_f64(v)),
        (Scalar::F64(b), Key::F64(v)) => b.append_value(v),
        (Scalar::Decimal(b, _, _), Key::Decimal(v)) => b.append_value(v),
        (Scalar::Date(b), Key::Date(v)) => b.append_value(v),
        (Scalar::Binary(b), Key::Binary(v)) => b.append_value(&v),
        _ => {}
    }
}

/// One JSON value at the cursor as compact JSON text (for a `STRING`
/// field holding a nested value): numbers as [`push_json_number`] writes
/// them, booleans as written, strings re-quoted, arrays and objects without whitespace, `null` as
/// `null`. Past [`super::parse::MAX_JSON_DEPTH`] (Jackson's default, 1000)
/// is a conversion failure.
fn render_compact_value(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    depth: usize,
) -> Result<(), Fault> {
    super::parse::on_own_stack(depth, || render_compact_value_here(lexer, text, depth))
}

/// [`render_compact_value`] on the current stack.
fn render_compact_value_here(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    depth: usize,
) -> Result<(), Fault> {
    if depth > super::parse::MAX_JSON_DEPTH {
        return Err(Poison.into());
    }
    let deeper = depth.saturating_add(1);
    match lexer.next()? {
        Some(Token::Null) => text.push_str("null"),
        Some(Token::Bool(true)) => text.push_str("true"),
        Some(Token::Bool(false)) => text.push_str("false"),
        Some(Token::Num(raw, is_float)) => push_json_number(raw, is_float, text),
        Some(Token::Str(raw)) => {
            let s = lexer.unescape(raw).ok_or(Poison)?;
            super::write::push_quoted(&s, text);
        }
        Some(Token::OpenBracket) => render_compact_array(lexer, text, deeper)?,
        Some(Token::OpenBrace) => render_compact_object(lexer, text, deeper)?,
        None | Some(_) => return Err(Poison.into()),
    }
    Ok(())
}

/// Appends the JSON number `raw` as Jackson's generator writes it back: a
/// fraction or exponent is a double's Java text (`1e2` is `100.0`), the
/// infinities and `NaN` are quoted, and an integer keeps its digits without
/// leading zeros (`-0` is `0`).
#[inline(never)]
pub fn push_json_number(raw: &str, is_float: bool, text: &mut String) {
    text.push_str(&json_number_text(raw, is_float));
}

/// [`push_json_number`]'s text of `raw`, borrowed when it is `raw` itself (an
/// integer without leading zeros, a float Java cannot parse): a string column
/// over numbers builds no text per value.
fn json_number_text(raw: &str, is_float: bool) -> Cow<'_, str> {
    if is_float {
        return match non_numeric_value(raw).or_else(|| java_parse_double(raw)) {
            Some(v) if v.is_finite() => Cow::Owned(java_double_string(v)),
            Some(v) => {
                let mut quoted = String::new();
                super::write::push_quoted(&java_double_string(v), &mut quoted);
                Cow::Owned(quoted)
            }
            None => Cow::Borrowed(raw),
        };
    }
    let digits = raw.strip_prefix('-').unwrap_or(raw);
    match digits.trim_start_matches('0') {
        "" => Cow::Borrowed("0"),
        trimmed if trimmed.len() == digits.len() => Cow::Borrowed(raw),
        trimmed if raw.starts_with('-') => Cow::Owned(format!("-{trimmed}")),
        trimmed => Cow::Borrowed(trimmed),
    }
}

/// The rest of a JSON array after its `[`, rendered compactly into `text`, nested `deeper` deep. Its
/// own function so that [`render_compact_value`]'s frame stays small: the walk recurses up to
/// `MAX_JSON_DEPTH` (1000) deep and must fit a 2 MiB thread stack, also in sanitizer and debug builds.
#[inline(never)]
fn render_compact_array(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    deeper: usize,
) -> Result<(), Fault> {
    text.push('[');
    if lexer.eat(Token::CloseBracket)? {
        text.push(']');
        return Ok(());
    }
    loop {
        render_compact_value(lexer, text, deeper)?;
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            text.push(',');
            continue;
        }
        if lexer.eat(Token::CloseBracket)? {
            break;
        }
        return Err(Poison.into());
    }
    text.push(']');
    Ok(())
}

/// The rest of a JSON object after its `{` (see [`render_compact_array`]).
#[inline(never)]
fn render_compact_object(
    lexer: &mut Lexer<'_>,
    text: &mut String,
    deeper: usize,
) -> Result<(), Fault> {
    text.push('{');
    if lexer.eat_byte(b'}')? {
        text.push('}');
        return Ok(());
    }
    loop {
        let key = match lexer.raw_key()? {
            RawKey::Quoted(raw) => lexer.unescape(raw).ok_or(Poison)?,
            RawKey::Bare(word) => word.to_owned(),
        };
        lexer.skip_trivia()?;
        if !lexer.eat(Token::Colon)? {
            return Err(Poison.into());
        }
        super::write::push_quoted(&key, text);
        text.push(':');
        render_compact_value(lexer, text, deeper)?;
        lexer.skip_trivia()?;
        if lexer.eat(Token::Comma)? {
            text.push(',');
            continue;
        }
        if lexer.eat(Token::CloseBrace)? {
            break;
        }
        return Err(Poison.into());
    }
    text.push('}');
    Ok(())
}

/// One scalar token into `out`.
fn read_scalar_token(lexer: &mut Lexer<'_>, out: &mut Scalar, ctx: &Ctx<'_>) -> Result<(), Fault> {
    match lexer.next()? {
        Some(Token::Null) => {
            out.append_null();
            Ok(())
        }
        Some(Token::Bool(b)) => match out {
            Scalar::Bool(o) => {
                o.append_value(b);
                Ok(())
            }
            Scalar::Str(o) => {
                o.append_value(if b { "true" } else { "false" });
                Ok(())
            }
            _ => Err(Poison.into()),
        },
        Some(Token::Str(raw)) => read_string(raw, out, ctx),
        Some(Token::Num(text, is_float)) => read_number(text, is_float, out),
        Some(Token::OpenBracket) if matches!(out, Scalar::Str(_)) => {
            let Scalar::Str(b) = out else {
                return Err(internal("a string builder for a JSON array".to_owned()));
            };
            let mut text = String::from("[");
            if lexer.eat(Token::CloseBracket)? {
                text.push(']');
                b.append_value(&text);
                return Ok(());
            }
            loop {
                render_compact_value(lexer, &mut text, 0)?;
                lexer.skip_trivia()?;
                if lexer.eat(Token::Comma)? {
                    text.push(',');
                    continue;
                }
                if lexer.eat(Token::CloseBracket)? {
                    break;
                }
                return Err(Poison.into());
            }
            text.push(']');
            b.append_value(&text);
            Ok(())
        }
        Some(Token::OpenBrace) if matches!(out, Scalar::Str(_)) => {
            let Scalar::Str(b) = out else {
                return Err(internal("a string builder for a JSON object".to_owned()));
            };
            let mut text = String::from("{");
            if lexer.eat_byte(b'}')? {
                text.push('}');
                b.append_value(&text);
                return Ok(());
            }
            loop {
                let key = match lexer.raw_key()? {
                    RawKey::Quoted(raw) => lexer.unescape(raw).ok_or(Poison)?,
                    RawKey::Bare(word) => word.to_owned(),
                };
                lexer.skip_trivia()?;
                if !lexer.eat(Token::Colon)? {
                    return Err(Poison.into());
                }
                super::write::push_quoted(&key, &mut text);
                text.push(':');
                render_compact_value(lexer, &mut text, 0)?;
                lexer.skip_trivia()?;
                if lexer.eat(Token::Comma)? {
                    text.push(',');
                    continue;
                }
                if lexer.eat(Token::CloseBrace)? {
                    break;
                }
                return Err(Poison.into());
            }
            text.push('}');
            b.append_value(&text);
            Ok(())
        }
        None | Some(_) => Err(Poison.into()),
    }
}

/// Spark's date fallback (`JacksonParser`): the text without `GMT` read by
/// the lenient default grammar, else as a day count since the epoch (a
/// Spark 1.5 file), rebased from the Julian calendar.
fn legacy_date_fallback(text: &str) -> Option<i32> {
    let clean = text.replace("GMT", "");
    spark_string_to_date(&clean).or_else(|| {
        // Java's `parseInt`: a sign, any BMP Unicode digit (Spark 4.3.0 run: a JSON file's
        // `"\u0661\u0662\u0663"` reads `1970-05-04`), no space.
        let days = crate::text::java_parse_integral(text, 32)?;
        i32::try_from(crate::datetime_pattern::legacy::rebase_julian_days(days)).ok()
    })
}

/// One JSON string into `out`.
fn read_string(raw: RawStr<'_>, out: &mut Scalar, ctx: &Ctx<'_>) -> Result<(), Fault> {
    let text = raw
        .unescape_value(ctx.opts.allow_backslash_escaping_any)
        .ok_or(Poison)?;
    // A user's datetime pattern parses the string with its lone surrogates (Spark 4.2.0 and 4.3.0
    // runs: `dateFormat '?'yyyy-MM-dd` matches no `"\ud8002024-01-02"`); a string column, the
    // default grammars and the fallbacks read `?` (`UTF8String.fromString`). Only a pattern arm
    // builds the second text, and only when a `?` may stand for an escaped surrogate.
    let pat = || -> Result<Cow<'_, str>, Fault> {
        if text.contains('?') && raw.may_hold_lone_surrogate() {
            raw.unescape_for_pattern(ctx.opts.allow_backslash_escaping_any)
                .map(Cow::Owned)
                .ok_or_else(|| Poison.into())
        } else {
            Ok(Cow::Borrowed(&text))
        }
    };
    match out {
        Scalar::Str(b) => {
            b.append_value(&text);
            Ok(())
        }
        Scalar::Date(b) => {
            let parsed = match &ctx.opts.date_format {
                Some(pattern) => match pattern.parse_date(&pat()?).map_err(|_| Poison)? {
                    None if ctx.opts.datetime_fallback => legacy_date_fallback(&text),
                    other => other,
                },
                None if ctx.opts.date_default_fallback => {
                    spark_string_to_date(&text).or_else(|| legacy_date_fallback(&text))
                }
                None => spark_string_to_date(&text),
            };
            match parsed {
                Some(v) => {
                    b.append_value(v);
                    Ok(())
                }
                None => Err(Poison.into()),
            }
        }
        Scalar::Time(b) => {
            let micros_only = ctx.opts.time_micros_only;
            let parsed = match &ctx.opts.time_format {
                Some(pattern) => pattern
                    .parse_time_of_day_nanos(&pat()?)
                    // Every digit the pattern reads, under Spark 4.2 too (4.2.1 run).
                    .map_err(|_| Poison)?,
                None if micros_only => crate::cast::time::parse_time(&text),
                None => crate::cast::time::parse_time_nanos(&text),
            };
            match parsed {
                Some(v) => {
                    b.append_value(v);
                    Ok(())
                }
                None => Err(Poison.into()),
            }
        }
        Scalar::Timestamp { builder, ntz } => {
            let parsed = if *ntz {
                match &ctx.opts.timestamp_ntz_format {
                    Some(pattern) => pattern.parse_local(&pat()?, false).map_err(|_| Poison)?,
                    None => spark_string_to_timestamp_ntz(&text),
                }
            } else {
                match &ctx.opts.timestamp_format {
                    Some(pattern) => {
                        match pattern
                            .parse_timestamp(&pat()?, ctx.zone)
                            .map_err(|_| Poison)?
                        {
                            None if ctx.opts.datetime_fallback => {
                                let clean = text.replace("GMT", "");
                                spark_string_to_timestamp(&clean, ctx.zone, ctx.today)
                                    .map_err(|_| Poison)?
                            }
                            other => other,
                        }
                    }
                    None => {
                        spark_string_to_timestamp(&text, ctx.zone, ctx.today).map_err(|_| Poison)?
                    }
                }
            };
            match parsed {
                Some(v) => {
                    builder.append_value(v);
                    Ok(())
                }
                None => Err(Poison.into()),
            }
        }
        Scalar::TimestampNanos {
            builder,
            zone,
            precision,
        } => {
            // Spark 4.3 `parseNanos` / `parseWithoutTimeZoneNanos(s, p, false)`: the pattern, else
            // the default grammar, with no fallback after a pattern fails.
            let parsed = if zone.is_none() {
                match &ctx.opts.timestamp_ntz_format {
                    Some(pattern) => pattern
                        .parse_local_nanos(&pat()?, false)
                        .map_err(|_| Poison)?,
                    None => spark_string_to_timestamp_ntz(&text)
                        .map(|m| (m, timestamp_string_sub_micros(&text))),
                }
            } else {
                match &ctx.opts.timestamp_format {
                    Some(pattern) => pattern
                        .parse_timestamp_nanos(&pat()?, ctx.zone)
                        .map_err(|_| Poison)?,
                    None => spark_string_to_timestamp(&text, ctx.zone, ctx.today)
                        .map_err(|_| Poison)?
                        .map(|m| (m, timestamp_string_sub_micros(&text))),
                }
            };
            match parsed.and_then(|(m, rest)| timestamp_nanos_of(m, rest, *precision)) {
                Some(v) => {
                    builder.append_value(v);
                    Ok(())
                }
                None => Err(Poison.into()),
            }
        }
        Scalar::Binary(b) => match base64::decode(&text) {
            Some(bytes) => {
                b.append_value(&bytes);
                Ok(())
            }
            None => Err(Poison.into()),
        },
        Scalar::Decimal(b, p, s) => match quoted_decimal(&text, *p, *s) {
            Some(v) => {
                b.append_value(v);
                Ok(())
            }
            None => Err(Poison.into()),
        },
        Scalar::F32(b) => match quoted_special(&text, ctx) {
            Some(v) => {
                b.append_value(f32_from_f64(v));
                Ok(())
            }
            None => Err(Poison.into()),
        },
        Scalar::F64(b) => match quoted_special(&text, ctx) {
            Some(v) => {
                b.append_value(v);
                Ok(())
            }
            None => Err(Poison.into()),
        },
        Scalar::YearMonth {
            builder,
            start,
            end,
        } => {
            builder.append_value(cast_to_year_month(&text, *start, *end).map_err(|_| Poison)?);
            Ok(())
        }
        Scalar::DayTime {
            builder,
            start,
            end,
        } => {
            builder.append_value(cast_to_day_time(&text, *start, *end).map_err(|_| Poison)?);
            Ok(())
        }
        // Spark's `safeStringToInterval`: text that is no interval is NULL, not
        // a malformed record, even with `FAILFAST`.
        Scalar::Calendar(b) => {
            match parse_string(&text) {
                Ok((c, _)) => b.append_value(
                    crate::csv::calendar_value(c)
                        .map_err(|e| Fault::Internal(e.error().clone()))?,
                ),
                Err(_) => b.append_null(),
            }
            Ok(())
        }
        _ => Err(Poison.into()),
    }
}

/// A quoted special numeric string (`"NaN"`) for a float field: its value
/// with `allowNonNumericNumbers`, else `None` (a string is never read as a
/// number otherwise).
fn quoted_special(text: &str, ctx: &Ctx<'_>) -> Option<f64> {
    ctx.opts
        .allow_non_numeric_numbers
        .then(|| non_numeric_value(text))
        .flatten()
}

/// A quoted decimal as Spark's `en-US` parser reads it
/// (`ExprUtils.getDecimalParser`: commas dropped, then `new BigDecimal`).
fn quoted_decimal(text: &str, p: u8, s: i8) -> Option<i128> {
    let digits = text.replace(',', "");
    match digits.strip_prefix('+') {
        Some(rest) if rest.starts_with('-') => None,
        Some(rest) => decimal_from_text(rest, p, s),
        None => decimal_from_text(&digits, p, s),
    }
}

/// Narrows a double to a float, as Java's cast does.
#[expect(
    clippy::cast_possible_truncation,
    reason = "Spark reads JSON numbers for `float` through Java's narrowing cast"
)]
fn f32_from_f64(v: f64) -> f32 {
    v as f32
}

/// One JSON number into `out`: a `STRING` field accepts any number as
/// its JSON text ([`push_json_number`], as Spark does); a float into an integral stays `NULL`,
/// as does a string like `"1"` into an integral.
fn read_number(text: &str, is_float: bool, out: &mut Scalar) -> Result<(), Fault> {
    if is_float {
        // The lexer only produces the non-numeric spellings with
        // `allowNonNumericNumbers`, so no flag check is needed here.
        return match out {
            Scalar::Str(b) => {
                b.append_value(json_number_text(text, true));
                Ok(())
            }
            Scalar::F32(b) => match non_numeric_value(text).or_else(|| java_parse_double(text)) {
                Some(v) => {
                    b.append_value(f32_from_f64(v));
                    Ok(())
                }
                None => Err(Poison.into()),
            },
            Scalar::F64(b) => match non_numeric_value(text).or_else(|| java_parse_double(text)) {
                Some(v) => {
                    b.append_value(v);
                    Ok(())
                }
                None => Err(Poison.into()),
            },
            Scalar::Decimal(b, p, s) => match decimal_from_text(text, *p, *s) {
                Some(v) => {
                    b.append_value(v);
                    Ok(())
                }
                None => Err(Poison.into()),
            },
            _ => Err(Poison.into()),
        };
    }
    // Integral text: the string and float targets never read the integer
    // value, so a huge mantissa cannot poison them (Spark returns the text
    // for `STRING` and the double for `DOUBLE`); the integral targets
    // parse at their own width.
    match out {
        Scalar::Str(b) => {
            b.append_value(json_number_text(text, false));
            Ok(())
        }
        // Jackson's `getByteValue`: -128 to 255, the upper half wrapping.
        Scalar::I8(b) => match text.parse::<i16>() {
            Ok(v) if (-128..=255).contains(&v) => {
                let [low, _] = v.to_le_bytes();
                b.append_value(i8::from_le_bytes([low]));
                Ok(())
            }
            _ => Err(Poison.into()),
        },
        // Seconds since the epoch (`getLongValue * 1000000L`, wrapping).
        Scalar::Timestamp {
            builder,
            ntz: false,
        } => match text.parse::<i64>() {
            Ok(v) => {
                builder.append_value(v.wrapping_mul(1_000_000));
                Ok(())
            }
            Err(_) => Err(Poison.into()),
        },
        Scalar::I16(b) => match text.parse::<i16>() {
            Ok(v) => {
                b.append_value(v);
                Ok(())
            }
            Err(_) => Err(Poison.into()),
        },
        Scalar::I32(b) => match text.parse::<i32>() {
            Ok(v) => {
                b.append_value(v);
                Ok(())
            }
            Err(_) => Err(Poison.into()),
        },
        Scalar::I64(b) => match text.parse::<i64>() {
            Ok(v) => {
                b.append_value(v);
                Ok(())
            }
            Err(_) => Err(Poison.into()),
        },
        Scalar::F32(b) => match java_parse_double(text) {
            Some(v) => {
                b.append_value(f32_from_f64(v));
                Ok(())
            }
            None => Err(Poison.into()),
        },
        Scalar::F64(b) => match java_parse_double(text) {
            Some(v) => {
                b.append_value(v);
                Ok(())
            }
            None => Err(Poison.into()),
        },
        Scalar::Decimal(b, p, s) => match decimal_from_text(text, *p, *s) {
            Some(v) => {
                b.append_value(v);
                Ok(())
            }
            None => Err(Poison.into()),
        },
        _ => Err(Poison.into()),
    }
}

/// The decimal `text` (integral or floating) rounded to `(p, s)` with
/// `HALF_UP`; `None` past the precision or for malformed text.
///
/// Only the most significant discarded digit decides the rounding: the
/// rest truncate, so a mantissa longer than the precision rounds as
/// Spark's does. Every loop count here is bounded by the input text or by
/// the precision, so no untrusted exponent can set a loop count.
fn decimal_from_text(text: &str, p: u8, s: i8) -> Option<i128> {
    let bytes = text.as_bytes();
    let (negative, digits) = match bytes.first() {
        Some(b'-') => (true, bytes.get(1..)?),
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return None;
    }
    // Split off the exponent first.
    let (mantissa, exp) = match digits.iter().position(|&b| b == b'e' || b == b'E') {
        None => (digits, 0_i32),
        Some(e) => {
            let exp_text = digits.get(e.saturating_add(1)..)?;
            let (sign, mag) = match exp_text.first() {
                Some(b'+') => (1_i32, exp_text.get(1..)?),
                Some(b'-') => (-1_i32, exp_text.get(1..)?),
                Some(_) => (1_i32, exp_text),
                None => return None,
            };
            if mag.is_empty() || mag.iter().any(|&b| !b.is_ascii_digit()) {
                return None;
            }
            let magnitude: i32 = core::str::from_utf8(mag).ok()?.parse().ok()?;
            let exp = if sign < 0 {
                magnitude.checked_neg()?
            } else {
                magnitude
            };
            (digits.get(..e)?, exp)
        }
    };
    let (int, frac) = match mantissa.iter().position(|&b| b == b'.') {
        None => (mantissa, bytes.get(..0)?),
        Some(dot) => (mantissa.get(..dot)?, mantissa.get(dot.saturating_add(1)..)?),
    };
    if int.iter().any(|&b| !b.is_ascii_digit())
        || frac.iter().any(|&b| !b.is_ascii_digit())
        || (int.is_empty() && frac.is_empty())
    {
        return None;
    }
    // The significant digits, past the leading zeros. A zero of any shape
    // reads as zero whatever the exponent says (`0e2000000000` is `0.00`,
    // where `1e-2000000000` is out of range below).
    let total = int.len().saturating_add(frac.len());
    let leading = int
        .iter()
        .chain(frac.iter())
        .take_while(|b| **b == b'0')
        .count();
    if leading == total {
        return Some(0);
    }
    let significant_len = total.saturating_sub(leading);
    let digits = |i: usize| -> u8 {
        let at = leading.saturating_add(i);
        if at < int.len() {
            int.get(at).copied().unwrap_or(b'0')
        } else {
            frac.get(at.saturating_sub(int.len()))
                .copied()
                .unwrap_or(b'0')
        }
    };
    let significant = i64::try_from(significant_len).ok()?;
    // Unscaled = significant digits, scale = frac.len() - exp.
    let scale = i64::try_from(frac.len())
        .ok()?
        .checked_sub(i64::from(exp))?;
    let target = i64::from(s);
    let drop = scale.checked_sub(target)?;
    // Spark rescales with `BigDecimal.setScale`, which raises (so the value
    // is `NULL`) once `10^drop` overflows a `BigInteger`; smaller exponents
    // round to zero. No loop below runs `drop` times.
    if drop > MAX_RESCALE_DIGITS {
        return None;
    }
    let value: i128 = if drop < 0 {
        // Widen by `-drop`: more than `p` digits never fits.
        let widen = drop.checked_neg()?;
        if significant.checked_add(widen)? > i64::from(p) {
            return None;
        }
        let mut value: i128 = 0;
        for i in 0..significant_len {
            value = value
                .checked_mul(10)?
                .checked_add(i128::from(digits(i).checked_sub(b'0')?))?;
        }
        value.checked_mul(10_i128.checked_pow(u32::try_from(widen).ok()?)?)?
    } else if drop > significant {
        // The first discarded digit is a leading zero: it rounds to zero.
        0
    } else {
        // Truncate every discarded digit but the most significant, then
        // round once on that one (`HALF_UP`).
        let keep = usize::try_from(significant.checked_sub(drop)?).ok()?;
        let mut value: i128 = 0;
        for i in 0..keep {
            value = value
                .checked_mul(10)?
                .checked_add(i128::from(digits(i).checked_sub(b'0')?))?;
        }
        if digits(keep) >= b'5' {
            value = value.checked_add(1)?;
        }
        value
    };
    let limit = 10_i128.checked_pow(u32::from(p))?;
    if value.checked_abs()? >= limit {
        return None;
    }
    Some(if negative {
        value.checked_neg()?
    } else {
        value
    })
}

/// The most digits a decimal is rescaled down by before Java's
/// `BigInteger.pow` (behind `BigDecimal.setScale`) overflows: 2^29.
const MAX_RESCALE_DIGITS: i64 = 1 << 29;

/// A scalar builder.
enum Scalar {
    /// `boolean`.
    Bool(BooleanBuilder),
    /// `tinyint`.
    I8(Int8Builder),
    /// `smallint`.
    I16(Int16Builder),
    /// `int`.
    I32(Int32Builder),
    /// `bigint`.
    I64(Int64Builder),
    /// `float`.
    F32(Float32Builder),
    /// `double`.
    F64(Float64Builder),
    /// `decimal(p, s)`.
    Decimal(Decimal128Builder, u8, i8),
    /// `string`.
    Str(StringViewBuilder),
    /// `binary`.
    Binary(BinaryViewBuilder),
    /// `date`.
    Date(Date32Builder),
    /// `time`.
    Time(Time64NanosecondBuilder),
    /// `timestamp` (`ntz = false`) or `timestamp_ntz`.
    Timestamp {
        /// The values.
        builder: TimestampMicrosecondBuilder,
        /// Whether zone-less.
        ntz: bool,
    },
    /// `TIMESTAMP_LTZ(p)` (with its zone) or `TIMESTAMP_NTZ(p)` (Spark 4.3), `p` 7..=9.
    TimestampNanos {
        /// The values.
        builder: TimestampNanosecondBuilder,
        /// The carrier's zone; `None` for `TIMESTAMP_NTZ(p)`.
        zone: Option<Arc<str>>,
        /// The digits kept.
        precision: u8,
    },
    /// An ANSI year-month interval.
    YearMonth {
        /// The values.
        builder: IntervalYearMonthBuilder,
        /// Its start field.
        start: YearMonthField,
        /// Its end field.
        end: YearMonthField,
    },
    /// An ANSI day-time interval.
    DayTime {
        /// The values.
        builder: DurationMicrosecondBuilder,
        /// Its start field.
        start: DayTimeField,
        /// Its end field.
        end: DayTimeField,
    },
    /// A calendar interval.
    Calendar(krishiv_types::calendar::CalendarBuilder),
}

impl Scalar {
    /// Appends a SQL `NULL`.
    fn append_null(&mut self) {
        match self {
            Self::Bool(b) => b.append_null(),
            Self::I8(b) => b.append_null(),
            Self::I16(b) => b.append_null(),
            Self::I32(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::F32(b) => b.append_null(),
            Self::F64(b) => b.append_null(),
            Self::Decimal(b, _, _) => b.append_null(),
            Self::Str(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::Date(b) => b.append_null(),
            Self::Time(b) => b.append_null(),
            Self::Timestamp { builder, .. } => builder.append_null(),
            Self::TimestampNanos { builder, .. } => builder.append_null(),
            Self::YearMonth { builder, .. } => builder.append_null(),
            Self::DayTime { builder, .. } => builder.append_null(),
            Self::Calendar(b) => b.append_null(),
        }
    }

    /// Finishes the column, which must have `target`'s type.
    fn finish(self, target: &ArrowType) -> Result<ArrayRef, KrishivError> {
        let array: ArrayRef = match self {
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::I8(mut b) => Arc::new(b.finish()),
            Self::I16(mut b) => Arc::new(b.finish()),
            Self::I32(mut b) => Arc::new(b.finish()),
            Self::I64(mut b) => Arc::new(b.finish()),
            Self::F32(mut b) => Arc::new(b.finish()),
            Self::F64(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b, p, s) => {
                let array =
                    b.finish()
                        .with_precision_and_scale(p, s)
                        .map_err(|e| InternalError {
                            message: format!("a decimal column past decimal({p},{s}): {e}"),
                        })?;
                Arc::new(array)
            }
            Self::Str(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Time(mut b) => Arc::new(b.finish()),
            Self::Timestamp { mut builder, ntz } => {
                let mut array = builder.finish();
                if !ntz {
                    array = array.with_timezone("UTC");
                }
                Arc::new(array)
            }
            Self::TimestampNanos {
                mut builder, zone, ..
            } => Arc::new(builder.finish().with_timezone_opt(zone)),
            Self::YearMonth { mut builder, .. } => Arc::new(builder.finish()),
            Self::DayTime { mut builder, .. } => Arc::new(builder.finish()),
            Self::Calendar(mut b) => b.finish(),
        };
        if array.data_type() != target {
            return Err(InternalError {
                message: format!("a {} column for {target}", array.data_type()),
            }
            .into());
        }
        Ok(array)
    }
}

/// The length of a builder's column.
fn len_of<B: ArrayBuilder>(builder: &B) -> Result<i32, Fault> {
    i32::try_from(builder.len())
        .map_err(|_| internal("a JSON builder length past the 32-bit offset limit".to_owned()))
}

/// A builder for one Arrow type.
enum Builder {
    /// A `NULL` column (for a `void` schema).
    Null {
        /// Rows appended.
        len: usize,
    },
    /// A scalar column.
    Scalar(Scalar),
    /// A list column: `offsets` has one more entry than rows, and `valid`
    /// holds one entry per row.
    List {
        /// The list field (names the element).
        field: FieldRef,
        /// The row offsets into `values`.
        offsets: Vec<i32>,
        /// The elements.
        values: Box<Builder>,
        /// One per row.
        valid: Vec<bool>,
    },
    /// A map column.
    Map {
        /// The entries field.
        field: FieldRef,
        /// The row offsets into `keys`/`values`.
        offsets: Vec<i32>,
        /// The keys.
        keys: Box<Builder>,
        /// The values.
        values: Box<Builder>,
        /// One per row.
        valid: Vec<bool>,
    },
    /// A struct column.
    Struct {
        /// The struct fields.
        fields: Fields,
        /// One builder per field.
        children: Vec<Builder>,
        /// One per row.
        valid: Vec<bool>,
    },
}

impl Builder {
    /// A builder reading a field of `field`'s type: the Arrow carrier of an
    /// interval has no fields, so they come from the field's tag.
    fn for_field(field: &Field) -> Result<Self, KrishivError> {
        Ok(match SparkType::from_arrow_field(field) {
            Ok(SparkType::YearMonthInterval { start, end }) => Self::year_month(start, end),
            Ok(SparkType::DayTimeInterval { start, end }) => Self::day_time(start, end),
            Ok(
                SparkType::TimestampNanos { precision }
                | SparkType::TimestampNtzNanos { precision },
            ) => Self::timestamp_nanos(field.data_type(), precision),
            _ => return Self::for_type(field.data_type()),
        })
    }

    /// A builder reading a nanosecond timestamp of `precision` digits into `target`'s carrier.
    fn timestamp_nanos(target: &ArrowType, precision: u8) -> Self {
        let zone = match target {
            ArrowType::Timestamp(_, zone) => zone.clone(),
            _ => None,
        };
        Self::Scalar(Scalar::TimestampNanos {
            builder: TimestampNanosecondBuilder::new(),
            zone,
            precision,
        })
    }

    /// A builder reading a year-month interval.
    fn year_month(start: YearMonthField, end: YearMonthField) -> Self {
        Self::Scalar(Scalar::YearMonth {
            builder: IntervalYearMonthBuilder::new(),
            start,
            end,
        })
    }

    /// A builder reading a day-time interval.
    fn day_time(start: DayTimeField, end: DayTimeField) -> Self {
        Self::Scalar(Scalar::DayTime {
            builder: DurationMicrosecondBuilder::new(),
            start,
            end,
        })
    }

    /// A builder reading `target`.
    fn for_type(target: &ArrowType) -> Result<Self, KrishivError> {
        Ok(match target {
            ArrowType::Null => Self::Null { len: 0 },
            ArrowType::Boolean => Self::Scalar(Scalar::Bool(BooleanBuilder::new())),
            ArrowType::Int8 => Self::Scalar(Scalar::I8(Int8Builder::new())),
            ArrowType::Int16 => Self::Scalar(Scalar::I16(Int16Builder::new())),
            ArrowType::Int32 => Self::Scalar(Scalar::I32(Int32Builder::new())),
            ArrowType::Int64 => Self::Scalar(Scalar::I64(Int64Builder::new())),
            ArrowType::Float32 => Self::Scalar(Scalar::F32(Float32Builder::new())),
            ArrowType::Float64 => Self::Scalar(Scalar::F64(Float64Builder::new())),
            ArrowType::Decimal128(p, s) => {
                Self::Scalar(Scalar::Decimal(Decimal128Builder::new(), *p, *s))
            }
            ArrowType::Utf8View | ArrowType::Utf8 | ArrowType::LargeUtf8 => {
                Self::Scalar(Scalar::Str(StringViewBuilder::new()))
            }
            ArrowType::BinaryView | ArrowType::Binary | ArrowType::LargeBinary => {
                Self::Scalar(Scalar::Binary(BinaryViewBuilder::new()))
            }
            ArrowType::Date32 => Self::Scalar(Scalar::Date(Date32Builder::new())),
            ArrowType::Time64(arrow_schema::TimeUnit::Nanosecond) => {
                Self::Scalar(Scalar::Time(Time64NanosecondBuilder::new()))
            }
            ArrowType::Timestamp(TimeUnit::Nanosecond, _) => Self::timestamp_nanos(target, 9),
            ArrowType::Timestamp(_, tz) => Self::Scalar(Scalar::Timestamp {
                builder: TimestampMicrosecondBuilder::new(),
                ntz: tz.is_none(),
            }),
            ArrowType::Interval(IntervalUnit::YearMonth) => {
                Self::year_month(YearMonthField::Year, YearMonthField::Month)
            }
            ArrowType::Duration(TimeUnit::Microsecond) => {
                Self::day_time(DayTimeField::Day, DayTimeField::Second)
            }
            t if krishiv_types::arrow::is_calendar_struct(t) => Self::Scalar(Scalar::Calendar(
                krishiv_types::calendar::CalendarBuilder::new(),
            )),
            ArrowType::List(field) => Self::List {
                field: Arc::clone(field),
                offsets: vec![0],
                values: Box::new(Self::for_field(field)?),
                valid: Vec::new(),
            },
            ArrowType::LargeList(_) => {
                return Err(InternalError {
                    message: "a JSON value for a large list (from_json builds lists)".to_owned(),
                }
                .into());
            }
            ArrowType::Map(field, _) => {
                let (keys, values) = match field.data_type() {
                    ArrowType::Struct(entries) if entries.len() == 2 => {
                        (Self::for_field(&entries[0])?, Self::for_field(&entries[1])?)
                    }
                    other => {
                        return Err(InternalError {
                            message: format!("a map value with entries {other}"),
                        }
                        .into());
                    }
                };
                Self::Map {
                    field: Arc::clone(field),
                    offsets: vec![0],
                    keys: Box::new(keys),
                    values: Box::new(values),
                    valid: Vec::new(),
                }
            }
            ArrowType::Struct(fields) => Self::Struct {
                children: fields
                    .iter()
                    .map(|f| Self::for_field(f))
                    .collect::<Result<Vec<_>, _>>()?,
                fields: fields.clone(),
                valid: Vec::new(),
            },
            other => {
                return Err(InternalError {
                    message: format!("a JSON value for Arrow type {other}"),
                }
                .into());
            }
        })
    }

    /// The number of values appended: the elements of a list, the
    /// entries of a map, the rows of anything else.
    fn len_total(&self) -> Result<i32, Fault> {
        match self {
            Self::Null { len } => i32::try_from(*len).map_err(|_| {
                internal("a JSON null column past the 32-bit offset limit".to_owned())
            }),
            Self::List { valid, .. } | Self::Map { valid, .. } | Self::Struct { valid, .. } => {
                i32::try_from(valid.len()).map_err(|_| {
                    internal("a JSON nested column past the 32-bit offset limit".to_owned())
                })
            }
            Self::Scalar(scalar) => match scalar {
                Scalar::Bool(b) => len_of(b),
                Scalar::I8(b) => len_of(b),
                Scalar::I16(b) => len_of(b),
                Scalar::I32(b) => len_of(b),
                Scalar::I64(b) => len_of(b),
                Scalar::F32(b) => len_of(b),
                Scalar::F64(b) => len_of(b),
                Scalar::Decimal(b, _, _) => len_of(b),
                Scalar::Str(b) => len_of(b),
                Scalar::Binary(b) => len_of(b),
                Scalar::Date(b) => len_of(b),
                Scalar::Time(b) => len_of(b),
                Scalar::Timestamp { builder, .. } => len_of(builder),
                Scalar::TimestampNanos { builder, .. } => len_of(builder),
                Scalar::YearMonth { builder, .. } => len_of(builder),
                Scalar::DayTime { builder, .. } => len_of(builder),
                Scalar::Calendar(b) => i32::try_from(b.len()).map_err(|_| {
                    internal("a JSON builder length past the 32-bit offset limit".to_owned())
                }),
            },
        }
    }

    /// Appends a SQL `NULL`.
    fn append_null(&mut self) -> Result<(), Fault> {
        match self {
            Self::Null { len } => {
                *len = len.saturating_add(1);
                Ok(())
            }
            Self::Scalar(scalar) => {
                scalar.append_null();
                Ok(())
            }
            Self::List { offsets, valid, .. } | Self::Map { offsets, valid, .. } => {
                let last = offsets.last().copied().ok_or_else(|| {
                    internal("a JSON list or map without a base offset".to_owned())
                })?;
                offsets.push(last);
                valid.push(false);
                Ok(())
            }
            Self::Struct {
                children, valid, ..
            } => {
                for child in children.iter_mut() {
                    child.append_null()?;
                }
                valid.push(false);
                Ok(())
            }
        }
    }

    /// Marks the open list, map or struct row valid (`valid = true`) or
    /// `NULL` (`valid = false`).
    fn set_valid(&mut self, valid: bool) {
        match self {
            Self::Null { .. } | Self::Scalar(_) => {}
            Self::List { valid: v, .. }
            | Self::Map { valid: v, .. }
            | Self::Struct { valid: v, .. } => {
                v.push(valid);
            }
        }
    }

    /// Finishes the column, which must have `target`'s type.
    fn finish(self, target: &ArrowType) -> Result<ArrayRef, KrishivError> {
        match self {
            Self::Null { len } => {
                if !matches!(target, ArrowType::Null) {
                    return Err(InternalError {
                        message: format!("a null column for {target}"),
                    }
                    .into());
                }
                Ok(Arc::new(NullArray::new(len)))
            }
            Self::Scalar(scalar) => scalar.finish(target),
            Self::List {
                field,
                offsets,
                values,
                valid,
            } => {
                let values = values.finish(field.data_type())?;
                let array = arrow_array::ListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    values,
                    nulls(valid),
                )
                .map_err(|e| InternalError {
                    message: e.to_string(),
                })?;
                check_type(Arc::new(array), target)
            }
            Self::Map {
                field,
                offsets,
                keys,
                values,
                valid,
            } => {
                let (entries_fields, key_type, value_type) = match field.data_type() {
                    ArrowType::Struct(entries) if entries.len() == 2 => (
                        entries.clone(),
                        entries[0].data_type(),
                        entries[1].data_type(),
                    ),
                    other => {
                        return Err(InternalError {
                            message: format!("a map value with entries {other}"),
                        }
                        .into());
                    }
                };
                let keys = keys.finish(key_type)?;
                let values = values.finish(value_type)?;
                let entries =
                    arrow_array::StructArray::try_new(entries_fields, vec![keys, values], None)
                        .map_err(|e| InternalError {
                            message: e.to_string(),
                        })?;
                let array = arrow_array::MapArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    entries,
                    nulls(valid),
                    false,
                )
                .map_err(|e| InternalError {
                    message: e.to_string(),
                })?;
                check_type(Arc::new(array), target)
            }
            Self::Struct {
                fields,
                children,
                valid,
            } => {
                let arrays = fields
                    .iter()
                    .zip(children)
                    .map(|(f, child)| child.finish(f.data_type()))
                    .collect::<Result<Vec<_>, _>>()?;
                let array = arrow_array::StructArray::try_new(fields, arrays, nulls(valid))
                    .map_err(|e| InternalError {
                        message: e.to_string(),
                    })?;
                check_type(Arc::new(array), target)
            }
        }
    }
}

/// The null buffer for `valid` (`None` when every row is valid).
fn nulls(valid: Vec<bool>) -> Option<NullBuffer> {
    if valid.iter().all(|v| *v) {
        None
    } else {
        Some(NullBuffer::from(valid))
    }
}

/// Checks a finished array against its target type.
fn check_type(array: ArrayRef, target: &ArrowType) -> Result<ArrayRef, KrishivError> {
    if array.data_type() != target {
        return Err(InternalError {
            message: format!("a {} column for {target}", array.data_type()),
        }
        .into());
    }
    Ok(array)
}
