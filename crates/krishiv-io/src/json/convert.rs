// SPDX-License-Identifier: Apache-2.0
//! Scalar values of JSON records as typed columns: Spark's `JacksonParser`
//! value conversions for the scalar types, over the CSV column builders
//! (structs, arrays and maps are `super::nested`).

use std::fmt::Write as _;

use arrow_schema::Field;
use krishiv_common::error::KrishivError;
use krishiv_kernels::json::push_json_number;
use krishiv_kernels::text::{
    java_parse_decimal, java_parse_double, java_parse_float, java_parse_integral,
};

use super::decode::{JVal, Lone};
use super::nested::{Fail, Shape};
use crate::csv::convert::{Kind, Val, interval_of_text};
use crate::error::unsupported;
use crate::text::{Datetimes, Parsed, cast_invalid_input, spark_type_name, sql_text};
use krishiv_common::error::{
    CannotParseJsonField, EmptyJsonFieldValue, MalformedRecordInParsingCannotParseStringAsDatatype,
};

/// The Spark type of a scalar column, as the JSON reader handles it:
/// exactly the CSV kinds (scalars and binary).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` naming the column's type.
pub(crate) fn kind_of(f: &Field) -> Result<Kind, KrishivError> {
    Kind::of_field(f).map_err(|_| {
        unsupported(format!(
            "the JSON data source with a column of type {}",
            spark_type_name(f.data_type())
        ))
    })
}

/// How a string column reads a value that is neither a string nor null
/// (Spark 4.3.0, run: `2026-12-02-s4-r-3-json-text-probe.scala`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NonString {
    /// Its text as written.
    Exact,
    /// Jackson's text of it (an `encoding` is named, or
    /// [`JsonOptions::exact_strings`](super::options::JsonOptions) is off).
    Compact,
    /// Not at all: the value is malformed (a UTF-16 or UTF-32 file that was
    /// detected, where Spark cannot take the text from the file's bytes).
    Malformed,
}

/// Converts the fields of records.
pub(crate) struct JsonConverter<'a> {
    pub dt: &'a Datetimes,
    /// `allowNonNumericNumbers`: `"NaN"`, `"Infinity"` and the like read as
    /// floating point values.
    pub non_numeric: bool,
    /// How a string column reads what is not a string.
    pub text: NonString,
    /// Member names are keyed ([`super::options::Syntax::keyed_names`]).
    pub keyed_names: bool,
    /// Set when a map caught `timeParserPolicy=EXCEPTION`'s upgrade error
    /// from inside a struct or list value: Spark's parser stays there, so
    /// the decoder reads the record again with `super::moved`.
    pub moved: std::cell::Cell<bool>,
    /// Values that do not convert are rescued, so a repeated struct member
    /// that fails does not leave its earlier value in the column.
    pub rescuing: bool,
}

/// The texts a datetime parse of the string `s` reads (`pat`: its text for a
/// user's pattern when it holds a lone surrogate).
fn parsed<'a>(s: &'a str, lone: &'a Option<Box<Lone>>) -> Parsed<'a> {
    Parsed {
        text: s,
        pattern: lone.as_ref().map_or(s, |l| &l.pattern),
    }
}

/// Jackson's token type of a value, for conversion errors.
fn token_type(v: &JVal) -> &'static str {
    match v {
        JVal::Null => "VALUE_NULL",
        JVal::Bool(true) => "VALUE_TRUE",
        JVal::Bool(false) => "VALUE_FALSE",
        JVal::Num(_, false) => "VALUE_NUMBER_INT",
        JVal::Num(_, true) => "VALUE_NUMBER_FLOAT",
        JVal::Str(_, _) | JVal::Broken(_) => "VALUE_STRING",
        JVal::Object(..) => "START_OBJECT",
        JVal::Array(..) => "START_ARRAY",
    }
}

impl JsonConverter<'_> {
    /// `v` (absent when the field is missing) as a value of `kind` for the
    /// field `name` (`None` in an array) of type `target` (Spark's SQL name), in a record whose
    /// text is `record`. Spark's `JacksonParser.makeConverter`: each type reads only
    /// its own JSON tokens (a boolean only `true`/`false`, an integer only an
    /// integral number, a float a number or a non-numeric string, a date,
    /// timestamp, binary or interval only a string), and a string column
    /// reads any value, a non-string one as `NonString` says.
    ///
    /// # Errors
    /// [`Fail::Whole`] for a value that does not read as the type, with the
    /// [`Cause`] when Spark's error has a class; [`Fail::Fatal`] for a
    /// conversion that cannot be done at all (a region time zone).
    pub(crate) fn convert<'r>(
        &self,
        kind: &Kind,
        name: Option<&'r str>,
        target: &'r str,
        v: Option<&'r JVal>,
        record: &str,
    ) -> Result<Val, Fail<'r>> {
        let Some(v) = v else {
            return Ok(Val::Null);
        };
        let bad = || Fail::Whole(None);
        let caused = |cause| Fail::Whole(Some(cause));
        Ok(match (kind, v) {
            (_, JVal::Null) | (Kind::Null, _) => Val::Null,
            (Kind::Str, JVal::Str(s, _)) => Val::Text(s.clone()),
            (Kind::Str, JVal::Broken(_)) => return Err(bad()),
            (Kind::Str, _) if self.text == NonString::Malformed => return Err(bad()),
            (Kind::Str, _) if self.text == NonString::Compact => {
                let mut text = String::new();
                push_compact(v, self.keyed_names, &mut text);
                Val::Text(text)
            }
            (Kind::Str, JVal::Bool(b)) => Val::Text(b.to_string()),
            (Kind::Str, JVal::Num(t, _)) => Val::Text(t.clone()),
            (Kind::Str, JVal::Object(_, span) | JVal::Array(_, span)) => {
                Val::Text(span.text(record).to_owned())
            }
            (Kind::Bin, JVal::Str(s, _)) => Val::Bytes(decode_base64(s).ok_or_else(bad)?),
            (Kind::Bool, JVal::Bool(b)) => Val::Bool(*b),
            (Kind::Int(bits), JVal::Num(t, false)) => {
                Val::I64(java_parse_integral(t, *bits).ok_or_else(bad)?)
            }
            (Kind::F32, JVal::Num(t, _)) => {
                Val::F32(java_parse_float(java_number(t)).ok_or_else(bad)?)
            }
            (Kind::F64, JVal::Num(t, _)) => {
                Val::F64(java_parse_double(java_number(t)).ok_or_else(bad)?)
            }
            (Kind::F32, JVal::Str(s, _)) if !s.is_empty() => {
                let v = self
                    .non_numeric_value(s)
                    .ok_or_else(|| caused(Cause::NotAFloat(name, s, "FloatType")))?;
                // NaN or an infinity: the same value as a float.
                Val::F32(if v.is_nan() {
                    f32::NAN
                } else if v > 0.0 {
                    f32::INFINITY
                } else {
                    f32::NEG_INFINITY
                })
            }
            (Kind::F64, JVal::Str(s, _)) if !s.is_empty() => Val::F64(
                self.non_numeric_value(s)
                    .ok_or_else(|| caused(Cause::NotAFloat(name, s, "DoubleType")))?,
            ),
            (Kind::Decimal(p, sc), JVal::Num(t, _)) => {
                let sc = u8::try_from(*sc).map_err(|_| bad())?;
                Val::I128(java_parse_decimal(t, *p, sc).ok_or_else(bad)?)
            }
            (Kind::Decimal(p, sc), JVal::Str(s, _)) if !s.is_empty() => {
                let sc = u8::try_from(*sc).map_err(|_| bad())?;
                Val::I128(java_parse_decimal(s, *p, sc).ok_or_else(bad)?)
            }
            (Kind::Date, JVal::Str(s, pat)) if !s.is_empty() => {
                Val::I64(i64::from(self.dt.parse_date(parsed(s, pat))?.ok_or_else(
                    || not_a_datetime(self.dt.default_date(), s, target),
                )?))
            }
            (Kind::Timestamp, JVal::Str(s, pat)) if !s.is_empty() => Val::I64(
                self.dt
                    .parse_timestamp(parsed(s, pat))?
                    .ok_or_else(|| not_a_datetime(self.dt.default_timestamp(), s, target))?,
            ),
            // An integral number is seconds since the epoch (Spark's
            // `getLongValue * 1000000L` wraps on overflow).
            (Kind::Timestamp, JVal::Num(t, false)) => Val::I64(
                java_parse_integral(t, 64)
                    .ok_or_else(bad)?
                    .wrapping_mul(1_000_000),
            ),
            (Kind::TimestampNtz, JVal::Str(s, pat)) if !s.is_empty() => {
                Val::I64(self.dt.parse_ntz(parsed(s, pat))?.ok_or_else(bad)?)
            }
            // Only a string: the nanosecond types take no epoch-seconds number (Spark 4.3).
            (Kind::TimestampNanos(p), JVal::Str(s, pat)) if !s.is_empty() => Val::I64(
                self.dt
                    .parse_timestamp_nanos(parsed(s, pat), *p)?
                    .ok_or_else(bad)?,
            ),
            (Kind::TimestampNtzNanos(p), JVal::Str(s, pat)) if !s.is_empty() => Val::I64(
                self.dt
                    .parse_ntz_nanos(parsed(s, pat), *p)?
                    .ok_or_else(bad)?,
            ),
            // A `TIME` reads only a string, as `CAST(text AS TIME)` (Spark 4.3.0).
            (Kind::Time, JVal::Str(s, pat)) if !s.is_empty() => {
                Val::I64(self.dt.parse_time(parsed(s, pat))?.ok_or_else(bad)?)
            }
            (Kind::YearMonth(..) | Kind::DayTime(..), JVal::Str(s, _)) => {
                interval_of_text(kind, s)?
            }
            _ => return Err(caused(Cause::Token(name, target, v))),
        })
    }

    /// A non-numeric floating point string (`allowNonNumericNumbers`).
    fn non_numeric_value(&self, s: &str) -> Option<f64> {
        if !self.non_numeric {
            return None;
        }
        match s {
            "NaN" => Some(f64::NAN),
            "+INF" | "+Infinity" | "Infinity" => Some(f64::INFINITY),
            "-INF" | "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        }
    }
}

/// Why a value did not read, as a part of the record. A record may hold
/// one failed value per few bytes, and only the first failure's error is
/// shown (`mode=FAILFAST`): its texts are copied then ([`Cause::error`]), as
/// Spark's `BadRecordException` takes the record's text when it is asked for.
#[derive(Debug)]
pub(crate) enum Cause<'r> {
    /// The member (`None` in an array) has a JSON token the type (its SQL
    /// name) does not read.
    Token(Option<&'r str>, &'r str, &'r JVal),
    /// The same for a struct, array or map.
    Nested(Option<&'r str>, &'r Shape, &'r JVal),
    /// The member's string is not a float of the type (Spark's
    /// `StringAsDataTypeException`, raised as is in FAILFAST).
    NotAFloat(Option<&'r str>, &'r str, &'static str),
    /// A string the default grammar does not read as the type.
    Cast(&'r str, &'r str),
    /// Another conversion's error.
    Raised(Box<KrishivError>),
}

impl Cause<'_> {
    /// The error Spark raises, for a record whose text is `record`.
    pub(crate) fn error(self, record: &str) -> KrishivError {
        #[cfg(test)]
        BUILT.with(|n| n.set(n.get() + 1));
        match self {
            Self::Token(name, target, v) => wrong_token(name, target, v),
            Self::Nested(name, shape, v) => wrong_token(name, &shape.sql(), v),
            Self::NotAFloat(name, s, target) => not_a_float(record, name, s, target),
            Self::Cast(s, target) => cast_invalid_input(s, target),
            Self::Raised(e) => *e,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// How many errors [`Cause::error`] built on this thread.
    pub(super) static BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The error of a value whose JSON token the type `target` (its SQL name)
/// does not read: an empty string is not a value of a non-string type.
fn wrong_token(name: Option<&str>, target: &str, v: &JVal) -> KrishivError {
    let data_type = format!("\"{target}\"");
    match v {
        JVal::Str(s, _) if s.is_empty() => EmptyJsonFieldValue { data_type }.into(),
        _ => CannotParseJsonField {
            // An array's element has no name.
            field_name: name.map_or_else(|| "NULL".to_owned(), sql_text),
            field_value: scalar_text(v),
            json_type: token_type(v).to_owned(),
            data_type,
        }
        .into(),
    }
}

/// A text that is not a date or timestamp: Spark's default grammar raises the
/// cast's error, a pattern Java's `DateTimeParseException` (no class).
fn not_a_datetime<'r>(default: bool, s: &'r str, target: &'r str) -> Fail<'r> {
    Fail::Whole(default.then_some(Cause::Cast(s, target)))
}

/// A string that is not a float for a float or double column (Spark's
/// `StringAsDataTypeException`, raised as is in FAILFAST).
fn not_a_float(record: &str, name: Option<&str>, s: &str, target: &str) -> KrishivError {
    MalformedRecordInParsingCannotParseStringAsDatatype {
        bad_record: record.to_owned(),
        fail_fast_mode: "FAILFAST".to_owned(),
        field_value: sql_text(s),
        // Spark fails with a null pointer for an array's element.
        field_name: name.map_or_else(
            || "NULL".to_owned(),
            |n| format!("`{}`", n.replace('`', "``")),
        ),
        target_type: target.to_owned(),
        input_type: "StringType".to_owned(),
    }
    .into()
}

/// A number token as Java's parsers read it: Jackson's `+INF` and `-INF` are
/// infinities.
fn java_number(t: &str) -> &str {
    match t {
        "+INF" => "Infinity",
        "-INF" => "-Infinity",
        t => t,
    }
}

/// Appends `v` as Jackson's generator writes it: no white space, numbers as
/// Java prints them, characters above U+FFFF escaped; member names are
/// keyed when `keyed`.
pub(super) fn push_compact(v: &JVal, keyed: bool, out: &mut String) {
    match v {
        JVal::Null | JVal::Broken(_) => out.push_str("null"),
        JVal::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        JVal::Num(t, is_float) => push_json_number(t, *is_float, out),
        JVal::Str(s, lone) => push_string(s, lone.as_ref().map_or(&[], |l| &l.units), false, out),
        JVal::Object(fields, ..) => {
            out.push('{');
            for (i, (name, v)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                push_string(name, &[], keyed, out);
                out.push(':');
                push_compact(v, keyed, out);
            }
            out.push('}');
        }
        JVal::Array(items, _) => {
            out.push('[');
            for (i, v) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                push_compact(v, keyed, out);
            }
            out.push(']');
        }
    }
}

/// Appends `s` to `out` as a JSON string.
pub(crate) fn push_json_string(s: &str, out: &mut String) {
    push_string(s, &[], false, out);
}

/// Appends `s` quoted, escaped as Jackson's generator does: the `?` at
/// each offset of `lone` is that lone surrogate, which it escapes too, and
/// so is each lone surrogate of a member name when `keyed_name`
/// ([`super::decode::lone_unit`]).
pub(super) fn push_string(s: &str, lone: &[(usize, u32)], keyed_name: bool, out: &mut String) {
    out.push('"');
    let mut lone = lone.iter().peekable();
    for (at, c) in s.char_indices() {
        let unit = lone
            .next_if(|(l, _)| *l == at)
            .map(|(_, u)| *u)
            .or_else(|| super::decode::lone_unit(c, keyed_name));
        if let Some(unit) = unit {
            let _ = write!(out, "\\u{unit:04X}");
            continue;
        }
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0'..' ' | '\u{10000}'.. => {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    let _ = write!(out, "\\u{unit:04X}");
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// A value as text, for conversion errors.
fn scalar_text(v: &JVal) -> String {
    match v {
        JVal::Null => "null".to_owned(),
        JVal::Broken(_) => String::new(),
        JVal::Bool(b) => b.to_string(),
        JVal::Num(t, _) => t.clone(),
        JVal::Str(s, _) => s.clone(),
        // Jackson stands on the opening bracket.
        JVal::Object(..) => "{".to_owned(),
        JVal::Array(..) => "[".to_owned(),
    }
}

/// The standard base64 alphabet.
///
/// Hand-rolled per ADR 0028 (prefer small own code over a new dependency):
/// standard base64 with padding, exactly as Spark writes binary JSON. The
/// edge cases a vetted implementation buys (padding only at the end, at most
/// two pad chars, length a multiple of four, no white space: JSON strings
/// carry none) are asserted in `super::tests::base64_edge_cases`.
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// `bytes` in standard base64 with padding, as Spark writes binary JSON.
pub(crate) fn encode_base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let mut n = 0_u32;
        for b in chunk {
            n = (n << 8) | u32::from(*b);
        }
        n <<= 8 * (3 - chunk.len());
        let chars = (chunk.len() + 1).min(4);
        for i in 0..4 {
            if i < chars {
                out.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Standard base64 with padding, as Spark reads binary JSON; `None` for
/// anything else (white space included: JSON strings carry none).
pub(crate) fn decode_base64(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(4) {
        return None;
    }
    let chunks: Vec<&[u8]> = s.as_bytes().chunks(4).collect();
    let mut out = Vec::with_capacity(s.len() / 4 * 3);
    for (i, chunk) in chunks.iter().enumerate() {
        let last = i + 1 == chunks.len();
        let mut n = 0_u32;
        let mut pad = 0;
        for b in *chunk {
            let v = match b {
                b'A'..=b'Z' => u32::from(b - b'A'),
                b'a'..=b'z' => u32::from(b - b'a') + 26,
                b'0'..=b'9' => u32::from(b - b'0') + 52,
                b'+' => 62,
                b'/' => 63,
                b'=' => {
                    pad += 1;
                    0
                }
                _ => return None,
            };
            // Padding only ends the input.
            if pad > 0 && *b != b'=' {
                return None;
            }
            n = (n << 6) | v;
        }
        if pad > 2 {
            return None;
        }
        // Padding only in the final quantum.
        if pad > 0 && !last {
            return None;
        }
        let bytes = n.to_be_bytes();
        out.extend_from_slice(&bytes[1..4 - pad]);
    }
    Some(out)
}
