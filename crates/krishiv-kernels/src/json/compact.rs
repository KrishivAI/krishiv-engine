// SPDX-License-Identifier: Apache-2.0
//! Compact JSON text of a value at the lexer cursor, and Jackson's number text (a `STRING` field over a
//! nested value or a number). Split from `read.rs`.

use std::borrow::Cow;

use super::parse::{Lexer, RawKey, Token, non_numeric_value};
use super::read::{Fault, Poison};
use crate::text::{java_double_string, java_parse_double};

/// One JSON value at the cursor as compact JSON text (for a `STRING`
/// field holding a nested value): numbers as [`push_json_number`] writes
/// them, booleans as written, strings re-quoted, arrays and objects without whitespace, `null` as
/// `null`. Past [`super::parse::MAX_JSON_DEPTH`] (Jackson's default, 1000)
/// is a conversion failure.
pub(super) fn render_compact_value(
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
pub(super) fn json_number_text(raw: &str, is_float: bool) -> Cow<'_, str> {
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
