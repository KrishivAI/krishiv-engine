// SPDX-License-Identifier: Apache-2.0
//! Query-text redaction from lexer tokens (ADR 0038 update).
//!
//! [`redact_sql`] walks the tokens (the lexer never fails, so broken text
//! is redacted too) and marks exactly:
//!
//! - in `OPTIONS (...)`, `WITH (...)` and `TBLPROPERTIES (...)` lists, the
//!   value of every key that [`is_sensitive_key`] classifies as secret,
//!   whatever its token kind (the rule of `OptionValue::from_user`), except
//!   a `secret('scope', 'key')` reference;
//! - in the same lists, every value when the statement is `USING` a source the engine does not
//!   know ([`is_engine_source`]): a connector's option values are all sensitive (ADR 0065);
//! - every value of a `WITH (...)` list of an `INSERT`, whose target may be a connector's table;
//! - anywhere, the credential parts of a URL in a string literal or a
//!   quoted identifier (`parquet.`s3://k:secret@b/p``), as `SecretUrl`
//!   splits them;
//! - the source of a function in another language (`CREATE FUNCTION ...
//!   LANGUAGE WASM AS $$...$$`): it can hold credentials, and a module is
//!   megabytes of base64;
//! - comments, which are free text, through the pattern `redact` (defence
//!   in depth only).
//!
//! Nothing else is guessed. The result is a [`RedactedSql`], the only form
//! of query text that sinks (EXPLAIN, profiles, history, `system.*`, error
//! contexts) accept.

use crate::providers::PROVIDER_CLASSES;
use std::ops::Range;

use krishiv_common::redact::{Mark, RedactedSql};
use krishiv_common::secret::{SecretUrl, UrlPart, is_sensitive_key};

use crate::lexer::{Sym, Token, TokenKind, is_keyword, tokenize, unescape_string, unquote_ident};

/// `sql` with its secrets replaced (see the module docs).
#[must_use]
pub fn redact_sql(sql: &str) -> RedactedSql {
    RedactedSql::from_marks_unchecked(sql, marks(sql, true))
}

/// The byte ranges of `sql` that [`redact_sql`] hides as secrets.
pub(crate) fn secret_ranges(sql: &str) -> Vec<Range<usize>> {
    marks(sql, false)
        .into_iter()
        .filter_map(|m| match m {
            Mark::Secret(r) => Some(r),
            Mark::FreeText(_) => None,
        })
        .collect()
}

/// What an option list is reading.
enum State {
    /// The key, parts so far, once per reading (see [`key_text`]).
    Key([String; 4]),
    /// The value of a key; `Some(start)` once a value token was seen.
    Value {
        sensitive: bool,
        start: Option<usize>,
        end: usize,
        reference: bool,
        /// Parentheses open inside a reference, and whether its call closed.
        calls: (usize, bool),
    },
}

/// Whether `name` is a data source of the engine itself, as `USING` and `format` write it. Any
/// other name may be a registered connector.
#[must_use]
pub fn is_engine_source(name: &str) -> bool {
    const SOURCES: &[&str] = &[
        "parquet",
        "csv",
        "json",
        "text",
        "orc",
        "avro",
        "binaryfile",
        "xml",
        "jdbc",
        "hive",
        "noop",
        "console",
        "rate",
        "rate-micro-batch",
        "delta",
        "iceberg",
        "kafka",
    ];
    let lower = name.to_lowercase();
    SOURCES.contains(&lower.as_str())
        || PROVIDER_CLASSES
            .iter()
            .any(|(class, _)| class.eq_ignore_ascii_case(name))
}

/// Whether some `USING name` of the statement names a source the engine does not know.
/// The name inside a `"…"` token.
fn unquote_double(raw: &str) -> String {
    raw.get(1..raw.len().saturating_sub(1))
        .unwrap_or_default()
        .replace("\"\"", "\"")
}

fn uses_foreign_source(sql: &str, code: &[&Token]) -> bool {
    let part = |t: &Token| match t.kind {
        TokenKind::Word => Some(t.span.text(sql).to_owned()),
        TokenKind::QuotedIdent => Some(unquote_ident(t.span.text(sql))),
        // `USING "probe"` under doubleQuotedIdentifiers.
        TokenKind::DoubleQuoted => Some(unquote_double(t.span.text(sql))),
        _ => None,
    };
    code.iter().enumerate().any(|(i, t)| {
        if t.kind != TokenKind::Word || !is_keyword(t.span.text(sql), "USING") {
            return false;
        }
        let mut rest = code.iter().skip(i + 1);
        let Some(mut name) = rest.next().and_then(|t| part(t)) else {
            return false;
        };
        while rest
            .next()
            .is_some_and(|t| t.kind == TokenKind::Sym(Sym::Dot))
        {
            let Some(next) = rest.next().and_then(|t| part(t)) else {
                break;
            };
            name.push('.');
            name.push_str(&next);
        }
        !is_engine_source(&name)
    })
}

/// The secrets and free text of `sql`. `in_text` also marks what only the statement's text hides: an
/// error that repeats a key of an `INSERT ... WITH` list keeps its parameters.
fn marks(sql: &str, in_text: bool) -> Vec<Mark> {
    let toks: Vec<Token> = tokenize(sql);
    let mut marks = Vec::new();
    let code: Vec<&Token> = toks
        .iter()
        .filter(|t| {
            let comment = matches!(t.kind, TokenKind::Comment | TokenKind::UnclosedComment);
            if comment {
                marks.push(Mark::FreeText(t.span.range()));
            }
            !comment
        })
        .collect();
    let text = |t: &Token| t.span.text(sql);
    for t in &code {
        url_marks(sql, t, &mut marks);
    }
    set_value(sql, &code, &mut marks);
    aes_key_marks(sql, &code, &mut marks);
    let all = uses_foreign_source(sql, &code);
    function_source_marks(sql, &code, &mut marks);
    let mut depth = 0_usize;
    // The depth of the option list being read, and what it is reading.
    let mut list: Option<usize> = None;
    // `INSERT INTO t WITH (...)` names no source: the table may be a connector's, so its values are
    // hidden too. `every` says so for the list being read.
    let mut insert = false;
    let mut every = false;
    let mut state = State::Key(Default::default());
    let finish = |state: &State, marks: &mut Vec<Mark>| {
        if let State::Value {
            sensitive: true,
            start: Some(start),
            end,
            reference: false,
            ..
        } = *state
        {
            marks.push(Mark::Secret(start..end));
        }
    };
    for (i, t) in code.iter().enumerate() {
        let at_list = list == Some(depth);
        insert |= t.kind == TokenKind::Word && is_keyword(text(t), "INSERT");
        match t.kind {
            TokenKind::Sym(Sym::LParen) => {
                let opener = i
                    .checked_sub(1)
                    .and_then(|j| code.get(j))
                    .filter(|p| p.kind == TokenKind::Word)
                    .is_some_and(|p| {
                        ["OPTIONS", "WITH", "TBLPROPERTIES"]
                            .iter()
                            .any(|k| is_keyword(text(p), k))
                    });
                depth += 1;
                if list.is_none() && opener {
                    list = Some(depth);
                    every = in_text
                        && insert
                        && i.checked_sub(1)
                            .and_then(|j| code.get(j))
                            .is_some_and(|p| is_keyword(text(p), "WITH"));
                    state = State::Key(Default::default());
                    continue;
                }
            }
            TokenKind::Sym(Sym::RParen) if at_list => {
                finish(&state, &mut marks);
                list = None;
                depth = depth.saturating_sub(1);
                continue;
            }
            TokenKind::Sym(Sym::RParen) => depth = depth.saturating_sub(1),
            TokenKind::Sym(Sym::Comma) if at_list => {
                finish(&state, &mut marks);
                state = State::Key(Default::default());
                continue;
            }
            _ => {}
        }
        if list.is_none() {
            continue;
        }
        let key_part = matches!(t.kind, TokenKind::Word | TokenKind::QuotedIdent)
            || t.kind.is_string_like()
            || t.kind == TokenKind::Sym(Sym::Dot);
        match &mut state {
            State::Key(key) if at_list && t.kind == TokenKind::Sym(Sym::Eq) => {
                state = State::Value {
                    sensitive: all || every || sensitive(&key[..]),
                    start: None,
                    end: 0,
                    reference: false,
                    calls: (0, false),
                };
            }
            State::Key(key) if at_list && key_part && !value_starts(&code, i, &key[0]) => {
                for (k, part) in key.iter_mut().zip(key_text(sql, t)) {
                    k.push_str(&part);
                }
            }
            State::Key(key) if at_list => {
                // A value written without `=`.
                state = State::Value {
                    sensitive: all || every || sensitive(&key[..]),
                    start: Some(t.span.start),
                    end: t.span.end,
                    reference: is_reference(sql, &code, i),
                    calls: (0, false),
                };
            }
            State::Value {
                start,
                end,
                reference,
                calls,
                ..
            } => {
                if start.is_none() {
                    *start = Some(t.span.start);
                    *reference = at_list && is_reference(sql, &code, i);
                } else if *reference {
                    // Only the bare call is a reference: text after its
                    // closing parenthesis (`secret(..) || 'x'`) is a value.
                    if calls.1 {
                        *reference = false;
                    } else if t.kind == TokenKind::Sym(Sym::LParen) {
                        calls.0 += 1;
                    } else if t.kind == TokenKind::Sym(Sym::RParen) {
                        calls.0 = calls.0.saturating_sub(1);
                        calls.1 = calls.0 == 0;
                    }
                }
                *end = t.span.end;
            }
            State::Key(_) => {}
        }
    }
    // An unterminated list: its last value runs to the end.
    finish(&state, &mut marks);
    marks
}

/// The argument list of `aes_encrypt`, `aes_decrypt` and `try_aes_decrypt`
/// calls, wherever they stand: a key is a secret in the error context as
/// much as in the error message. The whole list is masked, found by
/// matching parentheses alone, so no reading of commas, `<`/`>` or named
/// arguments (`key => ...`) can expose the key; one pass is linear in the
/// call. An unterminated call is marked to the end (fail-safe).
fn aes_key_marks(sql: &str, code: &[&Token], marks: &mut Vec<Mark>) {
    // Tokens before this index sit inside an AES call already masked as a
    // whole: an enclosing call covers its nested ones, so each token is
    // scanned once however deep the calls nest.
    let mut covered = 0_usize;
    for (i, t) in code.iter().enumerate() {
        if i < covered
            || !matches!(
                t.kind,
                TokenKind::Word | TokenKind::QuotedIdent | TokenKind::DoubleQuoted
            )
        {
            continue;
        }
        let name = if t.kind == TokenKind::QuotedIdent {
            unquote_ident(t.span.text(sql))
        } else if t.kind == TokenKind::DoubleQuoted {
            // `"aes_encrypt"(...)` under doubleQuotedIdentifiers.
            unquote_double(t.span.text(sql))
        } else {
            t.span.text(sql).to_owned()
        };
        let aes = ["aes_encrypt", "aes_decrypt", "try_aes_decrypt"]
            .iter()
            .any(|f| name.eq_ignore_ascii_case(f));
        if !aes
            || code
                .get(i + 1)
                .is_none_or(|n| n.kind != TokenKind::Sym(Sym::LParen))
        {
            continue;
        }
        let mut depth = 0_usize;
        let mut range: Option<(usize, usize)> = None;
        covered = code.len();
        for (j, u) in code.iter().enumerate().skip(i + 2) {
            match u.kind {
                TokenKind::Sym(Sym::RParen) if depth == 0 => {
                    covered = j + 1;
                    break;
                }
                TokenKind::Sym(Sym::RParen) => depth -= 1,
                TokenKind::Sym(Sym::LParen) => depth += 1,
                _ => {}
            }
            let r = range.get_or_insert((u.span.start, u.span.end));
            r.1 = u.span.end;
        }
        if let Some((a, b)) = range {
            marks.push(Mark::Secret(a..b));
        }
    }
}

/// The source in `CREATE ... FUNCTION ... LANGUAGE <not SQL> ... AS <string>`:
/// from the string to the end of the text (fail-safe, as in [`set_value`]: a
/// source that itself holds its closing `$$` goes on past the token).
fn function_source_marks(sql: &str, code: &[&Token], marks: &mut Vec<Mark>) {
    let word = |t: &Token, k: &str| t.kind == TokenKind::Word && is_keyword(t.span.text(sql), k);
    for stmt in code.split(|t| t.kind == TokenKind::Sym(Sym::Semi)) {
        let mut wanted = ["CREATE", "FUNCTION", "LANGUAGE"].iter().peekable();
        for pair in stmt.windows(2) {
            let (t, next) = (pair[0], pair[1]);
            match wanted.peek() {
                // `LANGUAGE SQL` is not another language; a parameter may be named `language`.
                Some(&&"LANGUAGE") if word(t, "LANGUAGE") && word(next, "SQL") => {}
                Some(k) if word(t, k) => {
                    wanted.next();
                }
                None if word(t, "AS") && next.kind.is_string_like() => {
                    marks.push(Mark::Secret(next.span.start..sql.len()));
                    return;
                }
                _ => {}
            }
        }
    }
}

/// `SET key = value` with a sensitive key: the value (raw text to the end
/// of the statement) is a secret. Every `;`-separated statement is read on
/// its own, so `SET a = 1; SET password = x` hides the second value too.
fn set_value(sql: &str, code: &[&Token], marks: &mut Vec<Mark>) {
    // A secret value is redacted to the end of the text (fail-safe).
    let end = code
        .iter()
        .rposition(|t| t.kind != TokenKind::Sym(Sym::Semi))
        .map_or(sql.len(), |j| code[j].span.end);
    for stmt in code.split(|t| t.kind == TokenKind::Sym(Sym::Semi)) {
        set_statement(sql, stmt, end, marks);
    }
}

/// One statement's `SET key = value` (see [`set_value`]).
fn set_statement(sql: &str, code: &[&Token], end: usize, marks: &mut Vec<Mark>) {
    let Some(first) = code.first() else {
        return;
    };
    if first.kind != TokenKind::Word || !is_keyword(first.span.text(sql), "SET") {
        return;
    }
    // The key and its `=` belong to the first statement: a later statement's
    // `=` (`SET password x; SELECT 1 = 1`) must not move the value range.
    let stmt = code
        .iter()
        .position(|t| t.kind == TokenKind::Sym(Sym::Semi))
        .unwrap_or(code.len());
    let eq = code[..stmt]
        .iter()
        .position(|t| t.kind == TokenKind::Sym(Sym::Eq));
    // Without `=` (`SET password x`) the value starts where a complete key
    // ends; Spark reads the text as a key lookup, but it is still logged. An
    // `=` after such a point belongs to the value (`SET password abc==`), so
    // the bare reading wins whenever it starts before the `=`.
    let bare = |upto: usize| {
        let mut key = String::new();
        for i in 1..upto {
            if value_starts(code, i, &key) {
                return Some((i - 1, i));
            }
            key.push_str(&key_text(sql, code[i])[0]);
        }
        None
    };
    let (eq, key_end) = match eq {
        Some(e) => bare(e).unwrap_or((e, e)),
        None => bare(stmt).unwrap_or((code.len(), stmt)),
    };
    let mut key: [String; 4] = Default::default();
    for t in &code[1..key_end.min(stmt)] {
        for (k, part) in key.iter_mut().zip(key_text(sql, t)) {
            k.push_str(&part);
        }
    }
    // A statement that ends at the `=` (`SET password = ;x`) has its value in
    // the next statement's text: start right after the `=`.
    let start = code
        .get(eq + 1)
        .map(|t| t.span.start)
        .or_else(|| code.get(eq).map(|t| t.span.end))
        .unwrap_or(end);
    if sensitive(&key[..]) && start < end {
        marks.push(Mark::Secret(start..end));
    }
}

/// Whether any reading of a key names a secret, its escapes decoded or not
/// (fail-safe).
fn sensitive(readings: &[String]) -> bool {
    readings.iter().any(|k| is_sensitive_key(k))
}

/// A key part's text, once per reading: identifiers unquoted, strings
/// unescaped with and without escapes and with and without `consecutive`
/// (so an escaped key cannot hide). `redact_sql` has no parser options (it
/// works from tokens alone), so the readings stay separate and a key is
/// sensitive when any complete reading is, fail-safe in either mode.
fn key_text(sql: &str, t: &Token) -> [String; 4] {
    let raw = t.span.text(sql);
    match t.kind {
        TokenKind::QuotedIdent => std::array::from_fn(|_| unquote_ident(raw)),
        TokenKind::Sym(Sym::Dot) => std::array::from_fn(|_| ".".to_owned()),
        k if k.is_string_like() => [
            unescape_string(raw, true, false),
            unescape_string(raw, true, true),
            unescape_string(raw, false, false),
            unescape_string(raw, false, true),
        ],
        _ => std::array::from_fn(|_| raw.to_owned()),
    }
}

/// Whether token `i` starts a value written without `=`: any token but a
/// dot right after a complete key (`password 'x'`, `password x`).
fn value_starts(code: &[&Token], i: usize, key: &str) -> bool {
    let dot = |j: usize| code[j].kind == TokenKind::Sym(Sym::Dot);
    !key.is_empty() && !dot(i) && i.checked_sub(1).is_some_and(|j| !dot(j))
}

/// Whether the value at token `i` is a `secret('scope', 'key')` reference.
fn is_reference(sql: &str, code: &[&Token], i: usize) -> bool {
    matches!(code[i].kind, TokenKind::Word | TokenKind::QuotedIdent)
        && is_keyword(code[i].span.text(sql), "SECRET")
        && code
            .get(i + 1)
            .is_some_and(|n| n.kind == TokenKind::Sym(Sym::LParen))
}

/// The range of a token's content: inside its quotes for strings and
/// quoted identifiers, the whole token otherwise.
fn content(sql: &str, t: &Token) -> Range<usize> {
    let r = t.span.range();
    if !(t.kind.is_string_like() || t.kind == TokenKind::QuotedIdent) {
        return r;
    }
    let text = &sql[r.clone()];
    let (lead, trail) = match text.as_bytes() {
        [b'R' | b'r', b'\'' | b'"', ..] => (2, 1),
        [b'$', rest @ ..] => {
            let tag = rest.iter().position(|&b| b == b'$').map_or(1, |p| p + 2);
            (tag, tag)
        }
        _ => (1, 1),
    };
    let trail = if t.kind == TokenKind::Unterminated {
        0
    } else {
        trail
    };
    if lead + trail > text.len() {
        return r.start..r.start;
    }
    r.start + lead..r.end - trail
}

/// Marks the credentials of a URL in a string literal or quoted identifier.
fn url_marks(sql: &str, t: &Token, marks: &mut Vec<Mark>) {
    if !(t.kind.is_string_like() || t.kind == TokenKind::QuotedIdent) {
        return;
    }
    let r = content(sql, t);
    let value = &sql[r.clone()];
    let escaped = value.contains('\\')
        || value.contains("''")
        || value.contains("\"\"")
        || value.contains("``");
    if escaped {
        // Positions in the value are not positions in the text, and an
        // escape (`\u0040`, a doubled quote) can make the decoded value a
        // URL the written one is not: hide all when any reading is a URL.
        // No parser options here (see `key_text`): every escapes and
        // `consecutive` reading counts.
        let raw = t.span.text(sql);
        let readings = match t.kind {
            TokenKind::QuotedIdent => vec![unquote_ident(raw)],
            _ => vec![
                unescape_string(raw, true, false),
                unescape_string(raw, true, true),
                unescape_string(raw, false, false),
                unescape_string(raw, false, true),
            ],
        };
        if SecretUrl::parse(value).is_some()
            || readings.iter().any(|d| SecretUrl::parse(d).is_some())
        {
            marks.push(Mark::Secret(r));
        }
        return;
    }
    let Some(url) = SecretUrl::parse(value) else {
        return;
    };
    let mut at = r.start;
    for part in url.parts() {
        let len = match part {
            UrlPart::Text(s) => s.len(),
            UrlPart::Secret(s) => {
                let len = s.expose_secret().len();
                marks.push(Mark::Secret(at..at + len));
                len
            }
        };
        at += len;
    }
}

#[cfg(test)]
mod bare_value_tests {
    use super::redact_sql;

    #[test]
    fn every_option_value_of_a_source_the_engine_does_not_know_is_hidden() {
        for sql in [
            "CREATE TABLE t USING range OPTIONS (n '7041')",
            "CREATE TEMPORARY VIEW v OPTIONS (n = 7041) USING `acme`.source",
        ] {
            let shown = redact_sql(sql).to_string();
            assert!(!shown.contains("7041"), "{shown}");
        }
        for sql in [
            "CREATE TABLE t USING parquet OPTIONS (n '7041')",
            "SELECT * FROM a JOIN b USING (id) WHERE a.x = 7041",
        ] {
            let shown = redact_sql(sql).to_string();
            assert!(shown.contains("7041"), "{shown}");
        }
    }

    #[test]
    fn a_double_quoted_source_name_is_unknown_too() {
        for sql in [
            "CREATE TABLE t USING \"probe\" OPTIONS (host 'Canary7f3a')",
            "CREATE TABLE t USING \"acme\".source OPTIONS (host 'Canary7f3a')",
        ] {
            let shown = redact_sql(sql).to_string();
            assert!(!shown.contains("Canary7f3a"), "{shown}");
        }
    }

    #[test]
    fn a_class_under_spark_s_own_package_is_exempt_only_when_the_engine_knows_it() {
        let shown = redact_sql("CREATE TABLE t USING org.apache.spark.sql.acme OPTIONS (n '7041')");
        assert!(!shown.to_string().contains("7041"), "{shown}");
    }

    #[test]
    fn a_bare_value_containing_equals_is_hidden() {
        for sql in [
            "SET password Canary7f3a9c=",
            "SET password abc==",
            "SET password abc=def",
            "SET spark.hadoop.fs.s3a.secret.key AbC123/xyz=",
        ] {
            let out = redact_sql(sql);
            let out = out.as_str();
            assert!(
                !out.contains("Canary7f3a9c") && !out.contains("abc") && !out.contains("AbC123"),
                "{sql} -> {out}"
            );
        }
    }
}
