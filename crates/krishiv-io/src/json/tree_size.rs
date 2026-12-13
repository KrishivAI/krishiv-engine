// SPDX-License-Identifier: Apache-2.0
//! The most bytes the value tree parsed from a record's text retains, from a
//! pass over the record's bytes that builds nothing: the reservations of a
//! line and of a file read whole cover the tree as well as the text
//! (CodeRabbit on #1167: `[1,1,1,...]` builds a node per two bytes). The
//! bound is what the finished tree holds; the moment a vector or string
//! grows, when it holds its old and its new buffer, is outside it, as for
//! the engine's other reservations.
//!
//! Every value but the first of its object or array follows a comma, and the
//! first one follows the `{` or `[` that opens it, so commas and opening
//! brackets bound the values. Which ones count depends on whether a string
//! can fail: Jackson's failure recovery reads on after a string that fails
//! at a character (`Broken::Failed`), so the commas after it inside its
//! quotes can separate values. When no string of the record can fail (UTF-8
//! that is valid, no comments, and inside every string only characters and
//! escapes the tokenizer accepts), the parser's strings are the pass's
//! strings and only the commas and brackets outside them count; escaped
//! JSON inside a log message's string then reserves about twice its text.
//! Otherwise every comma and bracket of the bytes counts: loose, never
//! short. The bytes are read in the file's charset as bytes: a character
//! of a UTF-16 or UTF-32 file holds the byte of each ASCII character it is,
//! so a count over its bytes is at least the count over its characters.

use super::decode::{Frame, JVal, Lone};
use super::options::{JsonOptions, Syntax};
use crate::text::Charset;
use krishiv_kernels::json::LONE_SURROGATE;

/// The most bytes a tree parsed from `bytes` (in `charset`, read with
/// `syntax`) holds beside its text of `text_len` bytes: nodes, the vectors
/// that hold them, the stack of open objects and arrays, and the strings,
/// numbers and names copied out of the text with their lone-surrogate
/// metadata.
pub(crate) fn tree_size(syntax: Syntax, charset: Charset, bytes: &[u8], text_len: usize) -> usize {
    tree_and_values(syntax, charset, bytes, text_len).0
}

/// [`tree_size`], and the most values the tree holds.
fn tree_and_values(
    syntax: Syntax,
    charset: Charset,
    bytes: &[u8],
    text_len: usize,
) -> (usize, usize) {
    let ascii_based = matches!(charset, Charset::Utf8 | Charset::Latin1 | Charset::Ascii);
    let valid_utf8 = charset == Charset::Utf8 && std::str::from_utf8(bytes).is_ok();
    let (commas, opens) = counts(syntax, valid_utf8, bytes);
    let lones = lone_count(bytes, ascii_based, valid_utf8);
    let values = commas.saturating_add(opens).saturating_add(1);
    // A vector's capacity is at most twice its length, and at least four
    // elements once it holds one: one vector per object or array, one for
    // the record's members and the stack.
    let slots = values
        .saturating_mul(2)
        .saturating_add(opens.saturating_add(2).saturating_mul(4));
    let node = std::mem::size_of::<(String, JVal)>();
    let stack = opens
        .saturating_mul(2)
        .saturating_add(4)
        .saturating_mul(std::mem::size_of::<Frame>());
    // Each value and each member name copies its text (at most the record's
    // text in all) into a string of at most twice its length, eight bytes at
    // least.
    let strings = text_len
        .saturating_mul(2)
        .saturating_add(values.saturating_mul(2 * 8 * 2));
    // A string with lone surrogates also holds its pattern text (its own
    // length and the surrogate character's extra bytes per surrogate),
    // boxed, and each surrogate's place in it; the cursor's scratch list of
    // places keeps its capacity; a keyed member name holds a four-byte
    // stand-in for each.
    let per_lone = std::mem::size_of::<Lone>()
        + 4 * std::mem::size_of::<(usize, u32)>()
        + 2 * LONE_SURROGATE.len_utf8()
        + char::MAX.len_utf8();
    let lone = if lones == 0 {
        0
    } else {
        text_len
            .saturating_mul(2)
            .saturating_add(lones.saturating_mul(per_lone))
    };
    let size = slots
        .saturating_mul(node)
        .saturating_add(stack)
        .saturating_add(strings)
        .saturating_add(lone);
    (size, values)
}

/// [`tree_size`] of a record read with `o`, and what reading it a second time holds beside the tree.
pub(crate) fn record_size(
    o: &JsonOptions,
    charset: Charset,
    bytes: &[u8],
    text_len: usize,
) -> usize {
    let (tree, values) = tree_and_values(o.syntax, charset, bytes, text_len);
    if !o.replays {
        return tree;
    }
    tree.saturating_add(super::moved::size(values, text_len))
}

/// The commas and opening brackets that may separate or open values.
fn counts(syntax: Syntax, valid_utf8: bool, bytes: &[u8]) -> (usize, usize) {
    valid_utf8
        .then(|| outside_strings(syntax, bytes))
        .flatten()
        .unwrap_or_else(|| raw_counts(bytes))
}

/// Every comma and opening bracket of `bytes`.
fn raw_counts(bytes: &[u8]) -> (usize, usize) {
    bytes.iter().fold((0, 0), |(commas, opens), b| match b {
        b',' => (commas + 1, opens),
        b'[' | b'{' => (commas, opens + 1),
        _ => (commas, opens),
    })
}

/// The commas and opening brackets outside the strings of valid UTF-8
/// `bytes`, or `None` when a string of it may fail (and the parser read on
/// inside its quotes) or comments may hide a quote. The strings are those
/// of `parse_quoted`: `"`, or `'` with single quotes allowed, to the same
/// quote, over the escapes it accepts.
fn outside_strings(syntax: Syntax, bytes: &[u8]) -> Option<(usize, usize)> {
    if syntax.comments {
        return None;
    }
    let mut commas = 0usize;
    let mut opens = 0usize;
    let mut quote = None;
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        match quote {
            None => match b {
                b',' => commas += 1,
                b'[' | b'{' => opens += 1,
                b'"' => quote = Some(b'"'),
                b'\'' if syntax.single_quotes => quote = Some(b'\''),
                _ => {}
            },
            Some(q) if b == q => quote = None,
            Some(_) if b == b'\\' => {
                match bytes.get(i + 1) {
                    Some(b'"' | b'\'' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => {}
                    // `parse_quoted` sends every `\u` to `push_unicode`, with or
                    // without `backslash_any`: one without four hex digits fails
                    // the string.
                    Some(b'u') => {
                        if !bytes
                            .get(i + 2..i + 6)
                            .is_some_and(|h| h.iter().all(u8::is_ascii_hexdigit))
                        {
                            return None;
                        }
                    }
                    // The character after the backslash is read as itself;
                    // a multi-byte one's other bytes are no quote.
                    Some(_) if syntax.backslash_any => {}
                    _ => return None,
                }
                i += 1;
            }
            Some(_) if b < 0x20 && !syntax.unquoted_controls => return None,
            Some(_) => {}
        }
        i += 1;
    }
    Some((commas, opens))
}

/// At least the lone surrogates the text of `bytes` can hold. In an
/// ASCII-based charset one is an escape `\u` followed by `d` or `D`, wherever
/// it stands (a string read on after a failure is covered), or, read from
/// bytes, an encoded surrogate, whose UTF-8 lead byte is 0xED (none in
/// valid UTF-8, where 0xED leads Hangul). In UTF-16 and UTF-32 every
/// backslash and 0xED byte counts.
fn lone_count(bytes: &[u8], ascii_based: bool, valid_utf8: bool) -> usize {
    if !ascii_based {
        return bytes.iter().filter(|b| matches!(b, b'\\' | 0xED)).count();
    }
    let escapes = bytes
        .windows(3)
        .filter(|w| w[0] == b'\\' && w[1] == b'u' && matches!(w[2], b'd' | b'D'))
        .count();
    if valid_utf8 {
        escapes
    } else {
        escapes + bytes.iter().filter(|b| **b == 0xED).count()
    }
}

#[cfg(test)]
mod tests {
    use super::tree_size;
    use crate::json::decode::{JVal, Top, parse_line};
    use crate::json::options::Syntax;
    use crate::json::tests::syntax_of;
    use crate::text::Charset;

    /// The bytes a parsed tree holds, counted by walking it.
    fn held(v: &JVal) -> usize {
        match v {
            JVal::Null | JVal::Bool(_) | JVal::Broken(_) => 0,
            JVal::Num(s, _) => s.capacity(),
            JVal::Str(s, lone) => {
                s.capacity()
                    + lone.as_ref().map_or(0, |l| {
                        std::mem::size_of_val(&**l)
                            + l.pattern.len()
                            + std::mem::size_of_val(&*l.units)
                    })
            }
            JVal::Object(fields, _) => {
                fields.capacity() * std::mem::size_of::<(String, JVal)>()
                    + fields
                        .iter()
                        .map(|(n, v)| n.capacity() + held(v))
                        .sum::<usize>()
            }
            JVal::Array(items, _) => {
                items.capacity() * std::mem::size_of::<JVal>()
                    + items.iter().map(held).sum::<usize>()
            }
        }
    }

    fn top_held(t: &Top) -> usize {
        match t {
            Top::Object(o) => {
                o.fields.capacity() * std::mem::size_of::<(String, JVal)>()
                    + o.fields
                        .iter()
                        .map(|(n, v)| n.capacity() + held(v))
                        .sum::<usize>()
            }
            Top::Array(items) => {
                items.capacity() * std::mem::size_of::<JVal>()
                    + items.iter().map(held).sum::<usize>()
            }
            Top::Other(v) => held(v),
        }
    }

    /// The bound of `text` read as UTF-8 is at least what the parser builds
    /// and at most `ratio` times the text (plus a constant).
    fn check(text: &str, syntax: Syntax, ratio: usize) {
        let label: String = text.chars().take(20).collect();
        let top = parse_line(text, syntax).expect(&label);
        let built = top_held(&top);
        let bound = tree_size(syntax, Charset::Utf8, text.as_bytes(), text.len());
        assert!(built <= bound, "{label}: {built} > {bound}");
        assert!(
            bound <= ratio * text.len() + 4096,
            "{label}: {bound} > {ratio} x {}",
            text.len()
        );
    }

    /// The bound is at least what the parser builds, for flat and nested
    /// arrays, objects, numbers, strings with commas, escapes and lone
    /// surrogates (in values, and in names at the top and nested, one or
    /// many per object), single-quoted strings holding a double quote,
    /// comments, and a string that fails part way, after which the parser
    /// reads on over the commas inside its quotes.
    #[test]
    fn the_bound_holds_what_the_parser_builds() {
        let ones = format!("[{}1]", "1,".repeat(10_000));
        let nested = format!("[{}{}]", "[1],".repeat(5_000), "[1]");
        let deep = format!("{}{}", "[".repeat(900), "]".repeat(900));
        let members = format!(
            "{{{}\"z\":0}}",
            (0..5_000)
                .map(|i| format!("\"k{i}\":{{\"a\":[1,2]}},"))
                .collect::<String>()
        );
        let strings = format!("[{}\"\"]", "\"a,b\\n\\u00e9\",".repeat(3_000));
        let lone = format!("{{{}\"z\":0}}", "\"\\uD800\":\"\\uDC00x\",".repeat(2_000));
        let nested_lone = format!("[{}{{\"z\":0}}]", "{\"\\uD800\":1},".repeat(3_000));
        let many_lone = format!(
            "[{{{}\"z\":0}}]",
            (0..2_000)
                .map(|i| format!("\"\\uD8{:02X}{i}\":1,", i % 256))
                .collect::<String>()
        );
        let failed = format!("[\"a\\q{}]", ",1".repeat(5_000));
        let single = format!("[{}'']", "'a\"b,[c',".repeat(3_000));
        // Lone surrogates in member names are read (Spark before 4.2).
        let mut syntax = syntax_of(&serde_json::json!({}));
        syntax.surrogates = true;
        for text in [
            ones,
            nested,
            deep,
            members,
            strings,
            lone,
            nested_lone,
            many_lone,
            failed,
            single.clone(),
        ] {
            // Loose, not wild: a dense array reserves about ten times its text.
            check(&text, syntax, 400);
        }
        let mut comments = syntax;
        comments.comments = true;
        check(
            &format!("[{}1]", "/* \" */ \"a,b\",".repeat(2_000)),
            comments,
            400,
        );
        let mut double_only = syntax;
        double_only.single_quotes = false;
        assert!(parse_line(&single, double_only).is_err());
        // With `allowBackslashEscapingAnyCharacter` a `\u` without four hex
        // digits still fails the string, and the parser reads on over the
        // commas inside its quotes (review of 2f7c64282, finding 1).
        let mut any = syntax;
        any.backslash_any = true;
        let bad_unicode = format!("[\"a\\uZ{}]", ",1".repeat(5_000));
        check(&bad_unicode, any, 400);
    }

    /// A record that fails after its string failed has built the tree of
    /// what came before the error; the bound covers that tree too (review of
    /// 2f7c64282, nit 1).
    #[test]
    fn a_record_failing_late_reserves_what_it_built() {
        let syntax = syntax_of(&serde_json::json!({}));
        let read_on = format!("[\"a\\q{}]", ",1".repeat(5_000));
        let built = top_held(&parse_line(&read_on, syntax).expect("reads on"));
        // The same record with a stray quote at the end: "expected a comma".
        let late = format!("[\"a\\q{}\"]", ",1".repeat(5_000));
        assert!(parse_line(&late, syntax).is_err());
        let bound = tree_size(syntax, Charset::Utf8, late.as_bytes(), late.len());
        assert!(built <= bound, "{built} > {bound}");
    }

    /// Escaped JSON inside a string, Hangul (whose UTF-8 lead byte is 0xED)
    /// and other text without structure reserve about twice the text, not a
    /// value per comma or a lone surrogate per backslash (review of
    /// e9790ac4b, finding 1).
    #[test]
    fn a_string_of_escaped_json_reserves_about_its_text() {
        let syntax = syntax_of(&serde_json::json!({}));
        let escaped = format!(
            "{{\"msg\":\"{{{}\\\"z\\\":0}}\"}}",
            (0..20_000)
                .map(|i| format!("\\\"k{i}\\\":[1,2],"))
                .collect::<String>()
        );
        check(&escaped, syntax, 4);
        let hangul = format!("{{\"k\":\"{}\"}}", "\u{D7A3}".repeat(20_000));
        check(&hangul, syntax, 4);
        // A string that can fail falls back to the loose count.
        let failing = format!("{{\"msg\":\"\\q{}\"}}", ",".repeat(1_000));
        let bound = tree_size(syntax, Charset::Utf8, failing.as_bytes(), failing.len());
        assert!(bound > 100 * failing.len(), "{bound}");
        // Malformed UTF-8 counts its encoded surrogate (against the same
        // bytes with a valid character there), and a wide charset counts
        // every backslash (against the same bytes read as UTF-8).
        let malformed = b"[\"\xED\xA0\x80\",1]";
        let valid = b"[\"\xEA\xA0\x80\",1]";
        let lone = tree_size(syntax, Charset::Utf8, malformed, malformed.len());
        let plain = tree_size(syntax, Charset::Utf8, valid, valid.len());
        assert!(lone > plain, "{lone} <= {plain}");
        let wide = tree_size(syntax, Charset::Utf16Le, b"\\\0,\0", 2);
        let narrow = tree_size(syntax, Charset::Utf8, b"\\\0,\0", 2);
        assert!(wide > narrow, "{wide} <= {narrow}");
    }
}
