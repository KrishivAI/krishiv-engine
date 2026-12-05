// SPDX-License-Identifier: Apache-2.0
//! The most bytes the value tree parsed from a record's text can hold, from a
//! pass over the record's bytes that builds nothing: the reservations of a
//! line and of a file read whole cover the tree as well as the text
//! (CodeRabbit on #1167: `[1,1,1,...]` builds a node per two bytes).
//!
//! The pass does not tell strings from the rest: Jackson's failure recovery
//! reads on after a string that fails at a character (`Broken::Failed`), so
//! the commas after it inside the quotes can separate values. Every value
//! but the first of its object or array follows a comma, and the first one
//! follows the `{` or `[` that opens it, so the commas and opening brackets
//! of the bytes, wherever they are, bound the values. A comma inside a
//! string is reserved as a value; the bound is loose there, never short.
//! The bytes are read in the file's charset as bytes: a character of a
//! UTF-16 or UTF-32 file holds the byte of each ASCII character it is, so a
//! count over its bytes is at least the count over its characters.

use super::decode::{Frame, JVal, Lone, NameLone};
use krishiv_kernels::json::LONE_SURROGATE;

/// The most bytes a tree parsed from `bytes` holds beside its text of
/// `text_len` bytes: nodes, the vectors that hold them, the stack of open
/// objects and arrays, and the strings, numbers and names copied out of the
/// text with their lone-surrogate metadata.
pub(crate) fn tree_size(bytes: &[u8], text_len: usize) -> usize {
    let mut commas = 0usize;
    let mut opens = 0usize;
    // A lone surrogate is an escape (`\uD800`) or, read from bytes, an
    // encoded surrogate, whose UTF-8 lead byte is 0xED.
    let mut lones = 0usize;
    for b in bytes {
        match b {
            b',' => commas += 1,
            b'[' | b'{' => opens += 1,
            b'\\' | 0xED => lones += 1,
            _ => {}
        }
    }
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
    // boxed, and each surrogate's place in it, in the string's and in its
    // object's name metadata, and a record's member index in `JObject::lone`.
    let per_lone = std::mem::size_of::<Lone>()
        + std::mem::size_of::<NameLone>()
        + 2 * std::mem::size_of::<(usize, u32)>()
        + 2 * std::mem::size_of::<(usize, Box<[(usize, u32)]>)>()
        + 2 * std::mem::size_of::<usize>()
        + 2 * LONE_SURROGATE.len_utf8();
    let lone = if lones == 0 {
        0
    } else {
        text_len
            .saturating_mul(2)
            .saturating_add(lones.saturating_mul(per_lone))
    };
    slots
        .saturating_mul(node)
        .saturating_add(stack)
        .saturating_add(strings)
        .saturating_add(lone)
}

#[cfg(test)]
mod tests {
    use super::tree_size;
    use crate::json::decode::{JVal, Top, parse_line};
    use crate::json::tests::syntax_of;

    /// The bytes a parsed tree holds, counted by walking it.
    fn held(v: &JVal) -> usize {
        match v {
            JVal::Null | JVal::Bool(_) | JVal::Broken(_) => 0,
            JVal::Num(s, _) => s.capacity(),
            JVal::Str(s, lone) => {
                s.capacity()
                    + lone.as_ref().map_or(0, |l| {
                        std::mem::size_of_val(&**l) + l.pattern.len() + 12 * l.units.len()
                    })
            }
            JVal::Object(fields, _, lone) => {
                fields.capacity() * std::mem::size_of::<(String, JVal)>()
                    + fields
                        .iter()
                        .map(|(n, v)| n.capacity() + held(v))
                        .sum::<usize>()
                    + lone.as_ref().map_or(0, |l| {
                        l.capacity() * 24 + l.iter().map(|(_, u)| 16 * u.len()).sum::<usize>()
                    })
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
                    + o.lone.capacity() * std::mem::size_of::<usize>()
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

    /// The bound is at least what the parser builds, for flat and nested
    /// arrays, objects, numbers, strings with commas, escapes and lone
    /// surrogates, and a string that fails part way, after which the parser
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
        let failed = format!("[\"a\\q{}]", ",1".repeat(5_000));
        // Lone surrogates in member names are read (Spark before 4.2).
        let mut syntax = syntax_of(&serde_json::json!({}));
        syntax.surrogates = true;
        for text in [ones, nested, deep, members, strings, lone, failed] {
            let top = parse_line(&text, syntax).expect(&text[..20]);
            let built = top_held(&top);
            let bound = tree_size(text.as_bytes(), text.len());
            assert!(built <= bound, "{}: {built} > {bound}", &text[..20]);
            // Loose, not wild: a dense array reserves about ten times its text.
            assert!(bound <= 400 * text.len() + 4096, "{}: {bound}", &text[..20]);
        }
    }
}
