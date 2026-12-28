// SPDX-License-Identifier: Apache-2.0
//! The layout options of the JSON writer: `pretty`, `sortKeys` and
//! `writeNonAsciiCharacterAsCodePoint`, applied to one encoded record.
//!
//! The input is always the encoder's own compact text, so the reader here does not
//! validate: outside strings there is no white space.

use std::fmt::Write as _;

/// One value of a compact record. Scalars and keys keep their encoded text.
enum Node<'a> {
    Scalar(&'a str),
    Array(Vec<Node<'a>>),
    Object(Vec<(&'a str, Node<'a>)>),
}

/// Lays `record` out again: indented as Jackson's default pretty printer does when `pretty`,
/// with the members of every object ordered by name when `sort`.
pub(super) fn arrange(record: &str, pretty: bool, sort: bool) -> String {
    let node = read(record, &mut 0, sort);
    let mut out = String::with_capacity(record.len());
    write(&mut out, &node, pretty, 0);
    out
}

/// Replaces every character above U+007F with `\uXXXX` for each of its UTF-16 units.
/// Such characters only occur inside strings.
pub(super) fn escape_non_ascii(record: &mut String) {
    if record.is_ascii() {
        return;
    }
    let mut out = String::with_capacity(record.len() * 2);
    for c in record.chars() {
        if c.is_ascii() {
            out.push(c);
            continue;
        }
        for unit in c.encode_utf16(&mut [0; 2]) {
            // Writing to a `String` cannot fail.
            let _ = write!(out, "\\u{unit:04X}");
        }
    }
    *record = out;
}

/// The end of the string that starts at `from` (a quote): the offset after its closing quote.
fn string_end(s: &str, from: usize) -> usize {
    let bytes = s.as_bytes();
    let mut i = from + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'"' => return i + 1,
            _ => i += 1,
        }
    }
    bytes.len()
}

/// Reads the value at `*at` and moves `*at` past it.
fn read<'a>(s: &'a str, at: &mut usize, sort: bool) -> Node<'a> {
    let bytes = s.as_bytes();
    let start = *at;
    match bytes.get(start) {
        Some(b'{') => {
            let mut members = Vec::new();
            *at += 1;
            while bytes.get(*at) == Some(&b'"') {
                let end = string_end(s, *at);
                let key = &s[*at..end];
                // Past the colon.
                *at = end + 1;
                members.push((key, read(s, at, sort)));
                if bytes.get(*at) == Some(&b',') {
                    *at += 1;
                }
            }
            *at += 1;
            if sort {
                members.sort_by_cached_key(|(key, _)| utf16_name(key));
            }
            Node::Object(members)
        }
        Some(b'[') => {
            let mut items = Vec::new();
            *at += 1;
            while *at < bytes.len() && bytes[*at] != b']' {
                items.push(read(s, at, sort));
                if bytes.get(*at) == Some(&b',') {
                    *at += 1;
                }
            }
            *at += 1;
            Node::Array(items)
        }
        Some(b'"') => {
            *at = string_end(s, start);
            Node::Scalar(&s[start..*at])
        }
        _ => {
            while *at < bytes.len() && !matches!(bytes[*at], b',' | b'}' | b']') {
                *at += 1;
            }
            Node::Scalar(&s[start..*at])
        }
    }
}

/// The name a quoted key stands for, in UTF-16 units: the order of Java's `String`.
fn utf16_name(quoted: &str) -> Vec<u16> {
    let inner = quoted
        .strip_prefix('"')
        .and_then(|q| q.strip_suffix('"'))
        .unwrap_or(quoted);
    let mut name = Vec::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        let c = match (c, c == '\\') {
            (_, false) => c,
            _ => match chars.next() {
                Some('b') => '\u{8}',
                Some('f') => '\u{c}',
                Some('n') => '\n',
                Some('r') => '\r',
                Some('t') => '\t',
                Some('u') => {
                    let hex: String = chars.by_ref().take(4).collect();
                    name.extend(u16::from_str_radix(&hex, 16).ok());
                    continue;
                }
                Some(other) => other,
                None => break,
            },
        };
        name.extend_from_slice(c.encode_utf16(&mut [0; 2]));
    }
    name
}

/// Appends `node`; `depth` counts the objects around it, which alone indent in Jackson's
/// default pretty printer (arrays stay on their line).
fn write(out: &mut String, node: &Node<'_>, pretty: bool, depth: usize) {
    match node {
        Node::Scalar(text) => out.push_str(text),
        Node::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                if pretty {
                    out.push(' ');
                }
                write(out, item, pretty, depth);
            }
            if pretty {
                out.push(' ');
            }
            out.push(']');
        }
        Node::Object(members) => {
            out.push('{');
            for (i, (key, value)) in members.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                if pretty {
                    new_line(out, depth + 1);
                }
                out.push_str(key);
                out.push_str(if pretty { " : " } else { ":" });
                write(out, value, pretty, depth + 1);
            }
            if pretty {
                if members.is_empty() {
                    out.push(' ');
                } else {
                    new_line(out, depth);
                }
            }
            out.push('}');
        }
    }
}

fn new_line(out: &mut String, depth: usize) {
    out.push('\n');
    out.extend(std::iter::repeat_n("  ", depth));
}
