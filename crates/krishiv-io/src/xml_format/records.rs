// SPDX-License-Identifier: Apache-2.0
//! Splits the text of an XML file into its records: the elements named
//! `rowTag`, at any depth, not nested in another record. A DTD is never read.

use std::ops::Range;

use quick_xml::Reader;
use quick_xml::events::Event;

/// One record of a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    /// Where the record's text is in the file's text.
    pub range: Range<usize>,
    /// The record is not well-formed: its markup broke, or the file ended
    /// inside it. It is a bad record to the mode handling (PERMISSIVE: a row
    /// of NULLs with the text; DROPMALFORMED: dropped; FAILFAST: an error).
    pub broken: bool,
}

/// Whether the name bytes `name` are the row tag (its local part when
/// `local`, which is `ignoreNamespace`).
fn is_row(name: &[u8], row_tag: &str, local: bool) -> bool {
    let name = if local {
        name.rsplit(|b| *b == b':').next().unwrap_or(name)
    } else {
        name
    };
    name == row_tag.as_bytes()
}

/// Whether a start or empty tag is structurally invalid for Spark's reader:
/// a name that is empty or does not start like an XML name, or a `<` in the
/// tag (an attribute value cannot hold one).
fn bad_tag(raw: &[u8], name: &[u8]) -> bool {
    let first_ok = name
        .first()
        .is_some_and(|b| b.is_ascii_alphabetic() || matches!(b, b'_' | b':') || *b >= 0x80);
    !first_ok || raw.contains(&b'<')
}

/// Whether the attributes of a start or empty tag (`raw`: what is between `<`
/// and `>`, without a closing `/`; `name`: its name's length) are not
/// well-formed: no white space before one, no `=`, a value that is not quoted
/// or holds an entity that is not predefined, or a name written twice.
fn bad_attributes(raw: &[u8], name: usize) -> bool {
    let space = |b: &u8| matches!(b, b' ' | b'\t' | b'\r' | b'\n');
    let mut rest = raw.get(name..).unwrap_or_default();
    let mut seen: std::collections::HashSet<&[u8]> = std::collections::HashSet::new();
    loop {
        let spaces = rest.iter().take_while(|b| space(b)).count();
        rest = rest.get(spaces..).unwrap_or_default();
        if rest.is_empty() {
            return false;
        }
        let len = rest
            .iter()
            .position(|b| space(b) || matches!(b, b'=' | b'\'' | b'"'))
            .unwrap_or(rest.len());
        let (key, after) = rest.split_at(len);
        if spaces == 0 || key.is_empty() || !seen.insert(key) {
            return true;
        }
        let Some(after) = after.trim_ascii_start().strip_prefix(b"=") else {
            return true;
        };
        let Some((&quote @ (b'\'' | b'"'), body)) = after.trim_ascii_start().split_first() else {
            return true;
        };
        let Some(end) = body.iter().position(|b| *b == quote) else {
            return true;
        };
        let (value, tail) = body.split_at(end);
        if std::str::from_utf8(value).map_or(true, |v| quick_xml::escape::unescape(v).is_err()) {
            return true;
        }
        rest = tail.get(1..).unwrap_or_default();
    }
}

/// The records of `text` named `row_tag`, in order. A record starts at a
/// `<rowTag` start tag and ends at its `</rowTag>` (row tags nested in it are
/// counted). Like Spark, the file is read in order and stops at its first
/// markup error, inside a record or between records: that gives one broken
/// record (the file's text, which the decoder puts in the corrupt column) and
/// no more. The records before it stay good. Comments, CDATA sections and
/// processing instructions never hide or start a record. A DTD is not read.
pub(crate) fn split_records(text: &str, row_tag: &str, local: bool) -> Vec<Record> {
    let mut out = Vec::new();
    let mut reader = Reader::from_str(text);
    reader.config_mut().check_end_names = true;
    // A bare `&` inside a record is the decoder's to judge (Spark reads on);
    // between records it is an error, checked below.
    reader.config_mut().allow_dangling_amp = true;
    // Where the outermost open record began, and how many row tags are open.
    let mut start = 0usize;
    let mut depth = 0usize;
    // All open elements, and whether a top-level element has been seen.
    let mut open = 0usize;
    let mut top_seen = false;
    loop {
        let before = usize::try_from(reader.buffer_position()).unwrap_or(text.len());
        let event = match reader.read_event() {
            Ok(Event::Start(e) | Event::Empty(e))
                if (open == 0 && top_seen)
                    || bad_tag(e.as_ref(), e.name().as_ref())
                    // A record's own tags are the decoder's to judge.
                    || (depth == 0
                        && !is_row(e.name().as_ref(), row_tag, local)
                        && bad_attributes(e.as_ref(), e.name().as_ref().len())) =>
            {
                Err(())
            }
            // Between records an undefined entity or a bad reference stops
            // the read; inside a record the decoder judges the text.
            Ok(Event::Text(t)) if depth == 0 && t.contains(&b'&') => Err(()),
            // Text outside the root element that is not whitespace is an
            // error in Spark, before or after the root.
            Ok(Event::Text(t)) if open == 0 && !t.iter().all(u8::is_ascii_whitespace) => Err(()),
            // Outside the root element no reference or CDATA section is
            // well-formed.
            Ok(Event::GeneralRef(_) | Event::CData(_)) if open == 0 => Err(()),
            Ok(Event::GeneralRef(r))
                if depth == 0
                    && !matches!(r.resolve_char_ref(), Ok(Some(_)))
                    && !matches!(&*r, b"lt" | b"gt" | b"amp" | b"apos" | b"quot") =>
            {
                Err(())
            }
            Ok(ev) => Ok(ev),
            Err(_) => Err(()),
        };
        match event {
            Ok(Event::Start(e)) if is_row(e.name().as_ref(), row_tag, local) => {
                open += 1;
                if depth == 0 {
                    start = before;
                }
                depth += 1;
            }
            Ok(Event::Start(_)) => open += 1,
            Ok(Event::End(_)) if depth == 0 => {
                open = open.saturating_sub(1);
                top_seen |= open == 0;
            }
            Ok(Event::End(e)) if is_row(e.name().as_ref(), row_tag, local) => {
                open = open.saturating_sub(1);
                top_seen |= open == 0;
                depth -= 1;
                if depth == 0 {
                    let end = usize::try_from(reader.buffer_position()).unwrap_or(text.len());
                    out.push(Record {
                        range: start..end,
                        broken: false,
                    });
                }
            }
            Ok(Event::Empty(e)) if depth == 0 && is_row(e.name().as_ref(), row_tag, local) => {
                top_seen |= open == 0;
                let end = usize::try_from(reader.buffer_position()).unwrap_or(text.len());
                out.push(Record {
                    range: before..end,
                    broken: false,
                });
            }
            Ok(Event::Eof) => {
                if depth > 0 {
                    out.push(Record {
                        range: start..text.len(),
                        broken: true,
                    });
                }
                return out;
            }
            Ok(Event::Empty(_)) => top_seen |= open == 0,
            Ok(Event::End(_)) => open = open.saturating_sub(1),
            Ok(_) => {}
            Err(()) => {
                out.push(Record {
                    range: (if depth > 0 { start } else { before }).min(text.len())..text.len(),
                    broken: true,
                });
                return out;
            }
        }
    }
}
