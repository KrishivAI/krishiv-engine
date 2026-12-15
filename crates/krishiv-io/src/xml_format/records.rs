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

/// One tag found by the text scan.
struct Tag {
    /// Offset of the `<`.
    at: usize,
    /// Offset after the `>`.
    end: usize,
    kind: Kind,
    /// Whether the tag's name is the row tag.
    row: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Start,
    End,
    Empty,
}

/// The next element tag at or after `from`, skipping comments, CDATA
/// sections, processing instructions and declarations (Spark's `XmlTokenizer`
/// does the same: it reads text, never the markup around a record). `None`
/// when the text ends first, or in the middle of a tag.
fn next_tag(text: &str, from: usize, row_tag: &str, local: bool) -> Option<Tag> {
    let b = text.as_bytes();
    let mut at = from;
    loop {
        at += text.get(at..)?.find('<')?;
        let rest = &text[at..];
        let skip = if rest.starts_with("<!--") {
            Some((4, "-->"))
        } else if rest.starts_with("<![CDATA[") {
            Some((9, "]]>"))
        } else if rest.starts_with("<?") {
            Some((2, "?>"))
        } else if rest.starts_with("<!") {
            Some((2, ">"))
        } else {
            None
        };
        if let Some((prefix, close)) = skip {
            let i = rest.get(prefix..)?.find(close)?;
            at += prefix + i + close.len();
            continue;
        }
        // An element tag: find its `>` outside quotes.
        let mut quote = 0u8;
        let mut end = None;
        for (i, c) in b[at + 1..].iter().enumerate() {
            match (*c, quote) {
                (b'"' | b'\'', 0) => quote = *c,
                (c, q) if c == q => quote = 0,
                (b'>', 0) => {
                    end = Some(at + 1 + i + 1);
                    break;
                }
                _ => {}
            }
        }
        let end = end?;
        let inner = &b[at + 1..end - 1];
        let (kind, inner) = if let Some(i) = inner.strip_prefix(b"/") {
            (Kind::End, i)
        } else if let Some(i) = inner.strip_suffix(b"/") {
            (Kind::Empty, i)
        } else {
            (Kind::Start, inner)
        };
        let name_len = inner
            .iter()
            .position(|c| c.is_ascii_whitespace() || *c == b'/')
            .unwrap_or(inner.len());
        return Some(Tag {
            at,
            end,
            kind,
            row: is_row(&inner[..name_len], row_tag, local),
        });
    }
}

/// Whether `record` (one row element's text) is well-formed: one element,
/// every tag closed by its own end tag.
fn well_formed(record: &str) -> bool {
    let mut reader = Reader::from_str(record);
    reader.config_mut().check_end_names = true;
    let mut depth = 0usize;
    loop {
        match reader.read_event() {
            Ok(Event::Start(_)) => depth += 1,
            Ok(Event::End(_)) => {
                if depth == 0 {
                    return false;
                }
                depth -= 1;
            }
            Ok(Event::Eof) => return depth == 0,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
}

/// The records of `text` named `row_tag`, in order. Like Spark's tokenizer,
/// a record starts at a `<rowTag` start tag and ends at its `</rowTag>` (row
/// tags nested in it are counted); markup outside the records is never read,
/// so a break there loses no row. A record whose text is not well-formed, or
/// that the file ends inside, is broken, and the scan goes on after it.
pub(crate) fn split_records(text: &str, row_tag: &str, local: bool) -> Vec<Record> {
    let mut out = Vec::new();
    let mut from = 0usize;
    while let Some(tag) = next_tag(text, from, row_tag, local) {
        from = tag.end;
        if !tag.row || tag.kind == Kind::End {
            continue;
        }
        if tag.kind == Kind::Empty {
            out.push(Record {
                range: tag.at..tag.end,
                broken: false,
            });
            continue;
        }
        let mut depth = 1usize;
        let mut end = None;
        while let Some(t) = next_tag(text, from, row_tag, local) {
            from = t.end;
            if !t.row {
                continue;
            }
            match t.kind {
                Kind::Start => depth += 1,
                Kind::End => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(t.end);
                        break;
                    }
                }
                Kind::Empty => {}
            }
        }
        let Some(end) = end else {
            out.push(Record {
                range: tag.at..text.len(),
                broken: true,
            });
            return out;
        };
        out.push(Record {
            range: tag.at..end,
            broken: !well_formed(&text[tag.at..end]),
        });
    }
    out
}
