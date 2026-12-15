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

/// The offset after the next `</rowTag>` at or after `from`, if any.
fn end_of_record(text: &str, from: usize, row_tag: &str, local: bool) -> Option<usize> {
    let mut at = from;
    while let Some(i) = text.get(at..)?.find("</") {
        let name_at = at + i + 2;
        let rest = text.get(name_at..)?;
        let close = rest.find('>')?;
        if is_row(rest[..close].trim_end().as_bytes(), row_tag, local) {
            return Some(name_at + close + 1);
        }
        at = name_at;
    }
    None
}

/// The records of `text` named `row_tag`, in order. Markup that breaks inside
/// a record makes that record broken (it ends at the next end tag of the
/// row tag, or at the end of the file) and the scan goes on after it; markup
/// that breaks outside a record ends the scan, as the rows after it cannot be
/// found.
pub(crate) fn split_records(text: &str, row_tag: &str, local: bool) -> Vec<Record> {
    let mut out = Vec::new();
    let mut from = 0usize;
    'scan: loop {
        let Some(rest) = text.get(from..) else {
            return out;
        };
        let mut reader = Reader::from_str(rest);
        reader.config_mut().check_end_names = true;
        // The start of the record being read and its element depth.
        let mut open: Option<(usize, usize)> = None;
        loop {
            let before = from + usize::try_from(reader.buffer_position()).unwrap_or(usize::MAX);
            let ev = reader.read_event();
            let after = from + usize::try_from(reader.buffer_position()).unwrap_or(usize::MAX);
            match ev {
                Ok(Event::Start(e)) => {
                    if let Some((_, depth)) = open.as_mut() {
                        *depth += 1;
                    } else if is_row(e.name().as_ref(), row_tag, local) {
                        open = Some((before, 1));
                    }
                }
                Ok(Event::Empty(e)) => {
                    if open.is_none() && is_row(e.name().as_ref(), row_tag, local) {
                        out.push(Record {
                            range: before..after,
                            broken: false,
                        });
                    }
                }
                Ok(Event::End(_)) => {
                    if let Some((start, depth)) = open.as_mut() {
                        *depth -= 1;
                        if *depth == 0 {
                            out.push(Record {
                                range: *start..after,
                                broken: false,
                            });
                            open = None;
                        }
                    }
                }
                Ok(Event::Eof) | Err(_) => {
                    let Some((start, _)) = open else {
                        return out;
                    };
                    let end = if ev.is_err() {
                        end_of_record(text, after.max(start), row_tag, local)
                    } else {
                        None
                    };
                    match end {
                        Some(end) => {
                            out.push(Record {
                                range: start..end,
                                broken: true,
                            });
                            from = end;
                            continue 'scan;
                        }
                        None => {
                            out.push(Record {
                                range: start..text.len(),
                                broken: true,
                            });
                            return out;
                        }
                    }
                }
                Ok(_) => {}
            }
        }
    }
}
