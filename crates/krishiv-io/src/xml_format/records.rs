// SPDX-License-Identifier: Apache-2.0
//! Splits the text of an XML file into its records: the elements named
//! `rowTag`, at any depth, not nested in another record. A DTD is never read.

use std::ops::Range;

use quick_xml::Reader;
use quick_xml::events::Event;

/// The byte ranges of the `row_tag` elements of `text`, in order. A document
/// that is not well-formed ends the scan: the records before the fault are
/// returned, and the flag says it happened.
pub(crate) fn split_records(text: &str, row_tag: &str) -> (Vec<Range<usize>>, bool) {
    let mut reader = Reader::from_str(text);
    reader.config_mut().check_end_names = true;
    let mut out = Vec::new();
    // The start of the record being read and its element depth.
    let mut open: Option<(usize, usize)> = None;
    loop {
        let before = usize::try_from(reader.buffer_position()).unwrap_or(usize::MAX);
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                if let Some((_, depth)) = open.as_mut() {
                    *depth += 1;
                } else if e.name().as_ref() == row_tag.as_bytes() {
                    open = Some((before, 1));
                }
            }
            Ok(Event::Empty(e)) => {
                if open.is_none() && e.name().as_ref() == row_tag.as_bytes() {
                    let end = usize::try_from(reader.buffer_position()).unwrap_or(usize::MAX);
                    out.push(before..end);
                }
            }
            Ok(Event::End(_)) => {
                if let Some((start, depth)) = open.as_mut() {
                    *depth -= 1;
                    if *depth == 0 {
                        let end = usize::try_from(reader.buffer_position()).unwrap_or(usize::MAX);
                        out.push(*start..end);
                        open = None;
                    }
                }
            }
            Ok(Event::Eof) => return (out, open.is_some()),
            Ok(_) => {}
            Err(_) => return (out, true),
        }
    }
}
