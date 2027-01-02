// SPDX-License-Identifier: Apache-2.0
//! The small part of XML that the queue service answers with, read into a tree.

use quick_xml::Reader;
use quick_xml::events::{BytesRef, Event};

const MAX_DEPTH: usize = 8;

/// An answer has at most 32 messages with eight elements each.
const MAX_ELEMENTS: usize = 1_000;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Element {
    pub(crate) name: String,
    pub(crate) text: String,
    pub(crate) children: Vec<Element>,
}

impl Element {
    pub(crate) fn child(&self, name: &str) -> Option<&str> {
        let child = self.children.iter().find(|c| c.name == name)?;
        Some(&child.text)
    }
}

/// The root element. None for anything that is not one complete document without a document type.
pub(crate) fn parse(bytes: &[u8]) -> Option<Element> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut reader = Reader::from_str(text.strip_prefix('\u{feff}').unwrap_or(text));
    let mut open: Vec<Element> = Vec::new();
    let mut root = None;
    let mut elements = 0;
    loop {
        if elements > MAX_ELEMENTS {
            return None;
        }
        let closed = match reader.read_event().ok()? {
            Event::Start(start) => {
                if root.is_some() || open.len() == MAX_DEPTH {
                    return None;
                }
                elements += 1;
                open.push(named(start.local_name().as_ref())?);
                continue;
            }
            Event::Empty(empty) if root.is_none() => {
                elements += 1;
                named(empty.local_name().as_ref())?
            }
            Event::End(_) => open.pop()?,
            Event::Text(t) => {
                add(&mut open, &t.decode().ok()?);
                continue;
            }
            Event::CData(t) => {
                add(&mut open, &t.decode().ok()?);
                continue;
            }
            Event::GeneralRef(r) => {
                add(&mut open, resolved(&r).encode_utf8(&mut [0; 4]));
                continue;
            }
            Event::Decl(_) | Event::PI(_) | Event::Comment(_) => continue,
            Event::Eof => return if open.is_empty() { root } else { None },
            Event::Empty(_) | Event::DocType(_) => return None,
        };
        match open.last_mut() {
            Some(parent) => parent.children.push(closed),
            None => root = Some(closed),
        }
    }
}

fn named(name: &[u8]) -> Option<Element> {
    Some(Element {
        name: std::str::from_utf8(name).ok()?.to_owned(),
        ..Element::default()
    })
}

fn add(open: &mut [Element], text: &str) {
    if let Some(element) = open.last_mut() {
        element.text.push_str(text);
    }
}

/// A reference that stands for nothing becomes U+FFFD, so that it spoils one message and not the whole answer.
fn resolved(reference: &BytesRef<'_>) -> char {
    if reference.is_char_ref() {
        return reference
            .resolve_char_ref()
            .ok()
            .flatten()
            .unwrap_or(char::REPLACEMENT_CHARACTER);
    }
    match reference.decode().as_deref() {
        Ok("lt") => '<',
        Ok("gt") => '>',
        Ok("amp") => '&',
        Ok("quot") => '"',
        Ok("apos") => '\'',
        _ => char::REPLACEMENT_CHARACTER,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_document_becomes_a_tree() {
        let text = "\u{feff}<?xml version=\"1.0\" encoding=\"utf-8\"?><L><M><A>x &amp; &#123;<![CDATA[<y>]]></A><B/></M></L>";
        let root = parse(text.as_bytes()).unwrap();
        assert_eq!(root.name, "L");
        assert_eq!(root.children[0].child("A"), Some("x & {<y>"));
        assert_eq!(root.children[0].child("B"), Some(""));
        assert_eq!(root.children[0].child("C"), None);
    }

    #[test]
    fn an_unknown_reference_spoils_only_its_own_text() {
        let root = parse(b"<L><A>&nope;&#0;</A><B>b</B></L>").unwrap();
        assert!(root.child("A").unwrap().contains('\u{fffd}'));
        assert_eq!(root.child("B"), Some("b"));
    }

    #[test]
    fn anything_else_is_refused() {
        let deep = "<a>".repeat(9) + &"</a>".repeat(9);
        for text in [
            "",
            "{}",
            "<a>",
            "<a></b>",
            "<a/><b/>",
            "<a></a><b></b>",
            "<!DOCTYPE a [<!ENTITY x \"y\">]><a>&x;</a>",
            &deep,
        ] {
            assert_eq!(parse(text.as_bytes()), None, "{text}");
        }
        assert_eq!(parse(b"<a>\xff</a>"), None);
    }

    #[test]
    fn a_document_with_too_many_elements_is_refused() {
        for element in ["<b/>", "<b></b>"] {
            let of = |n: usize| parse(format!("<a>{}</a>", element.repeat(n)).as_bytes());
            assert_eq!(of(MAX_ELEMENTS - 1).unwrap().children.len(), 999);
            assert_eq!(of(MAX_ELEMENTS), None);
        }
    }
}
