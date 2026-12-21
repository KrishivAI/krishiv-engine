// SPDX-License-Identifier: Apache-2.0
//! [`Markup`]: what a part's XML can make its reader hold, measured as the
//! part is inflated, without keeping it.
//!
//! calamine's streaming reader clears its buffers at every cell, but the
//! text of one cell can come in any number of runs, entities and CDATA
//! sections, so a limit on the text between two `<` would bound nothing.
//! This follows the elements and measures the longest stretch between two
//! cell ends. It takes a cell end only where the XML parser must see one
//! too: on anything it does not follow exactly (a comment, CDATA, a
//! DOCTYPE, a quote in an end tag, an element closed by another's tag) it
//! takes no more, and the rest of the part counts as one cell.

/// The longest element name followed, with its prefix.
const MAX_NAME: usize = 64;
/// The deepest nesting followed.
const MAX_DEPTH: usize = 32;

/// What [`Markup`] measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Seen {
    /// At least the number of elements.
    pub elements: u64,
    /// At least the length of the longest tag or text.
    pub longest_gap: u64,
    /// The longest stretch a reader of cells holds at once.
    pub longest_cell: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum State {
    #[default]
    Text,
    /// Inside `<...>`, with the quote it is in, if any.
    Tag(Option<u8>),
    /// Inside the XML declaration.
    Declaration,
}

/// The measuring scanner (see the module docs).
#[derive(Debug, Default)]
pub(super) struct Markup {
    state: State,
    /// Bytes seen.
    at: u64,
    /// The start of the tag being read (after `<`), and its last byte.
    tag: Vec<u8>,
    last: u8,
    /// The tag holds a quote.
    quoted: bool,
    /// The names of the open elements, and the depth of the open cell.
    open: Vec<Vec<u8>>,
    cell: Option<usize>,
    /// Markup that is not followed was seen.
    lost: bool,
    /// The sheet's data ended: the reader stops there.
    ended: bool,
    elements: u64,
    /// Where the last `<` was, and the longest distance between two.
    tag_at: u64,
    longest_gap: u64,
    /// A `<` inside a tag or a declaration: gaps say nothing.
    hidden: bool,
    /// Where the last cell ended.
    cell_at: u64,
    longest_cell: u64,
}

fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\r' | b'\n')
}

/// The name without its prefix.
fn local(name: &[u8]) -> &[u8] {
    match name.iter().position(|c| *c == b':') {
        Some(i) => &name[i + 1..],
        None => name,
    }
}

impl Markup {
    /// Takes the part's next bytes.
    pub(super) fn see(&mut self, bytes: &[u8]) {
        let mut rest = bytes;
        while !rest.is_empty() {
            if self.state == State::Text {
                let Some(i) = memchr::memchr(b'<', rest) else {
                    self.at += rest.len() as u64;
                    return;
                };
                self.at += i as u64;
                self.longest_gap = self.longest_gap.max(self.at - self.tag_at);
                self.tag_at = self.at;
                self.at += 1;
                self.state = State::Tag(None);
                self.tag.clear();
                self.last = 0;
                self.quoted = false;
                rest = &rest[i + 1..];
                continue;
            }
            let c = rest[0];
            rest = &rest[1..];
            self.at += 1;
            self.byte(c);
        }
    }

    /// One byte inside a tag or the declaration.
    fn byte(&mut self, c: u8) {
        if c == b'<' {
            // Not a tag to this scanner, but perhaps to the parser.
            self.elements += 1;
            self.hidden = true;
        }
        let first = self.tag.is_empty();
        // One byte past the longest name, so a cut name is seen to be cut.
        if self.tag.len() <= MAX_NAME {
            self.tag.push(c);
        }
        match self.state {
            State::Text => {}
            State::Declaration => {
                // `?>`, where the `?` is not the one of `<?`.
                if c == b'>' && self.last == b'?' && self.tag.len() > 2 {
                    self.lost |= !self.tag.starts_with(b"?xml");
                    self.state = State::Text;
                }
            }
            State::Tag(_) if first && c == b'?' => {
                // Only the XML declaration at the start (after a byte order
                // mark) is followed.
                self.lost |= self.tag_at > 3;
                self.state = State::Declaration;
            }
            State::Tag(_) if first && c == b'!' => {
                self.lost = true;
                self.hidden = true;
                self.state = State::Text;
            }
            State::Tag(Some(q)) => {
                if c == q {
                    self.state = State::Tag(None);
                }
            }
            State::Tag(None) => {
                if first && c != b'/' {
                    self.elements += 1;
                }
                match c {
                    b'"' | b'\'' => {
                        self.quoted = true;
                        self.state = State::Tag(Some(c));
                    }
                    b'>' => {
                        self.state = State::Text;
                        self.tag_end();
                    }
                    _ => {}
                }
            }
        }
        self.last = c;
    }

    /// A tag ended: `self.tag` holds its start and `>` if it is short.
    fn tag_end(&mut self) {
        if self.lost || self.ended {
            return;
        }
        let tag = &self.tag;
        if let Some(name) = tag.strip_prefix(b"/") {
            let closes = self.open.last();
            // The parser compares the whole tag with the open name.
            if self.quoted || name.strip_suffix(b">") != closes.map(Vec::as_slice) {
                self.lost = true;
                return;
            }
            self.close();
            return;
        }
        let end = tag
            .iter()
            .position(|c| is_space(*c) || *c == b'>')
            .unwrap_or(tag.len());
        if end == tag.len() || self.open.len() >= MAX_DEPTH {
            self.lost = true;
            return;
        }
        let empty = self.last == b'/';
        let mut name = &tag[..end];
        if empty && tag[end] == b'>' {
            name = &name[..name.len() - 1];
        }
        if self.cell.is_none() && local(name) == b"c" {
            self.cell = Some(self.open.len());
        }
        self.open.push(name.to_vec());
        if empty {
            self.close();
        }
    }

    /// The innermost element ended.
    fn close(&mut self) {
        let Some(name) = self.open.pop() else {
            return;
        };
        if self.cell == Some(self.open.len()) {
            self.cell = None;
            self.longest_cell = self.longest_cell.max(self.at - self.cell_at);
            self.cell_at = self.at;
        } else if self.cell.is_none() && local(&name) == b"sheetData" {
            self.longest_cell = self.longest_cell.max(self.at - self.cell_at);
            self.ended = true;
        }
    }

    /// The measures, at the end of the part.
    pub(super) fn finish(mut self) -> Seen {
        self.longest_gap = if self.hidden {
            self.at
        } else {
            self.longest_gap.max(self.at - self.tag_at)
        };
        if !self.ended {
            self.longest_cell = self.longest_cell.max(self.at - self.cell_at);
        }
        Seen {
            elements: self.elements,
            longest_gap: self.longest_gap,
            longest_cell: self.longest_cell,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The measures of `xml`, the same however it is cut into chunks.
    fn seen(xml: &str) -> Seen {
        let whole = |chunk: usize| {
            let mut m = Markup::default();
            for c in xml.as_bytes().chunks(chunk) {
                m.see(c);
            }
            m.finish()
        };
        let got = whole(xml.len().max(1));
        for chunk in [1, 2, 3, 7] {
            assert_eq!(whole(chunk), got, "{chunk}: {xml}");
        }
        got
    }

    const HEAD: &str = r#"<?xml version="1.0"?><worksheet><sheetData>"#;

    fn sheet(cells: &str) -> String {
        format!("{HEAD}{cells}</sheetData></worksheet>")
    }

    #[test]
    fn each_cell_is_measured_alone() {
        let cell = r#"<c r="A1"><v>1</v></c>"#;
        let got = seen(&sheet(&cell.repeat(100)));
        assert_eq!(got.longest_cell, (HEAD.len() + cell.len()) as u64);
        let long = format!(r#"<c r="B1"><is><t>{}</t></is></c>"#, "x".repeat(500));
        let got = seen(&sheet(&format!("{}{long}{cell}", cell.repeat(9))));
        assert_eq!(got.longest_cell, long.len() as u64);
        // Prefixed names and cells without content.
        let got = seen(&sheet(
            &r#"<x:c r="A1" s="1"/><x:c><x:v>2</x:v></x:c>"#.repeat(50),
        ));
        assert!(got.longest_cell < 100, "{got:?}");
        // What follows the data is not read.
        let after = format!("{}{}", sheet(cell), "<m/>".repeat(1000));
        assert_eq!(seen(&after).longest_cell, (HEAD.len() + cell.len()) as u64);
    }

    #[test]
    fn text_in_runs_is_one_cell() {
        let runs = "<r><t>abcdefgh</t></r>".repeat(1000);
        let got = seen(&sheet(&format!("<c><is>{runs}</is></c><c/>")));
        assert!(got.longest_cell > runs.len() as u64, "{got:?}");
    }

    #[test]
    fn cell_ends_the_parser_would_not_see_do_not_count() {
        let run = "<r><t>abcdefgh</t></r>";
        for hidden in [
            // In a comment, CDATA, an attribute, an instruction.
            "<!-- </c><c> -->",
            "<![CDATA[</c><c>]]>",
            r#"<r a="</c><c>"></r>"#,
            "<?a </c><c> ?>",
            // Closing an element that is not the innermost one.
            "</c><c>",
            // Not the cell's end tag.
            r#"</c a=">"><c>"#,
            "<c></c>",
            "<c/>",
            "<a:b:c/>",
        ] {
            let body = format!("{run}{hidden}").repeat(200);
            let got = seen(&sheet(&format!("<c><is>{body}</is></c><c/>")));
            assert!(got.longest_cell >= body.len() as u64, "{hidden}: {got:?}");
        }
    }

    #[test]
    fn elements_and_gaps() {
        let got = seen("<a><b x='1'/><c>12345678901234567890</c></a>");
        assert_eq!(got.elements, 3);
        assert_eq!(got.longest_gap, 23);
        // A `<` inside a value hides the value's length.
        let odd = r#"<a x="<<<<"/>"#;
        let got = seen(odd);
        assert!(got.elements >= 5, "{got:?}");
        assert_eq!(got.longest_gap, odd.len() as u64);
    }
}
