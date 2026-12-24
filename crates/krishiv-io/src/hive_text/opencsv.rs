// SPDX-License-Identifier: Apache-2.0
//! The fields of one line as `OpenCSVSerde` reads them: the parser of opencsv 2.3, quirks included. The
//! serde gives it one line at a time, so a quoted field never spans lines: an open quote drops the rest.

/// The three special characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Csv {
    pub(super) separator: char,
    pub(super) quote: char,
    pub(super) escape: char,
}

/// Java's `Character.isWhitespace`.
fn whitespace(c: char) -> bool {
    matches!(c, '\t'..='\r' | '\u{1c}'..='\u{1f}')
        || (c.is_whitespace() && !matches!(c, '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}'))
}

impl Csv {
    /// The fields of `line`: none for an empty line, and without the last when its quote stays open.
    pub(super) fn split(self, line: &str) -> Vec<String> {
        let mut fields = Vec::new();
        if line.is_empty() {
            return fields;
        }
        let mut field = String::new();
        let (mut quoted, mut in_field) = (false, false);
        // Java counts UTF-16 units.
        let mut at = 0;
        let mut before = None;
        let mut chars = line.chars().peekable();
        while let Some(c) = chars.next() {
            let inside = quoted || in_field;
            let next = chars.peek().copied();
            let mut last = c;
            if c == self.escape {
                if let Some(n) = next.filter(|&n| inside && (n == self.quote || n == self.escape)) {
                    field.push(n);
                    chars.next();
                    at += n.len_utf16();
                    last = n;
                }
            } else if c == self.quote {
                if inside && next == Some(self.quote) {
                    field.push(c);
                    chars.next();
                    at += c.len_utf16();
                } else {
                    // A quote in the middle of a field stays, but spaces before it go.
                    if at > 2
                        && before != Some(self.separator)
                        && next.is_some_and(|n| n != self.separator)
                    {
                        if !field.is_empty() && field.chars().all(whitespace) {
                            field.clear();
                        } else {
                            field.push(c);
                        }
                    }
                    quoted = !quoted;
                }
                in_field = !in_field;
            } else if c == self.separator && !quoted {
                fields.push(std::mem::take(&mut field));
                in_field = false;
            } else {
                field.push(c);
                in_field = true;
            }
            at += c.len_utf16();
            before = Some(last);
        }
        if !quoted {
            fields.push(field);
        }
        fields
    }
}
