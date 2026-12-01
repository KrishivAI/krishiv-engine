// SPDX-License-Identifier: Apache-2.0
//! How the records of a multi-line text end ([`Eol::Default`]): with the text's first line ending, as
//! Univocity's line separator detection does for Spark (`multiLine` without `lineSep`).

use super::{Cursor, Eol, Tokenizer};

/// A line ending found in a text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Newline {
    /// `\n`.
    Lf,
    /// `\r`.
    Cr,
    /// `\r\n`.
    CrLf,
}

impl Newline {
    /// The first line ending of `text`, inside quotes or not; `\n` for a text with none.
    #[must_use]
    pub fn of(text: &str) -> Self {
        let bytes = text.as_bytes();
        match memchr::memchr2(b'\r', b'\n', bytes) {
            Some(i) if bytes[i] == b'\r' => {
                if bytes.get(i.saturating_add(1)) == Some(&b'\n') {
                    Self::CrLf
                } else {
                    Self::Cr
                }
            }
            _ => Self::Lf,
        }
    }

    /// The ending's text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Lf => "\n",
            Self::Cr => "\r",
            Self::CrLf => "\r\n",
        }
    }

    /// Whether a bare `\n`, which is not the ending itself, still ends a record after a closing
    /// quote and is skipped where a record would begin (Univocity's normalized line break).
    pub(super) const fn bare_lf_breaks(self) -> bool {
        !matches!(self, Self::Lf)
    }

    /// The bytes this ending takes at the start of `rest`; 0 when it is not there.
    pub(super) fn len_at(self, rest: &str) -> usize {
        if rest.starts_with(self.as_str()) {
            self.as_str().len()
        } else {
            0
        }
    }

    /// The length of the unquoted value at the start of `rest`: up to the separator byte or this
    /// ending.
    pub(super) fn value_len(self, sep: u8, rest: &[u8]) -> usize {
        let first = self.as_str().as_bytes()[0];
        let mut from = 0;
        while let Some(i) = memchr::memchr2(sep, first, &rest[from..]) {
            let at = from.saturating_add(i);
            if rest[at] == sep || rest[at..].starts_with(self.as_str().as_bytes()) {
                return at;
            }
            from = at.saturating_add(1);
        }
        rest.len()
    }
}

impl Tokenizer {
    /// The tokenizer for the records of one file's `text`: under [`Eol::Default`], one that ends
    /// them with the text's first line ending.
    #[must_use]
    pub fn for_text(&self, text: &str) -> Self {
        let mut s = self.s.clone();
        if matches!(s.eol, Eol::Default) {
            s.eol = Eol::Detected(Newline::of(text));
        }
        Self::new(s)
    }

    /// Whether `rest` begins with a bare `\n` that breaks a record though it is not the file's
    /// line ending.
    pub(super) fn at_bare_lf(&self, rest: &str) -> bool {
        matches!(self.s.eol, Eol::Detected(n) if n.bare_lf_breaks()) && rest.starts_with('\n')
    }

    /// The position of the record at or after `pos`, past any bare `\n` there.
    pub(super) fn skip_bare_lfs(&self, text: &str, mut pos: usize) -> usize {
        while text.get(pos..).is_some_and(|rest| self.at_bare_lf(rest)) {
            pos = pos.saturating_add(1);
        }
        pos
    }

    /// Whether a closed quoted value is done at the cursor: a separator, the record's end, or a
    /// bare `\n` that breaks it.
    pub(super) fn ends_quoted(&self, c: &Cursor<'_>) -> bool {
        self.at_sep(c) || self.at_eol(c) || self.at_bare_lf(c.rest())
    }

    /// Consumes the line ending at the cursor inside a quoted value, which reads as `\n`: any of
    /// the three under [`Eol::Default`], only the file's own when it was detected.
    pub(super) fn quoted_line_break(&self, c: &mut Cursor<'_>) -> bool {
        let len = match self.s.eol {
            Eol::Default if c.rest().starts_with("\r\n") => 2,
            Eol::Default if c.rest().starts_with('\r') => 1,
            Eol::Detected(n) if n.bare_lf_breaks() && c.rest().starts_with(n.as_str()) => {
                n.as_str().len()
            }
            _ => return false,
        };
        c.pos = c.pos.saturating_add(len);
        true
    }
}
