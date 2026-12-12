// SPDX-License-Identifier: Apache-2.0
//! The bytes of a line or a `multiLine` file read without an `encoding`, when
//! they are not valid UTF-8, as Jackson's byte parser decodes them (Spark
//! 4.3.0, run: `2026-12-02-s4-r-3-json-utf8-probe.scala`, lines in
//! `2026-12-02-s4-r-3-json-text-probe2.scala`). With an `encoding` the text
//! is decoded first: a whole file reads a malformed byte as U+FFFD, a line
//! holding one is a corrupt record.

/// What a U+FFFD of the decoded text stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mark {
    /// A malformed sequence: the bytes up to and with the one that is not a
    /// continuation byte (a closing quote too), where Jackson reads on.
    Bad,
    /// An encoded surrogate, this UTF-16 unit: an error when the string is
    /// read, not when it is skipped (Spark 4.2 and later).
    Surrogate(u32),
    /// An ASCII character in an overlong form: never a quote or an escape.
    Char(char),
}

/// The bytes of [`decode`]'s text and the number of its marks.
pub(crate) fn sizes(bytes: &[u8]) -> (usize, usize) {
    let (mut text, mut marks) = (0_usize, 0_usize);
    walk(bytes, |c, mark| {
        text = text.saturating_add(c.len_utf8());
        marks = marks.saturating_add(usize::from(mark.is_some()));
    });
    (text, marks)
}

/// The text of `bytes` with its marks: their places in the text, in order.
/// Both are built at their sizes ([`sizes`]).
pub(crate) fn decode(bytes: &[u8]) -> (String, Vec<(usize, Mark)>) {
    let (text, count) = sizes(bytes);
    let mut out = String::with_capacity(text);
    let mut marks = Vec::with_capacity(count);
    walk(bytes, |c, mark| {
        if let Some(m) = mark {
            marks.push((out.len(), m));
        }
        out.push(c);
    });
    (out, marks)
}

/// Hands the characters of `bytes` to `put`, each with its mark.
fn walk(bytes: &[u8], mut put: impl FnMut(char, Option<Mark>)) {
    let mut rest = bytes;
    while let Some((&lead, _)) = rest.split_first() {
        let tail = match lead {
            0..0x80 => {
                put(char::from(lead), None);
                rest = &rest[1..];
                continue;
            }
            0xC0..0xE0 => 1,
            0xE0..0xF0 => 2,
            0xF0..0xF8 => 3,
            _ => 0,
        };
        let good = rest[1..]
            .iter()
            .take(tail)
            .take_while(|b| **b & 0xC0 == 0x80)
            .count();
        let used = rest.len().min(1 + tail.min(good + 1));
        let seq = &rest[..used];
        rest = &rest[used..];
        let mark = if tail == 0 || good < tail {
            Some(Mark::Bad)
        } else {
            let bits = u32::from(lead) & (0x3F >> tail);
            let code = seq[1..]
                .iter()
                .fold(bits, |c, b| c << 6 | u32::from(b & 0x3F));
            match (tail, code) {
                (1 | 2, 0..0x80) => char::from_u32(code).map(Mark::Char),
                (2, 0xD800..0xE000) => Some(Mark::Surrogate(code)),
                (3, 0x1_0000..0x11_0000) | (1 | 2, _) => {
                    if let Some(c) = char::from_u32(code) {
                        put(c, None);
                    }
                    None
                }
                _ => {
                    // Jackson's two chars of a four-byte sequence, unchecked:
                    // what is no character is `?` in Spark's string.
                    let c = code.wrapping_sub(0x1_0000);
                    let high = 0xD800 | (c.cast_signed() >> 10).cast_unsigned() & 0xFFFF;
                    let low = 0xDC00 | c & 0x3FF;
                    for unit in [high, low] {
                        put(char::from_u32(unit).unwrap_or('?'), None);
                    }
                    None
                }
            }
        };
        if mark.is_some() {
            put('\u{fffd}', mark);
        }
    }
}
