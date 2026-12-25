// SPDX-License-Identifier: Apache-2.0
//! Bounded reads of a byte slice: a read past the end is `None`.

use super::MAX_TEXT;

/// `N` bytes at `at`.
pub(super) fn array<const N: usize>(b: &[u8], at: usize) -> Option<[u8; N]> {
    b.get(at..at.checked_add(N)?)?.try_into().ok()
}

pub(super) fn be16(b: &[u8], at: usize) -> Option<u16> {
    array(b, at).map(u16::from_be_bytes)
}

pub(super) fn be32(b: &[u8], at: usize) -> Option<u32> {
    array(b, at).map(u32::from_be_bytes)
}

pub(super) fn be64(b: &[u8], at: usize) -> Option<u64> {
    array(b, at).map(u64::from_be_bytes)
}

pub(super) fn le16(b: &[u8], at: usize) -> Option<u16> {
    array(b, at).map(u16::from_le_bytes)
}

pub(super) fn le32(b: &[u8], at: usize) -> Option<u32> {
    array(b, at).map(u32::from_le_bytes)
}

pub(super) fn le64(b: &[u8], at: usize) -> Option<u64> {
    array(b, at).map(u64::from_le_bytes)
}

/// Everything from `at` on; empty past the end.
pub(super) fn from(b: &[u8], at: usize) -> &[u8] {
    b.get(at..).unwrap_or_default()
}

/// At most `len` bytes from `at`, cut at the end of `b`: a header may promise more than a cut file has.
pub(super) fn window(b: &[u8], at: usize, len: u64) -> &[u8] {
    let rest = from(b, at);
    let len = usize::try_from(len).unwrap_or(usize::MAX);
    rest.get(..len).unwrap_or(rest)
}

/// `units` of `1 / per_second` seconds as milliseconds, rounded down; `None` for a zero rate or an overflow.
pub(super) fn millis(units: u64, per_second: u64) -> Option<i64> {
    let ms = u128::from(units)
        .checked_mul(1000)?
        .checked_div(u128::from(per_second))?;
    i64::try_from(ms).ok()
}

/// A positive number as an `i32`; a header's 0 means "not said".
pub(super) fn positive(v: impl TryInto<i32>) -> Option<i32> {
    v.try_into().ok().filter(|&v| v > 0)
}

/// A header's text: up to the first NUL, trimmed, at most [`MAX_TEXT`] bytes, printable ASCII only.
pub(super) fn text(b: &[u8]) -> Option<String> {
    let b = b.split(|&c| c == 0).next()?;
    let b = b.get(..MAX_TEXT).unwrap_or(b).trim_ascii();
    let ok = !b.is_empty() && b.iter().all(|c| matches!(c, 0x20..=0x7E));
    ok.then(|| String::from_utf8_lossy(b).into_owned())
}

/// The chunks of a RIFF or IFF file: id, content, and where the next one starts. A chunk is padded to an even
/// length.
pub(super) struct Chunks<'a> {
    pub(super) bytes: &'a [u8],
    pub(super) big_endian: bool,
}

impl<'a> Iterator for Chunks<'a> {
    type Item = ([u8; 4], u32, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let id = array(self.bytes, 0)?;
        let len = if self.big_endian {
            be32(self.bytes, 4)?
        } else {
            le32(self.bytes, 4)?
        };
        let content = window(self.bytes, 8, u64::from(len));
        self.bytes = from(self.bytes, 8 + content.len() + content.len() % 2);
        Some((id, len, content))
    }
}
