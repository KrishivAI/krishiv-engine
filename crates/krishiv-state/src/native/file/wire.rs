// SPDX-License-Identifier: Apache-2.0
//! The integers and byte strings of a data file, and a reader over them that never panics: files are
//! read after their checksum passed, but a decoder still refuses what does not fit.

use super::FormatError;

/// Appends `v` as a LEB128 varint.
pub(super) fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v.to_le_bytes()[0] | 0x80);
        v >>= 7;
    }
    out.push(v.to_le_bytes()[0]);
}

/// Appends a length as a varint.
pub(super) fn put_len(out: &mut Vec<u8>, len: usize) {
    // No supported target has a `usize` wider than 64 bits.
    put_varint(out, u64::try_from(len).unwrap_or(u64::MAX));
}

/// Appends a byte string with its length.
pub(super) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

/// The number of leading bytes `a` and `b` share.
pub(super) fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// Splits the CRC32C off the end of `framed` and checks it; `what` names the part in the error.
pub(super) fn check_crc<'a>(framed: &'a [u8], what: &str) -> Result<&'a [u8], FormatError> {
    let Some((body, stored)) = framed.split_last_chunk::<4>() else {
        return Err(FormatError::damaged(what, "it is too short"));
    };
    if krishiv_common::checksum::crc32c(body) == u32::from_le_bytes(*stored) {
        Ok(body)
    } else {
        Err(FormatError::damaged(what, "its checksum does not match"))
    }
}

/// The CRC32C at the end of `framed`, not checked.
pub(super) fn crc_of(framed: &[u8]) -> u32 {
    framed
        .last_chunk()
        .map_or(0, |crc| u32::from_le_bytes(*crc))
}

/// `sum` with the checksum at the end of the next part, `framed`, added ([`Sums`](super::Sums)).
pub(super) fn add_crc(sum: u32, framed: &[u8]) -> u32 {
    krishiv_common::checksum::crc32c_append(sum, &crc_of(framed).to_le_bytes())
}

/// Appends the CRC32C of all of `out`.
pub(super) fn put_crc(out: &mut Vec<u8>) {
    let crc = krishiv_common::checksum::crc32c(out);
    out.extend_from_slice(&crc.to_le_bytes());
}

/// Reads one part of a file from front to back.
#[derive(Debug, Clone)]
pub(super) struct Input<'a> {
    rest: &'a [u8],
    what: &'static str,
}

impl<'a> Input<'a> {
    pub(super) const fn new(rest: &'a [u8], what: &'static str) -> Self {
        Self { rest, what }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    pub(super) const fn remaining(&self) -> usize {
        self.rest.len()
    }

    pub(super) fn damaged(&self, why: &str) -> FormatError {
        FormatError::damaged(self.what, why)
    }

    pub(super) fn take(&mut self, n: usize) -> Result<&'a [u8], FormatError> {
        let Some((head, rest)) = self.rest.split_at_checked(n) else {
            return Err(self.damaged("it ends early"));
        };
        self.rest = rest;
        Ok(head)
    }

    pub(super) fn array<const N: usize>(&mut self) -> Result<[u8; N], FormatError> {
        let Some((head, rest)) = self.rest.split_first_chunk::<N>() else {
            return Err(self.damaged("it ends early"));
        };
        self.rest = rest;
        Ok(*head)
    }

    pub(super) fn u8(&mut self) -> Result<u8, FormatError> {
        self.array::<1>().map(|[b]| b)
    }

    pub(super) fn u16(&mut self) -> Result<u16, FormatError> {
        self.array().map(u16::from_le_bytes)
    }

    pub(super) fn u32(&mut self) -> Result<u32, FormatError> {
        self.array().map(u32::from_le_bytes)
    }

    pub(super) fn u64(&mut self) -> Result<u64, FormatError> {
        self.array().map(u64::from_le_bytes)
    }

    pub(super) fn varint(&mut self) -> Result<u64, FormatError> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            let bits = u64::from(b & 0x7f);
            if shift == 63 && bits > 1 {
                break;
            }
            v |= bits << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(self.damaged("a number is too long"))
    }

    pub(super) fn len(&mut self) -> Result<usize, FormatError> {
        let v = self.varint()?;
        usize::try_from(v).map_err(|_| self.damaged("a length is too large"))
    }

    /// A byte string with its length.
    pub(super) fn bytes(&mut self) -> Result<&'a [u8], FormatError> {
        let n = self.len()?;
        self.take(n)
    }

    /// Refuses bytes after the last field.
    pub(super) fn end(&self) -> Result<(), FormatError> {
        if self.is_empty() {
            Ok(())
        } else {
            Err(self.damaged("bytes follow its last field"))
        }
    }
}
