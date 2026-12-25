// SPDX-License-Identifier: Apache-2.0

//! LZO1X block decompression for the `LZO` codec of ORC and Parquet (the format
//! `lzo1x_decompress_safe` reads, as Hadoop's `LzoCodec` writes it inside ORC blocks and Parquet
//! pages). Krishiv's own, in place of the `lzokay-native`
//! crate: every read of the input and every back-reference is checked, and the output stops at the
//! block size the caller gives, so a corrupt block is an error, never a panic or an unbounded allocation.

/// Why an LZO block did not decompress.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum LzoError {
    /// The block ended inside an instruction.
    #[error("LZO input ended inside an instruction")]
    InputOverrun,
    /// The block decompresses past the block size given.
    #[error("LZO output exceeds the block size {0}")]
    OutputOverrun(usize),
    /// A back-reference points before the start of the output.
    #[error("LZO back-reference before the start of the output")]
    LookbehindOverrun,
    /// The end-of-stream marker is missing or bytes follow it.
    #[error("LZO stream has no end marker or bytes after it")]
    BadEnd,
}

struct Input<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Input<'_> {
    fn byte(&mut self) -> Result<u8, LzoError> {
        let b = *self.bytes.get(self.pos).ok_or(LzoError::InputOverrun)?;
        self.pos += 1;
        Ok(b)
    }

    fn le16(&mut self) -> Result<usize, LzoError> {
        let lo = usize::from(self.byte()?);
        let hi = usize::from(self.byte()?);
        Ok(lo | (hi << 8))
    }

    /// A length extension: each zero byte adds 255, then the first non-zero byte is added.
    fn extended(&mut self) -> Result<usize, LzoError> {
        let mut len = 0usize;
        loop {
            match self.byte()? {
                0 => len = len.checked_add(255).ok_or(LzoError::InputOverrun)?,
                b => {
                    return len
                        .checked_add(usize::from(b))
                        .ok_or(LzoError::InputOverrun);
                }
            }
        }
    }

    fn take(&mut self, n: usize) -> Result<&[u8], LzoError> {
        let end = self.pos.checked_add(n).ok_or(LzoError::InputOverrun)?;
        let s = self
            .bytes
            .get(self.pos..end)
            .ok_or(LzoError::InputOverrun)?;
        self.pos = end;
        Ok(s)
    }
}

fn copy_literals(
    input: &mut Input<'_>,
    n: usize,
    out: &mut Vec<u8>,
    max: usize,
) -> Result<(), LzoError> {
    if out.len().saturating_add(n) > max {
        return Err(LzoError::OutputOverrun(max));
    }
    out.extend_from_slice(input.take(n)?);
    Ok(())
}

fn copy_match(out: &mut Vec<u8>, dist: usize, len: usize, max: usize) -> Result<(), LzoError> {
    if dist == 0 || dist > out.len() {
        return Err(LzoError::LookbehindOverrun);
    }
    if out.len().saturating_add(len) > max {
        return Err(LzoError::OutputOverrun(max));
    }
    let start = out.len() - dist;
    // Byte by byte: the match may overlap the bytes it produces.
    for i in 0..len {
        let b = out[start + i];
        out.push(b);
    }
    Ok(())
}

/// Decompresses one LZO1X block into `out` (cleared first), at most `max` bytes.
pub(crate) fn decompress(src: &[u8], max: usize, out: &mut Vec<u8>) -> Result<(), LzoError> {
    out.clear();
    let mut input = Input { bytes: src, pos: 0 };
    // `state`: literals copied after the last instruction (0..=3), or 4 after a literal run.
    let mut state: usize = 0;
    match src.first() {
        Some(&first) if first >= 22 => {
            input.pos = 1;
            copy_literals(&mut input, usize::from(first) - 17, out, max)?;
            state = 4;
        }
        Some(&first) if first >= 18 => {
            input.pos = 1;
            state = usize::from(first) - 17;
            copy_literals(&mut input, state, out, max)?;
        }
        _ => {}
    }
    loop {
        let inst = usize::from(input.byte()?);
        let (dist, len, next) = if inst >= 64 {
            // M2: 3..=8 bytes within 2 KiB.
            let dist = (usize::from(input.byte()?) << 3) + ((inst >> 2) & 7) + 1;
            (dist, (inst >> 5) + 1, inst & 3)
        } else if inst >= 32 {
            // M3: within 16 KiB.
            let mut len = inst & 31;
            if len == 0 {
                len = 31 + input.extended()?;
            }
            let v = input.le16()?;
            ((v >> 2) + 1, len + 2, v & 3)
        } else if inst >= 16 {
            // M4: 16..48 KiB back, or the end of the stream.
            let mut len = inst & 7;
            if len == 0 {
                len = 7 + input.extended()?;
            }
            let v = input.le16()?;
            let dist = ((inst & 8) << 11) + (v >> 2);
            if dist == 0 {
                if len + 2 != 3 || input.pos != src.len() {
                    return Err(LzoError::BadEnd);
                }
                return Ok(());
            }
            (dist + 16384, len + 2, v & 3)
        } else if state == 0 {
            // A literal run.
            let len = if inst == 0 {
                15 + input.extended()? + 3
            } else {
                inst + 3
            };
            copy_literals(&mut input, len, out, max)?;
            state = 4;
            continue;
        } else if state != 4 {
            // M1: 2 bytes within 1 KiB, after a short literal copy.
            let dist = (inst >> 2) + (usize::from(input.byte()?) << 2) + 1;
            (dist, 2, inst & 3)
        } else {
            // M1 after a literal run: 3 bytes, 2..3 KiB back.
            let dist = (inst >> 2) + (usize::from(input.byte()?) << 2) + 2049;
            (dist, 3, inst & 3)
        };
        copy_match(out, dist, len, max)?;
        state = next;
        copy_literals(&mut input, next, out, max)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const END: [u8; 3] = [0x11, 0x00, 0x00];

    fn run(src: &[u8], max: usize) -> Result<Vec<u8>, LzoError> {
        let mut out = vec![9, 9];
        decompress(src, max, &mut out).map(|()| out)
    }

    #[test]
    fn literals_only() {
        let mut src = vec![17 + 5];
        src.extend_from_slice(b"hello");
        src.extend_from_slice(&END);
        assert_eq!(run(&src, 100).unwrap(), b"hello");
    }

    #[test]
    fn m2_match_overlapping_and_trailing_literals() {
        // "abcde", then 3 bytes from 5 back, then 1 literal "z", then 4 bytes from 1 back.
        let mut src = vec![17 + 5];
        src.extend_from_slice(b"abcde");
        src.extend_from_slice(&[0x40 | (4 << 2) | 1, 0x00, b'z']);
        // M2 len 4 (inst>>5 = 3), dist 1: low bits 0, high byte 0, no trailing literals.
        src.extend_from_slice(&[0x60, 0x00]);
        src.extend_from_slice(&END);
        assert_eq!(run(&src, 100).unwrap(), b"abcdeabczzzzz");
    }

    #[test]
    fn literal_run_then_m3_with_extended_length() {
        // State 0 at start: inst 1 is a literal run of 4.
        let mut src = vec![0x01];
        src.extend_from_slice(b"wxyz");
        // M3 with extended length: len = 31 + 2 + 2 = 35, dist 4 (v = 3 << 2).
        src.extend_from_slice(&[0x20, 0x02, 0x0c, 0x00]);
        src.extend_from_slice(&END);
        let out = run(&src, 100).unwrap();
        assert_eq!(out.len(), 4 + 35);
        assert!(out.chunks(4).all(|c| c == &b"wxyz"[..c.len()]));
    }

    #[test]
    fn corrupt_blocks_are_errors() {
        // Truncated literals.
        assert_eq!(run(&[17 + 5, b'h'], 100), Err(LzoError::InputOverrun));
        // Back-reference before the output start.
        let mut src = vec![17 + 1, b'a', 0x40 | (4 << 2), 0x00];
        src.extend_from_slice(&END);
        assert_eq!(run(&src, 100), Err(LzoError::LookbehindOverrun));
        // Output past the block size.
        let mut src = vec![17 + 5];
        src.extend_from_slice(b"hello");
        src.extend_from_slice(&END);
        assert_eq!(run(&src, 4), Err(LzoError::OutputOverrun(4)));
        // No end marker, or bytes after it.
        assert_eq!(run(&[17 + 1, b'a'], 100), Err(LzoError::InputOverrun));
        let mut src = vec![17 + 1, b'a'];
        src.extend_from_slice(&END);
        src.push(0);
        assert_eq!(run(&src, 100), Err(LzoError::BadEnd));
        // Empty input.
        assert_eq!(run(&[], 100), Err(LzoError::InputOverrun));
    }
}
