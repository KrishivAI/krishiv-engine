// SPDX-License-Identifier: Apache-2.0
//! Reads frames of c-blosc 1.x, the default compressor of Zarr V2.
//!
//! A frame is a 16-byte header, the start of every block, and the blocks. A
//! block is one stream, or one stream per byte of the element, each stored
//! raw or compressed, and is shuffled as a whole by byte or by bit.

use krishiv_io::FormatResult;

use crate::bounded;
use crate::error::{bad_chunk, too_large, unsupported};

const HEADER: usize = 16;
const BYTE_SHUFFLE: u8 = 0x1;
const STORED: u8 = 0x2;
const BIT_SHUFFLE: u8 = 0x4;
const DELTA: u8 = 0x8;
const NOT_SPLIT: u8 = 0x10;
/// Elements wider than this are never split into streams.
const MAX_SPLITS: usize = 16;
/// Blocks with fewer elements than this are never split.
const MIN_SPLIT_ELEMENTS: usize = 128;
/// Bytes a `BloscLZ` far match starts behind.
const FAR_DISTANCE: usize = 8191;

/// The compressor of the streams.
#[derive(Clone, Copy)]
enum Inner {
    BloscLz,
    Lz4,
    Snappy,
    Zlib,
    Zstd,
}

fn corrupt() -> krishiv_io::FormatError {
    bad_chunk("a Blosc frame is damaged")
}

/// The bytes of the frame `src`, of which there may be at most `cap`.
pub(crate) fn decode(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let (Some(&version), Some(&flags), Some(&type_size)) = (src.first(), src.get(2), src.get(3))
    else {
        return Err(corrupt());
    };
    match version {
        1 | 2 => {}
        4.. => return Err(unsupported("Blosc2 frames")),
        _ => return Err(corrupt()),
    }
    let type_size = usize::from(type_size).max(1);
    let total = length_at(src, 4)?;
    let block_size = length_at(src, 8)?;
    let stored_size = length_at(src, 12)?;
    let src = src.get(..stored_size).ok_or_else(corrupt)?;
    if stored_size < HEADER {
        return Err(corrupt());
    }
    if flags & DELTA != 0 {
        return Err(unsupported("the Blosc delta filter"));
    }
    if flags & BYTE_SHUFFLE != 0 && flags & BIT_SHUFFLE != 0 {
        return Err(corrupt());
    }
    if total > cap {
        return Err(too_large("blosc", cap));
    }
    if total == 0 {
        return Ok(Vec::new());
    }
    if flags & STORED != 0 {
        let end = HEADER.checked_add(total).ok_or_else(corrupt)?;
        return Ok(src.get(HEADER..end).ok_or_else(corrupt)?.to_vec());
    }
    let inner = match flags >> 5 {
        0 => Inner::BloscLz,
        1 => Inner::Lz4,
        2 => Inner::Snappy,
        3 => Inner::Zlib,
        4 => Inner::Zstd,
        other => return Err(unsupported(format!("Blosc compressor number {other}"))),
    };
    if block_size == 0 || block_size > total {
        return Err(corrupt());
    }
    // Every block has a start in the frame: refuse before allocating `total`.
    let blocks = total.div_ceil(block_size);
    let starts_end = blocks.checked_mul(4).and_then(|n| n.checked_add(HEADER));
    let starts_end = starts_end
        .filter(|end| *end <= src.len())
        .ok_or_else(corrupt)?;
    // The last block, when it is shorter, is never split.
    let split = flags & NOT_SPLIT == 0
        && type_size <= MAX_SPLITS
        && block_size / type_size >= MIN_SPLIT_ELEMENTS;
    let streams = |len: usize| {
        if split && len == block_size {
            type_size
        } else {
            1
        }
    };
    // Each stream of a block has a 4-byte length, after the table of starts.
    for i in 0..blocks {
        let start = length_at(src, HEADER + 4 * i)?;
        let len = (total - i * block_size).min(block_size);
        let end = start.checked_add(4 * streams(len));
        if start < starts_end || end.is_none_or(|end| end > src.len()) {
            return Err(corrupt());
        }
    }
    let mut out = vec![0; total];
    let mut scratch = Vec::new();
    for (i, block) in out.chunks_mut(block_size).enumerate() {
        let start = length_at(src, HEADER + 4 * i)?;
        let streams = streams(block.len());
        let elements = block.len() / type_size;
        let by_byte = flags & BYTE_SHUFFLE != 0 && type_size > 1;
        let by_bit = flags & BIT_SHUFFLE != 0 && elements > 0 && elements.is_multiple_of(8);
        if !by_byte && !by_bit {
            read_streams(src, start, streams, inner, block)?;
            continue;
        }
        scratch.resize(block.len(), 0);
        read_streams(src, start, streams, inner, &mut scratch)?;
        if by_byte {
            unshuffle(&scratch, type_size, block);
        } else {
            bit_unshuffle(&scratch, type_size, block);
        }
    }
    Ok(out)
}

/// The little-endian `i32` length or position at `at`.
fn length_at(src: &[u8], at: usize) -> FormatResult<usize> {
    let bytes = src.get(at..).and_then(|b| b.first_chunk::<4>());
    bytes
        .and_then(|b| usize::try_from(i32::from_le_bytes(*b)).ok())
        .ok_or_else(corrupt)
}

/// Fills `block` from the `streams` equally long streams at `start`.
fn read_streams(
    src: &[u8],
    start: usize,
    streams: usize,
    inner: Inner,
    block: &mut [u8],
) -> FormatResult<()> {
    if !block.len().is_multiple_of(streams) {
        return Err(corrupt());
    }
    let mut at = start;
    for out in block.chunks_mut(block.len() / streams) {
        let len = length_at(src, at)?;
        let from = at.checked_add(4).ok_or_else(corrupt)?;
        at = from.checked_add(len).ok_or_else(corrupt)?;
        let stream = src.get(from..at).ok_or_else(corrupt)?;
        if len == out.len() {
            out.copy_from_slice(stream);
            continue;
        }
        let written = match inner {
            Inner::BloscLz => blosclz(stream, out),
            Inner::Lz4 => lz4_flex::block::decompress_into(stream, out).ok(),
            Inner::Snappy => snap::raw::Decoder::new().decompress(stream, out).ok(),
            Inner::Zlib => Some(fill(out, &bounded::zlib(stream, out.len())?)),
            Inner::Zstd => Some(fill(out, &bounded::zstd(stream, out.len())?)),
        };
        if written != Some(out.len()) {
            return Err(corrupt());
        }
    }
    Ok(())
}

/// Copies `bytes` to `out` when they fill it; returns how many there are.
fn fill(out: &mut [u8], bytes: &[u8]) -> usize {
    if bytes.len() == out.len() {
        out.copy_from_slice(bytes);
    }
    bytes.len()
}

/// Puts byte `b` of element `i`, stored at `b * elements + i`, back. Bytes
/// after the last whole element are not shuffled.
pub(crate) fn unshuffle(src: &[u8], size: usize, out: &mut [u8]) {
    let elements = out.len() / size;
    let whole = elements * size;
    if elements > 0 {
        for (b, plane) in src[..whole].chunks_exact(elements).enumerate() {
            for (value, element) in plane.iter().zip(out.chunks_exact_mut(size)) {
                element[b] = *value;
            }
        }
    }
    out[whole..].copy_from_slice(&src[whole..]);
}

/// Puts the bits back: bit `j` of byte `b` of every element is a row of
/// `elements / 8` bytes, the first element in the lowest bit. Bytes after the
/// last whole group of eight elements are not shuffled.
fn bit_unshuffle(src: &[u8], size: usize, out: &mut [u8]) {
    let groups = out.len() / size / 8;
    let whole = groups * 8 * size;
    out[..whole].fill(0);
    if groups > 0 {
        for (row, bits) in src[..whole].chunks_exact(groups).enumerate() {
            let (b, j) = (row / 8, row % 8);
            for (byte, group) in bits.iter().zip(out.chunks_exact_mut(8 * size)) {
                for (i, element) in group.chunks_exact_mut(size).enumerate() {
                    element[b] |= ((byte >> i) & 1) << j;
                }
            }
        }
    }
    out[whole..].copy_from_slice(&src[whole..]);
}

/// Decompresses one `BloscLZ` stream into `out`; returns the bytes written,
/// `None` when the stream is damaged.
fn blosclz(src: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut input = src.iter();
    let mut at = 0_usize;
    // The first control byte is always a literal run.
    let mut control = usize::from(*input.next()? & 31);
    loop {
        if control < 32 {
            let len = control + 1;
            let literals = input.as_slice().get(..len)?;
            out.get_mut(at..at.checked_add(len)?)?
                .copy_from_slice(literals);
            input = input.as_slice().get(len..)?.iter();
            at += len;
        } else {
            let mut len = (control >> 5) - 1;
            if len == 6 {
                loop {
                    let more = usize::from(*input.next()?);
                    len = len.checked_add(more)?;
                    if len > out.len() {
                        return None;
                    }
                    if more != 255 {
                        break;
                    }
                }
            }
            len = len.checked_add(3)?;
            let high = (control & 31) << 8;
            let low = usize::from(*input.next()?);
            let distance = if low == 255 && high == 31 << 8 {
                let far = (usize::from(*input.next()?) << 8) + usize::from(*input.next()?);
                far + FAR_DISTANCE + 1
            } else {
                high + low + 1
            };
            let from = at.checked_sub(distance)?;
            let end = at.checked_add(len).filter(|end| *end <= out.len())?;
            // Byte by byte: a match may overlap what it writes.
            for i in 0..len {
                out[at + i] = out[from + i];
            }
            at = end;
        }
        match input.next() {
            Some(next) => control = usize::from(*next),
            None => return Some(at),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{STORED, bit_unshuffle, blosclz, decode, unshuffle};

    #[test]
    fn unshuffles_keep_trailing_bytes() {
        let mut out = [0; 7];
        unshuffle(&[1, 2, 3, 4, 5, 6, 7], 3, &mut out);
        assert_eq!(out, [1, 3, 5, 2, 4, 6, 7]);

        // Eight 1-byte elements 0..8: three rows of bits, then zeros.
        let mut out = [9; 9];
        bit_unshuffle(
            &[0b1010_1010, 0b1100_1100, 0b1111_0000, 0, 0, 0, 0, 0, 42],
            1,
            &mut out,
        );
        assert_eq!(out, [0, 1, 2, 3, 4, 5, 6, 7, 42]);
    }

    #[test]
    fn blosclz_runs() {
        // Two literals, then a match of 6 bytes at distance 2.
        let mut out = [0; 8];
        assert_eq!(blosclz(&[1, b'a', b'b', 4 << 5, 1], &mut out), Some(8));
        assert_eq!(&out, b"abababab");
        // A match before the start, and one past the end.
        assert_eq!(blosclz(&[0, b'a', 1 << 5, 9], &mut out), None);
        assert_eq!(blosclz(&[0, b'a', 7 << 5, 255, 0, 0], &mut out), None);
    }

    #[test]
    fn damaged_frames_are_errors() {
        assert!(decode(&[], 10).is_err());
        assert!(decode(&[2, 1, STORED, 1, 4, 0, 0, 0, 4, 0, 0, 0, 20, 0, 0, 0], 10).is_err());
        // A huge claimed size with one-byte blocks.
        let mut frame = vec![2, 1, 0, 1];
        for n in [i32::MAX, 1, 16] {
            frame.extend(n.to_le_bytes());
        }
        assert!(decode(&frame, usize::MAX).is_err());
    }

    /// One stored stream of two bytes, with the parts a damaged frame changes.
    fn frame(version: u8, flags: u8, stored: i32, start: i32) -> Vec<u8> {
        let mut out = vec![version, 1, flags, 1];
        for n in [2, 2, stored, start, 2] {
            out.extend(n.to_le_bytes());
        }
        out.extend([7, 8]);
        out
    }

    #[test]
    fn headers_and_block_starts_are_checked() {
        assert_eq!(decode(&frame(2, 0, 26, 20), 2).unwrap(), [7, 8]);
        for bad in [
            frame(0, 0, 26, 20),
            frame(3, 0, 26, 20),
            frame(4, 0, 26, 20),
            frame(2, 0x8, 26, 20),
            frame(2, 0x5, 26, 20),
            frame(2, 0, 26, 16),
            frame(2, 0, 26, 23),
        ] {
            assert!(decode(&bad, 2).is_err(), "{bad:?}");
        }
        let mut empty = vec![2, 1, 0, 1];
        empty.extend([0; 12]);
        assert!(decode(&empty, 2).is_err());
    }
}
