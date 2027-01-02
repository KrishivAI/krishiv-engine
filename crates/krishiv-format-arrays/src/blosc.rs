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

impl Inner {
    /// No stream decodes to more bytes than this for each of its own.
    fn most_per_byte(self) -> usize {
        match self {
            // A byte of 255 makes a match that much longer.
            Self::BloscLz | Self::Lz4 => 255,
            // A copy of 64 bytes takes 3, or 2 from nearby (at most 11).
            Self::Snappy => 64,
            // Two bits for a match of 258 bytes.
            Self::Zlib => 1032,
            // 4 bytes for a block of one repeated byte, at most 128 KiB.
            Self::Zstd => 32 * 1024,
        }
    }
}

fn corrupt() -> krishiv_io::FormatError {
    bad_chunk("a Blosc frame is damaged")
}

/// The bytes of the frame `src`, of which there may be at most `cap`.
pub(crate) fn decode(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let mut out = Vec::new();
    decode_to(src, cap, &mut out, &mut Vec::new())?;
    Ok(out)
}

/// [`decode`] into `out`, with `scratch` for the shuffled bytes of a block.
/// Both are empty at first and grow only with what was decompressed: the
/// sizes that a frame claims are not reserved.
fn decode_to(src: &[u8], cap: usize, out: &mut Vec<u8>, scratch: &mut Vec<u8>) -> FormatResult<()> {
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
        return Ok(());
    }
    if flags & STORED != 0 {
        let end = HEADER.checked_add(total).ok_or_else(corrupt)?;
        out.extend_from_slice(src.get(HEADER..end).ok_or_else(corrupt)?);
        return Ok(());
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
    // Every stream is in the frame, and long enough for what it has to give.
    for i in 0..blocks {
        let start = length_at(src, HEADER + 4 * i)?;
        let len = (total - i * block_size).min(block_size);
        let streams = streams(len);
        if start < starts_end || !len.is_multiple_of(streams) {
            return Err(corrupt());
        }
        let mut at = start;
        for _ in 0..streams {
            let stream;
            (stream, at) = stream_at(src, at)?;
            if len / streams / inner.most_per_byte() > stream.len() {
                return Err(corrupt());
            }
        }
    }
    for i in 0..blocks {
        let start = length_at(src, HEADER + 4 * i)?;
        let len = (total - i * block_size).min(block_size);
        let streams = streams(len);
        let elements = len / type_size;
        let by_byte = flags & BYTE_SHUFFLE != 0 && type_size > 1;
        let by_bit = flags & BIT_SHUFFLE != 0 && elements > 0 && elements.is_multiple_of(8);
        if !by_byte && !by_bit {
            read_streams(src, start, streams, inner, len, total, out)?;
            continue;
        }
        scratch.clear();
        read_streams(src, start, streams, inner, len, len, scratch)?;
        let at = out.len();
        grow(out, len, total);
        out.resize(at + len, 0);
        let block = out.get_mut(at..).unwrap_or_default();
        if by_byte {
            unshuffle(scratch, type_size, block);
        } else {
            bit_unshuffle(scratch, type_size, block);
        }
    }
    Ok(())
}

/// Makes room for `more` bytes in `out`, which will hold at most `most`.
fn grow(out: &mut Vec<u8>, more: usize, most: usize) {
    if more > out.capacity() - out.len() {
        let grown = out.len().saturating_mul(2).min(most).max(out.len() + more);
        out.reserve_exact(grown - out.len());
    }
}

/// The little-endian `i32` length or position at `at`.
fn length_at(src: &[u8], at: usize) -> FormatResult<usize> {
    let bytes = src.get(at..).and_then(|b| b.first_chunk::<4>());
    bytes
        .and_then(|b| usize::try_from(i32::from_le_bytes(*b)).ok())
        .ok_or_else(corrupt)
}

/// The stream behind the 4-byte length at `at`, and where it ends.
fn stream_at(src: &[u8], at: usize) -> FormatResult<(&[u8], usize)> {
    let len = length_at(src, at)?;
    let from = at.checked_add(4).ok_or_else(corrupt)?;
    let end = from.checked_add(len).ok_or_else(corrupt)?;
    Ok((src.get(from..end).ok_or_else(corrupt)?, end))
}

/// Appends to `out` the `len` bytes of a block, from its `streams` equally
/// long streams at `start`. `out` will hold at most `most`.
fn read_streams(
    src: &[u8],
    start: usize,
    streams: usize,
    inner: Inner,
    len: usize,
    most: usize,
    out: &mut Vec<u8>,
) -> FormatResult<()> {
    let len = len / streams;
    let mut at = start;
    for _ in 0..streams {
        let stream;
        (stream, at) = stream_at(src, at)?;
        if stream.len() == len {
            grow(out, len, most);
            out.extend_from_slice(stream);
            continue;
        }
        // These two can shrink by so much that `len` proves little: they give
        // what is there, up to `len`.
        let bytes = match inner {
            Inner::Zlib => Some(bounded::zlib(stream, len)?),
            Inner::Zstd => Some(bounded::zstd(stream, len)?),
            Inner::BloscLz | Inner::Lz4 | Inner::Snappy => None,
        };
        if let Some(bytes) = bytes {
            if bytes.len() != len {
                return Err(corrupt());
            }
            if out.is_empty() {
                *out = bytes;
            } else {
                grow(out, len, most);
                out.extend_from_slice(&bytes);
            }
            continue;
        }
        // These can be measured: no room for a stream that is damaged.
        let gives = match inner {
            Inner::BloscLz => blosclz_pieces(stream, len, |_, _| ()),
            Inner::Lz4 => bounded::lz4_len(stream, len),
            Inner::Snappy => bounded::snappy_len(stream, len),
            Inner::Zlib | Inner::Zstd => None,
        };
        if gives != Some(len) {
            return Err(corrupt());
        }
        let from = out.len();
        grow(out, len, most);
        out.resize(from + len, 0);
        let to = out.get_mut(from..).unwrap_or_default();
        let written = match inner {
            Inner::BloscLz => blosclz(stream, to),
            Inner::Lz4 => lz4_flex::block::decompress_into(stream, to).ok(),
            Inner::Snappy => snap::raw::Decoder::new().decompress(stream, to).ok(),
            Inner::Zlib | Inner::Zstd => None,
        };
        if written != Some(len) {
            return Err(corrupt());
        }
    }
    Ok(())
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
    blosclz_pieces(src, out.len(), |at, piece| match piece {
        Piece::Literals(literals) => out[at..at + literals.len()].copy_from_slice(literals),
        // Byte by byte: a match may overlap what it writes.
        Piece::Match { distance, len } => {
            for to in at..at + len {
                out[to] = out[to - distance];
            }
        }
    })
}

/// What a `BloscLZ` stream puts at one place.
enum Piece<'a> {
    Literals(&'a [u8]),
    /// `len` bytes from `distance` before the place, which is at least that.
    Match {
        distance: usize,
        len: usize,
    },
}

/// Gives `put` every piece of a `BloscLZ` stream and its place. Returns the
/// bytes of all pieces, `None` when the stream is damaged or they are more
/// than `most`; no piece ends past `most`.
fn blosclz_pieces(src: &[u8], most: usize, mut put: impl FnMut(usize, Piece<'_>)) -> Option<usize> {
    let mut input = src.iter();
    let mut at = 0_usize;
    // The first control byte is always a literal run.
    let mut control = usize::from(*input.next()? & 31);
    loop {
        if control < 32 {
            let len = control + 1;
            let literals = input.as_slice().get(..len)?;
            let end = at.checked_add(len).filter(|end| *end <= most)?;
            put(at, Piece::Literals(literals));
            input = input.as_slice().get(len..)?.iter();
            at = end;
        } else {
            let mut len = (control >> 5) - 1;
            if len == 6 {
                loop {
                    let more = usize::from(*input.next()?);
                    len = len.checked_add(more)?;
                    if len > most {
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
            if distance > at {
                return None;
            }
            let end = at.checked_add(len).filter(|end| *end <= most)?;
            put(at, Piece::Match { distance, len });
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

    /// A frame of one shuffled block of `total` bytes behind `stream`, whose
    /// length is said to be `len`.
    fn claims(total: i32, compressor: u8, len: i32, stream: &[u8]) -> Vec<u8> {
        let mut out = vec![2, 1, compressor << 5 | 0x11, 4];
        let size = i32::try_from(24 + stream.len()).unwrap();
        for n in [total, total, size, 20, len] {
            out.extend(n.to_le_bytes());
        }
        out.extend(stream);
        out
    }

    /// The error of `frame`, and the memory held for its bytes until then.
    fn refused(frame: &[u8]) -> usize {
        let (mut out, mut scratch) = (Vec::new(), Vec::new());
        assert!(super::decode_to(frame, usize::MAX, &mut out, &mut scratch).is_err());
        out.capacity() + scratch.capacity()
    }

    #[test]
    fn streams_are_checked_before_the_output_is_allocated() {
        for compressor in 0..5 {
            for (len, stream) in [(-1, &[][..]), (9, &[]), (0, &[]), (3, &[0; 3])] {
                let frame = claims(i32::MAX - 3, compressor, len, stream);
                assert_eq!(refused(&frame), 0, "{compressor} {len}");
            }
        }
        // Long enough for what they claim, but damaged.
        let stream = [0xa5; 8 << 10];
        for (compressor, total) in [
            (0, 1 << 20),
            (1, 1 << 20),
            (2, 1 << 19),
            (3, 1 << 23),
            (4, 1 << 23),
        ] {
            let frame = claims(total, compressor, 8 << 10, &stream);
            assert_eq!(refused(&frame), 0, "{compressor}");
        }
        // Whole streams that give four bytes less than the frame claims.
        let sevens = vec![7; 1 << 20];
        let mut lz = vec![0, 7, 7 << 5];
        // 1 literal, and a match of 9 + 4112 * 255 + 6 bytes.
        lz.extend([255; 4112]);
        lz.extend([6, 0]);
        assert_eq!(blosclz(&lz, &mut vec![0; 1 << 20]), Some(1 << 20));
        for (compressor, stream) in [
            (0, lz),
            (1, lz4_flex::block::compress(&sevens)),
            (2, snap::raw::Encoder::new().compress_vec(&sevens).unwrap()),
        ] {
            let len = i32::try_from(stream.len()).unwrap();
            let frame = claims((1 << 20) + 4, compressor, len, &stream);
            assert_eq!(refused(&frame), 0, "{compressor}");
        }
        assert_eq!(refused(&claims(1 << 28, 4, 8 << 10, &stream)), 0);
        // A whole stream that gives less than the frame claims.
        let short = zstd::bulk::compress(&vec![7; 1 << 20], 1).unwrap();
        let stream = [&short[..], &[0; 8 << 10]].concat();
        let len = i32::try_from(stream.len()).unwrap();
        assert_eq!(refused(&claims(1 << 28, 4, len, &stream)), 0);
    }

    /// A damaged block after good ones: only the good ones were held.
    #[test]
    fn the_output_grows_with_its_blocks() {
        let block = 1 << 16;
        let good = zstd::bulk::compress(&vec![0; block], 1).unwrap();
        let mut frame = vec![2, 1, 4 << 5 | 0x11, 4];
        let blocks = 64;
        let starts = 16 + 4 * blocks;
        let bad = starts + 4 + good.len();
        let size = bad + 4 + good.len();
        for n in [blocks * block, block, size, starts] {
            frame.extend(i32::try_from(n).unwrap().to_le_bytes());
        }
        frame.extend(i32::try_from(bad).unwrap().to_le_bytes().repeat(blocks - 1));
        let len = i32::try_from(good.len()).unwrap().to_le_bytes();
        frame.extend([&len[..], &good, &len, &vec![0xa5; good.len()]].concat());
        assert!(refused(&frame) <= 2 * block);
    }

    /// The most that each compressor can shrink is not taken for damage.
    #[test]
    fn long_runs_decode() {
        let zeros = vec![0; 8 << 20];
        let total = i32::try_from(zeros.len()).unwrap();
        let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::best());
        std::io::Write::write_all(&mut zlib, &zeros).unwrap();
        for (compressor, stream) in [
            (1, lz4_flex::block::compress(&zeros)),
            (2, snap::raw::Encoder::new().compress_vec(&zeros).unwrap()),
            (3, zlib.finish().unwrap()),
            (4, zstd::bulk::compress(&zeros, 19).unwrap()),
        ] {
            let len = i32::try_from(stream.len()).unwrap();
            let frame = claims(total, compressor, len, &stream);
            assert!(
                decode(&frame, zeros.len()).unwrap() == zeros,
                "{compressor}"
            );
        }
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
