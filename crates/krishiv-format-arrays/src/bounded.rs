// SPDX-License-Identifier: Apache-2.0
//! Decompressors that stop at a size limit, so a small damaged or hostile
//! chunk cannot fill the memory.

use std::io::{ErrorKind, Read};

use krishiv_io::FormatResult;

use crate::error::{bad_chunk, too_large};

/// The next byte of `src`.
fn byte(src: &mut &[u8]) -> Option<usize> {
    let (&b, rest) = src.split_first()?;
    *src = rest;
    Some(usize::from(b))
}

/// The number at the start of `src`, in groups of seven bits, the lowest first.
pub(crate) fn varint(src: &mut &[u8]) -> Option<usize> {
    let (mut n, mut shift) = (0, 0);
    loop {
        let b = byte(src)?;
        let bits = b & 0x7f;
        let placed = bits.checked_shl(shift)?;
        if placed >> shift != bits {
            return None;
        }
        n |= placed;
        if b < 0x80 {
            return Some(n);
        }
        shift += 7;
    }
}

/// The bytes that the LZ4 block `src` decodes to, found without decoding it:
/// room is made only for a block that is whole. `None` when it is damaged or
/// gives more than `most`.
pub(crate) fn lz4_len(mut src: &[u8], most: usize) -> Option<usize> {
    // A length of 15 goes on in the bytes that follow, up to one below 255.
    let length = |src: &mut &[u8], mut len: usize| {
        if len == 15 {
            loop {
                let more = byte(src)?;
                len = len.checked_add(more).filter(|n| *n <= most)?;
                if more != 255 {
                    break;
                }
            }
        }
        Some(len)
    };
    let mut at = 0_usize;
    loop {
        let token = byte(&mut src)?;
        let literals = length(&mut src, token >> 4)?;
        src = src.get(literals..)?;
        at = at.checked_add(literals).filter(|n| *n <= most)?;
        if src.is_empty() {
            return Some(at);
        }
        let (distance, rest) = src.split_first_chunk::<2>()?;
        src = rest;
        if !(1..=at).contains(&usize::from(u16::from_le_bytes(*distance))) {
            return None;
        }
        let len = length(&mut src, token & 15)?.checked_add(4)?;
        at = at.checked_add(len).filter(|n| *n <= most)?;
    }
}

/// [`lz4_len`] for a raw Snappy block.
pub(crate) fn snappy_len(mut src: &[u8], most: usize) -> Option<usize> {
    let number = |src: &mut &[u8], bytes: usize| {
        (0..bytes).try_fold(0, |n, i| {
            Some(n | byte(src)?.checked_shl(8 * u32::try_from(i).ok()?)?)
        })
    };
    // The decoder takes a 32-bit length in at most five bytes, no other.
    let stored = src.len();
    let total = varint(&mut src).filter(|n| *n <= most && u32::try_from(*n).is_ok())?;
    if stored - src.len() > 5 {
        return None;
    }
    let mut at = 0_usize;
    while !src.is_empty() {
        let tag = byte(&mut src)?;
        let high = tag >> 2;
        let (distance, len) = match tag & 3 {
            0 => {
                let len = match high {
                    0..60 => high,
                    _ => number(&mut src, high - 59)?,
                };
                let len = len.checked_add(1)?;
                src = src.get(len..)?;
                (None, len)
            }
            1 => {
                let distance = (tag >> 5) << 8 | byte(&mut src)?;
                (Some(distance), (high & 7) + 4)
            }
            2 => (Some(number(&mut src, 2)?), high + 1),
            _ => (Some(number(&mut src, 4)?), high + 1),
        };
        if distance.is_some_and(|d| !(1..=at).contains(&d)) {
            return None;
        }
        at = at.checked_add(len).filter(|n| *n <= total)?;
    }
    (at == total).then_some(total)
}

/// Everything `reader` gives, at most `cap` bytes. Never reserves more than
/// `cap`.
fn read(codec: &str, mut reader: impl Read, cap: usize) -> FormatResult<Vec<u8>> {
    let mut out = Vec::new();
    let mut buffer = [0; 8 * 1024];
    loop {
        let n = match reader.read(&mut buffer) {
            Ok(0) => return Ok(out),
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(bad_chunk(format!("a {codec} chunk is damaged: {e}"))),
        };
        if n > cap - out.len() {
            return Err(too_large(codec, cap));
        }
        if n > out.capacity() - out.len() {
            let grown = out.len().saturating_mul(2).max(out.len() + n).min(cap);
            out.reserve_exact(grown - out.len());
        }
        out.extend_from_slice(buffer.get(..n).unwrap_or_default());
    }
}

#[cfg(feature = "zarr")]
pub(crate) fn gzip(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    read("gzip", flate2::read::MultiGzDecoder::new(src), cap)
}

pub(crate) fn zlib(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let mut decoder = flate2::read::ZlibDecoder::new(src);
    let out = read("zlib", &mut decoder, cap)?;
    if u64::try_from(src.len()).ok() != Some(decoder.total_in()) {
        return Err(bad_chunk("a zlib chunk has bytes after its stream"));
    }
    Ok(out)
}

pub(crate) fn bz2(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    read("bz2", bzip2::read::MultiBzDecoder::new(src), cap)
}

pub(crate) fn zstd(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let damaged = |e| bad_chunk(format!("a zstd chunk is damaged: {e}"));
    let mut decoder = zstd::stream::read::Decoder::with_buffer(src).map_err(damaged)?;
    // A frame names the window it needs. Streaming writers use several MiB for
    // small chunks too, so 8 MiB (RFC 8878) is always allowed; libzstd's own
    // limit of 128 MiB only for chunks that large.
    let window = cap.checked_next_power_of_two().map_or(27, usize::ilog2);
    decoder
        .window_log_max(window.clamp(23, 27))
        .map_err(damaged)?;
    read("zstd", decoder, cap)
}

/// `numcodecs.lz4`: the decoded size as a little-endian `u32`, then one block.
#[cfg(feature = "zarr")]
pub(crate) fn lz4(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let bad = || bad_chunk("an lz4 chunk is damaged");
    let (size, block) = src.split_first_chunk::<4>().ok_or_else(bad)?;
    let size = usize::try_from(u32::from_le_bytes(*size)).map_err(|_| bad())?;
    if size > cap {
        return Err(too_large("lz4", cap));
    }
    if lz4_len(block, size) != Some(size) {
        return Err(bad());
    }
    let mut out = vec![0; size];
    match lz4_flex::block::decompress_into(block, &mut out) {
        Ok(n) if n == size => Ok(out),
        _ => Err(bad()),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::{lz4_len, snappy_len, varint};

    #[test]
    fn numbers_of_any_length() {
        assert_eq!(varint(&mut &[0x7f, 9][..]), Some(127));
        assert_eq!(varint(&mut &[0x80, 1][..]), Some(128));
        assert_eq!(varint(&mut &[0x80][..]), None);
        assert_eq!(varint(&mut &[0xff; 11][..]), None);
    }

    /// Whatever is measured decodes to just that, and what is damaged or too
    /// long is not measured.
    #[test]
    fn blocks_are_measured_before_they_are_decoded() {
        let mixed: Vec<u8> = (0..3000_usize)
            .map(|i| {
                if i % 700 < 300 {
                    7
                } else {
                    (i * i % 251).to_le_bytes()[0]
                }
            })
            .collect();
        for data in [&mixed[..], &vec![7; 100_000], b"abc", b""] {
            let size = data.len();
            let l = lz4_flex::block::compress(data);
            let s = snap::raw::Encoder::new().compress_vec(data).unwrap();
            assert_eq!(lz4_len(&l, size), Some(size));
            assert_eq!(snappy_len(&s, size), Some(size));
            if size > 0 {
                assert_eq!(lz4_len(&l, size - 1), None);
                assert_eq!(snappy_len(&s, size - 1), None);
                assert_eq!(snappy_len(&s[..s.len() - 1], size), None);
            }
        }
        let l = lz4_flex::block::compress(&mixed);
        let s = snap::raw::Encoder::new().compress_vec(&mixed).unwrap();
        let mut out = vec![0; 2 * mixed.len()];
        for at in 0..l.len().max(s.len()) {
            for flip in [1, 0x10, 0x80, 0xff] {
                let damaged = |src: &[u8]| {
                    let mut src = src.to_vec();
                    if let Some(b) = src.get_mut(at) {
                        *b ^= flip;
                    }
                    src
                };
                let (l, s) = (damaged(&l), damaged(&s));
                if let Some(n) = lz4_len(&l, out.len()) {
                    assert_eq!(lz4_flex::block::decompress_into(&l, &mut out).ok(), Some(n));
                }
                if let Some(n) = snappy_len(&s, out.len()) {
                    assert_eq!(
                        snap::raw::Decoder::new().decompress(&s, &mut out).ok(),
                        Some(n)
                    );
                }
            }
        }
    }

    /// A length with more bytes than it needs is measured only when the
    /// decoder takes it too.
    #[test]
    fn snappy_lengths_are_those_the_decoder_takes() {
        let body = [2 << 2, b'a', b'b', b'c'];
        for padding in 0..8 {
            let mut block = vec![0x83];
            block.extend(vec![0x80; padding]);
            block.push(0);
            block.extend(body);
            let mut out = [0; 3];
            let decoded = snap::raw::Decoder::new().decompress(&block, &mut out).ok();
            assert_eq!(snappy_len(&block, 3), decoded, "{padding}");
            assert_eq!(decoded.is_some(), padding <= 3, "{padding}");
        }
        // 2^32, in five bytes.
        let long = [0x80, 0x80, 0x80, 0x80, 0x10];
        assert_eq!(snappy_len(&long, usize::MAX), None);
    }

    #[test]
    fn limits_hold() {
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        z.write_all(&[7; 1000]).unwrap();
        let z = z.finish().unwrap();
        assert_eq!(super::zlib(&z, 1000).unwrap(), [7; 1000]);
        assert!(super::zlib(&z, 999).is_err());
        assert!(super::zlib(&[&z[..], &[0]].concat(), 1000).is_err());
    }

    #[cfg(feature = "zarr")]
    #[test]
    fn lz4_limits_hold() {
        let mut l = 1000_u32.to_le_bytes().to_vec();
        l.extend(lz4_flex::block::compress(&[7; 1000]));
        assert_eq!(super::lz4(&l, 1000).unwrap(), [7; 1000]);
        assert!(super::lz4(&l, 999).is_err());
        assert!(super::lz4(&[255, 255, 255, 255, 0], usize::MAX).is_err());
    }
}
