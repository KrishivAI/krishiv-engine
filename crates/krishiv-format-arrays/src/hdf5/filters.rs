// SPDX-License-Identifier: Apache-2.0
//! The HDF5 filters that `hdf5-reader` leaves out: LZF, Blosc, bzip2, LZ4 and
//! Zstandard, by their registered numbers. Every one stops at the chunk limit.

use hdf5_reader::FilterRegistry;
use krishiv_io::{FormatError, FormatResult};

use super::storage::raise;
use crate::error::{bad_chunk, too_large};
use crate::{blosc, bounded};

const BZIP2: u16 = 307;
const LZF: u16 = 32000;
const BLOSC: u16 = 32001;
const LZ4: u16 = 32004;
const ZSTD: u16 = 32015;

/// Decodes one chunk into at most so many bytes.
type Decode = fn(&[u8], usize) -> FormatResult<Vec<u8>>;

/// The built-in filters and ours, whose output is at most `limit` bytes.
pub(super) fn registry(limit: usize) -> FilterRegistry {
    let mut registry = FilterRegistry::new();
    let ours: [(u16, Decode); 5] = [
        (BZIP2, bounded::bz2),
        (LZF, lzf),
        (BLOSC, blosc::decode),
        (LZ4, lz4),
        (ZSTD, bounded::zstd),
    ];
    for (id, decode) in ours {
        registry.register(
            id,
            Box::new(move |_, data, _| decode(data, limit).map_err(raise)),
        );
    }
    registry
}

/// One `LibLZF` block, as h5py writes it.
fn lzf(mut src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let bad = || bad_chunk("an LZF chunk is damaged");
    let mut out: Vec<u8> = Vec::new();
    while let Some((&control, rest)) = src.split_first() {
        src = rest;
        let control = usize::from(control);
        let mut byte = || {
            let (&b, rest) = src.split_first().ok_or_else(bad)?;
            src = rest;
            Ok::<_, FormatError>(usize::from(b))
        };
        if control < 32 {
            let (literals, rest) = src.split_at_checked(control + 1).ok_or_else(bad)?;
            src = rest;
            out.extend_from_slice(literals);
        } else {
            let mut len = control >> 5;
            if len == 7 {
                len += byte()?;
            }
            let distance = ((control & 0x1f) << 8) + byte()? + 1;
            let start = out.len().checked_sub(distance).ok_or_else(bad)?;
            // Byte by byte: a match may overlap what it writes.
            for at in start..start + len + 2 {
                let b = *out.get(at).ok_or_else(bad)?;
                out.push(b);
            }
        }
        if out.len() > cap {
            return Err(too_large("lzf", cap));
        }
    }
    Ok(out)
}

/// The LZ4 filter of the HDF Group: the decoded size (`u64`) and the block
/// size (`u32`), then each block behind its stored size (`u32`), all
/// big-endian. A block that did not shrink is stored as it is.
fn lz4(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let bad = || bad_chunk("an lz4 chunk is damaged");
    let (total, rest) = src.split_first_chunk::<8>().ok_or_else(bad)?;
    let (block, mut rest) = rest.split_first_chunk::<4>().ok_or_else(bad)?;
    let total = usize::try_from(u64::from_be_bytes(*total)).map_err(|_| bad())?;
    let block = usize::try_from(u32::from_be_bytes(*block)).map_err(|_| bad())?;
    if total > cap {
        return Err(too_large("lz4", cap));
    }
    // One input byte makes at most 255 output bytes, and every block is
    // behind 4 bytes of size.
    if total / 255 > src.len() || (block == 0 && total != 0) {
        return Err(bad());
    }
    let sizes = total.div_ceil(block.max(1)).checked_mul(4);
    if sizes.is_none_or(|n| n > rest.len()) {
        return Err(bad());
    }
    // Every block is whole before there is room for any.
    let (mut left, mut blocks) = (total, rest);
    while left > 0 {
        let len = left.min(block);
        let data = lz4_block(&mut blocks).ok_or_else(bad)?;
        if data.len() != len && bounded::lz4_len(data, len) != Some(len) {
            return Err(bad());
        }
        left -= len;
    }
    let mut out = vec![0; total];
    for part in out.chunks_mut(block.max(1)) {
        let data = lz4_block(&mut rest).ok_or_else(bad)?;
        if data.len() == part.len() {
            part.copy_from_slice(data);
        } else if lz4_flex::block::decompress_into(data, part).ok() != Some(part.len()) {
            return Err(bad());
        }
    }
    Ok(out)
}

/// The stored bytes of the next block of an LZ4 chunk.
fn lz4_block<'a>(src: &mut &'a [u8]) -> Option<&'a [u8]> {
    let (len, rest) = src.split_first_chunk::<4>()?;
    let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
    let (block, rest) = rest.split_at_checked(len)?;
    *src = rest;
    Some(block)
}

#[cfg(test)]
mod tests {
    use super::{lz4, lzf};

    #[test]
    fn lzf_literals_and_matches() {
        // "abc", then 6 bytes from 3 back, then 10 bytes (long form) from 1 back.
        let src = [2, b'a', b'b', b'c', 4 << 5, 2, 7 << 5, 1, 0];
        assert_eq!(lzf(&src, 19).unwrap(), b"abcabcabccccccccccc");
        assert!(lzf(&src, 18).is_err());
        for damaged in [&src[..3], &src[..5], &src[..8], &[1 << 5, 0][..]] {
            assert!(lzf(damaged, 100).is_err(), "{damaged:?}");
        }
        assert!(lzf(&[], 0).unwrap().is_empty());
    }

    #[test]
    fn lz4_blocks() {
        let packed = lz4_flex::block::compress(&[7; 100]);
        let mut src = [&103_u64.to_be_bytes()[..], &100_u32.to_be_bytes()].concat();
        src.extend(u32::try_from(packed.len()).unwrap().to_be_bytes());
        src.extend(&packed);
        // The last block did not shrink.
        src.extend([0, 0, 0, 3, 1, 2, 3]);
        let mut want = vec![7; 100];
        want.extend([1, 2, 3]);
        assert_eq!(lz4(&src, 103).unwrap(), want);
        assert!(lz4(&src, 102).is_err());
        assert!(lz4(&src[..src.len() - 1], 103).is_err());
        // A size of 2^63 is refused before anything is allocated.
        src[0] = 0x80;
        assert!(lz4(&src, usize::MAX).is_err());
    }
}
