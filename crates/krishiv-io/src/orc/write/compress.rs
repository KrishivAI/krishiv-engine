// SPDX-License-Identifier: Apache-2.0
//! Compression of ORC streams and footers: chunks of at most one block, each behind a 3-byte
//! header that says its length and whether it is stored as is.

use std::io::Write as _;

use crate::error::{FormatError, FormatResult};
use crate::orc::compression::CompressionType;

/// The size of a compression block, ORC's default (`orc.compress.size`).
pub(super) const BLOCK: usize = 256 << 10;

/// The zstd level of ORC's Java writer (`orc.compression.zstd.level`).
const ZSTD_LEVEL: i32 = 3;

/// The zlib level of ORC's Java writer when it favours size.
pub(super) const ZLIB_LEVEL: u32 = 6;

/// How the streams of a file are compressed.
#[derive(Debug, Clone, Copy)]
pub(super) struct Codec {
    /// `None`: not compressed.
    pub(super) kind: Option<CompressionType>,
    /// The level of zlib; the other codecs have one of their own.
    pub(super) zlib_level: u32,
}

impl From<Option<CompressionType>> for Codec {
    fn from(kind: Option<CompressionType>) -> Self {
        Self {
            kind,
            zlib_level: ZLIB_LEVEL,
        }
    }
}

/// Appends `data` to `out`, compressed with `codec` (none: as is, without chunk headers).
pub(super) fn compress(codec: Codec, data: &[u8], out: &mut Vec<u8>) -> FormatResult<()> {
    let Some(kind) = codec.kind else {
        out.extend_from_slice(data);
        return Ok(());
    };
    for block in data.chunks(BLOCK) {
        let packed = compress_block(kind, codec.zlib_level, block)?;
        // A block that does not shrink is stored as is: readers size their buffer by the block.
        let (bytes, original) = if packed.len() < block.len() {
            (packed.as_slice(), 0)
        } else {
            (block, 1)
        };
        let header = bytes.len() << 1 | original;
        out.extend_from_slice(&header.to_le_bytes()[..3]);
        out.extend_from_slice(bytes);
    }
    Ok(())
}

fn compress_block(codec: CompressionType, zlib_level: u32, block: &[u8]) -> FormatResult<Vec<u8>> {
    let failed = |e: String| FormatError::WriteFailed(format!("ORC {codec} compression: {e}"));
    match codec {
        CompressionType::Zlib => {
            let mut w = flate2::write::DeflateEncoder::new(
                Vec::with_capacity(block.len() / 2),
                flate2::Compression::new(zlib_level),
            );
            w.write_all(block).map_err(|e| failed(e.to_string()))?;
            w.finish().map_err(|e| failed(e.to_string()))
        }
        CompressionType::Snappy => snap::raw::Encoder::new()
            .compress_vec(block)
            .map_err(|e| failed(e.to_string())),
        CompressionType::Lz4 => Ok(lz4_flex::block::compress(block)),
        CompressionType::Zstd => {
            zstd::bulk::compress(block, ZSTD_LEVEL).map_err(|e| failed(e.to_string()))
        }
        CompressionType::Lzo => Err(failed("not available for writing".to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_block_that_does_not_shrink_is_stored_as_is() {
        let mut out = Vec::new();
        compress(Some(CompressionType::Zstd).into(), &[7], &mut out).unwrap();
        assert_eq!(out, [3, 0, 0, 7]);
    }

    #[test]
    fn data_is_cut_into_blocks() {
        for codec in [
            CompressionType::Zlib,
            CompressionType::Snappy,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let mut out = Vec::new();
            compress(Some(codec).into(), &vec![1; BLOCK + 1], &mut out).unwrap();
            let header = u32::from_le_bytes([out[0], out[1], out[2], 0]);
            assert_eq!(header & 1, 0, "{codec}: the first block shrinks");
            let second = 3 + (header >> 1) as usize;
            assert_eq!(out[second..], [3, 0, 0, 1], "{codec}");
        }
    }

    #[test]
    fn no_codec_means_no_chunks() {
        let mut out = vec![9];
        compress(None.into(), &[1, 2], &mut out).unwrap();
        assert_eq!(out, [9, 1, 2]);
    }
}
