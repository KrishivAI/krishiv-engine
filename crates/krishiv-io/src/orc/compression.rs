// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./compression.rs), Apache-2.0; see NOTICE.

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Modified from https://github.com/DataEngineeringLabs/orc-format/blob/416490db0214fc51d53289253c0ee91f7fc9bc17/src/read/decompress/mod.rs
//! Related code for handling compression and decompression of ORC files.

use std::io::Read;

use bytes::Bytes;

use crate::orc::error::{self, Result, ResultExt};
use crate::orc::proto::{self, CompressionKind};

// Spec states default is 256K
const DEFAULT_COMPRESSION_BLOCK_SIZE: u64 = 256 * 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Compression {
    compression_type: CompressionType,
    /// No compression chunk will decompress to larger than this size.
    /// Use to size the scratch buffer appropriately.
    max_decompressed_block_size: usize,
}
impl std::fmt::Display for Compression {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} ({} byte max block size)",
            self.compression_type, self.max_decompressed_block_size
        )
    }
}

impl Compression {
    #[cfg(test)]
    pub(crate) fn max_block_size(&self) -> usize {
        self.max_decompressed_block_size
    }

    pub(crate) fn compression_type(&self) -> CompressionType {
        self.compression_type
    }

    pub(crate) fn from_proto(
        kind: proto::CompressionKind,
        compression_block_size: Option<u64>,
    ) -> Option<Self> {
        // Krishiv: the footer's block size is file input. A chunk header carries a 23-bit
        // length, so no writer emits an original chunk over `MAX_CHUNK_SIZE`; a larger declared
        // size is clamped to it, so a crafted file cannot make a reader size buffers by it.
        let max_decompressed_block_size = usize::try_from(
            compression_block_size
                .unwrap_or(DEFAULT_COMPRESSION_BLOCK_SIZE)
                .min(MAX_CHUNK_SIZE as u64),
        )
        .unwrap_or(MAX_CHUNK_SIZE);
        match kind {
            CompressionKind::None => None,
            CompressionKind::Zlib => Some(Self {
                compression_type: CompressionType::Zlib,
                max_decompressed_block_size,
            }),
            CompressionKind::Snappy => Some(Self {
                compression_type: CompressionType::Snappy,
                max_decompressed_block_size,
            }),
            CompressionKind::Lzo => Some(Self {
                compression_type: CompressionType::Lzo,
                max_decompressed_block_size,
            }),
            CompressionKind::Lz4 => Some(Self {
                compression_type: CompressionType::Lz4,
                max_decompressed_block_size,
            }),
            CompressionKind::Zstd => Some(Self {
                compression_type: CompressionType::Zstd,
                max_decompressed_block_size,
            }),
        }
    }
}

/// 2^23 - 1: the 23-bit length of an ORC chunk header.
const MAX_CHUNK_SIZE: usize = (1 << 23) - 1;

#[derive(Clone, Copy, Debug)]
pub(crate) enum CompressionType {
    Zlib,
    Snappy,
    Lzo,
    Lz4,
    Zstd,
}

impl std::fmt::Display for CompressionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl CompressionType {
    pub(crate) fn to_proto(self) -> proto::CompressionKind {
        match self {
            Self::Zlib => proto::CompressionKind::Zlib,
            Self::Snappy => proto::CompressionKind::Snappy,
            Self::Lzo => proto::CompressionKind::Lzo,
            Self::Lz4 => proto::CompressionKind::Lz4,
            Self::Zstd => proto::CompressionKind::Zstd,
        }
    }
}

/// Indicates length of block and whether it's compressed or not.
#[derive(Debug, PartialEq, Eq)]
enum CompressionHeader {
    Original(u32),
    Compressed(u32),
}

/// ORC files are compressed in blocks, with a 3 byte header at the start
/// of these blocks indicating the length of the block and whether it's
/// compressed or not.
impl CompressionHeader {
    fn decode(bytes: [u8; 3]) -> Self {
        let bytes = [bytes[0], bytes[1], bytes[2], 0];
        let length_and_flag = u32::from_le_bytes(bytes);
        let is_original = length_and_flag & 1 == 1;
        let length = length_and_flag >> 1;
        if is_original {
            Self::Original(length)
        } else {
            Self::Compressed(length)
        }
    }
}

/// One codec's block decompression. Krishiv: every codec is bounded by the footer's block size, so a
/// corrupt or hostile block cannot inflate past it.
trait DecompressorVariant: Send {
    fn decompress_block(&self, compressed_bytes: &[u8], scratch: &mut Vec<u8>) -> Result<()>;
}

#[derive(Debug, Clone, Copy)]
struct Zlib {
    max_decompressed_block_size: usize,
}
#[derive(Debug, Clone, Copy)]
struct Zstd {
    max_decompressed_block_size: usize,
}
#[derive(Debug, Clone, Copy)]
struct Snappy {
    max_decompressed_block_size: usize,
}
#[derive(Debug, Clone, Copy)]
struct Lzo {
    max_decompressed_block_size: usize,
}
#[derive(Debug, Clone, Copy)]
struct Lz4 {
    max_decompressed_block_size: usize,
}

/// Reads `reader` to its end into `scratch`, failing past `max` bytes.
fn read_bounded(reader: impl Read, max: usize, scratch: &mut Vec<u8>) -> Result<()> {
    scratch.clear();
    let limit = u64::try_from(max).unwrap_or(u64::MAX).saturating_add(1);
    reader
        .take(limit)
        .read_to_end(scratch)
        .context(error::IoSnafu)?;
    if scratch.len() > max {
        return oversized(max);
    }
    Ok(())
}

/// The smallest zstd window log (10..=31) whose window holds `max` bytes.
fn zstd_window_log(max: usize) -> u32 {
    (usize::BITS - max.saturating_sub(1).leading_zeros()).clamp(10, 31)
}

fn oversized<T>(max: usize) -> Result<T> {
    error::OutOfSpecSnafu {
        msg: format!("a compressed block decompresses to more than the block size {max}"),
    }
    .fail()
}

impl DecompressorVariant for Zlib {
    fn decompress_block(&self, compressed_bytes: &[u8], scratch: &mut Vec<u8>) -> Result<()> {
        read_bounded(
            flate2::read::DeflateDecoder::new(compressed_bytes),
            self.max_decompressed_block_size,
            scratch,
        )
    }
}

impl DecompressorVariant for Zstd {
    fn decompress_block(&self, compressed_bytes: &[u8], scratch: &mut Vec<u8>) -> Result<()> {
        let mut reader =
            zstd::Decoder::new(compressed_bytes).context(error::BuildZstdDecoderSnafu)?;
        // Krishiv: the decoder sizes its history from the frame header (up to 128 MiB by
        // default) before any output; a block never needs a window past the block size.
        reader
            .window_log_max(zstd_window_log(self.max_decompressed_block_size))
            .context(error::BuildZstdDecoderSnafu)?;
        read_bounded(reader, self.max_decompressed_block_size, scratch)
    }
}

impl DecompressorVariant for Snappy {
    fn decompress_block(&self, compressed_bytes: &[u8], scratch: &mut Vec<u8>) -> Result<()> {
        let len =
            snap::raw::decompress_len(compressed_bytes).context(error::BuildSnappyDecoderSnafu)?;
        if len > self.max_decompressed_block_size {
            return oversized(self.max_decompressed_block_size);
        }
        scratch.resize(len, 0);
        let written = snap::raw::Decoder::new()
            .decompress(compressed_bytes, scratch)
            .context(error::BuildSnappyDecoderSnafu)?;
        scratch.truncate(written);
        Ok(())
    }
}

impl DecompressorVariant for Lzo {
    fn decompress_block(&self, compressed_bytes: &[u8], scratch: &mut Vec<u8>) -> Result<()> {
        crate::orc::lzo::decompress(compressed_bytes, self.max_decompressed_block_size, scratch)
            .context(error::BuildLzoDecoderSnafu)
    }
}

impl DecompressorVariant for Lz4 {
    fn decompress_block(&self, compressed_bytes: &[u8], scratch: &mut Vec<u8>) -> Result<()> {
        scratch.clear();
        // LZ4's ratio is at most ~255x: size the output from the input, not the declared maximum.
        let bound = compressed_bytes
            .len()
            .saturating_mul(255)
            .saturating_add(16)
            .min(self.max_decompressed_block_size);
        scratch.resize(bound, 0);
        let written = lz4_flex::block::decompress_into(compressed_bytes, scratch)
            .context(error::BuildLz4DecoderSnafu)?;
        scratch.truncate(written);
        Ok(())
    }
}

// TODO: push this earlier so we don't check this variant each time
fn get_decompressor_variant(
    Compression {
        compression_type,
        max_decompressed_block_size,
    }: Compression,
) -> Box<dyn DecompressorVariant> {
    match compression_type {
        CompressionType::Zlib => Box::new(Zlib {
            max_decompressed_block_size,
        }),
        CompressionType::Snappy => Box::new(Snappy {
            max_decompressed_block_size,
        }),
        CompressionType::Lzo => Box::new(Lzo {
            max_decompressed_block_size,
        }),
        CompressionType::Lz4 => Box::new(Lz4 {
            max_decompressed_block_size,
        }),
        CompressionType::Zstd => Box::new(Zstd {
            max_decompressed_block_size,
        }),
    }
}

enum State {
    Original(Bytes),
    Compressed(Vec<u8>),
}

/// The blocks of a stream, one at a time. Krishiv: inherent `advance`/`get` in place of the
/// `fallible-streaming-iterator` trait, and a header or length past the stream's end is an error.
struct DecompressorIter {
    stream: Bytes,
    current: Option<State>, // when we have compression but the value is original
    compression: Option<Box<dyn DecompressorVariant>>,
    scratch: Vec<u8>,
}

impl DecompressorIter {
    fn new(stream: Bytes, compression: Option<Compression>, scratch: Vec<u8>) -> Self {
        Self {
            stream,
            current: None,
            compression: compression.map(get_decompressor_variant),
            scratch,
        }
    }

    fn take_bytes(&mut self, length: usize) -> Result<Bytes> {
        if length > self.stream.len() {
            return error::OutOfSpecSnafu {
                msg: format!(
                    "a compressed stream block needs {length} bytes, {} remain",
                    self.stream.len()
                ),
            }
            .fail();
        }
        Ok(self.stream.split_to(length))
    }

    #[inline]
    fn advance(&mut self) -> Result<()> {
        if self.stream.is_empty() {
            self.current = None;
            return Ok(());
        }

        if self.compression.is_none() {
            self.current = Some(State::Original(std::mem::take(&mut self.stream)));
            return Ok(());
        }
        let header = self.take_bytes(3)?;
        let header = CompressionHeader::decode([header[0], header[1], header[2]]);
        match header {
            CompressionHeader::Original(length) => {
                let original = self.take_bytes(length as usize)?;
                self.current = Some(State::Original(original));
            }
            CompressionHeader::Compressed(length) => {
                let compressed = self.take_bytes(length as usize)?;
                // Reuse the previous block's buffer.
                if let Some(State::Compressed(previous)) = self.current.take() {
                    self.scratch = previous;
                }
                if let Some(compression) = &self.compression {
                    compression.decompress_block(&compressed, &mut self.scratch)?;
                }
                self.current = Some(State::Compressed(std::mem::take(&mut self.scratch)));
            }
        }
        Ok(())
    }

    #[inline]
    fn get(&self) -> Option<&[u8]> {
        self.current.as_ref().map(|x| match x {
            State::Original(x) => x.as_ref(),
            State::Compressed(x) => x.as_ref(),
        })
    }
}

/// A [`Read`]er fulfilling the ORC specification of reading compressed data.
pub(crate) struct Decompressor {
    decompressor: DecompressorIter,
    offset: usize,
    is_first: bool,
}

impl Decompressor {
    /// Creates a new [`Decompressor`] that will use `scratch` as a temporary region.
    pub(crate) fn new(stream: Bytes, compression: Option<Compression>, scratch: Vec<u8>) -> Self {
        Self {
            decompressor: DecompressorIter::new(stream, compression, scratch),
            offset: 0,
            is_first: true,
        }
    }

    // TODO: remove need for this upstream
    pub(crate) fn empty() -> Self {
        Self {
            decompressor: DecompressorIter::new(Bytes::new(), None, vec![]),
            offset: 0,
            is_first: true,
        }
    }

    fn advance(&mut self) -> std::io::Result<()> {
        self.decompressor
            .advance()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}

impl Read for Decompressor {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.is_first {
            self.is_first = false;
            self.advance()?;
        }
        // Skip exhausted (and empty) blocks.
        loop {
            match self.decompressor.get() {
                None => return Ok(0),
                Some(current) if current.len() == self.offset => {
                    self.advance()?;
                    self.offset = 0;
                }
                Some(_) => break,
            }
        }
        let Some(current) = self.decompressor.get() else {
            return Ok(0);
        };
        let current = current.get(self.offset..).unwrap_or_default();
        let n = current.len().min(buf.len());
        buf[..n].copy_from_slice(&current[..n]);
        self.offset += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_compression_header() {
        let cases = [
            (CompressionHeader::Original(5), [0x0b, 0x00, 0x00]),
            (CompressionHeader::Compressed(100_000), [0x40, 0x0d, 0x03]),
        ];
        for (expected, bytes) in cases {
            assert_eq!(CompressionHeader::decode(bytes), expected);
        }
    }

    #[test]
    fn zstd_window_is_bounded_by_the_block_size() {
        // A frame of one raw byte whose header declares a 16 MiB window and no content size.
        let frame = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x70, 0x09, 0x00, 0x00, b'a'];
        let mut scratch = vec![];
        let small = Zstd {
            max_decompressed_block_size: 256 * 1024,
        };
        assert!(small.decompress_block(&frame, &mut scratch).is_err());
        let large = Zstd {
            max_decompressed_block_size: 16 * 1024 * 1024,
        };
        large.decompress_block(&frame, &mut scratch).unwrap();
        assert_eq!(scratch, b"a");
        assert_eq!(zstd_window_log(1), 10);
        assert_eq!(zstd_window_log(256 * 1024), 18);
        assert_eq!(zstd_window_log(256 * 1024 + 1), 19);
    }

    fn compression(compression_type: CompressionType, max: usize) -> Compression {
        Compression {
            compression_type,
            max_decompressed_block_size: max,
        }
    }

    fn read_all(stream: &[u8], compression: Option<Compression>) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        Decompressor::new(Bytes::copy_from_slice(stream), compression, vec![])
            .read_to_end(&mut out)?;
        Ok(out)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "test arithmetic on small values"
    )]
    fn header(length: usize, original: bool) -> [u8; 3] {
        let v = ((length as u32) << 1) | u32::from(original);
        let b = v.to_le_bytes();
        [b[0], b[1], b[2]]
    }

    #[test]
    fn reads_original_and_compressed_blocks() {
        let mut stream = header(3, true).to_vec();
        stream.extend_from_slice(b"abc");
        let block = snap::raw::Encoder::new()
            .compress_vec(b"defdefdef")
            .unwrap();
        stream.extend_from_slice(&header(block.len(), false));
        stream.extend_from_slice(&block);
        let out = read_all(&stream, Some(compression(CompressionType::Snappy, 64))).unwrap();
        assert_eq!(out, b"abcdefdefdef");
    }

    #[test]
    fn uncompressed_stream_is_read_whole() {
        assert_eq!(read_all(b"hello", None).unwrap(), b"hello");
    }

    #[test]
    fn truncated_block_is_an_error_not_a_panic() {
        let mut stream = header(10, true).to_vec();
        stream.extend_from_slice(b"abc");
        let err = read_all(&stream, Some(compression(CompressionType::Zlib, 64))).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        let err = read_all(&[0x01], Some(compression(CompressionType::Zlib, 64))).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn block_larger_than_the_block_size_is_refused() {
        let data = vec![7u8; 1000];
        let mut enc =
            flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut enc, &data).unwrap();
        let block = enc.finish().unwrap();
        let mut stream = header(block.len(), false).to_vec();
        stream.extend_from_slice(&block);
        assert!(read_all(&stream, Some(compression(CompressionType::Zlib, 999))).is_err());
        assert_eq!(
            read_all(&stream, Some(compression(CompressionType::Zlib, 1000))).unwrap(),
            data
        );
        let snappy = snap::raw::Encoder::new().compress_vec(&data).unwrap();
        let mut stream = header(snappy.len(), false).to_vec();
        stream.extend_from_slice(&snappy);
        assert!(read_all(&stream, Some(compression(CompressionType::Snappy, 999))).is_err());
        let lz4 = lz4_flex::block::compress(&data);
        let mut stream = header(lz4.len(), false).to_vec();
        stream.extend_from_slice(&lz4);
        assert!(read_all(&stream, Some(compression(CompressionType::Lz4, 999))).is_err());
        assert_eq!(
            read_all(&stream, Some(compression(CompressionType::Lz4, 1000))).unwrap(),
            data
        );
    }

    #[test]
    fn declared_block_size_is_clamped_to_the_chunk_limit() {
        for kind in [proto::CompressionKind::Lz4, proto::CompressionKind::Zlib] {
            let c = Compression::from_proto(kind, Some(i32::MAX as u64)).unwrap();
            assert_eq!(c.max_block_size(), (1 << 23) - 1);
        }
        let data = vec![9u8; 4000];
        let lz4 = lz4_flex::block::compress(&data);
        let mut stream = header(lz4.len(), false).to_vec();
        stream.extend_from_slice(&lz4);
        let c = Compression::from_proto(proto::CompressionKind::Lz4, Some(i32::MAX as u64));
        assert_eq!(read_all(&stream, c).unwrap(), data);
    }
}
