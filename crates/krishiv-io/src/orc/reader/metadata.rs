// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./reader/metadata.rs), Apache-2.0; see NOTICE.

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

//! Parse ORC file tail metadata structures from file.
//!
//! File tail structure:
//!
//! ```text
//! ------------------
//! |    Metadata    |
//! |                |
//! ------------------
//! |     Footer     |
//! |                |
//! ------------------
//! |  Postscript  |X|
//! ------------------
//! ```
//!
//! Where X is last byte in file indicating
//! Postscript length in bytes.
//!
//! Footer and Metadata lengths are encoded in Postscript.
//! Postscript is never compressed, Footer and Metadata
//! may be compressed depending Postscript config value.
//!
//! If they are compressed then their lengths indicate their
//! compressed lengths.

use std::collections::HashMap;
use std::io::Read;

use crate::orc::error::{OptionExt, ResultExt, ensure};
use crate::orc::proto::wire::Decode;
use bytes::{Bytes, BytesMut};

use crate::orc::compression::{Compression, Decompressor};
use crate::orc::error::{self, EmptyFileSnafu, OrcError, OutOfSpecSnafu, Result};
use crate::orc::proto::wire::ProtoError;
use crate::orc::proto::{self, Footer, Metadata, PostScript};
use crate::orc::schema::RootDataType;
use crate::orc::statistics::ColumnStatistics;
use crate::orc::stripe::StripeMetadata;

use crate::orc::reader::ChunkReader;

const DEFAULT_FOOTER_SIZE: u64 = 16 * 1024;

/// Krishiv: the most bytes the footer may decompress to, the same as the largest file tail read
/// (`format.rs` `MAX_TAIL`).
const MAX_SECTION_BYTES: u64 = 256 << 20;

/// Krishiv: the footer decodes to at most [`BASE_BUILT`] bytes of structs, vector entries and
/// strings, plus [`BUILT_PER_STORED_BYTE`] per stored byte. A message of two bytes on the wire
/// becomes a struct of a hundred bytes or more, so a footer that inflates well (empty stripes,
/// empty statistics) is bounded by the file's bytes, not the inflated ones (review of 2b3592bf9,
/// P2: four elements per stored byte let a 1 MB file build 617 MiB). Writers' footers build 14 to
/// 33 times their stored bytes (pyarrow zlib, zstd and uncompressed files of 50 to 5,000 columns
/// with statistics, Spark 4.2.0 files of every codec); the base covers small footers whose
/// statistics compress well. Vectors may hold up to twice what they are charged while they grow.
const BASE_BUILT: u64 = 16 << 20;
const BUILT_PER_STORED_BYTE: u64 = 32;

/// The bytes a footer of `stored` bytes may inflate to: what it may build
/// ([`built_limit`], which bounds the structs and strings made from them), within
/// [`MAX_SECTION_BYTES`]. A tighter ratio refused honest files: pyarrow writes a string
/// column's whole smallest and largest value into the statistics, and two such values that
/// compress well inflate far past the footer's stored bytes (review of c9dac0d71, P1).
fn inflate_limit(stored: u64) -> u64 {
    built_limit(stored).min(MAX_SECTION_BYTES)
}

/// The bytes of structs, vector entries and strings a footer of `stored` bytes may decode to.
fn built_limit(stored: u64) -> u64 {
    stored
        .saturating_mul(BUILT_PER_STORED_BYTE)
        .saturating_add(BASE_BUILT)
}

/// The file's metadata.
#[derive(Debug, Clone)]
pub(crate) struct FileMetadata {
    compression: Option<Compression>,
    root_data_type: RootDataType,
    number_of_rows: u64,
    file_format_version: String,
    /// Statistics of columns across entire file
    column_statistics: Vec<ColumnStatistics>,
    stripes: Vec<StripeMetadata>,
    user_custom_metadata: HashMap<String, Vec<u8>>,
    /// The maximum number of rows in each index entry (default 10,000)
    row_index_stride: Option<u32>,
}

impl FileMetadata {
    fn from_proto(
        postscript: &proto::PostScript,
        footer: &proto::Footer,
        metadata: &proto::Metadata,
    ) -> Result<Self> {
        let compression =
            Compression::from_proto(postscript.compression(), postscript.compression_block_size);
        let root_data_type = RootDataType::from_proto(&footer.types)?;
        let number_of_rows = footer.number_of_rows();
        let column_statistics = footer
            .statistics
            .iter()
            .map(TryFrom::try_from)
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            metadata.stripe_stats.is_empty() || metadata.stripe_stats.len() == footer.stripes.len(),
            OutOfSpecSnafu {
                msg: "stripe stats length must equal the number of stripes"
            }
        );
        // TODO: confirm if this is valid
        let stripes = if metadata.stripe_stats.is_empty() {
            footer
                .stripes
                .iter()
                .map(TryFrom::try_from)
                .collect::<Result<Vec<_>>>()?
        } else {
            footer
                .stripes
                .iter()
                .zip(metadata.stripe_stats.iter())
                .map(TryFrom::try_from)
                .collect::<Result<Vec<_>>>()?
        };
        let user_custom_metadata = footer
            .metadata
            .iter()
            .map(|kv| (kv.name().to_owned(), kv.value().to_vec()))
            .collect::<HashMap<_, _>>();

        let file_format_version = postscript
            .version
            .iter()
            .map(|v| v.to_string() + ".")
            .collect::<String>();
        let file_format_version = file_format_version
            .strip_suffix('.')
            .unwrap_or("")
            .to_string();

        Ok(Self {
            compression,
            root_data_type,
            number_of_rows,
            file_format_version,
            column_statistics,
            stripes,
            user_custom_metadata,
            row_index_stride: footer.row_index_stride,
        })
    }

    pub(crate) fn number_of_rows(&self) -> u64 {
        self.number_of_rows
    }

    pub(crate) fn compression(&self) -> Option<Compression> {
        self.compression
    }

    pub(crate) fn root_data_type(&self) -> &RootDataType {
        &self.root_data_type
    }

    pub(crate) fn column_file_statistics(&self) -> &[ColumnStatistics] {
        &self.column_statistics
    }

    pub(crate) fn stripe_metadatas(&self) -> &[StripeMetadata] {
        &self.stripes
    }

    pub(crate) fn user_custom_metadata(&self) -> &HashMap<String, Vec<u8>> {
        &self.user_custom_metadata
    }

    /// Get the row index stride (rows per row group)
    ///
    /// Returns the number of rows per row group used for row-level indexes.
    /// Default is 10,000 according to ORC spec.
    ///
    /// If `None` is returned, it means row indexes are not enabled for this file.
    pub(crate) fn row_index_stride(&self) -> Option<usize> {
        self.row_index_stride.map(|s| s as usize)
    }

    pub(crate) fn file_format_version(&self) -> &str {
        &self.file_format_version
    }
}

pub(crate) fn read_metadata<R: ChunkReader>(reader: &mut R) -> Result<FileMetadata> {
    let file_len = reader.len();
    if file_len == 0 {
        return EmptyFileSnafu.fail();
    }

    // Initial read of the file tail
    // Use a default size for first read in hopes of capturing all sections with one read
    // At worst need two reads to get all necessary bytes
    let assume_footer_len = file_len.min(DEFAULT_FOOTER_SIZE);
    let mut tail_bytes = reader
        .get_bytes(file_len - assume_footer_len, assume_footer_len)
        .context(error::IoSnafu)?;

    // The final byte of the file contains the serialized length of the Postscript,
    // which must be less than 256 bytes.
    let Some(&last) = tail_bytes.last() else {
        return EmptyFileSnafu.fail();
    };
    let postscript_len = usize::from(last);
    tail_bytes.truncate(tail_bytes.len() - 1);

    if tail_bytes.len() < postscript_len {
        return OutOfSpecSnafu {
            msg: "File too small for given postscript length",
        }
        .fail();
    }
    let postscript = PostScript::decode(&tail_bytes[tail_bytes.len() - postscript_len..])
        .context(error::DecodeProtoSnafu)?;
    let compression =
        Compression::from_proto(postscript.compression(), postscript.compression_block_size);
    tail_bytes.truncate(tail_bytes.len() - postscript_len);

    let footer_length = postscript.footer_length.context(error::OutOfSpecSnafu {
        msg: "Footer length is empty",
    })?;
    // Krishiv: Hive 0.11 writers omit `metadataLength` and write no metadata section.
    let metadata_length = postscript.metadata_length.unwrap_or(0);

    // Krishiv: the lengths are file input; the footer, metadata, postscript and its length byte
    // must fit in the file, so no subtraction below can underflow.
    let sections = footer_length
        .checked_add(metadata_length)
        .filter(|&n| {
            n.checked_add(postscript_len as u64 + 1)
                .is_some_and(|tail| tail <= file_len)
        })
        .context(error::OutOfSpecSnafu {
            msg: "Footer and metadata lengths exceed the file",
        })?;
    let footer_length = to_usize(footer_length)?;
    let metadata_length = to_usize(metadata_length)?;

    // Ensure we have enough bytes for Footer and Metadata
    let mut tail_bytes = if sections > tail_bytes.len() as u64 {
        // Need second read
        // -1 is the postscript length byte
        let offset = file_len - 1 - postscript_len as u64 - sections;
        let bytes_to_read = sections - tail_bytes.len() as u64;
        let prepend_bytes = reader
            .get_bytes(offset, bytes_to_read)
            .context(error::IoSnafu)?;
        let mut all_bytes = BytesMut::with_capacity(prepend_bytes.len() + tail_bytes.len());
        all_bytes.extend_from_slice(&prepend_bytes);
        all_bytes.extend_from_slice(&tail_bytes);
        all_bytes.into()
    } else {
        tail_bytes
    };

    let footer = deserialize_footer(
        tail_bytes.slice(tail_bytes.len() - footer_length..),
        compression,
    )?;
    tail_bytes.truncate(tail_bytes.len() - footer_length);

    // Krishiv: the metadata section (stripe statistics) is neither inflated nor decoded: the scan
    // does not prune by it yet, and it is the largest section a small file can inflate (review of
    // b59ea8cc3, P1). Bound it as the footer is when pruning uses it.
    let _ = metadata_length;
    FileMetadata::from_proto(&postscript, &footer, &Metadata::default())
}

/// The footer of the whole file `bytes`, as written.
#[cfg(test)]
pub(crate) fn footer_of(bytes: &Bytes) -> Footer {
    let end = bytes.len() - 1;
    let start = end - usize::from(bytes[end]);
    let ps = PostScript::decode(&bytes[start..end]).unwrap();
    let length = usize::try_from(ps.footer_length.unwrap()).unwrap();
    let compression = Compression::from_proto(ps.compression(), ps.compression_block_size);
    deserialize_footer(bytes.slice(start - length..start), compression).unwrap()
}

/// A length from the file as `usize` (it fits: it was checked against the file length).
fn to_usize(length: u64) -> Result<usize> {
    usize::try_from(length).map_err(|_| {
        OutOfSpecSnafu {
            msg: format!("length {length} does not fit in memory"),
        }
        .build()
    })
}

fn deserialize_footer(bytes: Bytes, compression: Option<Compression>) -> Result<Footer> {
    let stored = bytes.len() as u64;
    let buffer = decompress_section(bytes, compression, "footer", inflate_limit(stored))?;
    match Footer::decode_limited(buffer.as_slice(), u64::MAX, built_limit(stored)) {
        Err(e @ ProtoError::TooManyBytes(limit)) => Err(footer_too_large(e.to_string(), limit)),
        decoded => decoded.context(error::DecodeProtoSnafu),
    }
}

/// Krishiv: a footer past a limit is a resource limit, not a corrupt file: it may be valid.
fn footer_too_large(reason: String, limit: u64) -> OrcError {
    OrcError::FooterTooLarge {
        reason,
        limit: usize::try_from(limit).unwrap_or(usize::MAX),
    }
}

/// Krishiv: a tail section decompressed, refused past `limit` bytes. The compressed bytes are
/// bounded by the tail read; without this a few kilobytes of zlib or zstd could inflate to
/// gigabytes before the protobuf decoder sees them.
fn decompress_section(
    bytes: Bytes,
    compression: Option<Compression>,
    what: &str,
    limit: u64,
) -> Result<Vec<u8>> {
    let mut buffer = vec![];
    Decompressor::new(bytes, compression, vec![])
        .take(limit.saturating_add(1))
        .read_to_end(&mut buffer)
        .context(error::IoSnafu)?;
    if buffer.len() as u64 > limit {
        let reason = format!("the {what} decompresses to more than {limit} bytes");
        return Err(footer_too_large(reason, limit));
    }
    Ok(buffer)
}

#[cfg(test)]
pub(crate) mod tail_tests {
    use bytes::Bytes;

    use super::read_metadata;

    #[expect(
        clippy::cast_possible_truncation,
        reason = "test arithmetic on small values"
    )]
    fn varint(mut v: u64, out: &mut Vec<u8>) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    /// A file of `pad` zero bytes, then a postscript with these lengths, then its length byte.
    fn file(footer: u64, metadata: u64, pad: usize) -> Bytes {
        let mut postscript = vec![0x08];
        varint(footer, &mut postscript);
        postscript.push(0x28);
        varint(metadata, &mut postscript);
        let mut bytes = vec![0; pad];
        bytes.extend_from_slice(&postscript);
        bytes.push(u8::try_from(postscript.len()).unwrap());
        Bytes::from(bytes)
    }

    #[test]
    fn corrupt_tail_lengths_are_errors_not_panics() {
        for (footer, metadata) in [(1 << 40, 0), (u64::MAX, 2), (u64::MAX, u64::MAX), (90, 20)] {
            let mut f = file(footer, metadata, 100);
            let err = read_metadata(&mut f).unwrap_err().to_string();
            assert!(
                err.contains("exceed the file"),
                "{footer} {metadata}: {err}"
            );
        }
        // Lengths that fit, over bytes that are not a footer.
        let mut f = file(10, 5, 100);
        assert!(read_metadata(&mut f).is_err());
        // A postscript length past the file, and a file of one byte.
        let mut f = Bytes::from_static(&[0x05, 0xff]);
        assert!(read_metadata(&mut f).is_err());
        let mut f = Bytes::from_static(&[0x00]);
        assert!(read_metadata(&mut f).is_err());
    }

    #[test]
    fn a_section_that_inflates_past_its_limit_is_refused() {
        use super::decompress_section;
        use crate::orc::compression::Compression;
        use crate::orc::proto::CompressionKind;

        // Uncompressed: the limit is the section's own length.
        let ok = decompress_section(Bytes::from_static(b"abcd"), None, "footer", 4).unwrap();
        assert_eq!(ok, b"abcd");
        let err = decompress_section(Bytes::from_static(b"abcde"), None, "footer", 4)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("footer decompresses to more than 4 bytes"),
            "{err}"
        );

        // Zlib: two original chunks of 3 bytes (header `len << 1 | 1`) are 6 bytes out.
        let zlib = Compression::from_proto(CompressionKind::Zlib, Some(1024));
        let chunks = Bytes::from_static(&[7, 0, 0, b'a', b'b', b'c', 7, 0, 0, b'd', b'e', b'f']);
        assert_eq!(
            decompress_section(chunks.clone(), zlib, "metadata", 6).unwrap(),
            b"abcdef"
        );
        let err = decompress_section(chunks, zlib, "metadata", 5)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("metadata decompresses to more than 5 bytes"),
            "{err}"
        );
    }

    fn field_varint(tag: u64, v: u64, out: &mut Vec<u8>) {
        varint(tag << 3, out);
        varint(v, out);
    }

    fn field_bytes(tag: u64, b: &[u8], out: &mut Vec<u8>) {
        varint(tag << 3 | 2, out);
        varint(b.len() as u64, out);
        out.extend_from_slice(b);
    }

    /// ORC compression chunks of `data`: each a 3-byte header (`len << 1`, low bit set when
    /// stored), then raw deflate or the bytes as they are.
    fn chunks(data: &[u8], deflate: bool, out: &mut Vec<u8>) {
        use std::io::Write;
        for piece in data.chunks(BLOCK) {
            let (body, original) = if deflate {
                let mut e =
                    flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::best());
                e.write_all(piece).unwrap();
                (e.finish().unwrap(), 0)
            } else {
                (piece.to_vec(), 1)
            };
            let header = (body.len() << 1 | original).to_le_bytes();
            out.extend_from_slice(&header[..3]);
            out.extend_from_slice(&body);
        }
    }

    const BLOCK: usize = (1 << 23) - 2;

    /// A zlib ORC file of no stripes whose footer holds `pad` zero bytes in an unknown field,
    /// which deflate about a thousand times: what the statistics of long strings do.
    pub(crate) fn file_with_footer_padding(pad: usize) -> Vec<u8> {
        let mut footer = vec![];
        field_varint(1, 3, &mut footer);
        field_varint(2, 0, &mut footer);
        let mut ty = vec![];
        field_varint(1, 12, &mut ty);
        field_bytes(4, &ty, &mut footer);
        field_varint(6, 0, &mut footer);
        field_bytes(900, &vec![0; pad], &mut footer);
        let mut stored = vec![];
        chunks(&footer, true, &mut stored);

        let mut postscript = vec![];
        field_varint(1, stored.len() as u64, &mut postscript);
        field_varint(2, 1, &mut postscript);
        field_varint(3, BLOCK as u64, &mut postscript);
        field_bytes(4, &[0, 12], &mut postscript);
        field_varint(5, 0, &mut postscript);
        field_bytes(8000, b"ORC", &mut postscript);
        let mut file = b"ORC".to_vec();
        file.extend_from_slice(&stored);
        file.extend_from_slice(&postscript);
        file.push(u8::try_from(postscript.len()).unwrap());
        file
    }

    #[test]
    fn a_footer_of_empty_stripes_is_refused_by_the_bytes_it_builds() {
        // Review of 2b3592bf9, P2: a footer whose stored bytes are mostly an unknown field (stored
        // chunks), then millions of empty StripeInformation entries (two bytes each, deflated to
        // almost nothing). It inflates within 32 times its stored bytes, and each entry is a struct
        // of a hundred bytes or more: four elements per stored byte let it build 617 MiB.
        let pad = 1 << 20;
        let mut head = vec![];
        field_varint(1, 3, &mut head);
        field_varint(2, 0, &mut head);
        let mut ty = vec![];
        field_varint(1, 12, &mut ty);
        field_bytes(4, &ty, &mut head);
        field_varint(6, 0, &mut head);
        field_bytes(900, &vec![0; pad], &mut head);
        let stripes = 15 * pad;
        let mut footer = vec![];
        chunks(&head, false, &mut footer);
        chunks(&[0x1a, 0x00].repeat(stripes), true, &mut footer);
        let stored = footer.len() as u64;
        assert!(stored < 2 * pad as u64, "{stored}");
        assert!(super::built_limit(stored) < 50 << 20);

        let mut postscript = vec![];
        field_varint(1, stored, &mut postscript);
        field_varint(2, 1, &mut postscript);
        field_varint(3, BLOCK as u64, &mut postscript);
        field_bytes(4, &[0, 12], &mut postscript);
        field_varint(5, 0, &mut postscript);
        field_bytes(8000, b"ORC", &mut postscript);
        let mut file = b"ORC".to_vec();
        file.extend_from_slice(&footer);
        file.extend_from_slice(&postscript);
        file.push(u8::try_from(postscript.len()).unwrap());

        let err = read_metadata(&mut Bytes::from(file))
            .unwrap_err()
            .to_string();
        let limit = super::built_limit(stored);
        assert!(
            err.contains(&format!("decodes to more than {limit} bytes")),
            "{err}"
        );
    }

    #[test]
    fn an_absent_metadata_length_reads_as_zero() {
        // Hive 0.11: a postscript with a footer length and no metadata length. Whatever the
        // footer bytes decode to, the missing length is not the failure.
        let mut postscript = vec![0x08];
        varint(5, &mut postscript);
        let mut bytes = vec![0xff; 20];
        bytes.extend_from_slice(&postscript);
        bytes.push(u8::try_from(postscript.len()).unwrap());
        if let Err(err) = read_metadata(&mut Bytes::from(bytes)) {
            let err = err.to_string();
            assert!(!err.contains("Metadata length"), "{err}");
            assert!(!err.contains("exceed the file"), "{err}");
        }
    }
}
