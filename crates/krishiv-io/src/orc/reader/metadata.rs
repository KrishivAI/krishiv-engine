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
use crate::orc::error::{self, EmptyFileSnafu, OutOfSpecSnafu, Result};
use crate::orc::proto::{self, Footer, Metadata, PostScript};
use crate::orc::schema::RootDataType;
use crate::orc::statistics::ColumnStatistics;
use crate::orc::stripe::StripeMetadata;

use crate::orc::reader::ChunkReader;

const DEFAULT_FOOTER_SIZE: u64 = 16 * 1024;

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

    let metadata = deserialize_footer_metadata(
        tail_bytes.slice(tail_bytes.len() - metadata_length..),
        compression,
    )?;

    FileMetadata::from_proto(&postscript, &footer, &metadata)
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
    let mut buffer = vec![];
    Decompressor::new(bytes, compression, vec![])
        .read_to_end(&mut buffer)
        .context(error::IoSnafu)?;
    Footer::decode(buffer.as_slice()).context(error::DecodeProtoSnafu)
}

fn deserialize_footer_metadata(bytes: Bytes, compression: Option<Compression>) -> Result<Metadata> {
    let mut buffer = vec![];
    Decompressor::new(bytes, compression, vec![])
        .read_to_end(&mut buffer)
        .context(error::IoSnafu)?;
    Metadata::decode(buffer.as_slice()).context(error::DecodeProtoSnafu)
}

#[cfg(test)]
mod tail_tests {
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
