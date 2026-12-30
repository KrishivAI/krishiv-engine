// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./stripe.rs), Apache-2.0; see NOTICE.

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

//! A stripe: its metadata, footer, streams and the writer time zone its timestamps use.

use std::{collections::HashMap, io::Read, sync::Arc};

use crate::orc::array_decoder::BatchBytes;
use crate::orc::error::OptionExt;
use crate::orc::error::ResultExt;
use crate::orc::proto::wire::Decode;
use bytes::Bytes;
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};

use crate::orc::{
    column::Column,
    compression::{Compression, Decompressor},
    error::{self, IoSnafu, OutOfSpecSnafu, Result},
    proto::{self, StripeFooter, stream::Kind},
    reader::{ChunkReader, metadata::FileMetadata},
    schema::RootDataType,
    statistics::ColumnStatistics,
};

/// Stripe metadata parsed from the file tail metadata sections.
/// Does not contain the actual stripe bytes, as those are decoded
/// when they are required.
#[derive(Debug, Clone)]
pub(crate) struct StripeMetadata {
    /// Statistics of columns across this specific stripe
    column_statistics: Vec<ColumnStatistics>,
    /// Byte offset of start of stripe from start of file
    offset: u64,
    /// Byte length of index section
    index_length: u64,
    /// Byte length of data section
    data_length: u64,
    /// Byte length of footer section
    footer_length: u64,
    /// Number of rows in the stripe
    number_of_rows: u64,
}

impl StripeMetadata {
    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    pub(crate) fn index_length(&self) -> u64 {
        self.index_length
    }

    pub(crate) fn data_length(&self) -> u64 {
        self.data_length
    }

    pub(crate) fn footer_length(&self) -> u64 {
        self.footer_length
    }

    pub(crate) fn number_of_rows(&self) -> u64 {
        self.number_of_rows
    }

    pub(crate) fn column_statistics(&self) -> &[ColumnStatistics] {
        &self.column_statistics
    }

    pub(crate) fn footer_offset(&self) -> u64 {
        self.offset + self.index_length + self.data_length
    }
}

impl TryFrom<(&proto::StripeInformation, &proto::StripeStatistics)> for StripeMetadata {
    type Error = error::OrcError;

    fn try_from(value: (&proto::StripeInformation, &proto::StripeStatistics)) -> Result<Self> {
        let (info, statistics) = value;
        let column_statistics = statistics
            .col_stats
            .iter()
            .map(TryFrom::try_from)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            column_statistics,
            offset: info.offset(),
            index_length: info.index_length(),
            data_length: info.data_length(),
            footer_length: info.footer_length(),
            number_of_rows: info.number_of_rows(),
        })
    }
}

impl TryFrom<&proto::StripeInformation> for StripeMetadata {
    type Error = error::OrcError;

    fn try_from(value: &proto::StripeInformation) -> Result<Self> {
        Ok(Self {
            column_statistics: vec![],
            offset: value.offset(),
            index_length: value.index_length(),
            data_length: value.data_length(),
            footer_length: value.footer_length(),
            number_of_rows: value.number_of_rows(),
        })
    }
}

#[derive(Debug)]
pub(crate) struct Stripe {
    columns: Vec<Column>,
    stream_map: StreamMap,
    number_of_rows: usize,
    tz: Option<ZoneRef>,
    /// Krishiv: what the stripe's decoders allocate, counted before they do.
    bytes: Arc<BatchBytes>,
}

impl Stripe {
    pub(crate) fn new<R: ChunkReader>(
        reader: &mut R,
        file_metadata: &FileMetadata,
        projected_data_type: &RootDataType,
        info: &StripeMetadata,
    ) -> Result<Self> {
        let footer = reader
            .get_bytes(info.footer_offset(), info.footer_length())
            .context(IoSnafu)?;
        let footer = Arc::new(deserialize_stripe_footer(
            footer,
            file_metadata.compression(),
        )?);

        // Krishiv: every projected column (nested ones too) needs its encoding in the footer,
        // which `Column` looks up by position.
        let encodings = footer.columns.len();
        for col in projected_data_type.children() {
            if col
                .data_type()
                .all_indices()
                .iter()
                .any(|&i| i >= encodings)
            {
                return OutOfSpecSnafu {
                    msg: format!(
                        "stripe footer has {encodings} column encodings, too few for column {:?}",
                        col.name()
                    ),
                }
                .fail();
            }
        }

        let columns: Vec<Column> = projected_data_type
            .children()
            .iter()
            .map(|col| {
                Column::new(
                    col.name().to_string(),
                    col.data_type().clone(),
                    std::sync::Arc::<crate::orc::proto::StripeFooter>::clone(&footer),
                )
            })
            .collect();

        let mut stream_map = HashMap::new();
        let mut stream_offset = info.offset();
        // Krishiv: streams lie before the stripe footer; a length past it (or one that
        // overflows) is a corrupt file, whether or not the stream is projected.
        let streams_end = info.footer_offset();
        for stream in &footer.streams {
            let length = stream.length();
            let column_id = stream.column();
            let end = stream_offset
                .checked_add(length)
                .filter(|&end| end <= streams_end)
                .context(OutOfSpecSnafu {
                    msg: "stripe stream extends past the stripe footer",
                })?;
            if projected_data_type.contains_column_index(column_id as usize) {
                let kind = stream.kind();
                let data = reader.get_bytes(stream_offset, length).context(IoSnafu)?;
                stream_map.insert((column_id, kind), data);
            }
            stream_offset = end;
        }

        // Krishiv: an unknown zone is an error, not a panic.
        let tz = footer
            .writer_timezone
            .as_deref()
            .map(|zone| {
                resolve_zone(zone).map_err(|_| {
                    OutOfSpecSnafu {
                        msg: format!("unknown writer time zone {zone:?}"),
                    }
                    .build()
                })
            })
            .transpose()?;

        Ok(Self {
            columns,
            stream_map: StreamMap {
                inner: stream_map,
                compression: file_metadata.compression(),
            },
            number_of_rows: usize::try_from(info.number_of_rows()).map_err(|_| {
                OutOfSpecSnafu {
                    msg: "stripe row count does not fit in memory",
                }
                .build()
            })?,
            tz,
            bytes: Arc::default(),
        })
    }

    pub(crate) fn number_of_rows(&self) -> usize {
        self.number_of_rows
    }

    pub(crate) fn stream_map(&self) -> &StreamMap {
        &self.stream_map
    }

    pub(crate) fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// The byte count every decoder of this stripe charges.
    pub(crate) fn bytes(&self) -> &Arc<BatchBytes> {
        &self.bytes
    }

    pub(crate) fn writer_tz(&self) -> Option<ZoneRef> {
        self.tz.clone()
    }

    /// Parse row indexes from the stripe index section
    ///
    /// According to ORC spec, row indexes are only loaded when predicate pushdown
    /// is used or when seeking to a particular row. This function performs lazy
    /// parsing of ROW_INDEX streams from the stripe's index section.
    ///
    /// # Arguments
    ///
    /// * `file_metadata` - File metadata containing row_index_stride
    ///
    /// # Returns
    ///
    /// * `Ok(StripeRowIndex)` - Parsed row indexes for all primitive columns
    /// * `Err(OrcError)` - If parsing fails or row_index_stride is not available
    ///
    /// # Example
    ///
    /// ```text
    /// let row_index = stripe.read_row_indexes(file_metadata)?;
    /// // Access statistics for each row group
    /// if let Some(col_index) = row_index.column(0) {
    ///     for row_group_idx in 0..col_index.num_row_groups() {
    ///         if let Some(stats) = col_index.row_group_stats(row_group_idx) {
    ///             println!("Row group {}: {:?}", row_group_idx, stats);
    ///         }
    ///     }
    /// }
    /// ```
    pub(crate) fn read_row_indexes(
        &self,
        file_metadata: &crate::orc::reader::metadata::FileMetadata,
    ) -> Result<crate::orc::row_index::StripeRowIndex> {
        let rows_per_group = file_metadata.row_index_stride().unwrap_or(10_000); // Default per ORC spec

        crate::orc::row_index::parse_stripe_row_indexes(
            &self.stream_map,
            &self.columns,
            self.number_of_rows,
            rows_per_group,
        )
    }
}

#[derive(Debug)]
pub(crate) struct StreamMap {
    /// <(ColumnId, Kind), Bytes>
    inner: HashMap<(u32, Kind), Bytes>,
    compression: Option<Compression>,
}

impl StreamMap {
    pub(crate) fn get(&self, column: &Column, kind: Kind) -> Decompressor {
        // There is edge case where if column has no data then the stream might be omitted entirely
        // (e.g. if there is only 1 null element, then it'll have present stream, but no data stream)
        // See the integration::meta_data test for an example of this
        // TODO: some better way to handle this?
        self.get_opt(column, kind)
            .unwrap_or_else(Decompressor::empty)
    }

    pub(crate) fn get_opt(&self, column: &Column, kind: Kind) -> Option<Decompressor> {
        let column_id = column.column_id();

        self.inner
            .get(&(column_id, kind))
            .cloned()
            .map(|data| Decompressor::new(data, self.compression, vec![]))
    }
}

fn deserialize_stripe_footer(
    bytes: Bytes,
    compression: Option<Compression>,
) -> Result<StripeFooter> {
    let mut buffer = vec![];
    Decompressor::new(bytes, compression, vec![])
        .read_to_end(&mut buffer)
        .context(error::IoSnafu)?;
    StripeFooter::decode(buffer.as_slice()).context(error::DecodeProtoSnafu)
}
