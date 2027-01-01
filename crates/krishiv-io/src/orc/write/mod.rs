// SPDX-License-Identifier: Apache-2.0
//! The ORC writer: stripes of encoded and compressed columns, then the statistics, the footer
//! and the postscript.
//!
//! Types, attributes and options follow Spark 4.2 (`OrcUtils`, `OrcSerializer`, `OrcOptions`),
//! or Iceberg's Java writer for the files of its tables (`iceberg`).
//! Not written: dictionary encoding, row indexes and bloom filters. The writer time zone is
//! UTC, and dates and timestamps are in the proleptic Gregorian calendar.

mod column;
mod compress;
mod iceberg;
pub(super) mod options;
mod proto;
mod stats;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use bytes::Bytes;

use self::column::{ColumnWriter, StripeParts, Style};
use self::compress::Codec;
pub use self::iceberg::{IcebergOrcCodec, IcebergOrcOptions, iceberg_orc_encoder};
use self::proto::Message;
use self::stats::ColumnStats;
use super::compression::CompressionType;
use crate::error::{FormatError, FormatResult};
use crate::format::{Encoder, SPARK_FILE_VERSION, WrittenFile};
use crate::options::FormatOptions;
use crate::stats::{FileStatistics, Precision};

const MAGIC: &[u8] = b"ORC";

/// Encoded bytes, before compression, at which a stripe ends (`orc.stripe.size`: 64 MiB).
const STRIPE_BYTES: usize = 64 << 20;

/// Rows written between two looks at the size of the stripe.
const SLICE_ROWS: usize = 1024;

/// The version of the format: 0.12, as Hive and Spark write it.
const FORMAT_VERSION: [u64; 2] = [0, 12];

/// `writerVersion` of the postscript: `ORC_135`, the first whose timestamp statistics are UTC.
const WRITER_VERSION: u64 = 6;

/// `writer` of the footer: not one of the registered writers, so that readers do not apply the
/// workarounds for the bugs of one.
const WRITER: u64 = u32::MAX as u64;

/// `CalendarKind.PROLEPTIC_GREGORIAN`.
const PROLEPTIC_GREGORIAN: u64 = 2;

/// Writes batches as one ORC file.
pub(super) struct OrcEncoder {
    codec: Codec,
    /// Encoded bytes, before compression, at which a stripe ends.
    stripe_bytes: usize,
    /// Key-value pairs of the footer.
    metadata: Vec<(String, String)>,
    /// The columns whose statistics [`Encoder::finish`] returns, by column id.
    described: Vec<iceberg::Described>,
    root: ColumnWriter,
    /// `Type` messages, by column id.
    types: Vec<Message>,
    /// Bytes ready to be taken, in file order.
    out: Vec<u8>,
    /// Bytes taken already.
    taken: u64,
    /// Rows in the current stripe.
    stripe_rows: u64,
    rows: u64,
    /// `StripeInformation` messages.
    stripes: Vec<Message>,
    /// `StripeStatistics` messages.
    stripe_stats: Vec<Message>,
    /// Statistics of the file, by column id.
    stats: Vec<ColumnStats>,
}

impl OrcEncoder {
    /// # Errors
    /// A column type that Spark does not write to ORC, or an unknown or unsupported codec.
    pub(super) fn new(schema: &Schema, o: &FormatOptions) -> FormatResult<Self> {
        let codec = options::compression(o)?.into();
        let version = (
            "org.apache.spark.version".to_owned(),
            SPARK_FILE_VERSION.to_owned(),
        );
        Self::with(schema, Style::Spark, codec, STRIPE_BYTES, vec![version])
    }

    fn with(
        schema: &Schema,
        style: Style,
        codec: Codec,
        stripe_bytes: usize,
        metadata: Vec<(String, String)>,
    ) -> FormatResult<Self> {
        let mut types = Vec::new();
        let mut root = ColumnWriter::root(schema.fields(), style, &mut types)?;
        // The statistics of no rows: a file without stripes has them too.
        let mut empty = StripeParts::default();
        root.finish_stripe(&mut empty);
        Ok(Self {
            codec,
            stripe_bytes,
            metadata,
            described: match style {
                Style::Spark => Vec::new(),
                Style::Iceberg => iceberg::described(schema.fields()),
            },
            root,
            types,
            out: MAGIC.to_vec(),
            taken: 0,
            stripe_rows: 0,
            rows: 0,
            stripes: Vec::new(),
            stripe_stats: Vec::new(),
            stats: empty.stats,
        })
    }

    fn position(&self) -> u64 {
        self.taken + self.out.len() as u64
    }

    fn end_stripe(&mut self) -> FormatResult<()> {
        if self.stripe_rows == 0 {
            return Ok(());
        }
        let offset = self.position();
        let mut parts = StripeParts::default();
        self.root.finish_stripe(&mut parts);

        let mut footer = Message::default();
        for s in &parts.streams {
            let start = self.out.len();
            compress::compress(self.codec, &s.data, &mut self.out)?;
            let mut stream = Message::default();
            stream
                .uint(1, s.kind)
                .uint(2, s.column)
                .uint(3, (self.out.len() - start) as u64);
            footer.message(1, &stream);
        }
        for encoding in &parts.encodings {
            footer.message(2, encoding);
        }
        footer.bytes(3, b"UTC");
        let data_end = self.position();
        compress::compress(self.codec, footer.as_bytes(), &mut self.out)?;

        let mut stripe = Message::default();
        stripe
            .uint(1, offset)
            .uint(2, 0)
            .uint(3, data_end - offset)
            .uint(4, self.position() - data_end)
            .uint(5, self.stripe_rows);
        self.stripes.push(stripe);

        let mut stats = Message::default();
        for (of_file, of_stripe) in self.stats.iter_mut().zip(&parts.stats) {
            stats.message(1, &of_stripe.message());
            of_file.merge(of_stripe);
        }
        self.stripe_stats.push(stats);
        self.rows += self.stripe_rows;
        self.stripe_rows = 0;
        Ok(())
    }

    /// Appends the metadata, the footer and the postscript.
    fn write_tail(&mut self) -> FormatResult<()> {
        let content = self.position();
        let mut metadata = Message::default();
        for s in &self.stripe_stats {
            metadata.message(1, s);
        }
        compress::compress(self.codec, metadata.as_bytes(), &mut self.out)?;
        let metadata_end = self.position();

        let mut footer = Message::default();
        footer.uint(1, MAGIC.len() as u64).uint(2, content);
        for s in &self.stripes {
            footer.message(3, s);
        }
        for t in &self.types {
            footer.message(4, t);
        }
        for (name, value) in &self.metadata {
            let mut item = Message::default();
            item.bytes(1, name.as_bytes()).bytes(2, value.as_bytes());
            footer.message(5, &item);
        }
        footer.uint(6, self.rows);
        for s in &self.stats {
            footer.message(7, &s.message());
        }
        footer
            .uint(8, 0)
            .uint(9, WRITER)
            .uint(11, PROLEPTIC_GREGORIAN)
            .bytes(
                12,
                concat!("krishiv ", env!("CARGO_PKG_VERSION")).as_bytes(),
            );
        compress::compress(self.codec, footer.as_bytes(), &mut self.out)?;

        let mut postscript = Message::default();
        postscript
            .uint(1, self.position() - metadata_end)
            .uint(2, compression_kind(self.codec.kind));
        if self.codec.kind.is_some() {
            postscript.uint(3, compress::BLOCK as u64);
        }
        postscript
            .packed(4, FORMAT_VERSION)
            .uint(5, metadata_end - content)
            .uint(6, WRITER_VERSION)
            .bytes(8000, MAGIC);
        let bytes = postscript.as_bytes();
        let length = u8::try_from(bytes.len())
            .map_err(|_| FormatError::WriteFailed("ORC: the postscript is too long".to_owned()))?;
        self.out.extend_from_slice(bytes);
        self.out.push(length);
        Ok(())
    }
}

/// `CompressionKind` of the postscript.
fn compression_kind(codec: Option<CompressionType>) -> u64 {
    match codec {
        None => 0,
        Some(CompressionType::Zlib) => 1,
        Some(CompressionType::Snappy) => 2,
        Some(CompressionType::Lzo) => 3,
        Some(CompressionType::Lz4) => 4,
        Some(CompressionType::Zstd) => 5,
    }
}

impl Encoder for OrcEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        let mut from = 0;
        while from < batch.num_rows() {
            let rows = SLICE_ROWS.min(batch.num_rows() - from);
            let part = batch.slice(from, rows);
            self.root.write_root(part.columns(), rows)?;
            self.stripe_rows += rows as u64;
            from += rows;
            if self.root.estimate() >= self.stripe_bytes {
                self.end_stripe()?;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> FormatResult<()> {
        self.end_stripe()
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        if self.out.is_empty() {
            return None;
        }
        self.taken += self.out.len() as u64;
        Some(Bytes::from(std::mem::take(&mut self.out)))
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        self.end_stripe()?;
        self.write_tail()?;
        let size = self.position();
        Ok(WrittenFile::new(
            Bytes::from(std::mem::take(&mut self.out)),
            FileStatistics {
                rows: Precision::Exact(self.rows),
                bytes: Precision::Exact(size),
                columns: iceberg::statistics(&self.described, &self.stats, self.rows),
            },
        ))
    }

    fn buffered_bytes(&self) -> usize {
        // The statistics and the stripe list stay until the file ends.
        let stripes = self.stripes.iter().chain(&self.stripe_stats);
        let file_stats = self.stats.iter().map(ColumnStats::held_bytes);
        // Live entries are counted below, so only the unused slots are added here.
        let unused = |len: usize, capacity: usize, size: usize| (capacity - len) * size;
        let slots = unused(
            self.stripes.len(),
            self.stripes.capacity(),
            size_of::<Message>(),
        ) + unused(
            self.stripe_stats.len(),
            self.stripe_stats.capacity(),
            size_of::<Message>(),
        ) + unused(
            self.stats.len(),
            self.stats.capacity(),
            size_of::<ColumnStats>(),
        );
        self.out.capacity()
            + slots
            + self.root.estimate()
            + self.root.stats_bytes()
            + stripes.map(Message::held_bytes).sum::<usize>()
            + file_stats.sum::<usize>()
    }

    fn written_bytes(&self) -> u64 {
        self.position() + self.root.estimate() as u64
    }
}

#[cfg(test)]
mod tests;
