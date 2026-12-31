// SPDX-License-Identifier: Apache-2.0
//! Spill frames as bytes, for a place that is not a local file (checkpoint objects in an object store).
//!
//! The bytes have the layout of a spill file (`format.rs`, version 1), but nothing here opens, caps or deletes a file:
//! the caller moves the bytes and accounts for them. The writer's [`FrameIndex`] stays in memory, so a reader fetches
//! each frame by its range and asks for its memory before it does. Like a spill file, the bytes mean nothing to
//! another process.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_ipc::writer::{IpcWriteContext, IpcWriteOptions, StreamWriter};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use krishiv_types::batch::{Batch, Weights};

use super::format::{
    Crc32, FRAME_HEADER_LEN, FrameHeader, KIND_FOOTER, KIND_PLAIN, KIND_WEIGHTED, WEIGHT_COLUMN,
    file_header,
};
use super::reader::decode_frame;
use super::writer::{
    compact_batch, copy_bytes, decoded_bytes, encode_error, scratch_bytes, write_stream,
};
use super::{SpillConfig, SpillError, SpillWriter};

/// Where one frame lies in its bytes, and what reading it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSpan {
    offset: u64,
    header: FrameHeader,
    rows: u64,
}

impl FrameSpan {
    /// The byte range of the frame, its header included.
    #[must_use]
    pub fn range(&self) -> std::ops::Range<u64> {
        let end = self
            .offset
            .saturating_add(FRAME_HEADER_LEN as u64)
            .saturating_add(self.header.len);
        self.offset..end
    }

    /// Rows in the frame.
    #[must_use]
    pub const fn num_rows(&self) -> u64 {
        self.rows
    }

    /// Memory the frame's bytes and its decoded batch need together. Reserve it before the bytes are read.
    #[must_use]
    pub fn read_bytes(&self) -> usize {
        let range = self.range();
        let need = (range.end - range.start).saturating_add(self.header.decoded);
        usize::try_from(need).unwrap_or(usize::MAX)
    }
}

/// The frames of one finished run of bytes. Dropping it deletes nothing.
#[derive(Debug, Clone)]
pub struct FrameIndex {
    name: PathBuf,
    schema: SchemaRef,
    frames: Vec<FrameSpan>,
    rows: u64,
    bytes: u64,
}

impl FrameIndex {
    /// The schema of the batches.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The data frames, in the order they were written.
    #[must_use]
    pub fn frames(&self) -> &[FrameSpan] {
        &self.frames
    }

    /// Rows in all frames.
    #[must_use]
    pub const fn num_rows(&self) -> u64 {
        self.rows
    }

    /// Length of the bytes, header and footer included.
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Memory the index itself takes.
    #[must_use]
    pub fn index_bytes(&self) -> usize {
        self.frames
            .capacity()
            .saturating_mul(size_of::<FrameSpan>())
    }

    /// The batch of `span`, a frame of this index, from `bytes`, what its [`range`](FrameSpan::range) reads now.
    ///
    /// The bytes must be the ones that were written: the header is compared with the index, checksum included, before
    /// anything is decoded.
    ///
    /// # Errors
    /// [`SpillError::Corrupt`], naming the object, for any other bytes.
    pub fn decode(&self, span: &FrameSpan, bytes: &Buffer) -> Result<Batch, SpillError> {
        let corrupt = |reason: String| {
            SpillError::corrupt(
                &self.name,
                format!("{reason}, in the frame at offset {}", span.offset),
            )
        };
        let want = span.range().end - span.offset;
        if bytes.len() as u64 != want {
            return Err(corrupt(format!("{} bytes instead of {want}", bytes.len())));
        }
        let header = bytes
            .as_slice()
            .first_chunk::<FRAME_HEADER_LEN>()
            .map(FrameHeader::parse);
        if header != Some(span.header) {
            return Err(corrupt("not the frame that was written".to_owned()));
        }
        let payload = bytes.slice(FRAME_HEADER_LEN);
        if span.header.checksum(&payload) != span.header.crc {
            return Err(corrupt("checksum mismatch".to_owned()));
        }
        let batch = decode_frame(&span.header, payload, &self.schema).map_err(corrupt)?;
        if batch.num_rows() as u64 != span.rows {
            return Err(corrupt(format!(
                "{} rows instead of {}",
                batch.num_rows(),
                span.rows
            )));
        }
        Ok(batch)
    }
}

/// Turns batches into spill frames, one after the other.
///
/// It reserves nothing: ask for [`encode_bytes`](Self::encode_bytes) before each [`encode`](Self::encode). The codec
/// state (about 0.6 MiB for LZ4) is one per encoder and not counted there.
#[derive(Debug)]
pub struct FrameEncoder {
    options: IpcWriteOptions,
    ipc: IpcWriteContext,
    weighted_schema: SchemaRef,
    index: FrameIndex,
}

impl FrameEncoder {
    /// An encoder for batches of `schema`, and the bytes that come before the first frame. The codec is the one
    /// `config` gives to spill files; `name` is what errors call the bytes.
    ///
    /// # Errors
    /// [`SpillError::Io`] for a schema Arrow IPC cannot encode.
    pub fn new(
        name: &str,
        schema: SchemaRef,
        config: &SpillConfig,
    ) -> Result<(Self, Vec<u8>), SpillError> {
        let name = PathBuf::from(name);
        let failed = |e: ArrowError| encode_error(&name, &e);
        let options = config
            .codec
            .write_options(config.zstd_level)
            .map_err(failed)?;
        // Arrow's own check of the schema; the weights only add an `Int64` column.
        StreamWriter::try_new_with_options(std::io::sink(), &schema, options.clone())
            .map_err(failed)?;
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(WEIGHT_COLUMN, DataType::Int64, false)));
        let weighted_schema =
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let start = file_header().to_vec();
        let index = FrameIndex {
            name,
            schema,
            frames: Vec::new(),
            rows: 0,
            bytes: start.len() as u64,
        };
        let encoder = Self {
            options,
            ipc: IpcWriteContext::default(),
            weighted_schema,
            index,
        };
        Ok((encoder, start))
    }

    /// The most memory an [`encode`](Self::encode) of `batch` holds besides the batch, the returned bytes included.
    #[must_use]
    pub fn encode_bytes(batch: &Batch) -> usize {
        let frame = u64::try_from(SpillWriter::frame_bytes(batch)).unwrap_or(u64::MAX);
        // Twice: the body Arrow builds, and the frame it is copied into, which grows by doubling as the body does.
        copy_bytes(batch).saturating_add(scratch_bytes(batch, frame, true).saturating_mul(2))
    }

    /// The next frame, holding `batch` with its weights. Its bytes follow all bytes returned before.
    ///
    /// # Errors
    /// [`SpillError::Io`] when Arrow cannot encode the batch; [`SpillError::Internal`] for a batch of another schema.
    /// The encoder is then unchanged.
    pub fn encode(&mut self, batch: &Batch) -> Result<Vec<u8>, SpillError> {
        if batch.schema() != self.index.schema {
            return Err(SpillError::Internal(format!(
                "frame encoder for schema {:?} got a batch with schema {:?}",
                self.index.schema,
                batch.schema()
            )));
        }
        let name = self.index.name.clone();
        let failed = |e: ArrowError| encode_error(&name, &e);
        let compacted = match copy_bytes(batch) {
            0 => None,
            _ => Some(compact_batch(batch).map_err(failed)?),
        };
        let batch = compacted.as_ref().unwrap_or(batch);
        let (record, kind, constant) = self.record(batch).map_err(failed)?;
        let mut frame = vec![0; FRAME_HEADER_LEN];
        write_stream(&mut frame, &record, &self.options, &mut self.ipc).map_err(failed)?;
        let rows = batch.num_rows() as u64;
        let header = seal(&mut frame, kind, constant, decoded_bytes(batch));
        self.index.frames.push(FrameSpan {
            offset: self.index.bytes,
            header,
            rows,
        });
        self.index.rows += rows;
        self.index.bytes += frame.len() as u64;
        Ok(frame)
    }

    /// `batch` as one record, its weights as the last column when they differ by row.
    fn record(&self, batch: &Batch) -> Result<(RecordBatch, u8, i64), ArrowError> {
        let weights = match batch.weights() {
            Weights::Const(w) => return Ok((batch.data().clone(), KIND_PLAIN, *w)),
            Weights::Column(weights) => weights,
        };
        let mut columns: Vec<ArrayRef> = batch.data().columns().to_vec();
        columns.push(Arc::new(weights.clone()));
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let schema = Arc::clone(&self.weighted_schema);
        let record = RecordBatch::try_new_with_options(schema, columns, &options)?;
        Ok((record, KIND_WEIGHTED, 0))
    }

    /// The bytes that come after the last frame, and the index of what was written.
    #[must_use]
    pub fn finish(self) -> (Vec<u8>, FrameIndex) {
        let mut index = self.index;
        let mut footer = vec![0; FRAME_HEADER_LEN];
        footer.extend((index.frames.len() as u64).to_le_bytes());
        footer.extend(index.rows.to_le_bytes());
        seal(&mut footer, KIND_FOOTER, 0, 0);
        index.bytes += footer.len() as u64;
        index.frames.shrink_to_fit();
        (footer, index)
    }

    /// What errors call the bytes.
    #[must_use]
    pub fn name(&self) -> &Path {
        &self.index.name
    }
}

/// Fills in the header at the start of `frame`, whose payload is complete.
fn seal(frame: &mut [u8], kind: u8, constant: i64, decoded: u64) -> FrameHeader {
    let (head, payload) = frame.split_at_mut(FRAME_HEADER_LEN);
    let header = FrameHeader {
        kind,
        constant,
        len: payload.len() as u64,
        decoded,
        crc: 0,
    };
    let mut crc = Crc32::new();
    crc.update(payload);
    let sealed = header.seal(crc);
    head.copy_from_slice(&sealed);
    FrameHeader::parse(&sealed)
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests;
