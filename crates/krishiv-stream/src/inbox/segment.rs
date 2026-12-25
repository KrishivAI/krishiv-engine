// SPDX-License-Identifier: Apache-2.0
//! The segment file: the checkpoint files' header line ([`crate::checkpoint_file`]), then one
//! Arrow IPC stream with zstd buffers. The lane, the `seq`, the receiver's generation and the row
//! count are in the IPC schema's metadata, under `krishiv.inbox.*`.
//!
//! The header's checksum covers the body, so a torn or flipped file is damage
//! ([`CheckpointFileError::is_corrupt`]). A file that passes it but does not decode was written so:
//! a bug or another build, a hard error.

use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_ipc::CompressionType;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_schema::{ArrowError, Metadata, Schema, SchemaRef};

use crate::checkpoint_file::{CheckpointFileError, WriterId, decode_bytes, encode_bytes};

/// The header's `kind`.
pub const SEGMENT_KIND: &str = "inbox_segment";
/// The version this build writes.
pub const SEGMENT_FORMAT_VERSION: u16 = 1;
/// The oldest version this build reads.
pub const SEGMENT_MIN_FORMAT_VERSION: u16 = 1;

const LANE: &str = "krishiv.inbox.lane";
const SEQ: &str = "krishiv.inbox.seq";
const GENERATION: &str = "krishiv.inbox.generation";
const ROWS: &str = "krishiv.inbox.rows";

/// What a segment says about itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHead {
    /// The lane it belongs to.
    pub lane: u32,
    /// Its position in the lane.
    pub seq: u64,
    /// The restore generation of the receiver that wrote it.
    pub generation: u32,
    /// Its row count; an empty segment only holds its place in the lane.
    pub rows: u64,
}

/// A decoded segment.
#[derive(Debug, Clone, PartialEq)]
pub struct Segment {
    /// What the segment says about itself.
    pub head: SegmentHead,
    /// The rows' schema, as the receiver gave it.
    pub schema: SchemaRef,
    /// The rows.
    pub batches: Vec<RecordBatch>,
}

fn body_error(e: impl std::fmt::Display) -> CheckpointFileError {
    CheckpointFileError::Body {
        kind: SEGMENT_KIND,
        message: e.to_string(),
        written_by: None,
    }
}

/// Encodes `batches`, all of `schema`, as segment `seq` of `lane`.
///
/// # Errors
/// When Arrow refuses to write the batches (one of another schema, for example).
pub fn encode_segment(
    lane: u32,
    seq: u64,
    generation: u32,
    writer: WriterId,
    schema: &Schema,
    batches: &[RecordBatch],
) -> Result<Vec<u8>, CheckpointFileError> {
    let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    let mut metadata = schema.metadata.clone();
    metadata.insert(LANE.to_owned(), lane.to_string());
    metadata.insert(SEQ.to_owned(), seq.to_string());
    metadata.insert(GENERATION.to_owned(), generation.to_string());
    metadata.insert(ROWS.to_owned(), rows.to_string());
    let tagged = Arc::new(Schema::new_with_metadata(schema.fields.clone(), metadata));
    let body = write_stream(&tagged, batches).map_err(body_error)?;
    encode_bytes(SEGMENT_KIND, SEGMENT_FORMAT_VERSION, writer, &body)
}

fn write_stream(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, ArrowError> {
    let options = IpcWriteOptions::default().try_with_compression(Some(CompressionType::ZSTD))?;
    let mut out = StreamWriter::try_new_with_options(Vec::new(), schema, options)?;
    for batch in batches {
        // The writer does not compare schemas, and a mismatch would only show at the read.
        if batch.schema_ref().fields != schema.fields {
            return Err(ArrowError::SchemaError(
                "a batch does not have the segment's schema".to_owned(),
            ));
        }
        out.write(batch)?;
    }
    out.into_inner()
}

/// Decodes a whole segment file.
///
/// # Errors
/// [`CheckpointFileError`]: damage, a newer version, or a body that does not decode.
pub fn decode_segment(bytes: &[u8]) -> Result<Segment, CheckpointFileError> {
    let (reader, head, schema) = open(bytes)?;
    let batches = reader
        .map(|b| b.and_then(|b| with_receiver_schema(&b, &schema)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(body_error)?;
    let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    if rows != head.rows {
        return Err(body_error(format!(
            "it holds {rows} rows, its metadata says {}",
            head.rows
        )));
    }
    Ok(Segment {
        head,
        schema,
        batches,
    })
}

/// Gives a batch the receiver's schema: the same fields, without the segment's own metadata.
///
/// `RecordBatch::with_schema` refuses this, because it only ever adds metadata.
fn with_receiver_schema(
    batch: &RecordBatch,
    schema: &SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), batch.columns().to_vec(), &rows)
}

/// Checks a segment file and reads only what it says about itself.
///
/// # Errors
/// As [`decode_segment`], but the rows are not decoded.
pub fn decode_head(bytes: &[u8]) -> Result<SegmentHead, CheckpointFileError> {
    open(bytes).map(|(_, head, _)| head)
}

type Opened<'a> = (StreamReader<&'a [u8]>, SegmentHead, SchemaRef);

fn open(bytes: &[u8]) -> Result<Opened<'_>, CheckpointFileError> {
    let (_, body) = decode_bytes(
        SEGMENT_KIND,
        SEGMENT_MIN_FORMAT_VERSION..=SEGMENT_FORMAT_VERSION,
        bytes,
    )?;
    let reader = StreamReader::try_new(body, None).map_err(body_error)?;
    let tagged = reader.schema();
    let mut metadata = tagged.metadata.clone();
    let head = SegmentHead {
        lane: take(&mut metadata, LANE)?,
        seq: take(&mut metadata, SEQ)?,
        generation: take(&mut metadata, GENERATION)?,
        rows: take(&mut metadata, ROWS)?,
    };
    let schema = Arc::new(Schema::new_with_metadata(tagged.fields.clone(), metadata));
    Ok((reader, head, schema))
}

/// Takes a number out of the schema metadata, which then holds only what the receiver gave.
fn take<T: std::str::FromStr>(
    metadata: &mut Metadata,
    key: &str,
) -> Result<T, CheckpointFileError> {
    metadata
        .remove(key)
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| body_error(format!("no valid `{key}` in its metadata")))
}

#[cfg(test)]
mod tests;
