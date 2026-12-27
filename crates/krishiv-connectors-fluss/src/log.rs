// SPDX-License-Identifier: Apache-2.0
//! The batches of a table's log: a fixed header and one Arrow record batch without its schema.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::read_record_batch;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_ipc::{CompressionType, MessageHeader, root_as_message};
use arrow_schema::SchemaRef;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use krishiv_common::checksum::crc32c;

use crate::error::FlussError;
use crate::schema::Compression;

/// The base offset and the length, which the length does not count.
const OVERHEAD: usize = 12;
/// The bytes of a header of format 0.
const HEADER: usize = 48;
/// The most bytes the buffers of one batch may have once decompressed.
const MAX_BATCH: u64 = 1 << 30;

const DAMAGED: FlussError = FlussError::Protocol("a batch of the table's log is damaged");

/// One batch, its Arrow data still encoded.
#[derive(Clone, Debug)]
pub(crate) struct LogBatch {
    /// The offset of its first row.
    pub(crate) base: i64,
    /// The offset after its last one.
    pub(crate) next: i64,
    /// The version of the table's schema it was written with.
    pub(crate) schema_id: i32,
    rows: usize,
    data: Bytes,
}

/// Takes the next batch from the front of `records`; `None` when no whole batch is left. A server may cut the last one.
pub(crate) fn next_batch(records: &mut Bytes) -> Result<Option<LogBatch>, FlussError> {
    let Some(mut start) = records.get(..OVERHEAD) else {
        return Ok(None);
    };
    let base = start.get_i64_le();
    let length = usize::try_from(start.get_i32_le()).map_err(|_| DAMAGED)?;
    let end = length.checked_add(OVERHEAD).ok_or(DAMAGED)?;
    if records.len() < end {
        return Ok(None);
    }
    let mut rest = records.split_to(end).slice(OVERHEAD..);
    let magic = rest.try_get_u8().map_err(short)?;
    let _commit_time = rest.try_get_i64_le().map_err(short)?;
    match magic {
        0 | 1 => {}
        2 => {
            let _leader_epoch = rest.try_get_i32_le().map_err(short)?;
        }
        _ => {
            return Err(FlussError::Protocol(
                "the table's log has a format this connector does not know",
            ));
        }
    }
    if rest.try_get_u32_le().map_err(short)? != crc32c(&rest) {
        return Err(FlussError::Protocol(
            "a batch of the table's log has a wrong checksum",
        ));
    }
    let schema_id = i32::from(rest.try_get_i16_le().map_err(short)?);
    let append_only = rest.try_get_u8().map_err(short)? & 1 == 1;
    let last = rest.try_get_i32_le().map_err(short)?;
    let _writer = rest.try_get_i64_le().map_err(short)?;
    let _sequence = rest.try_get_i32_le().map_err(short)?;
    let rows = usize::try_from(rest.try_get_i32_le().map_err(short)?).map_err(|_| DAMAGED)?;
    if magic > 0 {
        let statistics =
            usize::try_from(rest.try_get_i32_le().map_err(short)?).map_err(|_| DAMAGED)?;
        if rest.len() < statistics {
            return Err(DAMAGED);
        }
        rest.advance(statistics);
    }
    if !append_only && rows > 0 {
        if rest.len() < rows {
            return Err(DAMAGED);
        }
        // 0 is an appended row and 1 an inserted one; a log table has no other changes.
        if rest.split_to(rows).iter().any(|change| *change > 1) {
            return Err(FlussError::Protocol(
                "the log of a table without a primary key has a change of a row",
            ));
        }
    }
    if last < 0 || base < 0 || (rows > 0 && usize::try_from(last).ok() != rows.checked_sub(1)) {
        return Err(DAMAGED);
    }
    let next = base
        .checked_add(i64::from(last))
        .and_then(|last| last.checked_add(1));
    Ok(Some(LogBatch {
        base,
        next: next.ok_or(DAMAGED)?,
        schema_id,
        rows,
        data: rest,
    }))
}

fn short<E>(_: E) -> FlussError {
    DAMAGED
}

impl LogBatch {
    /// The rows, of the columns `projection` counts in `schema`.
    pub(crate) fn decode(
        &self,
        schema: &SchemaRef,
        projection: &[usize],
    ) -> Result<RecordBatch, FlussError> {
        if self.rows == 0 {
            let schema = schema.project(projection).map_err(short)?;
            return Ok(RecordBatch::new_empty(schema.into()));
        }
        let mut data = self.data.clone();
        if data.try_get_u32_le().map_err(short)? != u32::MAX {
            return Err(DAMAGED);
        }
        let size = usize::try_from(data.try_get_u32_le().map_err(short)?).map_err(short)?;
        if data.len() < size {
            return Err(DAMAGED);
        }
        let head = data.split_to(size);
        data.advance((size.wrapping_neg() % 8).min(data.len()));
        let message = root_as_message(&head).map_err(short)?;
        if message.header_type() != MessageHeader::RecordBatch {
            return Err(DAMAGED);
        }
        let body = usize::try_from(message.bodyLength()).map_err(short)?;
        if data.len() < body {
            return Err(DAMAGED);
        }
        data.truncate(body);
        let batch = message.header_as_record_batch().ok_or(DAMAGED)?;
        if usize::try_from(batch.length()).ok() != Some(self.rows) {
            return Err(DAMAGED);
        }
        check_buffers(&batch, &data)?;
        // The reader wants its buffers aligned, and the bytes from the network are not.
        let body = Buffer::from(&data[..]);
        read_record_batch(
            &body,
            batch,
            Arc::clone(schema),
            &std::collections::HashMap::new(),
            Some(projection),
            &message.version(),
        )
        .map_err(short)
    }
}

/// Refuses what the Arrow reader would trust: ranges outside the body, and sizes nobody would write.
fn check_buffers(batch: &arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<(), FlussError> {
    let nodes = batch.nodes().ok_or(DAMAGED)?;
    if nodes
        .iter()
        .any(|n| n.length() < 0 || !(0..=n.length()).contains(&n.null_count()))
    {
        return Err(DAMAGED);
    }
    let mut total = 0_u64;
    for buffer in batch.buffers().ok_or(DAMAGED)? {
        let (Ok(from), Ok(length)) = (
            usize::try_from(buffer.offset()),
            usize::try_from(buffer.length()),
        ) else {
            return Err(DAMAGED);
        };
        let end = from.checked_add(length).ok_or(DAMAGED)?;
        let bytes = body.get(from..end).ok_or(DAMAGED)?;
        if batch.compression().is_none() || bytes.is_empty() {
            continue;
        }
        // -1 means that this buffer is not compressed.
        let (size, _) = bytes.split_first_chunk::<8>().ok_or(DAMAGED)?;
        let size = i64::from_le_bytes(*size);
        if size != -1 {
            total = total.saturating_add(u64::try_from(size).map_err(short)?);
        }
        if total > MAX_BATCH {
            return Err(FlussError::Protocol(
                "a batch of the table's log is larger than 1 GiB",
            ));
        }
    }
    Ok(())
}

/// Writes `rows` as one batch of format 0. The server fills in its offset and time, which the checksum leaves out.
pub(crate) fn encode(
    rows: &RecordBatch,
    schema_id: i32,
    compression: Compression,
) -> Result<Bytes, FlussError> {
    let schema_id = i16::try_from(schema_id).map_err(|_| {
        FlussError::Unsupported("the table's schema was changed too often".to_owned())
    })?;
    let count = i32::try_from(rows.num_rows()).ok().filter(|n| *n > 0);
    let count = count.ok_or_else(|| encoding("the number of rows"))?;
    let compression = match compression {
        Compression::Nothing => None,
        Compression::Lz4 => Some(CompressionType::LZ4_FRAME),
        Compression::Zstd => Some(CompressionType::ZSTD),
    };
    let options = IpcWriteOptions::default()
        .try_with_compression(compression)
        .map_err(encoding)?;
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), &rows.schema(), options)
        .map_err(encoding)?;
    let schema = writer.get_ref().len();
    writer.write(rows).map_err(encoding)?;
    let data = writer.get_ref().get(schema..).unwrap_or_default();

    let mut body = BytesMut::with_capacity(HEADER + data.len());
    body.put_i16_le(schema_id);
    body.put_u8(1); // Only appended rows.
    body.put_i32_le(count - 1);
    body.put_i64_le(-1); // No writer id, so no sequence either.
    body.put_i32_le(-1);
    body.put_i32_le(count);
    body.put_slice(data);

    let length = HEADER - OVERHEAD - 23 + body.len();
    let mut out = BytesMut::with_capacity(OVERHEAD + length);
    out.put_i64_le(0);
    out.put_i32_le(i32::try_from(length).map_err(encoding)?);
    out.put_u8(0);
    out.put_i64_le(0);
    out.put_u32_le(crc32c(&body));
    out.put_slice(&body);
    Ok(out.freeze())
}

#[expect(clippy::needless_pass_by_value, reason = "passed to `map_err`")]
fn encoding(error: impl ToString) -> FlussError {
    FlussError::Client {
        reason: "the rows cannot be written in the format of the table's log",
        detail: error.to_string(),
    }
}
