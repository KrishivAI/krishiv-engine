// SPDX-License-Identifier: Apache-2.0
//! Reading an Arrow IPC stream that untrusted code wrote: a Python worker's
//! or a WebAssembly module's result. The framing is checked before arrow-ipc
//! allocates from it, then arrow-ipc's validating decoder runs, then the
//! columns' types are compared with the declared ones.
//!
//! Failures are plain text: each caller names its own sender and error class.

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_schema::{DataType, Schema};
use std::sync::Arc;

/// The one column of type `return_type` and `rows` rows that the stream in
/// `bytes` holds.
///
/// # Errors
/// Anything but a well-formed, uncompressed stream of that shape.
pub fn decode_column(
    bytes: Buffer,
    return_type: &DataType,
    rows: usize,
) -> Result<ArrayRef, String> {
    let batch = decode_stream(bytes, std::slice::from_ref(return_type))?;
    if batch.num_rows() != rows {
        return Err(format!("{} rows, expected {rows}", batch.num_rows()));
    }
    Ok(Arc::clone(batch.column(0)))
}

/// The schema the stream in `bytes` starts with (its framing checked first); `None` for an empty stream.
///
/// # Errors
/// What is wrong with the framing or the schema.
pub fn stream_schema(bytes: &[u8]) -> Result<Option<Schema>, String> {
    let first = check_frames(bytes)?;
    let Some(header) = bytes.get(8..first) else {
        return Ok(None);
    };
    let message = arrow_ipc::root_as_message(header)
        .map_err(|e| format!("an invalid message header: {e}"))?;
    let Some(schema) = message.header_as_schema() else {
        return Err("the stream does not start with a schema".to_owned());
    };
    arrow_ipc::convert::try_fb_to_schema(schema)
        .map(Some)
        .map_err(|e| format!("an unreadable schema: {e}"))
}

/// The one batch of the stream in `bytes`, whose columns have `types`: the schema checked from the first
/// message's header before any batch is decoded (review 2026-11-14 m5).
///
/// # Errors
/// Anything but a well-formed, uncompressed stream of one such batch.
pub fn decode_stream(bytes: Buffer, types: &[DataType]) -> Result<RecordBatch, String> {
    let mut one = None;
    decode_each(bytes, types, |batch| match one.replace(batch) {
        None => Ok(()),
        Some(_) => Err("more than one batch".to_owned()),
    })?;
    one.ok_or_else(|| "no batch".to_owned())
}

/// Gives `each` every batch of the stream in `bytes`, whose columns have `types`.
///
/// # Errors
/// What is wrong with the stream, or the first error of `each`.
pub fn decode_each(
    mut bytes: Buffer,
    types: &[DataType],
    mut each: impl FnMut(RecordBatch) -> Result<(), String>,
) -> Result<(), String> {
    if let Some(schema) = stream_schema(bytes.as_slice())? {
        if schema.fields().len() != types.len() {
            return Err(format!(
                "{} columns, expected {}",
                schema.fields().len(),
                if types.len() == 1 {
                    "one".to_owned()
                } else {
                    types.len().to_string()
                }
            ));
        }
        for (field, expected) in schema.fields().iter().zip(types) {
            if field.data_type() != expected {
                return Err(format!(
                    "a column of type {}, expected {expected}",
                    field.data_type()
                ));
            }
        }
    }
    let mut decoder = StreamDecoder::new();
    // `check_frames` saw a whole stream, so the decoder sees every message whole and keeps body slices.
    while !bytes.is_empty() {
        let decoded = decoder
            .decode(&mut bytes)
            .map_err(|e| format!("unreadable Arrow stream: {e}"))?;
        if let Some(decoded) = decoded {
            each(decoded)?;
        }
    }
    decoder
        .finish()
        .map_err(|e| format!("unreadable Arrow stream: {e}"))
}

/// Walks the stream's messages before arrow-ipc decodes them: each has the continuation marker and a
/// verified flatbuffer header (`root_as_message`), is a schema, record batch or dictionary batch, has a body
/// inside the stream, and, for a batch, no compression and buffers inside its body.
///
/// Compression is refused because arrow-ipc 60 allocates a compressed buffer's declared uncompressed length
/// before reading it: a sender could declare 2^45 bytes in a 16 KiB stream and abort the server (review
/// 2026-11-13 M1). The server never asks for a compressed result.
///
/// Returns where the first message's header ends (it starts at byte 8), so the schema can be checked before
/// any batch is decoded; 0 for an empty stream.
///
/// # Errors
/// What is wrong with the framing.
pub fn check_frames(bytes: &[u8]) -> Result<usize, String> {
    const CONTINUATION: u32 = 0xFFFF_FFFF;
    let word = |at: usize| -> Option<u32> {
        Some(u32::from_le_bytes(
            bytes.get(at..at.checked_add(4)?)?.try_into().ok()?,
        ))
    };
    let mut at = 0_usize;
    let mut first = None;
    while at < bytes.len() {
        if word(at) != Some(CONTINUATION) {
            return Err(format!("no continuation marker at byte {at}"));
        }
        let len = word(at + 4).ok_or_else(|| format!("a truncated message at byte {at}"))?;
        at += 8;
        if len == 0 {
            // End of stream: nothing may follow.
            return if at == bytes.len() {
                Ok(first.unwrap_or(0))
            } else {
                Err(format!(
                    "{} bytes after the end of the stream",
                    bytes.len() - at
                ))
            };
        }
        let len = usize::try_from(len).map_err(|e| e.to_string())?;
        let meta_end = at
            .checked_add(len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| format!("a message header past the end at byte {at}"))?;
        let meta = bytes.get(at..meta_end).unwrap_or_default();
        let message = arrow_ipc::root_as_message(meta)
            .map_err(|e| format!("an invalid message header at byte {at}: {e}"))?;
        let body_len = usize::try_from(message.bodyLength())
            .map_err(|_| format!("a negative body length at byte {at}"))?;
        let body_end = meta_end
            .checked_add(body_len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| format!("a message body past the end at byte {at}"))?;
        let batch = match message.header_type() {
            arrow_ipc::MessageHeader::Schema => None,
            arrow_ipc::MessageHeader::RecordBatch => message.header_as_record_batch(),
            arrow_ipc::MessageHeader::DictionaryBatch => {
                message.header_as_dictionary_batch().and_then(|d| d.data())
            }
            other => return Err(format!("an unexpected {other:?} message at byte {at}")),
        };
        if let Some(batch) = batch {
            if batch.length() < 0 {
                return Err(format!("a negative row count at byte {at}"));
            }
            if batch.compression().is_some() {
                return Err("a compressed batch (results must be uncompressed)".to_owned());
            }
            for buffer in batch.buffers().into_iter().flatten() {
                let end = u64::try_from(buffer.offset())
                    .ok()
                    .zip(u64::try_from(buffer.length()).ok())
                    .and_then(|(o, l)| o.checked_add(l));
                if end.is_none_or(|end| end > body_len as u64) {
                    return Err(format!("a buffer outside its message body at byte {at}"));
                }
            }
        }
        first.get_or_insert(meta_end);
        at = body_end;
    }
    Ok(first.unwrap_or(0))
}
