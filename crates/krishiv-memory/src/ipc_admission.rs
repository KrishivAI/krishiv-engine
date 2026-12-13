// SPDX-License-Identifier: Apache-2.0
//! Admission of Arrow IPC a client sends (Flight SQL `DoPut`, Spark Connect `LocalRelation`),
//! checked on each message's header before a decoder sees it, so that a decoded message never
//! costs much more memory than the bytes that carried it (0.3.2 security reviews, findings 1-3):
//! - a compressed record or dictionary batch is refused: arrow-ipc allocates the decompressed
//!   length a compressed buffer declares, so a few kilobytes of zstd could ask for gigabytes;
//! - a batch whose declared buffer lengths add up to more than its body is refused: buffers may
//!   overlap in the header, and arrow-ipc copies every misaligned fixed-width buffer, so a body
//!   shared by many columns could be copied once per column;
//! - the dictionaries a stream holds (one per id, replaced or extended by delta batches) are
//!   bounded by [`MAX_HELD_DICTIONARY_BYTES`] of body.
//!
//! An honest writer (arrow-rs, Arrow C++, Java) lays its buffers out disjointly in the body, so
//! only compression is refused from real clients.

use std::collections::HashMap;

use krishiv_common::error::{KrishivError, KrishivInvalidArrowData};

/// The most dictionary body bytes one stream may hold at once (the latest batch of every
/// dictionary id plus its deltas).
pub const MAX_HELD_DICTIONARY_BYTES: usize = 256 * 1024 * 1024;

/// The per-stream state of the checks: the body bytes each dictionary id holds.
#[derive(Debug, Default)]
pub struct IpcAdmission {
    dictionaries: HashMap<i64, usize>,
    held: usize,
}

impl IpcAdmission {
    /// A new stream's admission.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Checks one IPC message: `header` is its flatbuffer `Message` (Flight's
    /// `FlightData.data_header`) and `body_len` the length of the body that came with it.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_ARROW_DATA` for a header that is not a `Message`, a compressed batch, a
    /// batch whose buffers declare more bytes than its body, or a dictionary that would take the
    /// stream past [`MAX_HELD_DICTIONARY_BYTES`].
    pub fn admit(&mut self, header: &[u8], body_len: usize) -> Result<(), KrishivError> {
        let message = arrow_ipc::root_as_message(header)
            .map_err(|_| refused("the IPC message header is not valid"))?;
        match message.header_type() {
            arrow_ipc::MessageHeader::RecordBatch => {
                if let Some(batch) = message.header_as_record_batch() {
                    check_batch(batch, body_len)?;
                }
            }
            arrow_ipc::MessageHeader::DictionaryBatch => {
                if let Some(dictionary) = message.header_as_dictionary_batch() {
                    if let Some(batch) = dictionary.data() {
                        check_batch(batch, body_len)?;
                    }
                    self.hold(dictionary.id(), dictionary.isDelta(), body_len)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn hold(&mut self, id: i64, delta: bool, body_len: usize) -> Result<(), KrishivError> {
        let entry = self.dictionaries.entry(id).or_insert(0);
        let before = *entry;
        let after = if delta {
            before.saturating_add(body_len)
        } else {
            body_len
        };
        let held = self.held - before + after;
        if held > MAX_HELD_DICTIONARY_BYTES {
            return Err(refused("the stream's dictionaries are larger than 256 MiB"));
        }
        *entry = after;
        self.held = held;
        Ok(())
    }
}

/// Checks every message of the IPC stream `ipc` (the encapsulated stream format, with or
/// without the continuation marker) with one [`IpcAdmission`]. A stream cut short stops the
/// walk: the decoder refuses it.
///
/// # Errors
/// As [`IpcAdmission::admit`].
pub fn admit_ipc_stream(ipc: &[u8]) -> Result<(), KrishivError> {
    let mut admission = IpcAdmission::new();
    let mut at = 0usize;
    loop {
        let Some(mut len) = read_i32(ipc, at) else {
            return Ok(());
        };
        at += 4;
        if len == -1 {
            let Some(next) = read_i32(ipc, at) else {
                return Ok(());
            };
            len = next;
            at += 4;
        }
        let Ok(len) = usize::try_from(len) else {
            return Err(refused("an IPC message length is negative"));
        };
        if len == 0 {
            return Ok(());
        }
        let Some(header) = at.checked_add(len).and_then(|end| ipc.get(at..end)) else {
            return Ok(());
        };
        at += len;
        let message = arrow_ipc::root_as_message(header)
            .map_err(|_| refused("the IPC message header is not valid"))?;
        let Ok(body_len) = usize::try_from(message.bodyLength()) else {
            return Err(refused("an IPC body length is negative"));
        };
        if at.checked_add(body_len).is_none_or(|end| end > ipc.len()) {
            return Ok(());
        }
        admission.admit(header, body_len)?;
        at += body_len;
    }
}

fn read_i32(ipc: &[u8], at: usize) -> Option<i32> {
    let bytes = ipc.get(at..at.checked_add(4)?)?;
    Some(i32::from_le_bytes(bytes.try_into().ok()?))
}

fn check_batch(batch: arrow_ipc::RecordBatch<'_>, body_len: usize) -> Result<(), KrishivError> {
    if batch.compression().is_some() {
        return Err(refused(
            "a compressed IPC body is not accepted; send the batches uncompressed",
        ));
    }
    let mut total = 0usize;
    for buffer in batch.buffers().into_iter().flatten() {
        let (Ok(offset), Ok(length)) = (
            usize::try_from(buffer.offset()),
            usize::try_from(buffer.length()),
        ) else {
            return Err(refused("an IPC buffer has a negative offset or length"));
        };
        let fits = offset
            .checked_add(length)
            .is_some_and(|end| end <= body_len);
        total = total.saturating_add(length);
        if !fits || total > body_len {
            return Err(refused(
                "the IPC buffers declare more bytes than the message body holds",
            ));
        }
    }
    Ok(())
}

fn refused(reason: &str) -> KrishivError {
    KrishivInvalidArrowData {
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
#[path = "ipc_admission_tests.rs"]
mod tests;
