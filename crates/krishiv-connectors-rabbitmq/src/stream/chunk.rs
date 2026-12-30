// SPDX-License-Identifier: Apache-2.0
//! Chunks: what a stream is stored and delivered in.

use std::io::Read;

use bytes::Bytes;

use crate::error::RabbitError;
use crate::input::Input;

/// The most bytes that the messages of one compressed entry may take.
const LARGEST_ENTRY: usize = 256 << 20;

const DAMAGED: RabbitError = RabbitError::Protocol("a chunk of the stream is damaged");

/// A run of messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Chunk {
    /// The offset of its first message.
    pub(crate) first: u64,
    /// The offset after its last message.
    pub(crate) next: u64,
    /// When the broker wrote it, in milliseconds since 1970.
    pub(crate) time: i64,
    /// False for a chunk in which the broker notes something for itself.
    messages: bool,
    entries: u16,
    data: Input,
}

impl Chunk {
    pub(crate) fn decode(bytes: Bytes) -> Result<Self, RabbitError> {
        let mut input = Input::new(bytes);
        // The upper half is a fixed number, the lower half the version of the format.
        if input.u8()? != 0x51 {
            return Err(RabbitError::Protocol(
                "a chunk of the stream has an unknown format",
            ));
        }
        let messages = input.u8()? == 0;
        let (entries, records, time) = (input.u16()?, input.u32()?, input.i64()?);
        let _epoch = input.u64()?;
        let (first, checksum) = (input.u64()?, input.u32()?);
        let (length, _trailer, _bloom) = (input.u32()?, input.u32()?, input.u32()?);
        let data = input.take(usize::try_from(length).map_err(|_| DAMAGED)?)?;
        let mut crc = flate2::Crc::new();
        crc.update(&data);
        if crc.sum() != checksum {
            return Err(RabbitError::Protocol("the checksum of a chunk is wrong"));
        }
        let next = first.checked_add(u64::from(records)).ok_or(DAMAGED)?;
        Ok(Self {
            first,
            next,
            time,
            messages,
            entries,
            data: Input::new(data),
        })
    }

    /// The messages from offset `from` on, each with its offset.
    pub(crate) fn messages(mut self, from: u64) -> Result<Vec<(u64, Bytes)>, RabbitError> {
        let mut messages = Vec::new();
        if !self.messages {
            return Ok(messages);
        }
        let mut offset = self.first;
        // What the compressed entries of this chunk may still take together.
        let mut room = LARGEST_ENTRY;
        for _ in 0..self.entries {
            let head = self.data.u8()?;
            if head & 0x80 == 0 {
                let [b, c, d] = self.data.array::<3>()?;
                let body = self.data.take(size(u32::from_be_bytes([head, b, c, d]))?)?;
                if offset >= from {
                    messages.push((offset, body));
                }
                offset = offset.checked_add(1).ok_or(DAMAGED)?;
                continue;
            }
            let records = self.data.u16()?;
            let (plain, packed) = (size(self.data.u32()?)?, size(self.data.u32()?)?);
            let packed = self.data.take(packed)?;
            let end = offset.checked_add(u64::from(records)).ok_or(DAMAGED)?;
            if end > from {
                if head >> 4 & 7 != 0 {
                    room = room.checked_sub(plain).ok_or(RabbitError::Protocol(
                        "the compressed entries of a chunk are too large",
                    ))?;
                }
                let mut inner = Input::new(unpack(head >> 4 & 7, packed, plain)?);
                for offset in offset..end {
                    let length = size(inner.u32()?)?;
                    let body = inner.take(length)?;
                    if offset >= from {
                        messages.push((offset, body));
                    }
                }
            }
            offset = end;
        }
        if offset == self.next {
            Ok(messages)
        } else {
            Err(DAMAGED)
        }
    }
}

fn size(length: u32) -> Result<usize, RabbitError> {
    usize::try_from(length).map_err(|_| DAMAGED)
}

/// The `plain` bytes that were packed in the way `kind`.
fn unpack(kind: u8, packed: Bytes, plain: usize) -> Result<Bytes, RabbitError> {
    let input = packed.as_ref();
    match kind {
        0 => Ok(packed),
        1 => read(flate2::read::GzDecoder::new(input), plain),
        2 => read(snap::read::FrameDecoder::new(input), plain),
        3 => read(lz4_flex::frame::FrameDecoder::new(input), plain),
        4 => read(
            zstd::stream::read::Decoder::new(input).map_err(|_| DAMAGED)?,
            plain,
        ),
        _ => Err(RabbitError::Protocol(
            "messages of the stream are compressed in an unknown way",
        )),
    }
}

fn read(unpacked: impl Read, plain: usize) -> Result<Bytes, RabbitError> {
    if plain > LARGEST_ENTRY {
        return Err(RabbitError::Protocol(
            "a compressed entry of the stream is too large",
        ));
    }
    let mut bytes = Vec::new();
    // One byte more than announced shows a wrong length without reading all of it.
    let most = u64::try_from(plain).unwrap_or(u64::MAX).saturating_add(1);
    unpacked
        .take(most)
        .read_to_end(&mut bytes)
        .map_err(|_| DAMAGED)?;
    if bytes.len() == plain {
        Ok(bytes.into())
    } else {
        Err(DAMAGED)
    }
}

#[cfg(test)]
mod tests;
