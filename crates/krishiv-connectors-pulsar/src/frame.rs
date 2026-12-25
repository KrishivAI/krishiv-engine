// SPDX-License-Identifier: Apache-2.0
//! The frames of Pulsar's binary protocol.
//!
//! A frame is `[size u32][command size u32][command]`, and for a message `[0x0e01][crc32c u32][metadata size u32]
//! [metadata][payload]` after it, where the checksum covers what follows it. A broker can put its own metadata,
//! `[0x0e02][size u32][metadata]`, in front of that. Integers are big-endian.

use bytes::{Buf as _, BufMut as _, Bytes, BytesMut};
use krishiv_common::checksum::crc32c;
use prost::Message as _;

use crate::error::PulsarError;
use crate::proto::{BaseCommand, BrokerEntryMetadata, MessageMetadata};

const CHECKSUM: u16 = 0x0e01;
const BROKER_METADATA: u16 = 0x0e02;
/// What a frame may have in addition to the largest message, as the brokers count it.
const FRAME_ROOM: usize = 10 * 1024;

/// One frame as it arrived.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Frame {
    pub(crate) command: BaseCommand,
    /// What stands after the command: empty, or a message for [`Entry::decode`].
    pub(crate) rest: Bytes,
}

/// One entry of a topic's log: a message, a batch of them or a chunk of one.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Entry {
    pub(crate) metadata: MessageMetadata,
    pub(crate) payload: Bytes,
}

/// Takes the first whole frame out of `buffer`; none when more bytes are needed.
pub(crate) fn take(
    buffer: &mut BytesMut,
    max_message: usize,
) -> Result<Option<Frame>, PulsarError> {
    let Some(size) = buffer.first_chunk::<4>() else {
        return Ok(None);
    };
    let size = length(u32::from_be_bytes(*size))?;
    if size > max_message.saturating_add(FRAME_ROOM) {
        return Err(PulsarError::Protocol("a frame is larger than the limit"));
    }
    if buffer.len() < 4 + size {
        buffer.reserve(4 + size - buffer.len());
        return Ok(None);
    }
    buffer.advance(4);
    let mut frame = buffer.split_to(size).freeze();
    let command = sized(&mut frame, "a command is cut off")?;
    let command =
        BaseCommand::decode(command).map_err(|_| PulsarError::Protocol("a command is damaged"))?;
    Ok(Some(Frame {
        command,
        rest: frame,
    }))
}

/// The bytes of a frame that has only a command.
pub(crate) fn command(command: &BaseCommand) -> Bytes {
    let length = command.encoded_len();
    let mut out = BytesMut::with_capacity(8 + length);
    put_length(&mut out, length + 4);
    put_length(&mut out, length);
    // A `BytesMut` grows, so there is always room.
    let _ = command.encode(&mut out);
    out.freeze()
}

/// The bytes of a frame with a message, up to its payload. The payload follows on the wire.
pub(crate) fn message_head(command: &BaseCommand, entry: &Entry) -> Bytes {
    let (command_length, metadata_length) = (command.encoded_len(), entry.metadata.encoded_len());
    let mut checked = BytesMut::with_capacity(4 + metadata_length + entry.payload.len());
    put_length(&mut checked, metadata_length);
    let _ = entry.metadata.encode(&mut checked);
    let head = checked.len();
    checked.extend_from_slice(&entry.payload);
    let sum = crc32c(&checked);
    checked.truncate(head);
    let mut out = BytesMut::with_capacity(14 + command_length + head);
    put_length(
        &mut out,
        4 + command_length + 6 + head + entry.payload.len(),
    );
    put_length(&mut out, command_length);
    let _ = command.encode(&mut out);
    out.put_u16(CHECKSUM);
    out.put_u32(sum);
    out.extend_from_slice(&checked);
    out.freeze()
}

impl Entry {
    /// Reads what stands after a message's command.
    pub(crate) fn decode(mut rest: Bytes) -> Result<Self, PulsarError> {
        const DAMAGED: PulsarError = PulsarError::Protocol("a message's metadata is damaged");
        if magic(&rest) == Some(BROKER_METADATA) {
            rest.advance(2);
            let broker = sized(&mut rest, "a broker's metadata is cut off")?;
            BrokerEntryMetadata::decode(broker).map_err(|_| DAMAGED)?;
        }
        if magic(&rest) == Some(CHECKSUM) {
            rest.advance(2);
            let sum = rest
                .try_get_u32()
                .map_err(|_| PulsarError::Protocol("a message is cut off"))?;
            if crc32c(&rest) != sum {
                return Err(PulsarError::Protocol("a message's checksum is wrong"));
            }
        }
        let metadata = sized(&mut rest, "a message's metadata is cut off")?;
        Ok(Self {
            metadata: MessageMetadata::decode(metadata).map_err(|_| DAMAGED)?,
            payload: rest,
        })
    }
}

/// A `u32` length and that many bytes from the front of `bytes`.
pub(crate) fn sized(bytes: &mut Bytes, cut_off: &'static str) -> Result<Bytes, PulsarError> {
    let size = bytes
        .try_get_u32()
        .map_err(|_| PulsarError::Protocol(cut_off))?;
    let size = length(size)?;
    if bytes.len() < size {
        return Err(PulsarError::Protocol(cut_off));
    }
    Ok(bytes.split_to(size))
}

/// Puts a length. Every length written is far below 4 GiB: the sink bounds messages, and commands are small.
pub(crate) fn put_length(out: &mut BytesMut, length: usize) {
    out.put_u32(u32::try_from(length).unwrap_or(u32::MAX));
}

fn length(value: u32) -> Result<usize, PulsarError> {
    usize::try_from(value).map_err(|_| PulsarError::Protocol("a length is too large"))
}

fn magic(bytes: &Bytes) -> Option<u16> {
    bytes.first_chunk::<2>().map(|b| u16::from_be_bytes(*b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{CommandPing, CommandSend, base_command};

    fn ping() -> BaseCommand {
        BaseCommand {
            r#type: base_command::Type::Ping as i32,
            ping: Some(CommandPing {}),
            ..BaseCommand::default()
        }
    }

    fn entry() -> Entry {
        Entry {
            metadata: MessageMetadata {
                producer_name: "p".to_owned(),
                sequence_id: 7,
                publish_time: 1_700_000_000_000,
                ..MessageMetadata::default()
            },
            payload: Bytes::from_static(b"payload"),
        }
    }

    fn sent(entry: &Entry) -> BytesMut {
        let send = BaseCommand {
            r#type: base_command::Type::Send as i32,
            send: Some(CommandSend::default()),
            ..BaseCommand::default()
        };
        let mut wire = BytesMut::from(&message_head(&send, entry)[..]);
        wire.extend_from_slice(&entry.payload);
        wire
    }

    #[test]
    fn a_frame_is_taken_only_when_it_is_whole() {
        let bytes = command(&ping());
        let mut buffer = BytesMut::new();
        for byte in &bytes[..bytes.len() - 1] {
            buffer.put_u8(*byte);
            assert_eq!(take(&mut buffer, 100).unwrap(), None);
        }
        buffer.put_u8(bytes[bytes.len() - 1]);
        buffer.put_u8(9);
        assert_eq!(take(&mut buffer, 100).unwrap().unwrap().command, ping());
        assert_eq!(&buffer[..], [9]);
    }

    #[test]
    fn a_message_goes_there_and_back() {
        let mut wire = sent(&entry());
        let frame = take(&mut wire, 100).unwrap().unwrap();
        assert!(wire.is_empty());
        assert_eq!(Entry::decode(frame.rest).unwrap(), entry());
    }

    #[test]
    fn a_brokers_metadata_in_front_is_passed_over() {
        let frame = take(&mut sent(&entry()), 100).unwrap().unwrap();
        let broker = BrokerEntryMetadata {
            broker_timestamp: Some(5),
            index: Some(9),
        };
        let mut rest = BytesMut::new();
        rest.put_u16(BROKER_METADATA);
        put_length(&mut rest, broker.encoded_len());
        broker.encode(&mut rest).unwrap();
        rest.extend_from_slice(&frame.rest);
        assert_eq!(Entry::decode(rest.freeze()).unwrap(), entry());
    }

    #[test]
    fn a_message_without_a_checksum_is_read_and_a_wrong_checksum_is_an_error() {
        let rest = take(&mut sent(&entry()), 100).unwrap().unwrap().rest;
        assert_eq!(Entry::decode(rest.slice(6..)).unwrap(), entry());
        let mut damaged = BytesMut::from(&rest[..]);
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        assert_eq!(
            Entry::decode(damaged.freeze()),
            Err(PulsarError::Protocol("a message's checksum is wrong"))
        );
    }

    #[test]
    fn damaged_bytes_are_errors() {
        let whole = take(&mut sent(&entry()), 100).unwrap().unwrap().rest;
        for end in 0..whole.len() - entry().payload.len() {
            assert!(Entry::decode(whole.slice(..end)).is_err(), "{end}");
        }
        let mut large = BytesMut::from(&[0xff, 0, 0, 0, 1][..]);
        assert!(take(&mut large, 100).is_err());
        let mut inner = BytesMut::from(&[0, 0, 0, 4, 0, 0, 0, 9][..]);
        assert!(take(&mut inner, 100).is_err());
    }
}
