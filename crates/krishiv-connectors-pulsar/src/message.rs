// SPDX-License-Identifier: Apache-2.0
//! From the entries of a topic to its messages: batches are unpacked and chunks are put together.

use std::collections::VecDeque;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use prost::Message as _;
use tokio::time::Instant;

use crate::compression;
use crate::error::PulsarError;
use crate::frame::{self, Entry};
use crate::offset::Position;
use crate::proto::{KeyValue, MessageMetadata, SingleMessageMetadata};

/// How long a message in chunks may wait for its next chunk.
const LONGEST_WAIT: Duration = Duration::from_secs(60);
/// The bytes that all incomplete messages of one reader may hold.
const LARGEST_HELD: usize = 256 * 1024 * 1024;
/// The most messages one batch may have; a producer stays far below it.
const LARGEST_BATCH: i32 = 10_000_000;

/// One message, as it becomes a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Message {
    pub(crate) at: Position,
    /// Where a reader goes on after this message.
    pub(crate) next: Position,
    pub(crate) key: Option<Bytes>,
    pub(crate) value: Option<Bytes>,
    pub(crate) publish_ms: u64,
    pub(crate) event_ms: Option<u64>,
    pub(crate) schema_version: Option<Bytes>,
    pub(crate) headers: Vec<KeyValue>,
}

impl Message {
    /// About how much memory the message needs, never 0.
    pub(crate) fn bytes(&self) -> usize {
        let headers = self.headers.iter().map(|h| h.key.len() + h.value.len());
        let parts = [&self.key, &self.value]
            .into_iter()
            .flatten()
            .map(Bytes::len);
        1 + parts.chain(headers).sum::<usize>()
    }
}

/// The number of messages that begin in an entry.
pub(crate) fn count(metadata: &MessageMetadata) -> u32 {
    if metadata.marker_type.is_some() || metadata.chunk_id.is_some_and(|chunk| chunk > 0) {
        return 0;
    }
    metadata
        .num_messages_in_batch
        .map_or(1, |n| u32::try_from(n).unwrap_or(0))
}

/// The messages of an entry that is no chunk.
fn unpack(
    at: Position,
    metadata: &MessageMetadata,
    payload: &Bytes,
) -> Result<Vec<Message>, PulsarError> {
    if metadata.marker_type.is_some() {
        return Ok(Vec::new());
    }
    if !metadata.encryption_keys.is_empty() {
        return Err(PulsarError::Client {
            reason: "the topic has encrypted messages, which this connector cannot read",
            detail: String::new(),
        });
    }
    let codec = compression::codec(metadata.compression.unwrap_or_default())?;
    let size = metadata.uncompressed_size.unwrap_or_default();
    let mut payload = compression::decompress(codec, payload.clone(), size)?;
    let after = at.after_entry();
    let event = |ms: Option<u64>| ms.filter(|ms| *ms > 0);
    let Some(messages) = metadata.num_messages_in_batch else {
        return Ok(vec![Message {
            at,
            next: after,
            key: key(
                metadata.partition_key.as_deref(),
                metadata.partition_key_b64_encoded(),
                metadata.null_partition_key(),
            )?,
            value: (!metadata.null_value()).then_some(payload),
            publish_ms: metadata.publish_time,
            event_ms: event(metadata.event_time),
            schema_version: metadata.schema_version.clone(),
            headers: metadata.properties.clone(),
        }]);
    };
    if !(0..=LARGEST_BATCH).contains(&messages) {
        return Err(PulsarError::Protocol(
            "a batch has an impossible number of messages",
        ));
    }
    let messages = messages.unsigned_abs();
    let mut found = Vec::new();
    for batch in 0..messages {
        let head = frame::sized(&mut payload, "a batch is shorter than its messages")?;
        let single = SingleMessageMetadata::decode(head)
            .map_err(|_| PulsarError::Protocol("a message of a batch has unreadable metadata"))?;
        let size = usize::try_from(single.payload_size)
            .ok()
            .filter(|size| *size <= payload.len())
            .ok_or(PulsarError::Protocol(
                "a batch is shorter than its messages",
            ))?;
        let value = payload.split_to(size);
        let compacted =
            i32::try_from(batch).is_ok_and(|b| metadata.compacted_batch_indexes.contains(&b));
        if single.compacted_out() || compacted {
            continue;
        }
        found.push(Message {
            at: Position { batch, ..at },
            next: if batch + 1 == messages {
                after
            } else {
                Position {
                    batch: batch + 1,
                    ..at
                }
            },
            key: key(
                single.partition_key.as_deref(),
                single.partition_key_b64_encoded(),
                single.null_partition_key(),
            )?,
            value: (!single.null_value()).then_some(value),
            publish_ms: metadata.publish_time,
            event_ms: event(single.event_time),
            schema_version: metadata.schema_version.clone(),
            headers: single.properties,
        });
    }
    Ok(found)
}

fn key(text: Option<&str>, base64: bool, null: bool) -> Result<Option<Bytes>, PulsarError> {
    match text {
        Some(text) if base64 && !null => decode_base64(text)
            .map(|key| Some(key.into()))
            .ok_or(PulsarError::Protocol("a key is not Base64")),
        Some(text) if !null => Ok(Some(Bytes::copy_from_slice(text.as_bytes()))),
        _ => Ok(None),
    }
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Base64 with padding, as Java's encoder writes it.
pub(crate) fn encode_base64(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for group in bytes.chunks(3) {
        let word = group
            .iter()
            .fold(0_u32, |word, b| word << 8 | u32::from(*b))
            << (8 * (3 - group.len()));
        for digit in 0..4 {
            let index = (word >> (18 - 6 * digit)) & 63;
            let letter = ALPHABET.get(index as usize).copied().unwrap_or(b'=');
            text.push(char::from(if digit > group.len() { b'=' } else { letter }));
        }
    }
    text
}

fn decode_base64(text: &str) -> Option<Vec<u8>> {
    let digits = text.trim_end_matches('=');
    let mut bytes = Vec::with_capacity(digits.len() * 3 / 4);
    for group in digits.as_bytes().chunks(4) {
        let mut word = 0_u32;
        for letter in group {
            word = word << 6 | u32::try_from(ALPHABET.iter().position(|a| a == letter)?).ok()?;
        }
        word <<= 6 * (4 - group.len());
        let whole = group.len().checked_sub(1).filter(|n| *n > 0)?;
        bytes.extend(word.to_be_bytes().iter().skip(1).take(whole));
    }
    Some(bytes)
}

/// The chunks of one message that came so far.
#[derive(Debug)]
struct Chunks {
    uuid: String,
    at: Position,
    metadata: MessageMetadata,
    next: i32,
    total: i32,
    bytes: BytesMut,
    since: Instant,
}

#[derive(Debug)]
enum Slot {
    Ready(VecDeque<Message>),
    Waiting(Box<Chunks>),
}

/// Puts entries together to messages. A message in chunks stands where its first chunk stands, so what follows it
/// waits until it is complete, and the positions of the messages only grow.
#[derive(Debug, Default)]
pub(crate) struct Assembler {
    slots: VecDeque<Slot>,
    held: usize,
    /// The bytes of the messages before the first incomplete one.
    ready: usize,
    /// The bytes of all messages that are complete, also of those that an incomplete one holds back.
    complete: usize,
    /// The first incomplete message that was dropped to stay within `LARGEST_HELD`, until it is taken.
    overflowed: Option<Position>,
}

impl Assembler {
    /// The place of a message dropped because too many bytes waited. Its chunks may all be on the topic, so the
    /// reader treats it as lost data, unlike a message whose producer did not send every chunk.
    pub(crate) fn take_overflowed(&mut self) -> Option<Position> {
        self.overflowed.take()
    }

    /// Takes the entry at `at`. With `begin` false only chunks of messages that began before count.
    pub(crate) fn add(
        &mut self,
        at: Position,
        entry: Entry,
        begin: bool,
    ) -> Result<(), PulsarError> {
        let Entry { metadata, payload } = entry;
        let total = metadata.num_chunks_from_msg.unwrap_or(1);
        let (Some(uuid), Some(chunk), true) = (metadata.uuid.clone(), metadata.chunk_id, total > 1)
        else {
            if begin {
                let messages = unpack(at, &metadata, &payload)?;
                if !messages.is_empty() {
                    let bytes = messages.iter().map(Message::bytes).sum::<usize>();
                    self.complete += bytes;
                    if !self.waits() {
                        self.ready += bytes;
                    }
                    self.slots.push_back(Slot::Ready(messages.into()));
                    self.shrink();
                }
            }
            return Ok(());
        };
        let known = self
            .slots
            .iter()
            .position(|slot| matches!(slot, Slot::Waiting(chunks) if chunks.uuid == uuid));
        if chunk == 0 {
            if let Some(known) = known {
                self.forget(known, "its producer began it again");
            }
            if begin {
                self.held += payload.len();
                self.slots.push_back(Slot::Waiting(Box::new(Chunks {
                    uuid,
                    at,
                    metadata,
                    next: 1,
                    total,
                    bytes: BytesMut::from(&payload[..]),
                    since: Instant::now(),
                })));
            }
            self.shrink();
            return Ok(());
        }
        // A chunk whose message began before the start of this read belongs to an earlier read.
        let Some(known) = known else { return Ok(()) };
        let Some(Slot::Waiting(chunks)) = self.slots.get_mut(known) else {
            return Ok(());
        };
        // A producer that did not get a receipt sends a chunk again.
        if chunk < chunks.next {
            return Ok(());
        }
        if chunk > chunks.next || total != chunks.total {
            self.forget(known, "a chunk is missing");
            return Ok(());
        }
        chunks.bytes.extend_from_slice(&payload);
        chunks.next += 1;
        chunks.since = Instant::now();
        self.held += payload.len();
        if chunks.next == chunks.total {
            let bytes = std::mem::take(&mut chunks.bytes).freeze();
            let messages = unpack(chunks.at, &chunks.metadata, &bytes)?;
            self.held = self.held.saturating_sub(bytes.len());
            self.complete += messages.iter().map(Message::bytes).sum::<usize>();
            if let Some(slot) = self.slots.get_mut(known) {
                *slot = Slot::Ready(messages.into());
            }
            self.count_ready();
        }
        self.shrink();
        Ok(())
    }

    /// The next message, unless an incomplete one stands before it.
    pub(crate) fn pop(&mut self) -> Option<Message> {
        while let Some(Slot::Ready(messages)) = self.slots.front_mut() {
            if let Some(message) = messages.pop_front() {
                self.ready = self.ready.saturating_sub(message.bytes());
                self.complete = self.complete.saturating_sub(message.bytes());
                return Some(message);
            }
            self.slots.pop_front();
        }
        None
    }

    /// The bytes of the messages that [`Self::pop`] can give now; 0 when there is none.
    pub(crate) fn ready_bytes(&self) -> usize {
        self.ready
    }

    fn count_ready(&mut self) {
        let ready = self.slots.iter().map_while(|slot| match slot {
            Slot::Ready(messages) => Some(messages.iter().map(Message::bytes).sum::<usize>()),
            Slot::Waiting(_) => None,
        });
        self.ready = ready.sum();
    }

    /// Whether a message is incomplete.
    pub(crate) fn waits(&self) -> bool {
        self.slots
            .iter()
            .any(|slot| matches!(slot, Slot::Waiting(_)))
    }

    /// When the first of the incomplete messages is given up.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        let since = self.slots.iter().filter_map(|slot| match slot {
            Slot::Waiting(chunks) => Some(chunks.since),
            Slot::Ready(_) => None,
        });
        since.min().map(|since| since + LONGEST_WAIT)
    }

    /// Gives up the incomplete messages that waited too long, or all of them.
    pub(crate) fn expire(&mut self, all: bool) {
        let now = Instant::now();
        while let Some(old) = self.slots.iter().position(
            |slot| matches!(slot, Slot::Waiting(chunks) if all || chunks.since + LONGEST_WAIT <= now),
        ) {
            self.forget(old, "its other chunks did not come");
        }
    }

    fn shrink(&mut self) {
        // What an incomplete message holds back takes memory as its chunks do.
        while self.held + (self.complete - self.ready) > LARGEST_HELD {
            let first = self
                .slots
                .iter()
                .position(|slot| matches!(slot, Slot::Waiting(_)));
            let Some(first) = first else { return };
            if let Some(Slot::Waiting(chunks)) = self.slots.get(first) {
                self.overflowed.get_or_insert(chunks.at);
            }
            self.forget(first, "too many bytes wait for their other chunks");
        }
    }

    fn forget(&mut self, slot: usize, why: &'static str) {
        if let Some(Slot::Waiting(chunks)) = self.slots.remove(slot) {
            self.held = self.held.saturating_sub(chunks.bytes.len());
            tracing::warn!(position = %chunks.at, why, "an incomplete Pulsar message is skipped");
            self.count_ready();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::CompressionType;

    fn at(entry: u64) -> Position {
        Position {
            ledger: 1,
            entry,
            batch: 0,
        }
    }

    fn chunk(uuid: &str, id: i32, total: i32, text: &str) -> Entry {
        Entry {
            metadata: MessageMetadata {
                uuid: Some(uuid.to_owned()),
                chunk_id: Some(id),
                num_chunks_from_msg: Some(total),
                uncompressed_size: Some(4),
                ..MessageMetadata::default()
            },
            payload: Bytes::copy_from_slice(text.as_bytes()),
        }
    }

    fn plain(text: &str) -> Entry {
        Entry {
            metadata: MessageMetadata {
                uncompressed_size: Some(u32::try_from(text.len()).unwrap()),
                ..MessageMetadata::default()
            },
            payload: Bytes::copy_from_slice(text.as_bytes()),
        }
    }

    #[test]
    fn what_an_incomplete_message_holds_back_is_bounded() {
        let large = plain(&"x".repeat(1 << 20));
        let mut assembler = Assembler::default();
        assembler.add(at(0), chunk("a", 0, 2, "ab"), true).unwrap();
        for entry in 1..=u64::try_from(LARGEST_HELD >> 20).unwrap() {
            let copy = Entry {
                metadata: large.metadata.clone(),
                payload: large.payload.clone(),
            };
            assembler.add(at(entry), copy, true).unwrap();
        }
        assert!(!assembler.waits());
        assert!(assembler.ready_bytes() > 0);
        assert_eq!(assembler.take_overflowed(), Some(at(0)));
        assert_eq!(assembler.take_overflowed(), None);
    }

    fn texts(assembler: &mut Assembler) -> Vec<(u64, String)> {
        std::iter::from_fn(|| assembler.pop())
            .map(|m| {
                (
                    m.at.entry,
                    String::from_utf8(m.value.unwrap().to_vec()).unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn chunks_keep_the_place_of_the_first_one() {
        let mut a = Assembler::default();
        a.add(at(0), chunk("x", 1, 2, "??"), true).unwrap();
        a.add(at(1), chunk("a", 0, 2, "ab"), true).unwrap();
        a.add(at(2), plain("p"), true).unwrap();
        a.add(at(3), chunk("b", 0, 2, "12"), true).unwrap();
        a.add(at(4), chunk("b", 1, 2, "34"), true).unwrap();
        assert_eq!(texts(&mut a), []);
        // The read's end: entries that begin after it do not count, a last chunk does.
        a.add(at(5), plain("later"), false).unwrap();
        a.add(at(6), chunk("a", 0, 2, "ab"), false).unwrap();
        assert!(!a.waits(), "the producer began again after the end");
        assert_eq!(texts(&mut a), [(2, "p".to_owned()), (3, "1234".to_owned())]);

        a.add(at(7), chunk("a", 0, 2, "ab"), true).unwrap();
        a.add(at(8), chunk("a", 0, 2, "ab"), true).unwrap();
        a.add(at(9), chunk("a", 1, 2, "cd"), false).unwrap();
        assert_eq!(texts(&mut a), [(8, "abcd".to_owned())]);
        assert_eq!(a.held, 0);
    }

    #[test]
    fn a_message_without_all_its_chunks_is_given_up() {
        let mut a = Assembler::default();
        a.add(at(1), chunk("a", 0, 3, "ab"), true).unwrap();
        a.add(at(2), plain("p"), true).unwrap();
        a.add(at(3), chunk("a", 2, 3, "ab"), true).unwrap();
        assert_eq!(texts(&mut a), [(2, "p".to_owned())]);
        a.add(at(4), chunk("a", 0, 3, "ab"), true).unwrap();
        a.expire(false);
        assert!(a.waits());
        a.expire(true);
        assert!(!a.waits());
        assert_eq!(a.held, 0);
        assert_eq!(a.take_overflowed(), None, "the producer's gap is not ours");
    }

    #[test]
    fn a_batch_has_a_position_for_each_message() {
        let mut body = BytesMut::new();
        for (value, out) in [("a", false), ("b", true), ("", false)] {
            let single = SingleMessageMetadata {
                payload_size: i32::try_from(value.len()).unwrap(),
                compacted_out: Some(out),
                null_value: Some(value.is_empty()),
                partition_key: Some("aw==".to_owned()),
                partition_key_b64_encoded: Some(true),
                ..SingleMessageMetadata::default()
            };
            frame::put_length(&mut body, single.encoded_len());
            single.encode(&mut body).unwrap();
            body.extend_from_slice(value.as_bytes());
        }
        let body = body.freeze();
        let metadata = MessageMetadata {
            num_messages_in_batch: Some(3),
            uncompressed_size: Some(u32::try_from(body.len()).unwrap()),
            compression: Some(CompressionType::Zstd as i32),
            ..MessageMetadata::default()
        };
        let packed = compression::compress(CompressionType::Zstd, body).unwrap();
        let found = unpack(at(4), &metadata, &packed).unwrap();
        let found: Vec<_> = found
            .iter()
            .map(|m| {
                (
                    m.at.batch,
                    m.next.to_string(),
                    m.key.as_deref(),
                    m.value.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            found,
            [
                (0, "1:4:1".to_owned(), Some(&b"k"[..]), Some(&b"a"[..])),
                (2, "1:5:0".to_owned(), Some(&b"k"[..]), None),
            ]
        );
        let short = MessageMetadata {
            num_messages_in_batch: Some(4),
            ..metadata.clone()
        };
        assert!(unpack(at(4), &short, &packed).is_err());
        let negative = MessageMetadata {
            num_messages_in_batch: Some(-1),
            ..metadata
        };
        assert!(unpack(at(4), &negative, &packed).is_err());
    }

    #[test]
    fn base64_is_that_of_java() {
        for (bytes, text) in [
            ("", ""),
            ("f", "Zg=="),
            ("hi", "aGk="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
        ] {
            assert_eq!(encode_base64(bytes.as_bytes()), text);
            assert_eq!(decode_base64(text).as_deref(), Some(bytes.as_bytes()));
        }
        assert_eq!(encode_base64(&[0xfb, 0xff]), "+/8=");
        assert_eq!(decode_base64("a"), None);
        assert_eq!(decode_base64("a*b="), None);
    }
}
