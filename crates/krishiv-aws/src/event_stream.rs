// SPDX-License-Identifier: Apache-2.0
//! The `application/vnd.amazon.eventstream` framing, which Kinesis uses for enhanced fan-out.
//!
//! One frame is `total length (u32) | headers length (u32) | CRC32 of those 8 bytes | headers | payload | CRC32 of
//! everything before it`, all big-endian. The bytes come from the network: every length is checked before it is used.

use std::sync::OnceLock;

use bytes::{Buf, Bytes, BytesMut};

/// The prelude: two lengths and their checksum.
const PRELUDE: usize = 12;
/// The checksum at the end of a frame.
const TRAILER: usize = 4;
/// The limits botocore applies.
const MAX_HEADERS: usize = 128 * 1024;
/// The most headers of one frame; AWS sends a handful.
const MAX_HEADER_COUNT: usize = 64;
const MAX_PAYLOAD: usize = 24 * 1024 * 1024;

/// Why a stream could not be decoded. The stream cannot be read further after any of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EventStreamError {
    /// The checksum of the prelude or of the frame does not match.
    #[error("event stream checksum mismatch")]
    Checksum,
    /// A length is impossible or above the protocol's limit.
    #[error("event stream frame has an invalid length")]
    Length,
    /// The headers are cut short, repeated, too many, of an unknown type or not UTF-8.
    #[error("event stream frame has invalid headers")]
    Header,
}

/// The value of one header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderValue {
    /// Types 0 and 1.
    Bool(bool),
    /// Type 2.
    Byte(i8),
    /// Type 3.
    Short(i16),
    /// Type 4.
    Int(i32),
    /// Type 5.
    Long(i64),
    /// Type 6.
    Bytes(Bytes),
    /// Type 7.
    String(String),
    /// Type 8: milliseconds since the Unix epoch.
    Timestamp(i64),
    /// Type 9.
    Uuid([u8; 16]),
}

/// One decoded frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// The headers, in the order they were sent.
    pub headers: Vec<(String, HeaderValue)>,
    /// The payload.
    pub payload: Bytes,
}

impl Message {
    /// The string value of the header `name`, for example `:event-type`.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find_map(|(k, v)| match v {
            HeaderValue::String(s) if k == name => Some(s.as_str()),
            _ => None,
        })
    }
}

/// Turns the chunks of a response body into frames, however the network cut them.
#[derive(Debug, Default)]
pub struct Decoder {
    buffer: BytesMut,
}

impl Decoder {
    /// Adds the next chunk of the body.
    pub fn push(&mut self, chunk: &[u8]) {
        self.buffer.extend_from_slice(chunk);
    }

    /// Whether the body may end here: no part of a frame is waiting.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// The next complete frame, or `None` when more bytes are needed.
    ///
    /// # Errors
    /// When the bytes are not a valid frame. Every later call then fails the same way.
    pub fn next_message(&mut self) -> Result<Option<Message>, EventStreamError> {
        let Some(mut prelude) = self.buffer.get(..PRELUDE) else {
            return Ok(None);
        };
        let expected = crc32(&prelude[..8]);
        let total = prelude.get_u32() as usize;
        let headers = prelude.get_u32() as usize;
        if prelude.get_u32() != expected {
            return Err(EventStreamError::Checksum);
        }
        let payload = total
            .checked_sub(PRELUDE + TRAILER)
            .and_then(|n| n.checked_sub(headers))
            .ok_or(EventStreamError::Length)?;
        if headers > MAX_HEADERS || payload > MAX_PAYLOAD {
            return Err(EventStreamError::Length);
        }
        let Some(frame) = self.buffer.get(..total) else {
            return Ok(None);
        };
        let (covered, mut trailer) = frame.split_at(total - TRAILER);
        if trailer.get_u32() != crc32(covered) {
            return Err(EventStreamError::Checksum);
        }
        let parsed = parse_headers(&covered[PRELUDE..PRELUDE + headers])?;
        let mut frame = self.buffer.split_to(total).freeze();
        frame.advance(PRELUDE + headers);
        frame.truncate(payload);
        Ok(Some(Message {
            headers: parsed,
            payload: frame,
        }))
    }
}

fn parse_headers(mut raw: &[u8]) -> Result<Vec<(String, HeaderValue)>, EventStreamError> {
    let mut out: Vec<(String, HeaderValue)> = Vec::new();
    let raw = &mut raw;
    while !raw.is_empty() {
        let len = usize::from(array::<1>(raw)?[0]);
        let name = text(take(raw, len)?)?;
        let value = match array::<1>(raw)?[0] {
            0 => HeaderValue::Bool(true),
            1 => HeaderValue::Bool(false),
            2 => HeaderValue::Byte(i8::from_be_bytes(array(raw)?)),
            3 => HeaderValue::Short(i16::from_be_bytes(array(raw)?)),
            4 => HeaderValue::Int(i32::from_be_bytes(array(raw)?)),
            5 => HeaderValue::Long(i64::from_be_bytes(array(raw)?)),
            6 => HeaderValue::Bytes(Bytes::copy_from_slice(sized(raw)?)),
            7 => HeaderValue::String(text(sized(raw)?)?),
            8 => HeaderValue::Timestamp(i64::from_be_bytes(array(raw)?)),
            9 => HeaderValue::Uuid(array(raw)?),
            _ => return Err(EventStreamError::Header),
        };
        if out.len() == MAX_HEADER_COUNT || out.iter().any(|(k, _)| *k == name) {
            return Err(EventStreamError::Header);
        }
        out.push((name, value));
    }
    Ok(out)
}

fn take<'a>(raw: &mut &'a [u8], len: usize) -> Result<&'a [u8], EventStreamError> {
    let (head, rest) = raw.split_at_checked(len).ok_or(EventStreamError::Header)?;
    *raw = rest;
    Ok(head)
}

fn array<const N: usize>(raw: &mut &[u8]) -> Result<[u8; N], EventStreamError> {
    let (head, rest) = raw.split_first_chunk().ok_or(EventStreamError::Header)?;
    *raw = rest;
    Ok(*head)
}

/// A value with a `u16` length in front.
fn sized<'a>(raw: &mut &'a [u8]) -> Result<&'a [u8], EventStreamError> {
    let len = u16::from_be_bytes(array(raw)?);
    take(raw, usize::from(len))
}

fn text(raw: &[u8]) -> Result<String, EventStreamError> {
    std::str::from_utf8(raw)
        .map(str::to_owned)
        .map_err(|_| EventStreamError::Header)
}

/// CRC-32 (IEEE 802.3, the one of zip and gzip).
fn crc32(data: &[u8]) -> u32 {
    static TABLE: OnceLock<[u32; 256]> = OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0_u32; 256];
        for (i, slot) in (0_u32..).zip(t.iter_mut()) {
            *slot = (0..8).fold(i, |c, _| (c >> 1) ^ (0xEDB8_8320 * (c & 1)));
        }
        t
    });
    !data.iter().fold(!0_u32, |crc, &b| {
        table[((crc ^ u32::from(b)) & 0xFF) as usize] ^ (crc >> 8)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // The vectors are those of botocore's `tests/unit/test_eventstream.py` (Apache-2.0).
    const EMPTY: &[u8] = b"\x00\x00\x00\x10\x00\x00\x00\x00\x05\xc2H\xeb}\x98\xc8\xff";
    const PAYLOAD: &[u8] = b"\x00\x00\x00\x1d\x00\x00\x00\x00\xfdR\x8cZ{'foo':'bar'}\xc3e96";
    const ONE_HEADER: &[u8] = b"\x00\x00\x00=\x00\x00\x00 \x07\xfd\x83\x96\x0ccontent-type\x07\x00\x10application/json{'foo':'bar'}\x8d\x9c\x08\xb1";
    const ALL_TYPES: &[u8] = b"\x00\x00\x00\x62\x00\x00\x00\x52\x03\xb5\xcb\x9c\
        \x010\x00\x011\x01\x012\x02\x02\x013\x03\x00\x03\
        \x014\x04\x00\x00\x00\x04\x015\x05\x00\x00\x00\x00\x00\x00\x00\x05\
        \x016\x06\x00\x05bytes\x017\x07\x00\x04utf8\
        \x018\x08\x00\x00\x00\x00\x00\x00\x00\x08\x019\x090123456789abcdef\
        \x63\x35\x36\x71";
    const ERROR_EVENT: &[u8] = b"\x00\x00\x00\x52\x00\x00\x00\x42\xbf\x23\x63\x7e\
        \x0d:message-type\x07\x00\x05error\x0b:error-code\x07\x00\x04code\
        \x0e:error-message\x07\x00\x07message\x6b\x6c\xea\x3d";

    fn decode(raw: &[u8]) -> Result<Option<Message>, EventStreamError> {
        let mut d = Decoder::default();
        d.push(raw);
        d.next_message()
    }

    /// A frame with correct checksums around `headers` and `payload`.
    fn frame(headers: &[u8], payload: &[u8]) -> Vec<u8> {
        let total = u32::try_from(PRELUDE + headers.len() + payload.len() + TRAILER).unwrap();
        let mut out = total.to_be_bytes().to_vec();
        out.extend(u32::try_from(headers.len()).unwrap().to_be_bytes());
        out.extend(crc32(&out).to_be_bytes());
        out.extend(headers);
        out.extend(payload);
        out.extend(crc32(&out).to_be_bytes());
        out
    }

    #[test]
    fn crc32_matches_the_standard_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn every_header_type_is_decoded() {
        let m = decode(ALL_TYPES).unwrap().unwrap();
        let values: Vec<_> = m.headers.into_iter().map(|(_, v)| v).collect();
        assert_eq!(
            values,
            [
                HeaderValue::Bool(true),
                HeaderValue::Bool(false),
                HeaderValue::Byte(2),
                HeaderValue::Short(3),
                HeaderValue::Int(4),
                HeaderValue::Long(5),
                HeaderValue::Bytes(Bytes::from_static(b"bytes")),
                HeaderValue::String("utf8".into()),
                HeaderValue::Timestamp(8),
                HeaderValue::Uuid(*b"0123456789abcdef"),
            ]
        );
        assert!(m.payload.is_empty());
    }

    #[test]
    fn frames_are_found_however_the_body_is_cut() {
        let body = [EMPTY, PAYLOAD, ONE_HEADER, ERROR_EVENT].concat();
        for size in [1, 7, body.len()] {
            let mut d = Decoder::default();
            let mut got = Vec::new();
            for chunk in body.chunks(size) {
                d.push(chunk);
                while let Some(m) = d.next_message().unwrap() {
                    got.push(m);
                }
            }
            assert!(d.is_empty());
            assert_eq!(got.len(), 4, "chunks of {size}");
            assert_eq!(got[1].payload, "{'foo':'bar'}");
            assert_eq!(got[2].header("content-type"), Some("application/json"));
            assert_eq!(got[2].payload, "{'foo':'bar'}");
            assert_eq!(got[3].header(":error-code"), Some("code"));
            assert_eq!(got[3].header(":event-type"), None);
        }
    }

    #[test]
    fn a_cut_frame_waits_for_the_rest() {
        let mut d = Decoder::default();
        d.push(&PAYLOAD[..PAYLOAD.len() - 1]);
        assert_eq!(d.next_message(), Ok(None));
        assert!(!d.is_empty());
    }

    #[test]
    fn corrupted_bytes_fail_the_checksum_and_keep_failing() {
        // One flipped byte in the total length, the headers length, the headers and the payload.
        for at in [0, 4, 16, 50] {
            let mut raw = ONE_HEADER.to_vec();
            raw[at] ^= 1;
            let mut d = Decoder::default();
            d.push(&raw);
            for _ in 0..2 {
                assert_eq!(d.next_message(), Err(EventStreamError::Checksum), "{at}");
            }
        }
    }

    #[test]
    fn impossible_lengths_are_refused_before_anything_is_buffered() {
        let huge = u32::try_from(MAX_PAYLOAD).unwrap() + 17;
        let headers = u32::try_from(MAX_HEADERS).unwrap() + 1;
        // Shorter than a frame; headers longer than the frame; payload and headers above the limit.
        for (total, headers) in [
            (15, 0),
            (61, 0xFF00_0102),
            (huge, 0),
            (headers + 16, headers),
        ] {
            let mut raw = Vec::new();
            raw.extend(u32::to_be_bytes(total));
            raw.extend(u32::to_be_bytes(headers));
            raw.extend(crc32(&raw).to_be_bytes());
            assert_eq!(decode(&raw), Err(EventStreamError::Length), "{total}");
        }
    }

    #[test]
    fn malformed_headers_are_errors() {
        for headers in [
            &b"\x04test\x04asdf\x04test\x04asdf"[..], // twice the same name (botocore's case)
            b"\x05ab",                                // a name cut short
            b"\x01a",                                 // no type
            b"\x01a\x0a",                             // an unknown type
            b"\x01a\x05\x00",                         // a value cut short
            b"\x01a\x07\x00\x05ab",                   // a string cut short
            b"\x01\xff\x00",                          // a name that is not UTF-8
        ] {
            assert_eq!(
                decode(&frame(headers, b"")),
                Err(EventStreamError::Header),
                "{headers:?}"
            );
        }
    }

    #[test]
    fn the_number_of_headers_is_limited() {
        // Each header: a one-byte name, then `true`, which has no value bytes.
        let headers = |n: usize| {
            (0..n)
                .flat_map(|i| [1, u8::try_from(i).unwrap(), 0])
                .collect()
        };
        let most: Vec<u8> = headers(MAX_HEADER_COUNT);
        assert_eq!(
            decode(&frame(&most, b"")).unwrap().unwrap().headers.len(),
            MAX_HEADER_COUNT
        );
        let more: Vec<u8> = headers(MAX_HEADER_COUNT + 1);
        assert_eq!(decode(&frame(&more, b"")), Err(EventStreamError::Header));
    }
}
