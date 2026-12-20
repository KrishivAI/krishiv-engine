// SPDX-License-Identifier: Apache-2.0
//! The file form of every checkpoint file (S0 §5.1): a one-line JSON header with the file's kind,
//! format version, body length, `writer` and checksum, then the JSON body. The checksum is CRC32C
//! over the header's other fields and the body (S0 r28), so a flipped version digit reads as
//! corrupt, never as another format. `writer` is a UUID v4 drawn per generation (S0 r26, D6): a
//! create answered "already exists" is the writer's own only on identical bytes, `writer`
//! included. An unreadable file or a bad checksum is never read as valid; the caller decides what
//! that means for recovery.
//!
//! ```text
//! {"kind":"manifest","format_version":1,"length":1234,"writer":"<32 hex>","crc32c":"e3069283"}\n<body>
//! ```

use krishiv_common::checksum::crc32c;
use krishiv_common::error::{InternalError, KrishivError};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Why a checkpoint file could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CheckpointFileError {
    /// The header line is missing or not the expected JSON.
    #[error("checkpoint file header is unreadable: {0}")]
    Header(String),
    /// The file is of another kind.
    #[error("checkpoint file is a {found}, expected a {expected}")]
    Kind {
        /// The kind the caller reads.
        expected: &'static str,
        /// The header's kind.
        found: String,
    },
    /// The format version is outside what this build reads.
    #[error(
        "checkpoint {kind} format version {found} is not readable (this build reads {min} to {max})"
    )]
    Version {
        /// The file's kind.
        kind: &'static str,
        /// The header's version.
        found: u16,
        /// The oldest version this build reads.
        min: u16,
        /// The newest version this build reads.
        max: u16,
    },
    /// The body's length or checksum does not match the header (a torn or corrupt file).
    #[error("checkpoint {0} body does not match its header length or checksum")]
    Checksum(&'static str),
    /// The body is not the expected JSON.
    #[error("checkpoint {kind} body is unreadable: {message}")]
    Body {
        /// The file's kind.
        kind: &'static str,
        /// What failed.
        message: String,
    },
}

impl From<CheckpointFileError> for KrishivError {
    /// An `INTERNAL_ERROR`; S7 gives recovery's cases their own classes (S0 §5.4).
    fn from(e: CheckpointFileError) -> Self {
        InternalError {
            message: e.to_string(),
        }
        .into()
    }
}

/// Who wrote a checkpoint file: a UUID v4, drawn once per generation (a new start and an in-run
/// retry each draw a new one, S0 §5.1), written as 32 lowercase hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WriterId([u8; 16]);

impl WriterId {
    /// A new random UUID v4.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the system has no random bytes to give.
    pub fn generate() -> Result<Self, KrishivError> {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes).map_err(|e| InternalError {
            message: format!("no random bytes for a checkpoint writer id: {e}"),
        })?;
        Ok(Self::from_random(bytes))
    }

    /// The UUID v4 made of `bytes`: the version and variant bits are set, the other 122 bits kept.
    #[must_use]
    pub const fn from_random(mut bytes: [u8; 16]) -> Self {
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        Self(bytes)
    }

    /// The 16 bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    fn to_hex(self) -> String {
        use std::fmt::Write as _;
        self.0.iter().fold(String::with_capacity(32), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
    }

    fn parse_hex(text: &str) -> Option<Self> {
        if text.len() != 32 || !text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return None;
        }
        let mut bytes = [0_u8; 16];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(text.get(2 * i..2 * i + 2)?, 16).ok()?;
        }
        Some(Self(bytes))
    }
}

impl std::fmt::Display for WriterId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// A decoded checkpoint file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decoded<T> {
    /// The file's format version.
    pub format_version: u16,
    /// The generation's writer that wrote it.
    pub writer: WriterId,
    /// The body.
    pub body: T,
}

/// The header fields the checksum covers, in their written order.
#[derive(Serialize)]
struct Covered<'a> {
    kind: &'a str,
    format_version: u16,
    length: usize,
    writer: &'a str,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    kind: String,
    format_version: u16,
    length: usize,
    writer: String,
    crc32c: String,
}

impl Header {
    /// CRC32C over the JSON of the covered fields, a newline and the body.
    fn checksum(&self, body: &[u8]) -> Result<String, CheckpointFileError> {
        let mut covered = serde_json::to_vec(&Covered {
            kind: &self.kind,
            format_version: self.format_version,
            length: self.length,
            writer: &self.writer,
        })
        .map_err(|e| CheckpointFileError::Header(e.to_string()))?;
        covered.push(b'\n');
        covered.extend_from_slice(body);
        Ok(format!("{:08x}", crc32c(&covered)))
    }
}

/// Lowercase hex of opaque bytes in a checkpoint file's JSON body.
pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// The bytes of [`hex`]'s text.
///
/// # Errors
/// An odd length or a character that is not a hex digit.
pub(crate) fn unhex(s: &str) -> Result<std::sync::Arc<[u8]>, String> {
    if !s.len().is_multiple_of(2) {
        return Err(format!("odd-length hex {s:?}"));
    }
    (0..s.len())
        .step_by(2)
        .map(|i| {
            s.get(i..i + 2)
                .and_then(|d| u8::from_str_radix(d, 16).ok())
                .ok_or_else(|| format!("bad hex {s:?}"))
        })
        .collect()
}

/// Encodes `body` as a checkpoint file of `kind` at `format_version`, written by `writer`.
///
/// # Errors
/// When `body` cannot be serialized (a bug: every body type serializes).
pub fn encode<T: Serialize>(
    kind: &'static str,
    format_version: u16,
    writer: WriterId,
    body: &T,
) -> Result<Vec<u8>, CheckpointFileError> {
    let body = serde_json::to_vec(body).map_err(|e| CheckpointFileError::Body {
        kind,
        message: e.to_string(),
    })?;
    let mut header = Header {
        kind: kind.to_owned(),
        format_version,
        length: body.len(),
        writer: writer.to_hex(),
        crc32c: String::new(),
    };
    header.crc32c = header.checksum(&body)?;
    let mut out =
        serde_json::to_vec(&header).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
    out.push(b'\n');
    out.extend_from_slice(&body);
    Ok(out)
}

/// Decodes a checkpoint file of `kind` whose version is in `versions`. The checksum is checked
/// first, so a corrupt header is [`CheckpointFileError::Checksum`], never a kind or version
/// refusal.
///
/// # Errors
/// [`CheckpointFileError`] for a wrong kind, an unreadable version, a torn or corrupt file.
pub fn decode<T: DeserializeOwned>(
    kind: &'static str,
    versions: std::ops::RangeInclusive<u16>,
    bytes: &[u8],
) -> Result<Decoded<T>, CheckpointFileError> {
    let newline = bytes
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| CheckpointFileError::Header("no header line".to_owned()))?;
    let (head, rest) = bytes.split_at(newline);
    let body = rest.get(1..).unwrap_or_default();
    let header: Header =
        serde_json::from_slice(head).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
    if header.length != body.len() || header.crc32c != header.checksum(body)? {
        return Err(CheckpointFileError::Checksum(kind));
    }
    let writer = WriterId::parse_hex(&header.writer).ok_or_else(|| {
        CheckpointFileError::Header(format!("writer {:?} is not 32 hex digits", header.writer))
    })?;
    if header.kind != kind {
        return Err(CheckpointFileError::Kind {
            expected: kind,
            found: header.kind,
        });
    }
    if !versions.contains(&header.format_version) {
        return Err(CheckpointFileError::Version {
            kind,
            found: header.format_version,
            min: *versions.start(),
            max: *versions.end(),
        });
    }
    let value = serde_json::from_slice(body).map_err(|e| CheckpointFileError::Body {
        kind,
        message: e.to_string(),
    })?;
    Ok(Decoded {
        format_version: header.format_version,
        writer,
        body: value,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Body {
        a: u32,
    }

    const W: WriterId = WriterId::from_random([0xab; 16]);

    fn decoded(a: u32) -> Decoded<Body> {
        Decoded {
            format_version: 2,
            writer: W,
            body: Body { a },
        }
    }

    #[test]
    fn round_trip_and_refusals() {
        let bytes = encode("test", 2, W, &Body { a: 7 }).unwrap_or_default();
        assert_eq!(decode::<Body>("test", 1..=2, &bytes), Ok(decoded(7)));
        assert!(matches!(
            decode::<Body>("other", 1..=2, &bytes),
            Err(CheckpointFileError::Kind { .. })
        ));
        assert!(matches!(
            decode::<Body>("test", 3..=3, &bytes),
            Err(CheckpointFileError::Version { found: 2, .. })
        ));
        let mut torn = bytes.clone();
        torn.pop();
        assert_eq!(
            decode::<Body>("test", 1..=2, &torn),
            Err(CheckpointFileError::Checksum("test"))
        );
        let mut flipped = bytes;
        if let Some(b) = flipped.iter_mut().rev().find(|b| **b == b'7') {
            *b = b'8';
        }
        assert_eq!(
            decode::<Body>("test", 1..=2, &flipped),
            Err(CheckpointFileError::Checksum("test"))
        );
        assert!(matches!(
            decode::<Body>("test", 1..=2, b"no newline"),
            Err(CheckpointFileError::Header(_))
        ));
        let e: KrishivError = CheckpointFileError::Checksum("manifest").into();
        assert!(e.to_string().contains("manifest"));
    }

    /// S0 r28: the checksum covers the header, so an edited version, kind or writer reads as
    /// corrupt, never as a newer format, another kind or another writer.
    #[test]
    fn a_changed_header_field_is_corrupt() {
        let text = String::from_utf8(encode("test", 2, W, &Body { a: 7 }).unwrap_or_default())
            .unwrap_or_default();
        let other = WriterId::from_random([0xcd; 16]).to_string();
        for edited in [
            text.replacen("\"format_version\":2", "\"format_version\":3", 1),
            text.replacen("\"kind\":\"test\"", "\"kind\":\"tess\"", 1),
            text.replacen(&W.to_string(), &other, 1),
        ] {
            assert_ne!(edited, text);
            assert_eq!(
                decode::<Body>("test", 1..=3, edited.as_bytes()),
                Err(CheckpointFileError::Checksum("test")),
                "{edited}"
            );
        }
    }

    #[test]
    fn the_writer_tells_two_generations_apart() {
        let a = encode("test", 2, W, &Body { a: 7 }).unwrap_or_default();
        let b = encode("test", 2, WriterId::from_random([0xcd; 16]), &Body { a: 7 })
            .unwrap_or_default();
        assert_ne!(a, b);
        assert_eq!(a, encode("test", 2, W, &Body { a: 7 }).unwrap_or_default());
    }

    #[test]
    fn writer_ids_are_uuid_v4_hex() {
        let w = WriterId::from_random([0xff; 16]);
        assert_eq!(w.to_string(), "ffffffffffff4fffbfffffffffffffff");
        assert_eq!(WriterId::parse_hex(&w.to_string()), Some(w));
        assert_eq!(w.as_bytes()[6] >> 4, 4);
        assert_eq!(WriterId::from_random([0; 16]).as_bytes()[8] >> 6, 0b10);
        for bad in ["", "ab", &"g".repeat(32), &"A".repeat(32), &"a".repeat(33)] {
            assert_eq!(WriterId::parse_hex(bad), None, "{bad}");
        }
        let (Ok(x), Ok(y)) = (WriterId::generate(), WriterId::generate()) else {
            panic!("no random bytes");
        };
        assert_ne!(x, y);
        assert_eq!(x.as_bytes()[6] >> 4, 4);
    }

    /// A header whose writer is not 32 hex digits but whose checksum matches is still refused.
    #[test]
    fn a_malformed_writer_is_refused() {
        let mut header = Header {
            kind: "test".to_owned(),
            format_version: 2,
            length: 7,
            writer: "xyz".to_owned(),
            crc32c: String::new(),
        };
        let body = br#"{"a":7}"#;
        header.crc32c = header.checksum(body).unwrap_or_default();
        let mut bytes = serde_json::to_vec(&header).unwrap_or_default();
        bytes.push(b'\n');
        bytes.extend_from_slice(body);
        assert!(matches!(
            decode::<Body>("test", 1..=2, &bytes),
            Err(CheckpointFileError::Header(m)) if m.contains("xyz")
        ));
    }
}
