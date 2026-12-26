// SPDX-License-Identifier: Apache-2.0
//! The file form of every checkpoint file (S0 §5.1): a one-line JSON header with the file's kind,
//! format version, body length, the writer's id and a CRC32C, then the body: JSON ([`encode`],
//! [`decode`]), or bytes in a format of the kind's own ([`encode_bytes`], [`decode_bytes`]; the
//! inbox segments).
//!
//! ```text
//! {"kind":"manifest","format_version":1,"length":1234,"writer":"<32 hex>","crc32c":"e3069283"}\n<body>
//! ```
//!
//! The checksum covers the header's other fields and the body (S0 r28), so a flipped version
//! digit reads as damage ([`CheckpointFileError::is_corrupt`], a fall-back), never as a newer
//! format (the hard error of design D5). The checksum is checked before the kind and the version.
//! A file that passes the checksum was written as it reads: a wrong kind, a newer version or a
//! body this build does not decode is a hard error, never damage (Fable r1 P1).
//!
//! **The header line and the digest are frozen for every format version** (design D5). The five
//! fields, their names and the bytes `digest` covers never change: a format change goes in the
//! body, under a higher `format_version`. Every build reads a header and a checksum it does not
//! understand as damage and falls back past the file, so a newer build's header would be fallen
//! back past by every older build in the field, silently, where D5 asks for the version error
//! (Fable delta P2). The test `the_header_and_the_digest_are_frozen` pins one file's bytes.
//!
//! `writer` (D6) is drawn per generation. A create answered "already exists" may be the writer's
//! own create, landed before a retried PUT; only identical bytes, `writer` included, are its own
//! ([`is_own_create`]).

use krishiv_common::checksum::crc32c_of_parts;
use krishiv_common::error::{
    ConcurrentStreamLogUpdate, InternalError, InvalidLogVersionMaxSupportedVersion, KrishivError,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// The id of the coordinator generation that writes a file (S0 §5.1 `writer`, design D6): a
/// UUID v4, drawn per generation (a new start and an in-run retry each draw one).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WriterId(pub [u8; 16]);

impl WriterId {
    /// A new random id.
    #[must_use]
    pub fn random() -> Self {
        Self(uuid::Uuid::new_v4().into_bytes())
    }

    fn hex(self) -> String {
        uuid::Uuid::from_bytes(self.0).simple().to_string()
    }

    fn parse(s: &str) -> Option<Self> {
        if s.len() != 32 {
            return None;
        }
        uuid::Uuid::try_parse(s).ok().map(|u| Self(u.into_bytes()))
    }
}

/// Why a checkpoint file could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CheckpointFileError {
    /// The header line is missing or not the expected JSON.
    #[error("checkpoint file header is unreadable: {0}")]
    Header(String),
    /// The length or checksum does not match (a torn or corrupt file).
    #[error("checkpoint {0} does not match its header length or checksum")]
    Checksum(&'static str),
    /// The file is of another kind.
    #[error("checkpoint file is a {found}, expected a {expected}")]
    Kind {
        /// The kind the caller reads.
        expected: &'static str,
        /// The header's kind.
        found: String,
    },
    /// The format version is outside what this build reads. The file is intact: this build
    /// cannot use it (a hard error under both `onCorruptCheckpoint` values, D5).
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
    /// The body of an intact file is not the expected JSON: it was written so, by another build
    /// or by a bug. A hard error under both `onCorruptCheckpoint` values (D5).
    #[error("checkpoint {kind} body is unreadable: {message}")]
    Body {
        /// The file's kind.
        kind: &'static str,
        /// What failed.
        message: String,
        /// The build and plan features the body names, when they still read (manifests, E22).
        written_by: Option<Box<WrittenBy>>,
    },
}

/// The build that wrote a file whose body does not decode, read by a lenient pass so that the
/// error can name it and a missing plan feature is refused as such (E22).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenBy {
    /// The writer's `engine_version`.
    pub engine_version: String,
    /// The writer's `plan_features` (ADR 0040 ids).
    pub plan_features: Vec<String>,
}

impl CheckpointFileError {
    /// Whether the file is damaged (recovery may fall back past it, S0 §5.4 step 3a): its header
    /// does not read or its checksum fails. Everything after a passing checksum (another kind, a
    /// version outside the range, a body that does not decode) is an intact file this build
    /// cannot use, a hard error (D5).
    #[must_use]
    pub fn is_corrupt(&self) -> bool {
        matches!(self, Self::Header(_) | Self::Checksum(_))
    }
}

impl From<CheckpointFileError> for KrishivError {
    /// A newer format is Spark's `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` (D5); everything
    /// else is an `INTERNAL_ERROR` that recovery maps to its own cases (S0 §5.4).
    fn from(e: CheckpointFileError) -> Self {
        match e {
            CheckpointFileError::Version { found, max, .. } if found > max => {
                KrishivError::from(InvalidLogVersionMaxSupportedVersion {
                    max_supported_version: max.to_string(),
                    version: found.to_string(),
                })
                .with_cause(
                    InternalError {
                        message: e.to_string(),
                    }
                    .into(),
                )
            }
            e => InternalError {
                message: e.to_string(),
            }
            .into(),
        }
    }
}

/// The error for a create that another coordinator won (S0 §5.1): Spark's
/// `CONCURRENT_STREAM_LOG_UPDATE`, naming the file.
#[must_use]
pub fn concurrent_update(path: &str) -> KrishivError {
    ConcurrentStreamLogUpdate {
        batch_id: path.to_owned(),
    }
    .into()
}

/// Whether `found`, read back after a create answered "already exists", is the writer's own
/// create (D6): only identical bytes, `writer` included, are. Comparing without `writer` would
/// be unsafe, since two coordinators can write the same epoch record.
#[must_use]
pub fn is_own_create(mine: &[u8], found: &[u8]) -> bool {
    mine == found
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    kind: String,
    format_version: u16,
    length: u64,
    writer: String,
    crc32c: String,
}

/// CRC32C of the kind, a zero byte, the version and the length (little-endian), the writer's
/// 16 bytes and the body.
fn digest(kind: &str, format_version: u16, length: u64, writer: WriterId, body: &[u8]) -> u32 {
    crc32c_of_parts(&[
        kind.as_bytes(),
        &[0],
        &format_version.to_le_bytes(),
        &length.to_le_bytes(),
        &writer.0,
        body,
    ])
}

/// A decoded checkpoint file of the epoch log (records, cuts, markers).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decoded<T> {
    /// The file's format version.
    pub format_version: u16,
    /// The body.
    pub body: T,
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
                .filter(|d| d.bytes().all(|b| b.is_ascii_hexdigit()))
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
        written_by: None,
    })?;
    encode_bytes(kind, format_version, writer, &body)
}

/// Encodes the raw `body` as a checkpoint file of `kind` at `format_version`, written by `writer`:
/// the same header and checksum as [`encode`].
///
/// # Errors
/// When the header cannot be serialized (a bug: it always does).
pub fn encode_bytes(
    kind: &'static str,
    format_version: u16,
    writer: WriterId,
    body: &[u8],
) -> Result<Vec<u8>, CheckpointFileError> {
    let length = body.len() as u64;
    let header = Header {
        kind: kind.to_owned(),
        format_version,
        length,
        writer: writer.hex(),
        crc32c: format!("{:08x}", digest(kind, format_version, length, writer, body)),
    };
    let mut out =
        serde_json::to_vec(&header).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
    out.push(b'\n');
    out.extend_from_slice(body);
    Ok(out)
}

/// Decodes a checkpoint file of `kind` whose version is in `versions`; returns the version and
/// the body. The checksum is checked first, then the kind, then the version.
///
/// # Errors
/// [`CheckpointFileError`]: see [`CheckpointFileError::is_corrupt`] for which ones are damage.
pub fn decode<T: DeserializeOwned>(
    kind: &'static str,
    versions: std::ops::RangeInclusive<u16>,
    bytes: &[u8],
) -> Result<(u16, T), CheckpointFileError> {
    let (version, body) = decode_bytes(kind, versions, bytes)?;
    let value = serde_json::from_slice(body).map_err(|e| CheckpointFileError::Body {
        kind,
        message: e.to_string(),
        written_by: None,
    })?;
    Ok((version, value))
}

/// Checks the header and the checksum of a checkpoint file of `kind` whose version is in
/// `versions`, in the order of [`decode`]; returns the version and the raw body.
///
/// # Errors
/// [`CheckpointFileError`], never its `Body`: the caller decodes the body.
pub fn decode_bytes<'a>(
    kind: &'static str,
    versions: std::ops::RangeInclusive<u16>,
    bytes: &'a [u8],
) -> Result<(u16, &'a [u8]), CheckpointFileError> {
    let newline = bytes
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| CheckpointFileError::Header("no header line".to_owned()))?;
    let (head, rest) = bytes.split_at(newline);
    let body = rest.get(1..).unwrap_or_default();
    let header: Header =
        serde_json::from_slice(head).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
    let writer = WriterId::parse(&header.writer)
        .ok_or_else(|| CheckpointFileError::Header(format!("writer `{}`", header.writer)))?;
    let crc = format!(
        "{:08x}",
        digest(
            &header.kind,
            header.format_version,
            header.length,
            writer,
            body
        )
    );
    if header.length != body.len() as u64 || header.crc32c != crc {
        return Err(CheckpointFileError::Checksum(kind));
    }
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
    Ok((header.format_version, body))
}

#[cfg(test)]
mod tests;
