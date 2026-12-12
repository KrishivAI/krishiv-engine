// SPDX-License-Identifier: Apache-2.0
//! The file form of every checkpoint file (S0 §5.1): a one-line JSON header with the file's kind,
//! format version, body length and the CRC32C of the body, then the JSON body. An unreadable file
//! or a bad checksum is never read as valid; the caller decides what that means for recovery.
//!
//! ```text
//! {"kind":"manifest","format_version":1,"length":1234,"crc32c":"e3069283"}\n<body>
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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    kind: String,
    format_version: u16,
    length: usize,
    crc32c: String,
}

/// Encodes `body` as a checkpoint file of `kind` at `format_version`.
///
/// # Errors
/// When `body` cannot be serialized (a bug: every body type serializes).
pub fn encode<T: Serialize>(
    kind: &'static str,
    format_version: u16,
    body: &T,
) -> Result<Vec<u8>, CheckpointFileError> {
    let body = serde_json::to_vec(body).map_err(|e| CheckpointFileError::Body {
        kind,
        message: e.to_string(),
    })?;
    let header = Header {
        kind: kind.to_owned(),
        format_version,
        length: body.len(),
        crc32c: format!("{:08x}", crc32c(&body)),
    };
    let mut out =
        serde_json::to_vec(&header).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
    out.push(b'\n');
    out.extend_from_slice(&body);
    Ok(out)
}

/// Decodes a checkpoint file of `kind` whose version is in `versions`; returns the version and
/// the body.
///
/// # Errors
/// [`CheckpointFileError`] for a wrong kind, an unreadable version, a torn or corrupt body.
pub fn decode<T: DeserializeOwned>(
    kind: &'static str,
    versions: std::ops::RangeInclusive<u16>,
    bytes: &[u8],
) -> Result<(u16, T), CheckpointFileError> {
    let newline = bytes
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| CheckpointFileError::Header("no header line".to_owned()))?;
    let (head, rest) = bytes.split_at(newline);
    let body = rest.get(1..).unwrap_or_default();
    let header: Header =
        serde_json::from_slice(head).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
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
    if header.length != body.len() || header.crc32c != format!("{:08x}", crc32c(body)) {
        return Err(CheckpointFileError::Checksum(kind));
    }
    let value = serde_json::from_slice(body).map_err(|e| CheckpointFileError::Body {
        kind,
        message: e.to_string(),
    })?;
    Ok((header.format_version, value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Body {
        a: u32,
    }

    #[test]
    fn round_trip_and_refusals() {
        let bytes = encode("test", 2, &Body { a: 7 }).unwrap_or_default();
        assert_eq!(
            decode::<Body>("test", 1..=2, &bytes),
            Ok((2, Body { a: 7 }))
        );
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
}
