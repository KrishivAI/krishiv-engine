// SPDX-License-Identifier: Apache-2.0
//! The file form of every checkpoint file (S0 §5.1): a one-line JSON header with the file's kind,
//! format version, body length, the writer's id and two CRC32Cs, then the body: JSON ([`encode`],
//! [`decode`]), or bytes in a format of the kind's own ([`encode_bytes`], [`decode_bytes`]; the
//! inbox segments).
//!
//! ```text
//! {"kind":"start","format_version":1,"length":1234,"writer":"<32 hex>",<more fields>,"crc32c":"e3069283","header_crc32c":"0a1b2c3d"}\n<body>
//! ```
//!
//! `header_crc32c` is the last field and covers every other byte of the header line; `crc32c`
//! covers the body only (writer-token design §3). So a damaged body still shows what the file
//! was, and a flipped version digit reads as damage ([`CheckpointFileError::is_corrupt`], a
//! fall-back), never as a newer format (the hard error of design D5). The header's checksum is
//! checked first, then the kind, the version and last the body's checksum. A wrong kind, a newer
//! version or an intact body this build does not decode is a hard error, never damage (Fable r1
//! P1).
//!
//! **The header line is frozen for every format version** (design D5): a later version may add
//! fields before `crc32c`, and never changes or removes one or moves the two checksums. A reader
//! ignores a field it does not know when it reads the file's format version, and answers with the
//! version error otherwise. Another header layout would read as damage in every older build, which
//! would fall back past the file silently where D5 asks for the version error (Fable delta P2).
//! The test `the_header_and_the_checksums_are_frozen` pins one file's bytes.
//!
//! `writer` (D6) is drawn per generation. A create answered "already exists" may be the writer's
//! own create, landed before a retried PUT; only identical bytes, `writer` included, are its own
//! ([`is_own_create`]).

use krishiv_common::checksum::crc32c;
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, ConcurrentStreamLogUpdate, InternalError,
    InvalidLogVersionMaxSupportedVersion, KrishivError,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// The id of the coordinator generation that writes a file (S0 §5.1 `writer`, design D6): a
/// UUID v4, drawn per generation (a new start and an in-run retry each draw one).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriterId(pub [u8; 16]);

impl WriterId {
    /// A new random id.
    #[must_use]
    pub fn random() -> Self {
        Self(uuid::Uuid::new_v4().into_bytes())
    }

    /// The id as 32 hex digits, as file headers and the names of staged files carry it.
    #[must_use]
    pub fn hex(self) -> String {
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
    /// The header line is missing, fails its own checksum or is not the expected JSON.
    #[error("checkpoint file header is unreadable: {0}")]
    Header(String),
    /// The body does not match its length or checksum (a torn or corrupt file); the header is good.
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
    /// does not read or its body's checksum fails. Another kind, a version outside the range (both
    /// under a good header) and an intact body that does not decode are a file this build cannot
    /// use, a hard error (D5).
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

/// The refusal of a start because of a file it needs: `message` names the file. A file that is
/// intact but not for this build keeps its own class (a newer version is
/// `INVALID_LOG_VERSION`); everything else is `CANNOT_LOAD_STATE_STORE`, as for an unusable
/// checkpoint.
pub(crate) fn refused_file(message: String, source: Option<CheckpointFileError>) -> KrishivError {
    let class = match source {
        Some(source) if !source.is_corrupt() => source.into(),
        _ => KrishivError::from(CannotLoadStateStoreUncategorized {}),
    };
    class.with_cause(InternalError { message }.into())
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

/// The header fields before the checksums, `fields` in their own order after the common ones.
#[derive(Serialize)]
struct HeaderOut<'a, F> {
    kind: &'a str,
    format_version: u16,
    length: u64,
    writer: String,
    #[serde(flatten)]
    fields: &'a F,
    crc32c: String,
}

/// The common header fields. Fields it does not name are ignored (module doc).
#[derive(Deserialize)]
struct HeaderIn {
    kind: String,
    format_version: u16,
    length: u64,
    writer: String,
    crc32c: String,
}

/// A file with no header fields of its own.
#[derive(Serialize)]
struct NoFields {}

/// The end of every header line: this, the checksum's 8 hex digits and [`HEADER_END`].
const HEADER_CRC: &[u8] = b",\"header_crc32c\":\"";
const HEADER_END: &[u8] = b"\"}";

/// CRC32C of the header line without the checksum's 8 digits.
fn header_crc(before: &[u8]) -> String {
    let mut line = Vec::with_capacity(before.len() + HEADER_CRC.len() + HEADER_END.len());
    line.extend_from_slice(before);
    line.extend_from_slice(HEADER_CRC);
    line.extend_from_slice(HEADER_END);
    format!("{:08x}", crc32c(&line))
}

/// A checkpoint file whose header passed its checksum; the body is not checked yet.
pub(crate) struct RawFile<'a> {
    header: HeaderIn,
    writer: WriterId,
    line: &'a [u8],
    body: &'a [u8],
}

impl<'a> RawFile<'a> {
    /// Splits a file and checks its header line.
    ///
    /// # Errors
    /// [`CheckpointFileError::Header`]: the header is damaged.
    pub(crate) fn open(bytes: &'a [u8]) -> Result<Self, CheckpointFileError> {
        let bad = |message: &str| CheckpointFileError::Header(message.to_owned());
        let newline = bytes
            .iter()
            .position(|&b| b == b'\n')
            .ok_or_else(|| bad("no header line"))?;
        let (line, rest) = bytes.split_at(newline);
        let (before, crc) = line
            .strip_suffix(HEADER_END)
            .and_then(|l| l.split_last_chunk::<8>())
            .and_then(|(l, crc)| Some((l.strip_suffix(HEADER_CRC)?, crc)))
            .ok_or_else(|| bad("no header checksum"))?;
        if header_crc(before).as_bytes() != crc {
            return Err(bad("the header does not match its checksum"));
        }
        let header: HeaderIn =
            serde_json::from_slice(line).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
        let writer = WriterId::parse(&header.writer)
            .ok_or_else(|| CheckpointFileError::Header(format!("writer `{}`", header.writer)))?;
        Ok(Self {
            header,
            writer,
            line,
            body: rest.get(1..).unwrap_or_default(),
        })
    }

    /// The header's kind.
    pub(crate) fn kind(&self) -> &str {
        &self.header.kind
    }

    /// The header's format version.
    pub(crate) fn format_version(&self) -> u16 {
        self.header.format_version
    }

    /// The header's writer.
    pub(crate) fn writer(&self) -> WriterId {
        self.writer
    }

    /// Checks that the file is a `kind` whose version is in `versions`.
    ///
    /// # Errors
    /// [`CheckpointFileError::Kind`] and [`CheckpointFileError::Version`], both hard errors.
    pub(crate) fn check(
        &self,
        kind: &'static str,
        versions: &std::ops::RangeInclusive<u16>,
    ) -> Result<(), CheckpointFileError> {
        if self.header.kind != kind {
            return Err(CheckpointFileError::Kind {
                expected: kind,
                found: self.header.kind.clone(),
            });
        }
        self.check_version(kind, versions)
    }

    /// Checks that the version is in `versions`; `kind` names the file in the error.
    ///
    /// # Errors
    /// [`CheckpointFileError::Version`].
    pub(crate) fn check_version(
        &self,
        kind: &'static str,
        versions: &std::ops::RangeInclusive<u16>,
    ) -> Result<(), CheckpointFileError> {
        if !versions.contains(&self.header.format_version) {
            return Err(CheckpointFileError::Version {
                kind,
                found: self.header.format_version,
                min: *versions.start(),
                max: *versions.end(),
            });
        }
        Ok(())
    }

    /// The header fields that `kind` adds. Call it after [`Self::check`]: a readable version has
    /// them, so a missing one is a hard error.
    ///
    /// # Errors
    /// [`CheckpointFileError::Body`] when a field is missing or of another type.
    pub(crate) fn fields<F: DeserializeOwned>(
        &self,
        kind: &'static str,
    ) -> Result<F, CheckpointFileError> {
        parse(kind, self.line)
    }

    /// The body's bytes, checked against the header.
    ///
    /// # Errors
    /// [`CheckpointFileError::Checksum`]: the body is damaged.
    pub(crate) fn body(&self, kind: &'static str) -> Result<&'a [u8], CheckpointFileError> {
        if self.header.length != self.body.len() as u64
            || self.header.crc32c != format!("{:08x}", crc32c(self.body))
        {
            return Err(CheckpointFileError::Checksum(kind));
        }
        Ok(self.body)
    }
}

/// Reads intact JSON of a file of `kind`; a failure is a hard error.
pub(crate) fn parse<T: DeserializeOwned>(
    kind: &'static str,
    json: &[u8],
) -> Result<T, CheckpointFileError> {
    serde_json::from_slice(json).map_err(|e| CheckpointFileError::Body {
        kind,
        message: e.to_string(),
        written_by: None,
    })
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
    encode_with(kind, format_version, writer, &NoFields {}, body)
}

/// [`encode`] with the header fields that `kind` adds (a struct; its field names must differ from
/// the common ones).
///
/// # Errors
/// As [`encode`].
pub(crate) fn encode_with<F: Serialize, T: Serialize>(
    kind: &'static str,
    format_version: u16,
    writer: WriterId,
    fields: &F,
    body: &T,
) -> Result<Vec<u8>, CheckpointFileError> {
    let body = serde_json::to_vec(body).map_err(|e| CheckpointFileError::Body {
        kind,
        message: e.to_string(),
        written_by: None,
    })?;
    frame(kind, format_version, writer, fields, &body)
}

/// Encodes the raw `body` as a checkpoint file of `kind` at `format_version`, written by `writer`:
/// the same header and checksums as [`encode`].
///
/// # Errors
/// When the header cannot be serialized (a bug: it always does).
pub fn encode_bytes(
    kind: &'static str,
    format_version: u16,
    writer: WriterId,
    body: &[u8],
) -> Result<Vec<u8>, CheckpointFileError> {
    frame(kind, format_version, writer, &NoFields {}, body)
}

/// The header line, then `body`.
fn frame<F: Serialize>(
    kind: &'static str,
    format_version: u16,
    writer: WriterId,
    fields: &F,
    body: &[u8],
) -> Result<Vec<u8>, CheckpointFileError> {
    let header = HeaderOut {
        kind,
        format_version,
        length: body.len() as u64,
        writer: writer.hex(),
        fields,
        crc32c: format!("{:08x}", crc32c(body)),
    };
    let mut out =
        serde_json::to_vec(&header).map_err(|e| CheckpointFileError::Header(e.to_string()))?;
    // The closing brace comes after the header's own checksum.
    out.pop();
    let crc = header_crc(&out);
    out.extend_from_slice(HEADER_CRC);
    out.extend_from_slice(crc.as_bytes());
    out.extend_from_slice(HEADER_END);
    out.push(b'\n');
    out.extend_from_slice(body);
    Ok(out)
}

/// Decodes a checkpoint file of `kind` whose version is in `versions`; returns the version and
/// the body. The header is checked first, then the kind, the version and the body.
///
/// # Errors
/// [`CheckpointFileError`]: see [`CheckpointFileError::is_corrupt`] for which ones are damage.
pub fn decode<T: DeserializeOwned>(
    kind: &'static str,
    versions: std::ops::RangeInclusive<u16>,
    bytes: &[u8],
) -> Result<(u16, T), CheckpointFileError> {
    let (version, body) = decode_bytes(kind, versions, bytes)?;
    Ok((version, parse(kind, body)?))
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
    let file = RawFile::open(bytes)?;
    file.check(kind, &versions)?;
    Ok((file.format_version(), file.body(kind)?))
}
/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::WriterId;
}

#[cfg(test)]
mod tests;
