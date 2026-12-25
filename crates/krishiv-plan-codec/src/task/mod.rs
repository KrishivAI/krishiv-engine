// SPDX-License-Identifier: Apache-2.0
//! `krishiv.task.v1`: the envelope of cluster messages and of the records in
//! the coordinator's log, and the records that release 0.4 stores.
//!
//! The schema is `proto/krishiv/task/v1/task.proto`. An envelope says in
//! which protocol version its body is written, what the body is, and what a
//! reader must know to read it. [`open`] checks that in a fixed order (size,
//! envelope, protocol, kind, required features) before a byte of the body is
//! read, so a message of a newer release is refused by name and never read
//! as something else.
//!
//! Records ([`Record`]) are on disk from 0.4.0-rc.1 on. Their bytes are
//! frozen: see the goldens in `tests/task_records.rs`.
//!
//! Every function takes the protocol version (or the range) as an argument.
//! [`PROTOCOL`] is only what a caller passes when its cluster has not agreed
//! on another version.

pub mod proto;
mod record;

use std::fmt;

use prost::Message as _;

pub use record::{
    MAX_BINARY_VERSION, MemberId, Record, StoredRecord, decode_record, encode_record,
};

/// The protocol version that this release writes.
pub const PROTOCOL: u32 = 1;

/// The protocol versions that this release reads.
pub const SUPPORTED: Supported = Supported { min: 1, max: 1 };

/// The names of the required features that this release knows: none yet.
pub const FEATURES: &[&str] = &[];

/// The kinds of the records that are stored in the coordinator's log.
pub const STORED_KINDS: std::ops::RangeInclusive<u32> = 100..=199;

/// A range of protocol versions, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Supported {
    /// The oldest version.
    pub min: u32,
    /// The newest version.
    pub max: u32,
}

impl Supported {
    /// Whether `version` is in the range.
    #[must_use]
    pub const fn contains(self, version: u32) -> bool {
        self.min <= version && version <= self.max
    }
}

impl fmt::Display for Supported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} to {}", self.min, self.max)
    }
}

/// Why an envelope or its body could not be written or read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TaskError {
    /// The bytes are not a valid message of the version that they name.
    #[error("corrupt: {0}")]
    Corrupt(String),
    /// Written in a protocol version that this release does not read.
    #[error("protocol version {found} is not supported, this release reads {supported}")]
    Protocol {
        /// The version found.
        found: u32,
        /// What this release reads.
        supported: Supported,
    },
    /// A kind that this release does not know.
    #[error("the kind {0} is not known to this release")]
    Kind(u32),
    /// Features that this release does not have.
    #[error("the features [{}] are not known to this release", .0.join(", "))]
    Features(Vec<String>),
    /// Larger than the limit.
    #[error("{size} bytes, the limit is {limit}")]
    TooLarge {
        /// The size of the message.
        size: usize,
        /// The limit.
        limit: usize,
    },
    /// The caller asked for something that must not be written.
    #[error("cannot be written: {0}")]
    Invalid(String),
}

impl TaskError {
    pub(crate) fn corrupt(what: impl Into<String>) -> Self {
        Self::Corrupt(what.into())
    }

    /// Whether the message is well formed but comes from another release, so
    /// that the way out is another version of Krishiv and not a repair.
    #[must_use]
    pub const fn is_other_release(&self) -> bool {
        matches!(
            self,
            Self::Protocol { .. } | Self::Kind(_) | Self::Features(_)
        )
    }
}

/// An envelope that passed every check except the caller's own of the term.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Opened {
    /// The protocol version of the body.
    pub protocol: u32,
    /// What the body is.
    pub kind: u32,
    /// The leader's term.
    pub term: u64,
    /// The trace context, or empty.
    pub traceparent: String,
    /// The body, not read yet.
    pub body: Vec<u8>,
}

/// Reads an envelope of at most `limit` bytes. `known` says which kinds the
/// caller takes.
///
/// # Errors
/// [`TaskError`], in the order of the checks: size, envelope, protocol, kind,
/// required features.
pub fn open(
    bytes: &[u8],
    limit: usize,
    supported: Supported,
    known: impl Fn(u32) -> bool,
) -> Result<Opened, TaskError> {
    if bytes.len() > limit {
        return Err(TaskError::TooLarge {
            size: bytes.len(),
            limit,
        });
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the envelope is a flat message, and its size is checked above"
    )]
    let envelope = proto::Envelope::decode(bytes)
        .map_err(|e| TaskError::corrupt(format!("the envelope is not protobuf: {e}")))?;
    if envelope.protocol == 0 {
        return Err(TaskError::corrupt("the envelope has no protocol version"));
    }
    if !supported.contains(envelope.protocol) {
        return Err(TaskError::Protocol {
            found: envelope.protocol,
            supported,
        });
    }
    // The version is one that we read, so a field that we do not know is not
    // a newer release's: `prost` drops it without a word.
    if envelope.encoded_len() != bytes.len() {
        return Err(TaskError::corrupt(
            "the envelope has a field that its version does not have",
        ));
    }
    if envelope.kind == 0 {
        return Err(TaskError::corrupt("the envelope has no kind"));
    }
    if !known(envelope.kind) {
        return Err(TaskError::Kind(envelope.kind));
    }
    if !envelope.required_features.is_sorted_by(|a, b| a < b) {
        return Err(TaskError::corrupt(
            "the required features are not sorted, or one is there twice",
        ));
    }
    let missing: Vec<String> = envelope
        .required_features
        .into_iter()
        .filter(|f| !FEATURES.contains(&f.as_str()))
        .collect();
    if !missing.is_empty() {
        return Err(TaskError::Features(missing));
    }
    Ok(Opened {
        protocol: envelope.protocol,
        kind: envelope.kind,
        term: envelope.term,
        traceparent: envelope.traceparent,
        body: envelope.body,
    })
}
