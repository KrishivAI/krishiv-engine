// SPDX-License-Identifier: Apache-2.0
//! The records of the coordinator's log that release 0.4 writes: kinds 100,
//! 102 and 103.

use prost::Message as _;

use super::{STORED_KINDS, Supported, TaskError, open, proto};

/// The longest `binary_version` of a [`Record::TermStart`], in bytes. The
/// length test of an unfinished first start (`krishiv-metadata`) depends on
/// it, so it is part of the format.
pub const MAX_BINARY_VERSION: usize = 32;

/// The largest stored record: an entry of the log holds at most 1 MB.
const MAX_RECORD: usize = 1024 * 1024;

const CLUSTER_VERSION: u32 = 100;
const TERM_START: u32 = 102;
const CLUSTER_ORIGIN: u32 = 103;

/// One start of one coordinator process, so that a coordinator that was
/// started again is not taken for its earlier self.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MemberId {
    /// The node id in the Raft group, from 1.
    pub node_id: u64,
    /// The process start number: 64 random bits, never 0.
    pub process_start: u64,
}

/// A record of the coordinator's log.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Record {
    /// Kind 100: the protocol version in which the cluster writes from here
    /// on.
    ClusterVersion {
        /// The version.
        protocol: u32,
    },
    /// Kind 102: the first record of a leader. Its term is the envelope's.
    TermStart {
        /// The leader.
        member: MemberId,
        /// The version of its binary, 1 to [`MAX_BINARY_VERSION`] bytes.
        binary_version: String,
    },
    /// Kind 103: the cluster was created new. The other origin, a restored
    /// cluster, does not exist in this release.
    ClusterOrigin {
        /// The cluster's id, a UUID.
        cluster_id: [u8; 16],
        /// 1 for a new cluster; a restore raises it.
        incarnation: u64,
    },
}

impl Record {
    /// The number of the kind in the envelope.
    #[must_use]
    pub const fn kind(&self) -> u32 {
        match self {
            Self::ClusterVersion { .. } => CLUSTER_VERSION,
            Self::TermStart { .. } => TERM_START,
            Self::ClusterOrigin { .. } => CLUSTER_ORIGIN,
        }
    }

    /// The first rule of the format that the record breaks.
    fn problem(&self) -> Option<&'static str> {
        match self {
            Self::ClusterVersion { protocol: 0 } => Some("the active protocol version is 0"),
            Self::TermStart { member, .. } if member.node_id == 0 => Some("the node id is 0"),
            Self::TermStart { member, .. } if member.process_start == 0 => {
                Some("the process start number is 0")
            }
            Self::TermStart { binary_version, .. }
                if binary_version.is_empty() || binary_version.len() > MAX_BINARY_VERSION =>
            {
                Some("the binary version is not 1 to 32 bytes long")
            }
            Self::ClusterOrigin { cluster_id, .. } if *cluster_id == [0; 16] => {
                Some("the cluster id is zero")
            }
            Self::ClusterOrigin { incarnation: 0, .. } => Some("the incarnation is 0"),
            _ => None,
        }
    }
}

/// A record and the term of its envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRecord {
    /// The term of the leader that wrote it.
    pub term: u64,
    /// The record.
    pub record: Record,
}

/// Writes a record in protocol version `protocol`, inside its envelope.
///
/// # Errors
/// [`TaskError::Invalid`] when a field breaks a rule of the format, or the
/// term is 0. [`TaskError::Protocol`] for a version that this code cannot
/// write, as the envelope's or as the active one.
pub fn encode_record(record: &Record, protocol: u32, term: u64) -> Result<Vec<u8>, TaskError> {
    let supported = super::SUPPORTED;
    if !supported.contains(protocol) {
        return Err(TaskError::Protocol {
            found: protocol,
            supported,
        });
    }
    if term == 0 {
        return Err(TaskError::Invalid("the term is 0".to_owned()));
    }
    if let Some(problem) = record.problem() {
        return Err(TaskError::Invalid(problem.to_owned()));
    }
    if let Record::ClusterVersion { protocol: active } = record
        && !supported.contains(*active)
    {
        return Err(TaskError::Protocol {
            found: *active,
            supported,
        });
    }
    let body = match record {
        Record::ClusterVersion { protocol } => proto::ClusterVersion {
            protocol: *protocol,
        }
        .encode_to_vec(),
        Record::TermStart {
            member,
            binary_version,
        } => proto::TermStart {
            term,
            member: Some(proto::MemberId {
                node_id: member.node_id,
                process_start: member.process_start,
            }),
            binary_version: binary_version.clone(),
        }
        .encode_to_vec(),
        Record::ClusterOrigin {
            cluster_id,
            incarnation,
        } => proto::ClusterOrigin {
            how: proto::cluster_origin::How::CreatedNew.into(),
            cluster_id: cluster_id.to_vec(),
            incarnation: *incarnation,
        }
        .encode_to_vec(),
    };
    Ok(proto::Envelope {
        protocol,
        kind: record.kind(),
        required_features: Vec::new(),
        term,
        traceparent: String::new(),
        body,
    }
    .encode_to_vec())
}

/// Reads a record of the log.
///
/// # Errors
/// [`TaskError`]; see [`open`](super::open) for the order of the checks. A
/// message that is not a stored record is corrupt here, a stored kind that
/// this release does not have is [`TaskError::Kind`]. An active protocol
/// version outside `supported` is [`TaskError::Protocol`].
pub fn decode_record(bytes: &[u8], supported: Supported) -> Result<StoredRecord, TaskError> {
    let known = |kind| matches!(kind, CLUSTER_VERSION | TERM_START | CLUSTER_ORIGIN);
    let opened = open(bytes, MAX_RECORD, supported, known).map_err(|e| match e {
        TaskError::Kind(kind) if !STORED_KINDS.contains(&kind) => {
            TaskError::corrupt(format!("the kind {kind} is a message, not a stored record"))
        }
        e => e,
    })?;
    if opened.term == 0 {
        return Err(TaskError::corrupt("the record has no term"));
    }
    let record = match opened.kind {
        CLUSTER_VERSION => {
            let body: proto::ClusterVersion = body(&opened.body)?;
            if body.protocol != 0 && !supported.contains(body.protocol) {
                return Err(TaskError::Protocol {
                    found: body.protocol,
                    supported,
                });
            }
            Record::ClusterVersion {
                protocol: body.protocol,
            }
        }
        TERM_START => {
            let body: proto::TermStart = body(&opened.body)?;
            if body.term != opened.term {
                return Err(TaskError::corrupt(format!(
                    "the envelope has term {}, its TermStart {}",
                    opened.term, body.term
                )));
            }
            let member = body
                .member
                .ok_or_else(|| TaskError::corrupt("the TermStart has no member"))?;
            Record::TermStart {
                member: MemberId {
                    node_id: member.node_id,
                    process_start: member.process_start,
                },
                binary_version: body.binary_version,
            }
        }
        CLUSTER_ORIGIN => {
            let body: proto::ClusterOrigin = body(&opened.body)?;
            if body.how != i32::from(proto::cluster_origin::How::CreatedNew) {
                return Err(TaskError::corrupt(format!(
                    "the origin {} of the cluster is not known",
                    body.how
                )));
            }
            Record::ClusterOrigin {
                cluster_id: body
                    .cluster_id
                    .try_into()
                    .map_err(|_| TaskError::corrupt("the cluster id is not 16 bytes long"))?,
                incarnation: body.incarnation,
            }
        }
        kind => return Err(TaskError::Kind(kind)),
    };
    match record.problem() {
        Some(problem) => Err(TaskError::corrupt(problem)),
        None => Ok(StoredRecord {
            term: opened.term,
            record,
        }),
    }
}

fn body<M: prost::Message + Default>(bytes: &[u8]) -> Result<M, TaskError> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the bodies are flat messages, so the nesting depth is constant"
    )]
    M::decode(bytes).map_err(|e| TaskError::corrupt(format!("the body is not protobuf: {e}")))
}
