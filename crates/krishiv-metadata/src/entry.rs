// SPDX-License-Identifier: Apache-2.0
//! The entries of the log: their payload (`krishiv.metadata.v1.LogEntry`)
//! and the frame around it.
//!
//! A frame is `u32` length of the payload, `u64` index, `u64` term, the
//! payload, and the `u64` checksum (XXH3-64) over all four. Numbers are
//! little-endian.
//!
//! The payload is read strictly: `prost` drops a field that it does not know
//! without a word, so the reader writes the message again and compares. This
//! is exact as long as every writer uses `prost`.

use prost::Message as _;
use twox_hash::XxHash3_64;

pub use krishiv_plan_codec::task::MemberId;

use crate::proto;

/// The largest payload.
pub const MAX_PAYLOAD: usize = 1024 * 1024;

/// The bytes of a frame before the payload.
const FRAME_HEAD: usize = 4 + 8 + 8;

/// The bytes that a frame adds to its payload.
pub const FRAME: usize = FRAME_HEAD + 8;

/// An entry of the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The position in the log, from 0.
    pub index: u64,
    /// The term of the leader that wrote it.
    pub term: u64,
    /// What it says.
    pub payload: Payload,
}

/// What an entry says.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Payload {
    /// Nothing. `openraft` writes one after an election, 0.4 never does.
    Blank,
    /// The members of the Raft group.
    Membership(Membership),
    /// A member says that it leads from here on.
    Campaign(Campaign),
    /// Records for the state machine.
    Batch(Batch),
}

/// The members of the Raft group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Membership {
    /// The voters. Two sets while a change is under way.
    pub configs: Vec<Vec<u64>>,
    /// All members.
    pub nodes: Vec<Node>,
}

/// A member of the Raft group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// Its id, from 1.
    pub id: u64,
    /// The id of its volume.
    pub volume_id: [u8; 16],
    /// Its address, or empty: then it is in the configuration.
    pub address: String,
}

/// A member says that it leads from here on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Campaign {
    /// The member.
    pub member: MemberId,
    /// The term in which it leads.
    pub term: u64,
    /// The number of the next batch.
    pub next_at: u64,
}

/// Records for the state machine, applied together or not at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    /// The term in which the leader made it.
    pub term: u64,
    /// Its number, from 1, without gaps over all terms.
    pub at: u64,
    /// 16 random bytes.
    pub id: [u8; 16],
    /// Envelopes (`krishiv.task.v1`), not read yet.
    pub records: Vec<Vec<u8>>,
}

impl Payload {
    /// The payload's bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        self.to_proto().encode_to_vec()
    }

    fn to_proto(&self) -> proto::LogEntry {
        use proto::log_entry::Payload as P;
        let payload = match self {
            Self::Blank => P::Blank(proto::Blank {}),
            Self::Membership(m) => P::Membership(proto::Membership {
                configs: m
                    .configs
                    .iter()
                    .map(|ids| proto::VoterSet {
                        node_ids: ids.clone(),
                    })
                    .collect(),
                nodes: m
                    .nodes
                    .iter()
                    .map(|n| proto::Node {
                        id: n.id,
                        volume_id: n.volume_id.to_vec(),
                        address: n.address.clone(),
                    })
                    .collect(),
            }),
            Self::Campaign(c) => P::Campaign(proto::Campaign {
                node_id: c.member.node_id,
                process_start: c.member.process_start,
                term: c.term,
                next_at: c.next_at,
            }),
            Self::Batch(b) => P::Batch(proto::Batch {
                term: b.term,
                at: b.at,
                id: b.id.to_vec(),
                records: b.records.clone(),
            }),
        };
        proto::LogEntry {
            payload: Some(payload),
        }
    }

    /// Reads a payload.
    ///
    /// # Errors
    /// What is wrong with it, for a person.
    pub fn decode(bytes: &[u8]) -> Result<Self, PayloadError> {
        use proto::log_entry::Payload as P;
        #[expect(
            clippy::disallowed_methods,
            reason = "the nesting depth of a log entry is constant"
        )]
        let message = proto::LogEntry::decode(bytes)
            .map_err(|e| PayloadError::Damaged(format!("the payload is not protobuf: {e}")))?;
        if message.encode_to_vec() != bytes {
            return Err(PayloadError::Unknown);
        }
        let id16 = |bytes: Vec<u8>, what: &str| {
            <[u8; 16]>::try_from(bytes)
                .map_err(|_| PayloadError::Damaged(format!("the {what} is not 16 bytes long")))
        };
        Ok(match message.payload.ok_or(PayloadError::Unknown)? {
            P::Blank(proto::Blank {}) => Self::Blank,
            P::Membership(m) => Self::Membership(Membership {
                configs: m.configs.into_iter().map(|c| c.node_ids).collect(),
                nodes: m
                    .nodes
                    .into_iter()
                    .map(|n| {
                        Ok(Node {
                            id: n.id,
                            volume_id: id16(n.volume_id, "volume id")?,
                            address: n.address,
                        })
                    })
                    .collect::<Result<_, PayloadError>>()?,
            }),
            P::Campaign(c) => Self::Campaign(Campaign {
                member: MemberId {
                    node_id: c.node_id,
                    process_start: c.process_start,
                },
                term: c.term,
                next_at: c.next_at,
            }),
            P::Batch(b) => Self::Batch(Batch {
                term: b.term,
                at: b.at,
                id: id16(b.id, "batch id")?,
                records: b.records,
            }),
        })
    }
}

/// Why a payload whose checksum is right cannot be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PayloadError {
    /// It breaks a rule of the format.
    #[error("{0}")]
    Damaged(String),
    /// It has a kind or a field that this release does not know.
    #[error("the payload has a kind or a field that is not known to this release")]
    Unknown,
}

/// The checksum of every file and frame.
pub(crate) fn checksum(bytes: &[u8]) -> u64 {
    XxHash3_64::oneshot(bytes)
}

/// The frame of an entry, or `None` when the payload is larger than
/// [`MAX_PAYLOAD`].
#[must_use]
pub fn encode_frame(entry: &Entry) -> Option<Vec<u8>> {
    let payload = entry.payload.encode();
    if payload.len() > MAX_PAYLOAD {
        return None;
    }
    let mut frame = Vec::with_capacity(payload.len() + FRAME);
    frame.extend(u32::try_from(payload.len()).ok()?.to_le_bytes());
    frame.extend(entry.index.to_le_bytes());
    frame.extend(entry.term.to_le_bytes());
    frame.extend(payload);
    frame.extend(checksum(&frame).to_le_bytes());
    Some(frame)
}

/// A frame whose checksum is right.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Frame<'a> {
    pub index: u64,
    pub term: u64,
    pub payload: &'a [u8],
}

impl Frame<'_> {
    /// The bytes that the frame takes.
    pub(crate) const fn size(&self) -> usize {
        self.payload.len() + FRAME
    }
}

/// The frame at the start of `bytes`, or `None` when there is none that
/// checks: too short, a length that cannot be, or a wrong checksum.
pub(crate) fn read_frame(bytes: &[u8]) -> Option<Frame<'_>> {
    let (length, rest) = bytes.split_first_chunk::<4>()?;
    let length = usize::try_from(u32::from_le_bytes(*length)).ok()?;
    if length == 0 || length > MAX_PAYLOAD {
        return None;
    }
    let (index, rest) = rest.split_first_chunk::<8>()?;
    let (term, rest) = rest.split_first_chunk::<8>()?;
    let (payload, rest) = rest.split_at_checked(length)?;
    let sum = rest.first_chunk::<8>()?;
    if checksum(bytes.get(..FRAME_HEAD + length)?) != u64::from_le_bytes(*sum) {
        return None;
    }
    Some(Frame {
        index: u64::from_le_bytes(*index),
        term: u64::from_le_bytes(*term),
        payload,
    })
}
