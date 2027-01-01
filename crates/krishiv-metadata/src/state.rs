// SPDX-License-Identifier: Apache-2.0
//! What the log says, entry by entry: the strict rules for a log that only
//! release 0.4 has written.
//!
//! 0.4 has one member and writes only at a start, so it never stores an
//! entry that is not accepted. Here such an entry is damage. 0.5 has other
//! rules for a log that it has written to: there `mark` has version 2.

use krishiv_plan_codec::task::{MemberId, Record, Supported, TaskError, decode_record};

use crate::NODE_ID;
use crate::entry::{Batch, Campaign, Entry, Membership, Payload, PayloadError};

/// What the entries read so far say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct State {
    /// The id of the member's volume, from entry 0.
    pub volume_id: [u8; 16],
    /// The cluster's id and incarnation, once there is a batch.
    pub origin: Option<([u8; 16], u64)>,
    /// The protocol version in which records are written, once there is a
    /// batch.
    pub protocol: Option<u32>,
    /// The number of the next batch.
    pub next_at: u64,
    /// The last campaign: its term and member.
    pub leader: Option<(u64, MemberId)>,
    /// Whether the last campaign has its `TermStart` already.
    started: bool,
}

/// Why an entry is not accepted.
#[derive(Debug)]
pub(crate) enum Rejected {
    Damaged(String),
    Newer(String),
}

fn damaged<T>(what: impl Into<String>) -> Result<T, Rejected> {
    Err(Rejected::Damaged(what.into()))
}

fn newer<T>(what: impl Into<String>) -> Result<T, Rejected> {
    Err(Rejected::Newer(what.into()))
}

impl From<PayloadError> for Rejected {
    fn from(e: PayloadError) -> Self {
        match e {
            PayloadError::Damaged(what) => Self::Damaged(what),
            PayloadError::Unknown => Self::Newer(e.to_string()),
        }
    }
}

impl From<TaskError> for Rejected {
    fn from(e: TaskError) -> Self {
        if e.is_other_release() {
            Self::Newer(e.to_string())
        } else {
            Self::Damaged(e.to_string())
        }
    }
}

impl State {
    /// The state after entry 0.
    pub(crate) fn first(entry: &Entry) -> Result<Self, Rejected> {
        let Payload::Membership(membership) = &entry.payload else {
            return damaged("entry 0 is not the membership");
        };
        if entry.index != 0 || entry.term != 0 {
            return damaged("the first entry does not have index 0 and term 0");
        }
        Ok(Self {
            volume_id: only_member(membership)?,
            origin: None,
            protocol: None,
            next_at: 1,
            leader: None,
            started: false,
        })
    }

    /// Takes the next entry. The caller has checked its index, and that its
    /// term is not lower than the one before.
    pub(crate) fn apply(&mut self, entry: &Entry, supported: Supported) -> Result<(), Rejected> {
        match &entry.payload {
            Payload::Blank => newer("a blank entry, which only a replicated log has"),
            Payload::Membership(_) => newer("a change of the members"),
            Payload::Campaign(campaign) => self.campaign(entry.term, campaign),
            Payload::Batch(batch) => self.batch(entry.term, batch, supported),
        }
    }

    fn campaign(&mut self, term: u64, campaign: &Campaign) -> Result<(), Rejected> {
        if campaign.member.node_id != NODE_ID {
            return newer(format!("a campaign of node {}", campaign.member.node_id));
        }
        if campaign.member.process_start == 0 {
            return damaged("the campaign has no process start number");
        }
        if campaign.term != term {
            return damaged(format!(
                "the entry has term {term}, its campaign {}",
                campaign.term
            ));
        }
        if self.leader.is_some_and(|(last, _)| term <= last) || term == 0 {
            return damaged(format!("a second campaign in term {term}"));
        }
        if campaign.next_at != self.next_at {
            return damaged(format!(
                "the campaign says that batch {} is next, it is {}",
                campaign.next_at, self.next_at
            ));
        }
        self.leader = Some((term, campaign.member));
        self.started = false;
        Ok(())
    }

    fn batch(&mut self, term: u64, batch: &Batch, supported: Supported) -> Result<(), Rejected> {
        if batch.term != term {
            return damaged(format!(
                "the entry has term {term}, its batch {}",
                batch.term
            ));
        }
        let Some((_, member)) = self.leader.filter(|(leads, _)| *leads == term) else {
            return damaged(format!("a batch in term {term}, which has no campaign"));
        };
        if batch.at != self.next_at {
            return damaged(format!(
                "the batch has number {}, the next is {}",
                batch.at, self.next_at
            ));
        }
        if batch.records.is_empty() {
            return damaged("the batch has no records");
        }
        let mut after = self.clone();
        for (position, bytes) in batch.records.iter().enumerate() {
            let stored = decode_record(bytes, supported)?;
            if stored.term != term {
                return damaged(format!(
                    "the batch has term {term}, a record in it {}",
                    stored.term
                ));
            }
            after.record(&stored.record, position, member)?;
        }
        if !after.started {
            return damaged("the first batch of a term does not begin with its TermStart");
        }
        if after.origin.is_none() || after.protocol.is_none() {
            return damaged("the first batch does not have the cluster's id and version");
        }
        let Some(next_at) = after.next_at.checked_add(1) else {
            return damaged("the batches have no numbers left");
        };
        after.next_at = next_at;
        *self = after;
        Ok(())
    }

    fn record(
        &mut self,
        record: &Record,
        position: usize,
        leader: MemberId,
    ) -> Result<(), Rejected> {
        match record {
            Record::TermStart { member, .. } => {
                if self.started || position != 0 {
                    return damaged("a TermStart that is not the first record of its term");
                }
                if *member != leader {
                    return damaged("the TermStart is of another process than the campaign");
                }
                self.started = true;
            }
            Record::ClusterVersion { protocol } => {
                if self.protocol.is_some_and(|active| *protocol <= active) {
                    return damaged("the active protocol version does not rise");
                }
                self.protocol = Some(*protocol);
            }
            Record::ClusterOrigin {
                cluster_id,
                incarnation,
            } => {
                if self.origin.is_some() {
                    return damaged("a second origin of the cluster");
                }
                self.origin = Some((*cluster_id, *incarnation));
            }
            other => return newer(format!("a record of kind {}", other.kind())),
        }
        Ok(())
    }
}

/// The volume id of node 1, when it is the only member.
fn only_member(membership: &Membership) -> Result<[u8; 16], Rejected> {
    if membership.configs.is_empty() || membership.nodes.is_empty() {
        return damaged("the membership has no members");
    }
    let voters = membership.configs == [vec![NODE_ID]];
    match membership.nodes.as_slice() {
        [node] if voters && node.id == NODE_ID && node.address.is_empty() => Ok(node.volume_id),
        _ => newer("members other than the single node 1"),
    }
}
