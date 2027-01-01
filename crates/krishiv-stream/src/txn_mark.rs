// SPDX-License-Identifier: Apache-2.0
//! The progress marks of a sink that commits inside `prepare` (design `P4-kafka-transactions.md`
//! §3): each sink task writes one mark in the same transaction as its rows, so a committed mark
//! says exactly which epochs' rows are committed. This module holds the mark's key and value and
//! the rules a start applies to the marks it reads; it does no I/O.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_types::stream::{EpochId, QueryId, RecordId, SinkId};
use serde::{Deserialize, Serialize};

/// The mark format version this build writes.
pub const MARK_FORMAT_VERSION: u16 = 1;

/// One sink task of one query: the owner of a transactional id and of one mark.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MarkKey {
    /// The query.
    pub query_id: QueryId,
    /// The sink inside the query.
    pub sink_id: SinkId,
    /// The sink task's number, from 0.
    pub task: u32,
}

/// The last epoch a sink task committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressMark {
    /// Whose mark it is.
    pub key: MarkKey,
    /// The newest epoch whose rows are committed.
    pub epoch: EpochId,
    /// The id of that epoch's record, which tells it from another record of the same number.
    pub record_id: RecordId,
    /// The generation that wrote the mark.
    pub generation: u32,
    /// How many tasks the sink had.
    pub parallelism: u32,
}

/// A mark (or its key) that cannot be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MarkError {
    /// Not a mark at all.
    #[error("the progress mark is not readable: {0}")]
    Malformed(String),
    /// Written by a newer version.
    #[error(
        "the progress mark has format version {found}; this version reads up to {MARK_FORMAT_VERSION}"
    )]
    Version {
        /// The version found.
        found: u16,
    },
    /// The value names another task than its key.
    #[error("the progress mark under key {key} names {found}")]
    OtherKey {
        /// The key it was stored under.
        key: String,
        /// The key its value names.
        found: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkJson {
    v: u16,
    query_id: String,
    sink_id: String,
    task: u32,
    epoch: u64,
    record_id: String,
    generation: u32,
    parallelism: u32,
}

/// The part of a mark every version keeps, read first so a newer mark is named as such.
#[derive(Debug, Deserialize)]
struct MarkVersion {
    v: u16,
    #[serde(default)]
    task: u32,
}

impl MarkKey {
    /// The transactional id of the task: `krishiv-<query id>-<sink id>-<task>`.
    #[must_use]
    pub fn transactional_id(&self) -> String {
        format!("krishiv-{self}")
    }

    /// The key's bytes in the progress topic.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }

    /// Reads a key's bytes. A query id has a fixed length and a task number no `-`, so the sink id
    /// between them may hold `-`.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(bytes).ok()?;
        let (query, rest) = text.split_at_checked(uuid::fmt::Hyphenated::LENGTH)?;
        let (sink, task) = rest.strip_prefix('-')?.rsplit_once('-')?;
        let key = Self {
            query_id: QueryId(uuid::Uuid::try_parse(query).ok()?.as_u128()),
            sink_id: SinkId::parse(sink)?,
            task: task.parse().ok()?,
        };
        // One spelling only: `07` or an upper-case id is not a key this build writes.
        (key.to_string() == text).then_some(key)
    }
}

impl std::fmt::Display for MarkKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}-{}", self.query_id, self.sink_id, self.task)
    }
}

impl ProgressMark {
    /// The mark's value.
    ///
    /// # Errors
    /// The value could not be serialized.
    pub fn encode(&self) -> Result<Vec<u8>, MarkError> {
        serde_json::to_vec(&MarkJson {
            v: MARK_FORMAT_VERSION,
            query_id: self.key.query_id.to_string(),
            sink_id: self.key.sink_id.to_string(),
            task: self.key.task,
            epoch: self.epoch.0,
            record_id: self.record_id.to_string(),
            generation: self.generation,
            parallelism: self.parallelism,
        })
        .map_err(|e| MarkError::Malformed(e.to_string()))
    }

    /// Reads a value stored without its key, as a manifest does: the task is the value's own.
    ///
    /// # Errors
    /// As [`Self::decode`].
    pub fn decode_any(
        query_id: QueryId,
        sink_id: &SinkId,
        bytes: &[u8],
    ) -> Result<Self, MarkError> {
        let version: MarkVersion =
            serde_json::from_slice(bytes).map_err(|e| MarkError::Malformed(e.to_string()))?;
        let key = MarkKey {
            query_id,
            sink_id: sink_id.clone(),
            task: version.task,
        };
        Self::decode(&key, bytes)
    }

    /// Reads the value stored under `key`.
    ///
    /// # Errors
    /// Not a mark, a mark of a newer version, or a mark of another task.
    pub fn decode(key: &MarkKey, bytes: &[u8]) -> Result<Self, MarkError> {
        let malformed = |e: serde_json::Error| MarkError::Malformed(e.to_string());
        let version: MarkVersion = serde_json::from_slice(bytes).map_err(malformed)?;
        if version.v != MARK_FORMAT_VERSION {
            return Err(MarkError::Version { found: version.v });
        }
        let json: MarkJson = serde_json::from_slice(bytes).map_err(malformed)?;
        let found = format!("{}-{}-{}", json.query_id, json.sink_id, json.task);
        if found != key.to_string() {
            return Err(MarkError::OtherKey {
                key: key.to_string(),
                found,
            });
        }
        let record_id = RecordId::parse(&json.record_id)
            .ok_or_else(|| MarkError::Malformed(format!("record id {:?}", json.record_id)))?;
        if json.task >= json.parallelism {
            return Err(MarkError::Malformed(format!(
                "task {} of {} tasks",
                json.task, json.parallelism
            )));
        }
        Ok(Self {
            key: key.clone(),
            epoch: EpochId(json.epoch),
            record_id,
            generation: json.generation,
            parallelism: json.parallelism,
        })
    }
}

/// What a start knows when it reads the marks.
#[derive(Debug, Clone)]
pub struct MarkView<'a> {
    /// The newest manifest's epoch (M), if there is a manifest.
    pub restored: Option<EpochId>,
    /// The records above M that run again, with their ids; the last one is L.
    pub recorded: &'a BTreeMap<EpochId, RecordId>,
    /// The other epochs above M that have a file: their run was rolled back, or their record is on
    /// no chain from M. A mark of one is refused, since its rows are committed and its epoch does
    /// not run again.
    pub left_out: &'a BTreeSet<EpochId>,
    /// This start's generation.
    pub generation: u32,
    /// How many task numbers this start fenced.
    pub fenced: u32,
}

/// What one mark means for the start (§3, recovery step 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkVerdict {
    /// The mark is covered by the manifest: the task replays every recorded epoch.
    Covered,
    /// The task's rows through this epoch are committed: it drops them when they are replayed.
    DropThrough(EpochId),
    /// The task number is above those fenced: fence it too, then read the marks again.
    FenceAndReadAgain,
    /// The epoch has no record: list the records again and ask [`MarkView::relisted`].
    ListAgain,
    /// Another start is running or has just run: this attempt fails and may be retried.
    Superseded,
    /// The start is refused.
    Refused(MarkRefusal),
}

/// Why a mark refuses the start. Committed rows are not covered by a record that can be replayed,
/// so going on would write them twice or lose others.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MarkRefusal {
    /// The epoch has no record.
    #[error("task {task} committed epoch {epoch}, but the checkpoint has no record of that epoch")]
    NoRecord {
        /// The sink task.
        task: u32,
        /// The committed epoch.
        epoch: u64,
    },
    /// The epoch's record is another one.
    #[error(
        "task {task} committed epoch {epoch} from another record of that epoch than the \
         checkpoint holds"
    )]
    OtherRecord {
        /// The sink task.
        task: u32,
        /// The committed epoch.
        epoch: u64,
    },
    /// The epoch has a record, but this start does not run it again: its run was rolled back, or
    /// the record is on no chain from the checkpoint.
    #[error(
        "task {task} committed epoch {epoch}, which this start does not run again: its rows are in \
         the output and cannot be taken back"
    )]
    NotReplayed {
        /// The sink task.
        task: u32,
        /// The committed epoch.
        epoch: u64,
    },
    /// The manifest names a mark that is gone.
    #[error(
        "the progress mark of task {task} is lost or older than checkpoint {checkpoint} (it had \
         committed epoch {epoch}), and epochs above the checkpoint are recorded"
    )]
    Lost {
        /// The sink task.
        task: u32,
        /// The epoch the manifest's mark names.
        epoch: u64,
        /// The manifest's epoch.
        checkpoint: u64,
    },
}

impl MarkView<'_> {
    /// Judges one mark read up to the topic's end after the fencing.
    #[must_use]
    pub fn judge(&self, mark: &ProgressMark) -> MarkVerdict {
        if mark.key.task >= self.fenced {
            return MarkVerdict::FenceAndReadAgain;
        }
        if self.restored.is_some_and(|m| mark.epoch <= m) {
            return MarkVerdict::Covered;
        }
        if self.left_out.contains(&mark.epoch) {
            return MarkVerdict::Refused(MarkRefusal::NotReplayed {
                task: mark.key.task,
                epoch: mark.epoch.0,
            });
        }
        let Some(recorded) = self.recorded.get(&mark.epoch) else {
            return MarkVerdict::ListAgain;
        };
        if *recorded != mark.record_id {
            return MarkVerdict::Refused(MarkRefusal::OtherRecord {
                task: mark.key.task,
                epoch: mark.epoch.0,
            });
        }
        if mark.generation > self.generation {
            return MarkVerdict::Superseded;
        }
        MarkVerdict::DropThrough(mark.epoch)
    }

    /// Judges a mark whose epoch had no record, after listing the records again: a record that
    /// appeared since was written by another run.
    #[must_use]
    pub fn relisted(mark: &ProgressMark, record_found: bool) -> MarkVerdict {
        if record_found {
            MarkVerdict::Superseded
        } else {
            MarkVerdict::Refused(MarkRefusal::NoRecord {
                task: mark.key.task,
                epoch: mark.epoch.0,
            })
        }
    }

    /// Whether a mark the manifest names is lost: missing from the topic, or older there. That is
    /// refused only when a record above the manifest exists, whose rows may be committed.
    ///
    /// # Errors
    /// [`MarkRefusal::Lost`].
    pub fn check_lost(
        &self,
        in_manifest: &ProgressMark,
        read: Option<&ProgressMark>,
    ) -> Result<(), MarkRefusal> {
        let lost = read.is_none_or(|mark| mark.epoch < in_manifest.epoch);
        match self.restored {
            Some(checkpoint) if lost && !self.recorded.is_empty() => Err(MarkRefusal::Lost {
                task: in_manifest.key.task,
                epoch: in_manifest.epoch.0,
                checkpoint: checkpoint.0,
            }),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
