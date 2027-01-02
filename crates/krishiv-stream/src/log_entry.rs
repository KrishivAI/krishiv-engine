// SPDX-License-Identifier: Apache-2.0
//! An entry of the checkpoint log, `log/<n>.json` (writer-token design §3): the one sequence that
//! orders the starts and checkpoints of all runs on a checkpoint location. Entries are numbered
//! from 0 without gaps and created if absent, so of two runs that want the same slot one loses and
//! knows it. The name carries neither the kind nor the epoch: two runs would then create different
//! names for one slot.
//!
//! The header ([`EntryHeader`]) has a checksum of its own ([`checkpoint_file`]), so an entry with a
//! damaged body still says what it was. It also carries the highest token, generation and epoch of
//! the whole log up to it, so a start reads the newest entry's header and no older one.

use krishiv_types::stream::EpochId;
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, RawFile, WriterId};
use crate::manifest::Manifest;

/// The newest format version of a log entry this build writes ([`EntryKind::format_version`]); it
/// reads this one and the one before.
pub const LOG_ENTRY_FORMAT_VERSION: u16 = 2;
/// The oldest format version of a log entry this build reads.
pub const LOG_ENTRY_MIN_FORMAT_VERSION: u16 = 1;

/// The directory of the entries under the checkpoint location.
pub const LOG_DIR: &str = "log";

/// Digits of an entry's number in its name: every `u64`, so names sort as numbers do.
const DIGITS: usize = 20;

/// The path of entry `slot`.
#[must_use]
pub fn entry_path(slot: u64) -> String {
    format!("{LOG_DIR}/{slot:0DIGITS$}.json")
}

/// The number of the entry named `name` (a name in [`LOG_DIR`]); `None` for any other file.
#[must_use]
pub fn entry_slot(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".json")?;
    (digits.len() == DIGITS && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

/// What an entry records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    /// A run started.
    Start,
    /// A checkpoint epoch was committed; the body is its manifest.
    Checkpoint,
    /// An operator shut out every run before it.
    Fence,
    /// An operator closed the location.
    Sealed,
}

impl EntryKind {
    const ALL: [Self; 4] = [Self::Start, Self::Checkpoint, Self::Fence, Self::Sealed];

    /// The kind's name in the header.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Checkpoint => "checkpoint",
            Self::Fence => "fence",
            Self::Sealed => "sealed",
        }
    }

    /// The format version this build writes for the kind: the lowest one that can hold it. A fence
    /// or a seal of a newer build then stays readable for the build it stops.
    #[must_use]
    pub fn format_version(self) -> u16 {
        match self {
            Self::Start | Self::Checkpoint => LOG_ENTRY_FORMAT_VERSION,
            Self::Fence | Self::Sealed => LOG_ENTRY_MIN_FORMAT_VERSION,
        }
    }
}

/// The highest number of transactional ids a start may have built for one Kafka sink and target
/// (`P4-kafka-transactions` §3). Carried by every entry, also for a sink the plan no longer has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxnIds {
    /// The sink's id.
    pub sink: String,
    /// The Kafka cluster's id.
    pub cluster: String,
    /// The progress topic.
    pub topic: String,
    /// The highest number of ids.
    pub ids: u32,
}

/// The header fields of an entry after the common ones. Each is always written, `null` for none:
/// the header is frozen, so a reader can tell "none" from a field that was never there.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct EntryHeader {
    /// The writer's token.
    pub token: Option<u64>,
    /// The writer's generation; none for a fence and a seal.
    pub generation: Option<u32>,
    /// A checkpoint's epoch.
    pub epoch: Option<u64>,
    /// The highest token up to and including this entry.
    pub max_token: Option<u64>,
    /// The highest generation up to and including this entry.
    pub max_generation: Option<u32>,
    /// The highest checkpoint epoch up to and including this entry.
    pub max_epoch: Option<u64>,
    /// The slot of the last start that named the checkpoint to restore.
    pub rollback_slot: Option<u64>,
    /// That checkpoint's epoch.
    pub rollback_epoch: Option<u64>,
    /// That start's token.
    pub rollback_token: Option<u64>,
    /// See [`TxnIds`].
    pub txn_ids: Vec<TxnIds>,
    /// The epoch bound rebuilt by an operator's fence over an unreadable header.
    pub rebuilt_epoch: Option<u64>,
    /// That fence's slot.
    pub rebuilt_slot: Option<u64>,
}

impl EntryHeader {
    /// The header of a start of `generation` after the entry `prev` (none: the first entry).
    #[must_use]
    pub fn start(prev: Option<&Self>, token: Option<u64>, generation: u32) -> Self {
        Self::after(prev, token, Some(generation), None)
    }

    /// The header of the checkpoint of `epoch` after the entry `prev`.
    #[must_use]
    pub fn checkpoint(prev: &Self, token: Option<u64>, generation: u32, epoch: EpochId) -> Self {
        Self::after(Some(prev), token, Some(generation), Some(epoch.0))
    }

    /// The header of an operator's fence or seal after the entry `prev` (none: the first entry).
    #[must_use]
    pub fn operator(prev: Option<&Self>, token: u64) -> Self {
        Self::after(prev, Some(token), None, None)
    }

    /// This header with the rollback a start that names its checkpoint sets.
    #[must_use]
    pub fn with_rollback(self, slot: u64, epoch: u64, token: u64) -> Self {
        Self {
            rollback_slot: Some(slot),
            rollback_epoch: Some(epoch),
            rollback_token: Some(token),
            ..self
        }
    }

    /// This header with the bound an operator's fence at `slot` rebuilt after an unreadable entry.
    #[must_use]
    pub fn with_rebuilt(self, slot: u64, epoch: Option<u64>) -> Self {
        Self {
            rebuilt_slot: Some(slot),
            rebuilt_epoch: epoch,
            ..self
        }
    }

    /// Copies what every entry carries forward and raises the three maxima.
    fn after(
        prev: Option<&Self>,
        token: Option<u64>,
        generation: Option<u32>,
        epoch: Option<u64>,
    ) -> Self {
        let prev = prev.cloned().unwrap_or_default();
        // `None` sorts below every value.
        Self {
            max_token: prev.max_token.max(token),
            max_generation: prev.max_generation.max(generation),
            max_epoch: prev.max_epoch.max(epoch),
            token,
            generation,
            epoch,
            ..prev
        }
    }

    /// Whether no checkpoint of the epoch `limit` or a later one is below this entry: the epochs of
    /// the checkpoints rise with their slots.
    pub(crate) fn is_last_from(&self, limit: u64) -> bool {
        self.epoch.is_some_and(|e| e <= limit)
            || (self.max_epoch.max(self.rebuilt_epoch)).is_none_or(|e| e < limit)
    }

    /// Whether the fields fit `kind` and each other.
    fn check(&self, kind: EntryKind) -> Result<(), &'static str> {
        let run = matches!(kind, EntryKind::Start | EntryKind::Checkpoint);
        if self.generation.is_some() != run {
            return Err("`generation` does not fit the kind");
        }
        if self.epoch.is_some() != (kind == EntryKind::Checkpoint) {
            return Err("`epoch` does not fit the kind");
        }
        if self.max_token < self.token
            || self.max_generation < self.generation
            || self.max_epoch < self.epoch
        {
            return Err("a maximum is below the entry's own value");
        }
        if !run && self.token.is_none() {
            return Err("a fence or a seal without a token");
        }
        let rollback = self.rollback_slot.is_some();
        if self.rollback_epoch.is_some() != rollback || self.rollback_token.is_some() != rollback {
            return Err("the `rollback_*` fields are not all set or all empty");
        }
        if self.rebuilt_epoch.is_some() && self.rebuilt_slot.is_none() {
            return Err("`rebuilt_epoch` without `rebuilt_slot`");
        }
        Ok(())
    }
}

/// The body of a start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartBody {
    /// The id the caller gave this deployment.
    pub update_id: Option<String>,
    /// The epoch of the checkpoint the caller expects to restore.
    pub expected_checkpoint: Option<u64>,
    /// The [checkpoint level](crate::checkpoint_level) this build writes.
    #[serde(default = "crate::checkpoint_level::first_level")]
    pub checkpoint_level: u16,
}

/// The body of a fence or a seal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorBody {
    /// The id the operator gave.
    pub update_id: Option<String>,
}

/// An entry's body.
#[derive(Debug, Clone, PartialEq)]
pub enum EntryBody {
    /// Of a [`EntryKind::Start`].
    Start(StartBody),
    /// Of a [`EntryKind::Checkpoint`].
    Checkpoint(Box<Manifest>),
    /// Of a [`EntryKind::Fence`].
    Fence(OperatorBody),
    /// Of a [`EntryKind::Sealed`].
    Sealed(OperatorBody),
}

impl EntryBody {
    /// The kind of entry this body belongs to.
    #[must_use]
    pub fn kind(&self) -> EntryKind {
        match self {
            Self::Start(_) => EntryKind::Start,
            Self::Checkpoint(_) => EntryKind::Checkpoint,
            Self::Fence(_) => EntryKind::Fence,
            Self::Sealed(_) => EntryKind::Sealed,
        }
    }
}

/// An entry whose header is good.
#[derive(Debug, Clone, PartialEq)]
pub struct LogEntry {
    /// The entry's kind.
    pub kind: EntryKind,
    /// The format version it was written in.
    pub format_version: u16,
    /// The writer's id.
    pub writer: WriterId,
    /// The header's own fields.
    pub header: EntryHeader,
    /// The body, or why it cannot be used: damaged ([`CheckpointFileError::is_corrupt`]) or
    /// intact and not readable by this build.
    pub body: Result<EntryBody, CheckpointFileError>,
}

/// Encodes an entry.
///
/// # Errors
/// [`CheckpointFileError::Body`] when the header does not fit the body (a bug in the caller) or
/// the body cannot be serialized.
pub fn encode_entry(
    header: &EntryHeader,
    body: &EntryBody,
    writer: WriterId,
) -> Result<Vec<u8>, CheckpointFileError> {
    let kind = body.kind();
    let name = kind.as_str();
    header.check(kind).map_err(|m| misfit(name, m))?;
    let version = kind.format_version();
    match body {
        EntryBody::Start(b) => checkpoint_file::encode_with(name, version, writer, header, b),
        EntryBody::Checkpoint(m) => {
            check_manifest(header, m)?;
            checkpoint_file::encode_with(name, version, writer, header, &m.to_body(name)?)
        }
        EntryBody::Fence(b) | EntryBody::Sealed(b) => {
            checkpoint_file::encode_with(name, version, writer, header, b)
        }
    }
}

/// Reads an entry. A body that cannot be used is in [`LogEntry::body`]: the header still counts.
///
/// # Errors
/// [`CheckpointFileError::Header`] when the header is damaged;
/// [`CheckpointFileError::Version`] for a newer format, and [`CheckpointFileError::Kind`] or
/// [`CheckpointFileError::Body`] for a header this build cannot use, all hard errors.
pub fn decode_entry(bytes: &[u8]) -> Result<LogEntry, CheckpointFileError> {
    const ENTRY: &str = "log entry";
    let file = RawFile::open(bytes)?;
    let kind = EntryKind::ALL
        .into_iter()
        .find(|k| k.as_str() == file.kind());
    let name = kind.map_or(ENTRY, EntryKind::as_str);
    let versions = LOG_ENTRY_MIN_FORMAT_VERSION..=LOG_ENTRY_FORMAT_VERSION;
    // A kind added later comes with a newer version: report that one first.
    file.check_version(name, &versions)?;
    let kind = kind.ok_or_else(|| CheckpointFileError::Kind {
        expected: ENTRY,
        found: file.kind().to_owned(),
    })?;
    let header: EntryHeader = file.fields(name)?;
    header.check(kind).map_err(|m| misfit(name, m))?;
    let body = file.body(name).and_then(|body| {
        Ok(match kind {
            EntryKind::Start => EntryBody::Start(checkpoint_file::parse(name, body)?),
            EntryKind::Checkpoint => {
                let manifest = Manifest::from_body(name, body)?;
                check_manifest(&header, &manifest)?;
                EntryBody::Checkpoint(Box::new(manifest))
            }
            EntryKind::Fence => EntryBody::Fence(checkpoint_file::parse(name, body)?),
            EntryKind::Sealed => EntryBody::Sealed(checkpoint_file::parse(name, body)?),
        })
    });
    Ok(LogEntry {
        kind,
        format_version: file.format_version(),
        writer: file.writer(),
        header,
        body,
    })
}

/// The manifest is the one its header names.
fn check_manifest(header: &EntryHeader, manifest: &Manifest) -> Result<(), CheckpointFileError> {
    if header.epoch == Some(manifest.epoch.0) && header.generation == Some(manifest.generation) {
        return Ok(());
    }
    Err(misfit(
        EntryKind::Checkpoint.as_str(),
        "the manifest's epoch or generation is not the header's",
    ))
}

fn misfit(kind: &'static str, message: &str) -> CheckpointFileError {
    CheckpointFileError::Body {
        kind,
        message: message.to_owned(),
        written_by: None,
    }
}

#[cfg(test)]
mod tests;
