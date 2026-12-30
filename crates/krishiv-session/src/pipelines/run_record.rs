// SPDX-License-Identifier: Apache-2.0
//! What the catalog keeps of one pipeline run (design M4, section 7).
//!
//! A record is written when the run is accepted and replaced as it moves on. The terminal status is written only while
//! the record is still open, so a run that another writer ended is never ended twice.

use std::collections::BTreeSet;

use krishiv_common::error::{KrishivError, KrishivPipelineRecordUnreadable};
use serde::{Deserialize, Serialize};

use super::record::OwnerIdentity;
use super::{DatasetName, RefreshKind, RunStatus, RunTrigger};

/// The version of a run document this build writes.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "written once a durable catalog keeps the record")
)]
pub(crate) const RUN_FORMAT_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
#[serde(remote = "RunTrigger", rename_all = "snake_case")]
enum TriggerDef {
    Schedule,
    Manual,
    Sdp,
    Admin,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "RunStatus", rename_all = "snake_case")]
enum StatusDef {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

/// The error a run or a member ended with. The message is left out: it can quote data or a location.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunError {
    pub(crate) class: String,
    pub(crate) sqlstate: Option<String>,
}

/// How one member of a run ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemberOutcome {
    pub(crate) member: DatasetName,
    #[serde(with = "StatusDef")]
    pub(crate) status: RunStatus,
    /// The id of the member's entry in its own refresh history, when it has one.
    pub(crate) refresh_id: Option<String>,
    pub(crate) error: Option<RunError>,
    /// How the member was brought up to its definition. `None` in a record
    /// written before the kind was kept.
    #[serde(default)]
    pub(crate) kind: Option<RefreshKind>,
    /// Why, when it was not its first or an ordinary refresh.
    #[serde(default)]
    pub(crate) reasons: Vec<String>,
}

/// What a run was asked to refresh.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selections {
    pub(crate) refresh: BTreeSet<DatasetName>,
    pub(crate) full_refresh: BTreeSet<DatasetName>,
    pub(crate) full_refresh_all: bool,
}

impl Selections {
    /// Whether only some members were asked for.
    pub(crate) fn some(&self) -> bool {
        !self.full_refresh_all && !(self.refresh.is_empty() && self.full_refresh.is_empty())
    }

    pub(crate) fn names(&self, member: &DatasetName) -> bool {
        self.refresh.contains(member) || self.full_refresh.contains(member)
    }

    /// Whether a run that refreshed `member` did so without being asked for it.
    pub(crate) fn adds(&self, member: &DatasetName) -> bool {
        self.some() && !self.names(member)
    }
}

/// One run of a pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunRecord {
    pub(crate) run_id: String,
    pub(crate) pipeline_id: String,
    /// The deployment version the run executes, from its start to its end.
    pub(crate) version: u64,
    #[serde(with = "TriggerDef")]
    pub(crate) trigger: RunTrigger,
    /// Who asked for the run. Recorded only: nothing is authorized with it.
    pub(crate) triggered_by: OwnerIdentity,
    /// The owner the run reads and writes as.
    pub(crate) run_as: OwnerIdentity,
    pub(crate) selections: Selections,
    /// Milliseconds since the Unix epoch.
    pub(crate) started_at: i64,
    pub(crate) ended_at: Option<i64>,
    #[serde(with = "StatusDef")]
    pub(crate) status: RunStatus,
    pub(crate) error: Option<RunError>,
    /// The epoch the run committed; a cancelled run has none.
    pub(crate) epoch: Option<u64>,
    pub(crate) members: Vec<MemberOutcome>,
    /// The server process that executes the run.
    pub(crate) instance: String,
}

impl RunRecord {
    /// Whether the run has not ended yet.
    pub(crate) fn is_open(&self) -> bool {
        matches!(self.status, RunStatus::Queued | RunStatus::Running)
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "read once a durable catalog keeps the record")
)]
#[derive(Deserialize)]
struct Header {
    entry_format_version: u32,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "written once a durable catalog keeps the record")
)]
#[derive(Serialize)]
struct DocumentOut<'a> {
    entry_format_version: u32,
    run: &'a RunRecord,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "read once a durable catalog keeps the record")
)]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DocumentV1 {
    #[serde(rename = "entry_format_version")]
    _version: u32,
    run: RunRecord,
}

/// The stored document of `run`.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "written once a durable catalog keeps the record")
)]
pub(crate) fn encode(run: &RunRecord) -> Result<Vec<u8>, KrishivError> {
    let document = DocumentOut {
        entry_format_version: RUN_FORMAT_VERSION,
        run,
    };
    serde_json::to_vec(&document)
        .map_err(|_| unreadable("it could not be written as JSON".to_owned()))
}

/// The run a stored document holds. The error never quotes the document.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "read once a durable catalog keeps the record")
)]
pub(crate) fn decode(bytes: &[u8]) -> Result<RunRecord, KrishivError> {
    let malformed = |error: &serde_json::Error| {
        unreadable(format!(
            "its document is malformed at line {}, column {}",
            error.line(),
            error.column()
        ))
    };
    let header: Header = serde_json::from_slice(bytes).map_err(|error| malformed(&error))?;
    match header.entry_format_version {
        1 => {
            let document: DocumentV1 =
                serde_json::from_slice(bytes).map_err(|error| malformed(&error))?;
            Ok(document.run)
        }
        other => Err(unreadable(format!(
            "its format version is {other}, and this build reads version {RUN_FORMAT_VERSION}"
        ))),
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "used once a durable catalog keeps the record")
)]
fn unreadable(reason: String) -> KrishivError {
    KrishivPipelineRecordUnreadable { reason }.into()
}

#[cfg(test)]
#[path = "run_record_tests.rs"]
pub(crate) mod tests;
