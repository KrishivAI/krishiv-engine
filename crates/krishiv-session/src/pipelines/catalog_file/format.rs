// SPDX-License-Identifier: Apache-2.0
//! The documents of a durable pipeline catalog and their codecs: the head, the record of one pipeline and a file of
//! closed runs. Deployments keep the document of [`PipelineDeployment::encode`](super::super::record).
//!
//! Each document starts with its `format` name and its `version`. A build reads the version it writes and the one before.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::{KrishivError, KrishivPipelineRecordUnreadable};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::super::record::{DefFp, OwnerIdentity, Sha256, StoredDecision};
use super::super::run_record::RunRecord;
use super::super::store::image::PipelineImage;
use super::super::store::{CarriedDecision, DeployNames, PipelineRow, PipelineState};
use super::super::{DatasetName, RunWriter};

/// The version of all three documents this build writes.
const VERSION: u32 = 1;

/// An immutable file and the digest of its content.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FileRef {
    /// The name in the directory of its pipeline.
    pub(super) name: String,
    pub(super) sha256: Sha256,
}

/// The commit point: the whole catalog is what the head with the highest number names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Head {
    /// Made with the first head and never changed.
    pub(super) catalog_id: String,
    /// The server process that wrote the head.
    pub(super) instance: String,
    /// Random: tells the writer of a head whose answer was lost that it is its own.
    pub(super) commit: String,
    /// The record of each pipeline, by id.
    pub(super) pipelines: BTreeMap<String, FileRef>,
}

/// A run and its place in the order the runs of its pipeline were accepted in, which neither the times nor the files
/// give: a run can close before an older one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NumberedRun {
    pub(super) seq: u64,
    pub(super) run: RunRecord,
}

/// Runs that ended, which never change again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunFile {
    pub(super) pipeline_id: String,
    pub(super) runs: Vec<NumberedRun>,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "PipelineState", rename_all = "snake_case")]
enum StateDef {
    Active,
    Paused,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StorageEntry {
    uri: String,
    adopted_marker: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CarriedEntry {
    member: DatasetName,
    decision: StoredDecision,
    version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VersionEntry {
    member: DatasetName,
    version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DefinitionEntry {
    member: DatasetName,
    definition: DefFp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct UnchangedDeploy {
    deploy_id: Option<String>,
    writer: Option<RunWriter>,
    version: u64,
}

/// A file of closed runs, and which of them the catalog still keeps: a file is never written again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct KeptRuns {
    pub(super) file: FileRef,
    /// The `seq` of each kept run.
    pub(super) seqs: BTreeSet<u64>,
}

/// One pipeline: all of a [`PipelineImage`] but the deployments and the runs that have files of their own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PipelineRecord {
    pub(super) pipeline_id: String,
    current_version: u64,
    /// Microseconds since the Unix epoch, as `deployed_at` of a deployment.
    created_at: i64,
    owner: OwnerIdentity,
    #[serde(with = "StateDef")]
    state: PipelineState,
    awaiting_owner: Option<OwnerIdentity>,
    name: Option<String>,
    aliases: BTreeSet<String>,
    storage: Option<StorageEntry>,
    members: BTreeSet<DatasetName>,
    untag_pending: BTreeSet<DatasetName>,
    carried_decisions: Vec<CarriedEntry>,
    /// The retained versions.
    pub(super) deployments: BTreeMap<u64, FileRef>,
    refreshed: Vec<VersionEntry>,
    refreshed_definitions: Vec<DefinitionEntry>,
    epoch: Option<u64>,
    out_of_step: BTreeSet<DatasetName>,
    removed_at: Vec<VersionEntry>,
    unchanged_deploys: Vec<UnchangedDeploy>,
    dropped_requests: Vec<String>,
    /// How many ids `dropped_requests` gave up; never less than in an older record.
    forgotten_requests: u64,
    /// The forgotten ids that a kept version or unchanged deploy still names.
    forgotten_but_named: BTreeSet<String>,
    /// The open runs, and the closed ones that do not fill a file yet.
    pub(super) runs: Vec<NumberedRun>,
    /// The files of the other closed runs.
    pub(super) run_files: Vec<KeptRuns>,
}

fn versions(entries: &BTreeMap<DatasetName, u64>) -> Vec<VersionEntry> {
    entries
        .iter()
        .map(|(member, version)| VersionEntry {
            member: member.clone(),
            version: *version,
        })
        .collect()
}

fn by_member(entries: Vec<VersionEntry>) -> BTreeMap<DatasetName, u64> {
    entries
        .into_iter()
        .map(|entry| (entry.member, entry.version))
        .collect()
}

impl PipelineRecord {
    /// The record of `image`, whose deployments and closed runs are in the files named here.
    pub(super) fn new(
        image: &PipelineImage,
        deployments: BTreeMap<u64, FileRef>,
        runs: Vec<NumberedRun>,
        run_files: Vec<KeptRuns>,
    ) -> Self {
        let row = &image.row;
        Self {
            pipeline_id: image.id.clone(),
            current_version: row.current_version,
            created_at: row.created_at,
            owner: row.owner.clone(),
            state: row.state,
            awaiting_owner: row.awaiting_owner.clone(),
            name: image.name.clone(),
            aliases: image.aliases.clone(),
            storage: row.storage.as_ref().map(|uri| StorageEntry {
                uri: uri.clone(),
                adopted_marker: image.adopted_marker.clone(),
            }),
            members: image.members.clone(),
            untag_pending: row.untag_pending.clone(),
            carried_decisions: row
                .carried_decisions
                .iter()
                .map(|(member, carried)| CarriedEntry {
                    member: member.clone(),
                    decision: carried.decision,
                    version: carried.version,
                })
                .collect(),
            deployments,
            refreshed: versions(&image.refreshed),
            refreshed_definitions: image
                .refreshed_defs
                .iter()
                .map(|(member, definition)| DefinitionEntry {
                    member: member.clone(),
                    definition: *definition,
                })
                .collect(),
            epoch: image.epoch,
            out_of_step: image.out_of_step.clone(),
            removed_at: versions(&image.removed_at),
            unchanged_deploys: image
                .unchanged_deploys
                .iter()
                .map(|(names, version)| UnchangedDeploy {
                    deploy_id: names.deploy_id.clone(),
                    writer: names.writer.clone(),
                    version: *version,
                })
                .collect(),
            dropped_requests: image.dropped_requests.iter().cloned().collect(),
            forgotten_requests: image.forgotten_requests,
            forgotten_but_named: image.forgotten_but_named.clone(),
            runs,
            run_files,
        }
    }

    /// The pipeline without its deployments and runs, which the caller reads from their files.
    pub(super) fn into_image(self) -> PipelineImage {
        let (storage, adopted_marker) = self.storage.map_or((None, None), |entry| {
            (Some(entry.uri), entry.adopted_marker)
        });
        PipelineImage {
            id: self.pipeline_id,
            row: PipelineRow {
                current_version: self.current_version,
                created_at: self.created_at,
                owner: self.owner,
                state: self.state,
                awaiting_owner: self.awaiting_owner,
                storage,
                carried_decisions: self
                    .carried_decisions
                    .into_iter()
                    .map(|entry| {
                        let carried = CarriedDecision {
                            decision: entry.decision,
                            version: entry.version,
                        };
                        (entry.member, carried)
                    })
                    .collect(),
                untag_pending: self.untag_pending,
            },
            name: self.name,
            aliases: self.aliases,
            adopted_marker,
            members: self.members,
            deployments: BTreeMap::new(),
            runs: Vec::new(),
            refreshed: by_member(self.refreshed),
            refreshed_defs: self
                .refreshed_definitions
                .into_iter()
                .map(|entry| (entry.member, entry.definition))
                .collect(),
            epoch: self.epoch,
            out_of_step: self.out_of_step,
            removed_at: by_member(self.removed_at),
            unchanged_deploys: self
                .unchanged_deploys
                .into_iter()
                .map(|entry| {
                    let names = DeployNames {
                        deploy_id: entry.deploy_id,
                        writer: entry.writer,
                    };
                    (names, entry.version)
                })
                .collect(),
            dropped_requests: self.dropped_requests.into(),
            forgotten_requests: self.forgotten_requests,
            forgotten_but_named: self.forgotten_but_named,
        }
    }
}

/// A document of the catalog.
pub(super) trait Document: Serialize + DeserializeOwned {
    /// The `format` of the document.
    const FORMAT: &'static str;
}

impl Document for Head {
    const FORMAT: &'static str = "krishiv.pipeline-catalog.head";
}

impl Document for PipelineRecord {
    const FORMAT: &'static str = "krishiv.pipeline-catalog.pipeline";
}

impl Document for RunFile {
    const FORMAT: &'static str = "krishiv.pipeline-catalog.runs";
}

#[derive(Deserialize)]
struct Header {
    format: String,
    version: u32,
}

#[derive(Serialize)]
struct Envelope<'a, T> {
    format: &'a str,
    version: u32,
    content: &'a T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EnvelopeV1<T> {
    #[serde(rename = "format")]
    _format: String,
    #[serde(rename = "version")]
    _version: u32,
    content: T,
}

/// The stored bytes of `document`: the same ones for equal documents.
pub(super) fn encode<T: Document>(document: &T) -> Result<Vec<u8>, KrishivError> {
    serde_json::to_vec(&Envelope {
        format: T::FORMAT,
        version: VERSION,
        content: document,
    })
    .map_err(|_| unreadable("it could not be written as JSON".to_owned()))
}

/// The document in the file `path`. The error names the file and never quotes it.
pub(super) fn decode<T: Document>(path: &str, bytes: &[u8]) -> Result<T, KrishivError> {
    let malformed = |error: &serde_json::Error| {
        unreadable(format!(
            "the file {path} is malformed at line {}, column {}",
            error.line(),
            error.column()
        ))
    };
    let header: Header = serde_json::from_slice(bytes).map_err(|error| malformed(&error))?;
    if header.format != T::FORMAT {
        return Err(unreadable(format!(
            "the file {path} does not hold a document of the format {}",
            T::FORMAT
        )));
    }
    match header.version {
        1 => {
            let document: EnvelopeV1<T> =
                serde_json::from_slice(bytes).map_err(|error| malformed(&error))?;
            Ok(document.content)
        }
        other => Err(unreadable(format!(
            "the format version of the file {path} is {other}, and this build reads version {VERSION}"
        ))),
    }
}

/// The error of a stored file that cannot be used.
pub(super) fn unreadable(reason: String) -> KrishivError {
    KrishivPipelineRecordUnreadable { reason }.into()
}

#[cfg(test)]
#[path = "format_tests.rs"]
mod tests;
