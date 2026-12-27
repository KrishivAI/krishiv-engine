// SPDX-License-Identifier: Apache-2.0
//! The commit of a metadata-only change (`ALTER TABLE`, DBT-E3): one commit file at
//! `readVersion + 1` with a `commitInfo`, a `protocol` when the change adds a table feature, and
//! the table's new `metaData`, written put-if-absent.
//!
//! The kernel's update transaction cannot write a column comment, a column's position or an
//! arbitrary `operationParameters`, so the actions are written here as delta-spark writes them.
//! A lost race is checked as a transaction that changes metadata and reads and removes no file
//! (delta-spark's checker with `changes_metadata`): a winner that wrote data is no conflict and
//! the commit is made again after it; a winner that changed the metadata or the protocol is
//! `DELTA_METADATA_CHANGED` or `DELTA_PROTOCOL_CHANGED`.

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use delta_kernel::{KernelError, SnapshotRef, StorageHandler as _};
use krishiv_common::error::{DeltaMaxCommitRetriesExceeded, InternalError, KrishivError};
use serde_json::{Map, Value};

use super::conflict::{Checker, CurrentTxn};
use super::run::{WINNERS_PER_READ, backoff, partition_columns, read_metadata};
use super::winner::{self, commit_url};
use super::{Committed, ReadSet, RetryLimits, WRITE_ID_TAG};
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::WriteProtocol;
use crate::write::{file_uuid, now_ms};

/// What a metadata-only commit writes.
#[derive(Debug, Clone)]
pub(crate) struct MetadataCommit {
    /// The table as errors name it.
    pub(crate) table: String,
    /// `commitInfo.operation`.
    pub(crate) operation: String,
    /// `commitInfo.operationParameters`.
    pub(crate) parameters: Map<String, Value>,
    /// The body of the `metaData` action; `None` when the change leaves the metadata alone
    /// (`CLUSTER BY` on a table that supports clustering writes its domain only).
    pub(crate) metadata: Option<Value>,
    /// The body of a `protocol` action the commit also writes (a feature added by
    /// `SET TBLPROPERTIES ('delta.feature.<name>' = 'supported')`).
    pub(crate) protocol: Option<Value>,
    /// The body of a `domainMetadata` action the commit also writes (the clustering columns).
    pub(crate) domain: Option<Value>,
    /// `commitInfo.userMetadata`.
    pub(crate) user_metadata: Option<String>,
}

/// What one attempt came to.
enum Attempt {
    Committed,
    /// The commit file of the version is already there.
    Conflicted,
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// The commit file's text: the `commitInfo` and the `metaData` lines.
fn commit_file(
    c: &MetadataCommit,
    read_version: u64,
    write_id: &str,
) -> Result<Bytes, KrishivError> {
    let mut info = Map::new();
    info.insert("timestamp".to_owned(), Value::from(now_ms()));
    info.insert("operation".to_owned(), Value::from(c.operation.clone()));
    info.insert(
        "operationParameters".to_owned(),
        Value::Object(c.parameters.clone()),
    );
    info.insert("readVersion".to_owned(), Value::from(read_version));
    info.insert("isolationLevel".to_owned(), Value::from("Serializable"));
    info.insert("isBlindAppend".to_owned(), Value::Bool(true));
    info.insert("operationMetrics".to_owned(), Value::Object(Map::new()));
    if let Some(user) = &c.user_metadata {
        info.insert("userMetadata".to_owned(), Value::from(user.clone()));
    }
    info.insert(
        "engineInfo".to_owned(),
        Value::from(format!("krishiv {}", env!("CARGO_PKG_VERSION"))),
    );
    info.insert("txnId".to_owned(), Value::from(file_uuid()));
    let mut tags = Map::new();
    tags.insert(WRITE_ID_TAG.to_owned(), Value::from(write_id));
    info.insert("tags".to_owned(), Value::Object(tags));
    let mut lines = Vec::new();
    // delta-spark's order: commitInfo, protocol, metaData (design note 0.4-delta-actions 3.2),
    // then the domain.
    let actions = std::iter::once(("commitInfo", Value::Object(info)))
        .chain(c.protocol.clone().map(|p| ("protocol", p)))
        .chain(c.metadata.clone().map(|m| ("metaData", m)))
        .chain(c.domain.clone().map(|d| ("domainMetadata", d)));
    for (kind, body) in actions {
        let mut action = Map::new();
        action.insert(kind.to_owned(), body);
        lines.push(
            serde_json::to_string(&Value::Object(action))
                .map_err(|e| internal(&format!("a commit action as JSON: {e}")))?,
        );
    }
    Ok(Bytes::from(lines.join("\n") + "\n"))
}

/// Commits `change` on `snapshot`, the snapshot its statement read.
///
/// # Errors
/// The conflict's class; `DELTA_MAX_COMMIT_RETRIES_EXCEEDED`; `OPERATION_CANCELED`; a store
/// failure (the commit's outcome is then looked for by its write id before the error is
/// returned, and it is never retried blind).
pub(crate) async fn commit_metadata(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
    change: MetadataCommit,
    limits: RetryLimits,
) -> Result<Committed, KrishivError> {
    let started = Instant::now();
    let table = change.table.clone();
    let write_id = file_uuid();
    let read_version = snapshot.version();
    let checker = Arc::new(Checker::new(CurrentTxn {
        table: table.clone(),
        read_protocol: WriteProtocol::of(snapshot),
        read_metadata: read_metadata(snapshot, &table)?,
        partition_columns: partition_columns(snapshot, &table)?,
        read_set: ReadSet::default(),
        removes: Vec::new(),
        changes_metadata: change.metadata.is_some(),
        changes_protocol: change.protocol.is_some(),
        domains: change
            .domain
            .iter()
            .filter_map(|d| d["domain"].as_str().map(str::to_owned))
            .collect(),
        blind_append: true,
        snapshot_isolation: false,
        limits: *engine.limits(),
        sink_app_id: None,
    }));
    let change = Arc::new(change);
    let mut version = read_version + 1;
    let mut attempts: u64 = 0;
    let mut conflicts: u32 = 0;
    loop {
        attempts += 1;
        let (c, id) = (Arc::clone(&change), write_id.clone());
        let attempt = engine
            .delta_blocking(move |e| attempt(e, &c, version, &id))
            .await?;
        match attempt {
            Ok(Attempt::Committed) => {
                return Ok(Committed {
                    version,
                    attempts,
                    found_by_landed_check: false,
                    commits_since_checkpoint: None,
                    deduplicated: false,
                });
            }
            Ok(Attempt::Conflicted) => {
                let out_of_attempts =
                    attempts > limits.max_attempts || started.elapsed() > limits.timeout;
                let (k, t, id) = (Arc::clone(&checker), table.clone(), write_id.clone());
                let from = version;
                let round = engine
                    .delta_blocking(move |e| check_winners(e, from, &k, &t, &id))
                    .await??;
                match round {
                    Round::Landed(v) => {
                        return Ok(Committed {
                            version: v,
                            attempts,
                            found_by_landed_check: true,
                            commits_since_checkpoint: None,
                            deduplicated: false,
                        });
                    }
                    Round::Clear(last) if out_of_attempts => {
                        return Err(DeltaMaxCommitRetriesExceeded {
                            num_attempts: attempts.to_string(),
                            start_version: (read_version + 1).to_string(),
                            fail_version: last.to_string(),
                            num_actions: (1
                                + usize::from(change.protocol.is_some())
                                + usize::from(change.metadata.is_some())
                                + usize::from(change.domain.is_some()))
                            .to_string(),
                            time_spent: started.elapsed().as_millis().to_string(),
                        }
                        .into());
                    }
                    Round::Clear(last) => version = last + 1,
                }
                conflicts = conflicts.saturating_add(1);
                backoff(engine, &limits, &write_id, conflicts).await?;
            }
            Err(error) => {
                // A store failure may have written the file: only a commit that landed is a
                // success.
                let (t, id) = (table.clone(), write_id.clone());
                let found = engine
                    .delta_blocking(move |e| landed(e, read_version + 1, &t, &id))
                    .await??;
                return match found {
                    Some(v) => Ok(Committed {
                        version: v,
                        attempts,
                        found_by_landed_check: true,
                        commits_since_checkpoint: None,
                        deduplicated: false,
                    }),
                    None => Err(error),
                };
            }
        }
    }
}

/// One attempt at `version`, on the log pool: the outer result is the commit's failure.
fn attempt(
    e: &DeltaEngine,
    c: &MetadataCommit,
    version: u64,
    write_id: &str,
) -> Result<Attempt, KrishivError> {
    let bytes = commit_file(c, version - 1, write_id)?;
    // A commit file the reader would refuse is never written.
    crate::engine::json::check_size(e.limits(), &c.table, bytes.len() as u64)?;
    let url = commit_url(e.table_root(), version)?;
    match e.storage().put(&url, bytes, false) {
        Ok(()) => Ok(Attempt::Committed),
        Err(KernelError::FileAlreadyExists(_)) => Ok(Attempt::Conflicted),
        Err(err) => Err(from_kernel(&err, &c.table)),
    }
}

/// What the winners of a lost race came to.
enum Round {
    /// One of them is this commit.
    Landed(u64),
    /// None conflicts; the last checked version.
    Clear(u64),
}

/// The winners from `version` on, on the log pool: this commit among them is a landing,
/// otherwise each is checked in order.
fn check_winners(
    e: &DeltaEngine,
    version: u64,
    checker: &Checker,
    table: &str,
    write_id: &str,
) -> Result<Round, KrishivError> {
    let winners = winner::read_from(e, version, WINNERS_PER_READ, table)?;
    let Some(last) = winners.last().map(|w| w.version) else {
        return Err(internal(&format!(
            "the commit at version {version} conflicted but no commit file is there"
        )));
    };
    if let Some(w) = winners
        .iter()
        .find(|w| w.tag(WRITE_ID_TAG) == Some(write_id))
    {
        return Ok(Round::Landed(w.version));
    }
    for w in &winners {
        checker.check(w)?;
    }
    Ok(Round::Clear(last))
}

/// The version of a commit from `from` on that carries `write_id`.
pub(crate) fn landed(
    e: &DeltaEngine,
    from: u64,
    table: &str,
    write_id: &str,
) -> Result<Option<u64>, KrishivError> {
    let mut from = from;
    loop {
        let commits = winner::read_from(e, from, WINNERS_PER_READ, table)?;
        if let Some(w) = commits
            .iter()
            .find(|w| w.tag(WRITE_ID_TAG) == Some(write_id))
        {
            return Ok(Some(w.version));
        }
        match commits.last() {
            Some(last) if commits.len() == WINNERS_PER_READ => from = last.version + 1,
            _ => return Ok(None),
        }
    }
}
