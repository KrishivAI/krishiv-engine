// SPDX-License-Identifier: Apache-2.0
//! The commits that won a race: each one's actions, as the conflict checker reads them (port of
//! delta-spark's `WinningCommitSummary`, `ConflictChecker.scala:152-196`).
//!
//! A commit file is read on the log pool through the storage handler: its size is checked
//! against `krishiv.catalog.maxMetadataBytes` before it is read, and each line's nesting against
//! the depth limit before it is parsed. A line that is not an action Krishiv reads (`cdc`,
//! `checkpointMetadata`, an unknown action) is skipped, as Delta skips actions its checker does
//! not look at. A line that is not a JSON object, a file action without a path and a protocol
//! without its versions are `INTERNAL_ERROR`: a winner Krishiv cannot read fails the commit.

use std::collections::{HashMap, HashSet};

use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::{FileSlice, KernelError};
use krishiv_common::error::{InternalError, KrishivError};
use object_store::path::Path;
use serde_json::{Map, Value};
use url::Url;

use crate::engine::DeltaEngine;
use crate::engine::json::{check_depth, check_size};
use crate::error::from_kernel;

/// The commitInfo tag that marks an identity high-water-mark update
/// (`DeltaSourceUtils.IDENTITY_COMMITINFO_TAG`).
pub const IDENTITY_TAG: &str = "delta.identity.schemaUpdate";

/// An add or remove action: its path as the log writes it, and its partition values by
/// physical name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileAction {
    /// The path, as the log writes it.
    pub path: String,
    /// The partition values by physical name (`None`: a NULL value).
    pub partition_values: HashMap<String, Option<String>>,
    /// `false` for a file that only rewrites rows the table already holds.
    pub data_change: bool,
}

/// The rows of an add or remove action's file, as far as the log says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FileRows {
    /// The rows in the file (`numRecords` of its statistics), deleted ones included.
    pub(crate) records: Option<u64>,
    /// The rows its deletion vector removes.
    pub(crate) deleted: u64,
}

impl FileRows {
    fn of(body: &Value) -> Self {
        let records = body
            .get("stats")
            .and_then(Value::as_str)
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .and_then(|s| s.get("numRecords").and_then(Value::as_u64));
        let deleted = body
            .get("deletionVector")
            .and_then(|d| d.get("cardinality"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        Self { records, deleted }
    }

    /// The rows a reader sees.
    pub(crate) fn live(self) -> Option<u64> {
        Some(self.records?.saturating_sub(self.deleted))
    }
}

/// A protocol action.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProtocolAction {
    /// `minReaderVersion`.
    pub min_reader_version: i64,
    /// `minWriterVersion`.
    pub min_writer_version: i64,
    /// `readerFeatures`.
    pub reader_features: Option<Vec<String>>,
    /// `writerFeatures`.
    pub writer_features: Option<Vec<String>>,
}

impl ProtocolAction {
    /// Every feature it names, reader and writer.
    pub fn features(&self) -> impl Iterator<Item = &str> {
        self.reader_features
            .iter()
            .chain(&self.writer_features)
            .flatten()
            .map(String::as_str)
    }
}

/// What one winning commit did.
#[derive(Debug, Clone, Default)]
pub struct WinningCommit {
    /// Its version.
    pub version: u64,
    /// Its `commitInfo` as written, if it has one.
    pub commit_info: Option<Map<String, Value>>,
    /// Its add actions.
    pub adds: Vec<FileAction>,
    /// Its remove actions.
    pub removes: Vec<FileAction>,
    /// The rows of each file of `adds`.
    pub(crate) add_rows: Vec<FileRows>,
    /// The rows of each file of `removes`.
    pub(crate) remove_rows: Vec<FileRows>,
    /// Its protocol action.
    pub protocol: Option<ProtocolAction>,
    /// Whether it has a `metaData` action.
    pub metadata_changed: bool,
    /// Its first `metaData` action as written (the MV table check classifies it).
    pub metadata: Option<Map<String, Value>>,
    /// Whether it changes data: an add or remove whose `dataChange` is not `false`, or a `cdc`
    /// action (a compaction's actions carry `dataChange = false`).
    pub data_change: bool,
    /// The domains of its `domainMetadata` actions.
    pub domains: Vec<String>,
    /// The app ids of its `txn` actions.
    pub app_ids: Vec<String>,
    /// Its `txn` actions: app id and version.
    pub txns: Vec<(String, Option<i64>)>,
}

impl WinningCommit {
    /// `commitInfo.operation`, or `TRANSACTION` without one (`DeltaErrors.concurrentAppendException`).
    #[must_use]
    pub fn operation(&self) -> String {
        self.commit_info
            .as_ref()
            .and_then(|c| c.get("operation"))
            .and_then(Value::as_str)
            .unwrap_or("TRANSACTION")
            .to_owned()
    }

    /// `commitInfo.isBlindAppend`; absent means not blind.
    #[must_use]
    pub fn is_blind_append(&self) -> bool {
        self.commit_info
            .as_ref()
            .and_then(|c| c.get("isBlindAppend"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// The value of the commitInfo tag `key`.
    #[must_use]
    pub fn tag(&self, key: &str) -> Option<&str> {
        self.commit_info
            .as_ref()
            .and_then(|c| c.get("tags"))
            .and_then(|t| t.get(key))
            .and_then(Value::as_str)
    }

    /// Whether its metadata change only moves identity high-water marks (the commitInfo tag
    /// [`IDENTITY_TAG`] is `true`).
    #[must_use]
    pub fn identity_only_metadata_update(&self) -> bool {
        self.tag(IDENTITY_TAG)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    }

    /// `<conflictingCommit>` of Delta's classes: `"\nConflicting commit: "` and the commitInfo
    /// with its `version` (keys sorted), or empty without one.
    #[must_use]
    pub fn conflicting_commit(&self) -> String {
        let Some(info) = &self.commit_info else {
            return String::new();
        };
        let mut with_version = Map::new();
        with_version.insert("version".to_owned(), Value::from(self.version));
        for (k, v) in info {
            if k != "version" {
                with_version.insert(k.clone(), v.clone());
            }
        }
        format!("\nConflicting commit: {}", Value::Object(with_version))
    }
}

/// The URL of the commit file of `version` under `root`.
///
/// # Errors
/// `INTERNAL_ERROR` if the URL cannot be built.
pub fn commit_url(root: &Url, version: u64) -> Result<Url, KrishivError> {
    root.join(&format!("_delta_log/{version:020}.json"))
        .map_err(|e| internal(&format!("commit file URL of version {version}: {e}")))
}

/// The commits from `from` on, at most `max` of them, stopping at the first version with no
/// commit file. Runs on the log pool.
///
/// # Errors
/// A store failure, a commit over the size or depth limit, or a line that is not JSON.
pub fn read_from(
    engine: &DeltaEngine,
    from: u64,
    max: usize,
    table: &str,
) -> Result<Vec<WinningCommit>, KrishivError> {
    let mut out = Vec::new();
    let mut version = from;
    while out.len() < max {
        let Some(commit) = read_one(engine, version, table)? else {
            break;
        };
        out.push(commit);
        let Some(next) = version.checked_add(1) else {
            break;
        };
        version = next;
    }
    Ok(out)
}

/// The commits a walk of the log found.
#[derive(Debug, Default)]
pub(crate) struct Walk {
    /// The commits still in the log, in version order, also those past a gap.
    pub(crate) commits: Vec<WinningCommit>,
    /// The first version without a commit file that has a later one: log cleanup removed it, so
    /// nobody can say any more whose commit it was. A compacted log file does not fill it.
    pub(crate) missing: Option<u64>,
}

/// The commits from `from` on, at most `max` of them, to the end of the log: a version without a
/// commit file ends the walk only when the log lists no later commit (one listing for each walk
/// that comes to such a version). Runs on the log pool.
///
/// # Errors
/// As [`read_from`], and a failed listing.
pub(crate) fn walk(
    engine: &DeltaEngine,
    from: u64,
    max: usize,
    table: &str,
) -> Result<Walk, KrishivError> {
    let mut out = Walk::default();
    let mut version = from;
    while out.commits.len() < max {
        if let Some(commit) = read_one(engine, version, table)? {
            out.commits.push(commit);
            let Some(next) = version.checked_add(1) else {
                break;
            };
            version = next;
            continue;
        }
        let Some(next) = next_commit(engine, version, table)? else {
            break;
        };
        // It may have been written between the read and the listing.
        if let Some(commit) = read_one(engine, version, table)? {
            out.commits.push(commit);
            let Some(next) = version.checked_add(1) else {
                break;
            };
            version = next;
            continue;
        }
        out.missing.get_or_insert(version);
        version = next;
    }
    Ok(out)
}

/// The first version after `version` with a commit file, by a listing of the log. Runs on the
/// log pool.
///
/// # Errors
/// A failed listing.
pub(crate) fn next_commit(
    engine: &DeltaEngine,
    version: u64,
    table: &str,
) -> Result<Option<u64>, KrishivError> {
    use delta_kernel::StorageHandler as _;
    let after = commit_url(engine.table_root(), version)?;
    let listed = engine
        .storage()
        .list_from(&after)
        .map_err(|e| from_kernel(&e, table))?;
    for file in listed {
        let file = file.map_err(|e| from_kernel(&e, table))?;
        if let Some(found) = crate::vacuum::lite::commit_version(&file.location)
            && found > version
        {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// Whether `version` has a commit file (one HEAD). Runs on the log pool.
///
/// # Errors
/// A store failure.
pub(crate) fn exists(
    engine: &DeltaEngine,
    version: u64,
    table: &str,
) -> Result<bool, KrishivError> {
    Ok(modified_ms(engine, version, table)?.is_some())
}

/// The modification time of `version`'s commit file in milliseconds since the epoch, or `None`
/// when it has no commit file (one HEAD). Runs on the log pool.
///
/// # Errors
/// A store failure.
pub(crate) fn modified_ms(
    engine: &DeltaEngine,
    version: u64,
    table: &str,
) -> Result<Option<i64>, KrishivError> {
    use delta_kernel::StorageHandler as _;
    let url = commit_url(engine.table_root(), version)?;
    match engine.storage().head(&url) {
        Ok(file) => Ok(Some(file.last_modified)),
        Err(e) if matches!(e.without_backtrace(), KernelError::FileNotFound(_)) => Ok(None),
        Err(e) => Err(from_kernel(&e, table)),
    }
}

/// The commit of `version`, or `None` when it has no commit file. Runs on the log pool.
///
/// # Errors
/// A store failure, a commit over the size or depth limit, or a line that is not JSON.
pub fn read_one(
    engine: &DeltaEngine,
    version: u64,
    table: &str,
) -> Result<Option<WinningCommit>, KrishivError> {
    let Some((url, bytes)) = read_bytes(engine, version, table)? else {
        return Ok(None);
    };
    parse(engine, version, &bytes, url.as_str()).map(Some)
}

/// The store paths the commit at `version` names: the files of its `add`, `remove` and `cdc`
/// actions and their deletion vector files. A caller deletes files this set does not hold, so
/// whatever cannot be read as a path under the table root is an error and not left out.
///
/// # Errors
/// No commit file at `version`; a store failure; a line that cannot be read; a path outside the
/// table root (a shallow clone's).
pub(crate) fn files_of(
    engine: &DeltaEngine,
    version: u64,
    table: &str,
) -> Result<HashSet<Path>, KrishivError> {
    let (source, bytes) = read_bytes(engine, version, table)?
        .ok_or_else(|| internal(&format!("no commit file at version {version}")))?;
    let unreadable = |what: &str, e: &dyn std::fmt::Display| {
        internal(&format!(
            "commit {source} has {what} that cannot be read: {e}"
        ))
    };
    let root = engine.root();
    let mut files = HashSet::new();
    for line in bytes.split(|b| *b == b'\n') {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        check_depth(engine.limits(), source.as_str(), line)?;
        let action: Map<String, Value> =
            serde_json::from_slice(line).map_err(|e| unreadable("a line", &e))?;
        for file in ["add", "remove", "cdc"]
            .iter()
            .filter_map(|k| action.get(*k))
        {
            let path = file
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| unreadable("a file action", &"it has no path"))?;
            let url = root
                .url()
                .join(path)
                .map_err(|e| unreadable("a path", &e))?;
            files.insert(root.confine(&url).map_err(|e| unreadable("a path", &e))?);
            let Some(dv) = file.get("deletionVector").filter(|v| !v.is_null()) else {
                continue;
            };
            let dv: DeletionVectorDescriptor = serde_json::from_value(dv.clone())
                .map_err(|e| unreadable("a deletion vector", &e))?;
            if let Some(url) = dv
                .absolute_path(root.url())
                .map_err(|e| from_kernel(&e, table))?
            {
                files.insert(root.confine(&url).map_err(|e| unreadable("a path", &e))?);
            }
        }
    }
    Ok(files)
}

/// The URL and bytes of the commit file of `version`; none when there is no such file.
pub(super) fn read_bytes(
    engine: &DeltaEngine,
    version: u64,
    table: &str,
) -> Result<Option<(Url, bytes::Bytes)>, KrishivError> {
    use delta_kernel::StorageHandler as _;
    let storage = engine.storage();
    let url = commit_url(engine.table_root(), version)?;
    let meta = match storage.head(&url) {
        Ok(meta) => meta,
        Err(e) if matches!(e.without_backtrace(), KernelError::FileNotFound(_)) => return Ok(None),
        Err(e) => return Err(from_kernel(&e, table)),
    };
    check_size(engine.limits(), url.as_str(), meta.size)?;
    let slice: FileSlice = (url.clone(), None);
    let bytes = storage
        .read_files(vec![slice])
        .map_err(|e| from_kernel(&e, table))?
        .next()
        .ok_or_else(|| internal("a commit file read returned nothing"))?
        .map_err(|e| from_kernel(&e, table))?;
    check_size(engine.limits(), url.as_str(), bytes.len() as u64)?;
    Ok(Some((url, bytes)))
}

/// The actions of the commit file `bytes` of `version`.
///
/// # Errors
/// A line over the depth limit, or one that is not a JSON object.
pub fn parse(
    engine: &DeltaEngine,
    version: u64,
    bytes: &[u8],
    source: &str,
) -> Result<WinningCommit, KrishivError> {
    let mut commit = WinningCommit {
        version,
        ..WinningCommit::default()
    };
    for line in bytes.split(|b| *b == b'\n') {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        check_depth(engine.limits(), source, line)?;
        let action: Map<String, Value> = serde_json::from_slice(line)
            .map_err(|e| internal(&format!("commit {source} has a line that is not JSON: {e}")))?;
        for (kind, body) in action {
            match kind.as_str() {
                "commitInfo" => {
                    if let Value::Object(info) = body {
                        commit.commit_info.get_or_insert(info);
                    }
                }
                "add" => {
                    commit.data_change |= changes_data(&body);
                    commit.adds.push(file_action(&body, source)?);
                    commit.add_rows.push(FileRows::of(&body));
                }
                "remove" => {
                    commit.data_change |= changes_data(&body);
                    commit.removes.push(file_action(&body, source)?);
                    commit.remove_rows.push(FileRows::of(&body));
                }
                "cdc" => commit.data_change = true,
                "protocol" => {
                    // The first, as Delta's `collectFirst`.
                    if commit.protocol.is_none() {
                        commit.protocol = Some(protocol(&body, source)?);
                    }
                }
                "metaData" => {
                    commit.metadata_changed = true;
                    if let Value::Object(m) = body {
                        commit.metadata.get_or_insert(m);
                    }
                }
                "domainMetadata" => {
                    if let Some(d) = body.get("domain").and_then(Value::as_str) {
                        commit.domains.push(d.to_owned());
                    }
                }
                "txn" => {
                    if let Some(id) = body.get("appId").and_then(Value::as_str) {
                        commit.app_ids.push(id.to_owned());
                        let txn_version = body.get("version").and_then(Value::as_i64);
                        commit.txns.push((id.to_owned(), txn_version));
                    }
                }
                _ => {}
            }
        }
    }
    Ok(commit)
}

/// An add or remove changes data unless its `dataChange` is `false` (Delta requires the field;
/// a missing one is read as a change).
fn changes_data(body: &Value) -> bool {
    body.get("dataChange").and_then(Value::as_bool) != Some(false)
}

fn file_action(body: &Value, source: &str) -> Result<FileAction, KrishivError> {
    let partition_values = body
        .get("partitionValues")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().map(str::to_owned)))
                .collect()
        })
        .unwrap_or_default();
    let path = body
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| internal(&format!("commit {source} has a file action without a path")))?;
    Ok(FileAction {
        path: path.to_owned(),
        partition_values,
        data_change: changes_data(body),
    })
}

fn protocol(body: &Value, source: &str) -> Result<ProtocolAction, KrishivError> {
    let names = |key: &str| {
        body.get(key).and_then(Value::as_array).map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
    };
    let version = |key: &str| {
        body.get(key)
            .and_then(Value::as_i64)
            .ok_or_else(|| internal(&format!("commit {source} has a protocol without {key}")))
    };
    Ok(ProtocolAction {
        min_reader_version: version("minReaderVersion")?,
        min_writer_version: version("minWriterVersion")?,
        reader_features: names("readerFeatures"),
        writer_features: names("writerFeatures"),
    })
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}
