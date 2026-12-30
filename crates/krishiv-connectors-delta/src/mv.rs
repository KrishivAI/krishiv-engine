// SPDX-License-Identifier: Apache-2.0
//! The MV table calls on a Delta table (design `0.4-M3-lake-mvs.md` §3.1, ADR 0018 item 6):
//! [`DeltaMvTable`] implements krishiv-exec's [`MvTable`].
//!
//! `check(since)` reads metadata only, in the design's order: (1) the head's `metaData.id`
//! against the catalog entry's table id (another id is `TableReplaced` at the head; a head the
//! kernel cannot load is left to the walk); (2) the commit file of `since` is still present
//! (else `HistoryExpired`); (3) Delta has no head move that skips a version, so there is no
//! ancestry test; (5) the walk of the commits after `since`, in log order, each one's
//! `metaData` and `protocol` compared with the state before it. The first foreign commit that
//! changes metadata outside the MV allow-list is `MetadataChanged`; the first that changes data
//! (an add or remove with `dataChange`, or a `cdc` action) is `ModifiedExternally`. The MV's own
//! commits (a `txn` with its `appId`) are never foreign; a commit with another Krishiv mark names
//! that mark as its writer.
//!
//! The allow-list (`classify`) narrows the commit protocol's §7.2 list for MV tables: every
//! schema change is `Schema` (a column comment is not), a column made non-nullable is a
//! `NOT NULL` constraint, a new or changed `delta.constraints.*` a `CHECK` constraint,
//! `delta.columnMapping.mode` column mapping, partition columns partitioning,
//! `delta.enableChangeDataFeed` or `delta.appendOnly` turned on a property, row tracking,
//! in-commit timestamps and protocol features outside the accepted list a protocol feature,
//! UniForm and Iceberg compatibility unrecognised; every other property change is accepted.

use std::collections::{BTreeSet, HashMap};

use delta_kernel::{KernelError, Snapshot};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::mv_table::{
    ConstraintChange, MetadataChange, MvTable, OwnCommit, RewindMark, SinkMark, TableCheck,
    TableVersion,
};
use serde_json::{Map, Value};
use url::Url;

use crate::commit::winner::{WinningCommit, commit_url, read_one};
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::snapshot_error;

mod delta_apply;
#[cfg(test)]
pub(crate) mod test_hooks {
    //! A hook run just before an MV overwrite commits, for the tests of the windows around it.
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex, PoisonError};

    use url::Url;

    /// A hook run before an MV overwrite commits.
    pub(crate) type Before = Arc<dyn Fn() + Send + Sync>;

    static BEFORE: Mutex<BTreeMap<String, Before>> = Mutex::new(BTreeMap::new());

    /// Runs `hook` before every MV overwrite commit of the table at `root`.
    pub(crate) fn set_before_commit(root: &Url, hook: Before) {
        BEFORE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(root.to_string(), hook);
    }

    /// An MV overwrite of the table at `root` is about to commit.
    pub(crate) fn before_commit(root: &Url) {
        let hook = BEFORE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(root.as_str())
            .cloned();
        if let Some(h) = hook {
            h();
        }
    }
}
mod restore;
mod sink;
pub use self::sink::MvWriter;

/// Protocol features a commit may add to an MV table without a full refresh: they put no
/// requirement on a file already written (commit protocol §7.2's list, plus the features the
/// MV table is created with and those a legacy protocol implies).
const ACCEPTED_FEATURES: &[&str] = &[
    "appendOnly",
    "invariants",
    "checkConstraints",
    "changeDataFeed",
    "domainMetadata",
    "checkpointProtection",
    "v2Checkpoint",
    "vacuumProtocolCheck",
    "deletionVectors",
];

/// The MV table calls on one Delta table.
#[derive(Clone)]
#[expect(missing_debug_implementations, reason = "DeltaEngine is not Debug")]
pub struct DeltaMvTable {
    engine: DeltaEngine,
    /// The sink's writes (`sink.rs`), when opened as an MV sink.
    writer: Option<MvWriter>,
}

impl DeltaMvTable {
    /// The MV table at `engine`'s root.
    #[must_use]
    pub fn new(engine: DeltaEngine) -> Self {
        Self {
            engine,
            writer: None,
        }
    }

    fn label(&self) -> String {
        self.engine.table_root().as_str().to_owned()
    }

    /// The head snapshot, or `None` when the kernel cannot load it (an unsupported protocol or an
    /// unreadable `metaData`: left to the walk). A cancellation is an error.
    async fn head_snapshot(&self) -> Result<Option<(u64, LogState)>, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| -> Result<Option<(u64, LogState)>, KrishivError> {
                let built = Snapshot::builder_for(&root)
                    .with_cancellation_token(e.kernel_cancellation())
                    .build(e);
                match built {
                    Ok(s) => Ok(Some((s.version(), LogState::of(&s)?))),
                    Err(err) if e.kernel_cancellation().is_cancelled() => {
                        Err(from_kernel(&err, &root))
                    }
                    Err(KernelError::Cancelled) => Err(from_kernel(&KernelError::Cancelled, &root)),
                    Err(_) => Ok(None),
                }
            })
            .await?
    }

    async fn state_at(&self, version: u64) -> Result<LogState, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| -> Result<LogState, KrishivError> {
                let s = Snapshot::builder_for(&root)
                    .with_cancellation_token(e.kernel_cancellation())
                    .at_version(version)
                    .build(e)
                    .map_err(|err| snapshot_error(&err, &root))?;
                LogState::of(&s)
            })
            .await?
    }

    async fn commit_present(&self, version: u64) -> Result<bool, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| -> Result<bool, KrishivError> {
                use delta_kernel::StorageHandler as _;
                let url = commit_url(e.table_root(), version)?;
                match e.storage().head(&url) {
                    Ok(_) => Ok(true),
                    Err(err) if matches!(err.without_backtrace(), KernelError::FileNotFound(_)) => {
                        Ok(false)
                    }
                    Err(err) => Err(from_kernel(&err, &root)),
                }
            })
            .await?
    }

    async fn read(&self, version: u64) -> Result<Option<WinningCommit>, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| read_one(e, version, &root))
            .await?
    }

    async fn run_check(
        &self,
        since: TableVersion,
        own: &SinkMark,
        table_id: &str,
    ) -> Result<TableCheck, KrishivError> {
        let TableVersion::Delta { version: since } = since else {
            return Err(internal(format!(
                "the MV check of the Delta table {} was given {since:?}",
                self.label()
            )));
        };
        // (1) The head's table id.
        let head = self.head_snapshot().await?;
        if let Some((version, state)) = &head
            && state.id != table_id
        {
            return Ok(TableCheck::MetadataChanged {
                head: delta(*version),
                version: delta(*version),
                change: MetadataChange::TableReplaced,
                writer: None,
            });
        }
        let head_version = head.as_ref().map(|(v, _)| *v);
        // (2) `since` still present.
        if !self.commit_present(since).await? {
            let head = match head_version {
                Some(v) => v,
                None => self.last_commit_from(since).await?,
            };
            return Ok(TableCheck::HistoryExpired { head: delta(head) });
        }
        if head_version == Some(since) {
            return Ok(TableCheck::Clean { head: delta(since) });
        }
        // (5) The walk.
        let mut state = self.state_at(since).await?;
        // The head may not have loaded (a failed read above): a table replaced at the
        // same version must still be seen, so the id is checked on `since` too.
        if state.id != table_id {
            return Ok(TableCheck::MetadataChanged {
                head: delta(since),
                version: delta(since),
                change: MetadataChange::TableReplaced,
                writer: None,
            });
        }
        let own_app = own.delta_app_id();
        let mut version = since;
        loop {
            if head_version.is_some_and(|h| version >= h) {
                break;
            }
            let Some(next) = version.checked_add(1) else {
                break;
            };
            let Some(commit) = self.read(next).await? else {
                match head_version {
                    // A gap below the head the kernel read: the history is gone.
                    Some(h) => return Ok(TableCheck::HistoryExpired { head: delta(h) }),
                    None => break,
                }
            };
            version = next;
            let change = classify(&mut state, &commit);
            let ours = commit.txns.iter().any(|(id, _)| *id == own_app);
            if ours {
                continue;
            }
            let writer = commit
                .txns
                .iter()
                .filter_map(|(id, _)| SinkMark::from_delta_app_id(id))
                .find(|m| m != own);
            if change.is_none() && !commit.data_change {
                continue;
            }
            // The latest commit file, when the kernel could not load the head.
            let head = match head_version {
                Some(h) => h,
                None => self.last_commit_from(version).await?,
            };
            let head = delta(head);
            if let Some(change) = change {
                return Ok(TableCheck::MetadataChanged {
                    head,
                    version: delta(version),
                    change,
                    writer,
                });
            }
            if commit.data_change {
                return Ok(TableCheck::ModifiedExternally {
                    head,
                    version: delta(version),
                    writer,
                });
            }
        }
        // A head the kernel could not load: the walk's last commit is the head.
        let head = head_version.unwrap_or(version);
        if head < since {
            return Ok(TableCheck::ModifiedExternally {
                head: delta(head),
                version: delta(head),
                writer: None,
            });
        }
        Ok(TableCheck::Clean { head: delta(head) })
    }

    /// The newest version with a commit file at or above `from` (`from` when the log has none
    /// above it). A listing, not a walk from `from`: when `from` itself was cleaned up, a walk
    /// would stop at the first missing file and report `from` as the head.
    async fn last_commit_from(&self, from: u64) -> Result<u64, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| -> Result<u64, KrishivError> {
                use delta_kernel::StorageHandler as _;
                let after = commit_url(e.table_root(), from)?;
                let listed = e
                    .storage()
                    .list_from(&after)
                    .map_err(|err| from_kernel(&err, &root))?;
                let mut newest = from;
                for file in listed {
                    let file = file.map_err(|err| from_kernel(&err, &root))?;
                    if let Some(v) = commit_version(&file.location)
                        && v > newest
                    {
                        newest = v;
                    }
                }
                Ok(newest)
            })
            .await?
    }

    /// The version of the newest commit at or below `head` whose `txn` for `app` is at `epoch`
    /// or above: the commit that carries the mark a replay found, as `newest_own_commit` names
    /// it. `head` when no retained commit does.
    pub(crate) async fn marked_version(&self, app: &str, epoch: i64, head: u64) -> u64 {
        let mut version = Some(head);
        while let Some(v) = version {
            let Ok(Some(commit)) = self.read(v).await else {
                break;
            };
            if commit
                .txns
                .iter()
                .any(|(id, txn)| id == app && txn.is_some_and(|t| t >= epoch))
            {
                return v;
            }
            version = v.checked_sub(1);
        }
        head
    }

    /// The newest retained commit that carries the `txn` application id `app`; `what` names the
    /// mark in an error.
    async fn run_newest(&self, app: String, what: &str) -> Result<Option<OwnCommit>, KrishivError> {
        let root = self.label();
        let looked_up = app.clone();
        let found = self
            .engine
            .delta_blocking(
                move |e| -> Result<(u64, Option<i64>, String), KrishivError> {
                    let s = Snapshot::builder_for(&root)
                        .with_cancellation_token(e.kernel_cancellation())
                        .build(e)
                        .map_err(|err| snapshot_error(&err, &root))?;
                    let epoch = s
                        .get_app_id_version(&looked_up, e)
                        .map_err(|err| from_kernel(&err, &root))?;
                    Ok((
                        s.version(),
                        epoch,
                        s.table_configuration().metadata().id().to_owned(),
                    ))
                },
            )
            .await??;
        let (head, Some(epoch), table_id) = found else {
            return Ok(None);
        };
        let epoch_u = u64::try_from(epoch).map_err(|_| {
            internal(format!(
                "the Delta table {} records a negative epoch {epoch} for {what}",
                self.label()
            ))
        })?;
        let mut version = Some(head);
        while let Some(v) = version {
            let Some(commit) = self.read(v).await? else {
                break;
            };
            if commit
                .txns
                .iter()
                .any(|(id, txn)| *id == app && *txn == Some(epoch))
            {
                return Ok(Some(
                    OwnCommit::new(delta(v), epoch_u, krishiv_tags(&commit))
                        .with_table_id(table_id),
                ));
            }
            version = v.checked_sub(1);
        }
        // The mark is in the log state but the commit file that wrote it is gone: §8's marker
        // commits keep the live mark younger than the log retention, so this is not expected.
        Err(internal(format!(
            "the Delta table {} records epoch {epoch} for {what}, but no retained commit wrote it",
            self.label()
        )))
    }
}

impl MvTable for DeltaMvTable {
    fn check<'a>(
        &'a self,
        since: TableVersion,
        own: &'a SinkMark,
        table_id: &'a str,
    ) -> BoxFuture<'a, krishiv_exec::Result<TableCheck>> {
        self.run_check(since, own, table_id).boxed()
    }

    fn newest_own_commit<'a>(
        &'a self,
        own: &'a SinkMark,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<OwnCommit>>> {
        async move { self.run_newest(own.delta_app_id(), &own.to_string()).await }.boxed()
    }

    fn newest_rewind_commit<'a>(
        &'a self,
        mark: &'a RewindMark,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<OwnCommit>>> {
        async move {
            let app = mark.to_string();
            let found = self.run_newest(app.clone(), &app).await?;
            Ok(found.filter(|c| c.epoch == mark.epoch()))
        }
        .boxed()
    }
}

fn delta(version: u64) -> TableVersion {
    TableVersion::Delta { version }
}

/// The commit's `commitInfo.tags` whose keys start with `krishiv.`, sorted.
fn krishiv_tags(commit: &WinningCommit) -> Vec<(String, String)> {
    let mut tags: Vec<(String, String)> = commit
        .commit_info
        .as_ref()
        .and_then(|c| c.get("tags"))
        .and_then(Value::as_object)
        .map(|t| {
            t.iter()
                .filter(|(k, _)| k.starts_with("krishiv."))
                .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    tags.sort();
    tags
}

/// The table state a commit's `metaData` and `protocol` are compared with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LogState {
    pub(crate) id: String,
    /// The schema as a JSON value, column comments removed.
    pub(crate) schema: Value,
    pub(crate) partition_columns: Vec<String>,
    pub(crate) configuration: HashMap<String, String>,
    pub(crate) features: BTreeSet<String>,
    pub(crate) min_writer_version: i64,
}

impl LogState {
    pub(crate) fn of(snapshot: &Snapshot) -> Result<Self, KrishivError> {
        let tc = snapshot.table_configuration();
        let metadata = tc.metadata();
        let protocol = tc.protocol();
        let features = protocol
            .reader_features()
            .into_iter()
            .flatten()
            .chain(protocol.writer_features().into_iter().flatten())
            .map(ToString::to_string)
            .collect();
        Ok(Self {
            id: metadata.id().to_owned(),
            schema: parse_schema(metadata.schema_string())?,
            partition_columns: metadata.partition_columns().to_vec(),
            configuration: metadata.configuration().clone(),
            features,
            min_writer_version: i64::from(protocol.min_writer_version()),
        })
    }
}

fn parse_schema(text: &str) -> Result<Value, KrishivError> {
    let mut schema: Value = serde_json::from_str(text)
        .map_err(|e| internal(format!("a Delta schemaString is not JSON: {e}")))?;
    strip_comments(&mut schema);
    Ok(schema)
}

/// Removes `comment` from every field's metadata, at every nesting level.
fn strip_comments(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(Value::Object(meta)) = map.get_mut("metadata") {
                meta.remove("comment");
            }
            for v in map.values_mut() {
                strip_comments(v);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(strip_comments),
        _ => {}
    }
}

/// Classifies `commit`'s `metaData` and `protocol` against `state`, then moves `state` to the
/// commit's. `None`: nothing outside the MV allow-list changed. Of several changes in one
/// commit, the one whose full refresh is the strictest is named (refused, then absorbed, then
/// reverted).
pub(crate) fn classify(state: &mut LogState, commit: &WinningCommit) -> Option<MetadataChange> {
    let mut changes = Vec::new();
    if let Some(metadata) = &commit.metadata {
        metadata_changes(state, metadata, &mut changes);
    }
    if let Some(protocol) = &commit.protocol {
        let next: BTreeSet<String> = protocol.features().map(str::to_owned).collect();
        for feature in next.difference(&state.features) {
            if !ACCEPTED_FEATURES.contains(&feature.as_str()) {
                changes.push(MetadataChange::ProtocolFeature {
                    feature: feature.clone(),
                });
            }
        }
        let legacy = protocol.reader_features.is_none() && protocol.writer_features.is_none();
        if legacy && protocol.min_writer_version > state.min_writer_version {
            changes.push(MetadataChange::ProtocolFeature {
                feature: format!("minWriterVersion {}", protocol.min_writer_version),
            });
        }
        state.features = next;
        state.min_writer_version = protocol.min_writer_version;
    }
    changes.into_iter().min_by_key(rank)
}

fn rank(change: &MetadataChange) -> u8 {
    match change {
        MetadataChange::TableReplaced => 0,
        MetadataChange::Constraint(_) => 1,
        MetadataChange::ColumnMapping => 3,
        MetadataChange::Partitioning => 4,
        MetadataChange::ProtocolFeature { .. } => 5,
        MetadataChange::Schema => 6,
        MetadataChange::Property { .. } => 7,
        // `Unrecognized`, and a kind added later, rank as refused until classified here.
        _ => 2,
    }
}

fn metadata_changes(
    state: &mut LogState,
    metadata: &Map<String, Value>,
    out: &mut Vec<MetadataChange>,
) {
    let id = metadata.get("id").and_then(Value::as_str);
    let schema = metadata
        .get("schemaString")
        .and_then(Value::as_str)
        .map(parse_schema);
    let partitions: Option<Vec<String>> = metadata
        .get("partitionColumns")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });
    let configuration: HashMap<String, String> = metadata
        .get("configuration")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    let (Some(id), Some(Ok(schema)), Some(partitions)) = (id, schema, partitions) else {
        out.push(MetadataChange::Unrecognized {
            what: "a metaData action without a readable id, schema or partition columns".to_owned(),
        });
        return;
    };
    if id != state.id {
        out.push(MetadataChange::TableReplaced);
    }
    if partitions != state.partition_columns {
        out.push(MetadataChange::Partitioning);
    }
    if schema != state.schema {
        out.push(match tightened(&state.schema, &schema, "") {
            Some(column) => MetadataChange::Constraint(ConstraintChange::NotNull { column }),
            None => MetadataChange::Schema,
        });
    }
    property_changes(&state.configuration, &configuration, out);
    id.clone_into(&mut state.id);
    state.schema = schema;
    state.partition_columns = partitions;
    state.configuration = configuration;
}

fn property_changes(
    before: &HashMap<String, String>,
    after: &HashMap<String, String>,
    out: &mut Vec<MetadataChange>,
) {
    let truthy = |m: &HashMap<String, String>, k: &str| {
        m.get(k).is_some_and(|v| v.eq_ignore_ascii_case("true"))
    };
    let mut keys: BTreeSet<&String> = after.keys().collect();
    keys.extend(before.keys());
    for key in keys {
        if before.get(key) == after.get(key) {
            continue;
        }
        let added = after.contains_key(key);
        let turned_on = truthy(after, key) && !truthy(before, key);
        if let Some(name) = key.strip_prefix("delta.constraints.") {
            if added {
                out.push(MetadataChange::Constraint(ConstraintChange::Check {
                    name: name.to_owned(),
                }));
            }
        } else if key == "delta.columnMapping.mode" {
            let mode = |m: &HashMap<String, String>| {
                m.get(key)
                    .map_or("none".to_owned(), |v| v.to_ascii_lowercase())
            };
            if mode(before) != mode(after) {
                out.push(MetadataChange::ColumnMapping);
            }
        } else if key == "delta.enableChangeDataFeed" || key == "delta.appendOnly" {
            if turned_on {
                out.push(MetadataChange::Property { key: key.clone() });
            }
        } else if key == "delta.enableDeletionVectors" {
            // §2.4 keeps deletion vectors on: without them a retraction cannot be applied.
            if truthy(before, key) && !truthy(after, key) {
                out.push(MetadataChange::Property { key: key.clone() });
            }
        } else if key == "delta.enableRowTracking" {
            if turned_on {
                out.push(MetadataChange::ProtocolFeature {
                    feature: "rowTracking".to_owned(),
                });
            }
        } else if key == "delta.enableInCommitTimestamps" {
            if turned_on {
                out.push(MetadataChange::ProtocolFeature {
                    feature: "inCommitTimestamp".to_owned(),
                });
            }
        } else if key.starts_with("delta.universalFormat.")
            || key.starts_with("delta.enableIcebergCompatV")
        {
            out.push(MetadataChange::Unrecognized {
                what: format!("property `{key}` changed"),
            });
        }
        // Every other property (the transaction retention, checkpoints,
        // `delta.columnMapping.maxColumnId`, user properties) is accepted.
    }
}

/// The first column (dotted path; `element`, `key`, `value` inside arrays and maps) whose
/// nullability goes from nullable to non-nullable between `before` and `after`, matched by
/// name.
fn tightened(before: &Value, after: &Value, path: &str) -> Option<String> {
    let kind = |v: &Value| v.get("type").and_then(Value::as_str).map(str::to_owned);
    match (kind(before).as_deref(), kind(after).as_deref()) {
        (Some("struct"), Some("struct")) => {
            let fields = |v: &Value| v.get("fields").and_then(Value::as_array).cloned();
            let (old, new) = (fields(before)?, fields(after)?);
            for n in &new {
                let name = n.get("name").and_then(Value::as_str)?;
                let Some(o) = old
                    .iter()
                    .find(|o| o.get("name").and_then(Value::as_str) == Some(name))
                else {
                    continue;
                };
                let at = join(path, name);
                if nullable(o, "nullable") && !nullable(n, "nullable") {
                    return Some(at);
                }
                if let (Some(old_ty), Some(new_ty)) = (o.get("type"), n.get("type"))
                    && let Some(found) = tightened(old_ty, new_ty, &at)
                {
                    return Some(found);
                }
            }
            None
        }
        (Some("array"), Some("array")) => {
            let at = join(path, "element");
            if nullable(before, "containsNull") && !nullable(after, "containsNull") {
                return Some(at);
            }
            tightened(before.get("elementType")?, after.get("elementType")?, &at)
        }
        (Some("map"), Some("map")) => {
            let at = join(path, "value");
            if nullable(before, "valueContainsNull") && !nullable(after, "valueContainsNull") {
                return Some(at);
            }
            tightened(
                before.get("keyType")?,
                after.get("keyType")?,
                &join(path, "key"),
            )
            .or_else(|| tightened(before.get("valueType")?, after.get("valueType")?, &at))
        }
        _ => None,
    }
}

fn nullable(v: &Value, key: &str) -> bool {
    v.get(key).and_then(Value::as_bool).unwrap_or(true)
}

fn join(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_owned()
    } else {
        format!("{path}.{name}")
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

#[cfg(test)]
mod tests;

/// The version a `_delta_log/<20 digits>.json` url names; `None` for any other file.
fn commit_version(url: &Url) -> Option<u64> {
    let name = url.path_segments()?.next_back()?;
    let stem = name.strip_suffix(".json")?;
    if stem.len() == 20 && stem.bytes().all(|b| b.is_ascii_digit()) {
        stem.parse().ok()
    } else {
        None
    }
}
