// SPDX-License-Identifier: Apache-2.0
//! One Iceberg table as the dynamic sink's commit loop sees it ([`super::attempt::Table`]): loads
//! that keep no snapshot list, one append per request, and which error means what.
//!
//! `commit.rs`'s `commit_append` is not used here: it resends an attempt whose answer was lost.
//! This sink sends each attempt once and then reads the branch again, because its marks say what
//! landed.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, TableMetadata, TableMetadataBuilder};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivStreamCommitMarkLost, KrishivStreamStagedFileMissing,
};
use krishiv_exec::files::PathLocator;
use krishiv_exec::mv_table::{SINK_FENCE, SinkCommitObserver, SinkCommitted, SinkFence};
use krishiv_io::IoContext;

use super::super::append::{
    MAIN_BRANCH, NewManifests, QUERY_ID_PROP, WriteIds, prepare_attempt, write_new_manifests,
};
use super::super::commit::{Budget, CommitContext, CommitOutcome, CommitTable, refused_error};
use super::super::commit_turn;
use super::super::data_file::data_file;
use super::super::filter::widen_partition;
use super::super::sink::{random_uuid, snapshot_id};
use super::super::storage::delete_or_warn;
use super::attempt::{History, Refused, Table};
use super::decide::Node;
use super::defer::Files;
use super::group::Failure;
use super::intent::{IntentId, TableIntent};
use super::intent_writer::{IntentStore, IntentWriter};
use super::records::{RecordsError, missing_files};
use super::staged::StagedFile;

/// The summary value that names the sink within its query.
pub(crate) const SINK_ID_PROP: &str = "krishiv.sink-id";
/// The summary value with the newest group a snapshot holds: the sink's mark.
pub(crate) const EPOCH_PROP: &str = "krishiv.epoch";

/// What catalogs say about a table that does not exist, as `krishiv-catalogs` writes it: REST
/// catalogs, then the ones that store a pointer (Glue, Hive, SQL).
pub(crate) const NO_SUCH_TABLE: [&str; 2] = [
    "the catalog has no such table",
    "the table no longer exists",
];

/// Which groups of the query are closed: S0's `commits/<c>` markers.
#[async_trait]
pub(crate) trait ClosedGroups: Send + Sync {
    /// Whether `group` was committed as a whole.
    async fn closed(&self, group: u64) -> Result<bool, KrishivError>;
}

/// What every table of one sink shares.
pub(crate) struct SinkContext<'a, S> {
    /// How a commit is sent.
    pub(crate) commit: CommitContext<'a>,
    /// Where staged files are looked up.
    pub(crate) io: &'a IoContext,
    /// Resolves the staged files' URLs.
    pub(crate) paths: &'a dyn PathLocator,
    /// The query's closed groups.
    pub(crate) closed: &'a dyn ClosedGroups,
    /// Writes the intents, many tables to a file.
    pub(crate) intents: &'a IntentWriter<S>,
    /// The query's id, in each snapshot.
    pub(crate) query_id: &'a str,
    /// The sink's id, in each snapshot.
    pub(crate) sink_id: &'a str,
    /// The start's writer token. Every state a table is loaded in is compared with it, and every
    /// append stores it. `None`: no check.
    pub(crate) fence: Option<&'a SinkFence>,
    /// Who is told about each append to the main branch.
    pub(crate) told: Option<Told<'a>>,
}

/// The sink's observer, and the name it knows the table by.
pub(crate) struct Told<'a> {
    pub(crate) observer: &'a dyn SinkCommitObserver,
    /// The table's name in the sink's catalog, quoted where SQL needs it.
    pub(crate) table: String,
}

/// One table of the sink.
pub(crate) struct SinkTable<'a, S> {
    /// What the sink's tables share.
    pub(crate) sink: &'a SinkContext<'a, S>,
    /// The table in its catalog.
    pub(crate) catalog: &'a dyn CommitTable,
    /// The uuid its files were written for.
    pub(crate) uuid: &'a str,
    /// The branch written to.
    pub(crate) branch: &'a str,
}

/// What is kept of a table between two groups: no snapshot list, only the branch from its head
/// back to the newest mark.
#[derive(Debug)]
pub(crate) struct Loaded {
    metadata: TableMetadata,
    head: Option<i64>,
    nodes: BTreeMap<i64, Node>,
}

impl History for Loaded {
    fn head(&self) -> Option<i64> {
        self.head
    }

    fn node(&self, id: i64) -> Option<Node> {
        self.nodes.get(&id).copied()
    }
}

impl Loaded {
    /// The table's metadata, with the branch's head and the current snapshot only.
    pub(crate) fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    fn marked(&self) -> bool {
        self.nodes.values().any(|n| n.mark.is_some())
    }
}

/// The class of a failed request, from its error.
///
/// A catalog reports a missing table and an unreachable server with one error class, so the
/// reason's text decides. An unknown text is [`Failure::Passing`]: the table is deferred and tried
/// again, and `dynamicMaxDeferAge` ends that.
pub(crate) fn failure(error: KrishivError) -> Failure<KrishivError> {
    let denied_state = error.sql_state() == Some("42501");
    let reason = error
        .message_parameters()
        .iter()
        .find(|(name, _)| *name == "reason")
        .map(|(_, value)| value.as_str())
        .unwrap_or_default();
    if NO_SUCH_TABLE.contains(&reason) {
        return Failure::Lasting(error);
    }
    let denied = denied_state
        || ["HTTP 401", "HTTP 403"]
            .iter()
            .any(|status| reason.contains(status));
    Failure::Passing { denied, error }
}

fn internal(message: String) -> KrishivError {
    KrishivError::from(InternalError { message })
}

/// The failure of reading or writing the sink's own records. Only storage may recover; a record
/// that another run wrote or that does not parse needs the operator.
pub(crate) fn records_failure(error: RecordsError) -> Failure<KrishivError> {
    match error {
        RecordsError::Storage(error) => Failure::Passing {
            denied: false,
            error,
        },
        other => Failure::Undecided(internal(other.to_string())),
    }
}

pub(super) fn shared_failure(error: Arc<RecordsError>) -> Failure<KrishivError> {
    match Arc::try_unwrap(error) {
        Ok(error) => records_failure(error),
        // Other tables of the same intent file hold the error too.
        Err(shared) => {
            let error = internal(shared.to_string());
            if matches!(*shared, RecordsError::Storage(_)) {
                Failure::Passing {
                    denied: false,
                    error,
                }
            } else {
                Failure::Undecided(error)
            }
        }
    }
}

impl<S> SinkTable<'_, S> {
    /// The mark in a snapshot's summary, if this query and sink wrote it.
    fn mark(&self, summary: &HashMap<String, String>) -> Option<u64> {
        let is = |key: &str, value: &str| summary.get(key).is_some_and(|v| v == value);
        if is(QUERY_ID_PROP, self.sink.query_id) && is(SINK_ID_PROP, self.sink.sink_id) {
            summary.get(EPOCH_PROP)?.parse().ok()
        } else {
            None
        }
    }

    /// Checks that `metadata` is the table the files were written for and keeps what the loop
    /// needs of it.
    fn keep(&self, metadata: TableMetadata) -> Result<Loaded, Failure<KrishivError>> {
        let uuid = metadata.uuid().to_string();
        if uuid != self.uuid {
            return Err(Failure::Lasting(internal(format!(
                "the table {} was dropped and created again: the stream's files are for the table \
                 with the uuid {}, and the table now has {uuid}",
                self.catalog.name(),
                self.uuid
            ))));
        }
        // Before the marks are read: a replaced run must not hear that its group has landed.
        if let Some(fence) = self.sink.fence {
            let stored = metadata.properties().get(&fence.property());
            fence
                .admit_text(&self.catalog.name(), stored.map(String::as_str))
                .map_err(Failure::Undecided)?;
        }
        let head = metadata
            .snapshot_for_ref(self.branch)
            .map(|s| s.snapshot_id());
        if head.is_none() && metadata.snapshots().next().is_some() {
            // An append would start the branch at the current snapshot.
            return Err(Failure::Lasting(internal(format!(
                "the table {} has no branch {:?}",
                self.catalog.name(),
                self.branch
            ))));
        }
        let mut nodes = BTreeMap::new();
        let mut at = head;
        while let Some(snapshot) = at.and_then(|id| metadata.snapshot_by_id(id)) {
            let node = Node {
                parent: snapshot.parent_snapshot_id(),
                mark: self.mark(&snapshot.summary().additional_properties),
            };
            // A snapshot already seen: metadata with a cycle must not hang the commit.
            if nodes.insert(snapshot.snapshot_id(), node).is_some() || node.mark.is_some() {
                break;
            }
            at = node.parent;
        }
        let metadata = self.trim(metadata, head)?;
        Ok(Loaded {
            metadata,
            head,
            nodes,
        })
    }

    /// Drops every snapshot but the branch's head and the current one. The refs of the others go
    /// with them, in this copy only: a commit sends requirements and updates, never the metadata.
    fn trim(
        &self,
        metadata: TableMetadata,
        head: Option<i64>,
    ) -> Result<TableMetadata, Failure<KrishivError>> {
        let current = metadata.current_snapshot_id();
        let drop: Vec<i64> = metadata
            .snapshots()
            .map(|s| s.snapshot_id())
            .filter(|id| Some(*id) != head && Some(*id) != current)
            .collect();
        if drop.is_empty() {
            return Ok(metadata);
        }
        TableMetadataBuilder::new_from_metadata(metadata, None)
            .remove_snapshots(&drop)
            .build()
            .map(|built| built.metadata)
            .map_err(|e| {
                Failure::Lasting(internal(format!(
                    "the metadata of the table {} cannot be reduced to its branch: {e}",
                    self.catalog.name()
                )))
            })
    }

    /// Keeps the state that has this sink's `snapshot` and tells the observer about it. A state
    /// that cannot be used tells nobody: the next load decides what landed.
    fn landed(
        &self,
        after: TableMetadata,
        snapshot: i64,
        sections: &[Files<StagedFile>],
    ) -> Result<Loaded, Failure<KrishivError>> {
        let kept = self.keep(after)?;
        if let Some(told) = self
            .sink
            .told
            .as_ref()
            .filter(|_| self.branch == MAIN_BRANCH)
        {
            let files = sections.iter().flat_map(|s| &s.files);
            let sizes: Vec<u64> = files.map(StagedFile::size).collect();
            if !sizes.is_empty() {
                let commit = SinkCommitted::new(self.uuid, snapshot, &sizes);
                told.observer.committed(&commit.of_table(&told.table));
            }
        }
        Ok(kept)
    }

    /// The manifest entries of the sections' files, in the sections' order. A partition column may
    /// have been widened since a file was staged, so its values take the column's type of today.
    fn entries(
        &self,
        metadata: &TableMetadata,
        sections: &[Files<StagedFile>],
    ) -> Result<Vec<(i32, iceberg::spec::DataFile)>, KrishivError> {
        let mut entries = Vec::with_capacity(sections.iter().map(|s| s.files.len()).sum());
        for section in sections {
            let schema = metadata.schema_by_id(section.schema_id).ok_or_else(|| {
                internal(format!(
                    "the table {} no longer has the schema {} its files were written with",
                    self.catalog.name(),
                    section.schema_id
                ))
            })?;
            for file in &section.files {
                let written = file.written(metadata, section.schema_id, section.spec_id)?;
                let file = data_file(&written, schema)?;
                let file = widen_partition(file, metadata, section.spec_id)?;
                entries.push((section.spec_id, file));
            }
        }
        Ok(entries)
    }
}

/// Deletes the metadata files of an attempt that is known not to be in the table. Its data files
/// stay: the next attempt, or a deferred one, commits them. A file that cannot be deleted is left
/// to the orphan cleanup.
async fn delete_attempt(io: &FileIO, new: &NewManifests, list: Option<&str>) {
    let manifests = new.manifests.iter().map(|m| m.manifest_path.as_str());
    for path in manifests
        .chain(new.merged.iter().map(String::as_str))
        .chain(list)
    {
        delete_or_warn(io, path).await;
    }
}

impl<S: IntentStore + Send> Table for SinkTable<'_, S> {
    type File = StagedFile;
    type Loaded = Loaded;
    type Error = KrishivError;

    async fn load(&self) -> Result<Loaded, Failure<KrishivError>> {
        let metadata = self.catalog.load(false).await.map_err(failure)?;
        // Only v1 tables may hold snapshots while their sequence number is 0.
        let new_table = metadata.last_sequence_number() == 0
            && metadata.format_version() != FormatVersion::V1
            && metadata.snapshots().next().is_none();
        let light = self.keep(metadata)?;
        if light.marked() || new_table {
            return Ok(light);
        }
        // The head is not ours, so the walk needs the snapshots behind it.
        self.keep(self.catalog.load(true).await.map_err(failure)?)
    }

    async fn closed(&self, group: u64) -> Result<bool, Failure<KrishivError>> {
        self.sink
            .closed
            .closed(group)
            .await
            .map_err(|error| Failure::Passing {
                denied: false,
                error,
            })
    }

    async fn check_files(
        &self,
        sections: &[&Files<StagedFile>],
    ) -> Result<(), Failure<KrishivError>> {
        let urls = sections
            .iter()
            .flat_map(|s| s.files.iter().map(StagedFile::location));
        let missing = missing_files(self.sink.io, self.sink.paths, urls)
            .await
            .map_err(records_failure)?;
        let gone: BTreeSet<&str> = missing.iter().map(String::as_str).collect();
        let first = sections
            .iter()
            .filter_map(|s| {
                let file = s.files.iter().find(|f| gone.contains(f.location()))?;
                Some((s.epoch, file.location()))
            })
            .min();
        match first {
            None => Ok(()),
            Some((epoch, path)) => Err(Failure::Undecided(KrishivError::from(
                KrishivStreamStagedFileMissing {
                    epoch: epoch.to_string(),
                    table: self.catalog.name(),
                    count: gone.len().to_string(),
                    path: path.to_owned(),
                },
            ))),
        }
    }

    async fn number_above(&self, n: u64) {
        self.sink.intents.above(n).await;
    }

    async fn write_intent(
        &self,
        group: u64,
        intent: TableIntent,
    ) -> Result<IntentId, Failure<KrishivError>> {
        self.sink
            .intents
            .write(group, intent)
            .await
            .map_err(shared_failure)
    }

    async fn append(
        &self,
        on: &Loaded,
        mark: u64,
        sections: &[Files<StagedFile>],
    ) -> Result<Loaded, Refused<KrishivError>> {
        let CommitContext {
            io,
            clock,
            max_metadata_bytes,
        } = self.sink.commit;
        let metadata = &on.metadata;
        let entries = self
            .entries(metadata, sections)
            .map_err(|e| Refused::Failed(Failure::Lasting(e)))?;
        let write_id = random_uuid();
        let mut written = Vec::new();
        let made = write_new_manifests(
            io,
            metadata,
            entries,
            snapshot_id(metadata),
            &write_id,
            &mut written,
        )
        .await;
        let mut new = match made {
            Ok(new) => new,
            Err(e) => {
                for path in &written {
                    delete_or_warn(io, path).await;
                }
                return Err(Refused::Failed(failure(e)));
            }
        };
        let mut extra = vec![
            (SINK_ID_PROP, self.sink.sink_id.to_owned()),
            (EPOCH_PROP, mark.to_string()),
        ];
        if let Some(fence) = self.sink.fence {
            extra.push((SINK_FENCE, fence.to_tag()));
            new.properties.push((fence.property(), fence.to_text()));
        }
        let ids = WriteIds {
            branch: self.branch,
            write_id: &write_id,
            query_id: Some(self.sink.query_id),
            idempotency_key: None,
            extra: &extra,
        };
        let at_ms = clock.now_ms().max(metadata.last_updated_ms());
        let attempt =
            match prepare_attempt(io, metadata, &mut new, ids, at_ms, max_metadata_bytes).await {
                Ok(attempt) => attempt,
                Err(e) => {
                    delete_attempt(io, &new, None).await;
                    return Err(Refused::Failed(failure(e)));
                }
            };
        let list = attempt.snapshot.manifest_list().to_owned();
        let snapshot = attempt.snapshot.snapshot_id();
        let unusable = |e| match e {
            Failure::Passing { error, .. }
            | Failure::Lasting(error)
            | Failure::Undecided(error) => Refused::Unknown(error),
        };
        let outcome = {
            // A compaction of this process holds the turn from its load to its answer, and would
            // lose every attempt to a stream that does not wait for it.
            let _turn = commit_turn::turn(self.uuid, clock).await;
            self.catalog
                .commit(attempt.requirements, attempt.updates)
                .await
        };
        match outcome {
            // The commit is in the table. If its answer cannot be used, the next load decides.
            CommitOutcome::Committed(after) => {
                self.landed(*after, snapshot, sections).map_err(unusable)
            }
            // Final: never sent again. One look, as an earlier copy of the request may be in the
            // table; without an answer to it the files stay.
            CommitOutcome::Refused { class, status } => {
                match self.catalog.load(true).await {
                    Ok(now) if now.snapshot_by_id(snapshot).is_some() => {
                        return self.landed(now, snapshot, sections).map_err(unusable);
                    }
                    Ok(_) => delete_attempt(io, &new, Some(&list)).await,
                    Err(_) => {}
                }
                let refused = refused_error(self.catalog.name(), class, status);
                Err(Refused::Failed(Failure::Undecided(refused)))
            }
            // The files stay: the answer may be to a retried copy of a request that committed,
            // and the table then reads them.
            CommitOutcome::Conflict { .. } => Err(Refused::Conflict(internal(format!(
                "other writers kept committing to the table {} while the stream did",
                self.catalog.name()
            )))),
            CommitOutcome::Unknown(reason) => Err(Refused::Unknown(internal(format!(
                "a commit to the table {} was not answered: {reason}",
                self.catalog.name()
            )))),
            CommitOutcome::Failed(e) => {
                delete_attempt(io, &new, Some(&list)).await;
                Err(Refused::Failed(failure(e)))
            }
        }
    }

    async fn wait(&self, on: &Loaded, attempts: u32) -> bool {
        let Ok(budget) = Budget::from_properties(on.metadata.properties()) else {
            return false;
        };
        if attempts > budget.num_retries {
            return false;
        }
        let clock = self.sink.commit.clock;
        clock.sleep(budget.retry.wait(attempts, clock)).await;
        true
    }

    fn lost_mark(&self, epochs: &BTreeSet<u64>) -> KrishivError {
        lost_mark(
            self.catalog.name(),
            self.sink.query_id,
            self.sink.sink_id,
            epochs,
        )
    }
}

/// The error for epochs of which nothing says whether they are in the table.
pub(super) fn lost_mark(
    table: String,
    query: &str,
    sink: &str,
    epochs: &BTreeSet<u64>,
) -> KrishivError {
    let epochs: Vec<String> = epochs.iter().map(u64::to_string).collect();
    let epochs = epochs.join(", ");
    KrishivError::from(KrishivStreamCommitMarkLost {
        table,
        query: query.to_owned(),
        sink: sink.to_owned(),
        group: epochs.clone(),
        stored: "not found".to_owned(),
        expected: epochs,
    })
}

#[cfg(test)]
pub(crate) mod tests;
