// SPDX-License-Identifier: Apache-2.0
//! A stream sink's table put back to an earlier version (`P4-FEB-1-writer-token.md` §4), the
//! [`MvSink::restore`](krishiv_exec::mv_table::MvSink::restore) of [`DeltaMvTable`].
//!
//! One commit (`RESTORE`) does all of it: a `remove` of every live file the version did not hold,
//! an `add` of every file it held that is gone, as it was there, the version's schema when it
//! differs, and the `txn`s of the sink's mark at the restored epoch and of the start's writer
//! token. The commit is made on a table that is still at the version too, so it always shows that
//! this start took the table over. An older run's commit in flight loses its version, reads the
//! token and is refused.
//!
//! - The mark goes **down**: the newest `txn` of an app id is the one that counts, so the epochs
//!   after the restored one are written again.
//! - Everything after the version is undone, other writers' commits too. Any commit that lands
//!   first is a lost race ([`Restore`]): the restore is planned again on the new head.
//! - The table keeps its id, properties and protocol. Refused: another partitioning, column
//!   mapping mode or set of `CHECK` constraints than the version's; another schema on a table with
//!   column mapping or clustering; an append-only or change-data-feed table; a file or deletion
//!   vector to put back that a `VACUUM` deleted; `delta.setTransactionRetentionDuration` at the
//!   head or at the version, whose reader skips an expired `txn`, so that neither an earlier
//!   restore nor the version's epoch could be told.
//! - A checkpoint made while that property was set lacks the expired `txn`s for good, also after
//!   the property is gone. So a `txn` that a snapshot does not show is looked for in the commit
//!   files, which keep it ([`DeltaMvTable::last_txn`]); when log cleanup deleted some of them, its
//!   absence is not proven and the restore is refused.
//! - That holds for the writer token and the writer of a newer run as well: its commits above the
//!   version are found in their files ([`DeltaMvTable::restored_above`]), and the older start is
//!   fenced. At or below the version there is none to look for: a run takes its token after the
//!   checkpoint that names the version was made.
//! - A repeated restore of the same start (scope, sink, token, generation, version) finds the
//!   first by its idempotency key and answers `NoOp`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray};
use arrow_schema::DataType;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::{KernelError, SnapshotRef, StorageHandler as _};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::mv_table::{MetadataChange, MvCommit, SinkCommit, TableCheck, TableVersion};

use super::sink::{RETENTION, is_conflict, lost_race, sink_txn};
use super::{DeltaMvTable, LogState, delta, internal};
use crate::commit::actions::{
    MetadataChange as NewMetadata, Restore, TableActions, evolve_metadata,
};
use crate::commit::{
    CommitOperation, ReadSet, SinkTxn, StagedCommit, StagedRemoves, commit, idempotency_app_id,
};
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write};
use crate::write::files::file_uuid;
use crate::write::sink::select_removes;

fn refused(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

/// What the commit files of some versions say about an app id.
enum LastTxn {
    /// The epoch of its newest `txn`.
    At { epoch: i64 },
    /// None of them has one.
    Never,
    /// None of the newer ones has one, and this one is gone.
    Unknown { missing: u64 },
}

/// The files and schema one restore commit changes.
struct Difference {
    removes: Vec<StagedRemoves>,
    actions: TableActions,
    metrics: Vec<(String, Option<String>)>,
}

impl DeltaMvTable {
    /// Puts the table back to the version `to` (module docs).
    pub(super) async fn run_restore(
        &self,
        commit_of: &MvCommit,
        table_id: &str,
        to: &TableVersion,
    ) -> Result<SinkCommit, KrishivError> {
        let w = self.writer()?;
        let name = self.label();
        let Some(fence) = commit_of.fence().filter(|f| f.token().is_some()) else {
            return Err(refused(format!(
                "restoring the Delta table {name} for a stream without a writer token"
            )));
        };
        let TableVersion::Delta { version: target } = to else {
            return Err(refused(format!(
                "restoring the Delta table {name} to a version it does not have"
            )));
        };
        let target = *target;
        let txn = sink_txn(commit_of)?;
        let key = format!("restore:{}={}:{target}", fence.property(), fence.to_text());
        // This start's earlier restore, looked up as a sink mark is: after the fence's check, so
        // a replaced start does not learn "already done".
        let done_before = SinkTxn {
            app_id: idempotency_app_id(&key),
            version: 1,
            ..txn.clone()
        };
        let started = Instant::now();
        let mut attempt = 0_u64;
        loop {
            attempt += 1;
            let snapshot = self.latest().await?;
            let state = LogState::of(&snapshot)?;
            if state.id != table_id {
                let head = delta(snapshot.version());
                return Ok(SinkCommit::NotClean(TableCheck::MetadataChanged {
                    version: head.clone(),
                    head,
                    change: MetadataChange::TableReplaced,
                    writer: None,
                }));
            }
            // The keys looked up below are `txn`s, which such a table forgets: a repeated restore
            // would undo what was written since, and a version could hide the epochs it holds.
            if state.configuration.contains_key(RETENTION) {
                return Err(self.forgets(snapshot.version()));
            }
            if self.holds_mark(&snapshot, &done_before).await? {
                return self.restored_before(&done_before, snapshot.version()).await;
            }
            if let Some(version) = self
                .restored_above(target, snapshot.version(), &done_before)
                .await?
            {
                return Ok(SinkCommit::NoOp {
                    version: delta(version),
                });
            }
            check_write(&name, &WriteProtocol::of(&snapshot))?;
            let restored = self.snapshot(target).await?;
            self.check_target(&restored, &state, &txn).await?;
            let Difference {
                removes,
                actions,
                metrics,
            } = self.difference(&snapshot, &restored, &state).await?;
            let staged = StagedCommit {
                table: name.clone(),
                write_id: file_uuid(),
                idempotency_key: Some(key.clone()),
                ingest_marks: krishiv_exec::planner::IngestMarks::default(),
                operation: CommitOperation::Custom("RESTORE"),
                operation_parameters: vec![
                    ("version".to_owned(), Some(target.to_string())),
                    ("timestamp".to_owned(), None),
                ],
                operation_metrics: metrics,
                adds: Vec::new(),
                removes,
                dv_updates: Vec::new(),
                dv_descriptors: HashMap::new(),
                read_set: ReadSet {
                    whole_table: true,
                    ..ReadSet::default()
                },
                user_metadata: None,
                actions,
                sink: Some(txn.clone()),
                ingest_marks: krishiv_exec::planner::IngestMarks::default(),
            };
            #[cfg(test)]
            super::test_hooks::before_commit(self.engine.table_root());
            if attempt > 1 && started.elapsed() >= w.retry.timeout {
                return Err(lost_race(snapshot.version() + 1));
            }
            let lost = match commit(&self.engine, snapshot, staged, w.retry).await {
                Ok(done) if done.deduplicated => {
                    return self.restored_before(&done_before, done.version).await;
                }
                Ok(done) => {
                    return Ok(SinkCommit::Committed {
                        version: delta(done.version),
                    });
                }
                Err(e) if is_conflict(&e) => e,
                Err(e) => return Err(e),
            };
            if attempt > w.retry.max_attempts || started.elapsed() >= w.retry.timeout {
                return Err(lost);
            }
        }
    }

    /// The refusal of a table that has [`RETENTION`] at `version`.
    fn forgets(&self, version: u64) -> KrishivError {
        refused(format!(
            "restoring the Delta table {}, which sets {RETENTION} at version {version}: the \
             stream's record of what it wrote can expire there",
            self.label()
        ))
    }

    /// The refusal of a restore to `version` for the commit file `missing`.
    fn cleaned_up(&self, version: u64, missing: u64) -> KrishivError {
        refused(format!(
            "restoring the Delta table {} to version {version}: its checkpoints do not show what \
             the stream wrote, and the commit file of version {missing}, which could, was deleted",
            self.label()
        ))
    }

    /// The version of this start's earlier restore `key` to `target`, from the commit files above
    /// `target` up to `head`. What no checkpoint shows any more is there: first the sink's
    /// newest writer and the fence of each of its commits are checked. The newest fence is not
    /// enough: with the record of a newer run expired, an older run may have written after it.
    ///
    /// # Errors
    /// A newer run's commit; a commit file that is gone, so that neither is proven absent.
    async fn restored_above(
        &self,
        target: u64,
        head: u64,
        key: &SinkTxn,
    ) -> Result<Option<u64>, KrishivError> {
        // The newest `txn` of each app id. A restore's commit has its run's writer and fence, so
        // nothing below it matters.
        let mut newest: Vec<(String, Option<i64>)> = Vec::new();
        let (mut done, mut missing) = (None, None);
        let name = self.label();
        for version in (target.saturating_add(1)..=head).rev() {
            let Some(commit) = self.read(version).await? else {
                missing = Some(version);
                break;
            };
            if let Some(fence) = &key.fence {
                fence.check_txns(&commit.txns, &name)?;
            }
            for txn in commit.txns {
                if newest.iter().all(|(id, _)| *id != txn.0) {
                    newest.push(txn);
                }
            }
            if newest.iter().any(|(id, _)| *id == key.app_id) {
                done = Some(version);
                break;
            }
        }
        if let Some(writer) = &key.writer {
            writer.check_txns(&newest, &name)?;
        }
        match missing {
            Some(missing) => Err(self.cleaned_up(target, missing)),
            None => Ok(done),
        }
    }

    /// The newest `txn` of `app` in the commit files of `versions`, which no checkpoint shortens.
    async fn last_txn(
        &self,
        app: &str,
        versions: RangeInclusive<u64>,
    ) -> Result<LastTxn, KrishivError> {
        for version in versions.rev() {
            let Some(commit) = self.read(version).await? else {
                return Ok(LastTxn::Unknown { missing: version });
            };
            let txn = commit.txns.iter().find(|(id, _)| id == app);
            if let Some(epoch) = txn.and_then(|(_, epoch)| *epoch) {
                return Ok(LastTxn::At { epoch });
            }
        }
        Ok(LastTxn::Never)
    }

    async fn restored_before(&self, key: &SinkTxn, head: u64) -> Result<SinkCommit, KrishivError> {
        let version = self.marked_version(&key.app_id, key.version, head).await;
        Ok(SinkCommit::NoOp {
            version: delta(version),
        })
    }

    /// Refuses a version the table cannot be put back to, and one that holds an epoch of the
    /// sink above the restore's: the start would write that epoch's rows a second time.
    async fn check_target(
        &self,
        restored: &SnapshotRef,
        head: &LogState,
        txn: &SinkTxn,
    ) -> Result<(), KrishivError> {
        let (name, version) = (self.label(), restored.version());
        let no = |why: &str| {
            Err(refused(format!(
                "restoring the Delta table {name} to version {version}{why}"
            )))
        };
        let state = LogState::of(restored)?;
        if state.id != head.id {
            return no(", which belongs to a table that was replaced since");
        }
        if state.configuration.contains_key(RETENTION) {
            return Err(self.forgets(version));
        }
        let on = |key: &str| {
            (head.configuration.get(key)).is_some_and(|v| v.eq_ignore_ascii_case("true"))
        };
        if on("delta.appendOnly") {
            return no(": the table is append-only");
        }
        if on("delta.enableChangeDataFeed") {
            return no(": the table has a change data feed");
        }
        if state.partition_columns != head.partition_columns {
            return no(", which has another partitioning");
        }
        if mapping_mode(&state) != mapping_mode(head) {
            return no(", which has another column mapping mode");
        }
        if constraints(&state) != constraints(head) {
            return no(", which has other CHECK constraints");
        }
        let schemas_differ = state.schema != head.schema;
        if schemas_differ && mapping_mode(head) != "none" {
            return no(", which has another schema, on a table with column mapping");
        }
        if schemas_differ && head.features.contains("clustering") {
            return no(", which has another schema, on a clustered table");
        }
        let (s, app, label) = (Arc::clone(restored), txn.app_id.clone(), name.clone());
        let held = self
            .engine
            .delta_blocking(move |e| {
                s.get_app_id_version(&app, e)
                    .map_err(|err| from_kernel(&err, &label))
            })
            .await??;
        let held = match held {
            Some(epoch) => Some(epoch),
            None => match self.last_txn(&txn.app_id, 0..=version).await? {
                LastTxn::At { epoch } => Some(epoch),
                LastTxn::Never => None,
                LastTxn::Unknown { missing } => return Err(self.cleaned_up(version, missing)),
            },
        };
        match held {
            Some(epoch) if epoch > txn.version => no(&format!(
                ", which holds epoch {epoch} of the stream, for a start after epoch {}",
                txn.version
            )),
            _ => Ok(()),
        }
    }

    /// What takes the table from `head` back to `restored`.
    async fn difference(
        &self,
        head: &SnapshotRef,
        restored: &SnapshotRef,
        state: &LogState,
    ) -> Result<Difference, KrishivError> {
        let (head, restored) = (Arc::clone(head), Arc::clone(restored));
        let (name, partitions) = (self.label(), state.partition_columns.clone());
        let vectors = state.features.contains("deletionVectors");
        self.engine
            .delta_blocking(move |e| {
                let live = Files::of(e, &head, &name, &partitions)?;
                let wanted = Files::of(e, &restored, &name, &partitions)?;
                let (removes, removed) = live.without(&wanted);
                let (adds, added) = wanted.without(&live);
                check_present(e, &added, vectors, &name, restored.version())?;
                let new = restored.table_configuration().metadata();
                let old = head.table_configuration().metadata();
                let metadata = if new.schema_string() == old.schema_string() {
                    None
                } else {
                    let evolved = evolve_metadata(old, Some(&restored.schema()), None, None)?;
                    Some(NewMetadata::Replace(evolved))
                };
                let bytes = |files: &[File]| files.iter().map(|f| f.size).sum::<i64>().to_string();
                let metrics = [
                    ("tableSizeAfterRestore", bytes(&wanted.files)),
                    ("numOfFilesAfterRestore", wanted.files.len().to_string()),
                    ("numRemovedFiles", removed.len().to_string()),
                    ("numRestoredFiles", added.len().to_string()),
                    ("removedFilesSize", bytes(&removed)),
                    ("restoredFilesSize", bytes(&added)),
                ];
                Ok(Difference {
                    removes,
                    actions: TableActions {
                        metadata,
                        restore: Some(Restore { adds }),
                        ..TableActions::default()
                    },
                    metrics: metrics.map(|(k, v)| (k.to_owned(), Some(v))).into(),
                })
            })
            .await?
    }
}

fn mapping_mode(state: &LogState) -> &str {
    (state.configuration.get("delta.columnMapping.mode")).map_or("none", String::as_str)
}

fn constraints(state: &LogState) -> BTreeMap<&String, &String> {
    (state.configuration.iter())
        .filter(|(k, _)| k.starts_with("delta.constraints."))
        .collect()
}

/// One live file: Delta tells files apart by path and deletion vector.
#[derive(Debug, Clone)]
struct File {
    path: String,
    vector: Option<DeletionVectorDescriptor>,
    size: i64,
}

impl File {
    fn key(&self) -> (String, Option<String>) {
        let id = |v: &DeletionVectorDescriptor| {
            format!("{}{}@{:?}", v.storage_type, v.path_or_inline_dv, v.offset)
        };
        (self.path.clone(), self.vector.as_ref().map(id))
    }
}

/// The live files of one version, with the scan rows they came from.
struct Files {
    batches: Vec<StagedRemoves>,
    /// The selected rows of `batches`, in order.
    files: Vec<File>,
}

impl Files {
    fn of(
        e: &DeltaEngine,
        snapshot: &SnapshotRef,
        name: &str,
        partitions: &[String],
    ) -> Result<Self, KrishivError> {
        let (batches, ..) = select_removes(e, snapshot, name, partitions, None, None)?;
        let mut files = Vec::new();
        for b in &batches {
            files.extend(read_files(b)?);
        }
        Ok(Self { batches, files })
    }

    /// The files that `other` lacks: their scan rows, and themselves.
    fn without(&self, other: &Self) -> (Vec<StagedRemoves>, Vec<File>) {
        let held: HashSet<_> = other.files.iter().map(File::key).collect();
        let (mut batches, mut files) = (Vec::new(), Vec::new());
        let mut rows = self.files.iter();
        for b in &self.batches {
            let mut selection = b.selection.clone();
            for s in selection.iter_mut().filter(|s| **s) {
                let file = rows.next().filter(|f| !held.contains(&f.key()));
                *s = file.is_some();
                files.extend(file.cloned());
            }
            if selection.contains(&true) {
                batches.push(StagedRemoves {
                    scan_rows: b.scan_rows.clone(),
                    selection,
                });
            }
        }
        (batches, files)
    }
}

/// The files of the selected rows of `b`, one per row.
fn read_files(b: &StagedRemoves) -> Result<Vec<File>, KrishivError> {
    let paths = cast(top(&b.scan_rows, "path")?, &DataType::Utf8)?;
    let sizes = cast(top(&b.scan_rows, "size")?, &DataType::Int64)?;
    let sizes = sizes.as_primitive::<arrow_array::types::Int64Type>();
    let vectors = top(&b.scan_rows, "deletionVector")?
        .as_struct_opt()
        .ok_or_else(|| internal("a scan row's deletionVector is no struct".to_owned()))?;
    let kinds = cast(child(vectors, "storageType")?, &DataType::Utf8)?;
    let places = cast(child(vectors, "pathOrInlineDv")?, &DataType::Utf8)?;
    let offsets = cast(child(vectors, "offset")?, &DataType::Int32)?;
    let lengths = cast(child(vectors, "sizeInBytes")?, &DataType::Int32)?;
    let counts = cast(child(vectors, "cardinality")?, &DataType::Int64)?;
    let (paths, kinds, places) = (
        paths.as_string::<i32>(),
        kinds.as_string::<i32>(),
        places.as_string::<i32>(),
    );
    let (offsets, lengths) = (
        offsets.as_primitive::<Int32Type>(),
        lengths.as_primitive::<Int32Type>(),
    );
    let counts = counts.as_primitive::<arrow_array::types::Int64Type>();
    let mut out = Vec::new();
    for (i, _) in b.selection.iter().enumerate().filter(|(_, s)| **s) {
        if paths.is_null(i) || sizes.is_null(i) {
            return Err(internal("a live file without a path or a size".to_owned()));
        }
        let vector = if vectors.is_valid(i) && kinds.is_valid(i) {
            let storage_type = (kinds.value(i).parse())
                .map_err(|e| internal(format!("a deletion vector's storage type: {e}")))?;
            Some(DeletionVectorDescriptor {
                storage_type,
                path_or_inline_dv: places.value(i).to_owned(),
                offset: offsets.is_valid(i).then(|| offsets.value(i)),
                size_in_bytes: lengths.value(i),
                cardinality: counts.value(i),
            })
        } else {
            None
        };
        out.push(File {
            path: paths.value(i).to_owned(),
            vector,
            size: sizes.value(i),
        });
    }
    Ok(out)
}

fn top<'a>(rows: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef, KrishivError> {
    rows.column_by_name(name)
        .ok_or_else(|| internal(format!("a scan row without `{name}`")))
}

fn child<'a>(of: &'a StructArray, name: &str) -> Result<&'a ArrayRef, KrishivError> {
    of.column_by_name(name)
        .ok_or_else(|| internal(format!("a scan row's deletionVector without `{name}`")))
}

fn cast(values: &ArrayRef, to: &DataType) -> Result<ArrayRef, KrishivError> {
    arrow_cast::cast(values, to).map_err(|e| internal(format!("a scan row: {e}")))
}

/// Refuses a restore whose files a `VACUUM` deleted, or whose deletion vectors the table no
/// longer takes.
fn check_present(
    e: &DeltaEngine,
    added: &[File],
    vectors: bool,
    name: &str,
    version: u64,
) -> Result<(), KrishivError> {
    let root = e.table_root();
    let mut seen = HashSet::new();
    for file in added {
        if file.vector.is_some() && !vectors {
            return Err(refused(format!(
                "restoring the Delta table {name} to version {version}, which has deletion \
                 vectors: the table no longer supports them"
            )));
        }
        let data = (root.join(&file.path))
            .map_err(|err| internal(format!("the path {} of a file: {err}", file.path)))?;
        let vector = match &file.vector {
            Some(v) => (v.absolute_path(root)).map_err(|err| from_kernel(&err, name))?,
            None => None,
        };
        for url in [Some(data), vector].into_iter().flatten() {
            if !seen.insert(url.clone()) {
                continue;
            }
            match e.storage().head(&url) {
                Ok(_) => {}
                Err(err) if matches!(err.without_backtrace(), KernelError::FileNotFound(_)) => {
                    return Err(refused(format!(
                        "restoring the Delta table {name} to version {version}: its file {url} \
                         was deleted, by VACUUM for example"
                    )));
                }
                Err(err) => return Err(from_kernel(&err, name)),
            }
        }
    }
    Ok(())
}
