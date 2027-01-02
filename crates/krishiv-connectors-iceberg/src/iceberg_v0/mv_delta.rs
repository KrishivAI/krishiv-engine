// SPDX-License-Identifier: Apache-2.0
//! The incremental MERGE of the MV table on Iceberg (design `0.4-M3-lake-mvs.md` §2.2-§2.4,
//! §3.2 steps 4-6): one attempt of krishiv-exec's [`MvSink::apply_delta`] on the head `check`
//! read, as one row-delta snapshot (merge-on-read, `row_delta.rs`).
//!
//! 1. **Positions.** The metadata is loaded and the head snapshot planned (its deletes applied);
//!    the identity columns (the key's, or every column of a bag MV; a global aggregate reads
//!    one column for the row ids) are read with `_krishiv_row_file` / `_krishiv_row_index`
//!    as a query of its own on the sink's executor and pool. Each column is cast to the
//!    change's type and encoded by the change's [`KeyEncoder`](krishiv_exec::mv_table::KeyEncoder)
//!    (stored bytes: null-safe, floats by bit pattern). Only rows equal to a retraction are
//!    kept, then per identity the first `w` in (data file path, position) order are taken, so a
//!    bag MV's `(r, -w)` deletes the first `w` copies whatever order the drivers read in. Fewer
//!    rows than retractions, or (keyed) a pure insert whose key the table holds, is
//!    `KRISHIV_MV_TABLE_STATE_MISMATCH`, before anything is written. No file is pruned yet
//!    (§2.3's pruning rule is a follow-up): every live file is read.
//! 2. **Deletes and inserts.** One [`MorTask`](super::row_delta::MorTask): the positions as
//!    position delete files (v2, one per data file, absorbing its file-scoped ones) or DVs (v3,
//!    one Puffin file), the inserts as data files of the current schema (on v3 with null
//!    `_row_id` / `_last_updated_sequence_number`: new rows).
//! 3. **Commit.** [`MergeOnReadWrite::commit`] on the MV's ref over the loaded metadata:
//!    operation `delete`, `append` or `overwrite` as Java's `BaseRowDelta`, Java's row-delta
//!    summary plus the mark (`krishiv.query-id`, `krishiv.sink-id`, `krishiv.epoch`) and
//!    `krishiv.mv.source-versions`; validated on every attempt from the head with the row
//!    delta's checks (the referenced data files still live, no concurrent DV of them) and the
//!    sink's own (any foreign added data or delete file, or removed data file, after the head;
//!    the sink's own group below `c` passes, at `c` or above is this group, §3.2 step 5).
//!    Serializable whatever the table's isolation properties.
//!
//! A table without a snapshot at the head has no row: a retraction is a mismatch, inserts
//! commit as the append does (`mv_sink.rs`).
//!
//! Outcomes: landed → `Committed`; this group found landed by a replay → `NoOp` (the loop
//! deleted this attempt's files); a conflict → `LostRace` (the loop deleted the files unless an
//! answer was ever unknown), and `commit_delta` checks again; any other error is returned (the
//! files kept when the commit may have landed, `commit.rs` §7.4). Every attempt writes its
//! insert files anew (the loop deletes a lost attempt's files; reusing them is §3.2's
//! follow-up).

use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, new_null_array};
use arrow_schema::{DataType, Schema};
use futures::{FutureExt as _, StreamExt as _};
use iceberg::spec::TableMetadata;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError, KrishivIcebergCommitConflict};
use krishiv_exec::mv_table::{DeltaAttempt, MvCommit, MvDelta, SinkCommit, TableVersion};
use krishiv_exec::{
    ExecConfig, ExecNode, Executor, PipelineBuilder, QueryContext, QueryId, QueryRunner,
    ROW_FILE_COLUMN, ROW_POSITION_COLUMN, ScanPushdowns, Source, WorkloadClass,
};
use krishiv_io::ColumnPath;
use krishiv_memory::{ConsumerHandle, Reservation};

use super::append::WRITE_ID_PROP;
use super::mv::{IcebergMvTable, head_id, internal, version_at};
use super::mv_sink::{Made, MvWriter, data_changed_since};
use super::provider::IcebergTableProvider;
use super::row_delta::{MergeOnReadWrite, MvRowDelta};
use super::sink::WriteTarget;
use super::validate::Validation;
use crate::plan::VersionSpec;

/// A row id: the encoded file reference and the position.
type RowId = (Vec<u8>, i64);

/// The drivers the position read plans for.
const READ_SLOTS: u64 = 4;

/// Positions staged in the task between two charges to the pool.
const SETTLE_EVERY: usize = 65_536;

/// Bytes charged per hash entry or row id on top of its key and file reference bytes (an
/// over-estimate of the table slot, the `Vec` header and the position).
const ENTRY_BYTES: usize = 64;

impl IcebergMvTable {
    /// This sink resolving an incremental MERGE's positions (`apply_delta`) by a query on
    /// `executor` (the session's). Without one, `apply_delta` is an internal error. A
    /// check-only table is returned as it is.
    #[must_use]
    pub fn with_executor(mut self, executor: Arc<dyn Executor>) -> Self {
        if let Some(w) = self.writer.as_mut() {
            w.executor = Some(executor);
        }
        self
    }

    pub(super) async fn run_apply(
        &self,
        commit: &MvCommit,
        head: TableVersion,
        change: &MvDelta,
    ) -> Result<DeltaAttempt, KrishivError> {
        let w = self.writer_for_merge()?;
        let head_version = head;
        let head = self.head_snapshot(&head_version)?;
        // The writer guard walks the branch history, so every snapshot is loaded.
        let base = self.committer.load(true).await?;
        if let Err(e) = self.same_table(&head_version, &base) {
            return if e.error_class() == ErrorClass::KrishivIcebergCommitConflict {
                Ok(DeltaAttempt::LostRace(e))
            } else {
                Err(e)
            };
        }
        if head_id(&base, &self.ref_name)?.is_none() && head.is_some() {
            return Err(internal(format!(
                "the MV MERGE into the Iceberg table {}: ref `{}` is gone",
                self.committer.name(),
                self.ref_name
            )));
        }
        if let Some(id) = head
            && base.snapshot_by_id(id).is_none()
        {
            // The catalog answered refs only and the branch moved off the checked head, so
            // the head is not in the answer: a commit landed after `check` (CodeRabbit, #1402).
            return Ok(DeltaAttempt::LostRace(KrishivError::from(
                KrishivIcebergCommitConflict {
                    table: self.committer.name(),
                    snapshot_id: id.to_string(),
                    conflicting_snapshot_id: "unknown".to_owned(),
                    check: "checked head".to_owned(),
                    message: format!(
                        "the MV MERGE into the Iceberg table {}: the checked head {id} is no \
                         longer in the table's refs",
                        self.committer.name()
                    ),
                    files: "no file was written".to_owned(),
                },
            )));
        }
        if let Some(conflict) = self.schema_drift(&base, head) {
            return Ok(DeltaAttempt::LostRace(conflict));
        }
        let Some(head_id) = head else {
            return self.onto_empty(w, commit, &base, change).boxed().await;
        };
        // A group that committed this epoch after the caller's mark check is on the ref already:
        // its keys are in the table, so resolving positions would call them a mismatch. Found on
        // the metadata loaded for this attempt, before any row is read.
        // A fenced writer is refused before that search: it must not hear `NoOp`.
        let since = data_changed_since(commit, head);
        since.admit_fence(&base, &self.committer.name())?;
        if let Some(replay) = since.replay_in(&base, &self.ref_name) {
            return Ok(DeltaAttempt::Done(SinkCommit::NoOp {
                version: version_at(&base, &self.ref_name, Some(replay.snapshot_id())),
            }));
        }
        let table = w.table.at_metadata(base.clone())?;
        let target = Arc::new(WriteTarget {
            committer: Arc::clone(&self.committer),
            branch: self.ref_name.clone(),
            base: base.clone(),
            registered: w.registered.clone(),
            file_io: w.file_io.clone(),
            max_metadata_bytes: w.max_metadata_bytes,
            max_open_files: w.max_open_files,
            statistics: false,
            max_intervening: super::validate::DEFAULT_MAX_INTERVENING,
        });
        let provider = IcebergTableProvider::open(
            &table,
            &VersionSpec::Id(head_id),
            &Config::new(),
            READ_SLOTS,
        )
        .boxed()
        .await?
        .with_write_target(target);
        // The resolved set holds at most one entry per retraction. `_held` charges it (file
        // reference + entry bytes per candidate) to the pool until this function returns, after
        // the commit, so the bitmaps staged below are settled per chunk on top of it.
        let (positions, _held) = self.resolve(w, &provider, change).boxed().await?;

        let (query_id, extra) = super::mv_sink::summary_of(commit);
        let write = MergeOnReadWrite::for_mv(
            &provider,
            MvRowDelta {
                branch: self.ref_name.clone(),
                query_id,
                extra,
                own_mark: (commit.mark().clone(), commit.epoch()),
                writer: commit.writer().cloned(),
                fence: commit.fence().cloned(),
                start: Some(head_id),
            },
        )?;
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "iceberg MV MERGE", None);
        let mut task = write.task(0, consumer);
        let staged = async {
            // Charged per chunk: a refusal comes after at most `SETTLE_EVERY` staged positions,
            // not after the whole set is in the bitmaps.
            for chunk in positions.chunks(SETTLE_EVERY) {
                for (file, pos) in chunk {
                    task.delete(file, *pos)?;
                }
                task.settle().await?;
            }
            for batch in change.inserts() {
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = if write.writes_dvs() {
                    with_new_lineage(batch)?
                } else {
                    batch.clone()
                };
                task.insert(&batch).await?;
            }
            Ok::<(), KrishivError>(())
        }
        .boxed()
        .await;
        if let Err(e) = staged {
            task.abort().await;
            return Err(e);
        }
        let output = task.finish().boxed().await?;
        let validation = data_changed_since(commit, head);
        match write.commit(vec![output], None).boxed().await {
            Ok(m) => Ok(DeltaAttempt::Done(self.made(
                &m.table,
                write.write_id(),
                &validation,
            )?)),
            Err(e) if e.error_class() == ErrorClass::KrishivIcebergCommitConflict => {
                Ok(DeltaAttempt::LostRace(e))
            }
            Err(e) => Err(e),
        }
    }

    fn writer_for_merge(&self) -> Result<&MvWriter, KrishivError> {
        let w = self.writer.as_ref().ok_or_else(|| {
            internal(format!(
                "the MV table {} was opened for checks only",
                self.committer.name()
            ))
        })?;
        if w.executor.is_none() {
            return Err(internal(format!(
                "the MV sink of the Iceberg table {} has no executor to resolve an incremental \
                 MERGE's positions with",
                self.committer.name()
            )));
        }
        Ok(w)
    }

    /// The answer of a row delta that returned `m`: this write's snapshot, or the replay of its
    /// group that landed first.
    fn made(
        &self,
        m: &TableMetadata,
        write_id: &str,
        validation: &super::validate::Validation,
    ) -> Result<SinkCommit, KrishivError> {
        let ours = m.snapshots().any(|s| {
            s.summary()
                .additional_properties
                .get(WRITE_ID_PROP)
                .map(String::as_str)
                == Some(write_id)
        });
        if ours {
            return Ok(SinkCommit::Committed {
                version: version_at(m, &self.ref_name, head_id(m, &self.ref_name)?),
            });
        }
        let replay = validation.replay_in(m, &self.ref_name).ok_or_else(|| {
            internal(format!(
                "the MV MERGE into the Iceberg table {} landed no snapshot of its own nor of its \
                 group",
                self.committer.name()
            ))
        })?;
        Ok(SinkCommit::NoOp {
            version: version_at(m, &self.ref_name, Some(replay.snapshot_id())),
        })
    }

    /// A change onto a ref without a snapshot: nothing to delete from, so a retraction is a
    /// mismatch; the inserts commit as an append.
    async fn onto_empty(
        &self,
        w: &MvWriter,
        commit: &MvCommit,
        base: &TableMetadata,
        change: &MvDelta,
    ) -> Result<DeltaAttempt, KrishivError> {
        // An append onto a ref that does not exist starts from the table's current snapshot
        // (`append::prepare`), so the branch would inherit the files of `main`: refused. An
        // MV's first refresh on its branch is a full refresh, not a delta.
        if base.current_snapshot().is_some() {
            return Err(internal(format!(
                "an MV MERGE onto the ref `{}` of the Iceberg table {}, which has no snapshot \
                 while the table has a current one: the branch would inherit its files",
                self.ref_name,
                self.committer.name()
            )));
        }
        let retracted: usize = change.retractions().iter().map(RecordBatch::num_rows).sum();
        if retracted > 0 {
            return Err(change.mismatch(
                u64::try_from(retracted).unwrap_or(u64::MAX),
                "retractions without a matching row in the table",
            ));
        }
        let made = self
            .write_and_commit(
                w,
                commit,
                base,
                None,
                change.inserts().to_vec(),
                // This write staged its inserts without a keyed scan, so an own group below `c`
                // that landed first may hold a key it inserts: `own_conflicts` makes it a
                // conflict. A replay of this group at `c` or above is found by the commit loop's
                // own-key search before validation, so it is `NoOp`, not a lost race.
                Validation {
                    own_conflicts: true,
                    ..data_changed_since(commit, None)
                },
            )
            .boxed()
            .await;
        match made {
            Ok(made @ Made::Ours(..)) => Ok(DeltaAttempt::Done(SinkCommit::Committed {
                version: made.version(&self.ref_name)?,
            })),
            Ok(made @ Made::Replay(..)) => Ok(DeltaAttempt::Done(SinkCommit::NoOp {
                version: made.version(&self.ref_name)?,
            })),
            Err(e) if e.error_class() == ErrorClass::KrishivIcebergCommitConflict => {
                Ok(DeltaAttempt::LostRace(e))
            }
            Err(e) => Err(e),
        }
    }

    /// The row ids `change`'s retractions take at the provider's snapshot (module docs).
    async fn resolve(
        &self,
        w: &MvWriter,
        provider: &IcebergTableProvider,
        change: &MvDelta,
    ) -> Result<(Vec<RowId>, Reservation), KrishivError> {
        let enc = change.encoder()?;
        // Every buffer of the resolution is charged to the sink's pool as it grows, so a
        // refusal comes before the buffers outgrow it.
        let mut mem =
            ConsumerHandle::register(Arc::clone(&w.pool), "iceberg MV MERGE resolve", None)
                .reservation();
        let mut wanted: HashMap<Vec<u8>, u64> = HashMap::new();
        let mut remaining = 0_u64;
        for b in change.retractions() {
            let mut bytes = 0_usize;
            for k in enc.encode_batch(b)? {
                let len = k.len();
                let e = wanted.entry(k).or_default();
                if *e == 0 {
                    bytes += len + ENTRY_BYTES;
                }
                *e += 1;
                remaining += 1;
            }
            mem.grow(bytes).await?;
        }
        let mut fresh: HashSet<Vec<u8>> = HashSet::new();
        for b in change.fresh() {
            let mut bytes = 0_usize;
            for k in enc.encode_batch(b)? {
                let len = k.len();
                if fresh.insert(k) {
                    bytes += len + ENTRY_BYTES;
                }
            }
            mem.grow(bytes).await?;
        }
        if remaining == 0 && fresh.is_empty() {
            return Ok((Vec::new(), mem));
        }
        let schema = change.schema();
        let identity = enc.columns().to_vec();
        // A global aggregate has no identity column: read any one column for the row ids.
        let read: Vec<usize> = if identity.is_empty() {
            vec![0]
        } else {
            identity.clone()
        };
        let types: Vec<DataType> = identity
            .iter()
            .map(|i| schema.field(*i).data_type().clone())
            .collect();
        let source = provider.row_level_scan(false, None)?.build(ScanPushdowns {
            projection: Some(
                read.iter()
                    .map(|i| ColumnPath::new(schema.field(*i).name()))
                    .collect(),
            ),
            row_id: true,
            ..ScanPushdowns::default()
        })?;
        let executor = w
            .executor
            .clone()
            .ok_or_else(|| internal("an MV MERGE without an executor".to_owned()))?;
        let runner = QueryRunner::new(executor);
        let query = QueryContext::new(
            QueryId(0),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            Arc::clone(&w.pool),
        );
        // Per identity at most `w` candidates are kept, the earliest in (path, position) order, so
        // the buffer is bounded by the retractions, not by the table's duplicates.
        let mut found: HashMap<Vec<u8>, BinaryHeap<Cand>> = HashMap::new();
        let mut paths: HashMap<Vec<u8>, Arc<str>> = HashMap::new();
        let mut fresh_hits = 0_u64;
        let mut started = false;
        let read_all = async {
            let mut stream = runner
                .execute(Arc::new(Leaf(source)), Arc::clone(&query))
                .await?;
            started = true;
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                let data = batch.data();
                let n = data.num_rows();
                let columns = (0..identity.len())
                    .map(|i| cast_to(data.column(i), &types[i]))
                    .collect::<Result<Vec<ArrayRef>, KrishivError>>()?;
                let keys = enc.encode(&columns, n)?;
                let (files, positions) = row_ids(data)?;
                let mut bytes = 0_usize;
                for (i, k) in keys.into_iter().enumerate() {
                    if let Some(want) = wanted.get(&k) {
                        if positions.is_null(i) {
                            return Err(internal("an MV table row without its row id".to_owned()));
                        }
                        let file = files(i);
                        let path = if let Some(p) = paths.get(&file) {
                            Arc::clone(p)
                        } else {
                            let (entry, _) = provider
                                .touched(std::slice::from_ref(&file))?
                                .pop()
                                .ok_or_else(|| {
                                internal("a row file reference of no file".to_owned())
                            })?;
                            let p: Arc<str> = Arc::from(entry.file.path.as_str());
                            bytes += file.len() + p.len() + 2 * ENTRY_BYTES;
                            paths.insert(file.clone(), Arc::clone(&p));
                            p
                        };
                        let cap = usize::try_from(*want).unwrap_or(usize::MAX);
                        let heap = found.entry(k).or_default();
                        if heap.is_empty() {
                            bytes += ENTRY_BYTES;
                        }
                        let cand = Cand {
                            path,
                            pos: positions.value(i),
                            file,
                        };
                        if heap.len() < cap {
                            bytes += cand.file.len() + ENTRY_BYTES;
                            heap.push(cand);
                        } else if heap.peek().is_some_and(|top| cand < *top) {
                            heap.pop();
                            heap.push(cand);
                        }
                    } else if fresh.contains(&k) {
                        fresh_hits += 1;
                    }
                }
                mem.grow(bytes).await?;
            }
            Ok::<(), KrishivError>(())
        }
        .boxed()
        .await;
        drop(runner);
        if started {
            // The read's tasks end (and release their memory) before the write starts.
            query.finished().await;
        }
        read_all?;
        if fresh_hits > 0 {
            return Err(change.mismatch(
                fresh_hits,
                "an insert of a key the table already holds, without a retraction of that key",
            ));
        }
        // The kept candidates are the first copies in (data file path, position) order.
        let mut out = Vec::new();
        for heap in found.into_values() {
            remaining -= u64::try_from(heap.len()).unwrap_or(u64::MAX);
            out.extend(heap.into_iter().map(|c| (c.file, c.pos)));
        }
        // The key maps and the candidates not kept are gone: charge only the kept set.
        let kept: usize = out.iter().map(|(f, _)| f.len() + ENTRY_BYTES).sum();
        mem.shrink(mem.size().saturating_sub(kept));
        if remaining > 0 {
            return Err(
                change.mismatch(remaining, "retractions without a matching row in the table")
            );
        }
        Ok((out, mem))
    }
}

/// A matching row: ordered by (data file path, position).
struct Cand {
    path: Arc<str>,
    pos: i64,
    file: Vec<u8>,
}

impl PartialEq for Cand {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o).is_eq()
    }
}
impl Eq for Cand {}
impl PartialOrd for Cand {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Cand {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (&self.path, self.pos).cmp(&(&o.path, o.pos))
    }
}

/// The row id columns of a batch of the position read: a file reference getter and the
/// positions.
fn row_ids(
    data: &RecordBatch,
) -> Result<(impl Fn(usize) -> Vec<u8> + '_, &arrow_array::Int64Array), KrishivError> {
    let schema = data.schema();
    let file = schema
        .index_of(ROW_FILE_COLUMN)
        .map_err(|_| internal("the position read has no row file column".to_owned()))?;
    let pos = schema
        .index_of(ROW_POSITION_COLUMN)
        .map_err(|_| internal("the position read has no row position column".to_owned()))?;
    let positions = data
        .column(pos)
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| internal("the row position column is not a long".to_owned()))?;
    let files = data.column(file);
    if !matches!(files.data_type(), DataType::Binary | DataType::BinaryView) {
        return Err(internal("the row file column is not binary".to_owned()));
    }
    let get = move |i: usize| match files.data_type() {
        DataType::BinaryView => files.as_binary_view().value(i).to_vec(),
        _ => files.as_binary::<i32>().value(i).to_vec(),
    };
    Ok((get, positions))
}

/// `column` as `to` (the change's type), cast when the table stores another.
fn cast_to(column: &ArrayRef, to: &DataType) -> Result<ArrayRef, KrishivError> {
    if column.data_type() == to {
        return Ok(Arc::clone(column));
    }
    arrow_cast::cast(column, to)
        .map_err(|e| internal(format!("an MV table column as the change's type: {e}")))
}

/// `batch` with null `_row_id` and `_last_updated_sequence_number` after its columns: new rows
/// of a v3 table (the commit assigns their row ids).
fn with_new_lineage(batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
    let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
    let mut columns = batch.columns().to_vec();
    for f in super::lineage::lineage_fields() {
        columns.push(new_null_array(f.data_type(), batch.num_rows()));
        fields.push(f);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| internal(format!("an MV insert with the lineage columns: {e}")))
}

/// The position read as a plan of one source.
struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}
