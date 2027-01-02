// SPDX-License-Identifier: Apache-2.0
//! The write half of the MV table on Iceberg (design `0.4-M3-lake-mvs.md` §3.1, §3.2):
//! [`IcebergMvTable`] implements krishiv-exec's [`MvSink`] when it carries an [`MvWriter`]
//! ([`IcebergTable::mv_sink`]).
//!
//! `append(commit, head, rows)` writes `rows` as data files of the current schema (one task,
//! partition 0, a fresh write id per call), then commits one `append` snapshot on the MV's ref
//! through the shared commit loop, its summary carrying the mark (`krishiv.query-id`,
//! `krishiv.sink-id`, `krishiv.epoch`) and `krishiv.mv.source-versions`. The base must be the
//! checked `head`; the loop validates from it (§3.2 step 6): a foreign (not the sink's own)
//! `append`, `overwrite` or `delete` after `head` fails the commit (added data or delete files, or
//! removed data files, anywhere in the table), so no foreign data change is absorbed into the MV's
//! lineage. Compactions (`replace`) pass. Until the files are handed to the commit loop a failure
//! deletes them (the `Written` guard); after that the loop owns them.
//!
//! `overwrite(commit, table_id, q, rows)` is a full refresh (§2.5). It classifies the loaded head
//! first: a table UUID other than `table_id` is `TableReplaced`, a `required` field anywhere but a
//! map key `Constraint(NotNull)`; both are `NotClean(MetadataChanged)` and write nothing. Otherwise
//! the table schema is Q's as [`mv_schema`] maps it (ids kept by path, docs carried, every field
//! optional) unless the head's is §2.5-equal to it ([`same_columns`]), when the head's is kept as
//! it is. Q's rows are written under that schema and committed as one overwrite of every live file
//! (a row filter `true`, re-applied to every attempt's base) with no data validation; every attempt
//! sets the schema (an equal schema of the base is made current, else it is added) and stamps it on
//! the snapshot, and the schema requirements make a foreign schema change in the window a rebase,
//! which puts Q's back (a reverted kind) unless it made a field `required`: that rebase is a
//! conflict, answered as the refusal it is. A rebase past the last column id Q's fresh ids follow
//! (a foreign `ADD COLUMN` took them) is a conflict too: the refresh maps Q's schema again on the
//! new head and writes once more, once. Empty `rows` still commit. Every attempt also sets §2.4's
//! properties: the merge-on-read row-level modes and, when the writer carries the catalog's
//! retention ([`IcebergMvTable::with_retention_ms`]), `history.expire.max-snapshot-age-ms`. Not
//! done yet (P4-T043): the sort order (§2.4's output key) is not put back; the sink is not given
//! the key.
//!
//! The sink's own commits (§3.2 step 5) are found by the mark in the summary
//! ([`Validation::own_mark`]): the append's validation passes the sink's own group below `c`
//! that landed in the window, and for both writes a group at `c` or above that landed first (a
//! replay) is this one: the write's files are deleted and the overwrite answers `NoOp` at that
//! snapshot (the append, whose answer is a version, the replay's snapshot).

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use iceberg::io::FileIO;
use iceberg::spec::{Schema, TableMetadataBuilder};
use iceberg::spec::{Snapshot, TableMetadata};
use krishiv_common::error::{ErrorClass, KrishivError, KrishivIcebergCommitConflict};
use krishiv_exec::Executor;
use krishiv_exec::mv_table::{
    ConstraintChange, DeltaAttempt, ICEBERG_MV_SOURCE_VERSIONS, MetadataChange, MvCommit, MvDelta,
    MvSink, SINK_FENCE, SINK_WRITER, SinkCommit, TableCheck, TableVersion,
};
use krishiv_io::PushdownExpr;
use krishiv_memory::{ConsumerHandle, MemoryPool};

use super::append::{WRITE_ID_PROP, WriteIds, write_new_manifests};
use super::commit::{CommitClock, CommitContext, commit_validated};
use super::data_file::data_file;
use super::filter::Removals;
use super::mv::{
    IcebergMvTable, MERGE_ON_READ, ROW_LEVEL_MODES, head_id, internal, schema_change, version_at,
};
use super::sink::{Written, io_clock, random_uuid, snapshot_id, unique_u64};
use super::storage::Registered;
use super::table::IcebergTable;
use super::types::{mv_schema, required_field, same_columns};
use super::validate::{Checks, Validation};
use super::write::{DEFAULT_MAX_OPEN_FILES, DataFileWriter, TaskIds};

/// What an MV sink writes through: the table's storage, its limits, the commit clock and the
/// memory pool its writer reserves from.
#[derive(Clone)]
pub(crate) struct MvWriter {
    pub(super) registered: Registered,
    pub(super) file_io: FileIO,
    pub(super) max_metadata_bytes: u64,
    pub(super) max_open_files: usize,
    pub(super) clock: Arc<dyn CommitClock>,
    pub(super) pool: Arc<dyn MemoryPool>,
    /// The catalog's computed retention in milliseconds (§2.4), put back in
    /// `history.expire.max-snapshot-age-ms` by a full refresh
    /// ([`IcebergMvTable::with_retention_ms`]).
    pub(super) retention_ms: Option<u64>,
    /// The table the sink was opened on: an incremental MERGE plans its head through it
    /// (`mv_delta.rs`, over newer metadata).
    pub(super) table: Arc<IcebergTable>,
    /// Where an incremental MERGE's position read runs ([`IcebergMvTable::with_executor`]).
    pub(super) executor: Option<Arc<dyn Executor>>,
}

/// §2.4's snapshot retention property.
pub(super) const MAX_SNAPSHOT_AGE: &str = "history.expire.max-snapshot-age-ms";

impl IcebergMvTable {
    /// This sink putting `retention_ms` (the catalog's computed retention, §2.4) in
    /// `history.expire.max-snapshot-age-ms` on every full refresh. A check-only table is
    /// returned as it is.
    #[must_use]
    pub fn with_retention_ms(mut self, retention_ms: u64) -> Self {
        if let Some(w) = self.writer.as_mut() {
            w.retention_ms = Some(retention_ms);
        }
        self
    }
}

impl IcebergTable {
    /// The MV table calls and writes on this table's `ref_name`, reserving write memory from
    /// `pool`, or `None` when the table has no commit endpoint.
    ///
    /// # Errors
    /// The I/O runtime's clock cannot be made.
    pub fn mv_sink(
        &self,
        ref_name: &str,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Option<IcebergMvTable>, KrishivError> {
        let Some(mut table) = self.mv_table(ref_name) else {
            return Ok(None);
        };
        let clock = match &self.clock {
            Some(clock) => Arc::clone(clock),
            None => io_clock(&self.registered)?,
        };
        table.writer = Some(MvWriter {
            registered: self.registered.clone(),
            file_io: self.table.file_io().clone(),
            max_metadata_bytes: self.max_metadata_bytes,
            max_open_files: DEFAULT_MAX_OPEN_FILES,
            clock,
            pool,
            retention_ms: None,
            table: Arc::new(self.at_metadata(self.table.metadata().clone())?),
            executor: None,
        });
        Ok(Some(table))
    }
}

/// The summary of `commit`'s snapshot: the mark's query id, and the other `krishiv.*` entries
/// (sink id, epoch, source versions, and the writer when the commit names one).
pub(super) fn summary_of(commit: &MvCommit) -> (String, Vec<(&'static str, String)>) {
    let [(_, query_id), sink, epoch] = commit.mark().iceberg_summary(commit.epoch());
    let mut extra = vec![
        sink,
        epoch,
        (ICEBERG_MV_SOURCE_VERSIONS, commit.source_versions_json()),
    ];
    extra.extend(
        commit
            .writer()
            .map(|w| (SINK_WRITER, w.current().to_text())),
    );
    extra.extend(commit.fence().map(|f| (SINK_FENCE, f.to_tag())));
    (query_id, extra)
}

/// §3.2 step 6's validation from `head`: any data-changing snapshot after it that is not the
/// sink's own (step 5: its own group below `c` passes, at `c` or above is this group, landed).
pub(super) fn data_changed_since(commit: &MvCommit, head: Option<i64>) -> Validation {
    Validation {
        checks: Checks {
            added_data_files: true,
            added_delete_files: true,
            deleted_data_files: true,
            ..Checks::default()
        },
        start: Some(head),
        own_mark: Some((commit.mark().clone(), commit.epoch())),
        writer: commit.writer().cloned(),
        fence: commit.fence().cloned(),
        // The MV table keeps every field optional: the rows were not checked for NULLs, so a head
        // with a `required` field is refused, and the request asserts the schema it was built on.
        no_required_fields: true,
        ..Validation::none()
    }
}

/// The overwrite's validation: no data check (§2.5: unconditional on the data; the removals
/// are re-applied to every attempt's base, so the sink's own group below `c` that landed is
/// removed too), a rebase onto a head with a `required` field refused, and the sink's own
/// group at `c` or above taken as this one, landed (§3.2 step 5).
fn overwrite_validation(commit: &MvCommit) -> Validation {
    Validation {
        no_required_fields: true,
        own_mark: Some((commit.mark().clone(), commit.epoch())),
        writer: commit.writer().cloned(),
        fence: commit.fence().cloned(),
        ..Validation::none()
    }
}

/// What a commit made: this write's snapshot, or a replay of its group that landed first.
pub(super) enum Made {
    /// This write's snapshot (found by its write id; a later commit may sit above it).
    Ours(TableMetadata, i64),
    /// The snapshot of the replay (§3.2 step 5); this write's files are deleted.
    Replay(TableMetadata, i64),
}

impl Made {
    /// The version made: the ref head, or the replay's snapshot.
    pub(super) fn version(&self, ref_name: &str) -> Result<TableVersion, KrishivError> {
        Ok(match self {
            Self::Ours(m, id) | Self::Replay(m, id) => version_at(m, ref_name, Some(*id)),
        })
    }
}

/// §2.5's refused heads (r7 F1, in its order): another table at the location, then a
/// `required` field. `None`: the overwrite may go ahead.
fn refused_head(
    metadata: &TableMetadata,
    ref_name: &str,
    table_id: &str,
) -> Result<Option<TableCheck>, KrishivError> {
    let change = if !metadata
        .uuid()
        .to_string()
        .eq_ignore_ascii_case(table_id.trim())
    {
        MetadataChange::TableReplaced
    } else if let Some(column) = required_field(metadata.current_schema()) {
        MetadataChange::Constraint(ConstraintChange::NotNull { column })
    } else {
        return Ok(None);
    };
    let head = version_at(metadata, ref_name, head_id(metadata, ref_name)?);
    Ok(Some(TableCheck::MetadataChanged {
        version: head.clone(),
        head,
        change,
        writer: None,
    }))
}

/// The default partition spec of `base` names a source field `schema` does not have.
fn unbindable_default_spec(base: &TableMetadata, schema: &Schema) -> Option<String> {
    base.default_partition_spec()
        .fields()
        .iter()
        .find(|f| schema.field_by_id(f.source_id).is_none())
        .map(|f| {
            format!(
                "the default partition spec's field `{}` has a source column the MV query removes",
                f.name
            )
        })
}

fn refused_unrecognized(
    metadata: &TableMetadata,
    ref_name: &str,
    what: String,
) -> Result<TableCheck, KrishivError> {
    let head = version_at(metadata, ref_name, head_id(metadata, ref_name)?);
    Ok(TableCheck::MetadataChanged {
        version: head.clone(),
        head,
        change: MetadataChange::Unrecognized { what },
        writer: None,
    })
}

/// `base` with `schema` its current schema, in memory only: the metadata a write's files
/// are written under (their field ids, partition values and metrics are `schema`'s).
pub(super) fn with_current_schema(
    base: &TableMetadata,
    schema: Schema,
) -> Result<TableMetadata, KrishivError> {
    TableMetadataBuilder::new_from_metadata(base.clone(), None)
        .add_current_schema(schema)
        .and_then(TableMetadataBuilder::build)
        .map(|r| r.metadata)
        .map_err(|e| internal(format!("the table's schema as the write's: {e}")))
}

impl IcebergMvTable {
    pub(super) fn writer(&self) -> Result<&MvWriter, KrishivError> {
        self.writer.as_ref().ok_or_else(|| {
            internal(format!(
                "the MV table {} was opened for checks only",
                self.committer.name()
            ))
        })
    }

    /// The snapshot `head` names at this table's ref.
    pub(super) fn head_snapshot(&self, head: &TableVersion) -> Result<Option<i64>, KrishivError> {
        match head {
            TableVersion::Iceberg {
                ref_name,
                snapshot_id,
                ..
            } if *ref_name == self.ref_name => Ok(*snapshot_id),
            other => Err(internal(format!(
                "the MV append to the Iceberg table {} at ref `{}` was given {other:?}",
                self.committer.name(),
                self.ref_name
            ))),
        }
    }

    /// `head` was taken at the table `base` is: a catalog that replaced the table between
    /// the check and this write must not take the rows (CodeRabbit on #1402).
    pub(super) fn same_table(
        &self,
        head: &TableVersion,
        base: &TableMetadata,
    ) -> Result<(), KrishivError> {
        match head {
            TableVersion::Iceberg { table_uuid, .. }
                if !table_uuid.eq_ignore_ascii_case(&base.uuid().to_string()) =>
            {
                Err(KrishivError::from(KrishivIcebergCommitConflict {
                    table: self.committer.name(),
                    snapshot_id: "none".to_owned(),
                    conflicting_snapshot_id: "none".to_owned(),
                    check: "table identity".to_owned(),
                    message: format!(
                        "the MV write to the Iceberg table {}: the table at the location is \
                         {}, not the {table_uuid} that was checked",
                        self.committer.name(),
                        base.uuid()
                    ),
                    files: "no file was written".to_owned(),
                }))
            }
            _ => Ok(()),
        }
    }

    /// A metadata-only schema change after `check` (a drop and re-add of a column gives it a
    /// new field id, with the same snapshot, name and type): the checked head's own schema
    /// is the one `check` passed against `base`'s current schema, so a difference is a
    /// commit after the check (CodeRabbit, #1402). `Some(conflict)` is a lost race; an empty
    /// ref has no schema to compare.
    pub(super) fn schema_drift(
        &self,
        base: &TableMetadata,
        head: Option<i64>,
    ) -> Option<KrishivError> {
        let snapshot = base.snapshot_by_id(head?)?;
        let checked = snapshot.schema_id().and_then(|id| base.schema_by_id(id))?;
        // A field made required is the commit's own refusal (`no_required_fields`).
        let change = schema_change(checked.as_struct(), base.current_schema().as_struct())?;
        if !matches!(change, MetadataChange::Schema) {
            return None;
        }
        Some(KrishivError::from(KrishivIcebergCommitConflict {
            table: self.committer.name(),
            snapshot_id: head.map_or_else(|| "none".to_owned(), |id| id.to_string()),
            conflicting_snapshot_id: "unknown".to_owned(),
            check: "table schema".to_owned(),
            message: format!(
                "the MV write to the Iceberg table {}: the table's schema changed after the \
                 check",
                self.committer.name()
            ),
            files: "no file was written".to_owned(),
        }))
    }

    async fn run_append(
        &self,
        commit: &MvCommit,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> Result<TableVersion, KrishivError> {
        let w = self.writer()?;
        let commit_head = head;
        let head = self.head_snapshot(&commit_head)?;
        // Every snapshot: a refs-only answer can omit an epoch another attempt landed under
        // the ref, and the replay check below would append the group twice (CodeRabbit, #1402).
        let base = self.committer.load(true).await?;
        self.same_table(&commit_head, &base)?;
        // `check` read `head` moments ago; a later head is a commit after it, which the
        // validation below judges. A missing ref or an earlier head is a broken caller.
        if head_id(&base, &self.ref_name)?.is_none() && head.is_some() {
            return Err(internal(format!(
                "the MV append to the Iceberg table {}: ref `{}` is gone",
                self.committer.name(),
                self.ref_name
            )));
        }
        if let Some(conflict) = self.schema_drift(&base, head) {
            return Err(conflict);
        }
        let new_meta = self
            .write_and_commit(
                w,
                commit,
                &base,
                None,
                rows,
                Validation {
                    staged_schema_id: Some(base.current_schema_id()),
                    ..data_changed_since(commit, head)
                },
            )
            .await?;
        new_meta.version(&self.ref_name)
    }

    async fn run_overwrite(
        &self,
        commit: &MvCommit,
        table_id: &str,
        q: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> Result<SinkCommit, KrishivError> {
        let w = self.writer()?;
        // Every snapshot, here and on the retry: the writer guard walks the branch history.
        let mut base = self.committer.load(true).await?;
        // At most one retry: a foreign `ADD COLUMN` in the window took the fresh ids Q's new
        // columns were given (review of 0a3a8ada6 finding 2); Q's schema is mapped again on
        // the new head, as Delta's loop rebuilds it.
        let mut retried = false;
        loop {
            if let Some(refused) = refused_head(&base, &self.ref_name, table_id)? {
                return Ok(SinkCommit::NotClean(refused));
            }
            let head_schema = base.current_schema();
            let target = mv_schema(&q, head_schema, base.last_column_id())?;
            let (schema, writing) = if same_columns(&target, head_schema) {
                (head_schema.as_ref().clone(), base.clone())
            } else {
                // The default spec binds to Q's schema: a partition source field Q removes
                // cannot be bound, and changing the default spec is outside a refresh.
                if let Some(what) = unbindable_default_spec(&base, &target) {
                    return Ok(SinkCommit::NotClean(refused_unrecognized(
                        &base,
                        &self.ref_name,
                        what,
                    )?));
                }
                (target.clone(), with_current_schema(&base, target)?)
            };
            // Fresh ids were assigned after the base's last column id (review P2-4).
            let fresh_after =
                (schema.highest_field_id() > base.last_column_id()).then(|| base.last_column_id());
            let result = self
                .write_and_commit(
                    w,
                    commit,
                    &base,
                    Some((&writing, schema, fresh_after)),
                    rows.clone(),
                    overwrite_validation(commit),
                )
                .await;
            return match result {
                Ok(made @ Made::Ours(..)) => Ok(SinkCommit::Committed {
                    version: made.version(&self.ref_name)?,
                }),
                Ok(made @ Made::Replay(..)) => Ok(SinkCommit::NoOp {
                    version: made.version(&self.ref_name)?,
                }),
                // A rebase refused by `no_required_fields` (or onto another table): the head
                // now holds a kind §3.1 refuses. A rebase past Q's fresh ids: once more on
                // the new head. Any other failure, an unknown outcome above all, stays.
                Err(e) if e.error_class() == ErrorClass::KrishivIcebergCommitConflict => {
                    let now = self.committer.load(true).await?;
                    if let Some(refused) = refused_head(&now, &self.ref_name, table_id)? {
                        return Ok(SinkCommit::NotClean(refused));
                    }
                    if !retried
                        && fresh_after.is_some()
                        && now.last_column_id() != base.last_column_id()
                    {
                        retried = true;
                        base = now;
                        continue;
                    }
                    Err(e)
                }
                Err(e) => Err(e),
            };
        }
    }

    /// Writes `rows` as data files and commits them on the ref over `base` (module docs): an
    /// append of `base`'s schema, or with `overwrite = Some((writing, schema, fresh_after))` an
    /// overwrite of every live file whose files are written under `writing` (`base` with
    /// `schema` current) and whose every attempt sets `schema`; `fresh_after` is the last column
    /// id `schema`'s fresh ids follow, if it assigned any (a rebase past it is a conflict).
    pub(super) async fn write_and_commit(
        &self,
        w: &MvWriter,
        commit: &MvCommit,
        base: &TableMetadata,
        overwrite: Option<(&TableMetadata, Schema, Option<i32>)>,
        rows: Vec<RecordBatch>,
        validation: Validation,
    ) -> Result<Made, KrishivError> {
        let writing = overwrite.as_ref().map_or(base, |(m, ..)| *m);
        let write_id = random_uuid();
        let mut written = Written::new(w.file_io.clone(), &w.registered);
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "iceberg MV sink", None);
        let mut writer = DataFileWriter::with_registered(
            writing,
            w.registered.clone(),
            TaskIds {
                partition_id: 0,
                attempt_id: unique_u64(),
                write_id: &write_id,
            },
            w.max_open_files,
            consumer.reservation(),
        )?;
        for batch in rows.iter().filter(|b| b.num_rows() > 0) {
            if let Err(e) = writer.write(batch).await {
                writer.abort().await;
                return Err(e);
            }
        }
        let files = writer.finish().await?;
        written.data = files.iter().map(|f| f.location.clone()).collect();
        let schema = writing.current_schema();
        let entries = match files
            .iter()
            .map(|f| data_file(f, schema).map(|d| (f.spec_id, d)))
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(e) => e,
            Err(e) => {
                written.delete().await;
                return Err(e);
            }
        };
        let mut new = match write_new_manifests(
            &w.file_io,
            writing,
            entries,
            snapshot_id(base),
            &random_uuid(),
            &mut written.manifests,
        )
        .await
        {
            Ok(n) => n,
            Err(e) => {
                written.delete().await;
                return Err(e);
            }
        };
        let set_schema = overwrite
            .as_ref()
            .map(|(_, schema, _)| schema.as_struct().clone());
        if let Some((_, schema, fresh_after)) = overwrite {
            new.removals = Some(Removals {
                row_filter: Some(PushdownExpr::Constant(true)),
                ..Removals::default()
            });
            new.schema = Some(schema);
            new.schema_last_column_id = fresh_after;
            // §2.4's properties put back (§3.1: a reverted kind): `check` refuses a head
            // without the row-level modes, so a full refresh is what restores them; the
            // retention is accepted when it changes and put back here only (§3.1, r7 nit).
            new.properties = ROW_LEVEL_MODES
                .iter()
                .map(|k| ((*k).to_owned(), MERGE_ON_READ.to_owned()))
                .chain(
                    w.retention_ms
                        .map(|ms| (MAX_SNAPSHOT_AGE.to_owned(), ms.to_string())),
                )
                .collect();
        }
        if let Some(fence) = commit.fence() {
            new.properties.push((fence.property(), fence.to_text()));
        }
        // From here the commit loop owns cleanup.
        written.armed = false;
        let (query_id, extra) = summary_of(commit);
        let ids = WriteIds {
            branch: &self.ref_name,
            write_id: &write_id,
            query_id: Some(&query_id),
            idempotency_key: None,
            extra: &extra,
        };
        let cx = CommitContext {
            io: &w.file_io,
            clock: w.clock.as_ref(),
            max_metadata_bytes: w.max_metadata_bytes,
        };
        let m = commit_validated(
            self.committer.as_ref(),
            cx,
            base,
            &mut new,
            ids,
            &validation,
        )
        .await?;
        let ours = m
            .snapshots()
            .find(|s| s.summary().additional_properties.get(WRITE_ID_PROP) == Some(&write_id))
            .map(|s| s.snapshot_id());
        if let Some(id) = ours {
            // `assert-current-schema-id` cannot see a foreign `add-schema` that took the id
            // this write computed (CodeRabbit on #1402): the snapshot would cite that schema.
            // Iceberg has no requirement to prevent it, so it is found here; the next check
            // sees the snapshot's schema differ from the current one and a refresh repairs it.
            if let Some(set) = &set_schema {
                let cited = m
                    .snapshot_by_id(id)
                    .and_then(|s| s.schema_id())
                    .and_then(|sid| m.schema_by_id(sid));
                if cited.is_none_or(|c| c.as_struct() != set) {
                    return Err(internal(format!(
                        "the MV overwrite of the Iceberg table {} committed, but its snapshot \
                         {id} cites another schema than the one it set (a concurrent schema \
                         change took the id); the next refresh puts it right",
                        self.committer.name()
                    )));
                }
            }
            return Ok(Made::Ours(m, id));
        }
        // Not ours: the loop found this group landed by a replay (`Validation::replay_in`, as
        // its own-key search picks it) and deleted this write's files.
        let replay = validation
            .replay_in(&m, &self.ref_name)
            .map(Snapshot::snapshot_id)
            .ok_or_else(|| {
                internal(format!(
                    "the MV commit to the Iceberg table {} landed no snapshot of its own nor of \
                     its group",
                    self.committer.name()
                ))
            })?;
        Ok(Made::Replay(m, replay))
    }
}

impl MvSink for IcebergMvTable {
    fn append<'a>(
        &'a self,
        commit: &'a MvCommit,
        _table_id: &'a str,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<TableVersion, KrishivError>> {
        self.run_append(commit, head, rows).boxed()
    }

    fn overwrite<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        schema: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<SinkCommit, KrishivError>> {
        self.run_overwrite(commit, table_id, schema, rows).boxed()
    }

    fn apply_delta<'a>(
        &'a self,
        commit: &'a MvCommit,
        _table_id: &'a str,
        head: TableVersion,
        delta: &'a MvDelta,
    ) -> BoxFuture<'a, Result<DeltaAttempt, KrishivError>> {
        self.run_apply(commit, head, delta).boxed()
    }

    fn admit_fence<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        async move {
            if commit.fence().is_none() {
                return Ok(());
            }
            let m = self.committer.load(true).await?;
            if !m.uuid().to_string().eq_ignore_ascii_case(table_id.trim()) {
                return Ok(());
            }
            let validation = Validation {
                fence: commit.fence().cloned(),
                ..Validation::none()
            };
            validation.admit_fence(&m, &self.committer.name())
        }
        .boxed()
    }

    fn restore<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        to: &'a TableVersion,
    ) -> BoxFuture<'a, Result<SinkCommit, KrishivError>> {
        self.run_restore(commit, table_id, to).boxed()
    }
}
