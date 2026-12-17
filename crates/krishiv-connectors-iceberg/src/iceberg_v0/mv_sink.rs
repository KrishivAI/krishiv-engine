// SPDX-License-Identifier: Apache-2.0
//! The write half of the MV table on Iceberg (design `0.4-M3-lake-mvs.md` §3.1, §3.2):
//! [`IcebergMvTable`] implements krishiv-exec's [`MvSink`] when it carries an [`MvWriter`]
//! ([`IcebergTable::mv_sink`]).
//!
//! `append(commit, head, rows)` writes `rows` as data files of the current schema (one task,
//! partition 0, a fresh write id per call), then commits one `append` snapshot on the MV's ref
//! through the shared commit loop, its summary carrying the mark (`krishiv.query-id`,
//! `krishiv.sink-id`, `krishiv.epoch`) and `krishiv.mv.source-versions`. The base must be the
//! checked `head`; the loop validates from it (§3.2 step 6): a foreign `append`, `overwrite` or
//! `delete` after `head` fails the commit (added data or delete files, or removed data files,
//! anywhere in the table), so no foreign data change is absorbed into the MV's lineage.
//! Compactions (`replace`) pass. Until the files are handed to the commit loop a failure deletes
//! them (the `Written` guard); after that the loop owns them.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::mv_table::{ICEBERG_MV_SOURCE_VERSIONS, MvCommit, MvSink, TableVersion};
use krishiv_memory::{ConsumerHandle, MemoryPool};

use super::append::{WriteIds, write_new_manifests};
use super::commit::{CommitClock, CommitContext, commit_validated};
use super::data_file::data_file;
use super::mv::{IcebergMvTable, head_id, internal, version_at};
use super::sink::{Written, io_clock, random_uuid, snapshot_id, unique_u64};
use super::storage::Registered;
use super::table::IcebergTable;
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
        });
        Ok(Some(table))
    }
}

/// §3.2 step 6's validation from `head`: any data-changing snapshot after it.
fn data_changed_since(head: Option<i64>) -> Validation {
    Validation {
        checks: Checks {
            added_data_files: true,
            added_delete_files: true,
            deleted_data_files: true,
            ..Checks::default()
        },
        start: Some(head),
        ..Validation::none()
    }
}

impl IcebergMvTable {
    fn writer(&self) -> Result<&MvWriter, KrishivError> {
        self.writer.as_ref().ok_or_else(|| {
            internal(format!(
                "the MV table {} was opened for checks only",
                self.committer.name()
            ))
        })
    }

    /// The snapshot `head` names at this table's ref.
    fn head_snapshot(&self, head: &TableVersion) -> Result<Option<i64>, KrishivError> {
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

    async fn run_append(
        &self,
        commit: &MvCommit,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> Result<TableVersion, KrishivError> {
        let w = self.writer()?;
        let head = self.head_snapshot(&head)?;
        let base = self.committer.load(false).await?;
        // `check` read `head` moments ago; a later head is a commit after it, which the
        // validation below judges. A missing ref or an earlier head is a broken caller.
        if head_id(&base, &self.ref_name)?.is_none() && head.is_some() {
            return Err(internal(format!(
                "the MV append to the Iceberg table {}: ref `{}` is gone",
                self.committer.name(),
                self.ref_name
            )));
        }
        let new_meta = self
            .write_and_commit(w, commit, &base, rows, data_changed_since(head))
            .await?;
        let made = head_id(&new_meta, &self.ref_name)?;
        Ok(version_at(&new_meta, &self.ref_name, made))
    }

    /// Writes `rows` as data files of `base`'s schema and commits them on the ref (module docs).
    async fn write_and_commit(
        &self,
        w: &MvWriter,
        commit: &MvCommit,
        base: &TableMetadata,
        rows: Vec<RecordBatch>,
        validation: Validation,
    ) -> Result<TableMetadata, KrishivError> {
        let write_id = random_uuid();
        let mut written = Written::new(w.file_io.clone(), &w.registered);
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "iceberg MV sink", None);
        let mut writer = DataFileWriter::with_registered(
            base,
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
        let schema = base.current_schema();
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
            base,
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
        // From here the commit loop owns cleanup.
        written.armed = false;
        let [query, sink, epoch] = commit.mark().iceberg_summary(commit.epoch());
        let extra = [
            sink,
            epoch,
            (ICEBERG_MV_SOURCE_VERSIONS, commit.source_versions_json()),
        ];
        let ids = WriteIds {
            branch: &self.ref_name,
            write_id: &write_id,
            query_id: Some(&query.1),
            idempotency_key: None,
            extra: &extra,
        };
        let cx = CommitContext {
            io: &w.file_io,
            clock: w.clock.as_ref(),
            max_metadata_bytes: w.max_metadata_bytes,
        };
        commit_validated(
            self.committer.as_ref(),
            cx,
            base,
            &mut new,
            ids,
            &validation,
        )
        .await
    }
}

impl MvSink for IcebergMvTable {
    fn append<'a>(
        &'a self,
        commit: &'a MvCommit,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<TableVersion, KrishivError>> {
        self.run_append(commit, head, rows).boxed()
    }

    fn overwrite<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _schema: SchemaRef,
        _rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<TableVersion, KrishivError>> {
        // P4-T043 commit 2e (the Arrow to Iceberg schema conversion and §2.5's replacement).
        let name = self.committer.name();
        async move {
            Err(KrishivError::from(KrishivUnsupportedFeature {
                feature: format!("a full-refresh overwrite of the Iceberg MV table {name}"),
            }))
        }
        .boxed()
    }
}
