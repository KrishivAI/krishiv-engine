// SPDX-License-Identifier: Apache-2.0
//! The write half of the MV table on Delta (design `0.4-M3-lake-mvs.md` §3.1, §3.2):
//! [`DeltaMvTable`] implements krishiv-exec's [`MvSink`] when it carries an [`MvWriter`]
//! ([`DeltaMvTable::with_writer`]).
//!
//! `append(commit, head, rows)` writes `rows` as data files under the snapshot at `head` (the
//! version `check` read) through the write path's `DriverWriter`, then commits them with the
//! shared commit loop on that snapshot as a [`SinkTxn`]: a `txn` action `(appId = "<query
//! id>/<sink id>", version = epoch)` and the `commitInfo.tags` `krishiv.writeId` and
//! `krishiv.mv.sourceVersions`. The sink's conflict rule (`commit::conflict`) is §3.2 step 5
//! on Delta: a winner after `head` that changes data and is not the MV's own conflicts (the
//! kernel's check alone would let a foreign blind append through), a compaction is rebased
//! over, and a winner holding this mark at the epoch or above means the group already landed
//! (the files written are then deleted and its version returned). A failure while writing
//! deletes the files; after the commit started they stay (the outcome may be a landed commit).
//!
//! Until commit 3 pins delta-spark's `MERGE` metrics from a Spark run, the commit is a
//! `WRITE` in `Append` mode with the write path's metrics. Not done yet: `overwrite` (the
//! full refresh, §2.5).

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use delta_kernel::{Snapshot, SnapshotRef};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::{
    DELTA_MV_SOURCE_VERSIONS, MvCommit, MvSink, SinkCommit, TableVersion,
};
use krishiv_memory::{ConsumerHandle, MemoryPool};

use super::{DeltaMvTable, delta, internal};
use crate::commit::{CommitOperation, ReadSet, RetryLimits, SinkTxn, StagedCommit, commit};
use crate::features::snapshot_error;
use crate::write::files::{DriverWriter, FileLimits, delete_files, file_uuid};
use crate::write::sink::snapshot_plan;

/// What an MV sink writes with: the memory pool its writer reserves from and the commit
/// loop's bounds.
#[derive(Clone)]
#[expect(missing_debug_implementations, reason = "MemoryPool is not Debug")]
pub struct MvWriter {
    pool: Arc<dyn MemoryPool>,
    retry: RetryLimits,
}

impl MvWriter {
    /// A writer reserving from `pool`, committing within `retry`.
    #[must_use]
    pub fn new(pool: Arc<dyn MemoryPool>, retry: RetryLimits) -> Self {
        Self { pool, retry }
    }
}

impl DeltaMvTable {
    /// This table with the writes of an MV sink.
    #[must_use]
    pub fn with_writer(mut self, writer: MvWriter) -> Self {
        self.writer = Some(writer);
        self
    }

    fn writer(&self) -> Result<&MvWriter, KrishivError> {
        self.writer.as_ref().ok_or_else(|| {
            internal(format!(
                "the MV table {} was opened for checks only",
                self.label()
            ))
        })
    }

    async fn snapshot(&self, version: u64) -> Result<SnapshotRef, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| -> Result<SnapshotRef, KrishivError> {
                Snapshot::builder_for(&root)
                    .with_cancellation_token(e.kernel_cancellation())
                    .at_version(version)
                    .build(e)
                    .map_err(|err| snapshot_error(&err, &root))
            })
            .await?
    }

    async fn run_append(
        &self,
        commit_of: &MvCommit,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> Result<TableVersion, KrishivError> {
        let w = self.writer()?;
        let TableVersion::Delta { version } = head else {
            return Err(internal(format!(
                "the MV append to the Delta table {} was given {head:?}",
                self.label()
            )));
        };
        let epoch = i64::try_from(commit_of.epoch()).map_err(|_| {
            internal(format!(
                "the MV epoch {} does not fit a Delta txn version",
                commit_of.epoch()
            ))
        })?;
        let snapshot = self.snapshot(version).await?;
        let name = self.label();
        let plan = {
            let (s, n) = (Arc::clone(&snapshot), name.clone());
            let partitions = snapshot
                .table_configuration()
                .metadata()
                .partition_columns()
                .to_vec();
            self.engine
                .delta_blocking(move |e| {
                    snapshot_plan(e, &s, &n, partitions, FileLimits::default(), None)
                })
                .await??
        };
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "delta MV sink", None);
        let mut writer = DriverWriter::new(self.engine.clone(), consumer.reservation());
        for batch in rows.iter().filter(|b| b.num_rows() > 0) {
            if let Err(e) = writer.write(&plan, batch).await {
                writer.abort().await;
                return Err(e);
            }
        }
        let written = match writer.finish(&plan).await {
            Ok(written) => written,
            Err(e) => {
                writer.abort().await;
                return Err(e);
            }
        };
        let staged = StagedCommit {
            table: name,
            write_id: file_uuid(),
            idempotency_key: None,
            operation: CommitOperation::Write,
            operation_parameters: vec![
                ("mode".to_owned(), Some("Append".to_owned())),
                ("partitionBy".to_owned(), Some("[]".to_owned())),
            ],
            operation_metrics: vec![
                ("numFiles".to_owned(), Some(written.files.to_string())),
                ("numOutputRows".to_owned(), Some(written.rows.to_string())),
                ("numOutputBytes".to_owned(), Some(written.bytes.to_string())),
            ],
            adds: written.adds,
            removes: Vec::new(),
            dv_updates: Vec::new(),
            dv_descriptors: std::collections::HashMap::new(),
            read_set: ReadSet::default(),
            user_metadata: None,
            sink: Some(SinkTxn {
                app_id: commit_of.mark().delta_app_id(),
                version: epoch,
                tags: vec![(
                    DELTA_MV_SOURCE_VERSIONS.to_owned(),
                    commit_of.source_versions_json(),
                )],
            }),
        };
        let done = commit(&self.engine, snapshot, staged, w.retry).await?;
        if done.deduplicated {
            // The group landed in another attempt: these files are orphans.
            delete_files(&self.engine, &written.paths).await;
        }
        Ok(delta(done.version))
    }
}

impl MvSink for DeltaMvTable {
    fn append<'a>(
        &'a self,
        commit: &'a MvCommit,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, krishiv_exec::Result<TableVersion>> {
        self.run_append(commit, head, rows).boxed()
    }

    fn overwrite<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
        _schema: SchemaRef,
        _rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, krishiv_exec::Result<SinkCommit>> {
        let label = self.label();
        async move {
            Err(internal(format!(
                "the MV full refresh of the Delta table {label} is not built yet (M3 commit 2f part 2)"
            )))
        }
        .boxed()
    }
}
