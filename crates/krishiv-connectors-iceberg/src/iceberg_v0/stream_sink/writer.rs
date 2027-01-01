// SPDX-License-Identifier: Apache-2.0
//! One task's writer: the rows of an epoch as data files of the table, which no snapshot names
//! until the epoch commits.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use iceberg::spec::TableMetadata;
use krishiv_common::error::KrishivError;
use krishiv_exec::TaskContext;
use krishiv_stream::{PreparedTxn, StreamSinkWriter};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use super::super::dynamic::defer::Files;
use super::super::dynamic::staged::StagedFile;
use super::super::sink::{check_required, unique_u64};
use super::super::storage::Registered;
use super::super::write::{DEFAULT_MAX_OPEN_FILES, DataFileWriter, TaskIds};
use super::names::{Staged, table_id};
use super::payload::Payload;

/// What every task of a sink writes with.
#[derive(Clone)]
pub(super) struct Target {
    pub(super) registered: Registered,
    /// The table as the query's start read it: every file has its schema and its spec.
    pub(super) metadata: Arc<TableMetadata>,
    pub(super) branch: String,
    pub(super) query: QueryId,
    pub(super) sink: SinkId,
}

/// The writer of one task.
pub(super) struct TaskWriter {
    pub(super) target: Target,
    pub(super) partition: u32,
    /// Who writes, with the first epoch that the next file can belong to.
    pub(super) staged: Staged,
    pub(super) exec: Arc<TaskContext>,
    /// The files of the running epoch; `None` before its first rows.
    pub(super) open: Option<DataFileWriter>,
}

impl TaskWriter {
    async fn add(&mut self, batch: &Batch) -> Result<(), KrishivError> {
        let rows = batch.data();
        if rows.num_rows() == 0 {
            return Ok(());
        }
        let writer = match &mut self.open {
            Some(writer) => writer,
            none => none.insert(DataFileWriter::with_registered(
                &self.target.metadata,
                self.target.registered.clone(),
                TaskIds {
                    partition_id: self.partition,
                    attempt_id: unique_u64(),
                    write_id: &self.staged.write_id(
                        &table_id(&self.target.metadata),
                        self.target.query,
                        &self.target.sink,
                    ),
                },
                DEFAULT_MAX_OPEN_FILES,
                self.exec.consumer().reservation(),
            )?),
        };
        check_required(&writer.arrow, rows)?;
        writer.write(rows).await
    }

    async fn end(&mut self, epoch: EpochId) -> Result<PreparedTxn, KrishivError> {
        let metadata = &self.target.metadata;
        let (written, guard) = match self.open.take() {
            None => (Vec::new(), None),
            Some(writer) => {
                let (files, guard) = writer.finish_guarded().await?;
                (files, Some(guard))
            }
        };
        let rows = written.iter().map(|f| f.rows).sum();
        let files = written
            .into_iter()
            .map(StagedFile::new)
            .collect::<Result<Vec<_>, _>>()?;
        let txn = Payload {
            table: metadata.uuid().to_string(),
            branch: self.target.branch.clone(),
            files: Files {
                epoch: epoch.0,
                schema_id: metadata.current_schema_id(),
                spec_id: metadata.default_partition_spec_id(),
                rows,
                files,
            },
        }
        .into_txn(self.target.sink.clone(), self.staged.generation)?;
        // From here on the checkpoint names the files.
        if let Some(guard) = guard {
            guard.keep();
        }
        self.staged.epoch = epoch.0.saturating_add(1);
        Ok(txn)
    }
}

impl StreamSinkWriter for TaskWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn, KrishivError>> {
        self.end(epoch).boxed()
    }
}
