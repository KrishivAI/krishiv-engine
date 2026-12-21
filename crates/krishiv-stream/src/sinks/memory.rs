// SPDX-License-Identifier: Apache-2.0
//! Spark's memory sink: the rows of a query kept in a named in-process table.
//!
//! Append and update add each epoch's rows; complete replaces the table with each epoch's rows. Only a
//! complete-mode query restarts from its checkpoint (`ResolveWriteToStream.scala:113`); a new query
//! with the same name replaces the table.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::RecordBatch;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{KrishivError, LegacyErrorTemp1299};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::context::StreamTaskContext;
use crate::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};

/// The output mode of a query writing to the memory sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMode {
    /// New rows only.
    Append,
    /// The whole result each epoch.
    Complete,
    /// Changed rows each epoch; the memory sink appends them, as Spark's does.
    Update,
}

#[derive(Debug, Default)]
struct Table {
    batches: Vec<RecordBatch>,
    /// The epoch whose rows replaced the table (complete mode).
    replaced_at: Option<EpochId>,
}

/// The named tables of one process (Spark's `queryName` tables).
#[derive(Debug, Default)]
pub struct MemoryTables {
    tables: Mutex<BTreeMap<String, Arc<Mutex<Table>>>>,
}

impl MemoryTables {
    /// No tables.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The rows of table `name`, in the order written.
    #[must_use]
    pub fn rows(&self, name: &str) -> Vec<RecordBatch> {
        let table = self
            .tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned();
        table.map_or_else(Vec::new, |t| lock(&t).batches.clone())
    }
}

fn lock(table: &Mutex<Table>) -> MutexGuard<'_, Table> {
    table.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The memory sink of one query.
#[derive(Debug, Clone)]
pub struct MemorySink {
    sink_id: SinkId,
    mode: OutputMode,
    table: Arc<Mutex<Table>>,
}

impl MemorySink {
    /// Opens `name` for a query: a fresh query replaces any table of that name.
    ///
    /// # Errors
    /// `_LEGACY_ERROR_TEMP_1299` (Spark's) when `restoring` from `checkpoint_path` in a mode other
    /// than complete.
    pub fn open(
        tables: &MemoryTables,
        name: &str,
        sink_id: SinkId,
        mode: OutputMode,
        restoring: Option<&str>,
    ) -> Result<Self> {
        if let Some(path) = restoring.filter(|_| mode != OutputMode::Complete) {
            return Err(KrishivError::from(LegacyErrorTemp1299 {
                checkpoint_path: path.to_owned(),
            }));
        }
        let mut all = tables.tables.lock().unwrap_or_else(PoisonError::into_inner);
        let table = if restoring.is_some() {
            Arc::clone(all.entry(name.to_owned()).or_default())
        } else {
            let fresh = Arc::new(Mutex::new(Table::default()));
            all.insert(name.to_owned(), Arc::clone(&fresh));
            fresh
        };
        Ok(Self {
            sink_id,
            mode,
            table,
        })
    }
}

impl MemorySink {
    /// A writer for one task; [`StreamSink::writer`] without the task context.
    #[must_use]
    pub fn task_writer(&self) -> Box<dyn StreamSinkWriter> {
        Box::new(MemoryWriter {
            sink: self.clone(),
            rows: Vec::new(),
        })
    }
}

impl StreamSink for MemorySink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceRow
    }

    fn writer(&self, _ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(self.task_writer())
    }

    fn commit(
        &self,
        _key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        ready(Ok(StreamCommitOutcome::NoOp)).boxed()
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _generation: u32,
        _committed_through: Option<EpochId>,
        _floor: Option<(u32, EpochId)>,
        _keep: &'a [PreparedTxn],
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }
}

struct MemoryWriter {
    sink: MemorySink,
    rows: Vec<RecordBatch>,
}

impl StreamSinkWriter for MemoryWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.rows.push(batch.data().clone());
        ready(Ok(())).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        {
            // Every task of a complete-mode epoch adds to the table the first one emptied.
            let mut table = lock(&self.sink.table);
            if self.sink.mode == OutputMode::Complete && table.replaced_at != Some(epoch) {
                table.batches.clear();
                table.replaced_at = Some(epoch);
            }
            table.batches.append(&mut self.rows);
        }
        ready(Ok(PreparedTxn {
            sink_id: self.sink.sink_id.clone(),
            epoch,
            generation: 0,
            format_version: 0,
            has_file_actions: false,
            payload: TxnPayload::None,
        }))
        .boxed()
    }
}
