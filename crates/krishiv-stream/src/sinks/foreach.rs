// SPDX-License-Identifier: Apache-2.0
//! `foreach` (row-scoped) and `foreachBatch` (batch-scoped) sinks.
//!
//! `foreach` calls `open(partitionId, epochId)`, `process` for each row and `close(error)` once per
//! partition and epoch; `close` runs also when `open` returned false and, with the error, when `process`
//! raised, and an error of `close` fails the epoch too (Spark 4.2.0 run, `tests/spark-golden/streaming/sinks`). `foreachBatch` calls the function once
//! per epoch with the epoch's rows and the batch id, the same id and rows on a replay, so it is at
//! least once per batch and is refused in the continuous profile.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{
    ForeachBatchUserFunctionError, ForeachUserFunctionError, InternalError, KrishivError,
};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::context::StreamTaskContext;
use crate::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};

/// The user's row writer (Spark's `ForeachWriter`).
pub trait ForeachWriter: Send {
    /// Starts a partition of an epoch; `false` skips its rows.
    ///
    /// # Errors
    /// The user's error text.
    fn open(&mut self, partition_id: u32, epoch_id: u64) -> std::result::Result<bool, String>;
    /// One row.
    ///
    /// # Errors
    /// The user's error text.
    fn process(&mut self, batch: &RecordBatch, row: usize) -> std::result::Result<(), String>;
    /// Ends the partition, with the error `open` or `process` raised.
    ///
    /// # Errors
    /// The user's error text; it fails the epoch as an error of `process` does.
    fn close(&mut self, error: Option<&str>) -> std::result::Result<(), String>;
}

/// Builds one writer per task.
pub type ForeachFactory = Arc<dyn Fn() -> Box<dyn ForeachWriter> + Send + Sync>;

/// The `foreach` sink.
#[derive(Clone)]
pub struct ForeachSink {
    sink_id: SinkId,
    factory: ForeachFactory,
}

impl std::fmt::Debug for ForeachSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForeachSink").finish_non_exhaustive()
    }
}

impl ForeachSink {
    /// A sink whose tasks each use a writer from `factory`.
    #[must_use]
    pub fn new(sink_id: SinkId, factory: ForeachFactory) -> Self {
        Self { sink_id, factory }
    }
}

impl ForeachSink {
    /// A writer for partition `partition`; [`StreamSink::writer`] without the task context.
    #[must_use]
    pub fn task_writer(&self, partition: u32) -> Box<dyn StreamSinkWriter> {
        Box::new(ForeachTask {
            sink_id: self.sink_id.clone(),
            partition,
            user: (self.factory)(),
            rows: Vec::new(),
        })
    }
}

impl StreamSink for ForeachSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceRow
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(self.task_writer(ctx.task.partition))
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

struct ForeachTask {
    sink_id: SinkId,
    partition: u32,
    user: Box<dyn ForeachWriter>,
    rows: Vec<RecordBatch>,
}

impl ForeachTask {
    fn run(&mut self, epoch: u64) -> std::result::Result<(), String> {
        if !self.user.open(self.partition, epoch)? {
            return Ok(());
        }
        for batch in std::mem::take(&mut self.rows) {
            for row in 0..batch.num_rows() {
                self.user.process(&batch, row)?;
            }
        }
        Ok(())
    }
}

impl StreamSinkWriter for ForeachTask {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.rows.push(batch.data().clone());
        ready(Ok(())).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        let outcome = self.run(epoch.0);
        self.rows.clear();
        let closed = self.user.close(outcome.as_ref().err().map(String::as_str));
        let outcome = match (outcome, closed) {
            (Err(run), Err(close)) => Err(format!("{run}\nclose then failed: {close}")),
            (outcome, closed) => outcome.and(closed),
        };
        let prepared = outcome
            .map_err(|reason| KrishivError::from(ForeachUserFunctionError { reason }))
            .map(|()| none(&self.sink_id, epoch));
        ready(prepared).boxed()
    }

    fn prepare_unassigned(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        if self.rows.is_empty() {
            ready(Ok(none(&self.sink_id, epoch))).boxed()
        } else {
            self.prepare(epoch)
        }
    }
}

/// The user's batch function: the batch id and the epoch's rows.
pub type ForeachBatchFn =
    Arc<dyn Fn(u64, &[RecordBatch]) -> std::result::Result<(), String> + Send + Sync>;

/// The `foreachBatch` sink.
#[derive(Clone)]
pub struct ForeachBatchSink {
    sink_id: SinkId,
    function: ForeachBatchFn,
    /// Rows prepared per epoch, until the epoch's commit.
    staged: Arc<Mutex<BTreeMap<EpochId, Vec<RecordBatch>>>>,
}

impl std::fmt::Debug for ForeachBatchSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForeachBatchSink").finish_non_exhaustive()
    }
}

impl ForeachBatchSink {
    /// A sink calling `function(batch_id, rows)` once per epoch.
    #[must_use]
    pub fn new(sink_id: SinkId, function: ForeachBatchFn) -> Self {
        Self {
            sink_id,
            function,
            staged: Arc::default(),
        }
    }

    /// A writer for one task; [`StreamSink::writer`] without the task context.
    #[must_use]
    pub fn task_writer(&self) -> Box<dyn StreamSinkWriter> {
        Box::new(BatchTask {
            sink: self.clone(),
            rows: Vec::new(),
        })
    }

    /// The check at query start: `foreachBatch` runs in the epoch-batched and triggered profiles.
    ///
    /// # Errors
    /// When `continuous`, naming the profile that works.
    pub fn check_profile(continuous: bool) -> Result<()> {
        if continuous {
            return Err(KrishivError::from(InternalError {
                message: "foreachBatch is not supported in the continuous profile; use the epoch-batched profile".to_owned(),
            }));
        }
        Ok(())
    }
}

impl StreamSink for ForeachBatchSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceBatch
    }

    fn writer(&self, _ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(self.task_writer())
    }

    /// Calls the function for every epoch up to the group's, oldest first, each once.
    fn commit(
        &self,
        key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        // The rows of an epoch stay staged until the function returns `Ok`, so a retried commit
        // calls it again for the epoch that failed instead of reporting it committed.
        let outcome = loop {
            let next = {
                let staged = self.staged.lock().unwrap_or_else(PoisonError::into_inner);
                staged
                    .iter()
                    .next()
                    .filter(|(epoch, _)| epoch.0 <= key.c.0)
                    .map(|(epoch, rows)| (*epoch, rows.clone()))
            };
            let Some((epoch, rows)) = next else {
                break Ok(StreamCommitOutcome::Committed);
            };
            if let Err(reason) = (self.function)(epoch.0, &rows) {
                break Err(KrishivError::from(ForeachBatchUserFunctionError { reason }));
            }
            self.staged
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&epoch);
        };
        ready(outcome).boxed()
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
        self.staged
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        ready(Ok(())).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        let mut staged = self.staged.lock().unwrap_or_else(PoisonError::into_inner);
        for txn in txns {
            staged.remove(&txn.epoch);
        }
        ready(Ok(())).boxed()
    }
}

struct BatchTask {
    sink: ForeachBatchSink,
    rows: Vec<RecordBatch>,
}

impl StreamSinkWriter for BatchTask {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.rows.push(batch.data().clone());
        ready(Ok(())).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.sink
            .staged
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(epoch)
            .or_default()
            .append(&mut self.rows);
        ready(Ok(none(&self.sink.sink_id, epoch))).boxed()
    }
}

fn none(sink_id: &SinkId, epoch: EpochId) -> PreparedTxn {
    PreparedTxn {
        sink_id: sink_id.clone(),
        epoch,
        generation: 0,
        format_version: 0,
        has_file_actions: false,
        payload: TxnPayload::None,
    }
}
