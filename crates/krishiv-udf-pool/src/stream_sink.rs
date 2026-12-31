// SPDX-License-Identifier: Apache-2.0
//! [`PythonStreamSink`]: a Python data source's streaming writer as the streaming runtime's `StreamSink`.
//!
//! The writer sees Spark 4.2.0's calls (`tests/spark-golden/streaming/python-source`, "Writer rules"): per epoch one
//! `streamWriter`, a `write` per task, also for a task without rows, then `commit` with a new writer. A failed `write`
//! or `commit` aborts the epoch once and fails the query.
//!
//! **At least once per batch**, as in Spark: a commit that failed, or whose epoch did not become durable, comes again
//! with the same batch id and rows, and only the user's writer can tell by that id that it is done. The commit messages
//! stay in this sink, so the epoch is committed by the process that wrote it, before the epoch's manifest is made: the
//! runtime calls `commit` at the barrier step for this delivery, and a stop before it leaves no manifest, so the epoch
//! is replayed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared, ready};
use krishiv_common::error::{KrishivError, LegacyErrorTemp2070};
use krishiv_exec::Result;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::sources::{SourceInstance, SourceReadLimits, internal};
use crate::stream_writes::{StreamCommitMessage, StreamWriteRows, StreamWriter};

/// A Python data source's streaming writer as a sink of a query.
#[derive(Debug, Clone)]
pub struct PythonStreamSink(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    id: SinkId,
    instance: SourceInstance,
    overwrite: bool,
    limits: SourceReadLimits,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The partitions that have a writer.
    tasks: BTreeSet<u32>,
    /// Per epoch, the tasks that run no `write` for it (before the epoch has a writer).
    idle: BTreeMap<EpochId, BTreeSet<u32>>,
    /// The epochs written and not yet committed.
    epochs: BTreeMap<EpochId, Epoch>,
}

/// The epoch's writer, made once for all its tasks.
type Opening = Shared<BoxFuture<'static, Result<StreamWriter>>>;

type Aborting = Shared<BoxFuture<'static, Result<()>>>;

#[derive(Debug)]
struct Epoch {
    writer: Opening,
    messages: BTreeMap<u32, StreamCommitMessage>,
    /// Tasks without an input partition and without rows: they wrote nothing and have no message.
    skipped: BTreeSet<u32>,
    /// Its abort, once it failed, awaited by every task that fails: nothing more of it is written or committed.
    aborting: Option<Aborting>,
}

type Messages = Vec<Option<StreamCommitMessage>>;

impl PythonStreamSink {
    /// The sink `id` of a query that writes to `instance`, which was made with the schema of the query's rows.
    /// `overwrite` is true in complete mode; Spark refuses update mode. `limits` is each task's, for one epoch's rows.
    #[must_use]
    pub fn new(
        id: SinkId,
        instance: SourceInstance,
        overwrite: bool,
        limits: SourceReadLimits,
    ) -> Self {
        Self(Arc::new(Inner {
            id,
            instance,
            overwrite,
            limits,
            state: Mutex::default(),
        }))
    }

    /// A writer for partition `partition`; [`StreamSink::writer`] without the task context.
    #[must_use]
    pub fn task_writer(&self, partition: u32) -> Box<dyn StreamSinkWriter> {
        self.0.state(|s| s.tasks.insert(partition));
        Box::new(Task {
            rows: self.0.rows(),
            sink: Arc::clone(&self.0),
            partition,
        })
    }
}

impl Inner {
    fn state<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        change(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn rows(&self) -> StreamWriteRows {
        StreamWriteRows::new(&self.instance, self.limits.clone())
    }

    /// The writer of `epoch`, made by the first task that asks.
    fn opening(&self, epoch: EpochId) -> Opening {
        self.state(|s| {
            let idle = s.idle.remove(&epoch);
            let entry = s.epochs.entry(epoch).or_insert_with(|| Epoch {
                writer: self.instance.stream_writer(self.overwrite).shared(),
                messages: BTreeMap::new(),
                skipped: idle.unwrap_or_default(),
                aborting: None,
            });
            entry.writer.clone()
        })
    }

    /// `partition` runs no `write` for `epoch`. An epoch no task writes has no writer and no commit,
    /// as Spark runs no task for it.
    fn skip(&self, partition: u32, epoch: EpochId) {
        self.state(|s| {
            match s.epochs.get_mut(&epoch) {
                Some(e) => e.skipped.insert(partition),
                None => s.idle.entry(epoch).or_default().insert(partition),
            };
        });
    }

    async fn write(&self, partition: u32, epoch: EpochId, rows: StreamWriteRows) -> Result<()> {
        // Without a writer there is nothing to abort, as in Spark.
        let writer = self.opening(epoch).await?;
        if self.state(|s| s.epochs.get(&epoch).is_none_or(|e| e.aborting.is_some())) {
            return Err(aborted());
        }
        match writer.write(rows).await {
            Ok(message) => self.state(|s| {
                let open = s.epochs.get_mut(&epoch);
                let e = open.filter(|e| e.aborting.is_none()).ok_or_else(aborted)?;
                e.skipped.remove(&partition);
                e.messages.insert(partition, message);
                Ok(())
            }),
            Err(e) => Err(self.abort_after(epoch, &writer, e).await),
        }
    }

    /// Aborts `epoch` with its messages by partition, `None` for one that has none; once, whoever asks.
    async fn abort(&self, epoch: EpochId, writer: &StreamWriter) -> Result<()> {
        let aborting = self.state(|s| {
            let e = s.epochs.get_mut(&epoch)?;
            if e.aborting.is_none() {
                let wrote = s.tasks.iter().filter(|t| !e.skipped.contains(t));
                let messages: Messages = wrote.map(|t| e.messages.remove(t)).collect();
                e.aborting = Some(writer.abort(epoch.0, &messages).shared());
            }
            e.aborting.clone()
        });
        match aborting {
            Some(aborting) => aborting.await,
            None => Ok(()),
        }
    }

    /// Aborts `epoch` after `cause` failed it and returns what the query fails with: `cause`, or Spark's "Writing job
    /// failed." when `abort` fails too.
    async fn abort_after(
        &self,
        epoch: EpochId,
        writer: &StreamWriter,
        cause: KrishivError,
    ) -> KrishivError {
        match self.abort(epoch, writer).await {
            Ok(()) => cause,
            Err(e) => {
                tracing::error!(
                    "batch {} of a Python data source failed ({cause}), and its abort failed too: {e}",
                    epoch.0
                );
                LegacyErrorTemp2070 {}.into()
            }
        }
    }

    /// Commits every epoch up to `through`, oldest first.
    async fn commit(&self, through: EpochId) -> Result<StreamCommitOutcome> {
        loop {
            let next = self.state(|s| {
                // Epochs no task wrote.
                s.idle.retain(|epoch, _| *epoch > through);
                let (epoch, e) = s.epochs.first_key_value()?;
                let wrote = s.tasks.iter().filter(|t| !e.skipped.contains(t));
                let messages: Messages = wrote.map(|t| e.messages.get(t).cloned()).collect();
                let failed = e.aborting.is_some();
                (*epoch <= through).then(|| (*epoch, e.writer.clone(), messages, failed))
            });
            let Some((epoch, writer, messages, failed)) = next else {
                return Ok(StreamCommitOutcome::Committed);
            };
            if failed {
                return Err(aborted());
            }
            if messages.iter().any(Option::is_none) {
                return Err(internal(&format!(
                    "a commit of batch {} of a Python data source before every task wrote it",
                    epoch.0
                )));
            }
            let writer = writer.await?;
            if let Err(e) = writer.commit(epoch.0, &messages).await {
                return Err(self.abort_after(epoch, &writer, e).await);
            }
            self.state(|s| s.epochs.remove(&epoch));
        }
    }
}

impl StreamSink for PythonStreamSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceBatch
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(self.task_writer(ctx.task.partition))
    }

    fn commit(
        &self,
        key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        Box::pin(self.0.commit(key.c))
    }

    /// Forgets what an earlier run of the query wrote and did not commit: its epochs are written again.
    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        self.0.state(|s| *s = State::default());
        Box::pin(ready(Ok(LeftStaged::default())))
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let epochs: BTreeSet<EpochId> = txns.iter().map(|t| t.epoch).collect();
            for epoch in epochs {
                let Some(writer) = self
                    .0
                    .state(|s| s.epochs.get(&epoch).map(|e| e.writer.clone()))
                else {
                    continue;
                };
                let aborted = match writer.await {
                    Ok(writer) => self.0.abort(epoch, &writer).await,
                    Err(e) => Err(e),
                };
                // The query goes on after a declined checkpoint: an epoch left here would fail every later commit.
                self.0.state(|s| s.epochs.remove(&epoch));
                aborted?;
            }
            Ok(())
        })
    }
}

fn prepared(sink_id: &SinkId, epoch: EpochId) -> PreparedTxn {
    PreparedTxn {
        sink_id: sink_id.clone(),
        epoch,
        generation: 0,
        format_version: 0,
        has_file_actions: false,
        payload: TxnPayload::None,
    }
}

fn aborted() -> KrishivError {
    internal("this batch of a Python data source was aborted")
}

struct Task {
    sink: Arc<Inner>,
    partition: u32,
    rows: StreamWriteRows,
}

impl StreamSinkWriter for Task {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        Box::pin(ready(self.rows.push(batch.data())))
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        let rows = std::mem::replace(&mut self.rows, self.sink.rows());
        Box::pin(async move {
            self.sink.write(self.partition, epoch, rows).await?;
            Ok(prepared(&self.sink.id, epoch))
        })
    }

    fn prepare_unassigned(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        if !self.rows.is_empty() {
            return self.prepare(epoch);
        }
        self.sink.skip(self.partition, epoch);
        Box::pin(ready(Ok(prepared(&self.sink.id, epoch))))
    }
}
