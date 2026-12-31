// SPDX-License-Identifier: Apache-2.0
//! [`PythonStreamSink`]: a Python data source's streaming writer as the streaming runtime's `StreamSink`.
//!
//! The writer sees Spark 4.2.0's calls (`tests/spark-golden/streaming/python-source`, "Writer rules"): per epoch one
//! `streamWriter`, a `write` per task, also for a task without rows, then `commit` with a new writer. A failed `write`
//! or `commit` aborts the epoch once and fails the query.
//!
//! **At least once per batch**, as in Spark: a commit that failed, or whose epoch did not become durable, comes again
//! with the same batch id and rows, and only the user's writer can tell by that id that it is done. Each task's commit
//! message is in its [`PreparedTxn`], so a manifest that holds them lets a restarted query commit the epoch with a new
//! writer. A runner that commits at the barrier step, before the manifest, hands over no transactions: the sink then
//! commits from the messages it holds. The messages are the user's pickles, so whoever writes the checkpoint location
//! runs code in the Python workers.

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

/// The version of a [`TxnPayload::Inline`] of this sink: the task's partition as 4 bytes, little endian, then its
/// commit message. A task that ran no `write` for the epoch has [`TxnPayload::None`].
const PAYLOAD_VERSION: u8 = 1;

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
    /// Per epoch, the tasks without an input partition and without rows: they ran no `write` and have no message.
    skipped: BTreeMap<EpochId, BTreeSet<u32>>,
    /// The epochs written and not yet committed.
    epochs: BTreeMap<EpochId, Epoch>,
}

/// The epoch's writer, made once for all its tasks.
type Opening = Shared<BoxFuture<'static, Result<StreamWriter>>>;

type Aborting = Shared<BoxFuture<'static, Result<()>>>;

impl State {
    /// The tasks that write `epoch`, or already did.
    fn writing(&self, epoch: EpochId) -> impl Iterator<Item = u32> {
        let skipped = self.skipped.get(&epoch);
        self.tasks
            .iter()
            .copied()
            .filter(move |t| skipped.is_none_or(|skipped| !skipped.contains(t)))
    }
}

#[derive(Debug)]
struct Epoch {
    writer: Opening,
    messages: BTreeMap<u32, StreamCommitMessage>,
    /// Its abort, once it failed, awaited by every task that fails: nothing more of it is written or committed.
    aborting: Option<Aborting>,
}

type Messages = Vec<Option<StreamCommitMessage>>;

/// Each epoch's messages by partition, from the transactions of one commit group.
type Prepared = BTreeMap<EpochId, BTreeMap<u32, StreamCommitMessage>>;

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
        self.task(partition, 0)
    }

    fn task(&self, partition: u32, generation: u32) -> Box<dyn StreamSinkWriter> {
        self.0.state(|s| s.tasks.insert(partition));
        Box::new(Task {
            rows: self.0.rows(),
            sink: Arc::clone(&self.0),
            partition,
            generation,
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
            let entry = s.epochs.entry(epoch).or_insert_with(|| Epoch {
                writer: self.instance.stream_writer(self.overwrite).shared(),
                messages: BTreeMap::new(),
                aborting: None,
            });
            entry.writer.clone()
        })
    }

    /// `partition` runs no `write` for `epoch`. An epoch no task writes has no writer and no commit, as Spark runs no
    /// task for it.
    fn skip(&self, partition: u32, epoch: EpochId) {
        self.state(|s| s.skipped.entry(epoch).or_default().insert(partition));
    }

    async fn write(
        &self,
        partition: u32,
        epoch: EpochId,
        rows: StreamWriteRows,
    ) -> Result<StreamCommitMessage> {
        // It may have skipped an earlier attempt of the epoch; an abort names every task that began a write.
        self.state(|s| {
            if let Some(skipped) = s.skipped.get_mut(&epoch) {
                skipped.remove(&partition);
            }
        });
        // Without a writer there is nothing to abort, as in Spark.
        let writer = self.opening(epoch).await?;
        if self.state(|s| s.epochs.get(&epoch).is_none_or(|e| e.aborting.is_some())) {
            return Err(aborted());
        }
        match writer.write(rows).await {
            Ok(message) => self.state(|s| {
                let open = s.epochs.get_mut(&epoch);
                let e = open.filter(|e| e.aborting.is_none()).ok_or_else(aborted)?;
                e.messages.insert(partition, message.clone());
                Ok(message)
            }),
            Err(e) => Err(self.abort_after(epoch, &writer, e).await),
        }
    }

    /// Aborts `epoch` with its messages by partition, `None` for one that has none; once, whoever asks.
    async fn abort(&self, epoch: EpochId, writer: &StreamWriter) -> Result<()> {
        let aborting = self.state(|s| {
            let mut partitions: BTreeSet<u32> = s.writing(epoch).collect();
            let e = s.epochs.get_mut(&epoch)?;
            if e.aborting.is_none() {
                partitions.extend(e.messages.keys());
                let messages: Messages = partitions.iter().map(|t| e.messages.remove(t)).collect();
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

    /// Commits the epochs of `txns` and those this run wrote up to `through`, oldest first. One that `txns` does not
    /// hold is committed from the messages kept here, never dropped.
    async fn commit(
        &self,
        through: EpochId,
        txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome> {
        let mut epochs = prepared(txns)?;
        self.state(|s| {
            for (epoch, e) in s.epochs.range(..=through) {
                epochs.entry(*epoch).or_insert_with(|| e.messages.clone());
            }
        });
        for (epoch, by_partition) in epochs {
            // An epoch this run wrote needs a message of every task that did not skip it.
            let partial = self.state(|s| {
                s.epochs.get(&epoch).is_some_and(|e| e.aborting.is_none())
                    && s.writing(epoch).any(|t| !by_partition.contains_key(&t))
            });
            if partial {
                return Err(internal(&format!(
                    "a commit of batch {} of a Python data source before every task wrote it",
                    epoch.0
                )));
            }
            // A new writer for an epoch of an earlier run of the query, which this sink did not write.
            let opening = self.opening(epoch);
            let failed = self.state(|s| {
                let e = s.epochs.get_mut(&epoch)?;
                if e.aborting.is_none() {
                    e.messages = by_partition.clone();
                }
                Some(e.aborting.is_some())
            });
            if failed != Some(false) {
                return Err(aborted());
            }
            let messages: Messages = by_partition.into_values().map(Some).collect();
            let writer = opening.await?;
            if let Err(e) = writer.commit(epoch.0, &messages).await {
                return Err(self.abort_after(epoch, &writer, e).await);
            }
            self.state(|s| s.epochs.remove(&epoch));
        }
        self.state(|s| {
            s.epochs.retain(|epoch, _| *epoch > through);
            s.skipped.retain(|epoch, _| *epoch > through);
        });
        Ok(StreamCommitOutcome::Committed)
    }
}

/// The messages in `txns`; an epoch that every task skipped is not in it.
fn prepared(txns: Vec<PreparedTxn>) -> Result<Prepared> {
    let mut epochs = Prepared::new();
    for txn in txns {
        let payload = match &txn.payload {
            TxnPayload::Inline(bytes) if txn.format_version == PAYLOAD_VERSION => bytes,
            TxnPayload::None if txn.format_version == PAYLOAD_VERSION => continue,
            _ => {
                return Err(internal(&format!(
                    "a transaction of batch {} that a Python data source sink of this version did not prepare",
                    txn.epoch.0
                )));
            }
        };
        let (partition, message) = payload.split_first_chunk().ok_or_else(|| {
            internal(&format!(
                "a truncated transaction of batch {} of a Python data source",
                txn.epoch.0
            ))
        })?;
        epochs.entry(txn.epoch).or_default().insert(
            u32::from_le_bytes(*partition),
            StreamCommitMessage::from_bytes(message),
        );
    }
    Ok(epochs)
}

impl StreamSink for PythonStreamSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceBatch
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(self.task(ctx.task.partition, ctx.generation))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        Box::pin(self.0.commit(key.c, txns))
    }

    /// Forgets the epochs of an earlier run, which are committed from their transactions or written again; the sink
    /// stages no objects.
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
                let opening = self
                    .0
                    .state(|s| s.epochs.get(&epoch).map(|e| e.writer.clone()));
                let aborted = match opening {
                    Some(writer) => match writer.await {
                        Ok(writer) => self.0.abort(epoch, &writer).await,
                        Err(e) => Err(e),
                    },
                    None => Ok(()),
                };
                // The query goes on after a declined checkpoint: this attempt of the epoch is never committed.
                self.0.state(|s| {
                    s.epochs.remove(&epoch);
                    s.skipped.remove(&epoch);
                });
                aborted?;
            }
            Ok(())
        })
    }
}

fn aborted() -> KrishivError {
    internal("this batch of a Python data source was aborted")
}

struct Task {
    sink: Arc<Inner>,
    partition: u32,
    generation: u32,
    rows: StreamWriteRows,
}

impl Task {
    fn txn(&self, epoch: EpochId, payload: TxnPayload) -> PreparedTxn {
        PreparedTxn {
            sink_id: self.sink.id.clone(),
            epoch,
            generation: self.generation,
            format_version: PAYLOAD_VERSION,
            has_file_actions: false,
            payload,
        }
    }
}

impl StreamSinkWriter for Task {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        Box::pin(ready(self.rows.push(batch.data())))
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        let rows = std::mem::replace(&mut self.rows, self.sink.rows());
        Box::pin(async move {
            let message = self.sink.write(self.partition, epoch, rows).await?;
            let mut payload = self.partition.to_le_bytes().to_vec();
            payload.extend_from_slice(message.as_bytes());
            Ok(self.txn(epoch, TxnPayload::Inline(payload.into())))
        })
    }

    fn prepare_unassigned(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        if !self.rows.is_empty() {
            return self.prepare(epoch);
        }
        self.sink.skip(self.partition, epoch);
        Box::pin(ready(Ok(self.txn(epoch, TxnPayload::None))))
    }
}
