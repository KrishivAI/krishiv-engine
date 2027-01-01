// SPDX-License-Identifier: Apache-2.0
//! The coordinator's side of the sink over a run of the query, with the calls of S0 §6.3.
//!
//! [`Coordinator`] opens the [`Committer`] once per run, tries deferred tables again between two
//! groups ([`Coordinator::background`]) and settles them at the end of the run. All of it runs on
//! the I/O runtime: iceberg-rust must never run on a compute worker, and a commit's time limit
//! needs that runtime's timer.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use futures::future::{BoxFuture, select};
use krishiv_common::error::KrishivError;
use krishiv_stream::sink::StreamCommitOutcome;
use krishiv_stream::sink::{LeftStaged, PreparedTxn, StagedCleanup, StreamCommit};
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::super::sink::internal;
use super::committer::{Committer, Parts};
use super::progress;
use super::retry::{Retries, now};

type Result<T> = std::result::Result<T, KrishivError>;

/// How a run ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settle {
    /// `availableNow` and `once`: until no table waits.
    Finish,
    /// A graceful stop: one more try.
    Stop,
}

/// What one run has once it is open.
struct Run {
    committer: Arc<Committer>,
    /// The tables that earlier runs left, until [`Coordinator::background`] takes them.
    retries: Mutex<Option<Retries>>,
}

/// The coordinator's half of the sink for one sink id.
pub(crate) struct Coordinator {
    runtime: Handle,
    run: OnceLock<Run>,
    /// A group was committed, so the list of deferred tables may have changed.
    changed: Arc<Notify>,
}

impl fmt::Debug for Coordinator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Coordinator")
            .field("open", &self.run.get().is_some())
            .finish_non_exhaustive()
    }
}

impl Coordinator {
    /// A half that is not open yet. `runtime` is the I/O runtime.
    pub(crate) fn new(runtime: Handle) -> Self {
        Self {
            runtime,
            run: OnceLock::new(),
            changed: Arc::new(Notify::new()),
        }
    }

    /// Takes over what earlier runs left. `known`: a manifest may have an entry for this sink, so
    /// a group may have been tried before; without one, the sink says that none was.
    pub(crate) async fn open(&self, parts: Parts, known: bool) -> Result<()> {
        if self.run.get().is_some() {
            return Err(opened_twice());
        }
        let committer = Arc::new(Committer::new(parts));
        let opening = Arc::clone(&committer);
        self.on_io(async move {
            if !known {
                opening.first_start().await?;
            }
            opening.restore().await
        })
        .await?;
        let retries = Mutex::new(Some(Retries::restored(&committer.waiting())));
        let run = Run { committer, retries };
        self.run.set(run).map_err(|_| opened_twice())
    }

    /// `StreamSink::commit`.
    pub(crate) async fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome> {
        let committer = self.committer(&key.query_id, &key.sink_id)?;
        let done = self.on_io(async move { committer.commit(&key, &txns).await });
        let done = done.await;
        self.changed.notify_one();
        done
    }

    /// The marker of `key` is durable, and `oldest_manifest` is the oldest one kept: deletes the
    /// records that only older groups need.
    pub(crate) async fn closed(&self, key: &StreamCommit, oldest_manifest: EpochId) -> Result<()> {
        let committer = self.committer(&key.query_id, &key.sink_id)?;
        let committed = key.c.0;
        self.on_io(async move { committer.clean_intents(oldest_manifest.0, committed).await })
            .await
    }

    /// The retries of deferred tables between two groups. It never ends well: it runs until it is
    /// dropped, or until a table fails for good. `None` before [`Self::open`] and after the first
    /// call.
    pub(crate) fn background(&self) -> Option<BoxFuture<'static, Result<()>>> {
        let run = self.run.get()?;
        let mut retries = run.retries.lock().unwrap_or_else(PoisonError::into_inner);
        let retries = retries.take()?;
        let work = keep_trying(
            Arc::clone(&run.committer),
            retries,
            Arc::clone(&self.changed),
        );
        let runtime = self.runtime.clone();
        // Spawned at the first poll: a future that is dropped before starts nothing.
        Some(Box::pin(async move { spawned(&runtime, work).await }))
    }

    /// Settles the deferred tables at the end of a run, after [`Self::background`] was dropped. It
    /// gives the names of those that still wait; their rows stay on disk for the next start.
    pub(crate) async fn settle(&self, how: Settle) -> Result<Vec<String>> {
        let Some(run) = self.run.get() else {
            return Ok(Vec::new());
        };
        let committer = Arc::clone(&run.committer);
        self.on_io(async move {
            let retrier = committer.retrier();
            if how == Settle::Finish {
                let mut retries = Retries::restored(&committer.waiting());
                retrier.drain(&mut retries).await?;
                return Ok(Vec::new());
            }
            let (left, report) = retrier.stop().await;
            for (_, error) in &report.failed {
                tracing::warn!(%error, "a deferred table failed at the stop; the next start tries it again");
            }
            Ok(left.into_iter().map(|table| table.table).collect())
        })
        .await
    }

    /// The sink's metrics in a progress event. No IO.
    pub(crate) fn metrics(&self) -> BTreeMap<String, String> {
        let waiting = self.run.get().map(|run| run.committer.waiting());
        progress::metrics(&waiting.unwrap_or_default())
    }

    /// `StreamSink::recover`.
    pub(crate) async fn recover(
        &self,
        query_id: QueryId,
        sink_id: &SinkId,
        cleanup: StagedCleanup<'_>,
    ) -> Result<LeftStaged> {
        let committer = self.committer(&query_id, sink_id)?;
        let keep = cleanup.keep.to_vec();
        let writers = cleanup.writers.clone();
        let StagedCleanup {
            generation,
            committed_through,
            floor,
            ..
        } = cleanup;
        self.on_io(async move {
            let cleanup = StagedCleanup {
                generation,
                committed_through,
                floor,
                keep: &keep,
                writers: &writers,
            };
            committer.recover(cleanup).await
        })
        .await
    }

    /// `StreamSink::abort`.
    pub(crate) async fn abort(
        &self,
        query_id: QueryId,
        sink_id: &SinkId,
        txns: Vec<PreparedTxn>,
    ) -> Result<()> {
        let committer = self.committer(&query_id, sink_id)?;
        self.on_io(async move { committer.abort(&txns).await })
            .await
    }

    /// The open committer, if it is the one of this query and sink: marks of another id would let
    /// a replay write its rows again.
    fn committer(&self, query_id: &QueryId, sink_id: &SinkId) -> Result<Arc<Committer>> {
        let Some(run) = self.run.get() else {
            let text = format!("the sink {sink_id} is used before it is open");
            return Err(internal(text));
        };
        if !run.committer.is_of(&query_id.to_string(), sink_id.as_str()) {
            let text = format!("query {query_id}, sink {sink_id}: the sink is open for another id");
            return Err(internal(text));
        }
        Ok(Arc::clone(&run.committer))
    }

    async fn on_io<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        spawned(&self.runtime, work).await
    }
}

fn opened_twice() -> KrishivError {
    internal("a streaming sink was opened twice in one run".to_owned())
}

/// Tries each deferred table when its time has come. Only an error ends it.
async fn keep_trying(
    committer: Arc<Committer>,
    mut retries: Retries,
    changed: Arc<Notify>,
) -> Result<()> {
    let retrier = committer.retrier();
    loop {
        let report = retrier.tick(&mut retries).await;
        if let Some((_, error)) = report.failed.into_iter().next() {
            return Err(error);
        }
        let waiting = committer.waiting();
        for table in retries.follow(&waiting, retrier.clock) {
            tracing::warn!(
                table = %table.table,
                error = %table.error,
                "the table cannot take its rows now; they are kept and tried again"
            );
        }
        let commit = Box::pin(changed.notified());
        match retries.pause(now(retrier.clock)) {
            Some(pause) => drop(select(commit, retrier.clock.sleep(pause)).await),
            None => commit.await,
        }
    }
}

/// `work` as a task of `runtime`, which ends when the returned future is dropped.
pub(crate) async fn spawned<T: Send + 'static>(
    runtime: &Handle,
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let mut task = AbortOnDrop(runtime.spawn(work));
    match (&mut task.0).await {
        Ok(done) => done,
        Err(error) => Err(internal(format!("a task of the sink ended early: {error}"))),
    }
}

struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests;
