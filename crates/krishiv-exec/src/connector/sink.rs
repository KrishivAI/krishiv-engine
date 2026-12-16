// SPDX-License-Identifier: Apache-2.0
//! The write into a connector's table: [`ConnectorSink`].
//!
//! - **One task writer per driver.** `sink` stays sync and bounded: it hands each batch to the driver's writer
//!   task through a bounded channel and reports `Blocked` while the channel is full (the connector is behind, which
//!   is the SDK's back-pressure). The task asks the connector for a [`TaskWriter`] of the driver's partition.
//! - **`begin_write` runs once, lazily,** by the first task (or by `finalize` when no driver wrote a row), so a
//!   planned write that never runs begins nothing.
//! - **`finalize` commits.** It waits for every task, then calls `Write::commit` once with one message per
//!   partition (`None` for a partition no driver ran). A task error aborts the job with the messages that exist.
//!   A commit whose outcome is unknown is neither aborted nor retried: the error reaches the caller.
//! - A task whose driver ended without `combine` (cancelled, or another task failed) aborts its writer; one whose
//!   `finalize` never came undoes its finished work with `abort_task`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{
    CommitError, CommitMessage, ConnectorError, Write, WriteContext, WriteHandle, WriteMode,
    WriteRequest as SdkWriteRequest,
};
use krishiv_types::batch::Batch;
use tokio::sync::{OnceCell, mpsc, oneshot};

use super::scan::{ReadHost, Shared};
use crate::context::{InFlight, TaskContext};
use crate::error::{Result, internal};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus};
use crate::operators::{global_ref, local_mut};
use crate::planner::{WriteMode as PlanMode, WriteRequest};

/// Batches queued per driver before its sink blocks.
const QUEUED_BATCHES: usize = 2;

type Outcome = std::result::Result<CommitMessage, KrishivError>;

/// What `begin_write` returned.
struct Began {
    write: Box<dyn Write>,
    handle: WriteHandle,
}

/// Writes its input into a connector's table (see the module docs).
pub(super) struct ConnectorSink {
    shared: Arc<Shared>,
    request: SdkWriteRequest,
}

impl std::fmt::Debug for ConnectorSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorSink")
            .field("connector", &self.shared.name)
            .finish_non_exhaustive()
    }
}

static NEXT_WRITE: AtomicU64 = AtomicU64::new(0);

impl ConnectorSink {
    /// A sink for `request` on the table of `shared`.
    ///
    /// # Errors
    /// The planner's mode has no SDK counterpart (the table's capabilities refuse those first).
    pub(super) fn new(shared: Arc<Shared>, request: &WriteRequest) -> Result<Self> {
        let mode = match request.mode {
            PlanMode::Append => WriteMode::Append,
            PlanMode::Truncate => WriteMode::Overwrite,
            _ => {
                return Err(internal(format!(
                    "connector {} cannot write in mode {}",
                    shared.name,
                    request.mode.operation()
                )));
            }
        };
        let write_id = request.write_id.clone().unwrap_or_else(|| {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos());
            format!(
                "krishiv-{nanos:x}-{}",
                NEXT_WRITE.fetch_add(1, Ordering::Relaxed)
            )
        });
        Ok(Self {
            shared,
            request: SdkWriteRequest::new(mode, SchemaRef::clone(&request.input_schema), write_id),
        })
    }

    fn context(ctx: &TaskContext) -> WriteContext {
        WriteContext::new(Arc::new(ReadHost {
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            consumer: Arc::clone(ctx.consumer().consumer()),
            rows: Arc::new(AtomicU64::new(0)),
        }))
    }
}

/// The job's state, shared by the writer tasks and `finalize`.
struct WriteGlobal {
    began: Arc<OnceCell<Began>>,
    writers: Mutex<Vec<(u32, Writer)>>,
}

/// One driver's writer task, as `finalize` sees it.
struct Writer {
    done: oneshot::Receiver<Outcome>,
    /// `true` once the job is settled (committed, or aborted as a whole); dropped or `false`: undo the task.
    settled: oneshot::Sender<bool>,
}

struct WriteLocal {
    batches: mpsc::Sender<RecordBatch>,
    commit: Option<oneshot::Sender<()>>,
    writer: Option<Writer>,
    failed: Arc<Mutex<Option<KrishivError>>>,
    partition: u32,
}

struct WriterTask {
    shared: Arc<Shared>,
    request: SdkWriteRequest,
    began: Arc<OnceCell<Began>>,
    partition: u32,
    cx: WriteContext,
    batches: mpsc::Receiver<RecordBatch>,
    commit: oneshot::Receiver<()>,
    done: oneshot::Sender<Outcome>,
    settled: oneshot::Receiver<bool>,
    failed: Arc<Mutex<Option<KrishivError>>>,
    /// The query does not end before this task has.
    _in_flight: InFlight,
}

async fn begin(
    shared: &Shared,
    request: &SdkWriteRequest,
    cx: &WriteContext,
    cell: &OnceCell<Began>,
) -> std::result::Result<(), ConnectorError> {
    cell.get_or_try_init(|| async {
        let (write, handle) = shared.table.begin_write(request, cx.clone()).await?;
        Ok(Began { write, handle })
    })
    .await
    .map(drop)
}

impl WriterTask {
    async fn run(mut self) {
        let fail = |this: &Self, e: &ConnectorError| {
            let e = this.shared.error(e);
            *this.failed.lock().unwrap_or_else(PoisonError::into_inner) = Some(e.clone());
            e
        };
        if let Err(e) = begin(&self.shared, &self.request, &self.cx, &self.began).await {
            let e = fail(&self, &e);
            self.batches.close();
            drop(self.done.send(Err(e)));
            return;
        }
        let Some(began) = self.began.get() else {
            return;
        };
        let mut writer = match self
            .shared
            .table
            .task_writer(&began.handle, self.partition, 0, self.cx.clone())
            .await
        {
            Ok(w) => w,
            Err(e) => {
                let e = fail(&self, &e);
                self.batches.close();
                drop(self.done.send(Err(e)));
                return;
            }
        };
        while let Some(b) = self.batches.recv().await {
            if let Err(e) = writer.write(b).await {
                let e = fail(&self, &e);
                self.batches.close();
                if let Err(abort) = writer.abort().await {
                    tracing::warn!(error = %abort, "could not abort a connector task writer");
                }
                drop(self.done.send(Err(e)));
                return;
            }
        }
        if (&mut self.commit).await.is_err() {
            // The driver ended without `combine`: cancelled or failed.
            if let Err(abort) = writer.abort().await {
                tracing::warn!(error = %abort, "could not abort a connector task writer");
            }
            return;
        }
        let message = match writer.finish().await {
            Ok(m) => m,
            Err(e) => {
                let e = fail(&self, &e);
                drop(self.done.send(Err(e)));
                return;
            }
        };
        let sent = self.done.send(Ok(message.clone())).is_ok();
        if !(sent && self.settled.await.unwrap_or(false))
            && let Err(e) = began.write.abort_task(message).await
        {
            tracing::warn!(error = %e, "could not undo a connector task of a failed write");
        }
    }
}

impl Sink for ConnectorSink {
    fn name(&self) -> &'static str {
        "ConnectorWrite"
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(WriteGlobal {
            began: Arc::new(OnceCell::new()),
            writers: Mutex::new(Vec::new()),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<WriteGlobal>(global, "ConnectorWrite")?;
        let (batches_tx, batches_rx) = mpsc::channel(QUEUED_BATCHES);
        let (commit_tx, commit_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let (settled_tx, settled_rx) = oneshot::channel();
        let failed = Arc::new(Mutex::new(None));
        let task = WriterTask {
            shared: Arc::clone(&self.shared),
            request: self.request.clone(),
            began: Arc::clone(&g.began),
            partition: ctx.partition(),
            cx: Self::context(ctx),
            batches: batches_rx,
            commit: commit_rx,
            done: done_tx,
            settled: settled_rx,
            failed: Arc::clone(&failed),
            _in_flight: ctx.query().blocking_started(),
        };
        // Detached: it ends on its own once its channels close.
        drop(crate::console::spawn_named(
            ctx.executor(),
            ctx.query(),
            ctx.query().class(),
            &crate::console::io_task_name("connector-write"),
            Box::pin(task.run()),
        ));
        Ok(Box::new(WriteLocal {
            batches: batches_tx,
            commit: Some(commit_tx),
            writer: Some(Writer {
                done: done_rx,
                settled: settled_tx,
            }),
            failed,
            partition: ctx.partition(),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _global: &GlobalState,
    ) -> Result<SinkStatus> {
        let local = local_mut::<WriteLocal>(local, "ConnectorWrite")?;
        if !input.is_unweighted() {
            return Err(internal(
                "a connector write takes insert-only rows (weight 1)".to_owned(),
            ));
        }
        let (data, _) = input.into_parts();
        match local.batches.try_send(data) {
            Ok(()) if local.batches.capacity() == 0 => {
                let tx = local.batches.clone();
                Ok(SinkStatus::Blocked(Box::pin(async move {
                    drop(tx.reserve().await);
                })))
            }
            Ok(()) => Ok(SinkStatus::NeedMoreInput),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(local
                .failed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .unwrap_or_else(|| internal("the connector writer ended early".to_owned()))),
            Err(mpsc::error::TrySendError::Full(_)) => Err(internal(
                "the connector writer's queue was full after a wait".to_owned(),
            )),
        }
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let mut local = local
            .downcast::<WriteLocal>()
            .map_err(|_| internal("wrong local state for ConnectorWrite".to_owned()))?;
        let g = global_ref::<WriteGlobal>(global, "ConnectorWrite")?;
        // Finish the task once the queued batches are written.
        if let Some(commit) = local.commit.take() {
            let _ = commit.send(());
        }
        if let Some(w) = local.writer.take() {
            g.writers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((local.partition, w));
        }
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global_ref::<WriteGlobal>(global, "ConnectorWrite")?;
            let writers =
                std::mem::take(&mut *g.writers.lock().unwrap_or_else(PoisonError::into_inner));
            let mut settled = Vec::with_capacity(writers.len());
            let mut messages: Vec<(u32, CommitMessage)> = Vec::new();
            let mut first_error = None;
            for (partition, w) in writers {
                settled.push(w.settled);
                match w.done.await {
                    Ok(Ok(m)) => messages.push((partition, m)),
                    Ok(Err(e)) => {
                        first_error.get_or_insert(e);
                    }
                    Err(_) => {
                        first_error.get_or_insert_with(|| {
                            internal("a connector writer task died".to_owned())
                        });
                    }
                }
            }
            // No driver wrote: the job still begins and commits (an empty overwrite truncates).
            if first_error.is_none()
                && let Err(e) =
                    begin(&self.shared, &self.request, &Self::context(ctx), &g.began).await
            {
                first_error = Some(self.shared.error(&e));
            }
            let Some(began) = g.began.get() else {
                for s in settled {
                    let _ = s.send(true);
                }
                return Err(first_error
                    .unwrap_or_else(|| internal("the connector write never began".to_owned())));
            };
            let slots = messages
                .iter()
                .map(|(p, _)| *p as usize + 1)
                .max()
                .unwrap_or(0);
            let mut by_partition: Vec<Option<CommitMessage>> = vec![None; slots];
            for (p, m) in messages {
                by_partition[p as usize] = Some(m);
            }
            let id = &self.request.write_id;
            let result = if let Some(e) = first_error {
                if let Err(abort) = began.write.abort(id, by_partition).await {
                    tracing::warn!(error = %abort, "could not abort a failed connector write");
                }
                Err(e)
            } else {
                match began.write.commit(id, by_partition.clone()).await {
                    Ok(()) => Ok(()),
                    Err(CommitError::StateUnknown(e)) => Err(self.shared.error(&e)),
                    Err(CommitError::Failed(e)) => {
                        if let Err(abort) = began.write.abort(id, by_partition).await {
                            tracing::warn!(error = %abort, "could not abort a failed connector write");
                        }
                        Err(self.shared.error(&e))
                    }
                    Err(_) => Err(internal("an unknown connector commit error".to_owned())),
                }
            };
            // The job is settled either way: no task undoes its own part again.
            for s in settled {
                let _ = s.send(true);
            }
            result
        })
    }
}
