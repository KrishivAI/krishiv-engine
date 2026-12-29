// SPDX-License-Identifier: Apache-2.0
//! Rows on their way from a query to its reader: a task owns the connection and sends batches, one ahead.

use std::future::Future;

use arrow_array::RecordBatch;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::source::SourceError;

/// `None` is the end, said by the task itself: a task that only went away has not sent everything.
type Sent = Result<Option<RecordBatch>, SourceError>;

/// The task's side.
pub(super) struct Sender(mpsc::Sender<Sent>);

impl Sender {
    /// Sends `batch` when there is one. False: nobody reads any more, so the task can stop.
    pub(super) async fn send(&self, batch: Option<RecordBatch>) -> bool {
        match batch {
            Some(batch) => self.0.send(Ok(Some(batch))).await.is_ok(),
            None => true,
        }
    }
}

/// The reader's side. Dropping it ends the task and its connection.
pub(super) struct Feed {
    batches: mpsc::Receiver<Sent>,
    _task: JoinSet<()>,
    ended: bool,
}

impl Feed {
    pub(super) fn start<F>(work: impl FnOnce(Sender) -> F) -> Self
    where
        F: Future<Output = Result<(), SourceError>> + Send + 'static,
    {
        let (tx, batches) = mpsc::channel(1);
        let work = work(Sender(tx.clone()));
        let mut task = JoinSet::new();
        task.spawn(async move {
            let end = work.await.map(|()| None);
            // Fails only when the reader is gone.
            let _ = tx.send(end).await;
        });
        Self {
            batches,
            _task: task,
            ended: false,
        }
    }

    /// The next rows, or `None` after the last. After an error there is no end, only more errors.
    pub(super) async fn next(&mut self) -> Sent {
        if self.ended {
            return Ok(None);
        }
        let next = self
            .batches
            .recv()
            .await
            .unwrap_or(Err(SourceError::Ended))?;
        self.ended = next.is_none();
        Ok(next)
    }
}
