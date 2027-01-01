// SPDX-License-Identifier: Apache-2.0
//! One task's writer of the sink, as the engine drives it.
//!
//! Each checkpoint gets its own [`Task`], opened by the first rows after the last one: a checkpoint
//! without rows opens nothing and prepares an empty transaction. [`SinkWriter::prepare`] closes the
//! task's files and turns them into a [`PreparedTxn`].
//!
//! The sink needs the epoch of the rows before the first one: for the names of the files, and for
//! the rows of the dead-letter table with the epoch's time. The engine gives it with
//! [`StreamSinkWriter::start_epoch`]; rows without it are an error.

use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_memory::ConsumerHandle;
use krishiv_stream::sink::{PreparedTxn, StreamSinkWriter};
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;

use super::prepared::{Preparer, Section};
use super::records::Records;
use super::requests::Changer;
use super::resolve::{Loader, Resolver};
use super::task::{Epoch, Input, OpenTable, Settings, Task};
use super::writer::Runs;

type Result<T> = std::result::Result<T, KrishivError>;

/// What a [`SinkWriter`] keeps from epoch to epoch.
pub(crate) struct Parts<L: Loader, C, R> {
    pub(crate) resolver: Arc<Resolver<L, C>>,
    pub(crate) settings: Arc<Settings>,
    pub(crate) runs: R,
    /// The option `dynamicMaxOpenFiles`.
    pub(crate) max_open: usize,
    pub(crate) consumer: Arc<ConsumerHandle>,
    pub(crate) records: Records,
    pub(crate) preparer: Preparer,
    /// The branch that the sink writes.
    pub(crate) branch: String,
}

enum State<L: Loader<Table = OpenTable>, C: Changer, R: Runs> {
    /// No rows since the last checkpoint.
    Idle(Input),
    Open(Box<Task<L, C, R>>),
    /// A call failed or was dropped midway.
    Broken,
}

/// See the module's text.
pub(crate) struct SinkWriter<L: Loader<Table = OpenTable>, C: Changer, R: Runs> {
    parts: Parts<L, C, R>,
    /// The running epoch; `None` from a checkpoint to the next start.
    epoch: Option<Epoch>,
    /// The last checkpoint.
    prepared: Option<u64>,
    state: State<L, C, R>,
}

impl<L: Loader<Table = OpenTable>, C: Changer, R: Runs + Clone> SinkWriter<L, C, R> {
    pub(crate) fn new(parts: Parts<L, C, R>, input: Input) -> Self {
        Self {
            parts,
            epoch: None,
            prepared: None,
            state: State::Idle(input),
        }
    }

    /// The rows from now on are of `epoch`.
    pub(crate) fn start_epoch(&mut self, epoch: Epoch) -> Result<()> {
        // A second task at an epoch would reuse the first one's file names.
        let last = self.epoch.map(|e| e.number).max(self.prepared);
        if last.is_some_and(|last| epoch.number <= last) {
            return Err(internal(&format!(
                "epoch {} starts after epoch {}",
                epoch.number,
                last.unwrap_or_default()
            )));
        }
        self.epoch = Some(epoch);
        if let State::Open(task) = &mut self.state {
            task.set_epoch(epoch);
        }
        Ok(())
    }

    async fn push(&mut self, batch: &Batch) -> Result<()> {
        if !batch.is_unweighted() {
            return Err(internal("rows with weights"));
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let epoch = self
            .epoch
            .ok_or_else(|| internal("rows before the start of their epoch"))?;
        let mut task = match std::mem::replace(&mut self.state, State::Broken) {
            State::Open(task) => task,
            State::Idle(input) => {
                let parts = &self.parts;
                Box::new(Task::new(
                    Arc::clone(&parts.resolver),
                    input,
                    Arc::clone(&parts.settings),
                    epoch,
                    parts.runs.clone(),
                    parts.max_open,
                    Arc::clone(&parts.consumer),
                ))
            }
            State::Broken => return Err(broken()),
        };
        task.write(batch.data()).await?;
        self.state = State::Open(task);
        Ok(())
    }

    async fn close(&mut self, epoch: EpochId) -> Result<PreparedTxn> {
        let parts = &self.parts;
        let (staged, input) = match std::mem::replace(&mut self.state, State::Broken) {
            State::Open(task) => task.finish(epoch.0).await?,
            State::Idle(input) => (Vec::new(), input),
            State::Broken => return Err(broken()),
        };
        let sections: Vec<_> = staged
            .into_iter()
            .map(|staged| Section::new(staged, &parts.branch))
            .collect();
        let txn = parts
            .preparer
            .prepare(&parts.records, epoch, &sections)
            .await?;
        self.state = State::Idle(input);
        self.epoch = None;
        self.prepared = Some(epoch.0);
        Ok(txn)
    }
}

impl<L, C, R> StreamSinkWriter for SinkWriter<L, C, R>
where
    L: Loader<Table = OpenTable>,
    C: Changer,
    R: Runs + Clone,
{
    fn start_epoch(&mut self, epoch: EpochId, at_us: i64) -> Result<()> {
        // The inherent method, which takes the two as one.
        SinkWriter::start_epoch(
            self,
            Epoch {
                number: epoch.0,
                at_micros: at_us,
            },
        )
    }

    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.push(batch))
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        Box::pin(self.close(epoch))
    }
}

fn broken() -> KrishivError {
    internal("it is used after a call on it failed")
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("dynamic sink, writer: {what}"),
    }
    .into()
}

#[cfg(test)]
mod tests;
