// SPDX-License-Identifier: Apache-2.0
//! What a sink gets at the start of a run and how a run ends for it (S0 §6.3). A sink that can hold
//! rows back past their group's commit keeps them in its own folder of the checkpoint,
//! `sinks/<sink id>/`, and works on them between two groups and at the end of the run.

use std::fmt;
use std::sync::Arc;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivStreamSinkRowsDeferred as RowsDeferred,
};
use krishiv_types::stream::{EpochId, QueryId, SinkId, TaskId};

use crate::coordinator::store::{CheckpointStore, CreateOutcome, create};
use crate::marker::{decode_marker, marker_path};
use crate::sink::StreamSink;

/// Where the sinks of a checkpoint keep their own files.
const SINKS: &str = "sinks";
/// The folder of a sink's rows that are in no table yet.
const DEFERRED: &str = "deferred";
/// The folder of staged transactions; only the coordinator lists it and deletes from it.
const TXNS: &str = "txns";

/// One run of a query, as its sink sees it.
#[derive(Debug, Clone)]
pub struct SinkRun {
    /// The query.
    pub query_id: QueryId,
    /// The sink's id in the checkpoint.
    pub sink_id: SinkId,
    /// The run's generation.
    pub generation: u32,
    /// The sink's own files.
    pub folder: SinkFolder,
    /// Whether an earlier run may have given the sink a group: a kept manifest has an entry for it,
    /// or one cannot be read.
    pub known: bool,
}

/// How a run ends for its sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Settle {
    /// `availableNow` and `once`: until nothing is held back.
    Finish,
    /// A graceful stop: one more try, within the coordinator's time limit.
    Stop,
}

/// `sinks/<sink id>/` of a checkpoint. Cheap to clone.
#[derive(Clone)]
pub struct SinkFolder {
    store: Arc<dyn CheckpointStore>,
    sink: SinkId,
}

impl fmt::Debug for SinkFolder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SinkFolder")
            .field("sink", &self.sink)
            .finish_non_exhaustive()
    }
}

impl SinkFolder {
    /// The folder of `sink` in the checkpoint behind `store`.
    #[must_use]
    pub fn new(store: Arc<dyn CheckpointStore>, sink: SinkId) -> Self {
        Self { store, sink }
    }

    /// Creates `name` with `bytes`; `false` when a file with other bytes is there.
    ///
    /// # Errors
    /// A name that is not a plain path below the folder, or one in `txns/`. When the store cannot
    /// say whether the file landed.
    pub async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool, KrishivError> {
        created(create(self.store.as_ref(), &self.own(name)?, bytes).await)
    }

    /// The file `name`, `None` when there is none.
    ///
    /// # Errors
    /// As [`Self::create`], for a store that cannot be read.
    pub async fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KrishivError> {
        self.store.read(&self.own(name)?).await
    }

    /// The names that start with `prefix`, a folder with its `/`, sorted.
    ///
    /// # Errors
    /// As [`Self::create`], for a store that cannot be listed.
    pub async fn list(&self, prefix: &str) -> Result<Vec<String>, KrishivError> {
        let folder = prefix
            .strip_suffix('/')
            .ok_or_else(|| internal(format!("a sink lists folders, and `{prefix}` has no `/`")))?;
        let path = format!("{}/", self.own(folder)?);
        let root = self.root();
        let found = self.store.list(&path).await?;
        Ok(found
            .iter()
            .filter_map(|path| path.strip_prefix(&root).map(str::to_owned))
            .collect())
    }

    /// Deletes the file `name`; a name with no file is no error.
    ///
    /// # Errors
    /// As [`Self::create`], for a store that cannot say whether the file is gone.
    pub async fn delete(&self, name: &str) -> Result<(), KrishivError> {
        self.store.delete(&self.own(name)?).await
    }

    /// Creates the transaction file of `task` for `epoch` and gives its path for
    /// [`TxnPayload::Staged`](crate::TxnPayload::Staged).
    ///
    /// # Errors
    /// A file with other bytes is there, or the store cannot say whether the file landed.
    pub async fn create_txn(&self, of: &TxnFile, bytes: &[u8]) -> Result<Arc<str>, KrishivError> {
        let path = of.path(&self.sink);
        if created(create(self.store.as_ref(), &path, bytes).await)? {
            Ok(path.into())
        } else {
            Err(internal(format!("another writer's file is at {path}")))
        }
    }

    /// Reads a transaction file by the path [`Self::create_txn`] gave; `None` when it is gone.
    ///
    /// # Errors
    /// A path that is not one of this sink's transaction files, or a store that cannot be read.
    pub async fn read_txn(&self, path: &str) -> Result<Option<Vec<u8>>, KrishivError> {
        if TxnFile::parse(&self.sink, path).is_none() {
            return Err(internal(format!(
                "{path} is not a transaction file of sink {}",
                self.sink
            )));
        }
        self.store.read(path).await
    }

    /// Whether group `c` was committed as a whole: its marker is there and can be read.
    ///
    /// # Errors
    /// When the store cannot be read.
    pub async fn is_closed(&self, c: EpochId) -> Result<bool, KrishivError> {
        let marker = self.store.read(&marker_path(c)).await?;
        Ok(marker.is_some_and(|bytes| decode_marker(c, &bytes).is_ok()))
    }

    pub(crate) fn store(&self) -> &dyn CheckpointStore {
        self.store.as_ref()
    }

    pub(crate) fn txns(&self) -> String {
        format!("{}{TXNS}/", self.root())
    }

    fn root(&self) -> String {
        format!("{SINKS}/{}/", self.sink)
    }

    fn own(&self, name: &str) -> Result<String, KrishivError> {
        let plain = name
            .split('/')
            .all(|part| !matches!(part, "" | "." | "..") && !part.contains('\\'));
        if !plain || name.split('/').next() == Some(TXNS) {
            return Err(internal(format!(
                "sink {} may not name the checkpoint file `{name}`",
                self.sink
            )));
        }
        Ok(format!("{}{name}", self.root()))
    }
}

/// The name of one staged transaction: `sinks/<sink>/txns/g<generation>/e<epoch>/<task>-<attempt>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TxnFile {
    /// The generation that staged it.
    pub generation: u32,
    /// The epoch it was prepared in.
    pub epoch: EpochId,
    /// The task's partition.
    pub partition: u32,
    /// The task's attempt in its generation.
    pub attempt: u32,
}

impl TxnFile {
    fn path(self, sink: &SinkId) -> String {
        format!(
            "{SINKS}/{sink}/{TXNS}/g{}/e{}/{}-{}",
            self.generation, self.epoch.0, self.partition, self.attempt
        )
    }

    /// `path` read back, only in the one form that [`Self::path`] writes.
    pub(crate) fn parse(sink: &SinkId, path: &str) -> Option<Self> {
        let rest = path.strip_prefix(&format!("{SINKS}/{sink}/{TXNS}/g"))?;
        let (generation, rest) = rest.split_once("/e")?;
        let (epoch, name) = rest.split_once('/')?;
        let (partition, attempt) = name.split_once('-')?;
        let file = Self {
            generation: generation.parse().ok()?,
            epoch: EpochId(epoch.parse().ok()?),
            partition: partition.parse().ok()?,
            attempt: attempt.parse().ok()?,
        };
        // Refuses `+1`, `01` and the like: one file has one name.
        (file.path(sink) == path).then_some(file)
    }

    /// Whether `path` is what `task` of `generation` stages for `epoch`. A task in this process runs
    /// once in a generation.
    pub(crate) fn is_of(
        path: &str,
        sink: &SinkId,
        generation: u32,
        epoch: EpochId,
        task: TaskId,
    ) -> bool {
        Self::parse(sink, path)
            == Some(Self {
                generation,
                epoch,
                partition: task.partition,
                attempt: 0,
            })
    }
}

/// Refuses a start that would leave rows behind: a sink that is no longer in the query, or that no
/// longer holds rows back, has rows in its `deferred/` folder, and those are in no table yet.
///
/// # Errors
/// `KRISHIV_STREAM_SINK_ROWS_DEFERRED`, or a store that cannot be listed.
pub(crate) async fn refuse_deferred_rows(
    store: &dyn CheckpointStore,
    sink: &dyn StreamSink,
    id: &SinkId,
) -> Result<(), KrishivError> {
    let mut left: Option<(String, u64)> = None;
    for path in store.list(&format!("{SINKS}/")).await? {
        let mut parts = path.split('/').skip(1);
        let (Some(of), Some(DEFERRED), Some(_)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if of == id.as_str() && sink.defers_rows() {
            continue;
        }
        match &mut left {
            None => left = Some((of.to_owned(), 1)),
            Some((first, files)) if first == of => *files += 1,
            // The list is sorted: one sink at a time is named.
            Some(_) => break,
        }
    }
    let Some((sink_id, files)) = left else {
        return Ok(());
    };
    Err(RowsDeferred {
        sink: sink_id,
        files: files.to_string(),
    }
    .into())
}

fn created(outcome: CreateOutcome) -> Result<bool, KrishivError> {
    match outcome {
        CreateOutcome::Created => Ok(true),
        CreateOutcome::AlreadyExists => Ok(false),
        CreateOutcome::Unknown(e) => Err(e),
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{Settle, SinkFolder, SinkRun, TxnFile};
}

#[cfg(test)]
mod tests;
