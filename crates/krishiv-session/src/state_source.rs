// SPDX-License-Identifier: Apache-2.0
//! `spark.read.format("statestore")`: the state of a streaming query as a table, read from its checkpoint
//! (`krishiv_stream::state_read`).
//!
//! The analyzer asks the access policy about the checkpoint's path as for any path read, then asks for the columns. That
//! plans the read, and the plan is kept for the planner, so the rows are those of the batch that was described even when
//! the query commits another one meanwhile. All of it runs on the engine's I/O runtime.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use futures::stream::{self, BoxStream, StreamExt as _};
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
use krishiv_exec::{PartitionedRead, PartitionedScan, ScanPushdown};
use krishiv_io::IoScheduler;
use krishiv_memory::MemoryPool;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::TableColumn;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::state_read::{
    GivenOptions, SnapshotSource, StateRead, durable_source, no_path,
};
use krishiv_types::batch::Batch;
use tokio::sync::mpsc;

use crate::session::SessionState;

/// The data source name.
const STATE_STORE: &str = "statestore";

/// Batches read ahead of the query, per partition.
const READ_AHEAD: usize = 1;

/// Whether `format` names the source.
pub(crate) fn handles(format: &str) -> bool {
    format.eq_ignore_ascii_case(STATE_STORE)
}

/// Whether `source` reads the state of a streaming query, not files.
pub(crate) fn is_state(source: &ReadSource) -> bool {
    matches!(source, ReadSource::Files { format, .. } if handles(format))
}

/// The state reads of one query.
pub(crate) struct StateReads {
    runtime: tokio::runtime::Handle,
    stores: Arc<IoScheduler>,
    paths: Arc<dyn PathLocator>,
    memory: Arc<dyn MemoryPool>,
    /// The reads planned so far, by their path and options.
    planned: Mutex<Vec<(Load, Arc<StateTable>)>>,
}

/// The paths and options of a load.
type Load = (Vec<OptionValue>, BTreeMap<String, OptionValue>);

impl std::fmt::Debug for StateReads {
    /// Without the loads: their options may hold a store's keys.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateReads").finish_non_exhaustive()
    }
}

impl StateReads {
    /// The reads of one query of the session, whose paths `paths` places.
    pub(crate) fn for_session(state: &SessionState, paths: Arc<dyn PathLocator>) -> Arc<Self> {
        Arc::new(Self {
            runtime: state.runtime.executor.io_handle().clone(),
            stores: Arc::clone(&state.io),
            paths,
            memory: Arc::clone(&state.memory),
            planned: Mutex::new(Vec::new()),
        })
    }

    /// Plans the read of a load and keeps it for [`Self::provider`]. The columns are those of its table.
    pub(crate) async fn columns(
        &self,
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<Vec<TableColumn>, KrishivError> {
        // Spark hands several paths over in another option, so its source finds none.
        let [path] = paths else {
            return Err(no_path());
        };
        let path = path
            .as_plain()
            .ok_or_else(|| unsupported("a checkpoint path from a secret"))?;
        let given = GivenOptions::parse(
            (options.iter())
                .filter_map(|(name, value)| {
                    let value = plain(name, value).transpose()?;
                    Some(value.map(|value| (name.as_str(), value)))
                })
                .collect::<Result<Vec<_>, _>>()?,
        )?;
        let at = self.paths.locate_with_options(path, options)?;
        let store = self.stores.object_store(&at.store)?;
        let source = durable_source(
            Arc::clone(&store),
            at.path.clone(),
            Arc::clone(&self.memory),
        )?;
        // Dropping this future stops the task.
        let mut task = AbortOnDrop(self.runtime.spawn(async move {
            StateRead::plan(CheckpointRoot::new(store, at.path), &at.display, given).await
        }));
        let read = (&mut task.0).await.map_err(|e| ended(&e))??;
        let columns = (read.columns().iter())
            .map(|c| TableColumn::new(c.name(), c.data_type().clone(), c.nullable()))
            .collect();
        let table = Arc::new(StateTable(Arc::new(Partitions {
            read,
            source,
            runtime: self.runtime.clone(),
            memory: Arc::clone(&self.memory),
        })));
        let load = (paths.to_vec(), options.clone());
        let mut planned = self.planned.lock().unwrap_or_else(PoisonError::into_inner);
        planned.retain(|(of, _)| *of != load);
        planned.push((load, table));
        Ok(columns)
    }

    /// The table [`Self::columns`] planned for `source`.
    pub(crate) fn provider(
        &self,
        source: &ReadSource,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let planned = self.planned.lock().unwrap_or_else(PoisonError::into_inner);
        let found = match source {
            ReadSource::Files { paths, options, .. } => {
                (planned.iter()).find(|((of, with), _)| of == paths && with == options)
            }
            _ => None,
        };
        match found {
            Some((_, table)) => Ok(Arc::clone(table) as _),
            None => Err(internal(
                "a state read was planned before its columns were read".to_owned(),
            )),
        }
    }
}

/// The text of an option the source may read; none for a store's key and for a value whose name says it is a secret,
/// neither of which is an option of the source.
fn plain<'a>(name: &str, value: &'a OptionValue) -> Result<Option<&'a str>, KrishivError> {
    match value {
        OptionValue::Plain(text) => Ok(Some(text)),
        OptionValue::Secret(SecretValue::Inline(_)) => Ok(None),
        _ if name.to_ascii_lowercase().starts_with("fs.") => Ok(None),
        OptionValue::Secret(SecretValue::Reference { .. }) | OptionValue::Url(_) => {
            Err(unsupported(&format!(
                "a secret in the option `{name}` of the statestore source"
            )))
        }
    }
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn ended(e: &tokio::task::JoinError) -> KrishivError {
    internal(format!("the state read's task ended: {e}"))
}

/// A task that is stopped when its caller is dropped.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The state of one operator at one batch.
struct StateTable(Arc<Partitions>);

impl std::fmt::Debug for StateTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("StateTable").field(&self.0.read).finish()
    }
}

impl TableProvider for StateTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        Ok(Arc::new(PartitionedScan::new(
            self.0.read.schema(),
            Arc::clone(&self.0) as Arc<dyn PartitionedRead>,
            "StateStoreScan",
        )))
    }
}

/// Its partitions, which are the checkpoint's key-group ranges.
struct Partitions {
    read: StateRead,
    source: Arc<dyn SnapshotSource>,
    runtime: tokio::runtime::Handle,
    memory: Arc<dyn MemoryPool>,
}

impl PartitionedRead for Partitions {
    fn partitions(&self) -> usize {
        usize::try_from(self.read.partitions()).unwrap_or(usize::MAX)
    }

    fn open(
        &self,
        partition: usize,
    ) -> Result<BoxStream<'static, Result<Batch, KrishivError>>, KrishivError> {
        let partition = u32::try_from(partition)
            .map_err(|_| internal(format!("state partition {partition}")))?;
        let rows = (self.read).open(partition, &self.source, Arc::clone(&self.memory));
        Ok(on_runtime(self.runtime.clone(), rows))
    }
}

/// `rows`, polled by a task of `runtime` from the first poll on. Dropping the stream stops the task.
fn on_runtime<T: Send + 'static>(
    runtime: tokio::runtime::Handle,
    mut rows: BoxStream<'static, Result<T, KrishivError>>,
) -> BoxStream<'static, Result<T, KrishivError>> {
    stream::once(async move {
        let (to, from) = mpsc::channel(READ_AHEAD);
        let task = AbortOnDrop(runtime.spawn(async move {
            while let Some(row) = rows.next().await {
                if to.send(row).await.is_err() {
                    break;
                }
            }
        }));
        stream::unfold(Some((from, task)), |state| async move {
            let (mut from, mut task) = state?;
            if let Some(row) = from.recv().await {
                return Some((row, Some((from, task))));
            }
            // A task that failed must not look like the end of the rows.
            let end = (&mut task.0).await.err()?;
            Some((Err(ended(&end)), None))
        })
    })
    .flatten()
    .boxed()
}

#[cfg(test)]
#[path = "state_source_tests.rs"]
mod tests;
