// SPDX-License-Identifier: Apache-2.0
//! The coordinator's transport when a query runs inside one process (DS-2 §2): the source tasks run
//! on the engine's executor, control messages and acks travel over in-process channels, and the
//! manifest and the sink commit are made here; the [`SinkLedger`] holds the transactions of an
//! exactly-once sink. [`LocalQuery::start`] opens every task's sink writer before it returns, so a
//! sink that cannot open fails the start and not the first epoch.
//!
//! Chains over one source only: the state a task acks goes into the manifest, and an ack with
//! watermarks is refused, since this writer would leave them out.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::StreamFrame;
use krishiv_exec::{Executor, QueryContext, TaskHandle};
use krishiv_memory::Clock;
use krishiv_state::{StateOperatorId, StateSnapshot};
use krishiv_types::stream::{
    EpochId, EpochRecord, QueryId, SinkId, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
};

use crate::ack::BarrierAck;
use crate::checkpoint_file::WriterId;
use crate::context::StreamTaskContext;
use crate::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use crate::coordinator::store::{CheckpointStore, PutOutcome};
use crate::manifest::{ENGINE_VERSION, Manifest, SinkManifest};
use crate::plan_check::StoredOperator;
use crate::record::{decode_record, record_path};
use crate::recovery::SinkLedger;
use crate::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
};
use crate::source::{ReadLimit, ReadUnit, StreamSource};
use crate::task::{
    AckKind, AckSink, BarrierStep, ControlInput, EpochContexts, EpochSourceInput, FrameOutput,
    SourceControl, Stage, StreamTask, WatermarkFrom,
};

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The guard, also after a panic elsewhere: every value here is replaced whole.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One source task: its context and the operators between the source and the sink.
pub struct LocalTask {
    /// The task's identity, generation and confs.
    pub ctx: StreamTaskContext,
    /// The operators, source side first; never empty.
    pub stages: Vec<Stage>,
    /// Makes each stage's execution context per epoch.
    pub contexts: EpochContexts,
}

impl std::fmt::Debug for LocalTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalTask")
            .field("task", &self.ctx.task)
            .field("stages", &self.stages.len())
            .finish_non_exhaustive()
    }
}

/// What the manifests of a run hold besides offsets.
#[derive(Debug, Clone)]
pub struct ManifestFacts {
    /// The query id of the checkpoint.
    pub query_id: QueryId,
    /// The run's generation.
    pub generation: u32,
    /// The run's writer id.
    pub writer: WriterId,
    /// The version of the key-group hash.
    pub key_group_hash: u32,
    /// The number of key groups.
    pub key_groups: u32,
    /// The number of key-group ranges.
    pub key_group_ranges: u32,
    /// The next stateful operator id of the checkpoint.
    pub next_operator_id: u32,
    /// The operators that keep state, by id.
    pub operators: BTreeMap<StateOperatorId, StoredOperator>,
    /// The plan features a reader needs.
    pub plan_features: BTreeSet<String>,
}

/// Where a run starts: empty for a new checkpoint.
#[derive(Debug, Clone, Default)]
pub struct LocalStart {
    /// The offsets of the newest durable manifest.
    pub offsets: Offsets,
    /// The newest group an at-least-once sink is done with; an exactly-once sink's is in the
    /// ledger.
    pub committed_through: Option<EpochId>,
}

/// A query to run in this process.
pub struct LocalQuery {
    /// The source.
    pub source: Arc<dyn StreamSource>,
    /// The sink.
    pub sink: Arc<dyn StreamSink>,
    /// The sink's id in the checkpoint.
    pub sink_id: SinkId,
    /// The sink side of the start, opened with this sink under `sink_id`: it has committed the
    /// restored groups.
    pub ledger: SinkLedger,
    /// The tasks; the coordinator loop's `tasks` list holds the same ids.
    pub tasks: Vec<LocalTask>,
    /// The engine query the tasks run under: cancelling it ends them.
    pub query: Arc<QueryContext>,
    /// Where the tasks run.
    pub executor: Arc<dyn Executor>,
    /// Times the sources' idle waits and the coordinator's sleeps.
    pub clock: Arc<dyn Clock>,
    /// The checkpoint store.
    pub store: Arc<dyn CheckpointStore>,
    /// What the manifests hold besides offsets.
    pub manifest: ManifestFacts,
    /// Where the run starts.
    pub start: LocalStart,
}

impl fmt::Debug for LocalQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalQuery")
            .field("source", &self.source)
            .field("sink_id", &self.sink_id)
            .field("tasks", &self.tasks)
            .field("start", &self.start)
            .finish_non_exhaustive()
    }
}

impl LocalQuery {
    /// Opens a sink writer per task and starts the tasks; they wait for the first epoch.
    ///
    /// # Errors
    /// No task or the same task twice, a clock that cannot time a sleep, an operator that cannot
    /// run in a streaming task, or the sink's error from opening a writer. No task runs then.
    pub fn start(self) -> Result<LocalIo, KrishivError> {
        self.clock.prepare().map_err(KrishivError::from)?;
        if self.tasks.is_empty() {
            return Err(internal("a streaming query needs a task".to_owned()));
        }
        let (events, inbox) = unbounded();
        let mut ready = Vec::with_capacity(self.tasks.len());
        let mut controls = BTreeMap::new();
        for LocalTask {
            ctx,
            stages,
            contexts,
        } in self.tasks
        {
            let (id, generation) = (ctx.task, ctx.generation);
            let (control, messages) = unbounded();
            if controls.insert(id, control).is_some() {
                return Err(internal(format!("streaming task {id:?} is listed twice")));
            }
            let prepared = Arc::new(Mutex::new(Vec::new()));
            let output = SinkOutput {
                writer: self.sink.writer(&ctx)?,
                prepared: Arc::clone(&prepared),
            };
            let acks = LocalAcks {
                events: events.clone(),
                prepared,
            };
            let step = BarrierStep::new(stages, WatermarkFrom::Record, ctx, contexts)?;
            let input = EpochSourceInput::new(
                Arc::clone(&self.source),
                ControlQueue(messages),
                Arc::clone(&self.clock),
            );
            let task = StreamTask::new(input, step, output, Arc::clone(&self.clock))
                .with_acks(Box::new(acks));
            ready.push(run_task(
                task,
                Arc::clone(&self.query),
                (id, generation),
                events.clone(),
            ));
        }
        let class = self.query.class();
        let handles = ready
            .into_iter()
            .map(|task| self.executor.spawn(class, task))
            .collect();
        Ok(LocalIo {
            writer: LocalWriter {
                facts: self.manifest,
                sink: self.sink,
                sink_id: self.sink_id,
                ledger: self.ledger,
                state: Mutex::new(WriterState {
                    records: BTreeMap::new(),
                    offsets: self.start.offsets,
                    committed_through: self.start.committed_through,
                    open: BTreeMap::new(),
                }),
            },
            source: self.source,
            store: self.store,
            clock: self.clock,
            controls,
            events,
            inbox: futures::lock::Mutex::new(inbox),
            handles,
        })
    }
}

/// Runs a task to its end and reports it: `TaskLost` when it failed or panicked, then always
/// `Closed`, after the task and its sink writer are dropped.
fn run_task(
    mut task: StreamTask<EpochSourceInput<ControlQueue>, BarrierStep, SinkOutput>,
    query: Arc<QueryContext>,
    (id, generation): (TaskId, u32),
    events: UnboundedSender<CoordinatorEvent>,
) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let ended = AssertUnwindSafe(task.run(&query)).catch_unwind().await;
        drop(task);
        let error = match ended {
            Ok(Ok(_times)) => None,
            Ok(Err(error)) => Some(error),
            Err(panic) => Some(internal(format!(
                "streaming task {id:?} panicked: {}",
                panic_text(panic.as_ref())
            ))),
        };
        // A closed inbox means the run is over: nobody is left to tell.
        if let Some(error) = error {
            let _ = events.unbounded_send(CoordinatorEvent::TaskLost {
                task: id,
                generation,
                worker_dead: false,
                error,
            });
        }
        let _ = events.unbounded_send(CoordinatorEvent::Closed {
            task: id,
            generation,
        });
    })
}

fn panic_text(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<&'static str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

/// A task's control messages.
#[derive(Debug)]
struct ControlQueue(UnboundedReceiver<SourceControl>);

impl ControlInput for ControlQueue {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>, KrishivError>> {
        Box::pin(async move { Ok(self.0.next().await) })
    }
}

/// The end of a task's chain: rows go to the sink's writer, a barrier prepares its transaction.
struct SinkOutput {
    writer: Box<dyn StreamSinkWriter>,
    prepared: Arc<Mutex<Vec<PreparedTxn>>>,
}

impl FrameOutput for SinkOutput {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            match frame {
                StreamFrame::Data(batch) => self.writer.write(&batch).await,
                StreamFrame::Barrier(barrier) => {
                    let txn = self.writer.prepare(barrier.epoch).await?;
                    lock(&self.prepared).push(txn);
                    Ok(())
                }
                StreamFrame::Watermark(_) | StreamFrame::EpochStart(_) | StreamFrame::End => Ok(()),
            }
        })
    }
}

/// Sends a task's acks to the coordinator. The task passes the barrier to its output first, so the
/// sink's transaction is in `prepared` when the ack is made.
struct LocalAcks {
    events: UnboundedSender<CoordinatorEvent>,
    prepared: Arc<Mutex<Vec<PreparedTxn>>>,
}

impl AckSink for LocalAcks {
    fn ack(&self, mut ack: BarrierAck, kind: AckKind) -> BoxFuture<'_, Result<(), KrishivError>> {
        ack.prepared.append(&mut lock(&self.prepared));
        let event = match kind {
            AckKind::Barrier => CoordinatorEvent::Ack(ack),
            AckKind::Ended => CoordinatorEvent::Ended(ack),
        };
        let sent = self
            .events
            .unbounded_send(event)
            .map_err(|_| internal("the streaming query's coordinator is gone".to_owned()));
        Box::pin(std::future::ready(sent))
    }
}

/// Asks a running query to stop, from any thread.
#[derive(Debug, Clone)]
pub struct LocalCancel(UnboundedSender<CoordinatorEvent>);

impl LocalCancel {
    /// Delivers `Cancel` to the coordinator; does nothing when the run is over.
    pub fn cancel(&self) {
        let _ = self.0.unbounded_send(CoordinatorEvent::Cancel);
    }
}

/// The coordinator's transport and checkpoint store for a query in this process. Dropping it aborts
/// the tasks that still run.
pub struct LocalIo {
    source: Arc<dyn StreamSource>,
    store: Arc<dyn CheckpointStore>,
    clock: Arc<dyn Clock>,
    writer: LocalWriter,
    controls: BTreeMap<TaskId, UnboundedSender<SourceControl>>,
    events: UnboundedSender<CoordinatorEvent>,
    inbox: futures::lock::Mutex<UnboundedReceiver<CoordinatorEvent>>,
    handles: Vec<TaskHandle>,
}

impl std::fmt::Debug for LocalIo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalIo")
            .field("source", &self.source)
            .field("tasks", &self.controls.len())
            .finish_non_exhaustive()
    }
}

impl Drop for LocalIo {
    fn drop(&mut self) {
        self.abort_tasks();
    }
}

impl LocalIo {
    /// Stops every task where it is. Each still reports that it closed, once its operators and its
    /// sink writer are dropped.
    pub fn abort_tasks(&self) {
        for handle in &self.handles {
            handle.abort();
        }
    }

    /// A handle that cancels the run.
    #[must_use]
    pub fn canceller(&self) -> LocalCancel {
        LocalCancel(self.events.clone())
    }

    /// The staged files the first commit left where they are, for the driver to log.
    #[must_use]
    pub fn left_staged_warning(&self) -> Option<String> {
        self.writer.ledger.left_staged_warning()
    }

    /// Tells every task that no epoch follows. Each acks its end and closes; the coordinator loop's
    /// `wait_for_close` reads that.
    pub fn end_tasks(&self) {
        for control in self.controls.values() {
            // A task that already closed has dropped its queue.
            let _ = control.unbounded_send(SourceControl::End);
        }
    }

    fn check_source(&self, source: SourceId) -> Result<(), KrishivError> {
        if source == self.source.id() {
            Ok(())
        } else {
            Err(internal(format!(
                "the query reads source {}, not source {}",
                self.source.id().0,
                source.0
            )))
        }
    }

    /// The per-split map the source takes.
    fn by_split(&self, offsets: &Offsets) -> Result<BTreeMap<SplitId, SourceOffset>, KrishivError> {
        offsets
            .iter()
            .map(|(split, offset)| {
                self.check_source(split.source)?;
                Ok((split.split.clone(), offset.clone()))
            })
            .collect()
    }

    fn with_source(&self, offsets: BTreeMap<SplitId, SourceOffset>) -> Offsets {
        offsets
            .into_iter()
            .map(|(split, offset)| (self.source_split(split), offset))
            .collect()
    }

    fn source_split(&self, split: SplitId) -> SourceSplit {
        SourceSplit {
            source: self.source.id(),
            split,
        }
    }
}

impl CoordinatorIo for LocalIo {
    fn send(&self, task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<(), KrishivError>> {
        let sent = match self.controls.get(&task) {
            // A task that ended has dropped its queue; its `TaskLost` or `Closed` says why, and
            // the coordinator reads that next.
            Some(control) => {
                let _ = control.unbounded_send(msg);
                Ok(())
            }
            None => Err(internal(format!(
                "the query has no streaming task {task:?}"
            ))),
        };
        Box::pin(std::future::ready(sent))
    }

    fn next_event(&self) -> BoxFuture<'_, CoordinatorEvent> {
        Box::pin(async move {
            match self.inbox.lock().await.next().await {
                Some(event) => event,
                // Not reached: `self.events` keeps the channel open.
                None => std::future::pending().await,
            }
        })
    }

    fn initial_offset<'a>(
        &'a self,
        split: &'a SourceSplit,
        at_start: bool,
    ) -> BoxFuture<'a, Result<SourceOffset, KrishivError>> {
        Box::pin(async move {
            self.check_source(split.source)?;
            self.source
                .initial_offset(split.split.clone(), at_start)
                .await
        })
    }

    fn latest_offset<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        Box::pin(async move {
            self.check_source(source)?;
            let start = self.by_split(start)?;
            let end = self.source.latest_offset(&start, limit).await?;
            Ok(self.with_source(end))
        })
    }

    fn supports_available_now(&self, source: SourceId) -> bool {
        source == self.source.id() && self.source.supports_available_now()
    }

    fn prepare_available_now<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        Box::pin(async move {
            self.check_source(source)?;
            let start = self.by_split(start)?;
            let targets = self.source.prepare_available_now(&start).await?;
            Ok(self.with_source(targets))
        })
    }

    fn latest_offset_until<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
        until: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        Box::pin(async move {
            self.check_source(source)?;
            let (start, until) = (self.by_split(start)?, self.by_split(until)?);
            let end = self
                .source
                .latest_offset_until(&start, limit, &until)
                .await?;
            Ok(self.with_source(end))
        })
    }

    fn splits(&self, source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>> {
        Box::pin(async move {
            self.check_source(source)?;
            let splits = self.source.splits().await?;
            Ok(splits.into_iter().map(|s| self.source_split(s)).collect())
        })
    }

    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, KrishivError>> {
        Box::pin(async move {
            self.check_source(split.source)?;
            self.source
                .read_units(split.split.clone(), from.clone(), to.cloned())
                .await
        })
    }

    fn combine_positions(
        &self,
        split: &SourceSplit,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        self.check_source(split.source)?;
        self.source.combine_positions(split.split.clone(), units)
    }

    fn source_committed<'a>(
        &'a self,
        source: SourceId,
        _epoch: EpochId,
        offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            self.check_source(source)?;
            let offsets = self.by_split(offsets)?;
            self.source.committed(&offsets).await
        })
    }

    fn committed_is_destructive(&self, source: SourceId) -> bool {
        source == self.source.id() && self.source.committed_is_destructive()
    }

    /// The writer, for a batch-scoped sink: the user's function runs before the manifest.
    fn batch_sink(&self) -> Option<&dyn BatchSinkHook> {
        self.writer
            .batch_scoped()
            .then_some(&self.writer as &dyn BatchSinkHook)
    }

    fn writer(&self) -> &dyn CheckpointWriter {
        &self.writer
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        let sleep = self
            .clock
            .now()
            .checked_add(duration)
            .map(|deadline| self.clock.sleep_until(deadline));
        match sleep {
            Some(Ok(sleep)) => sleep,
            // `start` checked that the clock can time sleeps: a later failure ends the wait early.
            Some(Err(_)) => Box::pin(std::future::ready(())),
            None => Box::pin(std::future::pending()),
        }
    }
}

/// The store the coordinator loop writes through: the query's own, keeping each epoch record's end
/// offsets for the manifest of that epoch.
impl CheckpointStore for LocalIo {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        Box::pin(async move {
            let outcome = self.store.put_if_absent(path, bytes).await?;
            if path.starts_with("epochs/") && !path.ends_with(".cut.json") {
                self.remember_record(path, bytes)?;
            }
            Ok(outcome)
        })
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        self.store.read(path)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        self.store.list(prefix)
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.store.delete(path)
    }
}

impl LocalIo {
    /// Takes the end offsets out of an epoch record. The loop does this through
    /// [`CheckpointStore::put_if_absent`]; a restart calls it for the stored record it replays,
    /// which is not written again.
    ///
    /// # Errors
    /// Bytes that are not a record of the epoch `path` names, or a record without end offsets.
    pub fn remember_record(&self, path: &str, bytes: &[u8]) -> Result<(), KrishivError> {
        let epoch = path
            .strip_prefix("epochs/")
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| name.parse().ok())
            .map(EpochId)
            .filter(|epoch| record_path(*epoch) == path)
            .ok_or_else(|| internal(format!("{path} is not the name of an epoch record")))?;
        self.remember_ends(&decode_record(epoch, bytes)?.body)
    }

    /// As [`Self::remember_record`], from a record already read.
    ///
    /// # Errors
    /// A record without end offsets.
    pub fn remember_ends(&self, record: &EpochRecord) -> Result<(), KrishivError> {
        let epoch = record.context.epoch;
        let ends = record.end_offsets.clone().ok_or_else(|| {
            internal(format!(
                "the record of epoch {} has no end offsets",
                epoch.0
            ))
        })?;
        lock(&self.writer.state).records.insert(epoch, ends);
        Ok(())
    }
}

#[derive(Debug)]
struct WriterState {
    /// End offsets of epochs whose manifest is not made yet.
    records: BTreeMap<EpochId, Offsets>,
    /// The newest manifest's offsets; a split an epoch does not name keeps its own.
    offsets: Offsets,
    /// See [`LocalStart::committed_through`].
    committed_through: Option<EpochId>,
    /// What the tasks prepared in the epochs with a manifest whose group is not committed; of an
    /// at-least-once sink only.
    open: BTreeMap<EpochId, Vec<PreparedTxn>>,
}

/// Makes the manifests and commits the sink.
#[derive(Debug)]
struct LocalWriter {
    facts: ManifestFacts,
    sink: Arc<dyn StreamSink>,
    sink_id: SinkId,
    ledger: SinkLedger,
    state: Mutex<WriterState>,
}

impl LocalWriter {
    fn batch_scoped(&self) -> bool {
        self.sink.delivery() == Delivery::AtLeastOnceBatch
    }

    /// Whether the ledger holds the sink's transactions and commits them.
    fn in_ledger(&self) -> bool {
        self.sink.delivery() == Delivery::ExactlyOnce
    }

    /// Commits a sink the ledger does not hold.
    async fn commit_sink(
        &self,
        epoch: EpochId,
        committed_through: Option<EpochId>,
        txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome, KrishivError> {
        let key = StreamCommit {
            query_id: self.facts.query_id,
            sink_id: self.sink_id.clone(),
            c: epoch,
            committed_through,
            // The ledger closed the restored groups; this run's own commits are first ones.
            recovered: false,
            // The ledger refuses staged files of such a sink.
            recovered_set_has_files: false,
        };
        self.sink.commit(key, txns).await
    }
}

/// `foreachBatch` (R14): a function that fails leaves no manifest, so a restart replays the
/// epoch's record and calls it again with the same batch id and rows.
impl BatchSinkHook for LocalWriter {
    fn call(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let committed_through = lock(&self.state).committed_through;
            self.commit_sink(epoch, committed_through, Vec::new())
                .await
                .map(drop)
        })
    }

    /// A function in this process cannot be interrupted: it ends, and its outcome is dropped.
    fn cancel(&self, _epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Refuses what a manifest made here would lose.
fn check_ack(ack: &BarrierAck) -> Result<(), KrishivError> {
    if ack.watermarks.is_empty() && ack.split_watermarks.is_empty() {
        return Ok(());
    }
    Err(internal(format!(
        "streaming task {:?} acked epoch {} with watermarks, which a local run does not checkpoint",
        ack.task, ack.epoch.0
    )))
}

impl CheckpointWriter for LocalWriter {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        ended_splits: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        let mut snapshots: BTreeMap<StateOperatorId, Vec<StateSnapshot>> = BTreeMap::new();
        for ack in acks {
            check_ack(ack)?;
            for snapshot in &ack.state {
                let operator = snapshot.namespace.operator;
                if !self.facts.operators.contains_key(&operator) {
                    return Err(internal(format!(
                        "streaming task {:?} acked epoch {} with state of operator {}, which the plan does not have",
                        ack.task, ack.epoch.0, operator.0
                    )));
                }
                snapshots
                    .entry(operator)
                    .or_default()
                    .push(snapshot.clone());
            }
        }
        let mut state = lock(&self.state);
        if !state.records.contains_key(&epoch) {
            return Err(internal(format!("epoch {} has no record", epoch.0)));
        }
        // Also the epochs without a checkpoint since the last manifest: a split this epoch does not
        // name ends where the newest of them left it.
        let later = state.records.split_off(&EpochId(epoch.0.saturating_add(1)));
        for (_, ends) in std::mem::replace(&mut state.records, later) {
            state.offsets.extend(ends);
        }
        let mut ended: BTreeMap<SourceId, Vec<SplitId>> = BTreeMap::new();
        for split in ended_splits {
            ended
                .entry(split.source)
                .or_default()
                .push(split.split.clone());
        }
        let mut sinks = self.ledger.manifest_sinks(epoch, acks)?;
        if !self.in_ledger() {
            sinks.insert(
                self.sink_id.clone(),
                SinkManifest {
                    committed_through: state.committed_through,
                    ..SinkManifest::default()
                },
            );
            // The carried ack of an ended task (R15) repeats the transactions of its own epoch.
            let prepared = acks
                .iter()
                .flat_map(|a| a.prepared.iter())
                .filter(|t| t.epoch == epoch)
                .cloned()
                .collect();
            state.open.insert(epoch, prepared);
        }
        Ok(Manifest {
            query_id: self.facts.query_id,
            generation: self.facts.generation,
            epoch,
            source_offsets: state.offsets.clone(),
            state: snapshots,
            watermarks: BTreeMap::new(),
            split_watermarks: BTreeMap::new(),
            ended_splits: ended,
            key_group_hash: self.facts.key_group_hash,
            key_groups: self.facts.key_groups,
            key_group_ranges: self.facts.key_group_ranges,
            cleaned_through: BTreeMap::new(),
            staged_cleanup_floor: self.ledger.staged_cleanup_floor(),
            sinks,
            operators: self.facts.operators.clone(),
            next_operator_id: self.facts.next_operator_id,
            engine_version: ENGINE_VERSION.to_owned(),
            plan_features: self.facts.plan_features.clone(),
        })
    }

    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            // The first call also clears what an earlier run left staged.
            self.ledger.commit(epoch).await?;
            if self.in_ledger() {
                return Ok(());
            }
            let (committed_through, txns) = {
                let state = lock(&self.state);
                let group = state.open.range(..=epoch);
                (
                    state.committed_through,
                    group.flat_map(|(_, txns)| txns.iter().cloned()).collect(),
                )
            };
            // The function of a batch-scoped sink ran before the manifest (`BatchSinkHook::call`).
            let advances = self.batch_scoped()
                || self
                    .commit_sink(epoch, committed_through, txns)
                    .await?
                    .advances_mark();
            let mut state = lock(&self.state);
            state.open.retain(|open, _| *open > epoch);
            if advances {
                state.committed_through = Some(epoch);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
