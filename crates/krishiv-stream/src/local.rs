// SPDX-License-Identifier: Apache-2.0
//! The coordinator's transport when a query runs inside one process (DS-2 §2): the source tasks run
//! on the engine's executor, control messages and acks travel over in-process channels, and the
//! manifest and the sink commit are made here. [`LocalQuery::start`] opens every task's sink writer
//! before it returns, so a sink that cannot open fails the start and not the first epoch.
//!
//! Stateless chains over one source only: an ack with state or watermarks is refused, since this
//! writer would leave them out of the manifest. A sink whose tasks commit themselves
//! ([`crate::marked`]) acks its marks, which the manifest keeps. Staged output is kept inline, and
//! only of a sink that refuses an older run's commit ([`commits_staged`]): a start deletes what the
//! runs before staged before this run has a manifest.
//! A batch-scoped sink may stage too: it gets its transactions at the barrier step, before the
//! manifest, which names none of them.
//! A sink that commits staged output may also put a large transaction into a file of its own
//! ([`crate::sink_run::TxnFile`]), which the manifest names.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::StreamFrame;
use krishiv_exec::{Executor, QueryContext, TaskHandle, WorkloadClass};
use krishiv_memory::Clock;
use krishiv_types::stream::{
    EpochId, QueryId, SinkId, SourceId, SourceIdentity, SourceOffset, SourceSplit, SplitId, TaskId,
};

use crate::ack::BarrierAck;
use crate::context::StreamTaskContext;
use crate::coordinator::facts::EpochFacts;
use crate::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use crate::coordinator::store::{CheckpointStore, PutOutcome};
use crate::data_loss::SourceGap;
use crate::manifest::{ENGINE_VERSION, Manifest, SinkManifest};
use crate::marked::{MarkedOutput, RecordIds};
use crate::marker::marker_path;
use crate::record::{decode_record, record_path};
use crate::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use crate::sink_run::TxnFile;
use crate::sink_staged::{StagedFiles, named_by};
use crate::source::{ReadLimit, ReadUnit, StreamSource};
use crate::task::{
    AckKind, AckSink, BarrierStep, ControlInput, EpochContexts, EpochSourceInput, FrameOutput,
    SourceControl, Stage, StreamTask, WatermarkFrom,
};
use crate::txn_mark::{MarkKey, ProgressMark};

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
    /// The version of the key-group hash.
    pub key_group_hash: u32,
    /// The number of key groups.
    pub key_groups: u32,
    /// The number of key-group ranges.
    pub key_group_ranges: u32,
    /// The next stateful operator id of the checkpoint.
    pub next_operator_id: u32,
    /// The next state slot of the checkpoint.
    pub next_state_slot: u32,
    /// The plan features a reader needs.
    pub plan_features: BTreeSet<String>,
}

/// Where a run starts: empty for a new checkpoint.
#[derive(Debug, Clone, Default)]
pub struct LocalStart {
    /// The offsets of the newest durable manifest.
    pub offsets: Offsets,
    /// The newest group the sink is known to hold.
    pub committed_through: Option<EpochId>,
    /// The epoch of the manifest the run restored: a commit up to it is a recovered one (S0 §5.4
    /// step 4).
    pub restored: Option<EpochId>,
    /// The staged transactions that manifest names and no group committed: the first commit of the
    /// run, up to `restored`, gets them.
    pub open: Vec<PreparedTxn>,
}

/// Whether a local run keeps the staged transactions of `sink`: its manifests name them until their
/// group is committed, and a restart commits them again.
///
/// The sink must refuse the commit of an older run, since the start cleans up before its first
/// manifest. A sink whose tasks commit has marks instead.
pub(crate) fn commits_staged(sink: &dyn StreamSink) -> bool {
    sink.delivery() == Delivery::ExactlyOnce
        && sink.marks().is_none()
        && sink.enforces_writer_token()
}

/// A query to run in this process.
pub struct LocalQuery {
    /// The source.
    pub source: Arc<dyn StreamSource>,
    /// The sink.
    pub sink: Arc<dyn StreamSink>,
    /// The sink's id in the checkpoint.
    pub sink_id: SinkId,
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
    /// The marks the start read, by sink task, when the sink's tasks commit with marks
    /// ([`StreamSink::marks`]); `None` for every other sink.
    pub marks: Option<BTreeMap<u32, ProgressMark>>,
    /// The transaction files that the kept manifests name; `None` keeps every file.
    pub(crate) staged_files: Option<StagedFiles>,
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
        let record_ids = RecordIds::default();
        let parallelism = u32::try_from(self.tasks.len())
            .map_err(|_| internal("a streaming query has too many tasks".to_owned()))?;
        let mut marks = match (self.sink.marks(), self.marks) {
            (Some(sink), Some(read)) => Some((sink, read)),
            (None, None) => None,
            _ => {
                return Err(internal(
                    "the marks of a sink whose tasks commit were not read before its start"
                        .to_owned(),
                ));
            }
        };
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
            let writer = match &mut marks {
                None => TaskWriter::Prepared(self.sink.writer(&ctx)?),
                Some((sink, read)) => {
                    let key = MarkKey {
                        query_id: self.manifest.query_id,
                        sink_id: self.sink_id.clone(),
                        task: id.partition,
                    };
                    TaskWriter::Marked(MarkedOutput::new(
                        sink.task_writer(&key)?,
                        key,
                        generation,
                        parallelism,
                        record_ids.clone(),
                        read.remove(&id.partition),
                    ))
                }
            };
            let assigned = Arc::new(AtomicBool::new(true));
            let output = SinkOutput {
                writer,
                assigned: Arc::clone(&assigned),
                prepared: Arc::clone(&prepared),
            };
            let acks = LocalAcks {
                events: events.clone(),
                prepared,
            };
            let step = BarrierStep::new(stages, WatermarkFrom::Record, ctx, contexts)?;
            let input = EpochSourceInput::new(
                Arc::clone(&self.source),
                ControlQueue { messages, assigned },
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
        let mut open: BTreeMap<EpochId, OpenEpoch> = BTreeMap::new();
        for txn in self.start.open {
            open.entry(txn.epoch).or_default().txns.push(txn);
        }
        let class = self.query.class();
        let handles = ready
            .into_iter()
            .map(|task| self.executor.spawn(class, task))
            .collect();
        Ok(LocalIo {
            writer: LocalWriter {
                facts: self.manifest,
                source: Arc::clone(&self.source),
                sink: self.sink,
                sink_id: self.sink_id,
                restored: self.start.restored,
                record_ids,
                staged_files: self.staged_files,
                state: Mutex::new(WriterState {
                    records: BTreeMap::new(),
                    damaged_markers: BTreeSet::new(),
                    offsets: self.start.offsets,
                    committed_through: self.start.committed_through,
                    open,
                    epoch_facts: None,
                }),
            },
            source: self.source,
            store: self.store,
            clock: self.clock,
            controls,
            events,
            inbox: futures::lock::Mutex::new(inbox),
            handles,
            executor: self.executor,
            class,
            background: Mutex::new(None),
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
struct ControlQueue {
    messages: UnboundedReceiver<SourceControl>,
    /// Whether the task's current epoch has a read unit, for its [`SinkOutput`]. The input reads
    /// the next control message only after it gave out the epoch's barrier.
    assigned: Arc<AtomicBool>,
}

impl ControlInput for ControlQueue {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>, KrishivError>> {
        Box::pin(async move {
            let control = self.messages.next().await;
            if let Some(SourceControl::StartEpoch { units, .. }) = &control {
                self.assigned.store(!units.is_empty(), Ordering::Release);
            }
            Ok(control)
        })
    }
}

/// How a task's rows reach the sink.
enum TaskWriter {
    /// A barrier prepares a transaction, which the coordinator commits.
    Prepared(Box<dyn StreamSinkWriter>),
    /// The task commits at a checkpoint barrier.
    Marked(MarkedOutput),
}

/// The end of a task's chain: rows go to the sink's writer, a barrier leaves what the ack carries.
struct SinkOutput {
    writer: TaskWriter,
    assigned: Arc<AtomicBool>,
    prepared: Arc<Mutex<Vec<PreparedTxn>>>,
}

impl FrameOutput for SinkOutput {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let txn = match (&mut self.writer, frame) {
                (TaskWriter::Marked(output), frame) => output.send(frame).await?,
                (TaskWriter::Prepared(writer), StreamFrame::Data(batch)) => {
                    writer.write(&batch).await?;
                    None
                }
                (TaskWriter::Prepared(writer), StreamFrame::Barrier(barrier)) => {
                    Some(if self.assigned.load(Ordering::Acquire) {
                        writer.prepare(barrier.epoch).await?
                    } else {
                        writer.prepare_unassigned(barrier.epoch).await?
                    })
                }
                (TaskWriter::Prepared(writer), StreamFrame::EpochStart(ctx)) => {
                    writer.start_epoch(ctx.epoch, ctx.batch_timestamp_us)?;
                    None
                }
                (TaskWriter::Prepared(_), StreamFrame::Watermark(_) | StreamFrame::End) => None,
            };
            if let Some(txn) = txn {
                lock(&self.prepared).push(txn);
            }
            Ok(())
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

    /// Asks the loop to stop after the epoch it runs, as a stop between two triggers does.
    #[cfg(test)]
    pub(crate) fn stop(&self) {
        let _ = self.0.unbounded_send(CoordinatorEvent::Stop);
    }
}

/// The coordinator's transport and checkpoint store for a query in this process. Dropping it aborts
/// the tasks that still run without waiting for them; [`Self::stop_tasks`] waits.
pub struct LocalIo {
    source: Arc<dyn StreamSource>,
    store: Arc<dyn CheckpointStore>,
    clock: Arc<dyn Clock>,
    writer: LocalWriter,
    controls: BTreeMap<TaskId, UnboundedSender<SourceControl>>,
    events: UnboundedSender<CoordinatorEvent>,
    inbox: futures::lock::Mutex<UnboundedReceiver<CoordinatorEvent>>,
    handles: Vec<TaskHandle>,
    executor: Arc<dyn Executor>,
    class: WorkloadClass,
    /// The sink's [`StreamSink::background`] while it runs.
    background: Mutex<Option<TaskHandle>>,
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
        for handle in self.handles.iter().chain(&*lock(&self.background)) {
            handle.abort();
        }
    }
}

impl LocalIo {
    /// A handle that cancels the run.
    #[must_use]
    pub fn canceller(&self) -> LocalCancel {
        LocalCancel(self.events.clone())
    }

    /// Tells every task that no epoch follows. Each acks its end and closes; the coordinator loop's
    /// `wait_for_close` reads that.
    pub fn end_tasks(&self) {
        for control in self.controls.values() {
            // A task that already closed has dropped its queue.
            let _ = control.unbounded_send(SourceControl::End);
        }
    }

    /// Aborts the tasks that still run and waits until each is gone. A task stops at its next await,
    /// so a sink writer inside a call of the user's is waited for however long the call takes.
    pub async fn stop_tasks(&mut self) {
        for handle in &self.handles {
            handle.abort();
        }
        self.stop_background().await;
        for handle in std::mem::take(&mut self.handles) {
            // A failure was already reported as `TaskLost`; the rest is the abort itself.
            let _ended = handle.await;
        }
    }

    /// Drops the sink's background work and waits until it is gone; the sink is told of the run's end
    /// only after that. An error it reported before stays in the inbox.
    pub(crate) async fn stop_background(&self) {
        let running = lock(&self.background).take();
        if let Some(handle) = running {
            handle.abort();
            let _ended = handle.await;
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

    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SourceSplit, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<(SourceSplit, ReadUnit)>, KrishivError>> {
        Box::pin(async move {
            let mut own = BTreeMap::new();
            for (split, range) in ranges {
                self.check_source(split.source)?;
                own.insert(split.split.clone(), range.clone());
            }
            let units = self.source.read_epoch_units(&own).await?;
            Ok(units
                .into_iter()
                .map(|unit| (self.source_split(unit.split.clone()), unit))
                .collect())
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
            let by_split = self.by_split(offsets)?;
            self.source.committed(&by_split).await
        })
    }

    fn committed_is_destructive(&self, source: SourceId) -> bool {
        self.source.id() == source && self.source.committed_is_destructive()
    }

    /// `None` also for a cut of another source or one that names another source's split.
    fn head(&self, source: SourceId, cut: &Offsets) -> Option<Offsets> {
        self.check_source(source).ok()?;
        let cut = self.by_split(cut).ok()?;
        self.source.head(&cut).map(|head| self.with_source(head))
    }

    fn reached(&self, split: &SourceSplit, at: &SourceOffset, head: &SourceOffset) -> bool {
        split.source == self.source.id() && self.source.reached(&split.split, at, head)
    }

    fn take_gaps(&self, source: SourceId) -> Vec<SourceGap> {
        if source == self.source.id() {
            self.source.take_gaps()
        } else {
            Vec::new()
        }
    }

    fn epoch_facts(&self, epoch: EpochId, facts: &EpochFacts) {
        lock(&self.writer.state).epoch_facts = Some((epoch, facts.clone()));
    }

    fn recovered(&self) {
        let Some(work) = self.writer.sink.background() else {
            return;
        };
        let events = self.events.clone();
        let task = async move {
            let error = match AssertUnwindSafe(work).catch_unwind().await {
                Ok(Ok(())) => return,
                Ok(Err(error)) => error,
                Err(panic) => internal(format!(
                    "the background work of the query's sink panicked: {}",
                    panic_text(panic.as_ref())
                )),
            };
            // A closed inbox means the run is over.
            let _ = events.unbounded_send(CoordinatorEvent::SinkFailed(error));
        };
        let handle = self.executor.spawn(self.class, Box::pin(task));
        *lock(&self.background) = Some(handle);
    }

    fn group_closed(
        &self,
        epoch: EpochId,
        oldest_manifest: EpochId,
    ) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let committed_through = {
                let state = lock(&self.writer.state);
                // That marker cannot be read, so the sink may not count the group as closed.
                if state.damaged_markers.contains(&marker_path(epoch)) {
                    return Ok(());
                }
                state.committed_through
            };
            let key = self.writer.group(epoch, committed_through, &[]);
            if let Err(error) = self.writer.sink.closed(&key, oldest_manifest).await {
                tracing::warn!(
                    sink = %self.writer.sink_id,
                    epoch = epoch.0,
                    %error,
                    "the sink did not clean up after a commit; the next commit tries again"
                );
            }
            Ok(())
        })
    }

    fn manifest_durable(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            if let Some(files) = &self.writer.staged_files {
                files.durable(epoch).await;
            }
            Ok(())
        })
    }

    fn manifest_released(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            if let Some(files) = &self.writer.staged_files {
                files.released(epoch).await;
            }
            Ok(())
        })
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
            // The sink answered for the group: it is done, and the file stays as it is.
            if lock(&self.writer.state).damaged_markers.contains(path) {
                return Ok(PutOutcome::Written);
            }
            let outcome = self.store.put_if_absent(path, bytes).await?;
            if path.starts_with("epochs/") && !path.ends_with(".cut.json") {
                self.remember_record(path, bytes).await?;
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
    /// The marker file at `path` exists and is damaged. Its group is committed again and then counts as
    /// done; the file is never rewritten (S0 §5.4 step 4).
    pub(crate) fn keep_damaged_marker(&self, path: &str) {
        lock(&self.writer.state)
            .damaged_markers
            .insert(path.to_owned());
    }

    /// Takes the end offsets out of an epoch record, and asks the source what it holds now: both go
    /// into the manifest of that epoch. The loop does this through
    /// [`CheckpointStore::put_if_absent`]; a restart calls it for the stored record it replays,
    /// which is not written again.
    ///
    /// # Errors
    /// Bytes that are not a record of the epoch `path` names, a record without end offsets, or the
    /// source's own error when it cannot be asked.
    pub async fn remember_record(&self, path: &str, bytes: &[u8]) -> Result<(), KrishivError> {
        let epoch = path
            .strip_prefix("epochs/")
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| name.parse().ok())
            .map(EpochId)
            .filter(|epoch| record_path(*epoch) == path)
            .ok_or_else(|| internal(format!("{path} is not the path of an epoch record")))?;
        let record = decode_record(epoch, bytes)?.body;
        let ends = record.end_offsets.ok_or_else(|| {
            internal(format!(
                "the record of epoch {} has no end offsets",
                epoch.0
            ))
        })?;
        if let Some(replay) = &record.replay {
            self.writer.record_ids.insert(epoch, replay.id);
        }
        let closed = ClosedEpoch {
            ends,
            identity: self.source.identity().await?,
            high_water: self.source.high_water().await?,
        };
        lock(&self.writer.state).records.insert(epoch, closed);
        Ok(())
    }
}

/// What the manifest of an epoch needs from its record and from the source.
#[derive(Debug, Clone)]
struct ClosedEpoch {
    ends: Offsets,
    /// See [`StreamSource::identity`].
    identity: Option<SourceIdentity>,
    /// See [`StreamSource::high_water`].
    high_water: BTreeMap<SplitId, SourceOffset>,
}

/// What a closed epoch leaves for its group's commit.
#[derive(Debug, Clone, Default)]
struct OpenEpoch {
    txns: Vec<PreparedTxn>,
}

#[derive(Debug)]
struct WriterState {
    /// The epochs whose manifest is not made yet.
    records: BTreeMap<EpochId, ClosedEpoch>,
    /// See [`LocalIo::keep_damaged_marker`].
    damaged_markers: BTreeSet<String>,
    /// The newest manifest's offsets; a split an epoch does not name keeps its own.
    offsets: Offsets,
    committed_through: Option<EpochId>,
    /// Epochs with a manifest whose group is not committed.
    open: BTreeMap<EpochId, OpenEpoch>,
    /// What the loop told of the epoch whose manifest it makes next.
    epoch_facts: Option<(EpochId, EpochFacts)>,
}

/// Makes the manifests and commits the sink.
#[derive(Debug)]
struct LocalWriter {
    facts: ManifestFacts,
    source: Arc<dyn StreamSource>,
    sink: Arc<dyn StreamSink>,
    sink_id: SinkId,
    /// The epoch of the manifest this run restored.
    restored: Option<EpochId>,
    /// The ids of the records without a manifest, which the sink's tasks put in their marks.
    record_ids: RecordIds,
    /// See [`LocalQuery::staged_files`].
    staged_files: Option<StagedFiles>,
    state: Mutex<WriterState>,
}

impl LocalWriter {
    fn batch_scoped(&self) -> bool {
        self.sink.delivery() == Delivery::AtLeastOnceBatch
    }

    /// The commit of the group that ends with `epoch`.
    fn group(
        &self,
        epoch: EpochId,
        committed_through: Option<EpochId>,
        txns: &[PreparedTxn],
    ) -> StreamCommit {
        let recovered = self.restored.is_some_and(|restored| epoch <= restored);
        StreamCommit {
            query_id: self.facts.query_id,
            sink_id: self.sink_id.clone(),
            c: epoch,
            committed_through,
            recovered,
            recovered_set_has_files: recovered && txns.iter().any(|t| t.has_file_actions),
        }
    }

    async fn commit_sink(
        &self,
        epoch: EpochId,
        committed_through: Option<EpochId>,
        txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome, KrishivError> {
        let key = self.group(epoch, committed_through, &txns);
        self.sink.commit(key, txns).await
    }
}

/// `foreachBatch` (R14): a function that fails leaves no manifest, so a restart replays the
/// epoch's record and calls it again with the same batch id and rows.
impl BatchSinkHook for LocalWriter {
    fn call(
        &self,
        epoch: EpochId,
        mut txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            // `check_ack` refuses what another sink staged.
            txns.retain(|t| t.sink_id == self.sink_id);
            let committed_through = lock(&self.state).committed_through;
            self.commit_sink(epoch, committed_through, txns)
                .await
                .map(drop)
        })
    }

    /// A function in this process cannot be interrupted: it ends, and its outcome is dropped.
    fn cancel(&self, _epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Refuses what a manifest made here would lose; `inline` when it keeps the sink's inline payloads:
/// the marks of its tasks, or staged output ([`commits_staged`]). The transactions of `committed`, the
/// batch-scoped sink, are committed by then ([`BatchSinkHook::call`]). `staged` is a sink that commits
/// staged output and the run's generation: only the file that the acking task itself stages for the
/// epoch may be named, since a manifest's files are read and deleted by name.
fn check_ack(
    ack: &BarrierAck,
    inline: bool,
    committed: Option<&SinkId>,
    staged: Option<(&SinkId, u32)>,
) -> Result<(), KrishivError> {
    let lost = if !ack.state.is_empty() {
        "state"
    } else if !ack.watermarks.is_empty() || !ack.split_watermarks.is_empty() {
        "watermarks"
    } else if ack.prepared.iter().any(|t| match &t.payload {
        _ if committed == Some(&t.sink_id) => false,
        TxnPayload::None => false,
        TxnPayload::Inline(_) => !inline,
        TxnPayload::Staged(path) => !staged.is_some_and(|(sink, generation)| {
            t.sink_id == *sink && TxnFile::is_of(path, sink, generation, t.epoch, ack.task)
        }),
    }) {
        "a staged sink transaction"
    } else {
        return Ok(());
    };
    Err(internal(format!(
        "streaming task {:?} acked epoch {} with {lost}, which a local run does not checkpoint",
        ack.task, ack.epoch.0
    )))
}

impl CheckpointWriter for LocalWriter {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        ended: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        let staged = commits_staged(self.sink.as_ref());
        let inline = staged || self.sink.marks().is_some();
        let committed = self.batch_scoped().then_some(&self.sink_id);
        for ack in acks {
            check_ack(
                ack,
                inline,
                committed,
                staged.then_some((&self.sink_id, self.facts.generation)),
            )?;
        }
        // The carried ack of an ended task (R15) repeats the transactions of its own epoch.
        // Those of a batch-scoped sink are committed already, so a restart must not find them open.
        let txns: Vec<PreparedTxn> = acks
            .iter()
            .flat_map(|a| a.prepared.iter())
            .filter(|t| t.epoch == epoch && committed != Some(&t.sink_id))
            .cloned()
            .collect();
        let mut state = lock(&self.state);
        let closed = state
            .records
            .remove(&epoch)
            .ok_or_else(|| internal(format!("epoch {} has no record", epoch.0)))?;
        state.offsets.extend(closed.ends);
        let facts = state
            .epoch_facts
            .take()
            .filter(|(of, _)| *of == epoch)
            .map(|(_, facts)| facts)
            .unwrap_or_default();
        // A restart reads the newest manifest only, so it names the whole group that is still open.
        let earlier = state.open.values().filter(|_| staged);
        let open = earlier
            .flat_map(|epoch| &epoch.txns)
            .chain(&txns)
            .filter(|t| t.payload != TxnPayload::None)
            .cloned()
            .collect();
        let source = self.source.id();
        let mut ended_splits: BTreeMap<SourceId, Vec<SplitId>> = BTreeMap::new();
        for split in ended {
            ended_splits
                .entry(split.source)
                .or_default()
                .push(split.split.clone());
        }
        let manifest = Manifest {
            query_id: self.facts.query_id,
            generation: self.facts.generation,
            epoch,
            source_offsets: state.offsets.clone(),
            state: BTreeMap::new(),
            watermarks: BTreeMap::new(),
            split_watermarks: BTreeMap::new(),
            ended_splits,
            key_group_hash: self.facts.key_group_hash,
            key_groups: self.facts.key_groups,
            key_group_ranges: self.facts.key_group_ranges,
            cleaned_through: BTreeMap::new(),
            staged_cleanup_floor: None,
            sinks: BTreeMap::from([(
                self.sink_id.clone(),
                SinkManifest {
                    committed_through: state.committed_through,
                    open,
                    ..SinkManifest::default()
                },
            )]),
            operators: BTreeMap::new(),
            next_operator_id: self.facts.next_operator_id,
            next_state_slot: self.facts.next_state_slot,
            engine_version: ENGINE_VERSION.to_owned(),
            plan_features: self.facts.plan_features.clone(),
            source_identities: closed
                .identity
                .map(|identity| (source, identity))
                .into_iter()
                .collect(),
            high_water: closed
                .high_water
                .into_iter()
                .map(|(split, offset)| (SourceSplit { source, split }, offset))
                .collect(),
            late_rows: facts.late_rows,
            future_rows: facts.future_rows,
            bad_records: facts.bad_records,
            source_loss: facts.source_loss,
            data_time_us: facts.data_time_us,
        };
        if let Some(files) = &self.staged_files {
            files.note(epoch, named_by(&manifest, &self.sink_id));
        }
        let open = OpenEpoch { txns };
        state.open.insert(epoch, open);
        self.record_ids.forget_through(epoch);
        Ok(manifest)
    }

    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let (committed_through, txns) = {
                let state = lock(&self.state);
                let group = state.open.range(..=epoch);
                (
                    state.committed_through,
                    group.flat_map(|(_, e)| e.txns.iter().cloned()).collect(),
                )
            };
            // The function of a batch-scoped sink ran before the manifest (`BatchSinkHook::call`).
            let advances = self.batch_scoped()
                || self
                    .commit_sink(epoch, committed_through, txns)
                    .await?
                    .advances_mark();
            {
                let mut state = lock(&self.state);
                state.open.retain(|open, _| *open > epoch);
                if advances {
                    state.committed_through = Some(epoch);
                }
            }
            // The source is told by the loop, once the commit marker is durable.
            Ok(())
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
