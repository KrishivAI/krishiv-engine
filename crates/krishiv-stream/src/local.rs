// SPDX-License-Identifier: Apache-2.0
//! The coordinator's transport when a query runs inside one process (DS-2 §2): the source tasks run
//! on the engine's executor, control messages and acks travel over in-process channels, and the
//! manifest and the sink commit are made here. [`LocalQuery::start`] opens every task's sink writer
//! before it returns, so a sink that cannot open fails the start and not the first epoch.
//!
//! A task reads one source, of which a query may have several, or the rows other tasks send it over
//! a hash exchange. The state a task acks goes into the manifest, and so do a continuous run's
//! watermarks. In the other profiles an ack with watermarks is refused, and in all of them one with a
//! staged sink transaction, since this writer would leave them out. A batch-scoped sink may stage
//! one: it gets its transactions at the barrier step, before the manifest, so nothing of them is lost.
//!
//! The continuous profile starts in two steps, because its loop says where the tasks read from only
//! after it ran over this transport: [`LocalQuery::prepare_continuous`] opens everything and
//! [`LocalIo::launch`] then starts the tasks with the units the loop planned. There the
//! source tasks make the watermark ([`LocalTask::watermark`]) and it flows with the rows, over an exchange
//! too; a watermark that no source makes is refused.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{InputState, LocalStreamChannel, StreamFrame};
use krishiv_exec::{Executor, QueryContext, TaskHandle};
use krishiv_memory::{Clock, Reservation};
use krishiv_state::{StateOperatorId, StateSnapshot};
use krishiv_types::stream::{
    EpochId, EpochRecord, ProfileKind, QueryId, SinkId, SourceId, SourceIdentity, SourceOffset,
    SourceSplit, SplitId, TaskId,
};

use crate::ack::BarrierAck;
use crate::context::StreamTaskContext;
use crate::coordinator::continuous::ContinuousStart;
use crate::coordinator::facts::EpochFacts;
use crate::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use crate::coordinator::store::{CheckpointStore, PutOutcome};
use crate::data_loss::SourceGap;
use crate::future_rows::{EventTimeGuard, FutureRowsPolicy};
use crate::manifest::{ENGINE_VERSION, Manifest, SinkManifest};
use crate::plan_check::StoredOperator;
use crate::record::{decode_record, record_path};
use crate::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use crate::source::{ReadLimit, ReadUnit, StreamSource};
use crate::task::{
    AckKind, AckSink, BarrierStep, ContinuousControl, ContinuousSourceInput, ControlInput,
    EpochContexts, EpochSourceInput, FrameOutput, SourceControl, Stage, StreamTask,
    WatermarkAssigner, WatermarkFrom, channel_config, split_watermarks_of,
};

mod exchange;
mod sources;

use self::exchange::{Edges, TaskInput, TaskOutput};
pub use self::exchange::{LocalInput, LocalOutput};
use self::sources::LocalSources;

fn of_source(source: SourceId, splits: Vec<SplitId>) -> Vec<SourceSplit> {
    (splits.into_iter())
        .map(|split| SourceSplit { source, split })
        .collect()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The guard, also after a panic elsewhere: every value here is replaced whole.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A watermark that the source tasks of a continuous run make from the source's own batches.
#[derive(Debug, Clone, Copy)]
pub struct SourceWatermark {
    /// Reads the event times; its column is one of the source's.
    pub guard: EventTimeGuard,
    /// How far the watermark stays behind them, in milliseconds.
    pub delay_ms: i64,
}

/// One source task: its context and the operators between the source and the sink.
pub struct LocalTask {
    /// The task's identity, generation and confs.
    pub ctx: StreamTaskContext,
    /// What it reads: one of [`LocalQuery::sources`], or exchange edges.
    pub input: LocalInput,
    /// Where its rows go.
    pub output: LocalOutput,
    /// The operators, source side first; never empty.
    pub stages: Vec<Stage>,
    /// The watermarks, each with the stage whose input its event times are read from.
    pub guards: Vec<(usize, EventTimeGuard)>,
    /// The watermark of `guards` as the task's source input makes it. Used only in a continuous run,
    /// where the watermark flows with the rows; the epoch records hold it in the other profiles.
    pub watermark: Option<SourceWatermark>,
    /// Makes each stage's execution context per epoch.
    pub contexts: EpochContexts,
}

impl std::fmt::Debug for LocalTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalTask")
            .field("task", &self.ctx.task)
            .field("input", &self.input)
            .field("output", &self.output)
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
    /// The operators that keep state, by id.
    pub operators: BTreeMap<StateOperatorId, StoredOperator>,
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
    /// The watermark of each split in that manifest, which a continuous run goes on from.
    pub split_watermarks: BTreeMap<SourceSplit, (i64, InputState)>,
    /// The query's watermark in that manifest, microseconds: what the operators of a continuous run
    /// take for late from the first row on.
    pub watermark_us: Option<i64>,
    /// The future-row limit of each replayed epoch, as its record has it; the guards of the tasks
    /// hold that of every other epoch.
    pub replayed_policies: BTreeMap<EpochId, Option<FutureRowsPolicy>>,
}

/// A query to run in this process.
pub struct LocalQuery {
    /// The sources, each with its own id.
    pub sources: Vec<Arc<dyn StreamSource>>,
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
}

impl fmt::Debug for LocalQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalQuery")
            .field("sources", &self.sources)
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
    /// No source or task, the same one twice, a task of a source the query does not have or a source
    /// no task reads, exchange edges that do not fit together, a clock that cannot time a sleep, an operator that cannot
    /// run in a streaming task, or the sink's error from opening a writer. No task runs then.
    pub fn start(self) -> Result<LocalIo, KrishivError> {
        let io = self.prepare(false)?;
        io.spawn_waiting(None)?;
        Ok(io)
    }

    /// Opens a sink writer per task for the continuous profile and starts nothing: the coordinator
    /// loop plans over the returned transport, then [`LocalIo::launch`] starts the tasks.
    ///
    /// # Errors
    /// As [`Self::start`], and a task with an event-time watermark that no source makes
    /// ([`LocalTask::watermark`]), which a continuous run in this process does not have yet.
    pub fn prepare_continuous(self) -> Result<LocalIo, KrishivError> {
        self.prepare(true)
    }

    /// Everything of a start but the tasks' spawn.
    fn prepare(self, continuous: bool) -> Result<LocalIo, KrishivError> {
        self.clock.prepare().map_err(KrishivError::from)?;
        if self.tasks.is_empty() {
            return Err(internal("a streaming query needs a task".to_owned()));
        }
        let sources = LocalSources::new(self.sources)?;
        let read: BTreeSet<SourceId> = (self.tasks.iter())
            .filter_map(|task| match task.input {
                LocalInput::Source(source) => Some(source),
                LocalInput::Edges(_) => None,
            })
            .collect();
        for source in &read {
            sources.get(*source)?;
        }
        if let Some(unread) = sources.ids().find(|id| !read.contains(id)) {
            return Err(internal(format!(
                "no streaming task reads source {}",
                unread.0
            )));
        }
        let mut ids = BTreeSet::new();
        if let Some(twice) = self.tasks.iter().find(|task| !ids.insert(task.ctx.task)) {
            return Err(internal(format!(
                "streaming task {:?} is listed twice",
                twice.ctx.task
            )));
        }
        let edges = Edges::of(&self.tasks)?;
        // The confs are the run's: every task has the same.
        let config = (self.tasks.first()).map(|task| channel_config(&task.ctx.conf));
        let channel = LocalStreamChannel::new(config.transpose()?.unwrap_or_default());
        let (events, inbox) = unbounded();
        let mut waiting = Vec::with_capacity(self.tasks.len());
        let mut controls = BTreeMap::new();
        for LocalTask {
            ctx,
            input,
            output,
            stages,
            guards,
            watermark,
            contexts,
        } in self.tasks
        {
            let (id, generation) = (ctx.task, ctx.generation);
            if continuous
                && ((!guards.is_empty() && watermark.is_none())
                    || (watermark.is_some() && !matches!(input, LocalInput::Source(_))))
            {
                return Err(internal(format!(
                    "continuous streaming task {id:?} has an event-time watermark that no source \
                     makes"
                )));
            }
            let prepared = Arc::new(Mutex::new(Vec::new()));
            let assigned = Arc::new(AtomicBool::new(true));
            let input = match input {
                LocalInput::Source(source) => {
                    let (control, messages) = unbounded();
                    controls.insert(id, control);
                    WaitingInput::Source(ControlQueue {
                        messages,
                        source,
                        assigned: Arc::clone(&assigned),
                        assigned_next: false,
                    })
                }
                LocalInput::Edges(from) => {
                    WaitingInput::Edges(edges.reader(&channel, &ctx, &from)?)
                }
            };
            let mut in_flight = None;
            let output = match output {
                LocalOutput::Sink => TaskOutput::Sink(SinkOutput {
                    writer: self.sink.writer(&ctx)?,
                    assigned,
                    prepared: Arc::clone(&prepared),
                    continuous,
                }),
                LocalOutput::Exchange(plan) => {
                    in_flight = Some(ctx.exec.consumer().reservation());
                    edges.writer(&channel, &ctx, &plan)?
                }
            };
            let acks = LocalAcks {
                events: events.clone(),
                prepared,
            };
            let watermarks = if continuous {
                WatermarkFrom::InBand
            } else {
                WatermarkFrom::Record
            };
            let mut step = BarrierStep::new(stages, watermarks, ctx, contexts)?;
            if let Some(us) = self.start.watermark_us.filter(|_| continuous) {
                step = step.with_watermark(us);
            }
            step = step.with_replayed_policies(self.start.replayed_policies.clone());
            for (stage, guard) in guards {
                step = step.with_event_time(stage, guard, None)?;
            }
            waiting.push(WaitingTask {
                id,
                generation,
                input,
                step,
                output,
                acks,
                in_flight,
                watermark: watermark.filter(|_| continuous).map(|source| {
                    WatermarkAssigner::new(source.guard, source.delay_ms)
                        .with_seeds(self.start.split_watermarks.clone())
                        .with_replayed_policies(self.start.replayed_policies.clone())
                }),
            });
        }
        Ok(LocalIo {
            writer: LocalWriter {
                facts: self.manifest,
                sink: self.sink,
                sink_id: self.sink_id,
                restored: self.start.restored,
                continuous,
                state: Mutex::new(WriterState {
                    records: BTreeMap::new(),
                    damaged_markers: BTreeSet::new(),
                    offsets: self.start.offsets,
                    committed_through: self.start.committed_through,
                    open: BTreeMap::new(),
                    epoch_facts: None,
                }),
            },
            sources,
            store: self.store,
            clock: self.clock,
            controls,
            events,
            inbox: futures::lock::Mutex::new(inbox),
            query: self.query,
            executor: self.executor,
            continuous,
            waiting: Mutex::new(Some(waiting)),
            handles: Mutex::new(Vec::new()),
        })
    }
}

/// A task with everything open that is not spawned yet.
struct WaitingTask {
    id: TaskId,
    generation: u32,
    input: WaitingInput,
    step: BarrierStep,
    output: TaskOutput,
    acks: LocalAcks,
    /// What waits in the task's exchange output is charged here.
    in_flight: Option<Reservation>,
    /// Makes the watermark of a continuous source task.
    watermark: Option<WatermarkAssigner>,
}

/// The input of a [`WaitingTask`]; the profile decides how a source is read.
enum WaitingInput {
    Source(ControlQueue),
    Edges(TaskInput),
}

/// Runs a task to its end and reports it: `TaskLost` when it failed or panicked, then always
/// `Closed`, after the task and its sink writer are dropped. `TaskLost` goes out before the drop, which
/// closes the task's side of its exchanges: a peer then fails because this task is gone, and the
/// coordinator, which keeps the first failure, must have the cause by then.
fn run_task(
    mut task: StreamTask<TaskInput, BarrierStep, TaskOutput>,
    query: Arc<QueryContext>,
    (id, generation): (TaskId, u32),
    events: UnboundedSender<CoordinatorEvent>,
) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let ended = AssertUnwindSafe(task.run(&query)).catch_unwind().await;
        let panicked = |panic: Box<dyn std::any::Any + Send>| {
            internal(format!(
                "streaming task {id:?} panicked: {}",
                panic_text(panic.as_ref())
            ))
        };
        // A closed inbox means the run is over: nobody is left to tell.
        let lost = |error| {
            let _ = events.unbounded_send(CoordinatorEvent::TaskLost {
                task: id,
                generation,
                worker_dead: false,
                error,
            });
        };
        let failed = match ended {
            Ok(Ok(_times)) => None,
            Ok(Err(error)) => Some(error),
            Err(panic) => Some(panicked(panic)),
        };
        let told = failed.map(lost).is_some();
        // A user writer's `close` runs when the task is dropped, and may panic as `process` may.
        let dropped = std::panic::catch_unwind(AssertUnwindSafe(|| drop(task)));
        if let (false, Err(panic)) = (told, dropped) {
            lost(panicked(panic));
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
    /// The source the task reads.
    source: SourceId,
    /// Whether the task's current epoch has a read unit, for its [`SinkOutput`]. The input reads
    /// the next control message only after it gave out the epoch's barrier.
    assigned: Arc<AtomicBool>,
    /// The last message, a `BarrierRequest`, gave the task units of the epoch it opens. `assigned`
    /// takes that over with the next call: the request is read before the barrier of the epoch it
    /// closes reaches the sink.
    assigned_next: bool,
}

impl ControlQueue {
    fn check_units(&self, units: &[(SourceSplit, ReadUnit)]) -> Result<(), KrishivError> {
        self.check_splits(units.iter().map(|(split, _)| split))
    }

    fn check_splits<'a>(
        &self,
        mut splits: impl Iterator<Item = &'a SourceSplit>,
    ) -> Result<(), KrishivError> {
        match splits.find(|split| split.source != self.source) {
            Some(split) => Err(internal(format!(
                "a streaming task of source {} was given a split of source {}",
                self.source.0, split.source.0
            ))),
            None => Ok(()),
        }
    }
}

impl ControlInput for ControlQueue {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>, KrishivError>> {
        Box::pin(async move {
            if std::mem::take(&mut self.assigned_next) {
                self.assigned.store(true, Ordering::Release);
            }
            let control = self.messages.next().await;
            match &control {
                Some(SourceControl::StartEpoch { units, .. }) => {
                    self.check_units(units)?;
                    self.assigned.store(!units.is_empty(), Ordering::Release);
                }
                // A continuous task keeps its units, so this only ever turns on.
                Some(SourceControl::BarrierRequest { units, empty, .. }) => {
                    self.check_units(units)?;
                    self.check_splits(empty.iter())?;
                    self.assigned_next = !units.is_empty();
                }
                _ => {}
            }
            Ok(control)
        })
    }
}

/// The end of a task's chain: rows go to the sink's writer, a barrier prepares its transaction.
struct SinkOutput {
    writer: Box<dyn StreamSinkWriter>,
    assigned: Arc<AtomicBool>,
    prepared: Arc<Mutex<Vec<PreparedTxn>>>,
    /// Whether the writer hears of an epoch's start ([`StreamSinkWriter::begin`]).
    continuous: bool,
}

impl FrameOutput for SinkOutput {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            match frame {
                StreamFrame::Data(batch) => self.writer.write(&batch).await,
                StreamFrame::Barrier(barrier) => {
                    let txn = if self.assigned.load(Ordering::Acquire) {
                        self.writer.prepare(barrier.epoch).await?
                    } else {
                        self.writer.prepare_unassigned(barrier.epoch).await?
                    };
                    lock(&self.prepared).push(txn);
                    Ok(())
                }
                StreamFrame::EpochStart(ctx) if self.continuous => {
                    let assigned = self.assigned.load(Ordering::Acquire);
                    self.writer.begin(ctx.epoch, assigned)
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

    /// Asks the loop to stop after the epoch it runs, as a stop between two triggers does.
    #[cfg(test)]
    pub(crate) fn stop(&self) {
        let _ = self.0.unbounded_send(CoordinatorEvent::Stop);
    }
}

/// The coordinator's transport and checkpoint store for a query in this process. Dropping it aborts
/// the tasks that still run without waiting for them; [`Self::stop_tasks`] waits.
pub struct LocalIo {
    sources: LocalSources,
    store: Arc<dyn CheckpointStore>,
    clock: Arc<dyn Clock>,
    writer: LocalWriter,
    controls: BTreeMap<TaskId, UnboundedSender<SourceControl>>,
    events: UnboundedSender<CoordinatorEvent>,
    inbox: futures::lock::Mutex<UnboundedReceiver<CoordinatorEvent>>,
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    /// Whether the tasks read until a barrier ([`LocalQuery::prepare_continuous`]).
    continuous: bool,
    /// The tasks until they are spawned, then `None`.
    waiting: Mutex<Option<Vec<WaitingTask>>>,
    handles: Mutex<Vec<TaskHandle>>,
}

impl std::fmt::Debug for LocalIo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalIo")
            .field("sources", &self.sources)
            .field("tasks", &self.controls.len())
            .finish_non_exhaustive()
    }
}

impl Drop for LocalIo {
    fn drop(&mut self) {
        for handle in lock(&self.handles).iter() {
            handle.abort();
        }
    }
}

impl LocalIo {
    /// Starts the tasks of a continuous run ([`LocalQuery::prepare_continuous`]): each reads its
    /// units of `start`, which the coordinator loop planned, from the first epoch on.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the tasks run already or the run is not a continuous one, or when
    /// `start` names a task the query does not have, leaves one out or gives one a unit of another
    /// source. No task runs then, and none can be started any more.
    pub fn launch(&self, start: ContinuousStart) -> Result<(), KrishivError> {
        self.spawn_waiting(Some(start))
    }

    /// Spawns the waiting tasks, all or none.
    fn spawn_waiting(&self, mut start: Option<ContinuousStart>) -> Result<(), KrishivError> {
        if start.is_some() != self.continuous {
            return Err(internal(
                "the streaming tasks were started in another profile than they were opened for"
                    .to_owned(),
            ));
        }
        let waiting = (lock(&self.waiting).take())
            .ok_or_else(|| internal("the streaming tasks were started twice".to_owned()))?;
        let mut ready = Vec::with_capacity(waiting.len());
        for task in waiting {
            let input = match task.input {
                WaitingInput::Edges(edges) => edges,
                WaitingInput::Source(queue) => {
                    self.source_input(task.id, queue, task.watermark, start.as_mut())?
                }
            };
            let mut stream =
                StreamTask::new(input, task.step, task.output, Arc::clone(&self.clock))
                    .with_acks(Box::new(task.acks));
            if let Some(reservation) = task.in_flight {
                stream = stream.with_in_flight(reservation);
            }
            ready.push(run_task(
                stream,
                Arc::clone(&self.query),
                (task.id, task.generation),
                self.events.clone(),
            ));
        }
        if let Some(unknown) = start.and_then(|start| start.units.into_keys().next()) {
            return Err(internal(format!(
                "the query has no streaming task {unknown:?}"
            )));
        }
        let class = self.query.class();
        let spawned = (ready.into_iter()).map(|task| self.executor.spawn(class, task));
        lock(&self.handles).extend(spawned);
        Ok(())
    }

    /// The open input of source task `id`; takes the task's units out of a continuous `start`.
    fn source_input(
        &self,
        id: TaskId,
        queue: ControlQueue,
        watermark: Option<WatermarkAssigner>,
        start: Option<&mut ContinuousStart>,
    ) -> Result<TaskInput, KrishivError> {
        let source = Arc::clone(self.sources.get(queue.source)?);
        let clock = Arc::clone(&self.clock);
        let Some(start) = start else {
            let input = EpochSourceInput::new(source, queue, clock);
            return Ok(TaskInput::Source(Box::new(input)));
        };
        let units = (start.units.remove(&id)).ok_or_else(|| {
            internal(format!(
                "the start of the run leaves out streaming task {id:?}"
            ))
        })?;
        let empty = start.empty.remove(&id).unwrap_or_default();
        queue.check_units(&units)?;
        queue.check_splits(empty.iter())?;
        queue.assigned.store(!units.is_empty(), Ordering::Release);
        let control = ContinuousControl::new(queue).starting_at(Arc::clone(&start.context));
        let mut input =
            ContinuousSourceInput::new(source, control, units, clock)?.with_empty_splits(empty);
        if let Some(assigner) = watermark {
            input = input.with_watermark(assigner);
        }
        Ok(TaskInput::Continuous(Box::new(input)))
    }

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
    /// so a sink writer inside a call of the user's is waited for however long the call takes. Tasks
    /// that never started are dropped.
    pub async fn stop_tasks(&mut self) {
        drop(lock(&self.waiting).take());
        let handles = std::mem::take(&mut *lock(&self.handles));
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            // A failure was already reported as `TaskLost`; the rest is the abort itself.
            let _ended = handle.await;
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
            self.sources
                .get(split.source)?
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
            let reads = self.sources.get(source)?;
            let start = LocalSources::by_split(source, start)?;
            let end = reads.latest_offset(&start, limit).await?;
            Ok(LocalSources::with_source(source, end))
        })
    }

    fn supports_available_now(&self, source: SourceId) -> bool {
        (self.sources.find(source)).is_some_and(|reads| reads.supports_available_now())
    }

    fn prepare_available_now<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        Box::pin(async move {
            let reads = self.sources.get(source)?;
            let start = LocalSources::by_split(source, start)?;
            let targets = reads.prepare_available_now(&start).await?;
            Ok(LocalSources::with_source(source, targets))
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
            let reads = self.sources.get(source)?;
            let start = LocalSources::by_split(source, start)?;
            let until = LocalSources::by_split(source, until)?;
            let end = reads.latest_offset_until(&start, limit, &until).await?;
            Ok(LocalSources::with_source(source, end))
        })
    }

    fn splits(&self, source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>> {
        Box::pin(async move {
            let splits = self.sources.get(source)?.splits().await?;
            Ok(of_source(source, splits))
        })
    }

    fn splits_now(
        &self,
        source: SourceId,
    ) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>> {
        Box::pin(async move {
            let splits = self.sources.get(source)?.splits_now().await?;
            Ok(of_source(source, splits))
        })
    }

    fn splits_lost<'a>(
        &'a self,
        source: SourceId,
        splits: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let reads = self.sources.get(source)?;
            reads.splits_lost(&LocalSources::by_split(source, splits)?)?;
            // The run goes on without them, so no later manifest may carry their old positions: a
            // split that comes back is a new one.
            (lock(&self.writer.state).offsets).retain(|split, _| !splits.contains_key(split));
            Ok(())
        })
    }

    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, KrishivError>> {
        Box::pin(async move {
            self.sources
                .get(split.source)?
                .read_units(split.split.clone(), from.clone(), to.cloned())
                .await
        })
    }

    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SourceSplit, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<(SourceSplit, ReadUnit)>, KrishivError>> {
        Box::pin(self.sources.read_epoch_units(ranges))
    }

    fn combine_positions(
        &self,
        split: &SourceSplit,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        self.sources
            .get(split.source)?
            .combine_positions(split.split.clone(), units)
    }

    fn source_committed<'a>(
        &'a self,
        source: SourceId,
        _epoch: EpochId,
        offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let reads = self.sources.get(source)?;
            let by_split = LocalSources::by_split(source, offsets)?;
            reads.committed(&by_split).await
        })
    }

    fn committed_is_destructive(&self, source: SourceId) -> bool {
        (self.sources.find(source)).is_some_and(|reads| reads.committed_is_destructive())
    }

    /// `None` also for a cut of another source or one that names another source's split.
    fn head(&self, source: SourceId, cut: &Offsets) -> Option<Offsets> {
        let reads = self.sources.find(source)?;
        let cut = LocalSources::by_split(source, cut).ok()?;
        reads
            .head(&cut)
            .map(|head| LocalSources::with_source(source, head))
    }

    fn reached(&self, split: &SourceSplit, at: &SourceOffset, head: &SourceOffset) -> bool {
        (self.sources.find(split.source)).is_some_and(|reads| reads.reached(&split.split, at, head))
    }

    fn cut_back(&self, split: &SourceSplit, at: &SourceOffset, latest: &SourceOffset) -> bool {
        (self.sources.find(split.source))
            .is_some_and(|reads| reads.cut_back(&split.split, at, latest))
    }

    fn take_gaps(&self, source: SourceId) -> Vec<SourceGap> {
        (self.sources.find(source)).map_or_else(Vec::new, |reads| reads.take_gaps())
    }

    fn epoch_facts(&self, epoch: EpochId, facts: &EpochFacts) {
        lock(&self.writer.state).epoch_facts = Some((epoch, facts.clone()));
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

    fn now(&self) -> Instant {
        self.clock.now()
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

    /// Takes the end offsets out of an epoch record, and asks the sources what they hold now: both go
    /// into the manifest of that epoch. The loop does this through
    /// [`CheckpointStore::put_if_absent`]; a restart calls [`LocalIo::remember`] for the stored record
    /// it replays, which is not written again.
    ///
    /// # Errors
    /// Bytes that are not a record of the epoch `path` names, a record without end offsets of a
    /// profile other than the continuous one, or the source's own error when it cannot be asked.
    pub async fn remember_record(&self, path: &str, bytes: &[u8]) -> Result<(), KrishivError> {
        let epoch = path
            .strip_prefix("epochs/")
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| name.parse().ok())
            .map(EpochId)
            .filter(|epoch| record_path(*epoch) == path)
            .ok_or_else(|| internal(format!("{path} is not the path of an epoch record")))?;
        self.remember(&decode_record(epoch, bytes)?.body).await
    }

    /// [`LocalIo::remember_record`] for a record that is read already.
    ///
    /// # Errors
    /// A record without end offsets of a profile other than the continuous one, or the source's own
    /// error when it cannot be asked.
    pub(crate) async fn remember(&self, record: &EpochRecord) -> Result<(), KrishivError> {
        let epoch = record.context.epoch;
        if record.end_offsets.is_none() && record.profile != ProfileKind::Continuous {
            return Err(internal(format!(
                "the record of epoch {} has no end offsets",
                epoch.0
            )));
        }
        let closed = ClosedEpoch {
            ends: record.end_offsets.clone(),
            identities: self.sources.identities().await?,
            high_water: self.sources.high_water().await?,
        };
        lock(&self.writer.state).records.insert(epoch, closed);
        Ok(())
    }
}

/// What the manifest of an epoch needs from its record and from the sources.
#[derive(Debug, Clone)]
struct ClosedEpoch {
    /// `None` for a continuous epoch: the loop tells its ends ([`EpochFacts::positions`]).
    ends: Option<Offsets>,
    /// See [`StreamSource::identity`].
    identities: BTreeMap<SourceId, SourceIdentity>,
    /// See [`StreamSource::high_water`].
    high_water: Offsets,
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
    sink: Arc<dyn StreamSink>,
    sink_id: SinkId,
    /// The epoch of the manifest this run restored.
    restored: Option<EpochId>,
    /// Whether the tasks ack watermarks: only those of a continuous run make them.
    continuous: bool,
    state: Mutex<WriterState>,
}

impl LocalWriter {
    fn batch_scoped(&self) -> bool {
        self.sink.delivery() == Delivery::AtLeastOnceBatch
    }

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
            recovered: self.restored.is_some_and(|restored| epoch <= restored),
            // `check_ack` refuses staged files, so no group holds any.
            recovered_set_has_files: false,
        };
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

/// Refuses what a manifest made here would lose. The transactions of `committed`, the batch-scoped
/// sink, are committed by then ([`BatchSinkHook::call`]).
fn check_ack(
    ack: &BarrierAck,
    committed: Option<&SinkId>,
    continuous: bool,
) -> Result<(), KrishivError> {
    let watermarks = !ack.watermarks.is_empty() || !ack.split_watermarks.is_empty();
    let lost = if watermarks && !continuous {
        "watermarks"
    } else if ack
        .prepared
        .iter()
        .any(|t| t.payload != TxnPayload::None && committed != Some(&t.sink_id))
    {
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
        let mut snapshots: BTreeMap<StateOperatorId, Vec<StateSnapshot>> = BTreeMap::new();
        let committed = self.batch_scoped().then_some(&self.sink_id);
        for ack in acks {
            check_ack(ack, committed, self.continuous)?;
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
        let closed = state
            .records
            .remove(&epoch)
            .ok_or_else(|| internal(format!("epoch {} has no record", epoch.0)))?;
        let facts = state
            .epoch_facts
            .take()
            .filter(|(of, _)| *of == epoch)
            .map(|(_, facts)| facts)
            .unwrap_or_default();
        let ends = closed.ends.or(facts.positions).ok_or_else(|| {
            internal(format!(
                "nothing says where the sources ended in epoch {}",
                epoch.0
            ))
        })?;
        state.offsets.extend(ends);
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
            state: snapshots,
            watermarks: facts.watermarks,
            split_watermarks: split_watermarks_of(acks.iter().copied())?,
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
                    ..SinkManifest::default()
                },
            )]),
            operators: self.facts.operators.clone(),
            next_operator_id: self.facts.next_operator_id,
            next_state_slot: self.facts.next_state_slot,
            engine_version: ENGINE_VERSION.to_owned(),
            plan_features: self.facts.plan_features.clone(),
            source_identities: closed.identities,
            high_water: closed.high_water,
            late_rows: facts.late_rows,
            future_rows: facts.future_rows,
            bad_records: facts.bad_records,
            source_loss: facts.source_loss,
            data_time_us: facts.data_time_us,
        };
        let open = OpenEpoch {
            // The carried ack of an ended task (R15) repeats the transactions of its own epoch.
            txns: acks
                .iter()
                .flat_map(|a| a.prepared.iter())
                .filter(|t| t.epoch == epoch)
                .cloned()
                .collect(),
        };
        state.open.insert(epoch, open);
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
