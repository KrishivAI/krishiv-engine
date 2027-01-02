// SPDX-License-Identifier: Apache-2.0
//! [`ProcessorCaller`] over a worker of the pool (G19).
//!
//! **Threads.** A streaming task holds one worker, and so one relation slot, for its whole life: the pool job
//! ([`drive`]) owns the worker and exchanges [`Order`]s and [`Event`]s with the operator. The state socket of
//! `transformWithState` has a thread of its own ([`socket::serve`]), so the worker can ask for state while the job
//! waits for its next message. The state itself is only touched by the operator's task, in [`ProcessorCaller::step`].
//!
//! **End.** The caller has no end of its own: dropping it kills the worker, which ends the job and the state thread.

use std::os::fd::{AsFd, OwnedFd};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, Int64Type};
use arrow_array::{Array, ArrayRef, BinaryArray, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::channel::mpsc;
use futures::executor::block_on;
use futures::future::{BoxFuture, Either, select};
use futures::{SinkExt, StreamExt};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivPythonWorkerExited, OperationCanceled,
};
use krishiv_exec::python_relation::{Frame, RunnerConf};
use krishiv_memory::MemoryPool;
use krishiv_stream::stateful::{
    Call, CallStep, GroupStateChange, GroupStateTimeout, KeyRows, KeyedStateServer,
    ProcessorCaller, ProcessorCallerFactory, ProcessorKind, ProcessorSpec, StateKey, TimeMode,
};
use krishiv_types::StructType;
use serde_json::{Value, json};

use super::convert::RowCodec;
use super::protocol::{SchemaParser, StateProtocol};
use super::socket::{self, Request, Stopped};
use crate::artifacts::ArtifactSet;
use crate::calls::TaskSlot;
use crate::pool::{Owner, Pool};
use crate::runtime::{CallState, CancelOnDrop, Registered, with_worker};
use crate::worker::Worker;
use crate::worker::stateful::{StatefulEvent, StatefulStart};

type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// Group states in one answer: at most this many, and no further one past [`PAGE_BYTES`].
const PAGE_STATES: usize = 1_000;
const PAGE_BYTES: usize = 1 << 20;

/// `applyInPandasWithState`.
pub(crate) const GROUP_STATE_EVAL_TYPE: i32 = 208;
/// `transformWithStateInPandas` (211), with an initial state (212), and `transformWithState` over rows (213, 214).
const PROCESSOR_EVAL_TYPES: [i32; 4] = [211, 212, 213, 214];

/// The watermark of a batch query, as Spark's state server answers without one.
const BATCH_WATERMARK_MS: i64 = -1;

/// A stateful operator's Python code and how to run it.
#[derive(Clone)]
pub struct StatefulCallSpec {
    /// The registered function's name.
    pub name: String,
    /// Its version in the session.
    pub version: u32,
    /// PySpark's eval type: 208, or 211 to 214.
    pub eval_type: i32,
    /// The grouping key's schema.
    pub key: StructType,
    /// The schema of a group's state; only for `applyInPandasWithState`.
    pub state: Option<StructType>,
    /// The leading columns of the rows that hold the grouping key as the engine stores it, which the user's code does
    /// not see; 0 when the rows are the input's own columns.
    pub leading_keys: usize,
    /// Whether the query has a watermark.
    pub watermark_present: bool,
    /// The runner's settings; they win over the session's.
    pub conf: RunnerConf,
    /// Parses the schemas of the state variables that the code defines.
    pub parse: SchemaParser,
}

impl std::fmt::Debug for StatefulCallSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatefulCallSpec")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("eval_type", &self.eval_type)
            .finish_non_exhaustive()
    }
}

/// From the operator to the job.
enum Order {
    /// The next call: its message, its keys and the rows that follow on demand.
    Call {
        header: Value,
        keys: Option<RecordBatch>,
        rows: Vec<RecordBatch>,
    },
    /// The answer to [`Event::States`].
    States(RecordBatch),
    /// No more calls: the worker ends the task and goes back to the pool (a batch query's task).
    End,
}

/// From the job to the operator.
enum Event {
    Output(RecordBatch),
    /// The worker wants the group states from this key on.
    States(usize),
    Changes(RecordBatch),
    Finished,
    /// The answer to [`Order::End`], sent once the worker is ready for the pool.
    Ended,
}

type Failure = Arc<Mutex<Option<KrishivError>>>;

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// The worker broke the protocol.
fn breach(what: impl std::fmt::Display) -> KrishivError {
    KrishivPythonWorkerExited {
        reason: format!("it broke the worker protocol: {what}"),
    }
    .into()
}

/// Makes the callers of one operator, one for each of its tasks.
pub(crate) struct CallerFactory {
    pub(crate) pool: Pool,
    pub(crate) owner: Owner,
    pub(crate) registered: Registered,
    pub(crate) artifacts: Arc<ArtifactSet>,
    /// The call, its settings merged with the session's.
    pub(crate) spec: StatefulCallSpec,
}

impl CallerFactory {
    /// Refuses a spec whose parts do not fit its eval type.
    pub(crate) fn check(&self) -> Result<()> {
        let groups = self.spec.eval_type == GROUP_STATE_EVAL_TYPE;
        if !groups && !PROCESSOR_EVAL_TYPES.contains(&self.spec.eval_type) {
            return Err(internal(format!(
                "eval type {} is not a stateful operator's",
                self.spec.eval_type
            )));
        }
        if groups != self.spec.state.is_some() {
            return Err(internal("only applyInPandasWithState has a state schema"));
        }
        Ok(())
    }
}

impl ProcessorCallerFactory for CallerFactory {
    fn caller(&self) -> Result<Box<dyn ProcessorCaller>> {
        // At once or not at all: the operator's other tasks never give theirs back, so waiting could hang the query.
        let slot = self.pool.calls().try_take_now(&self.owner).ok_or_else(|| {
            self.pool.worker_limit(
                "A stateful Python operator (one task per partition)",
                1,
                &self.owner,
            )
        })?;
        Ok(Box::new(self.caller_in(slot, false, None)?))
    }
}

impl CallerFactory {
    /// A caller that holds `slot`, for a task of a `batch` query (one epoch without a watermark) or of a stream.
    /// Its worker's memory is charged to `memory`, its query's pool.
    pub(crate) fn caller_in(
        &self,
        slot: TaskSlot,
        batch: bool,
        memory: Option<Arc<dyn MemoryPool>>,
    ) -> Result<Caller> {
        let as_bytes = self
            .spec
            .conf
            .settings
            .get("spark.sql.execution.pyspark.binaryAsBytes")
            .is_none_or(|v| v.eq_ignore_ascii_case("true"));
        let state = match &self.spec.state {
            Some(state) => StateAccess::Groups(RowCodec::new(state, as_bytes)?),
            None => StateAccess::Processor(Box::new(
                StateProtocol::new(&self.spec.key, as_bytes, Arc::clone(&self.spec.parse))?
                    .with_watermark(batch.then_some(BATCH_WATERMARK_MS)),
            )),
        };
        Ok(Caller {
            running: None,
            pool: self.pool.clone(),
            owner: self.owner.clone(),
            registered: self.registered.clone(),
            artifacts: Arc::clone(&self.artifacts),
            spec: self.spec.clone(),
            slot: Some(slot),
            memory,
            state,
            processor: None,
            pending: None,
            keys: 0,
            completed: false,
            batch,
        })
    }
}

/// How the user's code reaches its state.
enum StateAccess {
    /// `transformWithState`: requests on the state socket.
    Processor(Box<StateProtocol>),
    /// `applyInPandasWithState`: the states of the call's keys, read and written in batches.
    Groups(RowCodec),
}

/// The job and the state thread of an open caller.
struct Running {
    /// First, so that the worker is killed before the channels close.
    _cancel: CancelOnDrop,
    orders: mpsc::Sender<Order>,
    events: mpsc::Receiver<Event>,
    /// The state socket's requests, until the worker closes it; `None` from the start without one.
    requests: Option<mpsc::Receiver<Request>>,
    thread: Option<JoinHandle<Result<(), Stopped>>>,
    failure: Failure,
}

impl Running {
    /// Why the job ended.
    fn ended(&self) -> KrishivError {
        self.failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or_else(|| internal("a stateful Python task ended without a reason"))
    }

    async fn order(&mut self, order: Order) -> Result<()> {
        if self.orders.send(order).await.is_ok() {
            return Ok(());
        }
        // The job drops its end of `events` after it wrote the failure.
        while self.events.next().await.is_some() {}
        Err(self.ended())
    }

    /// Ends the task after its last call and waits until its worker is back in the pool and its slot is free.
    async fn finish(mut self) -> Result<()> {
        // Nobody answers a state request from here on.
        self.requests = None;
        self.order(Order::End).await?;
        let mut ended = false;
        while let Some(event) = self.events.next().await {
            ended |= matches!(event, Event::Ended);
        }
        if ended { Ok(()) } else { Err(self.ended()) }
    }

    /// The state thread stopped: fine when the worker closed the socket, whose end the job reports.
    fn socket_closed(&mut self) -> Result<()> {
        self.requests = None;
        match self.thread.take().map(JoinHandle::join) {
            None | Some(Ok(Ok(()) | Err(Stopped::Closed))) => Ok(()),
            Some(Ok(Err(Stopped::Malformed(what)))) => Err(breach(what)),
            Some(Ok(Err(Stopped::Io(e)))) => Err(internal(format!(
                "cannot serve a Python worker's state requests: {e}"
            ))),
            Some(Err(_)) => Err(internal(
                "the thread of a Python worker's state requests panicked",
            )),
        }
    }
}

/// What a caller waits for.
enum Next {
    Event(Option<Event>),
    Request(Option<Request>),
}

pub(crate) struct Caller {
    /// Before the slot and everything else, so that the worker goes first.
    running: Option<Running>,
    pool: Pool,
    owner: Owner,
    registered: Registered,
    artifacts: Arc<ArtifactSet>,
    spec: StatefulCallSpec,
    /// Until [`ProcessorCaller::open`], which gives it to the job.
    slot: Option<TaskSlot>,
    /// The query's pool, which the worker's memory is charged to; a stream's operator hands over none.
    memory: Option<Arc<dyn MemoryPool>>,
    state: StateAccess,
    processor: Option<ProcessorSpec>,
    /// A started call, sent by the first step (which has the epoch's clocks).
    pending: Option<Call>,
    /// The keys of the current call.
    keys: usize,
    /// The epoch's last call was made: the next one starts an epoch.
    completed: bool,
    /// Whether the task is a batch query's.
    batch: bool,
}

/// A call as the worker gets it.
struct Prepared {
    mode: &'static str,
    columns: Vec<ArrayRef>,
    /// The column after the keys: rows or expiry times.
    last: Vec<i64>,
    /// Whether the keys go to the worker, or only to the state protocol.
    sent: bool,
    rows: Vec<RecordBatch>,
}

impl Caller {
    fn task_spec(&self, processor: &ProcessorSpec) -> Result<Value> {
        let schema = |s: &StructType| {
            let text = krishiv_types::DataType::Struct(s.clone()).json();
            serde_json::from_str::<Value>(&text)
                .map_err(|e| internal(format!("a schema is not valid JSON: {e}")))
        };
        let mut spec = json!({"key": schema(&self.spec.key)?});
        if let Some(state) = &self.spec.state {
            let ProcessorKind::GroupState(timeout) = &processor.kind else {
                return Err(internal(
                    "applyInPandasWithState without a group state timeout",
                ));
            };
            let columns: Vec<&str> = processor
                .input_schema
                .fields()
                .iter()
                .skip(self.spec.leading_keys)
                .map(|f| f.name().as_str())
                .collect();
            spec["state"] = schema(state)?;
            spec["timeout"] = json!(match timeout {
                GroupStateTimeout::None => "NoTimeout",
                GroupStateTimeout::ProcessingTime => "ProcessingTimeTimeout",
                GroupStateTimeout::EventTime => "EventTimeTimeout",
            });
            spec["columns"] = json!(columns);
        } else if !matches!(processor.kind, ProcessorKind::TransformWithState(_)) {
            return Err(internal("transformWithState with a group state timeout"));
        }
        Ok(spec)
    }

    fn launch(&mut self, processor: &ProcessorSpec) -> Result<()> {
        if self.spec.key.fields().len() != processor.key_fields.len() {
            return Err(internal(format!(
                "a stateful Python operator has {} key columns, and its call {}",
                processor.key_fields.len(),
                self.spec.key.fields().len()
            )));
        }
        let task = self.task_spec(processor)?;
        let slot = self
            .slot
            .take()
            .ok_or_else(|| internal("a stateful Python caller was opened twice"))?;
        let memory = self.memory.clone();
        let (server, worker_end) =
            socket::pair().map_err(|e| internal(format!("cannot make a state socket: {e}")))?;
        let (requests, thread) = match &self.state {
            // The worker's end is part of every task's start; without requests nobody listens.
            StateAccess::Groups(_) => (None, None),
            StateAccess::Processor(_) => {
                let (send, receive) = mpsc::channel(0);
                let thread = std::thread::Builder::new()
                    .name("krishiv-udf-state".to_owned())
                    .spawn(move || socket::serve(server, send))
                    .map_err(|e| internal(format!("cannot start a state thread: {e}")))?;
                (Some(receive), Some(thread))
            }
        };
        let (orders, job_orders) = mpsc::channel(0);
        let (job_events, events) = mpsc::channel(0);
        let failure = Failure::default();
        let call = Arc::new(Mutex::new(CallState::default()));
        let running = Running {
            _cancel: CancelOnDrop(Arc::clone(&call)),
            orders,
            events,
            requests,
            thread,
            failure: Arc::clone(&failure),
        };
        let job = Job {
            task,
            conf: self.spec.conf.clone(),
            udf: self.registered.id,
            output: Arc::clone(&processor.output_schema),
            max_result: self.pool.max_result_bytes(),
            orders: job_orders,
            events: job_events,
        };
        let (pool, owner) = (self.pool.clone(), self.owner.clone());
        let (registered, artifacts) = (self.registered.clone(), Arc::clone(&self.artifacts));
        let report = Report(failure);
        self.pool.submit_task(
            &self.owner,
            Box::new(move || {
                let mut job = job;
                let outcome = with_worker(
                    &pool,
                    &owner,
                    &registered,
                    &artifacts,
                    &call,
                    memory.as_ref(),
                    |worker| drive(worker, &mut job, worker_end),
                );
                drop(slot);
                match outcome {
                    // Last of all: the operator may start another task of the session now.
                    Ok(()) => drop(block_on(job.events.send(Event::Ended))),
                    Err(e) => report.set(e),
                }
                // Before the channels close, so that the operator finds the reason.
                drop(report);
                drop(job);
            }),
        )?;
        self.running = Some(running);
        Ok(())
    }

    /// The call as the worker gets it; the state protocol learns its keys.
    fn prepare(&mut self, call: Call) -> Result<Prepared> {
        let processor = self
            .processor
            .as_ref()
            .ok_or_else(|| internal("a stateful Python caller was not opened"))?;
        let with_rows = |mode, rows: KeyRows| -> Result<Prepared> {
            Ok(Prepared {
                mode,
                columns: processor.key_columns(rows.keys.iter().map(|k| &k.key))?,
                last: rows
                    .keys
                    .iter()
                    .map(|k| count(k.rows.len()))
                    .collect::<Result<_>>()?,
                sent: true,
                rows: match self.spec.leading_keys {
                    0 => rows.chunks,
                    keys => rows
                        .chunks
                        .iter()
                        .map(|chunk| without_leading(chunk, keys))
                        .collect::<Result<_>>()?,
                },
            })
        };
        let (prepared, keys, expiry) = match call {
            Call::InitialState(rows) => {
                let keys = rows.keys.len();
                (with_rows("init", rows)?, keys, false)
            }
            Call::Data(rows) => {
                let keys = rows.keys.len();
                (with_rows("data", rows)?, keys, false)
            }
            Call::Timers(expired) | Call::TimedOut(expired) if expired.is_empty() => {
                return Err(internal("a call for expired keys without a key"));
            }
            Call::Timers(expired) => (
                expired_call(processor, "timers", false, &expired)?,
                expired.len(),
                true,
            ),
            Call::TimedOut(expired) => (
                expired_call(processor, "timed_out", true, &expired)?,
                expired.len(),
                false,
            ),
            Call::Complete => (
                Prepared {
                    mode: "complete",
                    columns: Vec::new(),
                    last: Vec::new(),
                    sent: false,
                    rows: Vec::new(),
                },
                0,
                false,
            ),
        };
        self.keys = keys;
        if let StateAccess::Processor(protocol) = &mut self.state {
            if std::mem::take(&mut self.completed) {
                protocol.start_epoch();
            }
            protocol.start_call(
                &prepared.columns,
                prepared.last.len(),
                if expiry { &prepared.last } else { &[] },
            )?;
            // The operator has no watermark below 0, and so takes a timer at 0 for due.
            let kind = &processor.kind;
            if self.batch && matches!(kind, ProcessorKind::TransformWithState(TimeMode::EventTime))
            {
                protocol.keep_expired(BATCH_WATERMARK_MS);
            }
        }
        self.completed = prepared.mode == "complete";
        Ok(prepared)
    }

    /// The order for a call, with the epoch's clocks.
    fn call_order(&self, call: Prepared, server: &KeyedStateServer) -> Result<Order> {
        let keys = if call.sent {
            Some(keys_batch(call.columns, call.last)?)
        } else {
            None
        };
        let header = json!({
            "t": "call",
            "mode": call.mode,
            "epoch": server.epoch(),
            "batch_ms": server.batch_timestamp_ms(),
            "watermark_ms": if self.batch {
                BATCH_WATERMARK_MS
            } else {
                server.watermark_ms()
            },
            "watermark_present": self.spec.watermark_present,
        });
        Ok(Order::Call {
            header,
            keys,
            rows: call.rows,
        })
    }

    fn running(&mut self) -> Result<&mut Running> {
        self.running
            .as_mut()
            .ok_or_else(|| internal("a stateful Python caller was not opened"))
    }

    /// Answers the worker until it returns rows or ends the call.
    async fn pump(&mut self, server: &mut KeyedStateServer) -> Result<CallStep> {
        loop {
            let running = self.running()?;
            let next = match &mut running.requests {
                None => Next::Event(running.events.next().await),
                Some(requests) => match select(running.events.next(), requests.next()).await {
                    Either::Left((event, _)) => Next::Event(event),
                    Either::Right((request, _)) => Next::Request(request),
                },
            };
            match next {
                Next::Event(None) => return Err(running.ended()),
                Next::Event(Some(Event::Output(rows))) => return Ok(CallStep::Output(rows)),
                Next::Event(Some(Event::Finished)) => {
                    if let StateAccess::Processor(protocol) = &mut self.state {
                        protocol.end_call();
                    }
                    self.keys = 0;
                    // A batch query's task has one epoch.
                    if self.completed
                        && self.batch
                        && let Some(running) = self.running.take()
                    {
                        running.finish().await?;
                    }
                    return Ok(CallStep::Done);
                }
                Next::Event(Some(Event::Ended)) => {
                    return Err(internal(
                        "a stateful Python task ended before its last call",
                    ));
                }
                Next::Event(Some(Event::States(from))) => {
                    let StateAccess::Groups(codec) = &self.state else {
                        return Err(breach("transformWithState asked for group states"));
                    };
                    let states = read_states(codec, self.keys, from, server).await?;
                    self.running()?.order(Order::States(states)).await?;
                }
                Next::Event(Some(Event::Changes(changes))) => {
                    let StateAccess::Groups(codec) = &self.state else {
                        return Err(breach("transformWithState sent group states"));
                    };
                    write_states(codec, self.keys, &changes, server).await?;
                }
                Next::Request(None) => running.socket_closed()?,
                Next::Request(Some(request)) => {
                    let StateAccess::Processor(protocol) = &mut self.state else {
                        return Err(internal("a state request without a state protocol"));
                    };
                    let answer = protocol
                        .respond(server, request.version, &request.message)
                        .await?;
                    // A worker that left meanwhile is reported by the job.
                    let _ = request.answer.send(answer);
                }
            }
        }
    }
}

impl ProcessorCaller for Caller {
    fn open<'a>(
        &'a mut self,
        spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.launch(spec)?;
            self.processor = Some(spec.clone());
            let open = Prepared {
                mode: "open",
                columns: Vec::new(),
                last: Vec::new(),
                sent: false,
                rows: Vec::new(),
            };
            let order = self.call_order(open, state)?;
            self.running()?.order(order).await?;
            match self.pump(state).await? {
                CallStep::Done => Ok(()),
                CallStep::Output(_) => Err(breach("rows before the first call")),
            }
        })
    }

    fn start(&mut self, call: Call) -> Result<()> {
        if self.pending.replace(call).is_some() {
            return Err(internal(
                "a call of a stateful Python operator inside another",
            ));
        }
        Ok(())
    }

    fn step<'a>(&'a mut self, state: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>> {
        Box::pin(async move {
            if let Some(call) = self.pending.take() {
                let call = self.prepare(call)?;
                let order = self.call_order(call, state)?;
                self.running()?.order(order).await?;
            }
            self.pump(state).await
        })
    }
}

/// The states of the call's keys from `from` on, as the worker unpickles them.
async fn read_states(
    codec: &RowCodec,
    keys: usize,
    from: usize,
    server: &mut KeyedStateServer,
) -> Result<RecordBatch> {
    if from >= keys {
        return Err(breach(
            "a request for the state of a key that is not in the call",
        ));
    }
    let mut states: Vec<Option<Vec<u8>>> = Vec::new();
    let mut bytes = 0;
    for key in from..keys.min(from.saturating_add(PAGE_STATES)) {
        server.set_key(key)?;
        let state = match server.group_state().await? {
            None => None,
            Some(row) => codec.encode(&[row.as_ref()])?.pop(),
        };
        bytes += state.as_ref().map_or(0, Vec::len);
        states.push(state);
        if bytes >= PAGE_BYTES {
            break;
        }
    }
    server.clear_key();
    let column = BinaryArray::from_iter(states);
    let schema = Schema::new(vec![Field::new("state", DataType::Binary, true)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(column)])
        .map_err(|e| internal(format!("cannot build a batch of group states: {e}")))
}

/// Writes the states and timeouts that the user's code changed.
async fn write_states(
    codec: &RowCodec,
    call_keys: usize,
    changes: &RecordBatch,
    server: &mut KeyedStateServer,
) -> Result<()> {
    let [keys, kinds, values, timeouts] = changes.columns() else {
        return Err(breach("a batch of changed states without its four columns"));
    };
    let (keys, kinds) = (
        keys.as_primitive::<Int64Type>(),
        kinds.as_primitive::<Int8Type>(),
    );
    let (values, timeouts) = (
        values.as_binary::<i32>(),
        timeouts.as_primitive::<Int64Type>(),
    );
    if keys.null_count() > 0 || kinds.null_count() > 0 {
        return Err(breach("a changed state without its key or kind"));
    }
    for row in 0..changes.num_rows() {
        let key = usize::try_from(keys.value(row))
            .ok()
            .filter(|k| *k < call_keys)
            .ok_or_else(|| breach("a changed state of a key that is not in the call"))?;
        let change = match (kinds.value(row), values.is_valid(row)) {
            (0, false) => GroupStateChange::Unchanged,
            (1, true) => codec
                .decode(&[values.value(row)])?
                .pop()
                .map(GroupStateChange::Set)
                .ok_or_else(|| internal("a decoded state is missing"))?,
            (2, false) => GroupStateChange::Removed,
            _ => return Err(breach("a changed state whose value does not fit its kind")),
        };
        let timeout = timeouts.is_valid(row).then(|| timeouts.value(row));
        if timeout.is_some_and(|t| t < 0) || (timeout.is_some() && !server.has_group_timeout()) {
            return Err(breach("a timeout that the query cannot have"));
        }
        server.set_key(key)?;
        server.set_group_state(change, timeout).await?;
    }
    server.clear_key();
    Ok(())
}

fn count(rows: usize) -> Result<i64> {
    i64::try_from(rows).map_err(|_| internal("a key has too many rows"))
}

fn expired_call(
    processor: &ProcessorSpec,
    mode: &'static str,
    sent: bool,
    expired: &[krishiv_stream::stateful::ExpiredKey],
) -> Result<Prepared> {
    let keys = expired.iter().map(|e| -> &StateKey { &e.key });
    Ok(Prepared {
        mode,
        columns: processor.key_columns(keys)?,
        last: expired.iter().map(|e| e.expiry_ms).collect(),
        sent,
        rows: Vec::new(),
    })
}

/// `rows` without its first `keys` columns.
fn without_leading(rows: &RecordBatch, keys: usize) -> Result<RecordBatch> {
    let schema = rows.schema();
    let fields: Vec<_> = schema.fields().iter().skip(keys).cloned().collect();
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        rows.columns().iter().skip(keys).cloned().collect(),
        &RecordBatchOptions::new().with_row_count(Some(rows.num_rows())),
    )
    .map_err(|e| internal(format!("cannot take the keys off a group's rows: {e}")))
}

/// The keys of a call by position, and the column after them.
fn keys_batch(mut columns: Vec<ArrayRef>, last: Vec<i64>) -> Result<RecordBatch> {
    columns.push(Arc::new(Int64Array::from(last)));
    let fields: Vec<Field> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("_{i}"), c.data_type().clone(), true))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| internal(format!("cannot build the keys of a call: {e}")))
}

/// Says why the job ended, also when it panicked or never ran.
struct Report(Failure);

impl Report {
    fn set(&self, error: KrishivError) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
    }
}

impl Drop for Report {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| {
                internal(
                    "a stateful Python task ended without finishing (it panicked or never ran)",
                )
            });
    }
}

/// The job's part of a task.
struct Job {
    task: Value,
    conf: RunnerConf,
    udf: u64,
    output: SchemaRef,
    max_result: u64,
    orders: mpsc::Receiver<Order>,
    events: mpsc::Sender<Event>,
}

impl Job {
    /// The operator's next order; an error once it dropped the caller.
    fn order(&mut self, worker: &mut Worker) -> Result<Order> {
        block_on(self.orders.next()).ok_or_else(|| cancelled(worker))
    }

    fn report(&mut self, worker: &mut Worker, event: Event) -> Result<()> {
        block_on(self.events.send(event)).map_err(|_| cancelled(worker))
    }
}

fn cancelled(worker: &mut Worker) -> KrishivError {
    worker.abandon();
    OperationCanceled {}.into()
}

/// Runs the task on `worker` until the caller ends it ([`Order::End`]) or is dropped, which is an error; `state` is the worker's end of the state socket.
fn drive(worker: &mut Worker, job: &mut Job, state: OwnedFd) -> Result<()> {
    worker.start_stateful(
        &StatefulStart {
            udf: job.udf,
            spec: &job.task,
            conf: &job.conf.settings,
            max_rows: job.conf.max_records_per_batch,
        },
        state.as_fd(),
    )?;
    // With this copy open, the state thread would not see the worker close its own.
    drop(state);
    // The rows still to send of the current call; `None` between calls, `Some(None)` after the end was sent.
    let mut call: Option<Option<std::vec::IntoIter<RecordBatch>>> = None;
    loop {
        match worker.stateful_event(&job.output, job.max_result)? {
            StatefulEvent::Want => match &mut call {
                None => match job.order(worker)? {
                    Order::Call { header, keys, rows } => {
                        worker.send_call(header, keys.as_ref())?;
                        call = Some(Some(rows.into_iter()));
                    }
                    Order::End => {
                        worker.send_frame(&Frame::End, false)?;
                        return match worker.stateful_event(&job.output, job.max_result)? {
                            StatefulEvent::Done => Ok(()),
                            _ => Err(worker.broke("a message after the end of its task")),
                        };
                    }
                    Order::States(_) => {
                        worker.abandon();
                        return Err(internal("group states between two calls"));
                    }
                },
                Some(None) => return Err(worker.broke("a request for rows after the last")),
                Some(rows) => match rows.as_mut().and_then(Iterator::next) {
                    // Only the scalar kinds take a VARIANT.
                    Some(batch) => worker.send_frame(&Frame::Batch { side: 0, batch }, false)?,
                    None => {
                        *rows = None;
                        worker.send_frame(&Frame::End, false)?;
                    }
                },
            },
            _ if call.is_none() => return Err(worker.broke("a message outside a call")),
            StatefulEvent::WantStates(from) => {
                job.report(worker, Event::States(from))?;
                let Order::States(states) = job.order(worker)? else {
                    worker.abandon();
                    return Err(internal("a call inside another"));
                };
                worker.send_states(&states)?;
            }
            StatefulEvent::Changes(changes) => job.report(worker, Event::Changes(changes))?,
            StatefulEvent::Result(rows) => job.report(worker, Event::Output(rows))?,
            StatefulEvent::Finished => {
                call = None;
                job.report(worker, Event::Finished)?;
            }
            StatefulEvent::Done => return Err(worker.broke("the end of a task that goes on")),
        }
    }
}
