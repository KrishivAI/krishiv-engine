// SPDX-License-Identifier: Apache-2.0
//! Where the user's code of a stateful operator runs: a worker of the pool (`worker_host.rs`), or the process of an
//! embedded session (`krishiv-python`).
//!
//! A [`StatefulHost`] starts one task for each caller. The task has a thread of its own and talks to the operator
//! through its [`TaskPort`]: calls come in, and rows, states and the requests of PySpark's state client go out. The
//! state itself stays with the operator.

use std::any::Any;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::channel::{mpsc, oneshot};
use futures::executor::block_on;
use futures::{SinkExt, StreamExt};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivPythonWorkerExited, OperationCanceled,
};
use krishiv_exec::python_relation::{RelationSlot, RelationSlots, RunnerConf};
use krishiv_memory::MemoryPool;
use serde_json::Value;

pub(super) type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// Starts the task a [`StatefulHost`] made room for.
pub type LaunchTask = Box<dyn FnOnce(TaskPort) -> Result<LaunchedTask> + Send>;

/// Runs the Python code of stateful operators.
pub trait StatefulHost: Send + Sync {
    /// Room for a task of a streaming query, at once or not at all: the operator's other tasks never give theirs
    /// back, so waiting could hang the query.
    ///
    /// # Errors
    /// There is no room.
    fn reserve(&self) -> Result<LaunchTask>;

    /// Room for a task of a batch query, in the `slot` of [`Self::capacity`] that the engine took for it.
    /// A worker process of the host charges its memory to `memory`, the query's pool.
    ///
    /// # Errors
    /// There is no room.
    fn reserve_in(
        &self,
        slot: Option<RelationSlot>,
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<LaunchTask>;

    /// The slots that the tasks of batch queries need; `None` when nothing bounds them.
    fn capacity(&self) -> Option<Arc<dyn RelationSlots>>;
}

/// A task that runs.
pub struct LaunchedTask {
    /// Dropping it stops the user's code.
    pub guard: Box<dyn Any + Send>,
    /// The thread that reads the state requests, if the host has one: it ends after the last request, and its error
    /// fails the operator.
    pub requests: Option<JoinHandle<Result<()>>>,
}

impl std::fmt::Debug for LaunchedTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaunchedTask").finish_non_exhaustive()
    }
}

/// A call of the user's code.
#[derive(Debug)]
pub struct TaskCall {
    /// An object with `mode` (`open`, `init`, `data`, `timers`, `timed_out` or `complete`), `epoch`, `batch_ms`,
    /// `watermark_ms` and `watermark_present`.
    pub header: Value,
    /// The call's keys, and after them a column with the rows of each or the time at which it expired.
    pub keys: Option<RecordBatch>,
    /// The keys' rows, one key after another.
    pub rows: Vec<RecordBatch>,
}

/// One request of the state client, and where its answer goes. A dropped `answer` ends the connection.
pub(super) struct Request {
    pub(super) version: i32,
    pub(super) message: Vec<u8>,
    pub(super) answer: oneshot::Sender<Vec<u8>>,
}

/// From the operator to the task.
pub(super) enum Order {
    Call(TaskCall),
    /// The answer to [`Event::States`].
    States(RecordBatch),
    /// No more calls: the task ends (a batch query's).
    End,
}

/// From the task to the operator.
pub(super) enum Event {
    Output(RecordBatch),
    /// The user's code wants the group states from this key on.
    States(usize),
    Changes(RecordBatch),
    Finished,
    /// The answer to [`Order::End`], sent once the task holds nothing any more.
    Ended,
}

pub(super) type Failure = Arc<Mutex<Option<KrishivError>>>;

pub(super) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// The Python side broke the protocol.
pub(super) fn breach(what: impl std::fmt::Display) -> KrishivError {
    KrishivPythonWorkerExited {
        reason: format!("it broke the worker protocol: {what}"),
    }
    .into()
}

/// The columns of changed group states: the key's place in the call, what happened to its state (0 nothing, 1 set,
/// 2 removed), the new state and its timeout.
#[must_use]
pub fn change_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("change", DataType::Int8, false),
        Field::new("value", DataType::Binary, true),
        Field::new("timeout", DataType::Int64, true),
    ]))
}

/// The task's side of its operator. Every wait ends with `OPERATION_CANCELED` once the operator is gone.
///
/// The host calls [`Self::end`] last, with the outcome; a port that is dropped without it fails the operator.
pub struct TaskPort {
    /// First, so that the operator finds the reason once the channels close.
    report: Report,
    spec: Value,
    conf: RunnerConf,
    output: SchemaRef,
    orders: mpsc::Receiver<Order>,
    events: mpsc::Sender<Event>,
    requests: Option<mpsc::Sender<Request>>,
}

impl std::fmt::Debug for TaskPort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskPort").finish_non_exhaustive()
    }
}

/// The operator's side of a [`TaskPort`].
pub(super) struct OperatorEnd {
    pub(super) orders: mpsc::Sender<Order>,
    pub(super) events: mpsc::Receiver<Event>,
    /// `None` when the task has no state client.
    pub(super) requests: Option<mpsc::Receiver<Request>>,
    pub(super) failure: Failure,
}

/// Both sides of a task; `client` is whether its code has a state client.
pub(super) fn task_port(
    spec: Value,
    conf: RunnerConf,
    output: SchemaRef,
    client: bool,
) -> (TaskPort, OperatorEnd) {
    let (orders, task_orders) = mpsc::channel(0);
    let (task_events, events) = mpsc::channel(0);
    let (task_requests, requests) = client.then(|| mpsc::channel(0)).unzip();
    let failure = Failure::default();
    let task = TaskPort {
        report: Report(Arc::clone(&failure)),
        spec,
        conf,
        output,
        orders: task_orders,
        events: task_events,
        requests: task_requests,
    };
    let operator = OperatorEnd {
        orders,
        events,
        requests,
        failure,
    };
    (task, operator)
}

fn cancelled() -> KrishivError {
    OperationCanceled {}.into()
}

impl TaskPort {
    /// What `stateful.py` needs to know of the task: the schemas of the key and the group state, the timeout and the
    /// input's columns.
    #[must_use]
    pub fn spec(&self) -> &Value {
        &self.spec
    }

    /// The runner's settings.
    #[must_use]
    pub fn conf(&self) -> &RunnerConf {
        &self.conf
    }

    /// What the user's code must return.
    #[must_use]
    pub fn output(&self) -> &SchemaRef {
        &self.output
    }

    /// The next call; `None` when the task is over.
    ///
    /// # Errors
    /// The operator is gone.
    pub async fn next_call(&mut self) -> Result<Option<TaskCall>> {
        match self.orders.next().await.ok_or_else(cancelled)? {
            Order::Call(call) => Ok(Some(call)),
            Order::End => Ok(None),
            Order::States(_) => Err(internal("group states between two calls")),
        }
    }

    /// The states of the call's keys from `from` on, as many as fit an answer: one nullable binary column.
    ///
    /// # Errors
    /// The operator is gone.
    pub async fn states(&mut self, from: usize) -> Result<RecordBatch> {
        self.send(Event::States(from)).await?;
        match self.orders.next().await.ok_or_else(cancelled)? {
            Order::States(states) => Ok(states),
            Order::Call(_) | Order::End => Err(internal("a call inside another")),
        }
    }

    /// Changed group states ([`change_schema`]).
    ///
    /// # Errors
    /// The batch has other columns, or the operator is gone.
    pub async fn changes(&mut self, changes: RecordBatch) -> Result<()> {
        let schema = change_schema();
        let types = |schema: &Schema| -> Vec<DataType> {
            schema
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect()
        };
        if types(&changes.schema()) != types(&schema) {
            return Err(breach("a batch of changed states with other columns"));
        }
        self.send(Event::Changes(changes)).await
    }

    /// Rows that the user's code returned, of the types of [`Self::output`].
    ///
    /// # Errors
    /// The operator is gone.
    pub async fn result(&mut self, rows: RecordBatch) -> Result<()> {
        self.send(Event::Output(rows)).await
    }

    /// The call is over: all its results and changes were sent.
    ///
    /// # Errors
    /// The operator is gone.
    pub async fn finished(&mut self) -> Result<()> {
        self.send(Event::Finished).await
    }

    /// The answer to one request of the state client, both without their frames.
    ///
    /// # Errors
    /// The task has no state client, or the operator is gone.
    pub async fn ask(&mut self, version: i32, message: Vec<u8>) -> Result<Vec<u8>> {
        let requests = self
            .requests
            .as_mut()
            .ok_or_else(|| breach("a state request of a function without a state client"))?;
        let (answer, answered) = oneshot::channel();
        let request = Request {
            version,
            message,
            answer,
        };
        requests.send(request).await.map_err(|_| cancelled())?;
        answered.await.map_err(|_| cancelled())
    }

    /// The requests, for a thread that reads them ([`LaunchedTask::requests`]).
    pub(super) fn take_requests(&mut self) -> Option<mpsc::Sender<Request>> {
        self.requests.take()
    }

    async fn send(&mut self, event: Event) -> Result<()> {
        self.events.send(event).await.map_err(|_| cancelled())
    }

    /// Ends the task. Everything it held must be free by now: on success the operator may start the session's next
    /// task at once.
    pub fn end(mut self, outcome: Result<()>) {
        match outcome {
            Ok(()) => drop(block_on(self.events.send(Event::Ended))),
            Err(e) => self.report.set(e),
        }
    }
}

/// Says why the task ended, also when it panicked or never ran.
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
