// SPDX-License-Identifier: Apache-2.0
//! `transformWithState` and `applyInPandasWithState` of an embedded session: the user's code runs in this process, on a
//! thread of its own for each task, and reads and writes the state that the engine's operator keeps.
//!
//! `krishiv-udf-pool` has the operator's side, the same one the isolated workers use; this is its [`StatefulHost`].
//! The thread runs `krishiv._udf.stateful.run_in_process`, which asks for calls and hands back rows through
//! [`StatefulCalls`]. A task lives as long as its operator, so it takes no thread and no slot of the pool: a streaming
//! query would otherwise keep a one-thread pool from every other UDF. The GIL still makes the tasks take turns.
//!
//! A task ends when its operator ends it, when the operator is dropped (the running code is interrupted, a wait
//! fails), or when the interpreter exits ([`Pool::stop`](super::pool::Pool::stop)).

use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use futures::executor::block_on;
use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivUnsupportedFeature, OperationCanceled,
};
use krishiv_exec::python_relation::{
    PreparedRelationUdf, RelationCallSpec, RelationSlot, RelationSlots,
};
use krishiv_memory::MemoryPool;
use krishiv_sql::ParserOptions;
use krishiv_udf_pool::{
    LaunchTask, LaunchedTask, SchemaParser, StatefulHost, TaskCall, TaskPort, change_schema,
};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::sync::{MutexExt, PyOnceLock};
use pyo3::types::{PyBytes, PyDict, PyType};

use super::interrupt::{Call, CancelOnDrop};
use super::pool::Stopped;
use super::relation::{export_batch, import_batch};
use super::runtime::{
    PoolCache, PyUdfRuntime, Registered, RunnerConf, RunnerScope, Running, python_error, runner_key,
};

type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// The protocol version of the state client's requests (Spark 4.0 and later).
const STATE_VERSION: i32 = 0;

impl PyUdfRuntime {
    /// The stateful call `spec` of a batch query.
    ///
    /// # Errors
    /// As [`Self::stateful_host`], and for a call that is not `transformWithState`.
    pub(super) fn prepare_stateful(
        &self,
        spec: &RelationCallSpec,
    ) -> Result<Arc<dyn PreparedRelationUdf>> {
        krishiv_udf_pool::prepare_batch(
            self.stateful_host(spec)?,
            &self.with_session_conf(spec),
            schema_parser(),
        )
    }

    /// The callers of a streaming query's stateful operator, as `UdfRuntime::stream_callers` returns them.
    ///
    /// # Errors
    /// As [`Self::stateful_host`].
    pub(super) fn stateful_callers(
        &self,
        spec: &RelationCallSpec,
        watermark_present: bool,
    ) -> Result<Box<dyn std::any::Any + Send + Sync>> {
        Ok(Box::new(krishiv_udf_pool::stream_callers(
            self.stateful_host(spec)?,
            &self.with_session_conf(spec),
            watermark_present,
            schema_parser(),
        )?))
    }

    /// # Errors
    /// `KRISHIV_UDF_NOT_AVAILABLE` for a function this runtime does not hold, `KRISHIV_UNSUPPORTED_FEATURE` for one
    /// that is not `thread_safe`.
    fn stateful_host(&self, spec: &RelationCallSpec) -> Result<Arc<dyn StatefulHost>> {
        let registered = self.lookup(&spec.name, spec.version)?;
        if registered.lock.is_some() {
            return Err(KrishivUnsupportedFeature {
                feature: "a stateful Python function with thread_safe=False".to_owned(),
            }
            .into());
        }
        Ok(Arc::new(EmbeddedHost {
            pool: self.pool(),
            registered,
        }))
    }

    /// `spec` with the session's runner settings; a setting of the call itself wins.
    fn with_session_conf(&self, spec: &RelationCallSpec) -> RelationCallSpec {
        let mut spec = spec.clone();
        for (key, value) in self.runner_conf() {
            spec.conf.settings.entry(key.to_owned()).or_insert(value);
        }
        spec
    }
}

/// PySpark's state client sends the schema of a state variable as DDL.
fn schema_parser() -> SchemaParser {
    Arc::new(|ddl: &str| {
        krishiv_session::pipeline_graph::parse_schema(ddl, &ParserOptions::default())
    })
}

/// Runs the tasks of one stateful function in this process.
struct EmbeddedHost {
    pool: Arc<PoolCache>,
    registered: Arc<Registered>,
}

impl StatefulHost for EmbeddedHost {
    fn reserve(&self) -> Result<LaunchTask> {
        let pool = self.pool.get()?;
        let registered = Arc::clone(&self.registered);
        Ok(Box::new(move |port| {
            let call = Call::new();
            let guard = CancelOnDrop(Arc::clone(&call));
            let stopped = pool.stopped();
            pool.submit_long(Box::new(move |py| {
                run(py, &registered, port, &call, stopped);
            }))
            .map_err(|e| InternalError {
                message: format!("cannot start a thread for a stateful Python function: {e}"),
            })?;
            Ok(LaunchedTask {
                guard: Box::new(guard),
                requests: None,
            })
        }))
    }

    fn reserve_in(
        &self,
        _slot: Option<RelationSlot>,
        _memory: &Arc<dyn MemoryPool>,
    ) -> Result<LaunchTask> {
        self.reserve()
    }

    fn capacity(&self) -> Option<Arc<dyn RelationSlots>> {
        None
    }
}

type SharedPort = Arc<Mutex<Option<TaskPort>>>;

/// Drops the port at the end of the task, also when the task panics: a traceback can keep [`StatefulCalls`] alive, and
/// the operator would wait for a port that nobody uses.
struct PortGuard(SharedPort);

impl Drop for PortGuard {
    fn drop(&mut self) {
        // Nothing holds the lock for long here, except a thread of the user's that waits for the operator.
        if let Ok(mut port) = self.0.try_lock() {
            drop(port.take());
        }
    }
}

/// One task, on its thread.
fn run(
    py: Python<'_>,
    registered: &Registered,
    port: TaskPort,
    call: &Arc<Call>,
    stopped: Stopped,
) {
    let runner: RunnerConf = port
        .conf()
        .settings
        .iter()
        .filter_map(|(key, value)| Some((runner_key(key)?, value.clone())))
        .collect();
    let spec = port.spec().to_string();
    let max_rows = port.conf().max_records_per_batch;
    let port = PortGuard(Arc::new(Mutex::new(Some(port))));
    let outcome = {
        let _scope = RunnerScope::enter(Arc::new(runner), 0);
        drive(py, registered, &port.0, &spec, max_rows, call, stopped)
    };
    let ended = port
        .0
        .lock_py_attached(py)
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some(ended) = ended {
        py.detach(|| ended.end(outcome));
    }
}

fn drive(
    py: Python<'_>,
    registered: &Registered,
    port: &SharedPort,
    spec: &str,
    max_rows: usize,
    call: &Arc<Call>,
    stopped: Stopped,
) -> Result<()> {
    static ARRAY_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static BATCH_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let python = |e: PyErr| python_error(py, &e);
    let calls = Bound::new(
        py,
        StatefulCalls {
            port: Arc::clone(port),
            rows: Mutex::new(Vec::new().into_iter()),
            failed: Mutex::new(None),
            stopped,
            array_type: ARRAY_TYPE
                .import(py, "pyarrow", "Array")
                .map_err(python)?
                .clone()
                .unbind(),
            batch_type: BATCH_TYPE
                .import(py, "pyarrow", "RecordBatch")
                .map_err(python)?
                .clone()
                .unbind(),
        },
    )
    .map_err(python)?;
    if !call.start(py) {
        return Err(OperationCanceled {}.into());
    }
    let running = Running::enter(call, py);
    let returned = (|| {
        py.import("krishiv._udf.stateful")?
            .getattr("run_in_process")?
            .call1((
                registered.wrapper.bind(py),
                from_json(py, spec)?,
                calls.getattr("ask")?,
                &calls,
                max_rows,
            ))
    })();
    // At once: an interrupt that came too late is cleared here.
    drop(running);
    // The engine's own error, which Python saw as an exception (and may have caught), says more than that exception.
    let failed = calls
        .get()
        .failed
        .lock_py_attached(py)
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    match (failed, returned) {
        (Some(e), _) => Err(e),
        (None, Ok(_)) => Ok(()),
        (None, Err(e)) => Err(python_error(py, &e)),
    }
}

fn from_json<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyAny>> {
    py.import("json")?.call_method1("loads", (text,))
}

/// What `stateful.py` calls (its `Calls`): every method waits detached from Python.
#[pyclass(name = "_StatefulCalls", module = "krishiv._native", frozen)]
struct StatefulCalls {
    port: SharedPort,
    /// The rows still to hand over of the current call.
    rows: Mutex<std::vec::IntoIter<RecordBatch>>,
    /// The first engine error a method raised.
    failed: Mutex<Option<KrishivError>>,
    stopped: Stopped,
    array_type: Py<PyType>,
    batch_type: Py<PyType>,
}

impl StatefulCalls {
    fn wait<T: Send>(
        &self,
        py: Python<'_>,
        start: impl for<'a> FnOnce(&'a mut TaskPort) -> BoxFuture<'a, Result<T>> + Send,
    ) -> PyResult<T> {
        let mut guard = self
            .port
            .lock_py_attached(py)
            .unwrap_or_else(PoisonError::into_inner);
        let Some(port) = guard.as_mut() else {
            return Err(PyRuntimeError::new_err(
                "the stateful Python task has ended",
            ));
        };
        let stopped = self.stopped.clone();
        let result = py.detach(move || {
            block_on(async move {
                match select(start(port), stopped).await {
                    Either::Left((result, _)) => result,
                    Either::Right(_) => Err(OperationCanceled {}.into()),
                }
            })
        });
        drop(guard);
        self.raised(py, result)
    }

    /// `result` with its error as a Python exception; the error itself is kept for the task's outcome.
    fn raised<T>(&self, py: Python<'_>, result: Result<T>) -> PyResult<T> {
        result.map_err(|e| {
            let raised = PyRuntimeError::new_err(e.to_string());
            self.failed
                .lock_py_attached(py)
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert(e);
            raised
        })
    }

    fn export<'py>(&self, py: Python<'py>, batch: &RecordBatch) -> PyResult<Bound<'py, PyAny>> {
        let schema = batch.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let (array_type, batch_type) = (self.array_type.bind(py), self.batch_type.bind(py));
        let exported = export_batch(py, array_type, batch_type, batch, &names, false);
        self.raised(py, exported)
    }

    fn import(
        &self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        declared: &arrow_schema::SchemaRef,
    ) -> PyResult<RecordBatch> {
        let (array_type, batch_type) = (self.array_type.bind(py), self.batch_type.bind(py));
        let imported = import_batch(py, array_type, batch_type, batch, declared, None);
        self.raised(py, imported)
    }
}

#[pymethods]
impl StatefulCalls {
    fn next_call<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let Some(TaskCall { header, keys, rows }) =
            self.wait(py, |port| Box::pin(port.next_call()))?
        else {
            return Ok(None);
        };
        *self
            .rows
            .lock_py_attached(py)
            .unwrap_or_else(PoisonError::into_inner) = rows.into_iter();
        let call = from_json(py, &header.to_string())?;
        let keys = keys.map(|keys| self.export(py, &keys)).transpose()?;
        call.cast::<PyDict>()?.set_item("keys", keys)?;
        Ok(Some(call))
    }

    fn rows<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let batch = self
            .rows
            .lock_py_attached(py)
            .unwrap_or_else(PoisonError::into_inner)
            .next();
        batch.map(|batch| self.export(py, &batch)).transpose()
    }

    fn states<'py>(&self, py: Python<'py>, start: usize) -> PyResult<Bound<'py, PyAny>> {
        let states = self.wait(py, |port| Box::pin(port.states(start)))?;
        self.export(py, &states)
    }

    fn changes(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<()> {
        let batch = self.import(py, batch, &change_schema())?;
        self.wait(py, |port| Box::pin(port.changes(batch)))
    }

    fn result(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<()> {
        let output = self
            .port
            .lock_py_attached(py)
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|port| Arc::clone(port.output()))
            .ok_or_else(|| PyRuntimeError::new_err("the stateful Python task has ended"))?;
        let batch = self.import(py, batch, &output)?;
        self.wait(py, |port| Box::pin(port.result(batch)))
    }

    fn finished(&self, py: Python<'_>) -> PyResult<()> {
        self.wait(py, |port| Box::pin(port.finished()))
    }

    /// One request of the state client; the answer comes with its length before it, as the client reads it.
    fn ask<'py>(&self, py: Python<'py>, request: Vec<u8>) -> PyResult<Bound<'py, PyBytes>> {
        let answer = self.wait(py, |port| Box::pin(port.ask(STATE_VERSION, request)))?;
        let length = i32::try_from(answer.len()).map_err(|_| {
            PyRuntimeError::new_err("an answer to the state client of 2 GiB or more")
        })?;
        PyBytes::new_with(py, answer.len() + 4, |framed| {
            let (head, body) = framed.split_at_mut(4);
            head.copy_from_slice(&length.to_be_bytes());
            body.copy_from_slice(&answer);
            Ok(())
        })
    }
}
