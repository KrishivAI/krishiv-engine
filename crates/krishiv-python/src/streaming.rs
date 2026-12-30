// SPDX-License-Identifier: Apache-2.0
//! Structured streaming for `krishiv.sql.streaming` (feature `streaming`): the natives behind
//! `spark.readStream`, `df.writeStream`, `StreamingQuery` and `spark.streams`.
//!
//! The Python classes keep what the user set and check the arguments as PySpark does; the engine is
//! called once, by `load` or `start`. A query runs on a thread of its own, so the functions of
//! `foreach` and `foreachBatch` attach to the interpreter from that thread, and every wait here
//! releases the GIL.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{RecordBatch, RecordBatchIterator};
use krishiv_common::error::{InvalidSchemaNonStructType, KrishivError, PythonException};
use krishiv_session::stream::{StreamingQuery, StreamingQueryManager, StreamingQueryProgress};
use krishiv_session::{ForeachWriter, Trigger};
use pyo3::prelude::*;

use crate::dataframe::{OwnedTable, PyDataFrame};
use crate::errors::{block_on, to_py, wait_on};
use crate::session::PySession;
use crate::stream::ArrowStream;
use crate::udf::runtime::{python_error, refuse_inside_udf};

/// `(id, run_id, name, timestamp_ms, batch_id, batch_duration_ms)`.
type Progress = (String, String, Option<String>, i64, u64, i64);

/// A stream reader with the format, options and schema the Python reader kept.
fn reader(
    py: Python<'_>,
    session: &PySession,
    format: Option<&str>,
    options: Vec<(String, String)>,
    schema_json: Option<&str>,
    schema_ddl: Option<&str>,
) -> PyResult<krishiv_session::DataStreamReader> {
    let mut reader = session.session().read_stream();
    if let Some(format) = format {
        reader = reader.format(format);
    }
    for (key, value) in options {
        reader = reader.option(&key, &value);
    }
    if let Some(json) = schema_json {
        match krishiv_types::DataType::from_json(json) {
            Ok(krishiv_types::DataType::Struct(s)) => reader = reader.schema(s),
            Ok(other) => {
                let e = InvalidSchemaNonStructType {
                    input_schema: format!("\"{json}\""),
                    data_type: format!("\"{}\"", other.sql()),
                };
                return Err(to_py(py, &e.into()));
            }
            Err(e) => return Err(to_py(py, &e)),
        }
    }
    if let Some(ddl) = schema_ddl {
        reader = reader.schema_ddl(ddl).map_err(|e| to_py(py, &e))?;
    }
    Ok(reader)
}

/// `DataStreamReader.load`.
#[pyfunction]
#[pyo3(signature = (session, format, path, options, schema_json=None, schema_ddl=None))]
pub(crate) fn _stream_read(
    py: Python<'_>,
    session: &PySession,
    format: Option<&str>,
    path: Option<&str>,
    options: Vec<(String, String)>,
    schema_json: Option<&str>,
    schema_ddl: Option<&str>,
) -> PyResult<PyDataFrame> {
    let reader = reader(py, session, format, options, schema_json, schema_ddl)?;
    // Loading can list files or ask a source for its schema.
    let frame = py.detach(|| match path {
        Some(path) => reader.load_path(path),
        None => reader.load(),
    });
    frame.map(PyDataFrame::new).map_err(|e| to_py(py, &e))
}

/// `DataStreamReader.table`.
#[pyfunction]
#[pyo3(signature = (session, name, options, schema_json=None, schema_ddl=None))]
pub(crate) fn _stream_read_table(
    py: Python<'_>,
    session: &PySession,
    name: &str,
    options: Vec<(String, String)>,
    schema_json: Option<&str>,
    schema_ddl: Option<&str>,
) -> PyResult<PyDataFrame> {
    let reader = reader(py, session, None, options, schema_json, schema_ddl)?;
    block_on(py, reader.table(name)).map(PyDataFrame::new)
}

/// `DataFrame.isStreaming`.
#[pyfunction]
pub(crate) fn _stream_is_streaming(py: Python<'_>, df: &PyDataFrame) -> PyResult<bool> {
    block_on(py, df.inner.is_streaming())
}

/// `SparkSession.streams`.
#[pyfunction]
pub(crate) fn _streams(session: &PySession) -> PyStreamingQueryManager {
    PyStreamingQueryManager {
        inner: session.session().streams(),
    }
}

/// [`Trigger::parse_interval_ms`] for `DataStreamWriter.trigger`, which refuses a bad interval at once.
#[pyfunction]
pub(crate) fn _stream_interval_ms(py: Python<'_>, text: &str) -> PyResult<i64> {
    Trigger::parse_interval_ms(text).map_err(|e| to_py(py, &e))
}

/// The trigger of a `(kind, milliseconds)` pair; Python has checked that the interval is not negative.
fn trigger(kind: &str, ms: i64) -> Result<Trigger, KrishivError> {
    let interval_ms = u64::try_from(ms).unwrap_or(0);
    Ok(match kind {
        "once" => Trigger::Once,
        "availableNow" => Trigger::AvailableNow,
        "continuous" => Trigger::Continuous { interval_ms },
        "realTime" => Trigger::real_time(ms)?,
        _ => Trigger::ProcessingTime { interval_ms },
    })
}

/// The error of a callback that cannot run because the interpreter has ended.
const NO_INTERPRETER: &str = "the Python interpreter has shut down";

/// Runs `work` attached to the interpreter, from a query's thread. A query can outlive the
/// interpreter, and attaching then would panic, so that is an error text instead.
fn attached<T>(work: impl FnOnce(Python<'_>) -> PyResult<T>) -> Result<T, KrishivError> {
    Python::try_attach(|py| work(py).map_err(|e| python_error(py, &e))).unwrap_or_else(|| {
        Err(PythonException {
            msg: "A Python function of a streaming query could not run".to_owned(),
            traceback: NO_INTERPRETER.to_owned(),
        }
        .into())
    })
}

/// [`attached`] with the traceback as text, for the engine's `ForeachWriter`.
fn attached_text<T>(work: impl FnOnce(Python<'_>) -> PyResult<T>) -> Result<T, String> {
    attached(work).map_err(|e| e.to_string())
}

/// `foreach`: one writer of the Python side (`krishiv.sql.streaming.readwriter._RowWriter`) per task.
struct PyForeachWriter {
    /// Makes a Python writer. Called in `open`, since making a [`ForeachWriter`] cannot fail.
    factory: Arc<Py<PyAny>>,
    writer: Option<Py<PyAny>>,
    /// The tables the streaming frame reads, alive while the query runs.
    _owned: Vec<Arc<OwnedTable>>,
}

impl ForeachWriter for PyForeachWriter {
    fn open(&mut self, partition_id: u32, epoch_id: u64) -> Result<bool, String> {
        attached_text(|py| {
            let writer = self.factory.call0(py)?;
            let writer = self.writer.insert(writer);
            writer
                .call_method1(py, "open", (partition_id, epoch_id))?
                .extract(py)
        })
    }

    fn process(&mut self, batch: &RecordBatch, row: usize) -> Result<(), String> {
        let Some(writer) = &self.writer else {
            return Err("the foreach writer was not opened".to_owned());
        };
        attached_text(|py| {
            if row == 0 {
                // The rows are converted once per batch, then handed over one at a time.
                let batches = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
                let stream = ArrowStream::new(Box::new(batches));
                writer.call_method1(py, "rows", (stream,))?;
            }
            writer.call_method1(py, "process", (row,)).map(drop)
        })
    }

    fn close(&mut self, error: Option<&str>) -> Result<(), String> {
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        attached_text(|py| writer.call_method1(py, "close", (error,)).map(drop))
    }
}

/// `DataStreamWriter.start` and `toTable`: starts the query of `df`.
#[pyfunction]
#[pyo3(signature = (df, options, format=None, output_mode=None, query_name=None, partition_by=None, trigger=None, foreach=None, foreach_batch=None, path=None, table=None))]
#[expect(
    clippy::too_many_arguments,
    reason = "the settings of the Python writer, each a keyword"
)]
pub(crate) fn _stream_start(
    py: Python<'_>,
    df: &PyDataFrame,
    options: Vec<(String, String)>,
    format: Option<&str>,
    output_mode: Option<&str>,
    query_name: Option<&str>,
    partition_by: Option<Vec<String>>,
    trigger: Option<(String, i64)>,
    foreach: Option<Py<PyAny>>,
    foreach_batch: Option<Py<PyAny>>,
    path: Option<&str>,
    table: Option<&str>,
) -> PyResult<PyStreamingQuery> {
    let mut writer = df.inner.write_stream();
    for (key, value) in options {
        writer = writer.option(&key, &value);
    }
    if let Some(format) = format {
        writer = writer.format(format);
    }
    if let Some(mode) = output_mode {
        writer = writer.output_mode(mode);
    }
    if let Some(name) = query_name {
        writer = writer.query_name(name);
    }
    if let Some(columns) = partition_by {
        writer = writer.partition_by(columns);
    }
    if let Some((kind, ms)) = trigger {
        writer = writer.trigger(self::trigger(&kind, ms).map_err(|e| to_py(py, &e))?);
    }
    if let Some(factory) = foreach {
        let factory = Arc::new(factory);
        let owned = df.owned.clone();
        writer = writer.foreach(move || PyForeachWriter {
            factory: Arc::clone(&factory),
            writer: None,
            _owned: owned.clone(),
        });
    }
    if let Some(function) = foreach_batch {
        let owned = df.owned.clone();
        writer = writer.foreach_batch(move |batch, batch_id| {
            let batch = PyDataFrame {
                inner: batch,
                owned: owned.clone(),
            };
            attached(|py| function.call1(py, (batch, batch_id)).map(drop))
        });
    }
    let query = match (table, path) {
        (Some(table), _) => block_on(py, writer.to_table(table)),
        (None, Some(path)) => block_on(py, writer.start_path(path)),
        (None, None) => block_on(py, writer.start()),
    }?;
    Ok(PyStreamingQuery {
        inner: query,
        _owned: df.owned.clone(),
    })
}

fn progress(p: StreamingQueryProgress) -> Progress {
    (
        p.id,
        p.run_id,
        p.name,
        p.timestamp_ms,
        p.batch_id,
        p.batch_duration_ms,
    )
}

/// The native handle of `krishiv.sql.streaming.StreamingQuery`. Dropping it does not stop the query.
#[pyclass(name = "StreamingQuery", module = "krishiv._native", frozen)]
#[derive(Debug)]
pub struct PyStreamingQuery {
    inner: StreamingQuery,
    /// The tables the frame reads, kept with the handle.
    _owned: Vec<Arc<OwnedTable>>,
}

#[pymethods]
impl PyStreamingQuery {
    #[getter]
    fn id(&self) -> &str {
        self.inner.id()
    }

    #[getter]
    fn run_id(&self) -> &str {
        self.inner.run_id()
    }

    #[getter]
    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    #[getter]
    fn is_active(&self) -> bool {
        self.inner.is_active()
    }

    /// The error that ended the query, as the Python exception a wait raises; not raised.
    fn exception(&self, py: Python<'_>) -> Option<PyErr> {
        self.inner.exception().map(|e| to_py(py, &e))
    }

    fn stop(&self, py: Python<'_>) -> PyResult<()> {
        block_on(py, self.inner.stop())
    }

    /// Whether the query ended within `timeout_ms`; without one, waits for its end.
    #[pyo3(signature = (timeout_ms=None))]
    fn await_termination(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<bool> {
        match timeout_ms {
            Some(ms) => {
                let timeout = Duration::from_millis(ms);
                wait_on(py, self.inner.await_termination_timeout(timeout))
            }
            None => wait_on(py, self.inner.await_termination()).map(|()| true),
        }
    }

    fn process_all_available(&self, py: Python<'_>) -> PyResult<()> {
        wait_on(py, self.inner.process_all_available())
    }

    /// `(message, is_data_available, is_trigger_active)`.
    fn status(&self) -> (String, bool, bool) {
        let status = self.inner.status();
        (
            status.message,
            status.is_data_available,
            status.is_trigger_active,
        )
    }

    fn recent_progress(&self) -> Vec<Progress> {
        self.inner
            .recent_progress()
            .into_iter()
            .map(progress)
            .collect()
    }

    fn last_progress(&self) -> Option<Progress> {
        self.inner.last_progress().map(progress)
    }

    fn explain(&self) -> String {
        self.inner.explain()
    }
}

/// The native handle of `krishiv.sql.streaming.StreamingQueryManager`.
#[pyclass(name = "StreamingQueryManager", module = "krishiv._native", frozen)]
#[derive(Debug)]
pub struct PyStreamingQueryManager {
    inner: StreamingQueryManager,
}

#[pymethods]
impl PyStreamingQueryManager {
    fn active(&self) -> Vec<PyStreamingQuery> {
        self.inner.active().into_iter().map(handle).collect()
    }

    fn get(&self, id: &str) -> Option<PyStreamingQuery> {
        self.inner.get(id).map(handle)
    }

    /// Whether a query ended within `timeout_ms`; without one, waits until one does.
    #[pyo3(signature = (timeout_ms=None))]
    fn await_any_termination(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<bool> {
        match timeout_ms {
            Some(ms) => {
                let timeout = Duration::from_millis(ms);
                wait_on(py, self.inner.await_any_termination_timeout(timeout))
            }
            None => wait_on(py, self.inner.await_any_termination()).map(|()| true),
        }
    }

    fn reset_terminated(&self) {
        self.inner.reset_terminated();
    }
}

/// A query found through the manager. Its tables are held by the handle `start` returned.
fn handle(inner: StreamingQuery) -> PyStreamingQuery {
    PyStreamingQuery {
        inner,
        _owned: Vec::new(),
    }
}

/// Asks every query to stop at once and waits until all have ended, for `timeout_ms` at most: the interpreter's exit
/// must not hang on a query that does not end. A query's failed stop is not reported, as its program is over.
#[pyfunction]
#[expect(clippy::needless_pass_by_value, reason = "PyO3 extracts an owned Vec")]
pub(crate) fn _stream_stop_all(
    py: Python<'_>,
    queries: Vec<Py<PyStreamingQuery>>,
    timeout_ms: u64,
) -> PyResult<()> {
    refuse_inside_udf(py)?;
    let queries: Vec<StreamingQuery> = queries
        .iter()
        .map(|query| query.get().inner.clone())
        .collect();
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let mut waiter = crate::stream::Waiter::new();
    // The first poll reaches every query's `stop`, so each is asked even when the wait runs out.
    let mut work = std::pin::pin!(futures::future::join_all(
        queries.iter().map(StreamingQuery::stop)
    ));
    loop {
        let done = py.detach(|| waiter.step(work.as_mut(), Some(crate::stream::SIGNAL_POLL)));
        if done.is_some() || Instant::now() >= deadline {
            return Ok(());
        }
        py.check_signals()?;
    }
}
