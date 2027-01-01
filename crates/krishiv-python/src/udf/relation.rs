// SPDX-License-Identifier: Apache-2.0
//! The embedded runtime of the Python relation UDF kinds (design P3-T085 §3.3): map, grouped map, cogrouped
//! map, grouped aggregate and a grouped aggregate over a window, run on the process's pool of pinned Python threads.
//!
//! A registered relation UDF is its **runner** (`krishiv._udf.relations.make_relation`: frames and the key
//! count in, result batches out), stored as the wrapper of its `(name, version)` as the scalar kinds' wrappers
//! are. One [`UdfTask`] is one runner call over a partition: it takes **one pool thread for its whole life**,
//! on which the runner's input iterator pulls the engine's frames from a bounded channel (waiting detaches the
//! thread from Python, so other Python threads run) and each result batch goes back through a bounded channel.
//! Frames and results cross as Arrow capsules through the audited bridge functions the scalar kinds use
//! (`export_column`, and `import_column` with full validation: pyarrow is the only trusted producer).
//!
//! **Pool occupancy.** A task holds its thread until its partition ends, so with a pool of one thread (the
//! GIL default) partitions run one after another. The pool has one **slot** per thread (`slots`), which a
//! driver takes for all its lanes together or waits for, holding none: a driver whose tasks outnumbered the
//! threads would hang, its first tasks waiting for frames that its last, queued task never reads. A driver
//! that needs more slots than threads fails with `KRISHIV_PYTHON_WORKER_LIMIT` naming
//! `krishiv.python.udf.threads`. A task whose runner stopped reading closes its input at once, so frames sent
//! after that are dropped, not waited for.
//!
//! **Cancellation.** Dropping the task drops its channels: a runner waiting for a frame raises, a result
//! waiting for room is abandoned, and a runner inside bytecode is interrupted as a scalar call is
//! (`interrupt::Call`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{Array, RecordBatch};
use arrow_schema::SchemaRef;
use futures::SinkExt;
use futures::StreamExt;
use futures::channel::mpsc;
use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivUnsupportedFeature, PythonException,
};
use krishiv_exec::python_eval::{ARG_NAMES_CONF, refuse_variant_input};
use krishiv_exec::python_relation::{
    Frame, PreparedRelationUdf, RelationCallSpec, RelationSlot, RelationSlots, SchemaCheck,
    UdfTask, VALIDATE_SCHEMA,
};
use pyo3::exceptions::PyRuntimeError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::{MutexExt, PyOnceLock};
use pyo3::types::{PyDict, PyList, PyTuple, PyType};

use super::interrupt::{Call, CancelOnDrop};
use super::runtime::{
    PoolCache, PyUdfRuntime, Registered, RunnerConf, RunnerScope, Running, from_pyarrow,
    python_error, to_pyarrow,
};
use crate::stream::capsule_pointer;
use crate::stream::ffi::SCHEMA_CAPSULE;

/// Frames a task's input holds before the sender waits (Spark's JVM side is bounded the same way).
const FRAME_WINDOW: usize = 4;
/// Result batches a task holds before its runner waits for the engine to take them.
const RESULT_WINDOW: usize = 2;
/// The runner conf entry of a window aggregate's frame kind (`bounded` or `unbounded`, Spark's
/// `ArrowWindowPythonEvaluatorFactory`), set by the planner on the call.
const WINDOW_BOUND_TYPES: &str = "window_bound_types";

impl PyUdfRuntime {
    /// The relation call site of `spec`.
    ///
    /// # Errors
    /// `KRISHIV_UDF_NOT_AVAILABLE` for a UDF this runtime does not hold; `KRISHIV_UNSUPPORTED_FEATURE` for a
    /// table function (PR-48b) or a UDF that is not `thread_safe`.
    pub(super) fn prepare_relation_call(
        &self,
        spec: &RelationCallSpec,
    ) -> Result<Arc<dyn PreparedRelationUdf>, KrishivError> {
        Ok(Arc::new(self.prepared(spec)?))
    }

    /// Non-iterator grouped aggregates (pandas 202, Arrow 252, not over a window)
    /// as one call on one pool thread. `None` when the calls cannot share one.
    pub(super) fn prepare_grouped_agg_call(
        &self,
        specs: &[RelationCallSpec],
    ) -> Result<Option<Arc<dyn PreparedRelationUdf>>, KrishivError> {
        let eligible = |spec: &RelationCallSpec| {
            matches!(spec.eval_type.code(), 202 | 252)
                && spec.udtf.is_none()
                && spec.key_count == 0
                && !spec
                    .conf
                    .settings
                    .iter()
                    .any(|(key, _)| key.as_str() == WINDOW_BOUND_TYPES)
        };
        if specs.len() < 2 || !specs.iter().all(eligible) {
            return Ok(None);
        }
        let mut parts = Vec::with_capacity(specs.len());
        let mut merged = specs[0].clone();
        let mut types = Vec::new();
        let mut names = Vec::new();
        let mut fields = Vec::new();
        merged.arity = 0;
        merged.output_names.clear();
        merged.output_types.clear();
        for spec in specs {
            if self.lookup(&spec.name, spec.version)?.lock.is_some() {
                // The single-call path reports the refusal.
                return Ok(None);
            }
            let prepared = self.prepared(spec)?;
            fields.extend(spec.output_arrow.fields().iter().cloned());
            types.extend(spec.input_types.iter().flatten().cloned());
            names.extend((0..spec.arity).map(|i| format!("_{}", merged.arity + i)));
            merged.arity += spec.arity;
            merged
                .output_names
                .extend(spec.output_names.iter().cloned());
            merged
                .output_types
                .extend(spec.output_types.iter().cloned());
            parts.push(Part {
                registered: prepared.registered,
                check: prepared.check,
                runner: prepared.runner,
                arity: spec.arity,
                output: Arc::clone(&spec.output_arrow),
            });
        }
        merged.input_types = vec![types];
        merged.input_names = vec![names];
        merged.output_arrow = Arc::new(arrow_schema::Schema::new(fields));
        let first = &parts[0];
        Ok(Some(Arc::new(PreparedRelation {
            registered: Arc::clone(&first.registered),
            check: None,
            spec: merged,
            pool: self.pool(),
            runner: Arc::clone(&first.runner),
            parts: parts.into(),
        })))
    }

    fn prepared(&self, spec: &RelationCallSpec) -> Result<PreparedRelation, KrishivError> {
        if spec.udtf.is_some() {
            return Err(KrishivUnsupportedFeature {
                feature: "Python table functions in an embedded session".to_owned(),
            }
            .into());
        }
        let registered = self.lookup(&spec.name, spec.version)?;
        if registered.lock.is_some() {
            return Err(KrishivUnsupportedFeature {
                feature: "a Python relation UDF with thread_safe=False".to_owned(),
            }
            .into());
        }
        // Spark 4.1+'s result-schema check of the map kinds, when the session turns it on.
        let validate = VALIDATE_SCHEMA
            .iter()
            .find_map(|k| self.conf_value(k))
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
        let declared = krishiv_types::StructType::new(
            spec.output_names
                .iter()
                .zip(&spec.output_types)
                .zip(spec.output_arrow.fields())
                .map(|((n, t), f)| {
                    krishiv_types::StructField::new(n.clone(), t.clone(), f.is_nullable())
                }),
        );
        let check = SchemaCheck::new(spec.eval_type.code(), declared, validate);
        let mut runner = self.runner_conf();
        // A window aggregate's frame kind, which the planner puts in the call's own conf.
        if let Some(bound) = spec.conf.settings.get(WINDOW_BOUND_TYPES) {
            runner.push((WINDOW_BOUND_TYPES, bound.clone()));
        }
        // The names of an aggregate call's arguments, there too.
        if let Some(names) = spec.conf.settings.get(ARG_NAMES_CONF) {
            runner.push((ARG_NAMES_CONF, names.clone()));
        }
        Ok(PreparedRelation {
            parts: Arc::default(),
            registered,
            check,
            spec: spec.clone(),
            pool: self.pool(),
            runner: Arc::new(runner),
        })
    }
}

struct Part {
    registered: Arc<Registered>,
    check: Option<SchemaCheck>,
    runner: Arc<RunnerConf>,
    arity: usize,
    output: SchemaRef,
}

struct PreparedRelation {
    /// The calls of a combined grouped aggregate; empty for one call.
    parts: Arc<[Part]>,
    registered: Arc<Registered>,
    check: Option<SchemaCheck>,
    spec: RelationCallSpec,
    pool: Arc<PoolCache>,
    runner: Arc<RunnerConf>,
}

impl PreparedRelationUdf for PreparedRelation {
    fn capacity(&self) -> Option<Arc<dyn RelationSlots>> {
        // One slot per pool thread, taken by a driver for all its lanes together (module doc).
        let pool = self.pool.get().ok()?;
        // The pool's one handle: the operator groups a driver's lanes by its pointer.
        let handle = Arc::clone(pool.slots());
        let slots: Arc<dyn RelationSlots> = handle;
        Some(slots)
    }

    fn open(&self, slot: Option<RelationSlot>) -> krishiv_exec::Result<Box<dyn UdfTask>> {
        let pool = self.pool.get()?;
        let (frames_tx, frames_rx) = mpsc::channel::<Frame>(FRAME_WINDOW);
        let (results_tx, results_rx) =
            mpsc::channel::<Result<RecordBatch, KrishivError>>(RESULT_WINDOW);
        let call = Call::new();
        let cancel = CancelOnDrop(Arc::clone(&call));
        let finished = Arc::new(AtomicBool::new(false));
        let job = Job {
            parts: Arc::clone(&self.parts),
            registered: Arc::clone(&self.registered),
            check: self.check.clone(),
            spec: self.spec.clone(),
            runner: Arc::clone(&self.runner),
            frames: frames_rx,
            results: results_tx,
            call,
            finished: Arc::clone(&finished),
            _slot: slot,
        };
        pool.submit(Box::new(move |py| job.run(py)));
        Ok(Box::new(InProcessTask {
            frames: frames_tx,
            results: futures::lock::Mutex::new(results_rx),
            finished,
            _cancel: cancel,
        }))
    }
}

/// The engine's end of a running task.
struct InProcessTask {
    frames: mpsc::Sender<Frame>,
    results: futures::lock::Mutex<mpsc::Receiver<Result<RecordBatch, KrishivError>>>,
    /// Set by the job when it ran to its end: a closed result channel without it means the job was dropped
    /// unrun (the pool shut down), which is a failure, not an empty rest of the partition.
    finished: Arc<AtomicBool>,
    /// Interrupts a runner still in bytecode when the task is dropped.
    _cancel: CancelOnDrop,
}

impl UdfTask for InProcessTask {
    fn send(&self, frame: Frame) -> BoxFuture<'_, krishiv_exec::Result<()>> {
        let mut tx = self.frames.clone();
        Box::pin(async move {
            // A closed channel is a task that ended (or failed, which `next` reports): the frame is dropped.
            let _ = tx.send(frame).await;
            Ok(())
        })
    }

    fn next(&self) -> BoxFuture<'_, krishiv_exec::Result<Option<RecordBatch>>> {
        Box::pin(async move {
            let mut rx = self.results.lock().await;
            match rx.next().await {
                Some(Ok(batch)) => Ok(Some(batch)),
                Some(Err(e)) => Err(e),
                None if self.finished.load(Ordering::Acquire) => Ok(None),
                None => Err(InternalError {
                    message: "a Python relation UDF task ended before it ran to its end (the UDF pool shut down)"
                        .to_owned(),
                }
                .into()),
            }
        })
    }
}

/// The pool thread's end of a task.
struct Job {
    /// The calls of a combined grouped aggregate; empty for one call.
    parts: Arc<[Part]>,
    registered: Arc<Registered>,
    check: Option<SchemaCheck>,
    spec: RelationCallSpec,
    runner: Arc<RunnerConf>,
    frames: mpsc::Receiver<Frame>,
    results: mpsc::Sender<Result<RecordBatch, KrishivError>>,
    call: Arc<Call>,
    /// Told to the task when this job ends (see `InProcessTask::finished`).
    finished: Arc<AtomicBool>,
    /// Frees the pool slot when the job ends (or is dropped unrun).
    _slot: Option<RelationSlot>,
}

impl Job {
    fn run(self, py: Python<'_>) {
        let Self {
            registered,
            check,
            spec,
            runner,
            frames,
            mut results,
            call,
            finished,
            _slot,
            parts,
        } = self;
        // A task dropped before it started has nobody to read it.
        if results.is_closed() {
            finished.store(true, Ordering::Release);
            return;
        }
        let _scope = RunnerScope::enter(runner, 0);
        let outcome = drive(
            py,
            &registered,
            check.as_ref(),
            &spec,
            frames,
            &results,
            &call,
            &parts,
        );
        if let Err(e) = outcome {
            // The engine may be gone already; then there is nobody to tell.
            let _ = py.detach(|| block_on(results.send(Err(e))));
        }
        finished.store(true, Ordering::Release);
    }
}

/// One runner call: frames in, result batches out, until the runner ends.
/// The runner for several grouped aggregates over one input: each wrapper is bound under its own
/// runner conf.
fn combined_runner<'py>(
    py: Python<'py>,
    parts: &[Part],
) -> Result<Bound<'py, PyAny>, KrishivError> {
    let list = PyList::empty(py);
    for part in parts {
        let _scope = RunnerScope::enter(Arc::clone(&part.runner), 0);
        let bound = part
            .registered
            .wrapper
            .bind(py)
            .getattr("bind")
            .and_then(|bind| bind.call0())
            .map_err(|e| python_error(py, &e))?;
        list.append((bound, part.arity))
            .map_err(|e| python_error(py, &e))?;
    }
    py.import("krishiv._udf.relations")
        .and_then(|m| m.getattr("combine_grouped_aggs"))
        .and_then(|f| f.call1((list,)))
        .map_err(|e| python_error(py, &e))
}

#[expect(
    clippy::too_many_arguments,
    reason = "one task's inputs, passed once from the pool thread"
)]
fn drive(
    py: Python<'_>,
    registered: &Registered,
    check: Option<&SchemaCheck>,
    spec: &RelationCallSpec,
    frames: mpsc::Receiver<Frame>,
    results: &mpsc::Sender<Result<RecordBatch, KrishivError>>,
    call: &Arc<Call>,
    parts: &[Part],
) -> Result<(), KrishivError> {
    static ARRAY_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static BATCH_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let array_type = ARRAY_TYPE
        .import(py, "pyarrow", "Array")
        .map_err(|e| python_error(py, &e))?;
    let batch_type = BATCH_TYPE
        .import(py, "pyarrow", "RecordBatch")
        .map_err(|e| python_error(py, &e))?;
    let source = Py::new(
        py,
        FrameSource {
            frames: Mutex::new(Some(frames)),
            names: spec.input_names.clone(),
            // The scalar iterator kinds convert a VARIANT to `VariantVal` as the other scalar UDFs do.
            takes_variant: matches!(spec.eval_type.code(), 204 | 251),
            array_type: array_type.clone().unbind(),
            batch_type: batch_type.clone().unbind(),
        },
    )
    .map_err(|e| python_error(py, &e))?;
    if !call.start(py) {
        return Ok(());
    }
    let running = Running::enter(call, py);
    let produced = (|| -> Result<(), KrishivError> {
        let runner = if parts.is_empty() {
            runner_of(py, registered, spec)?
        } else {
            combined_runner(py, parts)?
        };
        let iterator = runner
            .call1((source.clone_ref(py), spec.key_count, spec.arity))
            .map_err(|e| python_error(py, &e))?
            .try_iter()
            .map_err(|e| python_error(py, &e))?;
        for item in iterator {
            let batch = item.map_err(|e| python_error(py, &e))?;
            let batch = if parts.is_empty() {
                import_batch(
                    py,
                    array_type,
                    batch_type,
                    &batch,
                    &spec.output_arrow,
                    check,
                )?
            } else {
                let mut columns = Vec::with_capacity(parts.len());
                for (i, part) in parts.iter().enumerate() {
                    let item = batch.get_item(i).map_err(|e| python_error(py, &e))?;
                    let one = import_batch(
                        py,
                        array_type,
                        batch_type,
                        &item,
                        &part.output,
                        part.check.as_ref(),
                    )?;
                    columns.push(Arc::clone(one.column(0)));
                }
                RecordBatch::try_new(Arc::clone(&spec.output_arrow), columns).map_err(|e| {
                    KrishivError::from(InternalError {
                        message: e.to_string(),
                    })
                })?
            };
            // Waiting for room detaches: the engine reads on its own threads.
            let mut tx = results.clone();
            let delivered = py.detach(|| block_on(tx.send(Ok(batch))));
            if delivered.is_err() {
                // The task was dropped: stop the runner.
                return Ok(());
            }
        }
        Ok(())
    })();
    // At once: an interrupt that came too late is cleared here.
    drop(running);
    // The input closes now, so a runner that stopped reading does not leave the engine waiting.
    source.bind(py).borrow().close(py);
    produced
}

/// The runner `spec` calls: the registered wrapper, or for a grouped-aggregate UDF over a window
/// (eval type 203 or 253, as Spark's `ArrowWindowPythonExec` runs it) the window runner it carries
/// (`relations._GroupedAgg.window`).
fn runner_of<'py>(
    py: Python<'py>,
    registered: &Registered,
    spec: &RelationCallSpec,
) -> Result<Bound<'py, PyAny>, KrishivError> {
    let wrapper = registered.wrapper.bind(py);
    if !matches!(spec.eval_type.code(), 203 | 253) {
        return Ok(wrapper.clone());
    }
    match wrapper.getattr_opt(intern!(py, "window")) {
        Ok(Some(window)) => Ok(window),
        Ok(None) => Err(KrishivUnsupportedFeature {
            feature: format!(
                "a Python UDF of eval type {} over a window",
                spec.eval_type.code()
            ),
        }
        .into()),
        Err(e) => Err(python_error(py, &e)),
    }
}

/// `batch` as a `pyarrow.RecordBatch` with columns called `names`; a VARIANT column is refused unless `takes_variant`.
pub(super) fn export_batch<'py>(
    py: Python<'py>,
    array_type: &Bound<'py, PyType>,
    batch_type: &Bound<'py, PyType>,
    batch: &RecordBatch,
    names: &[impl AsRef<str>],
    takes_variant: bool,
) -> Result<Bound<'py, PyAny>, KrishivError> {
    let mut columns = Vec::with_capacity(batch.num_columns());
    for column in batch.columns() {
        if !takes_variant {
            refuse_variant_input(column.data_type())?;
        }
        columns.push(to_pyarrow(py, array_type, column)?);
    }
    let build = || {
        if columns.is_empty() {
            // `from_arrays([], [])` has no length to carry: a zero-column input keeps its row count as a
            // struct array of empty structs.
            let pa = py.import("pyarrow")?;
            let rows = PyList::new(py, (0..batch.num_rows()).map(|_| PyDict::new(py)))?;
            let kwargs = PyDict::new(py);
            kwargs.set_item("type", pa.call_method1("struct", (PyList::empty(py),))?)?;
            let array = pa.call_method("array", (rows,), Some(&kwargs))?;
            return batch_type.call_method1("from_struct_array", (array,));
        }
        let names = PyList::new(py, names.iter().map(AsRef::as_ref))?;
        batch_type.call_method1("from_arrays", (PyList::new(py, columns)?, names))
    };
    build().map_err(|e| python_error(py, &e))
}

/// A runner's result batch (a `pyarrow.RecordBatch`) as the engine's, checked against the declared schema.
pub(super) fn import_batch(
    py: Python<'_>,
    array_type: &Bound<'_, PyType>,
    batch_type: &Bound<'_, PyType>,
    batch: &Bound<'_, PyAny>,
    declared: &SchemaRef,
    check: Option<&SchemaCheck>,
) -> Result<RecordBatch, KrishivError> {
    // Only pyarrow's batches are imported (§2.5 "Trusted producer").
    if !batch
        .is_instance(batch_type)
        .map_err(|e| python_error(py, &e))?
    {
        return Err(InternalError {
            message: format!(
                "a Python relation UDF produced {} where a pyarrow.RecordBatch was expected",
                batch
                    .get_type()
                    .name()
                    .map_or_else(|_| "an object".to_owned(), |n| n.to_string())
            ),
        }
        .into());
    }
    if let Some(check) = check {
        check.check(&batch_schema(py, batch)?)?;
    }
    let rows: usize = batch
        .getattr("num_rows")
        .and_then(|n| n.extract())
        .map_err(|e| python_error(py, &e))?;
    let width: usize = batch
        .getattr("num_columns")
        .and_then(|n| n.extract())
        .map_err(|e| python_error(py, &e))?;
    // Columns are taken by position, as Spark's reader takes them: it ignores what a `mapInArrow` result has
    // beyond the declared ones (the other kinds' wrappers have bound theirs by now, and `check` has refused
    // extras when `validateSchema` is on).
    if width < declared.fields().len() {
        return Err(PythonException {
            msg: "The Python worker returned an invalid result".to_owned(),
            traceback: format!(
                "{width} columns where the declared result has {}",
                declared.fields().len()
            ),
        }
        .into());
    }
    let width = declared.fields().len();
    let mut columns = Vec::with_capacity(width);
    for (i, field) in declared.fields().iter().enumerate() {
        let column = batch
            .call_method1("column", (i,))
            .map_err(|e| python_error(py, &e))?;
        let column = from_pyarrow(py, array_type, &column, field.data_type(), rows)?;
        // Spark's JVM fails reading a NULL in a column declared NOT NULL.
        if !field.is_nullable() && column.logical_null_count() > 0 {
            return Err(PythonException {
                msg: "The Python worker returned an invalid result".to_owned(),
                traceback: format!("a NULL in column `{}`, declared NOT NULL", field.name()),
            }
            .into());
        }
        columns.push(column);
    }
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(declared), columns, &options).map_err(|e| {
        InternalError {
            message: format!(
                "a Python relation UDF's result does not fit its declared schema: {e}"
            ),
        }
        .into()
    })
}

/// The Arrow schema of a result batch, read through the C data interface.
fn batch_schema(
    py: Python<'_>,
    batch: &Bound<'_, PyAny>,
) -> Result<arrow_schema::Schema, KrishivError> {
    let capsule = batch
        .getattr("schema")
        .and_then(|s| s.call_method0("__arrow_c_schema__"))
        .map_err(|e| python_error(py, &e))?;
    let ptr = capsule_pointer(&capsule, SCHEMA_CAPSULE).map_err(|e| python_error(py, &e))?;
    // SAFETY: the pointer of the live `arrow_schema` capsule `capsule`, which this frame holds; the schema is
    // only borrowed (converted to an owned `Schema`), never released.
    let schema = unsafe { &*ptr.cast::<arrow_schema::ffi::FFI_ArrowSchema>() };
    arrow_schema::Schema::try_from(schema).map_err(|e| {
        InternalError {
            message: format!("a Python relation UDF's result schema cannot be read: {e}"),
        }
        .into()
    })
}

/// What a runner reads its frames from (`relations.FrameSource`): `next()` waits, detached, for the engine's
/// next frame.
#[pyclass(name = "_FrameSource", module = "krishiv._native", frozen)]
struct FrameSource {
    frames: Mutex<Option<mpsc::Receiver<Frame>>>,
    /// The column names of each side's frames.
    names: Vec<Vec<String>>,
    takes_variant: bool,
    array_type: Py<PyType>,
    batch_type: Py<PyType>,
}

impl FrameSource {
    fn close(&self, py: Python<'_>) {
        // Dropping the receiver makes every later send fail, which the engine side takes as "ended". The lock
        // is taken detached while it waits: another Python thread may hold it inside `next`, waiting for a
        // frame. That cannot hang today: only the vendored `relations.py` runner sees the source, and it never
        // calls `close` while another of its threads is in `next`.
        drop(
            self.frames
                .lock_py_attached(py)
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
    }

    fn batch<'py>(
        &self,
        py: Python<'py>,
        side: u8,
        batch: &RecordBatch,
    ) -> Result<Bound<'py, PyAny>, KrishivError> {
        let names = self.names.get(usize::from(side)).ok_or_else(|| {
            KrishivError::from(InternalError {
                message: format!(
                    "a frame for side {side} of a call with {} sides",
                    self.names.len()
                ),
            })
        })?;
        export_batch(
            py,
            self.array_type.bind(py),
            self.batch_type.bind(py),
            batch,
            names,
            self.takes_variant,
        )
    }
}

#[pymethods]
impl FrameSource {
    /// The next frame as `("batch", side, batch)`, `("end_group",)` or `("end",)`.
    fn next<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        // Another Python thread calling `next` waits for the lock detached (never attached, which would stop
        // the thread holding it from re-attaching).
        let mut guard = self
            .frames
            .lock_py_attached(py)
            .unwrap_or_else(PoisonError::into_inner);
        let Some(frames) = guard.as_mut() else {
            return Err(PyRuntimeError::new_err(
                "the Python relation task has ended",
            ));
        };
        let frame = py.detach(|| block_on(frames.next()));
        drop(guard);
        let to_err = |e: KrishivError| PyRuntimeError::new_err(e.to_string());
        match frame {
            // The engine dropped the task: no more frames will come.
            None => Err(PyRuntimeError::new_err(
                "the Python relation task was cancelled",
            )),
            Some(Frame::Batch { side, batch }) => {
                let batch = self.batch(py, side, &batch).map_err(to_err)?;
                PyTuple::new(
                    py,
                    [
                        intern_str(py, "batch")?,
                        side.into_pyobject(py)?.into_any(),
                        batch,
                    ],
                )
            }
            Some(Frame::EndGroup) => PyTuple::new(py, [intern_str(py, "end_group")?]),
            Some(Frame::End) => PyTuple::new(py, [intern_str(py, "end")?]),
        }
    }
}

fn intern_str<'py>(py: Python<'py>, s: &str) -> PyResult<Bound<'py, PyAny>> {
    Ok(pyo3::types::PyString::new(py, s).into_any())
}
