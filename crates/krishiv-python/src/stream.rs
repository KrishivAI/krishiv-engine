// SPDX-License-Identifier: Apache-2.0
//! The Arrow PyCapsule bridge (P2-T091b): `krishiv._native.ArrowStream`.
//!
//! An `ArrowStream` is a one-shot stream of Arrow record batches. It is built
//! from any object implementing the Arrow PyCapsule interface
//! (`__arrow_c_stream__`, or `__arrow_c_array__` for a single batch) and is
//! itself consumable through `__arrow_c_stream__`, so pyarrow, Polars and
//! DuckDB read it without copying. The C-level work is in [`ffi`], which has
//! no pyo3 dependency so that it can be tested under Miri.

pub(crate) mod ffi;
mod query;

pub(crate) use self::query::{ErrorSlot, Interrupt, QueryReader, SIGNAL_POLL, Waiter};

use std::ffi::CStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatchReader;
use arrow_array::ffi::FFI_ArrowArray;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_schema::SchemaRef;
use arrow_schema::ffi::FFI_ArrowSchema;
use krishiv_common::error::KrishivError;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::critical_section::with_critical_section;
use pyo3::types::{PyCapsule, PyCapsuleMethods, PyTuple};

use self::ffi::{ARRAY_CAPSULE, MemoryReader, Requested, SCHEMA_CAPSULE, STREAM_CAPSULE};

/// `KRISHIV_INVALID_ARROW_DATA` and other bridge errors surface as
/// `ValueError` carrying the Spark-style message (`[CLASS] … SQLSTATE: …`).
fn value_error(e: &KrishivError) -> PyErr {
    PyValueError::new_err(e.to_string())
}

/// The pointer of `capsule`, which must be a PyCapsule named `name`.
pub(crate) fn capsule_pointer(
    capsule: &Bound<'_, PyAny>,
    name: &CStr,
) -> PyResult<*mut std::ffi::c_void> {
    let wanted = name.to_string_lossy();
    let capsule = capsule
        .cast::<PyCapsule>()
        .map_err(|_| PyTypeError::new_err(format!("expected a PyCapsule named {wanted}")))?;
    if !capsule.is_valid_checked(Some(name)) {
        return Err(PyValueError::new_err(format!(
            "expected a PyCapsule named {wanted}, got one named {}",
            capsule_name(capsule)
        )));
    }
    Ok(capsule.pointer_checked(Some(name))?.as_ptr())
}

/// The name of `capsule` for an error message.
fn capsule_name(capsule: &Bound<'_, PyCapsule>) -> String {
    match capsule.name() {
        // SAFETY: the name of a live capsule stays valid while it lives; it
        // is copied out at once.
        Ok(Some(name)) => unsafe { name.as_cstr() }.to_string_lossy().into_owned(),
        _ => "NULL".to_owned(),
    }
}

/// A reader whose `next` runs with the calling thread detached from Python
/// when it is attached (design P2-T059 §2.5 "Stream export", T091b §5): a
/// consumer reading a query's stream while it holds the GIL (or, on a
/// free-threaded build, an attached thread state) would otherwise block the
/// Python UDF pool threads the query waits on. A thread without a Python
/// thread state is left alone (it is never attached, which could block on
/// the GIL). The reader is dropped the same way.
pub(crate) struct Detaching<R: Send> {
    /// `None` only while [`Drop`] runs.
    inner: Option<R>,
    schema: SchemaRef,
}

impl<R: RecordBatchReader + Send> Detaching<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self {
            schema: inner.schema(),
            inner: Some(inner),
        }
    }
}

impl<R: Send> Drop for Detaching<R> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            detached(move || drop(inner));
        }
    }
}

#[cfg(not(windows))]
unsafe extern "C" {
    /// Whether the calling thread holds the GIL. Not in the limited API, so
    /// pyo3-ffi leaves it out of abi3 builds; every CPython 3.11+ exports it,
    /// and the wheels (Linux, macOS) resolve it from the host interpreter.
    #[link_name = "PyGILState_Check"]
    fn gilstate_check() -> std::ffi::c_int;
}

/// Windows links an extension against `python3.lib`, the stable-ABI import library, which has no
/// `PyGILState_Check` (the link fails with LNK2019). It is looked up at run time in the interpreter's
/// own DLL instead. Only the 3.11 path calls it, so the DLL is `python311.dll`; when it cannot be
/// found the answer is "not attached", which skips the detach (never an unsound detach).
#[cfg(windows)]
unsafe fn gilstate_check() -> std::ffi::c_int {
    use std::ffi::{c_char, c_int, c_void};
    use std::sync::OnceLock;
    type Check = unsafe extern "C" fn() -> c_int;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetModuleHandleA(name: *const c_char) -> *mut c_void;
        fn GetProcAddress(module: *mut c_void, name: *const c_char) -> *mut c_void;
    }
    static CHECK: OnceLock<Option<Check>> = OnceLock::new();
    let check = CHECK.get_or_init(|| {
        // SAFETY: both names are NUL-terminated literals; the module handle is only passed back to
        // `GetProcAddress`, and a non-null result is `PyGILState_Check`, of the declared signature.
        unsafe {
            let module = GetModuleHandleA(c"python311.dll".as_ptr());
            if module.is_null() {
                return None;
            }
            let f = GetProcAddress(module, c"PyGILState_Check".as_ptr());
            (!f.is_null()).then(|| std::mem::transmute::<*mut c_void, Check>(f))
        }
    });
    // SAFETY: a plain query of the calling thread's state, callable with or without the GIL.
    check.map_or(0, |f| unsafe { f() })
}

/// Whether the calling thread is attached to Python (holds the GIL, or on a
/// free-threaded build has an attached thread state).
///
/// - 3.12+: the current thread state is per thread, so swapping NULL in and
///   the old state straight back reads only this thread's own state (review
///   2c B1 found the swap probe unsound on 3.11 only).
/// - 3.11: the current thread state is process-wide, so the swap would take
///   another thread's; `PyGILState_Check` is exact there unless a
///   subinterpreter exists (it then answers 1 on every thread, measured on
///   3.11-3.14; T098b I1), which 3.11 makes only through the private
///   `_xxsubinterpreters` module or a C embedder: a documented limit.
fn attached() -> bool {
    // SAFETY: `Py_Version` is a constant the interpreter exports (stable ABI
    // since 3.11, the wheel's floor); reading it touches no state.
    let version = unsafe { pyo3::ffi::Py_Version };
    if version < 0x030C_0000 {
        // SAFETY: a plain query of the calling thread's state; callable with
        // or without the GIL.
        return unsafe { gilstate_check() } != 0;
    }
    // SAFETY: on 3.12+ the swap reads and writes only the calling thread's
    // current state: NULL detaches it if it was attached, and the swap back
    // re-attaches the same state on the same thread at once. No object is
    // touched in between.
    let current = unsafe { pyo3::ffi::PyThreadState_Swap(std::ptr::null_mut()) };
    if current.is_null() {
        return false;
    }
    // SAFETY: as above: `current` is this thread's own state, just taken.
    unsafe { pyo3::ffi::PyThreadState_Swap(current) };
    true
}

/// Gives back a `PyGILState_Ensure` when dropped, also when the work between panics.
struct Ensured(pyo3::ffi::PyGILState_STATE);

impl Drop for Ensured {
    fn drop(&mut self) {
        // SAFETY: pairs with the `PyGILState_Ensure` that made `self.0`, on the same thread (the value
        // never leaves `detached`); the thread is attached again here, since `py.detach` has returned.
        unsafe { pyo3::ffi::PyGILState_Release(self.0) };
    }
}

/// Runs `f` with this thread detached from Python, and with pyo3 knowing that it is.
///
/// pyo3 counts its own attaches per thread, and `Python::attach` trusts a count above zero without
/// asking the interpreter. The detach is therefore pyo3's, which sets the count to zero while `f` runs
/// (review 2c M1), whoever attached the thread. That also holds for a thread that somebody else
/// detached: pyarrow releases the GIL itself before it reads a stream, and when that happens inside a
/// callback pyo3 attached (`foreachBatch`), the count still says "attached". An attach in `f`, such as
/// the reader's signal check, would then run Python code without a thread state and crash. Such a thread
/// is attached for a moment, so that pyo3 can detach it.
///
/// A thread without a Python thread state has no pyo3 attach either: `f` runs as it is.
fn detached<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    // SAFETY: a plain query of the interpreter's state, callable at any time from any thread.
    if unsafe { pyo3::ffi::Py_IsInitialized() } == 0 {
        return f();
    }
    let _ensured = if attached() {
        None
    } else {
        // SAFETY: reads this thread's own entry of the interpreter's thread-local table; callable
        // with or without the GIL while the interpreter is initialized (checked above).
        if unsafe { pyo3::ffi::PyGILState_GetThisThreadState() }.is_null() {
            return f();
        }
        // SAFETY: the interpreter is initialized and this thread has a thread state that is not
        // attached, so this attaches it; `Ensured` releases it on this thread.
        Some(Ensured(unsafe { pyo3::ffi::PyGILState_Ensure() }))
    };
    // SAFETY: this thread is attached (it was, or `PyGILState_Ensure` has just done it), so a token is
    // valid here; it is used only to detach (and re-attach after `f`, on this thread), never to touch
    // an object, and does not escape.
    let py = unsafe { Python::assume_attached() };
    py.detach(f)
}

impl<R: Iterator + Send> Iterator for Detaching<R>
where
    R::Item: Send,
{
    type Item = R::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let inner = self.inner.as_mut()?;
        detached(|| inner.next())
    }
}

impl<R: RecordBatchReader + Send> RecordBatchReader for Detaching<R> {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// A one-shot stream of Arrow record batches (Arrow PyCapsule interface).
#[pyclass(module = "krishiv._native", frozen)]
pub struct ArrowStream {
    schema: SchemaRef,
    /// Taken by the first `__arrow_c_stream__` call.
    reader: Mutex<Option<Box<dyn RecordBatchReader + Send>>>,
    /// Set by [`ArrowStream::use_placeholder_names`]: the consumer renames columns back, so a NUL in a column
    /// name may be exported under a placeholder.
    placeholders: AtomicBool,
    /// Set when the stream is a query's result: where its reader leaves the engine error.
    error: Option<ErrorSlot>,
    /// Where the reader leaves the Python error (`KeyboardInterrupt`) of the signal that ended the query.
    interrupted: Option<InterruptSlot>,
}

/// The Python error a reader's signal check raised, for [`ArrowStream::check_error`] to raise.
pub(crate) type InterruptSlot = Arc<Mutex<Option<PyErr>>>;

/// Sets the interpreter's pending SIGINT again (`PyErr_SetInterruptEx`), so its next signal check raises
/// `KeyboardInterrupt`.
pub(crate) fn rearm_interrupt() {
    // SAFETY: `PyErr_SetInterruptEx` only sets the interpreter's pending-signal flag; it may be called
    // from any thread, with or without the GIL.
    unsafe { pyo3::ffi::PyErr_SetInterruptEx(2) };
}

impl std::fmt::Debug for ArrowStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrowStream")
            .field("schema", &self.schema)
            .field("consumed", &self.consumed())
            .finish()
    }
}

impl ArrowStream {
    pub(crate) fn new(reader: Box<dyn RecordBatchReader + Send>) -> Self {
        Self {
            schema: reader.schema(),
            reader: Mutex::new(Some(reader)),
            placeholders: AtomicBool::new(false),
            error: None,
            interrupted: None,
        }
    }

    /// This stream, raising the error in `slot` first (see [`Self::check_error`]).
    pub(crate) fn with_interrupt_slot(mut self, slot: InterruptSlot) -> Self {
        self.interrupted = Some(slot);
        self
    }

    /// This stream, reporting engine errors through `slot` (see [`Self::check_error`]).
    pub(crate) fn with_error_slot(mut self, slot: ErrorSlot) -> Self {
        self.error = Some(slot);
        self
    }

    /// Reads all the batches (once: the stream is then consumed); the
    /// import validated them.
    pub(crate) fn read_all(&self) -> PyResult<(SchemaRef, Vec<arrow_array::RecordBatch>)> {
        let reader = self
            .reader
            .lock()
            .map_err(|_| PyValueError::new_err("the Arrow stream is poisoned"))?
            .take()
            .ok_or_else(|| PyValueError::new_err("the Arrow stream was already consumed"))?;
        let batches = reader
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok((SchemaRef::clone(&self.schema), batches))
    }
}

#[pymethods]
impl ArrowStream {
    /// Imports `data`, any object with `__arrow_c_stream__` (a pyarrow
    /// `Table`/`RecordBatchReader`, a Polars or DuckDB result, …) or, for a
    /// single batch, `__arrow_c_array__`. The data is not copied; it is
    /// validated in full as it is read.
    #[staticmethod]
    pub(crate) fn from_arrow(data: &Bound<'_, PyAny>) -> PyResult<Self> {
        if data.hasattr("__arrow_c_stream__")? {
            let capsule = data.call_method0("__arrow_c_stream__")?;
            // The move out of the capsule runs in a critical section on it:
            // on the free-threaded build, two threads importing one cached
            // capsule must not both take the stream.
            let reader = with_critical_section(&capsule, || {
                let ptr = capsule_pointer(&capsule, STREAM_CAPSULE)?;
                // SAFETY: `ptr` is the pointer of a live capsule named
                // `arrow_array_stream`, which by the PyCapsule interface
                // points to an initialized `ArrowArrayStream` the consumer
                // moves out of. `capsule` stays alive (it is a local) until
                // the move is done.
                unsafe { ffi::import_stream(ptr.cast::<FFI_ArrowArrayStream>()) }
                    .map_err(|e| value_error(&e))
            })?;
            return Ok(Self::new(Box::new(reader)));
        }
        if data.hasattr("__arrow_c_array__")? {
            let pair = data.call_method0("__arrow_c_array__")?;
            let pair = pair
                .cast::<PyTuple>()
                .map_err(|_| PyTypeError::new_err("__arrow_c_array__ must return a tuple"))?;
            if pair.len() != 2 {
                return Err(PyTypeError::new_err(
                    "__arrow_c_array__ must return (schema capsule, array capsule)",
                ));
            }
            let schema_capsule = pair.get_item(0)?;
            let array_capsule = pair.get_item(1)?;
            // As for streams: the array is moved out in a critical section
            // on its capsule, so threads sharing one cached capsule take it
            // once.
            let batch = with_critical_section(&array_capsule, || {
                let schema = capsule_pointer(&schema_capsule, SCHEMA_CAPSULE)?;
                let array = capsule_pointer(&array_capsule, ARRAY_CAPSULE)?;
                // SAFETY: the pointers of live capsules named `arrow_schema`
                // and `arrow_array` (kept alive by `pair`): an initialized
                // schema, borrowed, and an initialized array the consumer
                // moves out of.
                unsafe {
                    ffi::import_array(
                        schema.cast::<FFI_ArrowSchema>(),
                        array.cast::<FFI_ArrowArray>(),
                    )
                }
                .map_err(|e| value_error(&e))
            })?;
            return Ok(Self::new(Box::new(MemoryReader::new(
                batch.schema(),
                vec![batch],
            ))));
        }
        Err(PyTypeError::new_err(format!(
            "{} does not implement the Arrow PyCapsule interface (__arrow_c_stream__ or __arrow_c_array__)",
            data.get_type().name()?
        )))
    }

    /// The schema as an `arrow_schema` capsule; does not consume the stream.
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        // As `__arrow_c_stream__`: a NUL in a field name cannot cross the C data interface.
        let safe = ffi::nul_safe_schema(&self.schema, self.placeholders.load(Ordering::Relaxed))
            .map_err(|e| crate::errors::to_py(py, &e))?;
        let schema = FFI_ArrowSchema::try_from(safe.as_deref().unwrap_or(self.schema.as_ref()))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        PyCapsule::new_with_value(py, schema, SCHEMA_CAPSULE)
    }

    /// The batches as an `arrow_array_stream` capsule. A stream can be read
    /// once: a second call raises `ValueError`.
    ///
    /// The consumer must not call the stream's callbacks from two threads at
    /// once (the C stream interface requires calls to be serialized).
    ///
    /// `requested_schema` (an `arrow_schema` capsule, owned by the caller and
    /// only read here) is honoured when its types equal the stream's; a
    /// different field count raises `ValueError`; otherwise the stream keeps
    /// its own schema, as the protocol allows.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let requested = match requested_schema {
            None => None,
            Some(obj) if obj.is_none() => None,
            Some(capsule) => {
                let ptr = capsule_pointer(capsule, SCHEMA_CAPSULE)?;
                // SAFETY: the pointer of a live `arrow_schema` capsule (the
                // caller holds it for this call); `read_schema` only borrows
                // it: the schema is converted, never moved out or released.
                let requested = unsafe { ffi::read_schema(ptr.cast::<FFI_ArrowSchema>()) }
                    .map_err(|e| PyValueError::new_err(format!("invalid requested_schema: {e}")))?;
                Some(
                    ffi::reconcile_requested(&self.schema, &requested)
                        .map_err(PyValueError::new_err)?,
                )
            }
        };
        // A NUL in a column name cannot cross the C data interface: such columns are exported under placeholder
        // names (`names` has the true ones); a NUL in a nested name is refused with a Krishiv error.
        let requested = match (
            requested,
            ffi::nul_safe_schema(&self.schema, self.placeholders.load(Ordering::Relaxed)),
        ) {
            (_, Err(e)) => return Err(crate::errors::to_py(py, &e)),
            (Some(Requested::Use(schema)), Ok(_)) => Some(Requested::Use(schema)),
            (other, Ok(safe)) => safe.map(Requested::Use).or(other),
        };
        let reader = self
            .reader
            .lock()
            .map_err(|_| PyValueError::new_err("the Arrow stream is poisoned"))?
            .take()
            .ok_or_else(|| PyValueError::new_err("the Arrow stream was already consumed"))?;
        PyCapsule::new_with_value(py, ffi::export_stream(reader, requested), STREAM_CAPSULE)
    }

    /// Raises the engine error that ended the stream, with its Spark error class
    /// (the C stream carries only an Arrow error message); does nothing if there was none.
    fn check_error(&self, py: Python<'_>) -> PyResult<()> {
        let raised = self
            .interrupted
            .as_ref()
            .and_then(|slot| slot.lock().ok()?.take());
        if let Some(err) = raised {
            // Consume the signal `rearm_interrupt` set for consumers that do not come here.
            let _ = py.check_signals();
            return Err(err);
        }
        let taken = self
            .error
            .as_ref()
            .and_then(|slot| slot.lock().ok()?.take());
        taken.map_or(Ok(()), |e| Err(crate::errors::to_py(py, &e)))
    }

    /// Lets `__arrow_c_stream__` export a column name with a NUL under a placeholder name: for a consumer that
    /// renames its columns back to [`Self::names`] (the DataFrame's own pyarrow import). Without it, such a name
    /// is refused with `KRISHIV_UNSUPPORTED_FEATURE` (Polars and DuckDB cannot rename).
    fn use_placeholder_names(&self) {
        self.placeholders.store(true, Ordering::Relaxed);
    }

    /// The top-level column names, as they are (a name with a NUL is exported under a placeholder by
    /// `__arrow_c_stream__`; a consumer that imports by pyarrow renames its columns back to these).
    fn names(&self) -> Vec<String> {
        self.schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// Whether the stream was already handed out by `__arrow_c_stream__`.
    #[getter]
    fn consumed(&self) -> bool {
        self.reader.lock().map_or(true, |r| r.is_none())
    }

    fn __repr__(&self) -> String {
        let names: Vec<&str> = self
            .schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        format!("ArrowStream(columns=[{}])", names.join(", "))
    }
}
