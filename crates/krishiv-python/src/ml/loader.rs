// SPDX-License-Identifier: Apache-2.0
//! `MlLoader`: one rank's batches of a loader plan, with its position.

use std::ffi::CStr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::ArrayRef;
use krishiv_common::error::{KrishivError, KrishivMlLoaderInvalidState};
use krishiv_exec::loader::{
    EpochOrder, LoaderPosition, LoaderState, MemoryBound, RankLoader, RankShape, Step, Steps,
    bind_units,
};
use krishiv_session::{LoaderFrame, Session};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyType};

use super::plan::{PyMlLoaderPlan, open_frame, sizes, threads_of, unit_rows};
use super::relation::unsupported;
use super::tensor::{DLManagedTensor, Tensor, invalid, tensor_bytes};
use crate::errors::{block_on, to_py};
use crate::session::PySession;
use crate::udf::runtime::to_pyarrow;

type Result<T> = std::result::Result<T, KrishivError>;

/// The name of a DLPack capsule nobody has taken yet.
const DLTENSOR: &CStr = c"dltensor";

/// Which rank this loader serves and how the machine is shared.
#[derive(Debug, Clone, Copy)]
struct Place {
    rank: u32,
    ranks: u32,
    prefetch: u32,
    decode_threads: Option<u32>,
    local_world_size: Option<u32>,
}

/// The files of an epoch, checked and bound.
#[derive(Debug)]
struct Open {
    loader: RankLoader,
    rows: Vec<u64>,
}

struct State {
    position: LoaderPosition,
    open: Open,
    /// The iteration in progress; taken out while a batch is awaited.
    running: Option<Steps>,
    /// Counts iterations: only the newest one may take batches.
    generation: u64,
}

/// One rank's loader.
#[pyclass(name = "MlLoader", module = "krishiv._native", frozen)]
pub(crate) struct PyMlLoader {
    plan: Py<PyMlLoaderPlan>,
    session: Py<PySession>,
    place: Place,
    process: u32,
    state: Mutex<State>,
}

impl std::fmt::Debug for PyMlLoader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PyMlLoader")
            .field("place", &self.place)
            .field("process", &self.process)
            .finish_non_exhaustive()
    }
}

/// One column of a batch, ready to hand to Python.
enum Column {
    Tensor(Tensor),
    Arrow(ArrayRef),
}

#[pymethods]
impl PyMlLoader {
    /// Opens the plan for one rank; returns the loader and the warnings to
    /// show.
    #[staticmethod]
    #[pyo3(signature = (plan, session, *, rank, ranks, prefetch_batches, decode_threads,
        local_world_size))]
    #[expect(
        clippy::too_many_arguments,
        reason = "the keyword arguments of a Python function"
    )]
    fn open(
        py: Python<'_>,
        plan: Py<PyMlLoaderPlan>,
        session: Py<PySession>,
        rank: u32,
        ranks: u32,
        prefetch_batches: u32,
        decode_threads: Option<u32>,
        local_world_size: Option<u32>,
    ) -> PyResult<(Self, Vec<String>)> {
        let place = Place {
            rank,
            ranks,
            prefetch: prefetch_batches,
            decode_threads,
            local_world_size,
        };
        check_place(&place).map_err(|e| to_py(py, &e))?;
        let (open, warnings) =
            block_on(py, open_units(session.get().session(), plan.get(), place))?;
        let state = Mutex::new(State {
            position: LoaderPosition::new(plan.get().plan.plan_hash.clone()),
            open,
            running: None,
            generation: 0,
        });
        let loader = Self {
            plan,
            session,
            place,
            process: std::process::id(),
            state,
        };
        Ok((loader, warnings))
    }

    /// Starts an iteration over the current epoch and returns its number,
    /// which `next_batch` takes. An older iteration ends.
    fn begin(&self, py: Python<'_>) -> PyResult<u64> {
        self.begin_epoch().map_err(|e| to_py(py, &e))
    }

    /// The next batch of iteration `generation` as a dict of column name to
    /// `dltensor` capsule (or pyarrow array), or `None` after the last one.
    fn next_batch<'py>(
        &self,
        py: Python<'py>,
        generation: u64,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        let mut steps = self.take_steps(generation).map_err(|e| to_py(py, &e))?;
        let keep = &self.plan.get().plan.keep_arrow;
        // An error or an interrupt drops `steps`, which ends the iteration.
        let session = self.session.get().session();
        let columns = block_on(py, async {
            session.check_loader_read()?;
            let step = steps.next().await?;
            // The session may have closed or been drained while this batch was waited for.
            session.check_loader_read()?;
            match step {
                Some(step) => columns_of(step, keep).map(Some),
                None => Ok(None),
            }
        })?;
        let Some(columns) = columns else {
            return Ok(None);
        };
        let batch = PyDict::new(py);
        for (name, column) in columns {
            let value = match column {
                Column::Tensor(tensor) => capsule(py, tensor)?,
                Column::Arrow(array) => {
                    to_pyarrow(py, pyarrow_array(py)?, &array).map_err(|e| to_py(py, &e))?
                }
            };
            batch.set_item(name, value)?;
        }
        let mut state = self.lock();
        if state.generation != generation {
            return Err(to_py(py, &superseded()));
        }
        state.position.advance();
        state.running = Some(steps);
        Ok(Some(batch))
    }

    /// Goes to `epoch`: checks the plan, the user's rights and the files
    /// again; returns the warnings to show.
    fn set_epoch(&self, py: Python<'_>, epoch: u64) -> PyResult<Vec<String>> {
        self.check_process().map_err(|e| to_py(py, &e))?;
        let (open, warnings) = block_on(
            py,
            open_units(self.session.get().session(), self.plan.get(), self.place),
        )?;
        let mut state = self.lock();
        state.position.set_epoch(epoch);
        state.open = open;
        state.running = None;
        state.generation += 1;
        Ok(warnings)
    }

    /// The position as JSON text; the same on every rank.
    fn state_dict(&self) -> String {
        self.lock().position.state().to_json().to_string()
    }

    /// Goes to a position saved by `state_dict`.
    fn load_state_dict(&self, py: Python<'_>, text: &str) -> PyResult<()> {
        let load = || {
            let value: serde_json::Value = serde_json::from_str(text).map_err(|e| {
                KrishivError::from(KrishivMlLoaderInvalidState {
                    reason: e.to_string(),
                })
            })?;
            let mut state = self.lock();
            state.position.load(&LoaderState::from_json(&value)?)?;
            state.running = None;
            state.generation += 1;
            Ok(())
        };
        load().map_err(|e: KrishivError| to_py(py, &e))
    }

    /// Steps of the current epoch.
    #[getter]
    fn steps(&self, py: Python<'_>) -> PyResult<u64> {
        let state = self.lock();
        self.order(&state)
            .map(|o| o.steps())
            .map_err(|e| to_py(py, &e))
    }
}

impl PyMlLoader {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Every update leaves the state whole, so a panic elsewhere does not
        // spoil it.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The engine's threads do not survive a fork.
    fn check_process(&self) -> Result<()> {
        if std::process::id() == self.process {
            return Ok(());
        }
        Err(unsupported(
            "using a krishiv.ml dataset in a forked process: create it in the process that \
             iterates it, and use num_workers=0",
        ))
    }

    fn order(&self, state: &State) -> Result<EpochOrder> {
        let settings = &self.plan.get().plan.order;
        EpochOrder::new(&state.open.rows, settings, state.position.epoch())
    }

    fn begin_epoch(&self) -> Result<u64> {
        self.check_process()?;
        let mut state = self.lock();
        let order = Arc::new(self.order(&state)?);
        let first = state.position.begin(order.steps())?;
        state.running = Some(state.open.loader.steps(order, first));
        state.generation += 1;
        Ok(state.generation)
    }

    fn take_steps(&self, generation: u64) -> Result<Steps> {
        self.check_process()?;
        let mut state = self.lock();
        if state.generation != generation {
            return Err(superseded());
        }
        state.running.take().ok_or_else(|| {
            KrishivMlLoaderInvalidState {
                reason: "this iteration has ended; iterate the dataset again".to_owned(),
            }
            .into()
        })
    }
}

fn superseded() -> KrishivError {
    KrishivMlLoaderInvalidState {
        reason: "another iteration, set_epoch or load_state_dict ended this iteration".to_owned(),
    }
    .into()
}

fn check_place(place: &Place) -> Result<()> {
    let zero = "it must be at least 1";
    if place.ranks == 0 {
        return Err(invalid("ranks", zero.to_owned()));
    }
    if place.rank >= place.ranks {
        return Err(invalid(
            "rank",
            format!("rank {} is not below the {} ranks", place.rank, place.ranks),
        ));
    }
    if place.prefetch == 0 {
        return Err(invalid("prefetch_batches", zero.to_owned()));
    }
    if place.decode_threads == Some(0) {
        return Err(invalid("decode_threads", zero.to_owned()));
    }
    if place.local_world_size == Some(0) {
        return Err(invalid("LOCAL_WORLD_SIZE", zero.to_owned()));
    }
    Ok(())
}

/// Checks the plan against the session and the files, and fits it into the
/// memory limit.
async fn open_units(
    session: &Session,
    plan: &PyMlLoaderPlan,
    place: Place,
) -> Result<(Open, Vec<String>)> {
    let frame = open_frame(session, plan).await?;
    let (units, new_files) = bind_units(&plan.plan.units, frame.files())?;
    let mut warnings = Vec::new();
    if new_files > 0 {
        warnings.push(format!(
            "{new_files} files were added to {} after the loader plan was made; they are not \
             read. Make a new plan to include them",
            plan.plan.table
        ));
    }
    let executor = frame.executor();
    let local = place.local_world_size.unwrap_or(1);
    let mut shape = RankShape {
        ranks: place.ranks,
        decode_threads: place
            .decode_threads
            .unwrap_or_else(|| threads_of(executor.parallelism(), local)),
        prefetch_batches: place.prefetch,
    };
    let order = &plan.plan.order;
    if let Some(limit) = rank_limit(&frame, &place)? {
        let (threads, _) = MemoryBound::fit(&sizes(&units), order, &shape, limit)?;
        shape.decode_threads = threads;
    }
    let rows = unit_rows(&units);
    let loader = RankLoader::new(
        units,
        order.lanes,
        place.rank,
        shape,
        frame.reader(),
        executor,
        frame.pool(),
    )?;
    Ok((Open { loader, rows }, warnings))
}

/// The memory one rank may use; `None` without a limit.
fn rank_limit(frame: &LoaderFrame, place: &Place) -> Result<Option<u64>> {
    let (limit, set_by_user) = frame.memory_limit();
    match (limit, set_by_user, place.local_world_size) {
        (Some(limit), false, Some(local)) => Ok(Some(limit / u64::from(local))),
        (Some(_), false, None) if place.ranks > 1 => Err(invalid(
            "krishiv.memory.limit",
            "with several ranks, set it to the memory of one rank, or start the ranks with \
             torchrun, which sets LOCAL_WORLD_SIZE: the default is the whole machine's memory"
                .to_owned(),
        )),
        (limit, _, _) => Ok(limit),
    }
}

/// Copies a step's columns out of the engine's memory; the step's reservation
/// covers both until the copy is done.
fn columns_of(step: Step, keep_arrow: &[String]) -> Result<Vec<(String, Column)>> {
    let Step {
        batch,
        mut reservation,
        ..
    } = step;
    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let name = field.name();
        let value = if keep_arrow.contains(name) {
            Column::Arrow(Arc::clone(column))
        } else {
            reservation.try_grow(tensor_bytes(column))?;
            Column::Tensor(Tensor::copy(name, column)?)
        };
        columns.push((name.clone(), value));
    }
    Ok(columns)
}

/// `pyarrow.Array`, imported once.
fn pyarrow_array(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static ARRAY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    ARRAY.import(py, "pyarrow", "Array")
}

/// Wraps `tensor` in the capsule `torch.utils.dlpack.from_dlpack` takes.
fn capsule(py: Python<'_>, tensor: Tensor) -> PyResult<Bound<'_, PyAny>> {
    let managed = tensor.into_managed();
    // SAFETY: the GIL is held; `managed` is a valid, uniquely owned pointer and
    // the name is a static C string, as `PyCapsule_New` requires.
    let object =
        unsafe { pyo3::ffi::PyCapsule_New(managed.cast(), DLTENSOR.as_ptr(), Some(drop_capsule)) };
    if object.is_null() {
        // SAFETY: no capsule was made, so `managed` is still ours and unused.
        unsafe { delete(managed) };
        return Err(PyErr::fetch(py));
    }
    // SAFETY: `PyCapsule_New` returned a new, non-null reference that we own.
    Ok(unsafe { Bound::from_owned_ptr(py, object) })
}

/// Calls the tensor's own deleter.
///
/// # Safety
/// `managed` comes from `Tensor::into_managed` and is not used again.
unsafe fn delete(managed: *mut DLManagedTensor) {
    // SAFETY: valid by the caller's promise.
    if let Some(deleter) = unsafe { (*managed).deleter } {
        // SAFETY: the deleter is called once, on the pointer it belongs to.
        unsafe { deleter(managed) };
    }
}

/// Frees a tensor no consumer took. A consumer renames the capsule to
/// `used_dltensor` and calls the deleter itself.
unsafe extern "C" fn drop_capsule(object: *mut pyo3::ffi::PyObject) {
    // SAFETY: Python calls this with the GIL and the capsule being destroyed;
    // the pointer is read only when the name still says nobody took it, and it
    // was put there by `capsule`.
    unsafe {
        if pyo3::ffi::PyCapsule_IsValid(object, DLTENSOR.as_ptr()) == 1 {
            let managed = pyo3::ffi::PyCapsule_GetPointer(object, DLTENSOR.as_ptr());
            delete(managed.cast());
        }
    }
}
