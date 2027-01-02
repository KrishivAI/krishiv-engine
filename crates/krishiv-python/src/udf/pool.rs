// SPDX-License-Identifier: Apache-2.0
//! The threads Python UDF calls run on (design P2-T059 §2.5, unit 2b).
//!
//! The engine's compute workers never run Python: a call is a job sent to
//! this pool. Each pool thread pins a Python thread state once, when it
//! starts (`PyGILState_Ensure`, then `PyEval_SaveThread`), so every job is a
//! cheap re-attach of that state (`Python::attach`). The pin is released on
//! the same thread only by [`Pool::stop`], which the module's `atexit` hook
//! calls before the interpreter starts finalizing; a pool still running at
//! finalization (the hook did not run, or a thread did not stop in time)
//! keeps its pins, leaked, never released after finalization began (under
//! abi3-py311 `Py_IsFinalizing` is not available, so the pin is never
//! released anywhere else).
//!
//! A panic inside a job is caught at the job boundary: it never unwinds into
//! Python or out of the thread, and the job's result channel is dropped, so
//! the caller sees the call fail.
//!
//! A stateful task runs as long as its query, so it gets a pinned thread of
//! its own ([`Pool::submit_long`]) that [`Pool::stop`] ends with the others.

use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::Shared;
use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;

/// One unit of work, run attached to Python on a pool thread.
pub(crate) type Job = Box<dyn FnOnce(Python<'_>) + Send>;

/// Ready once the pool stops: a job of [`Pool::submit_long`] waits for it next to anything else it waits for.
pub(crate) type Stopped = Shared<oneshot::Receiver<()>>;

enum Message {
    /// A job; `scalar` jobs take the pool's scalar gate, if it has one.
    Run(Job, bool),
    Stop,
}

/// A pool thread's Python thread state, kept from the thread's start to its
/// stop. Not `Send`: it is released on the thread that took it.
struct Pin {
    gil: ffi::PyGILState_STATE,
    state: *mut ffi::PyThreadState,
    _not_send: PhantomData<*mut ()>,
}

impl Pin {
    /// Pins the calling thread, which must not hold a Python thread state.
    fn new() -> Self {
        // SAFETY: called once, at the start of a pool thread that has never
        // been attached to Python; it creates and attaches this thread's
        // state. The interpreter is running: a pool starts only before the
        // exit hook (`udf::current` reads `SHUT` under the `POOL` lock the
        // hook takes), and the hook waits, detached, for its threads to pin
        // and stop. Limit (T098b M1): a thread not yet pinned when the hook's
        // 5 s deadline passes can still get here during finalization.
        let gil = unsafe { ffi::PyGILState_Ensure() };
        // SAFETY: this thread holds the state `PyGILState_Ensure` just gave
        // it; saving it detaches the thread (releasing the GIL) while keeping
        // the state, which later `Python::attach` calls on this thread reuse.
        let state = unsafe { ffi::PyEval_SaveThread() };
        Self {
            gil,
            state,
            _not_send: PhantomData,
        }
    }

    /// Releases the pin. Only from [`Pool::stop`]'s path, on the thread
    /// that pinned, before the interpreter finalizes.
    fn release(self) {
        // SAFETY: `state` is this thread's own saved state (taken in `new`
        // on this thread, which is detached now); restoring re-attaches it.
        unsafe { ffi::PyEval_RestoreThread(self.state) };
        // SAFETY: pairs the `PyGILState_Ensure` of `new` on the same thread,
        // with the thread attached (just restored).
        unsafe { ffi::PyGILState_Release(self.gil) };
    }
}

/// A fixed set of pinned threads taking jobs from one queue.
pub(crate) struct Pool {
    jobs: Sender<Message>,
    /// Taken by [`Pool::stop`].
    threads: Mutex<Vec<JoinHandle<()>>>,
    /// The process the threads run in: after `os.fork` the child's copy of
    /// this pool has no threads (review B2).
    pid: u32,
    /// Set by [`Pool::stop`] when a thread did not stop in time: it then
    /// keeps its pin instead of releasing it, because the interpreter may be
    /// finalizing by the time it gets there (review M1).
    abandoned: Arc<AtomicBool>,
    /// One relation task slot per thread (see `slots`).
    slots: Arc<super::slots::SlotHandle>,
    long: Mutex<Long>,
    stopped: Stopped,
}

/// The threads of [`Pool::submit_long`].
struct Long {
    /// Dropped by [`Pool::stop`], which makes [`Stopped`] ready; no thread starts after that.
    stop: Option<oneshot::Sender<()>>,
    threads: Vec<JoinHandle<()>>,
}

impl Pool {
    /// The relation task slots of this pool's threads.
    pub(crate) fn slots(&self) -> &Arc<super::slots::SlotHandle> {
        &self.slots
    }

    /// Starts `size` pinned threads (at least one; a pool of one gets a spare thread, but still runs
    /// one scalar UDF job at a time).
    /// Called attached or not; a new thread pins once the GIL (if any) is free.
    ///
    /// # Errors
    /// A thread that cannot be spawned (the pool started so far is stopped).
    pub(crate) fn start(size: usize) -> std::io::Result<Self> {
        let (jobs, queue) = channel::<Message>();
        let queue = Arc::new(Mutex::new(queue));
        let abandoned = Arc::new(AtomicBool::new(false));
        // A one-thread pool has no thread to keep for the scalar UDF jobs that feed a relation task (which holds
        // its thread for its whole life), so it gets one spare thread: the relation task still has its one slot,
        // and a scalar call of another query or pipeline queued behind it runs on the spare instead of waiting
        // for it. Scalar calls still run one at a time (the gate), so the configured one thread's no-overlap
        // guarantee holds.
        let scalar_gate = (size <= 1).then(|| Arc::new(Mutex::new(())));
        let spawn = if size <= 1 { 2 } else { size };
        let mut threads = Vec::with_capacity(spawn);
        for i in 0..spawn {
            let (queue, abandoned) = (Arc::clone(&queue), Arc::clone(&abandoned));
            let gate = scalar_gate.clone();
            let spawned = std::thread::Builder::new()
                .name(format!("krishiv-python-udf-{i}"))
                .spawn(move || worker(&queue, &abandoned, gate.as_deref()));
            match spawned {
                Ok(t) => threads.push(t),
                Err(e) => {
                    // The threads started wait for jobs; tell them to end.
                    for _ in &threads {
                        let _ = jobs.send(Message::Stop);
                    }
                    return Err(e);
                }
            }
        }
        let (stop, stopped) = oneshot::channel();
        Ok(Self {
            long: Mutex::new(Long {
                stop: Some(stop),
                threads: Vec::new(),
            }),
            stopped: stopped.shared(),
            jobs,
            threads: Mutex::new(threads),
            pid: std::process::id(),
            abandoned,
            slots: super::slots::SlotHandle::new(size),
        })
    }

    /// Whether this pool's threads exist in the calling process (false in a
    /// forked child).
    pub(crate) fn is_local(&self) -> bool {
        self.pid == std::process::id()
    }

    /// Queues a scalar UDF `job`: on a pool configured as one thread it waits for the other scalar jobs.
    pub(crate) fn submit_scalar(&self, job: Job) {
        let _ = self.jobs.send(Message::Run(job, true));
    }

    /// Queues `job` (a relation task: never gated). A pool that has stopped drops it (its result channel
    /// with it, so the caller sees the call fail): its threads have ended,
    /// so the queue has no receiver left.
    pub(crate) fn submit(&self, job: Job) {
        let _ = self.jobs.send(Message::Run(job, false));
    }

    /// Runs `job` on a new pinned thread of its own. The job must end soon after [`Self::stopped`] is ready.
    ///
    /// # Errors
    /// The pool has stopped, or the thread cannot be spawned; `job` is dropped.
    pub(crate) fn submit_long(&self, job: Job) -> std::io::Result<()> {
        let mut long = self.long.lock().unwrap_or_else(PoisonError::into_inner);
        if long.stop.is_none() {
            return Err(std::io::Error::other("the interpreter is exiting"));
        }
        for ended in long.threads.extract_if(.., |t| t.is_finished()) {
            let _ = ended.join();
        }
        let abandoned = Arc::clone(&self.abandoned);
        let thread = std::thread::Builder::new()
            .name("krishiv-python-stateful".to_owned())
            .spawn(move || {
                let pin = Pin::new();
                if !abandoned.load(Ordering::SeqCst) {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        Python::attach(|py| {
                            inherit_thread_hooks(py);
                            job(py);
                        });
                    }));
                }
                unpin(pin, &abandoned);
            })?;
        long.threads.push(thread);
        Ok(())
    }

    /// Ready once [`Self::stop`] was called.
    pub(crate) fn stopped(&self) -> Stopped {
        self.stopped.clone()
    }

    /// Stops every thread, which releases its pin; waits at most `limit`
    /// for them. Called detached from Python (the threads must attach to
    /// release their pins). The number of threads that did not stop in
    /// time (still inside a UDF): they are left running, their pins leaked.
    pub(crate) fn stop(&self, limit: Duration) -> usize {
        let mut threads =
            std::mem::take(&mut *self.threads.lock().unwrap_or_else(PoisonError::into_inner));
        for _ in &threads {
            let _ = self.jobs.send(Message::Stop);
        }
        {
            let mut long = self.long.lock().unwrap_or_else(PoisonError::into_inner);
            drop(long.stop.take());
            threads.append(&mut long.threads);
        }
        let deadline = Instant::now() + limit;
        let mut stuck = 0;
        for t in threads {
            while !t.is_finished() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            if t.is_finished() {
                let _ = t.join();
            } else {
                // Tell it to keep its pin; set before the next check so a
                // thread finishing now still sees it.
                self.abandoned.store(true, Ordering::SeqCst);
                if t.is_finished() {
                    let _ = t.join();
                } else {
                    stuck += 1;
                }
            }
        }
        stuck
    }
}

/// What a `threading.Thread` does as it starts (`Thread._bootstrap_inner`):
/// the trace and profile functions set with `threading.settrace` and
/// `threading.setprofile` (coverage, a debugger, a profiler) are installed on
/// this thread too, so UDF code is traced as code on any Python thread is.
/// The pinned thread state keeps them for later calls, until a trace function
/// raises (CPython then turns tracing off on that thread, which lives as long
/// as the pool). Only hooks set before the pool starts reach it (on 3.12+
/// `threading.settrace_all_threads` also reaches running threads). Nothing is
/// set when none is; a failure leaves the thread untraced.
fn inherit_thread_hooks(py: Python<'_>) {
    let install = || -> PyResult<()> {
        let threading = py.import(intern!(py, "threading"))?;
        let sys = py.import(intern!(py, "sys"))?;
        for (get, set) in [("gettrace", "settrace"), ("getprofile", "setprofile")] {
            let hook = threading.call_method0(get)?;
            if !hook.is_none() {
                sys.call_method1(set, (hook,))?;
            }
        }
        Ok(())
    };
    // A failure is the thread left untraced: never a failed pool.
    let _ = install();
}

/// A pool thread: pins, runs jobs until told to stop, releases the pin.
fn worker(queue: &Mutex<Receiver<Message>>, abandoned: &AtomicBool, gate: Option<&Mutex<()>>) {
    let pin = Pin::new();
    Python::attach(inherit_thread_hooks);
    loop {
        let next = queue.lock().unwrap_or_else(PoisonError::into_inner).recv();
        match next {
            // Past the exit deadline no job starts: the interpreter may be
            // finalizing (T098b I2); dropping it fails its call.
            Ok(Message::Run(..)) if abandoned.load(Ordering::SeqCst) => break,
            Ok(Message::Run(job, scalar)) => {
                // Taken detached from Python: a waiter that held the GIL would block the job it waits for.
                let _turn = gate
                    .filter(|_| scalar)
                    .map(|g| g.lock().unwrap_or_else(PoisonError::into_inner));
                // The wait above can outlast the exit deadline: check again so no job
                // starts once the interpreter may be finalizing (T098b I2).
                if abandoned.load(Ordering::SeqCst) {
                    break;
                }
                // A panicking job is contained: the thread keeps serving.
                let _ = catch_unwind(AssertUnwindSafe(|| Python::attach(job)));
            }
            Ok(Message::Stop) | Err(_) => break,
        }
    }
    unpin(pin, abandoned);
}

/// Releases the pin of an ending thread, unless the exit hook gave up waiting for it.
fn unpin(pin: Pin, abandoned: &AtomicBool) {
    if abandoned.load(Ordering::SeqCst) {
        // Past the exit deadline the interpreter may be finalizing: keep the
        // thread state (leaked) rather than touch it. A thread that read the
        // flag just before it was set can still release after finalization
        // began: the window is the release's two calls (review M1, narrowed).
        let _kept = std::mem::ManuallyDrop::new(pin);
    } else {
        pin.release();
    }
}
