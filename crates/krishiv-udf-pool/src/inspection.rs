// SPDX-License-Identifier: Apache-2.0
//! The interpreters' startup inspection, run on a thread of its own so that a server listens before it ends
//! (an interpreter with `pyspark`, `pyarrow` and `pandas` takes about two seconds to import them). The first
//! worker start, and every caller of [`crate::Pool::interpreters`] or [`crate::Pool::refusal`], waits for it.
//! The pool's drop stops it and waits for its thread, so no inspection process outlives the pool (its
//! timeout is kept by that thread, which ends with the process). A path that skips drops skips this too:
//! the server's second SIGTERM or SIGINT exits at once (`std::process::exit(130)` in `krishiv-cli`'s signal
//! watcher), and so does SIGKILL, so an inspection still running then outlives the server until its own
//! timeout ends it.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivPythonWorkerModuleMissing, KrishivPythonWorkerUnavailable,
};

use crate::interpreter::Interpreter;

/// What the inspection found: the usable interpreters and, when the pool cannot run workers at all, why.
#[derive(Debug)]
pub(crate) struct Inspected {
    /// The usable interpreters, in the listed order.
    pub(crate) interpreters: Vec<Interpreter>,
    /// Why every call is refused: no usable interpreter, else the sandbox the kernel cannot enforce.
    pub(crate) refusal: Option<KrishivError>,
    /// Each listed interpreter not used, with its path and why: for the operator only (a client is never
    /// told a path), whatever class `refusal` has.
    pub(crate) rejected: Vec<String>,
}

/// The inspection of one pool: set once by its thread, read by everyone after.
#[derive(Debug, Default)]
pub(crate) struct Inspection {
    done: OnceLock<Inspected>,
    lock: Mutex<()>,
    ready: Condvar,
    /// Set by [`Inspection::stop`]: the running inspection kills its process and the rest are skipped.
    stop: Arc<AtomicBool>,
    /// The inspection's thread, joined by [`Inspection::stop`].
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// How often a cancellable wait looks at its cancel flag.
const POLL: Duration = Duration::from_millis(100);

impl Inspection {
    /// Starts inspecting `executables` on a thread of its own. `sandbox_refusal` is the pool's refusal when
    /// the interpreters are fine: no usable interpreter is the first reason given.
    ///
    /// # Errors
    /// When the thread cannot be started.
    pub(crate) fn start(
        executables: Vec<String>,
        sandbox_refusal: Option<KrishivError>,
    ) -> Result<Arc<Self>, KrishivError> {
        Self::start_with(sandbox_refusal, move |stop| {
            executables
                .iter()
                .map(|exe| Interpreter::inspect_until(exe, stop))
                .collect()
        })
    }

    /// [`Inspection::start`] with the inspection itself given (`inspect` returns one result per listed
    /// interpreter, in order, and ends early once its flag is set; tests give a slow or a failing one).
    pub(crate) fn start_with(
        sandbox_refusal: Option<KrishivError>,
        inspect: impl FnOnce(&AtomicBool) -> Vec<Result<Interpreter, String>> + Send + 'static,
    ) -> Result<Arc<Self>, KrishivError> {
        let this = Arc::new(Self::default());
        let mine = Arc::clone(&this);
        let stop = Arc::clone(&this.stop);
        let thread = std::thread::Builder::new()
            .name("krishiv-udf-inspection".to_owned())
            .spawn(move || {
                // Set even if the inspection panics, so no waiter waits for ever.
                let _unfinished = Unfinished(&mine);
                mine.finish(conclude(inspect(&stop), sandbox_refusal));
            })
            .map_err(|e| {
                internal(format!(
                    "cannot start the Python interpreter inspection: {e}"
                ))
            })?;
        *this.thread.lock().unwrap_or_else(PoisonError::into_inner) = Some(thread);
        Ok(this)
    }

    /// Stops the inspection, if it still runs, and waits for its thread: its process group is killed within
    /// about 10 ms. Waiters then get a refusal (every interpreter failed as stopped).
    pub(crate) fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        let thread = self
            .thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(thread) = thread {
            // A panic in it already set the result (`Unfinished`); nothing more to do with it.
            let _ = thread.join();
        }
    }

    /// The result, if the inspection has ended.
    pub(crate) fn get(&self) -> Option<&Inspected> {
        self.done.get()
    }

    /// The result, waiting for the inspection to end.
    pub(crate) fn wait(&self) -> &Inspected {
        // `wait_until` returns `None` only when cancelled, which this never is: one pass. The loop avoids an
        // `expect` in library code.
        loop {
            if let Some(found) = self.wait_until(&|| false) {
                return found;
            }
        }
    }

    /// The result, waiting for the inspection to end; `None` once `cancelled` says so (looked at every
    /// 100 ms).
    pub(crate) fn wait_until(&self, cancelled: &dyn Fn() -> bool) -> Option<&Inspected> {
        let mut held = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(found) = self.done.get() {
                return Some(found);
            }
            if cancelled() {
                return None;
            }
            held = self
                .ready
                .wait_timeout(held, POLL)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    fn finish(&self, found: Inspected) {
        let _held = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        // Only the inspection's thread sets it, once.
        let _ = self.done.set(found);
        self.ready.notify_all();
    }
}

/// Ends the inspection with an internal error when its thread unwinds before it gave a result; does nothing
/// once a result is set.
struct Unfinished<'a>(&'a Inspection);

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if self.0.done.get().is_some() {
            return;
        }
        self.0.finish(Inspected {
            interpreters: Vec::new(),
            refusal: Some(internal(
                "the Python interpreter inspection ended without a result".to_owned(),
            )),
            rejected: Vec::new(),
        });
    }
}

/// The usable interpreters of `results` and the pool's refusal; logs each interpreter not used.
fn conclude(
    results: Vec<Result<Interpreter, String>>,
    sandbox_refusal: Option<KrishivError>,
) -> Inspected {
    let mut interpreters = Vec::new();
    let mut rejected = Vec::new();
    let mut missing = BTreeSet::new();
    for result in results {
        match result {
            Ok(i) => match i.unusable_reason() {
                None => {
                    if let Some(why) = i.old_pyarrow_warning() {
                        tracing::warn!("Python UDF worker interpreter: {why}");
                    }
                    interpreters.push(i);
                }
                Some(why) => {
                    missing.extend(i.missing_modules());
                    rejected.push(why);
                }
            },
            Err(why) => rejected.push(why),
        }
    }
    for why in &rejected {
        tracing::warn!("Python UDF worker interpreter not used: {why}");
    }
    let refusal = interpreters
        .is_empty()
        .then(|| no_interpreter(&missing, &rejected))
        .or(sandbox_refusal);
    if let Some(refusal) = &refusal {
        tracing::warn!("Python UDFs are refused: {refusal}");
    }
    Inspected {
        interpreters,
        refusal,
        rejected,
    }
}

/// The refusal when no listed interpreter is usable. A client is told the modules that are missing (never a
/// path: the log has those); with no interpreter that ran, it is an internal error.
fn no_interpreter(missing: &BTreeSet<&str>, rejected: &[String]) -> KrishivError {
    if !missing.is_empty() {
        let modules: Vec<&str> = missing.iter().copied().collect();
        return KrishivPythonWorkerModuleMissing {
            modules: modules.join(" and "),
        }
        .into();
    }
    KrishivPythonWorkerUnavailable {
        reason: if rejected.is_empty() {
            "none listed".to_owned()
        } else {
            rejected.join("; ")
        },
    }
    .into()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use krishiv_common::error::ErrorClass;

    use super::*;

    fn sandbox() -> KrishivError {
        internal("sandbox".to_owned())
    }

    #[test]
    fn the_start_returns_before_the_inspection_ends() {
        let (release, hold) = mpsc::channel::<()>();
        let inspection = Inspection::start_with(None, move |_| {
            let _ = hold.recv();
            vec![Err("slow".to_owned())]
        })
        .expect("start");
        assert!(
            inspection.get().is_none(),
            "the inspection waited for nothing"
        );
        let stop = AtomicBool::new(false);
        stop.store(true, Ordering::SeqCst);
        assert!(
            inspection
                .wait_until(&|| stop.load(Ordering::SeqCst))
                .is_none(),
            "a cancelled wait still waited"
        );
        release.send(()).expect("release");
        let found = inspection.wait();
        assert!(found.interpreters.is_empty());
        let why = found.refusal.as_ref().expect("refused").to_string();
        assert!(why.contains("slow"), "{why}");
    }

    #[test]
    fn no_interpreter_is_the_first_reason_then_the_sandbox() {
        let none = Inspection::start_with(Some(sandbox()), |_| Vec::new()).expect("start");
        let why = none.wait().refusal.as_ref().expect("refused").to_string();
        assert!(why.contains("none listed"), "{why}");

        let failed = Inspection::start_with(Some(sandbox()), |_| vec![Err("gone".to_owned())])
            .expect("start");
        let why = failed.wait().refusal.as_ref().expect("refused").to_string();
        assert!(why.contains("gone") && !why.contains("sandbox"), "{why}");
    }

    /// Triage 2026-12-11 row 6: the default `python3` without PySpark was an `INTERNAL_ERROR`, so a Connect
    /// client saw only `*********(redacted)`. The client gets the fix, not the server's paths.
    #[test]
    fn no_usable_interpreter_names_the_fix_to_the_client_without_the_servers_paths() {
        let path = "/srv/secret-layout/bin/python3";
        let found = Inspection::start_with(None, move |_| {
            vec![Err(format!("{path}: missing pyspark and pyarrow"))]
        })
        .expect("start");
        let refusal = found.wait().refusal.clone().expect("refused");
        assert_eq!(
            refusal.error_class(),
            krishiv_common::error::ErrorClass::KrishivPythonWorkerUnavailable
        );
        assert!(refusal.to_string().contains(path), "{refusal}");
        let client = refusal.for_client();
        let shown = client.error().to_string();
        assert!(
            shown.contains("krishiv.python.worker.executables"),
            "{shown}"
        );
        assert!(shown.contains("pyspark-client"), "{shown}");
        assert!(!shown.contains("secret-layout"), "{shown}");
    }

    #[test]
    fn missing_modules_are_named_to_the_client_without_a_path() {
        let record = serde_json::json!({"version": [3, 12, 1], "pandas": "2.3.0"});
        let bare = Interpreter::from_record("/srv/secret/python3".into(), &record).expect("record");
        let found = conclude(
            vec![Err("/srv/gone: cannot run it".to_owned()), Ok(bare)],
            None,
        );
        // The operator still gets each interpreter's path and reason, whatever class the client is told.
        assert_eq!(found.rejected.len(), 2, "{:?}", found.rejected);
        assert!(
            found.rejected[0].starts_with("/srv/gone: "),
            "{:?}",
            found.rejected
        );
        assert!(
            found.rejected[1].starts_with("/srv/secret/python3: missing pyspark and pyarrow"),
            "{:?}",
            found.rejected
        );
        let refusal = found.refusal.expect("refused");
        assert_eq!(
            refusal.error_class(),
            ErrorClass::KrishivPythonWorkerModuleMissing
        );
        let sent = refusal.for_client_with_id("id").to_string();
        assert!(sent.contains("has pyarrow and pyspark installed"), "{sent}");
        assert!(!sent.contains("/srv"), "{sent}");
    }

    #[test]
    fn a_panicking_inspection_refuses_rather_than_hangs() {
        let inspection = Inspection::start_with(None, |_| -> Vec<Result<Interpreter, String>> {
            panic!("inspection broke")
        })
        .expect("start");
        let why = inspection
            .wait()
            .refusal
            .as_ref()
            .expect("refused")
            .to_string();
        assert!(why.contains("without a result"), "{why}");
    }
}
