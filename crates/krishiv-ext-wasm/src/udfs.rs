// SPDX-License-Identifier: Apache-2.0
//! A session's WebAssembly functions and their calls.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::DataType;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivUdfNotAvailable, OperationCanceled};
use krishiv_exec::Result;
use krishiv_exec::python_eval::{PreparedUdf, UdfCallSpec, UdfRuntime};
use krishiv_memory::Reservation;
use sha2::{Digest, Sha256};
use wasmtime::Module;

use crate::guest::{Account, Call, Guest, Setup, Stop};
use crate::host::{WasmHost, Work};
use crate::{data, failed};

/// A function to load.
#[derive(Debug, Clone)]
pub struct Registration<'a> {
    /// The module's bytes (binary, not text).
    pub wasm: &'a [u8],
    /// What the module's `init` gets once per instance: a script engine's source, for example.
    pub setup: Option<&'a [u8]>,
    /// Whether the same arguments always give the same result. Such a function sees no clock.
    pub deterministic: bool,
    /// Bytes of linear memory an instance may have.
    pub memory: usize,
    /// Wall time one batch may take, the instance's start included.
    pub batch_time: Duration,
}

impl<'a> Registration<'a> {
    /// `wasm` as a deterministic function without setup, with 64 MiB and 30 s a batch.
    #[must_use]
    pub fn new(wasm: &'a [u8]) -> Self {
        Self {
            wasm,
            setup: None,
            deterministic: true,
            memory: 64 << 20,
            batch_time: Duration::from_secs(30),
        }
    }

    /// The SHA-256 of what decides the function's results: module, setup and the deterministic mark.
    fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"krishiv-wasm-udf-1");
        hash.update([u8::from(self.deterministic), u8::from(self.setup.is_some())]);
        // The length keeps module and setup apart.
        hash.update((self.wasm.len() as u64).to_le_bytes());
        hash.update(self.wasm);
        hash.update(self.setup.unwrap_or_default());
        hash.finalize().into()
    }
}

/// A registered function.
struct Function {
    module: Arc<Module>,
    digest: [u8; 32],
    setup: Option<Vec<u8>>,
    deterministic: bool,
    memory: usize,
    batch_time: Duration,
}

impl Function {
    /// A new instance, after `init`.
    fn start(&self, name: &str, account: &Account, cancelled: &Arc<AtomicBool>) -> Result<Guest> {
        let setup = Setup {
            memory: self.memory,
            deterministic: self.deterministic,
            payload: self.setup.as_deref(),
            account,
        };
        let call = Call {
            time: self.batch_time,
            cancelled,
        };
        Guest::new(&self.module, &setup, &call).map_err(|stop| stopped(name, stop))
    }

    /// Runs one batch on `guest`, which starts here when there is none.
    fn call(
        &self,
        name: &str,
        return_arrow: &DataType,
        account: &Account,
        guest: &mut Option<Guest>,
        args: &RecordBatch,
        cancelled: &Arc<AtomicBool>,
    ) -> Result<ArrayRef> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(stopped(name, Stop::Cancelled));
        }
        let rows = args.num_rows();
        let args = data::encode(args).map_err(|e| failed(name, e))?;
        let guest = match guest {
            Some(guest) => guest,
            None => guest.insert(self.start(name, account, cancelled)?),
        };
        let call = Call {
            time: self.batch_time,
            cancelled,
        };
        let bytes = guest
            .call(&args, &call)
            .map_err(|stop| stopped(name, stop))?;
        data::decode(bytes, return_arrow, rows)
            .map_err(|e| failed(name, format!("an invalid result: {e}")))
    }
}

/// The error of a stopped guest.
fn stopped(name: &str, stop: Stop) -> KrishivError {
    match stop {
        Stop::Cancelled => OperationCanceled {}.into(),
        Stop::Memory(e) => KrishivError::from(e),
        Stop::Failed(reason) => failed(name, reason),
    }
}

/// A compiled function whose instance started once without a failure ([`WasmHost::load`]).
#[derive(Clone)]
pub struct WasmFunction(Arc<Function>);

impl WasmFunction {
    /// What a plan names the function by, with its name and version.
    #[must_use]
    pub fn digest(&self) -> [u8; 32] {
        self.0.digest
    }
}

impl fmt::Debug for WasmFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasmFunction").finish_non_exhaustive()
    }
}

/// Work outside a query: runs `f` once, on a host thread.
struct Once<F>(Mutex<Option<F>>);

impl<F: FnOnce() + Send> Work for Once<F> {
    fn step(&self) -> bool {
        let f = lock(&self.0).take();
        if let Some(f) = f {
            f();
        }
        false
    }
}

impl WasmHost {
    /// Compiles `udf` and starts one instance, `init` included, so that a broken function is known
    /// before it is registered. Dropping the future stops the instance.
    ///
    /// # Errors
    /// `FAILED_EXECUTE_UDF` for a module that is too large or invalid, imports something or lacks
    /// an export, and for an instance that does not start.
    pub fn load(
        &self,
        name: &str,
        udf: &Registration<'_>,
    ) -> BoxFuture<'static, Result<WasmFunction>> {
        let (host, guest) = (self.clone(), name.to_owned());
        let (wasm, setup, digest) = (
            udf.wasm.to_vec(),
            udf.setup.map(<[u8]>::to_vec),
            udf.digest(),
        );
        let (deterministic, memory, batch_time) = (udf.deterministic, udf.memory, udf.batch_time);
        self.once(name, move |cancelled| {
            let module = host.compile(&wasm).map_err(|e| failed(&guest, e))?;
            if setup.is_some() && module.get_export("init").is_none() {
                return Err(failed(
                    &guest,
                    "the module exports no function init(i32) -> i32",
                ));
            }
            let function = Function {
                module,
                digest,
                setup,
                deterministic,
                memory,
                batch_time,
            };
            function.start(&guest, &Account::default(), cancelled)?;
            Ok(WasmFunction(Arc::new(function)))
        })
    }

    /// Calls `function` once outside any query: one new instance, one batch, a column of
    /// `return_arrow`. Its memory is limited but charged to no query. Dropping the future stops it.
    ///
    /// # Errors
    /// `FAILED_EXECUTE_UDF` when the guest fails, breaks a limit or returns something invalid.
    pub fn call_once(
        &self,
        name: &str,
        function: &WasmFunction,
        args: RecordBatch,
        return_arrow: DataType,
    ) -> BoxFuture<'static, Result<ArrayRef>> {
        let (function, guest) = (Arc::clone(&function.0), name.to_owned());
        self.once(name, move |cancelled| {
            let account = Account::default();
            function.call(&guest, &return_arrow, &account, &mut None, &args, cancelled)
        })
    }

    /// Runs `f` on a host thread; its argument is set when the future is dropped.
    fn once<T: Send + 'static>(
        &self,
        name: &str,
        f: impl FnOnce(&Arc<AtomicBool>) -> Result<T> + Send + 'static,
    ) -> BoxFuture<'static, Result<T>> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = CancelOnDrop(Arc::clone(&cancelled));
        let (reply, result) = oneshot::channel();
        let guest = name.to_owned();
        let work = Once(Mutex::new(Some(move || {
            let result = catch_unwind(AssertUnwindSafe(|| f(&cancelled)))
                .unwrap_or_else(|_| Err(failed(&guest, "the host failed")));
            // A dropped receiver is a cancelled call.
            let _ = reply.send(result);
        })));
        if let Err(e) = self.submit(Arc::new(work)) {
            let e = failed(name, format!("no host thread: {e}"));
            return Box::pin(std::future::ready(Err(e)));
        }
        Box::pin(async move {
            let _guard = guard;
            result
                .await
                .unwrap_or_else(|_| Err(OperationCanceled {}.into()))
        })
    }
}

/// The WebAssembly functions of one session, by lower-case name and version.
pub struct WasmUdfs {
    host: WasmHost,
    functions: RwLock<HashMap<(String, u32), Arc<Function>>>,
}

impl fmt::Debug for WasmUdfs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasmUdfs")
            .field("host", &self.host)
            .finish_non_exhaustive()
    }
}

impl WasmUdfs {
    /// No functions yet, to run on `host`.
    #[must_use]
    pub fn new(host: WasmHost) -> Self {
        Self {
            host,
            functions: RwLock::default(),
        }
    }

    /// The host the functions run on.
    #[must_use]
    pub fn host(&self) -> &WasmHost {
        &self.host
    }

    /// Makes `function` version `version` of `name`.
    pub fn register(&self, name: &str, version: u32, function: WasmFunction) {
        self.functions
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((name.to_lowercase(), version), function.0);
    }
}

impl UdfRuntime for WasmUdfs {
    fn prepare(&self, spec: &UdfCallSpec) -> Result<Arc<dyn PreparedUdf>> {
        let function = self
            .functions
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(spec.name.to_lowercase(), spec.version))
            // Another digest is another function that took the name.
            .filter(|f| spec.digest == Some(f.digest))
            .cloned()
            .ok_or_else(|| {
                KrishivError::from(KrishivUdfNotAvailable {
                    name: spec.name.clone(),
                    version: spec.version.to_string(),
                })
            })?;
        Ok(Arc::new(Prepared {
            host: self.host.clone(),
            udf: Arc::new(Udf {
                spec: spec.clone(),
                function,
                account: Account::default(),
                state: Mutex::default(),
                guest: Mutex::default(),
            }),
        }))
    }
}

struct Job {
    args: RecordBatch,
    cancelled: Arc<AtomicBool>,
    reply: oneshot::Sender<Result<ArrayRef>>,
}

#[derive(Default)]
struct Jobs {
    queue: VecDeque<Job>,
    /// Whether the host has the UDF in its queue or runs it.
    scheduled: bool,
    /// No call follows: the instance goes after the last one.
    finished: bool,
}

/// One call site: its calls run in order on one instance.
struct Udf {
    spec: UdfCallSpec,
    function: Arc<Function>,
    account: Account,
    state: Mutex<Jobs>,
    /// Held by the host thread that runs a call, else free.
    guest: Mutex<Option<Guest>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Udf {
    fn run(&self, guest: &mut Option<Guest>, job: &Job) -> Result<ArrayRef> {
        let spec = &self.spec;
        self.function.call(
            &spec.name,
            &spec.return_arrow,
            &self.account,
            guest,
            &job.args,
            &job.cancelled,
        )
    }
}

impl Work for Udf {
    fn step(&self) -> bool {
        let job = lock(&self.state).queue.pop_front();
        if let Some(job) = job {
            let mut guest = lock(&self.guest);
            let result = catch_unwind(AssertUnwindSafe(|| self.run(&mut guest, &job)))
                .unwrap_or_else(|_| Err(failed(&self.spec.name, "the host failed")));
            if result.is_err() {
                // A stopped guest's memory is in an unknown state.
                *guest = None;
            }
            drop(guest);
            // A dropped receiver is a cancelled call.
            let _ = job.reply.send(result);
        }
        let mut state = lock(&self.state);
        state.scheduled = !state.queue.is_empty();
        let (more, finished) = (state.scheduled, state.finished);
        drop(state);
        if finished && !more {
            *lock(&self.guest) = None;
        }
        more
    }
}

struct Prepared {
    host: WasmHost,
    udf: Arc<Udf>,
}

/// Sets its flag when dropped, which stops the call at the next tick.
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl PreparedUdf for Prepared {
    fn call(&self, args: RecordBatch) -> BoxFuture<'static, Result<ArrayRef>> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = CancelOnDrop(Arc::clone(&cancelled));
        let (reply, result) = oneshot::channel();
        let mut state = lock(&self.udf.state);
        state.queue.push_back(Job {
            args,
            cancelled,
            reply,
        });
        if !state.scheduled {
            match self.host.submit(Arc::clone(&self.udf) as Arc<dyn Work>) {
                Ok(()) => state.scheduled = true,
                Err(e) => {
                    state.queue.clear();
                    let e = failed(&self.udf.spec.name, format!("no host thread: {e}"));
                    return Box::pin(std::future::ready(Err(e)));
                }
            }
        }
        drop(state);
        Box::pin(async move {
            let _guard = guard;
            result
                .await
                .unwrap_or_else(|_| Err(OperationCanceled {}.into()))
        })
    }

    fn start(&self, memory: Reservation) {
        *lock(&self.udf.account) = Some(memory);
    }

    fn finish(&self) {
        let mut state = lock(&self.udf.state);
        state.finished = true;
        let running = state.scheduled;
        drop(state);
        if !running {
            *lock(&self.udf.guest) = None;
        }
    }
}
