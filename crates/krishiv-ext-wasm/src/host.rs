// SPDX-License-Identifier: Apache-2.0
//! The shared part of the host: the engine, the threads guests run on and the compiled modules.
//!
//! At most [`Limits::threads`] guests run at once, over all sessions of the host. A UDF's calls run one
//! after the other; after each one it goes to the end of the queue, so a long query does not keep the
//! threads from another. Threads start when there is work and end after some idle seconds; so does
//! the ticker, which advances the engine's epoch while guests run.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::thread;
use std::time::Duration;

use krishiv_exec::Result;
use sha2::{Digest, Sha256};
use wasmtime::{Config, Engine, Module};

use crate::{failed, guest};

/// How often a running guest checks its deadline and whether its call was dropped.
const TICK: Duration = Duration::from_millis(10);
/// How long a thread waits for work before it ends.
const IDLE: Duration = Duration::from_secs(5);

/// The limits of a host, the same for every session. A function's memory is limited by its
/// [`Registration`](crate::Registration).
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Bytes of guest stack. The thread's own stack is this much larger.
    pub stack: usize,
    /// Bytes of a module, checked before it is compiled.
    pub module: usize,
    /// Guests that run at once.
    pub threads: usize,
}

impl Default for Limits {
    /// 1 MiB of stack, 16 MiB of module, a thread per CPU.
    fn default() -> Self {
        Self {
            stack: 1 << 20,
            module: 16 << 20,
            threads: thread::available_parallelism().map_or(1, usize::from),
        }
    }
}

/// Work a host thread runs: one call, then whether more wait.
pub(crate) trait Work: Send + Sync {
    /// Runs one call; `true` when another is queued.
    fn step(&self) -> bool;
}

#[derive(Default)]
struct State {
    queue: VecDeque<Arc<dyn Work>>,
    threads: usize,
    idle: usize,
    running: usize,
    ticking: bool,
}

struct Shared {
    engine: Engine,
    limits: Limits,
    state: Mutex<State>,
    work: Condvar,
    /// Compiled modules by the SHA-256 of their bytes, while a registration holds them.
    modules: Mutex<HashMap<[u8; 32], Weak<Module>>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The engine, threads and compiled modules WASM functions share. Cloning it is cheap.
#[derive(Clone)]
pub struct WasmHost(Arc<Shared>);

impl fmt::Debug for WasmHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasmHost")
            .field("limits", &self.0.limits)
            .finish_non_exhaustive()
    }
}

impl WasmHost {
    /// A host with `limits`.
    ///
    /// # Errors
    /// `FAILED_EXECUTE_UDF` when the engine refuses the limits or the platform.
    pub fn try_new(limits: Limits) -> Result<Self> {
        let mut config = Config::new();
        config
            .epoch_interruption(true)
            .max_wasm_stack(limits.stack)
            // The same input gives the same bits on every CPU.
            .cranelift_nan_canonicalization(true)
            .wasm_relaxed_simd(false)
            .wasm_memory64(false);
        let engine = Engine::new(&config).map_err(|e| failed("wasm", format!("{e:#}")))?;
        Ok(Self(Arc::new(Shared {
            engine,
            limits,
            state: Mutex::default(),
            work: Condvar::new(),
            modules: Mutex::default(),
        })))
    }

    /// `wasm` compiled and checked, from the cache when a registration still holds it.
    pub(crate) fn compile(&self, wasm: &[u8]) -> std::result::Result<Arc<Module>, String> {
        let limit = self.0.limits.module;
        if wasm.len() > limit {
            return Err(format!(
                "the module has {} bytes, more than the limit of {limit}",
                wasm.len()
            ));
        }
        let digest: [u8; 32] = Sha256::digest(wasm).into();
        if let Some(module) = lock(&self.0.modules).get(&digest).and_then(Weak::upgrade) {
            return Ok(module);
        }
        // Without the lock: it can take seconds. Two sessions may both compile a module once.
        let module = Module::from_binary(&self.0.engine, wasm).map_err(|e| format!("{e:#}"))?;
        guest::check(&module)?;
        let module = Arc::new(module);
        let mut modules = lock(&self.0.modules);
        modules.retain(|_, m| m.strong_count() > 0);
        modules.insert(digest, Arc::downgrade(&module));
        Ok(module)
    }

    /// Queues `work`.
    ///
    /// # Errors
    /// When no thread runs and none can start; `work` is then not queued.
    pub(crate) fn submit(&self, work: Arc<dyn Work>) -> std::io::Result<()> {
        let mut state = lock(&self.0.state);
        if !state.ticking {
            let shared = Arc::clone(&self.0);
            thread::Builder::new()
                .name("krishiv-wasm-tick".to_owned())
                .spawn(move || shared.tick())?;
            state.ticking = true;
        }
        if state.idle <= state.queue.len() && state.threads < self.0.limits.threads.max(1) {
            let shared = Arc::clone(&self.0);
            let started = thread::Builder::new()
                .name("krishiv-wasm".to_owned())
                .stack_size(self.0.limits.stack.saturating_add(2 << 20))
                .spawn(move || shared.run());
            match started {
                Ok(_) => state.threads += 1,
                Err(e) if state.threads == 0 => return Err(e),
                // The running threads get to it.
                Err(_) => {}
            }
        }
        state.queue.push_back(work);
        drop(state);
        self.0.work.notify_one();
        Ok(())
    }
}

impl Shared {
    /// A host thread.
    fn run(&self) {
        let mut state = lock(&self.state);
        loop {
            if let Some(work) = state.queue.pop_front() {
                state.running += 1;
                drop(state);
                let more = work.step();
                state = lock(&self.state);
                state.running -= 1;
                if more {
                    state.queue.push_back(work);
                } else {
                    // Its drop may free an instance: not under the lock.
                    drop(state);
                    drop(work);
                    state = lock(&self.state);
                }
                continue;
            }
            state.idle += 1;
            let (woken, wait) = self
                .work
                .wait_timeout(state, IDLE)
                .unwrap_or_else(PoisonError::into_inner);
            state = woken;
            state.idle -= 1;
            if wait.timed_out() && state.queue.is_empty() {
                state.threads -= 1;
                return;
            }
        }
    }

    /// Advances the epoch while guests run, until none ran for [`IDLE`].
    fn tick(&self) {
        let mut idle = Duration::ZERO;
        loop {
            thread::sleep(TICK);
            self.engine.increment_epoch();
            let mut state = lock(&self.state);
            if state.running > 0 || !state.queue.is_empty() {
                idle = Duration::ZERO;
                continue;
            }
            idle += TICK;
            if idle >= IDLE {
                state.ticking = false;
                return;
            }
        }
    }
}
