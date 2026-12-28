// SPDX-License-Identifier: Apache-2.0
//! One instance of a guest module, and what it may use.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_buffer::Buffer;
use krishiv_memory::{MemoryError, Reservation};
use wasmtime::{
    ExternType, Func, Instance, Memory, Module, ResourceLimiter, Store, TypedFunc, UpdateDeadline,
    ValType,
};

/// The clock import QuickJS guests have.
const CLOCK: (&str, &str) = ("env", "__rquickjs_host_now_us");
/// Bytes of a guest's error message that are kept.
const MESSAGE: usize = 8 << 10;
/// Elements of a guest's function tables.
const TABLE: usize = 100_000;

/// Why a call has no result.
#[derive(Debug)]
pub(crate) enum Stop {
    /// Its future was dropped.
    Cancelled,
    /// The query's memory account refused the guest's memory.
    Memory(MemoryError),
    /// The guest failed or broke a limit.
    Failed(String),
}

impl Stop {
    fn failed(reason: impl fmt::Display) -> Self {
        Self::Failed(reason.to_string())
    }
}

/// The query's memory account, once the operator gave it.
pub(crate) type Account = Arc<Mutex<Option<Reservation>>>;

/// The bytes of one instance's memory, charged to the account until dropped.
struct Charge {
    account: Account,
    bytes: usize,
}

impl Charge {
    fn grow(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let mut account = self.account.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(r) = account.as_mut() {
            r.try_grow(bytes)?;
            self.bytes += bytes;
        }
        Ok(())
    }

    fn shrink(&mut self, bytes: usize) {
        let mut account = self.account.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(r) = account.as_mut() {
            let bytes = bytes.min(self.bytes);
            r.shrink(bytes);
            self.bytes -= bytes;
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        let mut account = self.account.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(r) = account.as_mut() {
            r.shrink(self.bytes);
        }
    }
}

/// The store's data: the instance's memory limit and the call that runs.
struct Host {
    limit: usize,
    charge: Charge,
    /// Bytes charged for the growth the limiter last allowed, refunded if it then fails.
    granted: usize,
    deadline: Instant,
    cancelled: Arc<AtomicBool>,
    /// Why the host stopped the guest, when it did: more exact than the trap it causes.
    stop: Option<Stop>,
}

impl ResourceLimiter for Host {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        self.granted = 0;
        // Past the module's own maximum the guest's `memory.grow` returns -1.
        if maximum.is_some_and(|maximum| desired > maximum) {
            return Ok(false);
        }
        let stop = if desired > self.limit {
            Stop::Failed(format!(
                "the function needs more than its memory limit of {} bytes",
                self.limit
            ))
        } else if let Err(e) = self.charge.grow(desired.saturating_sub(current)) {
            Stop::Memory(e)
        } else {
            self.granted = desired.saturating_sub(current);
            return Ok(true);
        };
        self.stop = Some(stop);
        Err(wasmtime::Error::msg("the guest's memory cannot grow"))
    }

    fn memory_grow_failed(&mut self, _error: wasmtime::Error) -> wasmtime::Result<()> {
        self.charge.shrink(std::mem::take(&mut self.granted));
        Ok(())
    }

    fn table_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(desired <= TABLE)
    }

    fn instances(&self) -> usize {
        1
    }

    fn tables(&self) -> usize {
        4
    }

    fn memories(&self) -> usize {
        1
    }
}

/// What a new instance needs besides its module.
pub(crate) struct Setup<'a> {
    pub(crate) memory: usize,
    pub(crate) deterministic: bool,
    pub(crate) payload: Option<&'a [u8]>,
    pub(crate) account: &'a Account,
}

/// The call an instance runs next.
pub(crate) struct Call<'a> {
    pub(crate) time: Duration,
    pub(crate) cancelled: &'a Arc<AtomicBool>,
}

/// A running instance.
pub(crate) struct Guest {
    store: Store<Host>,
    memory: Memory,
    input: TypedFunc<u32, u32>,
    call: TypedFunc<u32, u64>,
    error: Option<TypedFunc<(), u64>>,
}

/// Refuses a module that has another import than the clock or lacks an export.
pub(crate) fn check(module: &Module) -> Result<(), String> {
    for import in module.imports() {
        let is_clock = (import.module(), import.name()) == CLOCK
            && matches!(import.ty(), ExternType::Func(f)
                if f.params().len() == 0
                    && f.results().len() == 1
                    && f.results().all(|r| matches!(r, ValType::F64)));
        if !is_clock {
            return Err(format!(
                "the module imports {}.{}, which Krishiv does not provide",
                import.module(),
                import.name()
            ));
        }
    }
    if !matches!(module.get_export("memory"), Some(ExternType::Memory(_))) {
        return Err("the module exports no memory".to_owned());
    }
    let signature = |name: &str| match module.get_export(name) {
        Some(ExternType::Func(f)) => Some((
            f.params().map(|t| t.to_string()).collect::<Vec<_>>(),
            f.results().map(|t| t.to_string()).collect::<Vec<_>>(),
        )),
        _ => None,
    };
    let is = |name: &str, params: &[&str], result: &str| {
        signature(name).is_some_and(|(p, r)| p == params && r == [result])
    };
    if !is("input", &["i32"], "i32") {
        return Err("the module exports no function input(i32) -> i32".to_owned());
    }
    if !is("call", &["i32"], "i64") {
        return Err("the module exports no function call(i32) -> i64".to_owned());
    }
    for (name, params, result) in [("init", &["i32"][..], "i32"), ("error", &[], "i64")] {
        if module.get_export(name).is_some() && !is(name, params, result) {
            return Err(format!("the module's export {name} has the wrong type"));
        }
    }
    Ok(())
}

impl Guest {
    /// A new instance, set up under the limits of `call`.
    pub(crate) fn new(module: &Module, setup: &Setup<'_>, call: &Call<'_>) -> Result<Self, Stop> {
        let mut store = Store::new(
            module.engine(),
            Host {
                limit: setup.memory,
                charge: Charge {
                    account: Arc::clone(setup.account),
                    bytes: 0,
                },
                granted: 0,
                deadline: Instant::now() + call.time,
                cancelled: Arc::clone(call.cancelled),
                stop: None,
            },
        );
        store.limiter(|host| host);
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|mut ctx| {
            let host = ctx.data_mut();
            host.stop = Some(if host.cancelled.load(Ordering::Relaxed) {
                Stop::Cancelled
            } else if Instant::now() >= host.deadline {
                Stop::Failed("the batch ran over its time limit".to_owned())
            } else {
                return Ok(UpdateDeadline::Continue(1));
            });
            Err(wasmtime::Error::msg("the host stopped the call"))
        });
        match Self::instantiate(module, setup, &mut store) {
            Ok((memory, input, run, error, init)) => {
                let mut guest = Self {
                    store,
                    memory,
                    input,
                    call: run,
                    error,
                };
                if let Some(payload) = setup.payload {
                    let init = init.ok_or_else(|| Stop::failed("the module exports no init"))?;
                    guest.init(&init, payload)?;
                }
                Ok(guest)
            }
            Err(e) => Err(stopped(&mut store, &e)),
        }
    }

    #[expect(clippy::type_complexity, reason = "one private caller")]
    fn instantiate(
        module: &Module,
        setup: &Setup<'_>,
        store: &mut Store<Host>,
    ) -> wasmtime::Result<(
        Memory,
        TypedFunc<u32, u32>,
        TypedFunc<u32, u64>,
        Option<TypedFunc<(), u64>>,
        Option<TypedFunc<u32, u32>>,
    )> {
        let deterministic = setup.deterministic;
        // `check` allowed the clock only, which a module may import more than once.
        let clock = Func::wrap(&mut *store, move || now_us(deterministic));
        let imports = vec![clock.into(); module.imports().len()];
        let instance = Instance::new(&mut *store, module, &imports)?;
        let memory = instance
            .get_memory(&mut *store, "memory")
            .ok_or_else(|| wasmtime::Error::msg("the module exports no memory"))?;
        let input = instance.get_typed_func(&mut *store, "input")?;
        let call = instance.get_typed_func(&mut *store, "call")?;
        let error = instance.get_typed_func(&mut *store, "error").ok();
        let init = instance.get_typed_func(&mut *store, "init").ok();
        Ok((memory, input, call, error, init))
    }

    fn init(&mut self, init: &TypedFunc<u32, u32>, payload: &[u8]) -> Result<(), Stop> {
        let len = self.write(payload)?;
        match init.call(&mut self.store, len) {
            Ok(0) => Ok(()),
            Ok(_) => Err(self.message()),
            Err(e) => Err(stopped(&mut self.store, &e)),
        }
    }

    /// The bytes the guest returns for `args`, copied out of its memory.
    pub(crate) fn call(&mut self, args: &[u8], call: &Call<'_>) -> Result<Buffer, Stop> {
        let host = self.store.data_mut();
        host.deadline = Instant::now() + call.time;
        host.cancelled = Arc::clone(call.cancelled);
        host.stop = None;
        self.store.set_epoch_deadline(1);
        let len = self.write(args)?;
        let packed = match self.call.call(&mut self.store, len) {
            Ok(0) => return Err(self.message()),
            Ok(packed) => packed,
            Err(e) => return Err(stopped(&mut self.store, &e)),
        };
        self.slice(packed)
            .map(Buffer::from)
            .ok_or_else(|| Stop::failed("the result is outside the guest's memory"))
    }

    /// Copies `bytes` into the guest; their length.
    fn write(&mut self, bytes: &[u8]) -> Result<u32, Stop> {
        let len = u32::try_from(bytes.len())
            .map_err(|_| Stop::failed("the batch is larger than a guest can address"))?;
        let ptr = match self.input.call(&mut self.store, len) {
            Ok(ptr) => ptr,
            Err(e) => return Err(stopped(&mut self.store, &e)),
        };
        self.memory
            .write(&mut self.store, ptr as usize, bytes)
            .map_err(|_| Stop::failed("the guest's input buffer is outside its memory"))?;
        Ok(len)
    }

    /// The guest's bytes at `pointer << 32 | length`.
    fn slice(&self, packed: u64) -> Option<&[u8]> {
        let ptr = usize::try_from(packed >> 32).ok()?;
        let len = usize::try_from(packed & 0xFFFF_FFFF).ok()?;
        self.memory
            .data(&self.store)
            .get(ptr..ptr.checked_add(len)?)
    }

    /// The failure the guest reports.
    fn message(&mut self) -> Stop {
        let packed = match &self.error {
            None => return Stop::failed("the function failed"),
            Some(error) => match error.call(&mut self.store, ()) {
                Ok(packed) => packed,
                Err(e) => return stopped(&mut self.store, &e),
            },
        };
        match self.slice(packed) {
            Some(text) if !text.is_empty() => {
                let text = text.get(..MESSAGE).unwrap_or(text);
                Stop::failed(String::from_utf8_lossy(text))
            }
            _ => Stop::failed("the function failed"),
        }
    }
}

/// Why the guest ended with `e`: the host's own reason if it stopped it.
fn stopped(store: &mut Store<Host>, e: &wasmtime::Error) -> Stop {
    let host = store.data_mut();
    host.stop
        .take()
        .unwrap_or_else(|| Stop::Failed(format!("{e:#}")))
}

/// Microseconds since the Unix epoch; 0 for a deterministic function.
#[expect(
    clippy::cast_precision_loss,
    reason = "exact below 2^53 µs, the year 2255"
)]
fn now_us(deterministic: bool) -> f64 {
    if deterministic {
        return 0.0;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_micros() as f64)
}
