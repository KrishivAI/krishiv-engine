// SPDX-License-Identifier: Apache-2.0
//! The memory Python workers hold, charged to the queries that use them.
//!
//! - A **leased** worker has a [`Meter`]: a reservation named `python-worker` in its query's pool that follows
//!   the worker's resident memory (`RssAnon + VmSwap`). One thread per pool reads every leased worker each
//!   [`TICK`], and [`Meter::settle`] reads once more when the call ends. A query whose pool refuses the growth
//!   loses the worker, and its call fails with `KRISHIV_PYTHON_WORKER_MEMORY`.
//! - An **idle** worker belongs to no query. Its bytes are charged to the process pool given to
//!   [`Memory::attach`], as the spillable consumer `python-idle`: asked to spill, the thread stops the workers
//!   idle longest.
//!
//! The thread never waits for memory: growth that needs a wait is a future it polls, so one short query does not
//! stop the readings of the others. Address space (`RLIMIT_AS`) stays limited too: it bounds what a worker can
//! take between two readings.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::Thread;
use std::time::Duration;

use std::os::fd::OwnedFd;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_common::error::KrishivPythonWorkerMemory;
use krishiv_memory::{
    ConsumerHandle, MemoryError, MemoryPool, Reservation, SpillSignal, SpillTicket, Spillable,
};

use crate::pool::Inner;
use crate::worker::kill_via;

/// How often leased workers are read.
const TICK: Duration = Duration::from_millis(100);

/// How long the thread sleeps while no worker is leased (a lease wakes it); also how late it may notice that its
/// pool is gone.
const QUIET: Duration = Duration::from_secs(5);

/// Most processes read for one worker (`allowFork`), so a fork bomb cannot hold the thread.
const MAX_PROCESSES: usize = 256;

/// How much of a worker's charge moves between its query and the idle account at once. Both are under the process's
/// pool, so a move needs this much free memory and no more.
const STEP: usize = 1 << 20;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `RssAnon + VmSwap` of a `/proc/<pid>/status` text, in bytes.
fn anonymous_bytes(status: &str) -> Option<usize> {
    let field = |name: &str| {
        let line = status.lines().find_map(|l| l.strip_prefix(name))?;
        let kib: usize = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
        Some(kib.saturating_mul(1024))
    };
    Some(field("RssAnon:")?.saturating_add(field("VmSwap:").unwrap_or(0)))
}

/// The anonymous memory of process `pid`, and with `descendants` of the processes below it. `None` once the
/// process is gone. Pages shared after a fork count in every process that maps them; a process whose parent
/// has exited is not found.
fn resident_bytes(pid: i32, descendants: bool) -> Option<usize> {
    let read = |pid: i32| {
        std::fs::read_to_string(format!("/proc/{pid}/status"))
            .ok()
            .and_then(|s| anonymous_bytes(&s))
    };
    let mut total = read(pid)?;
    if !descendants {
        return Some(total);
    }
    let mut found = children(pid);
    let mut seen = 1;
    while let Some(child) = found.pop() {
        if seen >= MAX_PROCESSES {
            break;
        }
        seen += 1;
        total = total.saturating_add(read(child).unwrap_or(0));
        found.extend(children(child));
    }
    Some(total)
}

/// The processes that the threads of `pid` started.
fn children(pid: i32) -> Vec<i32> {
    let Ok(threads) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    threads
        .flatten()
        .filter_map(|t| std::fs::read_to_string(t.path().join("children")).ok())
        .flat_map(|list| {
            list.split_whitespace()
                .filter_map(|p| p.parse().ok())
                .collect::<Vec<i32>>()
        })
        .collect()
}

/// The error of a worker holding `resident` bytes whose query's pool answered `e`. An aborted query reports the
/// abort, like its other tasks.
fn refusal(resident: usize, e: &MemoryError) -> KrishivError {
    match e {
        MemoryError::Exhausted {
            requested,
            available,
        } => KrishivPythonWorkerMemory {
            resident_bytes: resident.to_string(),
            requested_bytes: requested.to_string(),
            available_bytes: available.to_string(),
        }
        .into(),
        other => other.into(),
    }
}

/// Reserves `bytes` for a copy the server itself makes (a payload, a batch), waiting for other operators to
/// spill if it must. The caller knows the size in advance, so a refusal fails the call and leaves the worker.
pub(crate) fn reserve(
    charge: Option<&Arc<ConsumerHandle>>,
    bytes: usize,
) -> Result<Option<Reservation>, KrishivError> {
    let Some(charge) = charge else {
        return Ok(None);
    };
    let mut reservation = charge.reservation();
    if reservation.try_grow(bytes).is_err() {
        block_on(reservation.grow_without_abort(bytes))?;
    }
    Ok(Some(reservation))
}

type Growth = Pin<Box<dyn Future<Output = (Reservation, Result<(), MemoryError>)> + Send>>;

fn grow(mut reservation: Reservation, bytes: usize) -> Growth {
    Box::pin(async move {
        let grown = reservation.grow_without_abort(bytes).await;
        (reservation, grown)
    })
}

/// What a meter holds of its query's memory.
enum Holding {
    /// No query to charge (an embedder's call, a planning call): the worker is read for the gauge only.
    Unbilled,
    /// The reservation covers the last reading.
    Covered(Reservation),
    /// The worker outgrew its reservation and the query's pool is making room.
    Growing(Growth),
    /// The call's thread waits for the growth itself.
    Settling,
    /// The pool refused, and the worker was killed. What was reserved stays so: a killed worker holds its memory
    /// until it is reaped, and the meter is dropped after that.
    Refused(KrishivError, Reservation),
}

/// The account of one leased worker.
pub(crate) struct Meter {
    pid: i32,
    descendants: bool,
    pidfd: Arc<OwnedFd>,
    charge: Option<Arc<ConsumerHandle>>,
    /// The last reading.
    resident: AtomicUsize,
    holding: Mutex<Holding>,
    /// What had moved to the idle account when the process had no room for the rest ([`Memory::idle`]): kept, like
    /// the query's part in `holding`, until the killed worker is reaped.
    moved: Mutex<Option<Reservation>>,
    /// The lease ended: the thread, which may still know this meter, leaves the worker alone. Written under
    /// the lock of `holding`.
    ended: AtomicBool,
}

impl Meter {
    /// The query's consumer, for the server's own copies ([`reserve`]).
    pub(crate) fn charge(&self) -> Option<&Arc<ConsumerHandle>> {
        self.charge.as_ref()
    }

    /// Brings `held` in line with `resident`, or answers the growth that needs a wait.
    fn follow(mut held: Reservation, resident: usize) -> Holding {
        let size = held.size();
        if resident <= size {
            held.shrink(size - resident);
            return Holding::Covered(held);
        }
        match held.try_grow(resident - size) {
            Ok(()) => Holding::Covered(held),
            Err(_) => Holding::Growing(grow(held, resident - size)),
        }
    }

    /// Kills the worker for `e` and keeps `held`, its reservation. Called with the lock held, so a call that sees its
    /// worker die finds the reason.
    fn refuse(&self, held: Reservation, e: &MemoryError) -> Holding {
        kill_via(&self.pidfd);
        Holding::Refused(refusal(self.resident.load(Ordering::Relaxed), e), held)
    }

    /// One reading by the pool's thread; never waits.
    fn tick(&self, waker: &Waker) {
        let now = resident_bytes(self.pid, self.descendants);
        if let Some(bytes) = now {
            self.resident.store(bytes, Ordering::Relaxed);
        }
        let mut holding = lock(&self.holding);
        if self.ended.load(Ordering::Relaxed) {
            return;
        }
        let mut next = match (std::mem::replace(&mut *holding, Holding::Unbilled), now) {
            (Holding::Covered(held), Some(bytes)) => Self::follow(held, bytes),
            (other, _) => other,
        };
        if let Holding::Growing(mut growth) = next {
            next = match growth.as_mut().poll(&mut Context::from_waker(waker)) {
                Poll::Pending => Holding::Growing(growth),
                Poll::Ready((held, Ok(()))) => Holding::Covered(held),
                Poll::Ready((held, Err(e))) => self.refuse(held, &e),
            };
        }
        *holding = next;
    }

    /// The last reading of a call, on the call's thread: waits until the query's pool covers the worker, or
    /// fails with the reason it does not. A worker that died of the refusal gives that reason too.
    pub(crate) fn settle(&self) -> Result<(), KrishivError> {
        let growth = {
            let mut holding = lock(&self.holding);
            match std::mem::replace(&mut *holding, Holding::Settling) {
                Holding::Growing(growth) => Some(growth),
                Holding::Refused(e, held) => {
                    *holding = Holding::Refused(e.clone(), held);
                    return Err(e);
                }
                other => {
                    *holding = other;
                    None
                }
            }
        };
        if let Some(growth) = growth {
            self.wait(growth)?;
        }
        let Some(bytes) = resident_bytes(self.pid, self.descendants) else {
            return Ok(());
        };
        self.resident.store(bytes, Ordering::Relaxed);
        let growth = {
            let mut holding = lock(&self.holding);
            match std::mem::replace(&mut *holding, Holding::Settling) {
                Holding::Covered(held) => match Self::follow(held, bytes) {
                    Holding::Growing(growth) => growth,
                    covered => {
                        *holding = covered;
                        return Ok(());
                    }
                },
                // The pool's thread began to grow it since: wait for that.
                Holding::Growing(growth) => growth,
                Holding::Refused(e, held) => {
                    *holding = Holding::Refused(e.clone(), held);
                    return Err(e);
                }
                other => {
                    *holding = other;
                    return Ok(());
                }
            }
        };
        self.wait(growth)
    }

    fn wait(&self, growth: Growth) -> Result<(), KrishivError> {
        let (held, grown) = block_on(growth);
        let mut holding = lock(&self.holding);
        match grown {
            Ok(()) => {
                *holding = Holding::Covered(held);
                Ok(())
            }
            Err(e) => {
                *holding = self.refuse(held, &e);
                Err(refusal(self.resident.load(Ordering::Relaxed), &e))
            }
        }
    }

    /// Why the worker was killed, when memory was the reason.
    pub(crate) fn refused(&self) -> Option<KrishivError> {
        match &*lock(&self.holding) {
            Holding::Refused(e, _) => Some(e.clone()),
            _ => None,
        }
    }
}

/// Grows `held` to the `bytes` a worker holds, giving back the same bytes of `idle`, its charge until now, step by
/// step: the worker is charged in full at every moment. Waits while the query's operators make room. After an error
/// the two together still cover the worker.
fn take_over(
    held: &mut Reservation,
    bytes: usize,
    idle: &mut Option<IdleBytes>,
) -> Result<(), MemoryError> {
    while held.size() < bytes {
        let step = STEP.min(bytes - held.size());
        if held.try_grow(step).is_err() {
            block_on(held.grow_without_abort(step))?;
        }
        if let Some(idle) = idle {
            idle.shrink(step);
        }
    }
    *idle = None;
    Ok(())
}

/// The bytes of one idle worker, given back when it is leased or stopped.
#[derive(Debug)]
pub(crate) struct IdleBytes {
    bytes: usize,
    total: Arc<AtomicUsize>,
    /// `None` in a pool without [`Memory::attach`].
    reservation: Option<Reservation>,
}

impl IdleBytes {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Gives back `bytes`, or all when it has fewer.
    fn shrink(&mut self, bytes: usize) {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        self.total.fetch_sub(bytes, Ordering::Relaxed);
        if let Some(reservation) = &mut self.reservation {
            reservation.shrink(bytes);
        }
    }
}

impl Drop for IdleBytes {
    fn drop(&mut self) {
        self.total.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// The `python-idle` consumer: a spill request goes to the signal, and wakes the thread that stops workers.
struct IdleSpill {
    signal: Arc<SpillSignal>,
    total: Arc<AtomicUsize>,
    thread: Thread,
}

impl Spillable for IdleSpill {
    fn spillable_bytes(&self) -> usize {
        self.total.load(Ordering::Relaxed)
    }

    fn request_spill(&self, target: usize) -> SpillTicket {
        let ticket = self.signal.request_spill(target);
        self.thread.unpark();
        ticket
    }

    fn spill_requested(&self) -> Option<usize> {
        self.signal.spill_requested()
    }
}

struct IdlePool {
    signal: Arc<SpillSignal>,
    /// The memory pool refers to it weakly: without this one, idle workers are never asked to stop.
    _spill: Arc<dyn Spillable>,
    handle: Arc<ConsumerHandle>,
}

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// The memory accounts of one worker pool.
pub(crate) struct Memory {
    descendants: bool,
    meters: Mutex<Vec<Arc<Meter>>>,
    idle_total: Arc<AtomicUsize>,
    idle: OnceLock<IdlePool>,
    thread: OnceLock<Thread>,
}

impl Memory {
    /// `descendants`: workers may fork, so their child processes are read too.
    pub(crate) fn new(descendants: bool) -> Self {
        Self {
            descendants,
            meters: Mutex::new(Vec::new()),
            idle_total: Arc::default(),
            idle: OnceLock::new(),
            thread: OnceLock::new(),
        }
    }

    /// Charges idle workers to `pool` from now on; a second call changes nothing.
    pub(crate) fn attach(&self, pool: Arc<dyn MemoryPool>) {
        let Some(thread) = self.thread.get() else {
            return;
        };
        self.idle.get_or_init(|| {
            let signal = Arc::new(SpillSignal::new());
            let spill: Arc<dyn Spillable> = Arc::new(IdleSpill {
                signal: Arc::clone(&signal),
                total: Arc::clone(&self.idle_total),
                thread: thread.clone(),
            });
            IdlePool {
                signal,
                handle: ConsumerHandle::register(pool, "python-idle", Some(Arc::clone(&spill))),
                _spill: spill,
            }
        });
    }

    /// Opens the account of worker `pid`, leased to a call of the query with memory `pool`, with the bytes it already
    /// holds, which were charged to `idle` if it was an idle one ([`take_over`]). Waits while the query's operators
    /// make room; a worker they make no room for is killed. The rest of `idle` and, in `part`, what the query had
    /// reserved are then left to the caller, who keeps both until it has reaped the worker.
    pub(crate) fn lease(
        &self,
        pid: i32,
        pidfd: Arc<OwnedFd>,
        pool: Option<&Arc<dyn MemoryPool>>,
        idle: &mut Option<IdleBytes>,
        part: &mut Option<Reservation>,
    ) -> Result<Arc<Meter>, KrishivError> {
        let resident = resident_bytes(pid, self.descendants).unwrap_or(0);
        let charge =
            pool.map(|pool| ConsumerHandle::register(Arc::clone(pool), "python-worker", None));
        let holding = match &charge {
            None => {
                *idle = None;
                Holding::Unbilled
            }
            Some(charge) => {
                let mut held = charge.reservation();
                if let Err(e) = take_over(&mut held, resident, idle) {
                    kill_via(&pidfd);
                    *part = Some(held);
                    return Err(refusal(resident, &e));
                }
                Holding::Covered(held)
            }
        };
        let meter = Arc::new(Meter {
            pid,
            descendants: self.descendants,
            pidfd,
            charge,
            resident: AtomicUsize::new(resident),
            holding: Mutex::new(holding),
            moved: Mutex::new(None),
            ended: AtomicBool::new(false),
        });
        let mut meters = lock(&self.meters);
        meters.push(Arc::clone(&meter));
        let first = meters.len() == 1;
        drop(meters);
        if first && let Some(thread) = self.thread.get() {
            thread.unpark();
        }
        Ok(meter)
    }

    /// Closes an account: the readings stop. Its bytes go back to the query when the worker is charged as idle
    /// ([`Memory::idle`]) or the last reference is dropped.
    pub(crate) fn end(&self, meter: &Arc<Meter>) {
        lock(&self.meters).retain(|m| !Arc::ptr_eq(m, meter));
        let _holding = lock(&meter.holding);
        meter.ended.store(true, Ordering::Relaxed);
    }

    /// The account of the worker of `meter` as an idle one; `None` when the process has no room for it: the worker is
    /// then killed, and `meter` keeps its bytes until the caller has reaped it and drops `meter`. The bytes move from
    /// the query step by step, so the worker is charged in full at every moment, and the process needs room for one
    /// [`STEP`], not for the worker twice. Never waits.
    pub(crate) fn idle(&self, meter: &Meter) -> Option<IdleBytes> {
        let bytes = meter.resident.load(Ordering::Relaxed);
        let mut holding = lock(&meter.holding);
        let reservation = match (self.idle.get(), &mut *holding) {
            (None, _) => None,
            // Its query is still making room for what the worker holds.
            (Some(_), Holding::Growing(_) | Holding::Settling | Holding::Refused(..)) => {
                kill_via(&meter.pidfd);
                return None;
            }
            (Some(idle), holding) => {
                let mut reservation = idle.handle.reservation();
                while reservation.size() < bytes {
                    let step = STEP.min(bytes - reservation.size());
                    if reservation.try_grow(step).is_err() {
                        kill_via(&meter.pidfd);
                        *lock(&meter.moved) = Some(reservation);
                        return None;
                    }
                    if let Holding::Covered(held) = holding {
                        held.shrink(step.min(held.size()));
                    }
                }
                Some(reservation)
            }
        };
        *holding = Holding::Unbilled;
        drop(holding);
        self.idle_total.fetch_add(bytes, Ordering::Relaxed);
        Some(IdleBytes {
            bytes,
            total: Arc::clone(&self.idle_total),
            reservation,
        })
    }

    /// The resident bytes of all workers, leased and idle, at their last reading.
    pub(crate) fn resident(&self) -> usize {
        let leased = lock(&self.meters).iter().fold(0_usize, |sum, m| {
            sum.saturating_add(m.resident.load(Ordering::Relaxed))
        });
        leased.saturating_add(self.idle_total.load(Ordering::Relaxed))
    }

    /// Reads every leased worker; answers how long the thread may sleep.
    fn read(&self, waker: &Waker) -> Duration {
        let meters = lock(&self.meters).clone();
        for meter in &meters {
            meter.tick(waker);
        }
        if meters.is_empty() { QUIET } else { TICK }
    }
}

/// Starts the thread that reads the workers of `pool`; it ends with the pool.
pub(crate) fn start(pool: &Arc<Inner>) -> std::io::Result<()> {
    let weak: Weak<Inner> = Arc::downgrade(pool);
    let spawned = std::thread::Builder::new()
        .name("krishiv-udf-memory".to_owned())
        .spawn(move || {
            let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
            loop {
                let Some(inner) = weak.upgrade() else { return };
                let memory = inner.memory();
                if let Some(service) = memory.idle.get().and_then(|idle| idle.signal.begin()) {
                    let freed = inner.stop_idle(service.target());
                    service.complete(freed);
                }
                let sleep = memory.read(&waker);
                drop(inner);
                std::thread::park_timeout(sleep);
            }
        })?;
    let _ = pool.memory().thread.set(spawned.thread().clone());
    Ok(())
}

#[cfg(test)]
mod tests;
