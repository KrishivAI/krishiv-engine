// SPDX-License-Identifier: Apache-2.0
//! The pipeline driver: the one place where yields, cancellation, memory
//! waits and spill requests happen (E01, ADR 0006/0007).
//!
//! A driver is an async task that owns one local state per operator. It
//! pulls a batch from the source, pushes it through the operators into the
//! sink, and yields; at every batch boundary it checks, in order, the
//! memory arbitrator's abort, the query's cancellation and the spill
//! requests of its [`SpillOwner`](krishiv_memory::SpillOwner). Every await is
//! raced against cancellation. When its source is exhausted it combines its
//! sink state; the last driver of the pipeline finalizes the sink.

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_memory::{MemoryError, Spillable};
use krishiv_types::batch::Batch;

use crate::context::{QueryContext, TaskContext};
use crate::cores::DriverGate;
use crate::error::{Result, internal};
use crate::executor::{Executor, TaskHandle};
use crate::input_coalesce::{InputCoalesce, held_max_bytes};
use crate::metrics::{DriverStats, OperatorMetrics};
use crate::morsel::{Barrier, Baton, CombineOrder, Countdown, Lane};
use crate::operator::{FlushOutput, GlobalState, LocalState, OperatorOutput, SinkStatus};
use crate::pipeline::Pipeline;

/// An operator's `HaveMoreOutput` loop yields after this many iterations.
const YIELD_EVERY_OUTPUTS: u32 = 8;

/// One run of a pipeline, shared by its drivers.
pub(crate) struct PipelineRun {
    pub(crate) pipeline: Pipeline,
    /// Per operator: the finalized breaker state it reads, if any.
    pub(crate) operator_deps: Vec<Option<GlobalState>>,
    /// Per operator, then for the sink: the first partition id it numbers
    /// its input's partitions from (see `Pipeline::origins`).
    pub(crate) operator_bases: Vec<u32>,
    /// Per operator: its flush barrier (used if it needs a flush), shared
    /// with the other pipelines of a fan-in that run the operator.
    pub(crate) barriers: Vec<Arc<Barrier>>,
    pub(crate) source_global: GlobalState,
    pub(crate) sink_global: GlobalState,
    /// Shared by the pipelines of a fan-in, as is `sink_global`.
    pub(crate) countdown: Arc<Countdown>,
    /// The fan-in's baton and this pipeline's member index, when the
    /// members of a deterministic fan-in take turns (see [`Baton`]).
    pub(crate) turn: Option<(Arc<Baton>, usize)>,
    /// `(first partition id, lane count)` when the drivers of this pipeline
    /// are the logical partitions of `krishiv.deterministicOrder` (T094 G1):
    /// the driver of partition `p` is lane `p - first` and reads only the
    /// morsels dealt to its lane.
    pub(crate) lanes: Option<(u32, usize)>,
    /// The lanes' combine order (set with `lanes`).
    pub(crate) combine_order: Option<Arc<CombineOrder>>,
    pub(crate) query: Arc<QueryContext>,
    pub(crate) executor: Arc<dyn Executor>,
}

/// A lane's place in its pipeline's [`CombineOrder`]: dropped, it lets the next
/// lane combine, whether this one combined, failed or was aborted.
struct LanePass {
    order: Arc<CombineOrder>,
    lane: usize,
}

impl Drop for LanePass {
    fn drop(&mut self) {
        self.order.pass(self.lane);
    }
}

/// A driver's place in its fan-in's [`Baton`]: it leaves when dropped, so
/// a driver that ends, fails or is aborted never keeps the others waiting.
struct Turn {
    baton: Arc<Baton>,
    member: usize,
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.baton.leave(self.member);
    }
}

/// What woke a [`pause`].
enum Wake<T> {
    Done(T),
    Cancelled,
    Aborted(MemoryError),
    Spill,
}

/// Awaits `f` at a pause point. `f` is polled first, so a ready future
/// costs nothing; while it is pending the driver still answers its query's
/// cancellation, a memory abort of the query (failing it with the abort
/// error) and, given `spill`, spill requests for its own consumers.
/// Returns the output and how long `f` was pending.
///
/// In a poll without a core of the query ([`DriverGate`]) `f` waits: the
/// driver is polled for its spill requests alone. Two kinds of `f` go on: a
/// spill itself (no `spill` is given), and the step of an operator that is
/// asked to spill, which can begin only once that step ended.
async fn pause<F: Future>(
    run: &PipelineRun,
    spill: Option<(&DriverGate, &tokio::sync::Mutex<Slots>)>,
    f: F,
) -> Result<(F::Output, Duration)> {
    let mut f = pin!(f);
    let has_core = || spill.is_none_or(|(gate, _)| gate.has_core());
    let first = poll_fn(|cx| {
        Poll::Ready(if has_core() {
            f.as_mut().poll(cx)
        } else {
            Poll::Pending
        })
    })
    .await;
    if let Poll::Ready(out) = first {
        return Ok((out, Duration::ZERO));
    }
    let pending_since = run.executor.now();
    let query = &run.query;
    let mut cancel = pin!(query.cancelled());
    let mut abort = query.pool().aborted();
    loop {
        // Listen before checking, so a request in between is not missed.
        let mut requested = pin!(spill.map(|(gate, _)| gate.owner().requested()));
        // Service once, then always wait on `f`, cancel and abort too: a
        // request the pass could not clear must not starve them.
        let mut in_step = false;
        if let Some((gate, slots)) = spill
            && gate.owner().pending()
        {
            in_step = service(run, &mut *slots.lock().await).await?;
        }
        let wake = poll_fn(|cx| {
            let mut asked = |cx: &mut Context<'_>| {
                let requested = requested.as_mut().as_pin_mut();
                requested.is_some_and(|r| r.poll(cx).is_ready())
            };
            let has_core = has_core();
            if !has_core && asked(cx) {
                return Poll::Ready(Wake::Spill);
            }
            if (has_core || in_step)
                && let Poll::Ready(out) = f.as_mut().poll(cx)
            {
                return Poll::Ready(Wake::Done(out));
            }
            if cancel.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Wake::Cancelled);
            }
            if let Poll::Ready(e) = abort.as_mut().poll(cx) {
                return Poll::Ready(Wake::Aborted(e));
            }
            if asked(cx) {
                return Poll::Ready(Wake::Spill);
            }
            Poll::Pending
        })
        .await;
        match wake {
            Wake::Done(out) => return Ok((out, since(&*run.executor, pending_since))),
            Wake::Cancelled => return Err(query.cancellation()),
            Wake::Aborted(e) => {
                let e = KrishivError::from(e);
                query.fail(e.clone());
                return Err(e);
            }
            Wake::Spill => {}
        }
    }
}

/// Time on `executor`'s clock since `start`.
fn since(executor: &dyn Executor, start: Instant) -> Duration {
    executor.now().saturating_duration_since(start)
}

/// Spawns one driver of `run`: `partition` is the driver's
/// scheduler-assigned globally unique partition id within its pipeline
/// group (see [`TaskContext::with_partition`]).
pub(crate) fn spawn_driver(run: Arc<PipelineRun>, partition: u32, base: u32) -> TaskHandle {
    let pipeline = run.pipeline.index;
    let query = Arc::clone(&run.query);
    let executor = Arc::clone(&run.executor);
    let q = Arc::clone(&query);
    // Made here and moved into the task, so a driver that fails to start,
    // or is aborted before its first poll, still leaves the baton; dropped
    // only after a failure is recorded, so the member left behind sees the
    // query failed rather than a fan-in nobody can run (first error wins).
    let turn = run.turn.as_ref().map(|(baton, member)| Turn {
        baton: Arc::clone(baton),
        member: *member,
    });
    let gate = DriverGate::new();
    let driver = Arc::clone(&gate);
    let body = async move {
        let _turn = turn;
        if let Err(e) = drive(run, partition, base, driver).await {
            q.fail(e);
        }
    };
    let timed = Timed {
        inner: Box::pin(body),
        stats: DriverStats {
            drivers: 1,
            ..DriverStats::default()
        },
        pipeline,
        started: None,
        threads: Vec::new(),
        query: Arc::clone(&query),
        executor: Arc::clone(&executor),
    };
    let name = crate::console::driver_task_name(query.id(), pipeline, partition);
    let (executor, task) = crate::cores::gate_driver(&executor, gate, Box::pin(timed));
    crate::console::spawn_named(executor, &query, query.class(), &name, task)
}

async fn drive(
    run: Arc<PipelineRun>,
    partition: u32,
    base: u32,
    gate: Arc<DriverGate>,
) -> Result<()> {
    Driver::new(run, partition, base, gate)?.run().await
}

/// Times every poll of a driver: the stall detector. A poll is a
/// non-yielding slice of a worker thread.
///
/// In fail-on-stall mode (tests and CI) a slice is measured without the
/// time its thread waited on a run queue (runnable, but another thread had
/// the core) and without the time its cgroup was throttled by a CPU quota
/// (runnable, but not allowed to run): that time is the machine's load, not
/// the driver's work, and counting it failed queries on loaded machines.
/// Running and blocking (a sleep or blocking I/O inside a poll) both still
/// count, except in a slice that took a major page fault: its thread blocked
/// paging code or data in from disk, which is the machine's disk and the
/// first use of those pages, not the driver's work, so a bounded time per fault
/// is left out ([`charged`]). Nor does time its cgroup reports as stalled on
/// memory (`memory.pressure`): reclaim and the throttling of a cgroup over its
/// `memory.high` put the thread to sleep inside an allocation, which is the
/// machine's memory, not the driver's work. Where the kernel does not report these, and when
/// stalls are only counted, the slice is wall time.
struct Timed {
    inner: BoxFuture<'static, ()>,
    stats: DriverStats,
    /// The pipeline the driver runs.
    pipeline: u32,
    /// When it was first polled (an offset from the query's start).
    started: Option<Duration>,
    /// The threads that polled it, each once.
    threads: Vec<u64>,
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
}

impl Future for Timed {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let before = if self.query.config().fail_on_stall {
            thread_times()
        } else {
            None
        };
        let start = self.executor.now();
        let this = &mut *self;
        if this.started.is_none() {
            this.started = Some(this.query.offset(start));
        }
        let thread = crate::metrics::thread_ordinal();
        if !this.threads.contains(&thread) {
            this.threads.push(thread);
        }
        let out = this.inner.as_mut().poll(cx);
        let slice = since(&*this.executor, start);
        this.stats.max_slice = this.stats.max_slice.max(slice);
        this.stats.busy = this.stats.busy.saturating_add(slice);
        this.query.add_busy(slice);
        let config = this.query.config();
        // Only a slice longer than the threshold can be a stall, so the
        // second sample is taken for those alone.
        let mut used = ThreadTimes::default();
        let held = if slice > config.stall_threshold {
            // `and_then`: where `before` wasn't sampled, nothing is read here.
            match before.and_then(|b| Some(thread_times()?.since(b))) {
                Some(times) => {
                    used = times;
                    charged(slice, used)
                }
                None => slice,
            }
        } else {
            slice
        };
        if held > config.stall_threshold {
            this.stats.stalls += 1;
            if config.fail_on_stall {
                this.query.fail(internal(format!(
                    "a driver ran {held:?} without yielding (stall threshold {:?}, batch size {}; \
                     slice {slice:?}, of which {:?} runnable but not running, {:?} on a CPU, {} \
                     major page faults, {:?} of its cgroup stalled on memory, {:?} on I/O)",
                    config.stall_threshold,
                    config.batch_size,
                    used.unrunnable,
                    used.on_cpu,
                    used.major_faults,
                    used.memory_stall,
                    used.io_stall
                )));
            }
        }
        out
    }
}

/// What a thread has spent so far, or in a slice ([`Self::since`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ThreadTimes {
    /// On a CPU.
    on_cpu: Duration,
    /// Ready to run but kept off a CPU.
    unrunnable: Duration,
    /// Major page faults: the thread blocked while a page came from disk.
    major_faults: u64,
    /// Time some task of the thread's cgroup was stalled on memory (reclaim,
    /// `memory.high` throttling, refaults): an upper bound of this thread's.
    memory_stall: Duration,
    /// Time some task of the thread's cgroup was stalled on I/O: an upper
    /// bound of the time this thread's major faults blocked it.
    io_stall: Duration,
}

impl ThreadTimes {
    fn since(self, before: Self) -> Self {
        Self {
            on_cpu: self.on_cpu.saturating_sub(before.on_cpu),
            unrunnable: self.unrunnable.saturating_sub(before.unrunnable),
            major_faults: self.major_faults.saturating_sub(before.major_faults),
            memory_stall: self.memory_stall.saturating_sub(before.memory_stall),
            io_stall: self.io_stall.saturating_sub(before.io_stall),
        }
    }
}

/// The most a major page fault excuses: a slow disk's read, not a sleep.
const FAULT_ALLOWANCE: Duration = Duration::from_millis(10);

/// What a slice of `slice` counts as against the stall threshold, given what
/// its thread `used` in it: all of it but the wait for a CPU, and but the time
/// off a CPU its page faults explain, up to [`FAULT_ALLOWANCE`] each (time
/// blocked on a fault isn't reported on its own). That can still hide a short
/// blocking call in a poll that faults; a longer one, or one that blocks on
/// later polls too, is caught. Only this thread's faults count: a thread waiting
/// on a lock the faulting thread holds is charged in full.
///
/// Time the cgroup stalled on memory excuses off-CPU time too. It is the larger
/// of the two excuses that counts, not their sum, so time blocked on a fault
/// that was also a memory stall is not excused twice. The stall is the
/// cgroup's, so other tasks' stalls count as well: like the summed throttled
/// time, it can only excuse more than was lost, never fail a query that was not
/// slow.
///
/// A slice that faulted is excused up to the cgroup's I/O stall as well: a
/// major fault waits on a read, and on a busy disk (a cold build beside the
/// test) one takes longer than [`FAULT_ALLOWANCE`]. The I/O stall counts only
/// when the thread faulted, so a blocking read on a worker, which faults
/// nothing, is still charged in full however busy the disk is.
fn charged(slice: Duration, used: ThreadTimes) -> Duration {
    let held = slice.saturating_sub(used.unrunnable);
    let faults = u32::try_from(used.major_faults).unwrap_or(u32::MAX);
    let fault_excuse = if faults == 0 {
        Duration::ZERO
    } else {
        FAULT_ALLOWANCE.saturating_mul(faults).max(used.io_stall)
    };
    let excuse = fault_excuse.max(used.memory_stall);
    let excused = held.saturating_sub(used.on_cpu).min(excuse);
    held.saturating_sub(excused)
}

/// This thread's [`ThreadTimes`]. On a CPU and the wait on a run queue come
/// from `/proc/thread-self/schedstat` (first two fields, nanoseconds), major
/// faults from `/proc/thread-self/stat` (0 if it can't be read). The time the
/// cgroups it belongs to were throttled by a CPU quota (`throttled_usec` of
/// each cgroup's `cpu.stat`) adds to the wait: a throttled thread is off the
/// run queue, so schedstat does not count it. The memory and I/O stalls are the
/// `some` totals of the thread's own cgroup's `memory.pressure` and
/// `io.pressure` (0 where missing): a task's stall counts in every ancestor
/// too, so the leaf already holds it.
/// `None` where the kernel does not report the run-queue wait.
///
/// The files are opened once per thread and read with `pread`: a sample
/// costs a syscall per file instead of open, statx, two reads and close.
/// Throttled time of nested cgroups is summed, which can only take away more
/// than was lost, never fail a query that was not slow.
#[cfg(unix)]
#[expect(
    clippy::disallowed_methods,
    reason = "reading pseudo-files served from memory with one pread each per poll never blocks: the only deliberate sync reads on a worker"
)]
fn thread_times() -> Option<ThreadTimes> {
    use std::os::unix::fs::FileExt;
    thread_local! {
        /// Opened by the thread it describes (`thread-self` is resolved at
        /// open), `None` where the file is missing.
        static SCHEDSTAT: Option<std::fs::File> =
            std::fs::File::open("/proc/thread-self/schedstat").ok();
        static STAT: Option<std::fs::File> = std::fs::File::open("/proc/thread-self/stat").ok();
        /// The `cpu.stat` of the thread's cgroup and each ancestor (cgroup v2).
        static CGROUP_STATS: Vec<std::fs::File> = cgroup_stats();
        /// The `memory.pressure` of the thread's own cgroup (cgroup v2).
        static MEMORY_PRESSURE: Option<std::fs::File> = cgroup_path().and_then(|dir| {
            std::fs::File::open(format!("/sys/fs/cgroup/{dir}/memory.pressure")).ok()
        });
        /// The `io.pressure` of the thread's own cgroup (cgroup v2).
        static IO_PRESSURE: Option<std::fs::File> = cgroup_path().and_then(|dir| {
            std::fs::File::open(format!("/sys/fs/cgroup/{dir}/io.pressure")).ok()
        });
    }
    /// The thread's cgroup v2 path below `/sys/fs/cgroup`, without slashes
    /// at either end (empty for the root).
    fn cgroup_path() -> Option<String> {
        let text = std::fs::read_to_string("/proc/thread-self/cgroup").ok()?;
        let path = text.lines().find_map(|l| l.strip_prefix("0::"))?;
        Some(path.trim_matches('/').to_owned())
    }
    fn cgroup_stats() -> Vec<std::fs::File> {
        let Some(mut dir) = cgroup_path() else {
            return Vec::new();
        };
        let mut files = Vec::new();
        loop {
            if !dir.is_empty()
                && let Ok(f) = std::fs::File::open(format!("/sys/fs/cgroup/{dir}/cpu.stat"))
            {
                files.push(f);
            }
            match dir.rfind('/') {
                Some(i) => dir.truncate(i),
                None if dir.is_empty() => break,
                None => dir.clear(),
            }
        }
        files
    }
    let (on_cpu, waited) = SCHEDSTAT.with(|file| {
        let mut buf = [0u8; 128];
        let n = file.as_ref()?.read_at(&mut buf, 0).ok()?;
        let mut fields = std::str::from_utf8(&buf[..n]).ok()?.split_whitespace();
        let on_cpu: u64 = fields.next()?.parse().ok()?;
        let waited: u64 = fields.next()?.parse().ok()?;
        Some((Duration::from_nanos(on_cpu), Duration::from_nanos(waited)))
    })?;
    let major_faults = STAT.with(|file| {
        let mut buf = [0u8; 1024];
        let n = file.as_ref()?.read_at(&mut buf, 0).ok()?;
        major_faults(std::str::from_utf8(&buf[..n]).ok()?)
    });
    let throttled = CGROUP_STATS.with(|files| {
        let mut total = Duration::ZERO;
        for file in files {
            let mut buf = [0u8; 1024];
            let Ok(n) = file.read_at(&mut buf, 0) else {
                continue;
            };
            let micros: u64 = std::str::from_utf8(&buf[..n])
                .ok()
                .and_then(|t| t.lines().find_map(|l| l.strip_prefix("throttled_usec ")))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
            total += Duration::from_micros(micros);
        }
        total
    });
    let pressure = |file: &Option<std::fs::File>| {
        let mut buf = [0u8; 256];
        let n = file.as_ref()?.read_at(&mut buf, 0).ok()?;
        pressure_some_total(std::str::from_utf8(&buf[..n]).ok()?)
    };
    let memory_stall = MEMORY_PRESSURE.with(pressure);
    let io_stall = IO_PRESSURE.with(pressure);
    Some(ThreadTimes {
        on_cpu,
        unrunnable: waited + throttled,
        major_faults: major_faults.unwrap_or(0),
        memory_stall: memory_stall.unwrap_or_default(),
        io_stall: io_stall.unwrap_or_default(),
    })
}

/// The `total=` (microseconds) of the `some` line of a pressure file such as
/// `memory.pressure`: the time at least one task stalled.
#[cfg(unix)]
fn pressure_some_total(text: &str) -> Option<Duration> {
    let line = text.lines().find_map(|l| l.strip_prefix("some "))?;
    let micros = line
        .split_whitespace()
        .find_map(|f| f.strip_prefix("total="))?;
    Some(Duration::from_micros(micros.parse().ok()?))
}

/// `majflt` of a `/proc/<pid>/stat` line: the tenth field after the command,
/// which is in parentheses and may hold spaces or parentheses itself.
#[cfg(unix)]
fn major_faults(stat: &str) -> Option<u64> {
    let (_, fields) = stat.rsplit_once(") ")?;
    fields.split_whitespace().nth(9)?.parse().ok()
}

/// Non-Unix targets have no `/proc/thread-self/schedstat`: there is no
/// wait to subtract, so slices are wall time.
#[cfg(not(unix))]
fn thread_times() -> Option<ThreadTimes> {
    None
}

impl Drop for Timed {
    fn drop(&mut self) {
        let stats = std::mem::take(&mut self.stats);
        self.query.merge_metrics(|m| m.drivers.merge(&stats));
        let slices = (stats.max_slice, stats.stalls);
        // A driver never polled (cancelled before it started) ran nowhere.
        if let Some(started) = self.started {
            let ended = self.query.offset(self.executor.now());
            self.query
                .record_driver(self.pipeline, started, ended, &self.threads, slices);
        }
    }
}

/// An operator's or the sink's context and local state (`None` once the
/// sink state is combined, once an operator's output is no longer wanted,
/// and while an operator's `end_input` or `flush` step runs, `busy`).
struct Slot {
    ctx: Arc<TaskContext>,
    local: Option<LocalState>,
    /// The state is out of the slot for a step in progress: spill requests
    /// for it wait until the step ends.
    busy: bool,
    /// The small batches held for this operator or sink
    /// (`krishiv.exec.coalesceInput`, see [`coalescers`]).
    coalesce: Option<InputCoalesce>,
}

/// The driver's operator and sink state. It sits behind an async mutex only
/// so the spill service can borrow it from inside `SpillOwner::reserve`;
/// the mutex is never contended.
struct Slots {
    /// Every memory consumer the driver owns, one slot each: the source at
    /// 0 (its state stays in the driver, so `local` is `None`), operators
    /// `1..=n`, the sink at `n + 1`.
    slots: Vec<Slot>,
    /// Source at 0, operators `1..=n`, sink at `n + 1`.
    metrics: Vec<OperatorMetrics>,
    /// Time spent in [`service`] over every slot, so a wait can leave out
    /// the spills the driver ran during it.
    service_time: Duration,
}

impl Slots {
    fn slot(&mut self, k: usize) -> Result<&mut Slot> {
        self.slots
            .get_mut(k)
            .ok_or_else(|| internal(format!("no operator slot {k}")))
    }
}

/// What a driver waits for.
#[derive(Clone, Copy)]
enum Blocked {
    Sink,
    Memory,
}

struct Driver {
    run: Arc<PipelineRun>,
    gate: Arc<DriverGate>,
    source_local: LocalState,
    slots: tokio::sync::Mutex<Slots>,
    /// Inputs in flight, by operator index (`n` = the sink).
    stack: Vec<(usize, Batch)>,
    /// The slot holding grant credit from the last `NeedMemory`.
    credit: Option<usize>,
    /// The wait in progress, timed even if the driver is aborted in it.
    /// The slot, what it waits on, since when, and the driver's
    /// [`Slots::service_time`] then.
    waiting: Option<(usize, Blocked, Instant, Duration)>,
    batches: u64,
    yields: u64,
    /// The source position last reported to the sink.
    position: Option<u64>,
    /// The driver's baton and member index in a deterministic fan-in, if it
    /// takes turns (its [`Turn`] guard is held by the driver's task).
    turn: Option<(Arc<Baton>, usize)>,
    /// The scheduler-assigned partition id (the lane is `partition - first`).
    partition: u32,
    /// The driver has no coalescers yet and its sink may allow them later
    /// ([`Sink::may_coalesce_later`](crate::operator::Sink::may_coalesce_later)).
    coalesce_later: bool,
}

impl Driver {
    fn new(
        run: Arc<PipelineRun>,
        partition: u32,
        base: u32,
        gate: Arc<DriverGate>,
    ) -> Result<Self> {
        let ctx = |id, name| {
            TaskContext::new(
                Arc::clone(&run.query),
                Arc::clone(&run.executor),
                Arc::clone(gate.owner()),
                id,
                name,
            )
            .with_partition(partition)
            .with_lane(run.lanes.map(|(first, count)| Lane {
                index: (partition - first) as usize,
                count,
                contiguous: run.pipeline.sink.1.keeps_source_order(),
            }))
            .with_partition_base(base)
        };
        let p = &run.pipeline;
        let (source_id, source) = &p.source;
        let source_ctx = Arc::new(ctx(*source_id, source.name()));
        let mut source_local = source.local_state(&source_ctx, &run.source_global)?;
        let mut slots = Vec::with_capacity(p.operators.len() + 2);
        slots.push(Slot {
            ctx: source_ctx,
            local: None,
            busy: false,
            coalesce: None,
        });
        for (k, (id, op)) in p.operators.iter().enumerate() {
            let mut c = ctx(*id, op.name())
                .with_numbering_base(run.operator_bases.get(k).copied().unwrap_or(base));
            if let Some(Some(state)) = run.operator_deps.get(k) {
                c = c.with_dependency(Arc::clone(state));
            }
            let c = Arc::new(c);
            let local = op.local_state(&c)?;
            slots.push(Slot {
                ctx: c,
                local: Some(local),
                busy: false,
                coalesce: None,
            });
        }
        let (sink_id, sink) = &p.sink;
        let c = Arc::new(
            ctx(*sink_id, sink.name()).with_numbering_base(
                run.operator_bases
                    .get(p.operators.len())
                    .copied()
                    .unwrap_or(base),
            ),
        );
        let local = sink.local_state(&c, &run.sink_global)?;
        if let Some(turn) = sink.scan_turn(&local) {
            let claims = crate::operator::ClaimReport::new(
                Arc::clone(sink),
                Arc::clone(&run.sink_global),
                c.partition(),
            );
            source.set_turn(&mut source_local, turn, claims);
        }
        slots.push(Slot {
            ctx: c,
            local: Some(local),
            busy: false,
            coalesce: None,
        });
        let metrics = vec![OperatorMetrics::default(); p.operators.len() + 2];
        coalescers(&run, &mut slots);
        let coalesce_later = run.query.config().coalesce_input
            && !sink.coalesce_input()
            && sink.may_coalesce_later();
        Ok(Self {
            coalesce_later,
            source_local,
            slots: tokio::sync::Mutex::new(Slots {
                slots,
                metrics,
                service_time: Duration::ZERO,
            }),
            stack: Vec::new(),
            credit: None,
            waiting: None,
            batches: 0,
            yields: 0,
            position: None,
            turn: run.turn.clone(),
            partition,
            gate,
            run,
        })
    }

    fn metrics(&mut self, k: usize) -> &mut OperatorMetrics {
        &mut self.slots.get_mut().metrics[k]
    }

    /// Adds the wait in progress, if any, to its slot's metrics, less the
    /// time the driver spent spilling during it (counted as spill time).
    fn end_wait(&mut self) {
        if let Some((k, what, start, serviced)) = self.waiting.take() {
            let spilling = self.slots.get_mut().service_time.saturating_sub(serviced);
            let waited = since(&*self.run.executor, start).saturating_sub(spilling);
            let m = self.metrics(k);
            match what {
                Blocked::Sink => m.blocked_on_sink += waited,
                Blocked::Memory => m.blocked_on_memory += waited,
            }
        }
    }

    /// Starts a wait of slot `k` on `what`.
    fn start_wait(&mut self, k: usize, what: Blocked) {
        let serviced = self.slots.get_mut().service_time;
        self.waiting = Some((k, what, self.run.executor.now(), serviced));
    }

    async fn run(mut self) -> Result<()> {
        let run = Arc::clone(&self.run);
        let source = &run.pipeline.source.1;
        // The first operator whose buffered output is still wanted.
        let mut finish_from = 0;
        // A source's blocking-pool work (a sort's merge) is its compute.
        let ctx = Arc::clone(&self.slots.get_mut().slot(0)?.ctx);
        self.take_turn().await?;
        loop {
            self.boundary().await?;
            let start = run.executor.now();
            let ran = ctx.blocking_time();
            let (next, waited) = pause(
                &run,
                Some((&self.gate, &self.slots)),
                source.get_data(&mut self.source_local, &run.source_global),
            )
            .await?;
            let elapsed = since(&*run.executor, start);
            self.metrics(0)
                .step(elapsed, waited, ctx.blocking_time().saturating_sub(ran));
            let next = next?;
            let Some(batch) = next else { break };
            self.report_position()?;
            self.metrics(0).output(batch.num_rows());
            self.batches += 1;
            if let Some(from) = self.push(0, batch).await? {
                finish_from = from;
                break;
            }
            self.yield_now().await?;
        }
        self.finish_operators(finish_from).await?;
        let sink = &run.pipeline.sink.1;
        let k = run.pipeline.operators.len() + 1;
        // Logical partitions combine in lane order, so partial aggregates, builds and
        // runs merge the same way on every run. The guard is made after this lane's turn
        // came, and lets the next lane go when its combine ends or fails. A lane that fails
        // earlier (source, operators) never passes: the higher lanes stay parked until the
        // query's failure cancels the query and the drivers are aborted.
        let _lane = match (&run.combine_order, run.lanes) {
            (Some(order), Some((first, _))) if !sink.combine_unordered() => {
                let lane = (self.partition - first) as usize;
                // The sink state stays in its slot while this lane waits, and spill
                // requests are still served, so a lane waiting here can free memory
                // for the lane it waits on.
                pause(&run, Some((&self.gate, &self.slots)), order.wait(lane)).await?;
                Some(LanePass {
                    order: Arc::clone(order),
                    lane,
                })
            }
            _ => None,
        };
        let local = self.slots.get_mut().slot(k)?.local.take();
        let local = local.ok_or_else(|| internal("sink state combined twice".to_owned()))?;
        sink.combine(local, &run.sink_global)?;
        drop(_lane);
        if run.countdown.arrive() {
            self.boundary().await?;
            let start = run.executor.now();
            let ctx = Arc::clone(&self.slots.get_mut().slot(k)?.ctx);
            let ran = ctx.blocking_time();
            let finalize = sink.finalize(&run.sink_global, &ctx);
            let (out, waited) = pause(&run, Some((&self.gate, &self.slots)), finalize).await?;
            let elapsed = since(&*run.executor, start);
            self.metrics(k)
                .step(elapsed, waited, ctx.blocking_time().saturating_sub(ran));
            out?;
        }
        Ok(())
    }

    /// Waits until this driver holds its fan-in's baton, if it takes turns.
    async fn take_turn(&mut self) -> Result<()> {
        let Some((baton, member)) = self.turn.clone() else {
            return Ok(());
        };
        let run = Arc::clone(&self.run);
        let (held, _) = pause(&run, Some((&self.gate, &self.slots)), baton.acquire(member)).await?;
        if held {
            Ok(())
        } else {
            // Only a member that failed leaves the others stuck: its error
            // (already recorded) wins over this one.
            run.query.check_cancelled()?;
            Err(internal(
                "every member of a deterministic fan-in waits at a closed flush barrier".to_owned(),
            ))
        }
    }

    /// Tells the sink when the source moved to another morsel (see
    /// [`Sink::position`](crate::operator::Sink::position)).
    fn report_position(&mut self) -> Result<()> {
        let run = Arc::clone(&self.run);
        let position = run.pipeline.source.1.position(&self.source_local);
        if position == self.position {
            return Ok(());
        }
        self.position = position;
        if let Some(p) = position {
            let k = run.pipeline.operators.len() + 1;
            let slots = self.slots.get_mut();
            let local = slots.slot(k)?.local.as_mut();
            let local = local.ok_or_else(|| internal("sink state missing".to_owned()))?;
            run.pipeline.sink.1.position(local, &run.sink_global, p);
        }
        Ok(())
    }

    async fn yield_now(&mut self) -> Result<()> {
        self.yields += 1;
        tokio::task::yield_now().await;
        self.on_core().await
    }

    /// The batch-boundary checks: abort, cancel, spill requests.
    async fn boundary(&mut self) -> Result<()> {
        let run = Arc::clone(&self.run);
        run.query.pool().check_aborted()?;
        run.query.check_cancelled()?;
        // Under memory pressure, return this thread's freed memory to the
        // OS (the host's release hook; see `krishiv_memory::set_release_hook`).
        krishiv_memory::release_if_pressured_here();
        if self.gate.owner().pending() {
            let serviced = service(&run, self.slots.get_mut());
            pause(&run, None, serviced).await?.0?;
            self.on_core().await?;
        }
        Ok(())
    }

    /// Goes on only on a core of the query, wherever a poll without one may
    /// have come this far; until then it still answers spill requests.
    async fn on_core(&mut self) -> Result<()> {
        if !self.gate.has_core() {
            let run = Arc::clone(&self.run);
            pause(&run, Some((&self.gate, &self.slots)), self.gate.core()).await?;
        }
        Ok(())
    }

    /// Returns grant credit a retried call did not take.
    fn settle_credit(&mut self) {
        if let Some(k) = self.credit.take()
            && let Ok(slot) = self.slots.get_mut().slot(k)
            && let Some(m) = slot.ctx.registered()
        {
            m.consumer().settle_grant();
        }
    }

    /// Drains the buffered output ([`Operator::finish`]) of operators
    /// `from..` in pipeline order through the operators after each into the
    /// sink, each followed by its flush phase if it needs one. An operator
    /// upstream of one that returned `Finished` is not asked; one downstream
    /// still is.
    ///
    /// [`Operator::finish`]: crate::Operator::finish
    async fn finish_operators(&mut self, mut from: usize) -> Result<()> {
        let run = Arc::clone(&self.run);
        self.release_unwanted(from);
        for (i, (_, op)) in run.pipeline.operators.iter().enumerate() {
            if i >= from
                && let Some(next) = self.drain(i).await?
            {
                from = next;
            }
            while i >= from {
                self.boundary().await?;
                let out = {
                    let slots = self.slots.get_mut();
                    let local = slots.slots[i + 1].local.as_mut();
                    let local =
                        local.ok_or_else(|| internal("operator state missing".to_owned()))?;
                    let start = run.executor.now();
                    let out = op.finish(local);
                    slots.metrics[i + 1].compute_time += since(&*run.executor, start);
                    out?
                };
                let Some(b) = out else { break };
                self.metrics(i + 1).output(b.num_rows());
                if let Some(next) = self.push(i + 1, b).await? {
                    from = next;
                }
                self.yield_now().await?;
            }
            if let Some(barrier) = run.barriers.get(i).filter(|_| op.needs_flush()) {
                let barrier = Arc::clone(barrier);
                from = self.flush(i, &barrier, from).await?;
            }
            self.release_unwanted(from);
        }
        let n = run.pipeline.operators.len();
        if from <= n {
            self.drain(n).await?;
        }
        Ok(())
    }

    /// Drops the state of operators `..from`, whose output is no longer
    /// wanted: their memory goes back at once, and work they share with the
    /// other drivers (a hash join's claimed grace partition) is given up
    /// before this driver waits at a later operator's flush barrier, where
    /// a driver waiting for that work would otherwise wait forever.
    fn release_unwanted(&mut self, from: usize) {
        let slots = self.slots.get_mut();
        for slot in slots.slots.iter_mut().skip(1).take(from) {
            slot.coalesce = None;
        }
        let n = slots.slots.len().saturating_sub(2);
        for slot in slots.slots.iter_mut().skip(1).take(from.min(n)) {
            if slot.local.take().is_some()
                && let Some(m) = slot.ctx.registered()
            {
                m.signal().set_spillable_bytes(0);
            }
        }
    }

    /// Takes operator `i`'s state out of its slot for a step that may wait
    /// (`end_input`, `flush`), so the driver can service spill requests for
    /// its other consumers meanwhile.
    fn take_local(&mut self, i: usize) -> Result<(Arc<TaskContext>, LocalState)> {
        let slot = self.slots.get_mut().slot(i + 1)?;
        let local = slot.local.take();
        let local = local.ok_or_else(|| internal("operator state missing".to_owned()))?;
        slot.busy = true;
        Ok((Arc::clone(&slot.ctx), local))
    }

    fn put_local(&mut self, i: usize, local: LocalState) -> Result<()> {
        let slot = self.slots.get_mut().slot(i + 1)?;
        slot.local = Some(local);
        slot.busy = false;
        Ok(())
    }

    /// The flush phase of operator `i` (see
    /// [`Operator::needs_flush`](crate::Operator::needs_flush)); every
    /// driver arrives at its barrier exactly once, also when operator `i`'s
    /// output is no longer wanted (`i < from`). Returns the new `from`.
    async fn flush(&mut self, i: usize, barrier: &Arc<Barrier>, mut from: usize) -> Result<usize> {
        let run = Arc::clone(&self.run);
        let Some((_, op)) = run.pipeline.operators.get(i) else {
            return Ok(from);
        };
        if i < from {
            barrier.arrive();
            return Ok(from);
        }
        let (ctx, mut local) = self.take_local(i)?;
        let spill = Some((&*self.gate, &self.slots));
        let ended = pause(&run, spill, op.end_input(&mut local, &ctx)).await;
        self.put_local(i, local)?;
        ended?.0?;
        barrier.arrive();
        // Taking turns, a driver at a closed barrier hands the baton on and
        // gets it back once the barrier has opened.
        if let Some((baton, member)) = &self.turn
            && !barrier.is_open()
        {
            baton.pass(*member, Arc::clone(barrier));
            self.take_turn().await?;
        }
        pause(&run, Some((&self.gate, &self.slots)), barrier.wait()).await?;
        while i >= from {
            self.boundary().await?;
            let start = run.executor.now();
            let (ctx, mut local) = self.take_local(i)?;
            let ran = ctx.blocking_time();
            let spill = Some((&*self.gate, &self.slots));
            let out = pause(&run, spill, op.flush(&mut local, &ctx)).await;
            self.put_local(i, local)?;
            let (out, waited) = out?;
            let elapsed = since(&*run.executor, start);
            self.metrics(i + 1)
                .step(elapsed, waited, ctx.blocking_time().saturating_sub(ran));
            let out = out?;
            self.on_core().await?;
            match out {
                FlushOutput::Done => break,
                FlushOutput::Continue => {}
                FlushOutput::NeedMemory { bytes } => {
                    self.reserve_or_fall_back(i + 1, bytes).await?;
                }
                FlushOutput::Batch(b) => {
                    self.metrics(i + 1).output(b.num_rows());
                    if let Some(next) = self.push(i + 1, b).await? {
                        from = next;
                    }
                }
            }
            self.yield_now().await?;
        }
        Ok(from)
    }

    /// Pushes a batch into operator `start` (the sink if `start` is the
    /// operator count) and on through the pipeline. Once the pipeline needs
    /// no more input, returns the first operator whose buffered output is
    /// still wanted: the one after the last that returned `Finished`, or the
    /// operator count when the sink finished.
    async fn push(&mut self, start: usize, batch: Batch) -> Result<Option<usize>> {
        self.enqueue(start, batch)?;
        self.run_stack().await
    }

    /// Pushes `batch`, already past operator `start`'s coalescer, through
    /// operators `start..` into the sink.
    async fn push_held(&mut self, start: usize, batch: Batch) -> Result<Option<usize>> {
        self.stack.push((start, batch));
        self.run_stack().await
    }

    /// Operator `k`'s coalescer (`n`: the sink's), if it has one.
    fn coalescer(&mut self, k: usize) -> Option<&mut InputCoalesce> {
        let slot = self.slots.get_mut().slots.get_mut(k + 1)?;
        slot.coalesce.as_mut()
    }

    /// Queues `batch` as operator `k`'s input (`n`: the sink's), through its
    /// coalescer if it has one: the batches that coalescer makes ready, in
    /// order (the stack runs its top first).
    fn enqueue(&mut self, k: usize, batch: Batch) -> Result<()> {
        let Some(c) = self.coalescer(k) else {
            self.stack.push((k, batch));
            return Ok(());
        };
        c.push(batch);
        let ready: Vec<Batch> = std::iter::from_fn(|| c.pop_ready()).collect();
        self.stack.extend(ready.into_iter().rev().map(|b| (k, b)));
        Ok(())
    }

    /// Runs the batches on the stack through the operators into the sink.
    /// Returns the index of the operator (or `n`, the sink) that finished,
    /// if one did.
    async fn run_stack(&mut self) -> Result<Option<usize>> {
        let run = Arc::clone(&self.run);
        let ops = &run.pipeline.operators;
        let n = ops.len();
        let mut finished: Option<usize> = None;
        let mut outputs = 0u32;
        while let Some(top) = self.stack.last() {
            let i = top.0;
            if i == n {
                if let Some((_, b)) = self.stack.pop()
                    && self.sink(b).await?
                {
                    finished = Some(n);
                    // A finished sink takes no held rows either.
                    if let Some(slot) = self.slots.get_mut().slots.get_mut(n + 1) {
                        slot.coalesce = None;
                    }
                    self.stack.clear();
                }
                continue;
            }
            let rows = top.1.num_rows();
            let out = {
                let slots = self.slots.get_mut();
                let local = slots.slots[i + 1].local.as_mut();
                let local = local.ok_or_else(|| internal("operator state missing".to_owned()))?;
                let start = run.executor.now();
                let out = ops[i].1.execute(&top.1, local);
                slots.metrics[i + 1].compute_time += since(&*run.executor, start);
                out?
            };
            if let OperatorOutput::NeedMemory { bytes } = out {
                self.reserve(i + 1, bytes).await?;
                continue;
            }
            self.settle_credit();
            match out {
                OperatorOutput::NeedMoreInput(b) => {
                    self.stack.pop();
                    self.metrics(i + 1).input(rows);
                    self.forward(i, b)?;
                }
                OperatorOutput::HaveMoreOutput(b) => {
                    self.forward(i, Some(b))?;
                    outputs += 1;
                    if outputs.is_multiple_of(YIELD_EVERY_OUTPUTS) {
                        self.boundary().await?;
                        self.yield_now().await?;
                    }
                }
                OperatorOutput::Finished(b) => {
                    // Nothing upstream of `i` is needed any more.
                    self.stack.clear();
                    self.metrics(i + 1).input(rows);
                    self.forward(i, b)?;
                    finished = Some(finished.map_or(i + 1, |f| f.max(i + 1)));
                }
                OperatorOutput::NeedMemory { .. } => {}
            }
        }
        Ok(finished)
    }

    /// Queues operator `i`'s output for operator `i + 1`.
    fn forward(&mut self, i: usize, batch: Option<Batch>) -> Result<()> {
        if let Some(b) = batch {
            self.metrics(i + 1).output(b.num_rows());
            self.enqueue(i + 1, b)?;
        }
        Ok(())
    }

    /// Sends the rows held for operator `k` (`n`: the sink) on through it.
    /// Returns the new `from` if an operator finished.
    async fn drain(&mut self, k: usize) -> Result<Option<usize>> {
        let mut finished = None;
        let Some(c) = self.coalescer(k) else {
            return Ok(None);
        };
        c.flush();
        while let Some(b) = self.coalescer(k).and_then(InputCoalesce::pop_ready) {
            if let Some(f) = self.push_held(k, b).await? {
                finished = Some(f);
                // Operator `k` (or the sink, `n`) wants no more rows: what
                // it still holds goes with its state (`release_unwanted`).
                if f > k {
                    break;
                }
            }
        }
        Ok(finished)
    }

    /// Sinks one batch; `true` if the sink is finished.
    async fn sink(&mut self, batch: Batch) -> Result<bool> {
        let run = Arc::clone(&self.run);
        let sink = &run.pipeline.sink.1;
        let k = run.pipeline.operators.len() + 1;
        let rows = batch.num_rows();
        loop {
            let status = {
                let slots = self.slots.get_mut();
                let local = slots.slot(k)?.local.as_mut();
                let local = local.ok_or_else(|| internal("sink state missing".to_owned()))?;
                let start = run.executor.now();
                // A cheap clone (shared buffers): `NeedMemory` retries the same batch.
                let status = sink.sink(batch.clone(), local, &run.sink_global);
                slots.metrics[k].compute_time += since(&*run.executor, start);
                status?
            };
            if let SinkStatus::NeedMemory { bytes } = status {
                self.reserve(k, bytes).await?;
                continue;
            }
            self.settle_credit();
            self.metrics(k).input(rows);
            if self.coalesce_later {
                let slots = self.slots.get_mut();
                let now = slots
                    .slot(k)?
                    .local
                    .as_ref()
                    .is_some_and(|l| sink.coalesce_input_now(l));
                if now {
                    self.coalesce_later = false;
                    start_coalescing(&run, &mut slots.slots);
                }
            }
            return Ok(match status {
                SinkStatus::Finished => true,
                SinkStatus::Blocked(space) => {
                    self.start_wait(k, Blocked::Sink);
                    // Only a wait for another driver's turn parks the
                    // source; a full channel or writer does not.
                    let turn = self
                        .slots
                        .get_mut()
                        .slot(k)?
                        .local
                        .as_ref()
                        .is_some_and(|l| sink.waits_on_turn(l));
                    let source = &run.pipeline.source.1;
                    if turn {
                        source.parked(&self.source_local, true);
                    }
                    let waited = pause(&run, Some((&self.gate, &self.slots)), space).await;
                    if turn {
                        source.parked(&self.source_local, false);
                    }
                    self.end_wait();
                    waited?;
                    false
                }
                SinkStatus::NeedMoreInput | SinkStatus::NeedMemory { .. } => false,
            });
        }
    }

    /// `NeedMemory` from slot `k`: reserve the bytes the cooperative way
    /// (self-spill, then arbitration while servicing this driver's own spill
    /// requests) and park them as the slot's grant credit.
    /// `bytes` is the operator's whole shortfall; credit the consumer
    /// still holds (an earlier grant its own spill service, run during the
    /// wait, made it unable to use) counts toward it, so a retry never asks
    /// twice for the same bytes.
    async fn reserve(&mut self, k: usize, bytes: usize) -> Result<()> {
        let credit = self
            .slots
            .get_mut()
            .slot(k)?
            .ctx
            .consumer()
            .consumer()
            .credit();
        let bytes = if credit < bytes {
            bytes - credit
        } else {
            bytes
        };
        let granted = self.reserve_with(k, bytes, true).await?;
        if granted.is_ok() {
            self.credit = Some(k);
        }
        granted.map_err(KrishivError::from)
    }

    /// `FlushOutput::NeedMemory` from slot `k`: as [`reserve`](Self::reserve)
    /// but never aborting a query, and the credit is the operator's to
    /// manage. When spills cannot make room the step finds no new credit
    /// and takes its fallback.
    async fn reserve_or_fall_back(&mut self, k: usize, bytes: usize) -> Result<()> {
        match self.reserve_with(k, bytes, false).await? {
            Ok(()) | Err(MemoryError::Exhausted { .. }) => Ok(()),
            Err(e) => Err(KrishivError::from(e)),
        }
    }

    /// Reserves `bytes` for slot `k`'s consumer, parking the grant as its
    /// credit in the same step; `may_abort` lets the arbitrator abort a
    /// query. The outer error is the driver's own (cancelled, failed).
    async fn reserve_with(
        &mut self,
        k: usize,
        bytes: usize,
        may_abort: bool,
    ) -> Result<Result<(), MemoryError>> {
        let run = Arc::clone(&self.run);
        let consumer = Arc::clone(self.slots.get_mut().slot(k)?.ctx.consumer().consumer());
        self.start_wait(k, Blocked::Memory);
        let slots = &self.slots;
        let run_ref = &*run;
        let service = || async move {
            let mut guard = slots.lock().await;
            if let Err(e) = service(run_ref, &mut guard).await {
                run_ref.query.fail(e);
            }
        };
        let owner = self.gate.owner();
        let reserved = async move {
            if may_abort {
                owner.reserve_for(&consumer, bytes, service).await
            } else {
                owner
                    .reserve_for_without_abort(&consumer, bytes, service)
                    .await
            }
        };
        let reserved = pause(run_ref, None, reserved).await;
        self.end_wait();
        // On an error from here, or from the retry, the grant stays
        // unsettled until the consumer unregisters with the failed task;
        // rounds of the query's other drivers see the abort first.
        let granted = reserved?.0;
        run.query.check_cancelled()?;
        self.on_core().await?;
        Ok(granted)
    }
}

/// The driver's coalescers, by operator index (`n` = the sink): in a
/// pipeline whose sink [allows it](crate::operator::Sink::coalesce_input),
/// one for the sink and one for each operator that
/// [asks](crate::operator::Operator::coalesce_input) (a sink that allows it
/// ignores the source positions it is told, so rows held past a position report are harmless). None under
/// `krishiv.exec.coalesceInput=false`.
fn coalescers(run: &PipelineRun, slots: &mut [Slot]) {
    let config = run.query.config();
    if config.coalesce_input && run.pipeline.sink.1.coalesce_input() {
        start_coalescing(run, slots);
    }
}

/// Gives the sink and each operator that asks a coalescer (see
/// [`coalescers`]); also when a driver's sink
/// [allows it later](crate::operator::Sink::coalesce_input_now).
fn start_coalescing(run: &PipelineRun, slots: &mut [Slot]) {
    let p = &run.pipeline;
    let config = run.query.config();
    let wants = p
        .operators
        .iter()
        .map(|(_, op)| op.coalesce_input())
        .chain(std::iter::once(true));
    let max_bytes = held_max_bytes(run.query.pool().effective_limit());
    for (slot, wants) in slots.iter_mut().skip(1).zip(wants) {
        if wants {
            slot.coalesce = Some(InputCoalesce::new(config.batch_size, max_bytes));
        }
    }
}

/// Spills every slot whose consumer has a pending request, on the owning
/// driver, and completes every request it finds: one pass over every
/// consumer the driver owns, so no request is left pending (a source has no
/// spill hook and frees 0), except one to an operator whose step is in
/// progress. Returns whether it left such a request.
async fn service(run: &PipelineRun, slots: &mut Slots) -> Result<bool> {
    let n = run.pipeline.operators.len();
    let mut in_step = false;
    for k in 0..=n + 1 {
        let slot = slots.slot(k)?;
        let Some(m) = slot.ctx.registered() else {
            continue;
        };
        if m.signal().spill_requested().is_none() {
            continue;
        }
        let op = k.checked_sub(1).and_then(|i| run.pipeline.operators.get(i));
        // A step of this operator is in progress: it is serviced at the
        // next batch boundary, once the step ended (not begun until then,
        // so the arbitrator's wait for it stays bounded).
        if slot.local.is_none() && slot.busy && op.is_some() {
            in_step = true;
            continue;
        }
        // From here the request is being serviced: the arbitrator awaits
        // it without a deadline, and an error completes it with 0 bytes.
        let Some(service) = m.signal().begin() else {
            continue;
        };
        let target = service.target();
        let started = run.executor.now();
        let freed = match (k, slot.local.as_mut(), op) {
            // Sources have no spill hook; an operator whose state is gone
            // (no longer wanted) has freed its memory with it.
            (0, _, _) | (_, None, Some(_)) => 0,
            (_, Some(local), Some((_, op))) => op.spill(local, target, &slot.ctx).await?,
            (_, Some(local), None) => run.pipeline.sink.1.spill(local, target, &slot.ctx).await?,
            // Combined (finalize runs): the sink's state is global now.
            (_, None, _) => {
                let sink = &run.pipeline.sink.1;
                sink.spill_global(&run.sink_global, target, &slot.ctx)
                    .await?
            }
        };
        service.complete(freed);
        let took = since(&*run.executor, started);
        slots.service_time += took;
        let metrics = &mut slots.metrics[k];
        metrics.spill_time += took;
        metrics.spills += 1;
        metrics.spilled_bytes += freed as u64;
    }
    Ok(in_step)
}

impl Drop for Driver {
    /// Merges this driver's counters into the query, once, on every path
    /// (success, error, cancel, abort).
    fn drop(&mut self) {
        self.end_wait();
        let p = &self.run.pipeline;
        let ids: Vec<_> = std::iter::once(p.source.0)
            .chain(p.operators.iter().map(|(id, _)| *id))
            .chain(std::iter::once(p.sink.0))
            .collect();
        let slots = self.slots.get_mut();
        slots.metrics[0].morsels += p.source.1.morsels_claimed(&self.source_local);
        for (k, slot) in slots.slots.iter().enumerate() {
            // Per-driver peak. `QueryContext::metrics` overwrites it for local queries with the
            // concurrent peak over all consumers of the operator; task metrics merged directly
            // (distributed folds) still carry this value.
            if let Some(m) = slot.ctx.registered() {
                slots.metrics[k].peak_reserved = m.consumer().peak() as u64;
            }
        }
        let metrics = std::mem::take(&mut slots.metrics);
        let stats = DriverStats {
            batches: self.batches,
            yields: self.yields,
            ..DriverStats::default()
        };
        self.run.query.merge_metrics(|m| {
            for (id, mut om) in ids.into_iter().zip(metrics) {
                om.as_driver();
                m.operators.entry(id).or_default().metrics.merge(&om);
            }
            m.drivers.merge(&stats);
        });
    }
}

#[cfg(all(test, not(loom)))]
mod stall_tests {
    use super::*;

    const fn ms(v: u64) -> Duration {
        Duration::from_millis(v)
    }

    #[test]
    fn a_slice_is_charged_its_blocking_unless_it_paged_something_in() {
        let used = |on_cpu, unrunnable, major_faults| ThreadTimes {
            on_cpu: ms(on_cpu),
            unrunnable: ms(unrunnable),
            major_faults,
            memory_stall: Duration::ZERO,
            io_stall: Duration::ZERO,
        };
        // Work and blocking count, the wait for a CPU doesn't.
        assert_eq!(charged(ms(50), used(2, 8, 0)), ms(42));
        assert_eq!(charged(ms(50), used(50, 0, 0)), ms(50));
        // Page faults excuse what they could have blocked it for.
        assert_eq!(charged(ms(157), used(3, 0, 52)), ms(3));
        assert_eq!(charged(ms(13), used(3, 0, 1)), ms(3));
        // Not a long sleep beside one fault, and not the CPU's own time.
        assert_eq!(charged(ms(10_000), used(3, 0, 1)), ms(9_990));
        assert_eq!(charged(ms(90), used(80, 0, 1)), ms(80));
        assert_eq!(charged(ms(200), used(150, 0, 2)), ms(180));
        // More waiting than the slice measured.
        assert_eq!(charged(ms(1), used(0, 2, 0)), ms(0));
    }

    #[test]
    fn memory_stall_excuses_off_cpu_time_once() {
        let ms = Duration::from_millis;
        let used = |on_cpu, major_faults, memory_stall| ThreadTimes {
            on_cpu: ms(on_cpu),
            unrunnable: Duration::ZERO,
            major_faults,
            memory_stall: ms(memory_stall),
            io_stall: Duration::ZERO,
        };
        // An allocation throttled over memory.high: 840 ms asleep, 2 ms on a CPU.
        assert_eq!(charged(ms(851), used(2, 1, 849)), ms(2));
        // Not the CPU's own time, and not past the stall.
        assert_eq!(charged(ms(100), used(90, 0, 100)), ms(90));
        assert_eq!(charged(ms(500), used(2, 0, 300)), ms(200));
        // The larger excuse counts, not the sum of a fault's and the stall.
        assert_eq!(charged(ms(500), used(0, 20, 100)), ms(300));
        assert_eq!(charged(ms(500), used(0, 20, 150)), ms(300));
        assert_eq!(charged(ms(500), used(0, 20, 250)), ms(250));
    }

    #[test]
    fn io_stall_excuses_off_cpu_time_only_beside_a_fault() {
        let used = |on_cpu, major_faults, io_stall| ThreadTimes {
            on_cpu: ms(on_cpu),
            unrunnable: Duration::ZERO,
            major_faults,
            memory_stall: Duration::ZERO,
            io_stall: ms(io_stall),
        };
        // The flake seen on a cold rebuild: 7 page-ins on a busy disk held a
        // 2 ms poll off its CPU for 165 ms.
        assert_eq!(charged(ms(165), used(2, 7, 400)), ms(2));
        // A blocking read faults nothing: charged in full whatever the disk.
        assert_eq!(charged(ms(165), used(2, 0, 400)), ms(165));
        // Not the CPU's own time, and not past the stall or the allowance.
        assert_eq!(charged(ms(100), used(90, 1, 100)), ms(90));
        assert_eq!(charged(ms(500), used(2, 1, 300)), ms(200));
        assert_eq!(charged(ms(500), used(0, 40, 300)), ms(100));
    }

    #[cfg(unix)]
    #[test]
    fn the_some_total_is_read_from_a_pressure_file() {
        let text = "some avg10=1.50 avg60=0.20 avg300=0.04 total=845123\n\
                    full avg10=1.00 avg60=0.10 avg300=0.02 total=600000\n";
        assert_eq!(
            pressure_some_total(text),
            Some(Duration::from_micros(845_123))
        );
        assert_eq!(pressure_some_total("full avg10=0.00 total=5\n"), None);
        assert_eq!(pressure_some_total("some avg10=0.00\n"), None);
        assert_eq!(pressure_some_total("some total=x\n"), None);
    }

    #[cfg(unix)]
    #[test]
    fn major_faults_are_read_past_a_command_with_spaces_and_parentheses() {
        let tail = "S 1 2 3 4 5 6 7 8 77 9 10 11 12";
        assert_eq!(major_faults(&format!("9 (a) b) c) {tail}")), Some(77));
        assert_eq!(major_faults(&format!("9 (tokio) {tail}")), Some(77));
        assert_eq!(major_faults("9 (short) S 1"), None);
        assert_eq!(major_faults("no command"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn this_thread_reports_its_times() {
        // `None` is what a kernel without schedstat reports.
        let Some(before) = thread_times() else {
            return;
        };
        let start = std::time::Instant::now();
        while start.elapsed() < ms(5) {
            std::hint::spin_loop();
        }
        let after = thread_times().unwrap_or_default();
        assert!(after.since(before).on_cpu > Duration::ZERO, "{after:?}");
    }
}
