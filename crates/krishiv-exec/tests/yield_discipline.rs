// SPDX-License-Identifier: Apache-2.0
//! Yield-discipline enforcement (P2-T061): no compute worker blocks, so a
//! scan awaiting slow I/O never delays a concurrent short query, no poll
//! exceeds the stall threshold across the TPC-H suite, and one very large
//! batch is processed in chunks. Every test runs with the stall detector in
//! `fail_on_stall` mode: any non-yielding poll fails the query, so the
//! assertions below rest on the stall counters, not on wall-clock timing
//! (the wall-clock bounds are generous multiples of the injected delay).
//! The tests that count stalls over long runs excuse a stall when the machine's load
//! is above twice its cores (`overloaded`), and the TPC-H and slow-scan tests also when a
//! hypervisor pause measured in the same run explains it (`PauseProbe`, `excused_by_pause`).
#![cfg(not(loom))]
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use std::io::Cursor;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, Date32Array, Decimal64Array, Int32Array, Int64Array, RecordBatch, StringViewArray,
};
use arrow_ipc::reader::FileReader;
use arrow_ipc::writer::FileWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::StreamExt;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_exec::physical::WorkerContext;
use krishiv_exec::planner::{
    DefaultPlanner, MemoryTable, MemoryTables, PhysicalPlanner, PlanningContext, ProviderStatistics,
};
use krishiv_exec::testing::{Break, Count, RangeSource, Scan};
use krishiv_exec::{
    ExecConfig, ExecNode, Executor, ExecutorConfig, LocalState, MorselCursor, Operator,
    OperatorOutput, QueryContext, QueryId, QueryRunner, Result, Scheduler as _, Source,
    TaskContext, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{Plan, SourceId};
use krishiv_types::batch::Batch;
use object_store::memory::InMemory;
use object_store::path::Path;

/// A compute-worker poll may never run this long (E01: operators do about a
/// millisecond of work per call). `KRISHIV_YIELD_STALL_MS` overrides it for
/// experiments only.
const STALL_THRESHOLD_MS: u64 = 10;

/// Instrumented builds (`cargo llvm-cov` sets `LLVM_PROFILE_FILE` for the test
/// binary) do the same work more slowly: a slice of 24 ms with no time waiting
/// for a CPU has been seen on a coverage runner. The bound is a property of the
/// uninstrumented code, which the plain test job holds to it; here it scales.
const INSTRUMENTED_STALL_THRESHOLD_MS: u64 = 100;

/// The threshold given the override and the profile-file variable.
fn stall_threshold_for(stall_ms: Option<&str>, profile_file: Option<&std::ffi::OsStr>) -> Duration {
    let default = if profile_file.is_some() {
        INSTRUMENTED_STALL_THRESHOLD_MS
    } else {
        STALL_THRESHOLD_MS
    };
    Duration::from_millis(stall_ms.and_then(|v| v.parse().ok()).unwrap_or(default))
}

fn stall_threshold() -> Duration {
    stall_threshold_for(
        std::env::var("KRISHIV_YIELD_STALL_MS").ok().as_deref(),
        std::env::var_os("LLVM_PROFILE_FILE").as_deref(),
    )
}

#[test]
fn only_instrumented_builds_get_a_longer_stall_threshold() {
    use std::ffi::OsStr;
    let profile = Some(OsStr::new("x.profraw"));
    assert_eq!(stall_threshold_for(None, None), Duration::from_millis(10));
    assert_eq!(
        stall_threshold_for(None, profile),
        Duration::from_millis(100)
    );
    assert_eq!(
        stall_threshold_for(Some("7"), profile),
        Duration::from_millis(7)
    );
}

fn root(limit: usize) -> Arc<TreePool> {
    TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    })
}

fn query(pool: &Arc<TreePool>, id: u64) -> Arc<QueryContext> {
    QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        ExecConfig {
            fail_on_stall: true,
            stall_threshold: stall_threshold(),
            ..ExecConfig::default()
        },
        pool.child(&format!("q{id}"), None),
    )
}

/// As [`query`] for the long runs whose stalls are counted: off Unix a stall is counted but does not
/// fail the query (no thread wait time to subtract, so a preempted poll reads as one), so the run
/// completes and its rows, yields and memory are still checked.
fn counting_query(pool: &Arc<TreePool>, id: u64) -> Arc<QueryContext> {
    QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        ExecConfig {
            fail_on_stall: cfg!(unix),
            stall_threshold: stall_threshold(),
            ..ExecConfig::default()
        },
        pool.child(&format!("q{id}"), None),
    )
}

/// Reads this test binary once, so that its code is in the page cache before any poll is timed. A
/// freshly linked binary can be evicted before it runs (a CI runner that has just linked many large
/// test binaries): its first calls then wait on the disk, which the stall detector excuses only up to
/// its allowance per fault. The pages of the driver under test are not what these tests bound.
fn warm_executable() {
    static WARM: std::sync::Once = std::sync::Once::new();
    WARM.call_once(|| {
        // Best effort: where the binary cannot be read, the tests run as they would have.
        if let Ok(path) = std::env::current_exe() {
            drop(std::fs::read(path));
        }
    });
}

fn executor(threads: usize) -> Arc<TokioExecutor> {
    warm_executable();
    TokioExecutor::new(&ExecutorConfig {
        compute_threads: threads,
        io_threads: 1,
        blocking_threads: threads,
        io_blocking_threads: 2,
        release_when_idle: true,
    })
    .unwrap()
}

/// Runs `plan` to the end: every batch, or the query's error. Returns once
/// every task has ended.
async fn run(
    runner: &QueryRunner,
    plan: Arc<dyn ExecNode>,
    q: &Arc<QueryContext>,
) -> Result<Vec<Batch>> {
    let mut stream = runner.execute(plan, Arc::clone(q)).await?;
    let mut out = Vec::new();
    let mut error = None;
    while let Some(b) = stream.next().await {
        match b {
            Ok(b) => out.push(b),
            Err(e) => error = Some(e),
        }
    }
    drop(stream);
    q.finished().await;
    error.map_or(Ok(out), Err)
}

fn rows(batches: &[Batch]) -> usize {
    batches.iter().map(Batch::num_rows).sum()
}

fn assert_released(pool: &TreePool) {
    assert_eq!(
        pool.reserved(),
        0,
        "the query's memory is released at its end"
    );
}

/// Whether the machine is too busy for a wall-clock bound to mean anything: the 1-minute load
/// average is above twice the cores. A poll that only needs 8 ms of CPU runs for 18 ms there (cache
/// and SMT contention that no per-thread counter reports), so a stall seen on such a machine says
/// nothing about the driver. Where the load cannot be read, the machine is taken as quiet. (The load
/// average is host-wide while the core count follows a container's CPU quota, and the 1-minute average
/// lags a spike: the guard is a heuristic for build boxes, not a measurement.)
fn overloaded() -> bool {
    let Ok(text) = std::fs::read_to_string("/proc/loadavg") else {
        return false;
    };
    let Some(load) = text
        .split_whitespace()
        .next()
        .and_then(|l| l.parse::<f64>().ok())
    else {
        return false;
    };
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    let cores = f64::from(u32::try_from(cores).unwrap_or(u32::MAX));
    load > 2.0 * cores
}

/// Reports a stall in `what` as excused (and says why) when the machine is [`overloaded`] or the
/// platform has no thread wait time to subtract (not Unix).
#[expect(
    clippy::print_stderr,
    reason = "a skipped bound is said aloud in the test output"
)]
fn excused_by_load(what: &str) -> bool {
    // Off Unix the driver has no per-thread run-queue wait to subtract (no
    // `/proc/thread-self/schedstat`), so a poll's slice is its wall time and a
    // preempted poll on a shared runner reads as a stall; nor is there a load
    // average to tell. The bound is a Unix measurement.
    if cfg!(not(unix)) {
        eprintln!(
            "{what}: a stalled poll is not counted: this platform reports no thread wait time"
        );
        return true;
    }
    let excused = overloaded();
    if excused {
        eprintln!(
            "{what}: a stalled poll is not counted: the machine's load is above twice its cores"
        );
    }
    excused
}

/// A hypervisor can pause a vCPU (tens of ms on some cloud VMs) without the guest seeing steal
/// time: every guest clock, the driver's per-thread schedstat included, counts the pause as time on
/// a CPU, so a poll that did 5 ms of work can read as a 45 ms stall. No thread clock can tell the
/// two apart, so the tests measure the pauses in the same run: [`PauseProbe`] spins on a thread of
/// its own reading the wall clock and its own off-CPU wait (run-queue wait plus CPU-quota
/// throttling, as the driver counts it), and records every gap that was not such a wait as a pause.
/// A stall is excused only when its charged time minus the most pause inside any window as long as
/// its slice stays within the threshold ([`excused_by_pause`]). A pause on the driver's vCPU that
/// the probe's vCPU did not share is not seen: that only makes the check stricter.
///
/// The probe spins rather than sleeps: a sleeping thread cannot tell a late wake-up (the scheduler's
/// choice) from a pause, and every gap it saw would be one or the other.
struct PauseProbe {
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<Option<Vec<Pause>>>>,
}

/// One pause the probe saw: when it began (from the probe's start) and how long it was.
type Pause = (Duration, Duration);

/// Gaps shorter than this are the probe's own sampling cost, not pauses; dropping them only makes
/// the excuse smaller.
const PAUSE_FLOOR: Duration = Duration::from_micros(200);

/// The calling thread's off-CPU wait as the driver leaves it out of a poll's charged time: its
/// run-queue wait (`/proc/thread-self/schedstat`, second field) plus the CPU-quota throttling of
/// its cgroup and each ancestor (`throttled_usec` of each `cpu.stat`; a throttled thread is off the
/// run queue, so schedstat does not count it). Summing nested cgroups can only shrink a pause. The
/// files are opened once by the thread they describe and read with `pread`, so a sample is a few
/// syscalls. `None` from [`Self::read`] where the platform does not report the run-queue wait.
#[cfg_attr(
    not(unix),
    expect(dead_code, reason = "the files are read with pread, unix only")
)]
struct WaitClock {
    schedstat: Option<std::fs::File>,
    cpu_stats: Vec<std::fs::File>,
}

impl WaitClock {
    fn open() -> Self {
        let schedstat = std::fs::File::open("/proc/thread-self/schedstat").ok();
        let mut cpu_stats = Vec::new();
        let cgroup = std::fs::read_to_string("/proc/thread-self/cgroup").ok();
        if let Some(path) = cgroup
            .as_deref()
            .and_then(|t| t.lines().find_map(|l| l.strip_prefix("0::")))
        {
            let mut dir = path.trim_matches('/').to_owned();
            while !dir.is_empty() {
                if let Ok(f) = std::fs::File::open(format!("/sys/fs/cgroup/{dir}/cpu.stat")) {
                    cpu_stats.push(f);
                }
                dir.truncate(dir.rfind('/').unwrap_or(0));
            }
        }
        Self {
            schedstat,
            cpu_stats,
        }
    }

    #[cfg(unix)]
    fn read(&self) -> Option<Duration> {
        use std::os::unix::fs::FileExt;
        let mut buf = [0u8; 1024];
        let n = self.schedstat.as_ref()?.read_at(&mut buf, 0).ok()?;
        let ns: u64 = std::str::from_utf8(&buf[..n])
            .ok()?
            .split_whitespace()
            .nth(1)?
            .parse()
            .ok()?;
        let mut wait = Duration::from_nanos(ns);
        for file in &self.cpu_stats {
            let Ok(n) = file.read_at(&mut buf, 0) else {
                continue;
            };
            let micros: u64 = std::str::from_utf8(&buf[..n])
                .ok()
                .and_then(|t| t.lines().find_map(|l| l.strip_prefix("throttled_usec ")))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
            wait += Duration::from_micros(micros);
        }
        Some(wait)
    }

    #[cfg(not(unix))]
    fn read(&self) -> Option<Duration> {
        None
    }
}

impl PauseProbe {
    fn start() -> Self {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            let clock = WaitClock::open();
            let origin = Instant::now();
            let before = clock.read()?;
            let mut samples = Samples::new(before, (Instant::now(), clock.read()?));
            let mut pauses = Vec::new();
            while !flag.load(std::sync::atomic::Ordering::Relaxed) {
                let (from, gap) = samples.next((Instant::now(), clock.read()?));
                if gap >= PAUSE_FLOOR {
                    pauses.push((from.saturating_duration_since(origin), gap));
                }
                std::hint::spin_loop();
            }
            Some(pauses)
        });
        Self {
            stop,
            thread: Some(thread),
        }
    }

    /// The pauses seen since [`Self::start`], in time order, or `None` where they cannot be
    /// measured.
    fn finish(mut self) -> Option<Vec<Pause>> {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        self.thread.take()?.join().ok().flatten()
    }
}

impl Drop for PauseProbe {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The probe's samples (clock, then wait) paired into gaps. Each gap subtracts the wait read
/// before the previous sample's clock, so a wait that lands between a clock read and its wait
/// read is inside the interval it is subtracted from (`unexplained_gap`).
struct Samples {
    /// The wait read before `last`'s clock.
    before: Duration,
    last: (Instant, Duration),
}

impl Samples {
    fn new(before: Duration, first: (Instant, Duration)) -> Self {
        Self {
            before,
            last: first,
        }
    }

    /// Takes the next sample: the previous sample's clock and the unexplained gap since it.
    fn next(&mut self, now: (Instant, Duration)) -> (Instant, Duration) {
        let from = self.last.0;
        let gap = unexplained_gap(self.before, from, now);
        self.before = self.last.1;
        self.last = now;
        (from, gap)
    }
}

/// The wall time from the clock read `from` to the sample `to` (clock, then wait) that was not
/// spent off a CPU. `wait_before` is the wait read before `from`, so every wait that can lie between
/// the two clock reads is subtracted (the widest such span): a probe preempted between a clock read
/// and its wait read is never a pause. It can only make a pause smaller.
fn unexplained_gap(wait_before: Duration, from: Instant, to: (Instant, Duration)) -> Duration {
    to.0.saturating_duration_since(from)
        .saturating_sub(to.1.saturating_sub(wait_before))
}

/// The pause time inside `[from, to)`.
fn pause_between(pauses: &[Pause], from: Duration, to: Duration) -> Duration {
    pauses
        .iter()
        .map(|&(start, len)| to.min(start + len).saturating_sub(from.max(start)))
        .sum()
}

/// The most pause time inside any window of length `window`. The best window starts where a pause
/// starts or ends where one ends, so those are the windows tried.
fn most_pause_within(pauses: &[Pause], window: Duration) -> Duration {
    pauses
        .iter()
        .flat_map(|&(start, len)| {
            let end = start + len;
            [
                pause_between(pauses, start, start + window),
                pause_between(pauses, end.saturating_sub(window), end),
            ]
        })
        .max()
        .unwrap_or(Duration::ZERO)
}

/// Whether a stall charged `held` is explained by `pause` of pause time measured in the same run
/// within a window as long as its slice: what is left of the poll after the pause is within
/// `threshold`.
fn pause_explains(held: Duration, pause: Duration, threshold: Duration) -> bool {
    held.saturating_sub(pause) <= threshold
}

/// A `Debug`-formatted [`Duration`] (`56.9ms`, `850µs`, `1.2s`, `120ns`).
fn parse_duration(text: &str) -> Option<Duration> {
    let split = text.find(|c: char| !(c.is_ascii_digit() || c == '.'))?;
    let (value, unit) = text.split_at(split);
    let value: f64 = value.parse().ok()?;
    let seconds = match unit {
        "s" => value,
        "ms" => value / 1e3,
        "µs" => value / 1e6,
        "ns" => value / 1e9,
        _ => return None,
    };
    Some(Duration::from_secs_f64(seconds))
}

/// The stalled poll a stall error describes: its charged time (`held`) and its wall slice.
#[derive(Debug, PartialEq, Eq)]
struct StalledPoll {
    held: Duration,
    slice: Duration,
}

/// Reads the stalled poll from the driver's stall error (`a driver ran {held:?} without yielding
/// (... slice {slice:?}, ...`), or `None` when `message` is not one.
fn stalled_poll(message: &str) -> Option<StalledPoll> {
    let (_, rest) = message.split_once("a driver ran ")?;
    let (held, rest) = rest.split_once(" without yielding")?;
    let (_, rest) = rest.split_once("slice ")?;
    let (slice, _) = rest.split_once(',')?;
    Some(StalledPoll {
        held: parse_duration(held)?,
        slice: parse_duration(slice)?,
    })
}

/// Reports the stall `error` of `what` (whose drivers have all ended) as excused, and says why,
/// when the pauses measured by its [`PauseProbe`] explain it: the stalled poll's charged time
/// (never more than its wall slice, run-queue wait and the other waits the detector forgives
/// already left out) minus the most pause inside a window as long as its slice is within the
/// threshold. A query fails on its first stall, so that is the poll the error describes. When the
/// caller has no error (the run ended `Ok` because the stalled poll had already sent the last
/// batch), the one the query stored is read ([`QueryContext::error`]).
///
/// Only that first stalled poll is checked: drivers on other workers can count more stalls (the
/// count is printed) while they finish after the failure, and those are excused with it. Requiring a
/// single stall would fail a run where one pause hit several workers.
#[expect(
    clippy::print_stderr,
    reason = "an excused stall is said aloud in the test output"
)]
fn excused_by_pause(
    q: &QueryContext,
    error: Option<&KrishivError>,
    pauses: Option<&[Pause]>,
    what: &str,
) -> bool {
    let stalls = q.metrics().drivers.stalls;
    let stored = q.error();
    let Some(poll) = error
        .or(stored.as_ref())
        .and_then(|e| stalled_poll(&e.to_string()))
    else {
        eprintln!("{what}: {stalls} stalls, no stall error describes the poll");
        return false;
    };
    let threshold = stall_threshold();
    let Some(pauses) = pauses else {
        eprintln!("{what}: stalled poll {poll:?}, no pause measurement on this platform");
        return false;
    };
    let covered = most_pause_within(pauses, poll.slice);
    let excused = pause_explains(poll.held, covered, threshold);
    eprintln!(
        "{what}: stalled poll held {:?} (slice {:?}, {stalls} stalls), most pause in a window of \
         that slice in the same run {covered:?} ({} pauses, longest {:?}), threshold \
         {threshold:?}: {}",
        poll.held,
        poll.slice,
        pauses.len(),
        pauses.iter().map(|p| p.1).max().unwrap_or_default(),
        if excused { "excused" } else { "a stall" }
    );
    excused
}

/// Whether the stall of `q` (which has ended) is excused by the machine's load or by a pause.
fn stall_excused(
    q: &QueryContext,
    error: Option<&KrishivError>,
    pauses: Option<&[Pause]>,
    what: &str,
) -> bool {
    excused_by_load(what) || excused_by_pause(q, error, pauses, what)
}

#[test]
fn a_pause_explains_only_the_time_it_covers() {
    let ms = Duration::from_millis;
    // 45 ms with 41 ms of pause did 4 ms of work.
    assert!(pause_explains(ms(45), ms(41), ms(10)));
    assert!(pause_explains(ms(51), ms(41), ms(10)));
    // A 200 ms busy loop stays a stall whatever pauses the machine had.
    assert!(!pause_explains(ms(200), ms(41), ms(10)));
    assert!(!pause_explains(ms(52), ms(41), ms(10)));
    assert!(!pause_explains(ms(11), Duration::ZERO, ms(10)));
}

#[test]
fn pauses_add_up_only_inside_one_poll_window() {
    let ms = Duration::from_millis;
    // Two 20 ms pauses 5 ms apart fit in a 45 ms poll: 40 ms of it was pause.
    let close = [(ms(100), ms(20)), (ms(125), ms(20))];
    assert_eq!(most_pause_within(&close, ms(45)), ms(40));
    assert!(pause_explains(
        ms(45),
        most_pause_within(&close, ms(45)),
        ms(10)
    ));
    // The same two pauses 100 ms apart do not: one window holds one of them.
    let apart = [(ms(100), ms(20)), (ms(220), ms(20))];
    assert_eq!(most_pause_within(&apart, ms(45)), ms(20));
    assert!(!pause_explains(
        ms(45),
        most_pause_within(&apart, ms(45)),
        ms(10)
    ));
    // A window shorter than a pause holds only the window.
    assert_eq!(most_pause_within(&close, ms(8)), ms(8));
    // A window that clips both ends: 30 ms holds the tail of one and the head of the next.
    assert_eq!(most_pause_within(&close, ms(30)), ms(25));
    assert_eq!(most_pause_within(&[], ms(45)), Duration::ZERO);
}

#[test]
fn a_stall_error_names_the_stalled_poll() {
    let message = "internal error: a driver ran 45.25ms without yielding (stall threshold 10ms, \
                   batch size 8192; slice 57.5ms, of which 12.25ms runnable but not running, \
                   45.25ms on a CPU, 0 major page faults, 0ns of its cgroup stalled on memory)";
    assert_eq!(
        stalled_poll(message),
        Some(StalledPoll {
            held: Duration::from_micros(45_250),
            slice: Duration::from_micros(57_500),
        })
    );
    assert_eq!(parse_duration("1.5s"), Some(Duration::from_millis(1_500)));
    assert_eq!(parse_duration("850µs"), Some(Duration::from_micros(850)));
    assert_eq!(parse_duration("120ns"), Some(Duration::from_nanos(120)));
    assert_eq!(parse_duration("12 parsecs"), None);
    assert_eq!(stalled_poll("query cancelled"), None);
}

#[test]
fn run_queue_wait_is_not_a_pause() {
    let t = Instant::now();
    let ms = Duration::from_millis;
    // 30 ms of wall time, 25 of them waiting for a CPU: 5 ms unexplained.
    assert_eq!(unexplained_gap(ms(100), t, (t + ms(30), ms(125))), ms(5));
    assert_eq!(
        unexplained_gap(ms(100), t, (t + ms(30), ms(140))),
        Duration::ZERO
    );
}

#[test]
fn a_wait_between_a_clock_read_and_its_wait_read_is_not_a_pause() {
    let t = Instant::now();
    let us = Duration::from_micros;
    // Sample 0: clock t, wait 100 ms. Sample 1: clock t + 1 ms, then the probe waits 10 ms on a run
    // queue before reading its wait (110 ms). Sample 2: clock t + 11.1 ms, wait 110 ms.
    // The probe's first wait read comes before its first clock read.
    let mut samples = Samples::new(us(100_000), (t, us(100_000)));
    // The 10 ms wait is read in the second sample, so it is subtracted from the first gap too:
    // that can only make a pause smaller.
    assert_eq!(
        samples.next((t + us(1_000), us(110_000))),
        (t, Duration::ZERO)
    );
    // Pairing each clock with its own wait read would leave the 10 ms wait in the second interval
    // (10.1 ms of wall time, no wait) and call it a pause. The wait read before the earlier clock
    // covers it: 0.1 ms, below the floor.
    let (from, gap) = samples.next((t + us(11_100), us(110_000)));
    assert_eq!((from, gap), (t + us(1_000), us(100)));
    assert!(gap < PAUSE_FLOOR);
    // A real gap later on is still a pause.
    assert_eq!(
        samples.next((t + us(61_100), us(110_000))),
        (t + us(11_100), us(50_000))
    );
}

/// Checks one ended query of a run watched by a [`PauseProbe`]: `false` when it neither stalled nor
/// failed, `true` when it stalled (or failed on its stall) and the stall is excused; panics on any
/// other error and on a stall nothing excuses.
fn stall_checked(
    q: &QueryContext,
    error: Option<&KrishivError>,
    pauses: Option<&[Pause]>,
    what: &str,
) -> bool {
    if let Some(e) = error {
        assert!(e.to_string().contains("without yielding"), "{what}: {e}");
    }
    if error.is_none() && q.metrics().drivers.stalls == 0 {
        return false;
    }
    if stall_excused(q, error, pauses, what) {
        return true;
    }
    assert_no_stalls(q, what);
    assert!(error.is_none(), "{what} failed on a stall: {error:?}");
    false
}

fn assert_no_stalls(q: &QueryContext, what: &str) {
    let drivers = q.metrics().drivers;
    assert_eq!(
        drivers.stalls, 0,
        "{what} counted {} stalls (worst poll {:?})",
        drivers.stalls, drivers.max_slice
    );
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// An object-store wrapper that adds `delay` to every read: slow I/O that
/// still yields, because the delay is an async timer on the I/O path and
/// never a blocked worker thread.
#[derive(Debug)]
struct ThrottledStore {
    inner: Arc<InMemory>,
    delay: Duration,
}

impl ThrottledStore {
    fn new(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            delay,
        })
    }

    async fn put(&self, path: &Path, bytes: Vec<u8>) -> Result<()> {
        object_store::ObjectStoreExt::put(self.inner.as_ref(), path, bytes.into())
            .await
            .map(|_| ())
            .map_err(|e| internal(&e.to_string()))
    }

    async fn get(&self, path: &Path) -> Result<Vec<u8>> {
        tokio::time::sleep(self.delay).await;
        object_store::ObjectStoreExt::get(self.inner.as_ref(), path)
            .await
            .map_err(|e| internal(&e.to_string()))?
            .bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| internal(&e.to_string()))
    }
}

fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut writer =
        FileWriter::try_new(&mut buf, batch.schema_ref()).map_err(|e| internal(&e.to_string()))?;
    writer.write(batch).map_err(|e| internal(&e.to_string()))?;
    writer.finish().map_err(|e| internal(&e.to_string()))?;
    drop(writer);
    Ok(buf)
}

fn decode(bytes: &[u8]) -> Result<RecordBatch> {
    let mut reader =
        FileReader::try_new(Cursor::new(bytes), None).map_err(|e| internal(&e.to_string()))?;
    reader
        .next()
        .ok_or_else(|| internal("the throttled store held no batch"))?
        .map_err(|e| internal(&e.to_string()))
}

/// A scan of one batch per store key, each read paying the store's delay:
/// slow I/O that awaits instead of blocking.
struct SlowScan {
    store: Arc<ThrottledStore>,
    schema: SchemaRef,
    keys: Vec<Path>,
}

impl SlowScan {
    fn new(store: Arc<ThrottledStore>, schema: SchemaRef, keys: Vec<Path>) -> Arc<Self> {
        Arc::new(Self {
            store,
            schema,
            keys,
        })
    }
}

impl Source for SlowScan {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<krishiv_exec::GlobalState> {
        Ok(Arc::new(MorselCursor::new(self.keys.len(), None)))
    }

    fn max_parallelism(&self, _global: &krishiv_exec::GlobalState) -> usize {
        1
    }

    fn local_state(
        &self,
        _ctx: &TaskContext,
        _global: &krishiv_exec::GlobalState,
    ) -> Result<LocalState> {
        Ok(Box::new(()))
    }

    fn get_data<'a>(
        &'a self,
        _local: &'a mut LocalState,
        global: &'a krishiv_exec::GlobalState,
    ) -> futures::future::BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let Some(m) = global
                .downcast_ref::<MorselCursor>()
                .ok_or_else(|| internal("wrong global state for SlowScan"))?
                .claim()
            else {
                return Ok(None);
            };
            let bytes = self.store.get(&self.keys[m]).await?;
            decode(&bytes).map(|b| Some(Batch::new(b)))
        })
    }
}

fn int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

/// A scan awaiting slow I/O (+`DELAY` per request) does not stall a
/// concurrent short query on the same one-thread runtime: the short query
/// finishes before the scan (far below the scan's total of `REQUESTS`
/// delays), and neither query counts a stall. The comparison is relative
/// (`short_elapsed < slow_elapsed`), never an absolute wall-clock bound:
/// a loaded runner may take arbitrarily long in real time without any
/// stall.
#[tokio::test]
async fn a_slow_scan_does_not_delay_a_short_query() {
    const REQUESTS: usize = 30;
    const DELAY: Duration = Duration::from_millis(20);

    let exec = executor(1);
    let runner = QueryRunner::new(Arc::clone(&exec) as Arc<dyn Executor>);
    let pool = root(1 << 30);
    let store = ThrottledStore::new(DELAY);
    let schema = int_schema();
    let keys: Vec<Path> = (0..REQUESTS)
        .map(|i| Path::from(format!("part-{i:02}")))
        .collect();
    for key in &keys {
        let values = Int64Array::from_iter_values(0..100);
        let data = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(values) as Arc<dyn Array>],
        )
        .unwrap();
        store.put(key, encode(&data).unwrap()).await.unwrap();
    }
    let slow = Arc::new(Break(
        Arc::new(Scan(SlowScan::new(
            Arc::clone(&store),
            Arc::clone(&schema),
            keys,
        ))),
        Count::new(),
        false,
    ));
    let slow_q = query(&pool, 1);
    let probe = PauseProbe::start();
    let slow_start = Instant::now();
    let mut slow_stream = runner.execute(slow, Arc::clone(&slow_q)).await.unwrap();
    let short_q = query(&pool, 2);
    let short_plan = Arc::new(Break(
        Arc::new(Scan(RangeSource::new(
            10 * krishiv_exec::DEFAULT_BATCH_SIZE as u64,
        ))),
        Count::new(),
        false,
    ));
    let short_start = Instant::now();
    let short = run(&runner, short_plan, &short_q).await;
    let short_elapsed = short_start.elapsed();
    let mut slow_rows = 0;
    let mut slow_error = None;
    while let Some(b) = slow_stream.next().await {
        match b {
            Ok(b) => slow_rows += b.num_rows(),
            Err(e) => slow_error = Some(e),
        }
    }
    drop(slow_stream);
    slow_q.finished().await;
    let slow_elapsed = slow_start.elapsed();
    let pauses = probe.finish();
    let short_excused = stall_checked(
        &short_q,
        short.as_ref().err(),
        pauses.as_deref(),
        "the short query",
    );
    let slow_excused = stall_checked(
        &slow_q,
        slow_error.as_ref(),
        pauses.as_deref(),
        "the throttled scan",
    );
    // A query that failed on an excused stall has no result to compare; the other one is still
    // checked in full.
    if !short_excused {
        assert_eq!(
            rows(&short.unwrap()),
            2,
            "count and sum of a 10-batch range"
        );
        assert_no_stalls(&short_q, "the short query");
    }
    if !slow_excused {
        assert_eq!(slow_rows, 2, "count and sum of the throttled scan");
        // The throttle engaged: at least half the injected delays elapsed.
        assert!(
            slow_elapsed >= DELAY * u32::try_from(REQUESTS).unwrap() / 2,
            "the scan took only {slow_elapsed:?}"
        );
        assert_no_stalls(&slow_q, "the throttled scan");
    }
    if !short_excused && !slow_excused {
        // The short query finished far below the scan's total time: it was
        // not held behind the scan.
        assert!(
            short_elapsed < slow_elapsed,
            "the short query outlasted the scan: {short_elapsed:?} vs {slow_elapsed:?}"
        );
    }
    assert_released(&pool);
}

/// One TPC-H table as an Arrow schema: the benchmark shape, generated
/// in-process at a tiny scale (correctness is the existing suites' job;
/// here every query must only complete without stalling).
struct TpchTable {
    name: &'static str,
    fields: Vec<(&'static str, DataType)>,
}

fn tpch_tables() -> Vec<TpchTable> {
    let decimal = || DataType::Decimal64(15, 2);
    let string = || DataType::Utf8View;
    vec![
        TpchTable {
            name: "region",
            fields: vec![
                ("r_regionkey", DataType::Int32),
                ("r_name", string()),
                ("r_comment", string()),
            ],
        },
        TpchTable {
            name: "nation",
            fields: vec![
                ("n_nationkey", DataType::Int32),
                ("n_name", string()),
                ("n_regionkey", DataType::Int32),
                ("n_comment", string()),
            ],
        },
        TpchTable {
            name: "supplier",
            fields: vec![
                ("s_suppkey", DataType::Int32),
                ("s_name", string()),
                ("s_address", string()),
                ("s_nationkey", DataType::Int32),
                ("s_phone", string()),
                ("s_acctbal", decimal()),
                ("s_comment", string()),
            ],
        },
        TpchTable {
            name: "part",
            fields: vec![
                ("p_partkey", DataType::Int32),
                ("p_name", string()),
                ("p_mfgr", string()),
                ("p_brand", string()),
                ("p_type", string()),
                ("p_size", DataType::Int32),
                ("p_container", string()),
                ("p_retailprice", decimal()),
                ("p_comment", string()),
            ],
        },
        TpchTable {
            name: "partsupp",
            fields: vec![
                ("ps_partkey", DataType::Int32),
                ("ps_suppkey", DataType::Int32),
                ("ps_availqty", DataType::Int32),
                ("ps_supplycost", decimal()),
                ("ps_comment", string()),
            ],
        },
        TpchTable {
            name: "customer",
            fields: vec![
                ("c_custkey", DataType::Int32),
                ("c_name", string()),
                ("c_address", string()),
                ("c_nationkey", DataType::Int32),
                ("c_phone", string()),
                ("c_acctbal", decimal()),
                ("c_mktsegment", string()),
                ("c_comment", string()),
            ],
        },
        TpchTable {
            name: "orders",
            fields: vec![
                ("o_orderkey", DataType::Int32),
                ("o_custkey", DataType::Int32),
                ("o_orderstatus", string()),
                ("o_totalprice", decimal()),
                ("o_orderdate", DataType::Date32),
                ("o_orderpriority", string()),
                ("o_clerk", string()),
                ("o_shippriority", DataType::Int32),
                ("o_comment", string()),
            ],
        },
        TpchTable {
            name: "lineitem",
            fields: vec![
                ("l_orderkey", DataType::Int32),
                ("l_partkey", DataType::Int32),
                ("l_suppkey", DataType::Int32),
                ("l_linenumber", DataType::Int32),
                ("l_quantity", decimal()),
                ("l_extendedprice", decimal()),
                ("l_discount", decimal()),
                ("l_tax", decimal()),
                ("l_returnflag", string()),
                ("l_linestatus", string()),
                ("l_shipdate", DataType::Date32),
                ("l_commitdate", DataType::Date32),
                ("l_receiptdate", DataType::Date32),
                ("l_shipinstruct", string()),
                ("l_shipmode", string()),
                ("l_comment", string()),
            ],
        },
    ]
}

/// Strings appearing in the 22 queries' literals, so filters and joins match
/// some rows and the operators run over non-empty intermediates.
const STRINGS: [&str; 16] = [
    "ASIA",
    "AMERICA",
    "AFRICA",
    "BRAZIL",
    "FRANCE",
    "GERMANY",
    "ECONOMY ANODIZED STEEL",
    "BUILDING",
    "regular deposits",
    "deliver in person",
    "green",
    "red",
    "SM CASE",
    "AIR",
    "RAIL",
    "1-URGENT",
];

fn tpch_column(field: &Field, rows: usize) -> Result<Arc<dyn Array>> {
    // Key columns hold unique values (`i + 1`), so joins match the way
    // TPC-H's do; anything else would fan out combinatorially on a tiny
    // table and measure skew, not yielding.
    let is_key = field.name().ends_with("key");
    let array: Arc<dyn Array> = match field.data_type() {
        DataType::Int32 if is_key => Arc::new(Int32Array::from_iter_values(
            (0..rows).map(|i| i32::try_from(i + 1).unwrap()),
        )),
        DataType::Int32 => Arc::new(Int32Array::from_iter_values(
            (0..rows).map(|i| i32::try_from(i % 7 + 1).unwrap()),
        )),
        DataType::Utf8View => Arc::new(StringViewArray::from_iter_values(
            (0..rows).map(|i| STRINGS[i % STRINGS.len()]),
        )),
        DataType::Date32 => Arc::new(Date32Array::from_iter_values(
            (0..rows).map(|i| 8_766 + i32::try_from(i % 2_500).unwrap()),
        )),
        DataType::Decimal64(_, _) => Arc::new(
            Decimal64Array::from_iter_values(
                (0..rows).map(|i| i64::try_from(i % 7 + 1).unwrap() * 100),
            )
            .with_precision_and_scale(15, 2)
            .map_err(|e| internal(&e.to_string()))?,
        ),
        other => return Err(internal(&format!("no generator for {other}"))),
    };
    Ok(array)
}

/// Rows of `table` in the in-process TPC-H data set. `KRISHIV_YIELD_TPCH_SF`
/// sizes every table as TPC-H does at that scale factor (lineitem 6M rows at
/// SF1, the nightly run); otherwise each table holds `KRISHIV_YIELD_TPCH_ROWS`
/// rows (default 100).
fn tpch_rows(table: &str) -> usize {
    tpch_rows_for(
        table,
        std::env::var("KRISHIV_YIELD_TPCH_SF").ok().as_deref(),
        std::env::var("KRISHIV_YIELD_TPCH_ROWS").ok().as_deref(),
    )
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a row count of a few million, rounded from a positive product"
)]
fn tpch_rows_for(table: &str, sf: Option<&str>, rows: Option<&str>) -> usize {
    let Some(sf) = sf.and_then(|v| v.parse::<f64>().ok()) else {
        return rows.and_then(|v| v.parse().ok()).unwrap_or(100);
    };
    let per_sf: u32 = match table {
        "region" => return 5,
        "nation" => return 25,
        "supplier" => 10_000,
        "part" => 200_000,
        "partsupp" => 800_000,
        "customer" => 150_000,
        "orders" => 1_500_000,
        _ => 6_000_000,
    };
    // Rounded to whole rows; at least one, so every table has data.
    ((f64::from(per_sf) * sf).round() as usize).max(1)
}

#[test]
fn tpch_tables_scale_by_the_tpch_cardinalities() {
    assert_eq!(tpch_rows_for("lineitem", None, None), 100);
    assert_eq!(tpch_rows_for("region", None, Some("7")), 7);
    assert_eq!(tpch_rows_for("lineitem", Some("1"), Some("7")), 6_000_000);
    assert_eq!(tpch_rows_for("orders", Some("0.1"), None), 150_000);
    assert_eq!(tpch_rows_for("nation", Some("10"), None), 25);
    assert_eq!(tpch_rows_for("supplier", Some("0.00001"), None), 1);
}

/// Rows per batch of the in-process tables: about a scan's output batch, so
/// a large table reaches the operators as many batches, as a file scan's
/// would.
const TPCH_BATCH_ROWS: usize = 8_192;

fn tpch_session() -> Result<(MemoryCatalog, Arc<MemoryTables>)> {
    let mut catalog = MemoryCatalog::new("spark_catalog");
    let mut tables = MemoryTables::new();
    for table in tpch_tables() {
        let rows = tpch_rows(table.name);
        let schema: SchemaRef = Arc::new(Schema::new(
            table
                .fields
                .iter()
                .map(|(name, data_type)| Field::new(*name, data_type.clone(), false))
                .collect::<Vec<_>>(),
        ));
        let columns: Vec<Arc<dyn Array>> = schema
            .fields()
            .iter()
            .map(|f| tpch_column(f, rows))
            .collect::<Result<_>>()?;
        let data = RecordBatch::try_new(Arc::clone(&schema), columns)
            .map_err(|e| internal(&e.to_string()))?;
        let table_columns = schema
            .fields()
            .iter()
            .map(|f| {
                Ok(TableColumn {
                    name: f.name().clone(),
                    data_type: krishiv_types::DataType::from_arrow_field(f)
                        .map_err(|e| internal(&e.to_string()))?,
                    nullable: f.is_nullable(),
                    char_varchar: None,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        catalog = catalog.with_table(&["default"], table.name, table_columns, None);
        tables = tables.with_table(
            &["spark_catalog", "default", table.name],
            Arc::new(MemoryTable::new(
                schema,
                (0..rows)
                    .step_by(TPCH_BATCH_ROWS)
                    .map(|at| Batch::new(data.slice(at, TPCH_BATCH_ROWS.min(rows - at))))
                    .collect(),
            )),
        );
    }
    Ok((catalog, Arc::new(tables)))
}

const TPCH_QUERIES: [&str; 22] = [
    include_str!("../../../bench/queries/tpch/q01.sql"),
    include_str!("../../../bench/queries/tpch/q02.sql"),
    include_str!("../../../bench/queries/tpch/q03.sql"),
    include_str!("../../../bench/queries/tpch/q04.sql"),
    include_str!("../../../bench/queries/tpch/q05.sql"),
    include_str!("../../../bench/queries/tpch/q06.sql"),
    include_str!("../../../bench/queries/tpch/q07.sql"),
    include_str!("../../../bench/queries/tpch/q08.sql"),
    include_str!("../../../bench/queries/tpch/q09.sql"),
    include_str!("../../../bench/queries/tpch/q10.sql"),
    include_str!("../../../bench/queries/tpch/q11.sql"),
    include_str!("../../../bench/queries/tpch/q12.sql"),
    include_str!("../../../bench/queries/tpch/q13.sql"),
    include_str!("../../../bench/queries/tpch/q14.sql"),
    include_str!("../../../bench/queries/tpch/q15.sql"),
    include_str!("../../../bench/queries/tpch/q16.sql"),
    include_str!("../../../bench/queries/tpch/q17.sql"),
    include_str!("../../../bench/queries/tpch/q18.sql"),
    include_str!("../../../bench/queries/tpch/q19.sql"),
    include_str!("../../../bench/queries/tpch/q20.sql"),
    include_str!("../../../bench/queries/tpch/q21.sql"),
    include_str!("../../../bench/queries/tpch/q22.sql"),
];

/// All 22 TPC-H queries over the in-process generator at a tiny scale run
/// without a single stalled poll: with `fail_on_stall` any poll past the
/// threshold is already a query error, and the counters must stay at zero.
#[test]
fn tpch_suite_counts_no_stalls() {
    let (catalog, tables) = tpch_session().unwrap();
    let ctx = context(
        catalog,
        ResolutionConf {
            ansi: true,
            ..ResolutionConf::default()
        },
    );
    let config = Arc::new(Config::new());
    let exec = executor(4);
    let runner = QueryRunner::new(exec);
    let pool = root(1 << 30);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for (i, sql) in TPCH_QUERIES.iter().enumerate() {
        let q = i + 1;
        let plan =
            krishiv_sql::parse_and_lower(sql, &krishiv_sql::ParserOptions::default(), SourceId(0))
                .unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        let plan: Plan = block_on(DefaultAnalyzer.analyze(&plan, &ctx))
            .unwrap_or_else(|e| panic!("q{q:02}: {e}"))
            .plan;
        let stats = ProviderStatistics(Arc::clone(&tables) as _);
        let optimized = krishiv_optimizer::optimize_with(&plan, &stats)
            .unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        let physical = DefaultPlanner
            .plan(
                &optimized,
                &PlanningContext::new(Arc::clone(&tables) as _, Arc::clone(&config)),
            )
            .unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        let worker = WorkerContext::new(Arc::clone(&tables) as _);
        let query = counting_query(&pool, u64::try_from(q).unwrap());
        let probe = PauseProbe::start();
        let start = Instant::now();
        let out = rt.block_on(async {
            let mut stream = runner.submit(physical, worker, Arc::clone(&query)).await?;
            let mut out = Vec::new();
            while let Some(b) = stream.next().await {
                out.push(b?.into_parts().0);
            }
            query.finished().await;
            Ok::<_, KrishivError>(out)
        });
        let elapsed = start.elapsed();
        // A failed run left the query unfinished: wait for its tasks to end (their metrics merge,
        // their memory is released) before reading the worst poll.
        rt.block_on(query.finished());
        let pauses = probe.finish();
        let out = match out {
            Ok(out) => out,
            Err(e)
                if e.to_string().contains("without yielding")
                    && stall_excused(&query, Some(&e), pauses.as_deref(), &format!("q{q:02}")) =>
            {
                continue;
            }
            Err(e) => panic!("q{q:02}: {e}"),
        };
        let got: usize = out.iter().map(RecordBatch::num_rows).sum();
        eprintln!("q{q:02}: {got} rows in {elapsed:.2?}");
        // A run can end `Ok` with a stall counted (the stalled poll had sent the last batch): the
        // error the query stored describes the poll.
        if query.metrics().drivers.stalls == 0
            || !stall_excused(&query, None, pauses.as_deref(), &format!("q{q:02}"))
        {
            assert_no_stalls(&query, &format!("q{q:02}"));
        }
    }
    assert_released(&pool);
}

/// Splits one input batch into `chunk`-row outputs, so one very large batch
/// is processed in bounded slices; the driver yields every 8 outputs.
struct Chunked {
    chunk: usize,
}

impl Operator for Chunked {
    fn schema(&self) -> SchemaRef {
        int_schema()
    }

    fn local_state(&self, _ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(0usize))
    }

    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let offset = local
            .downcast_mut::<usize>()
            .ok_or_else(|| internal("wrong local state for Chunked"))?;
        let rows = input.num_rows();
        if *offset >= rows {
            *offset = 0;
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let len = self.chunk.min(rows - *offset);
        let out = input.slice(*offset, len)?;
        *offset += len;
        Ok(OperatorOutput::HaveMoreOutput(out))
    }
}

/// Spins for this many stall thresholds of CPU time in one `execute` call: the negative
/// control showing the stall detector trips on an unchunked operator over
/// a large batch.
struct Spin(u32);
/// Spins until this thread has run for `d` of CPU time. The stall detector
/// charges a poll its slice minus the thread's run-queue wait, so a spin
/// timed by the wall clock holds the CPU for less than `d` on a loaded
/// machine (the thread is preempted for part of it) and may not trip it.
#[cfg(unix)]
fn spin_on_cpu(d: Duration) {
    let cpu = || {
        let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
        Duration::new(
            t.tv_sec.unsigned_abs(),
            u32::try_from(t.tv_nsec).unwrap_or(0),
        )
    };
    let start = cpu();
    while cpu().saturating_sub(start) < d {
        std::hint::spin_loop();
    }
}

/// Targets without `rustix::time` (Windows) time the spin by the wall clock:
/// the test compiles there, and is only as reliable as a wall-clock spin.
#[cfg(not(unix))]
fn spin_on_cpu(d: Duration) {
    let start = std::time::Instant::now();
    while start.elapsed() < d {
        std::hint::spin_loop();
    }
}

impl Operator for Spin {
    fn schema(&self) -> SchemaRef {
        int_schema()
    }

    fn local_state(&self, _ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(()))
    }

    fn execute(&self, input: &Batch, _local: &mut LocalState) -> Result<OperatorOutput> {
        spin_on_cpu(stall_threshold() * self.0);
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
}

fn big_batch(rows: usize) -> (SchemaRef, Batch) {
    let schema = int_schema();
    let values = Int64Array::from_iter_values(0..i64::try_from(rows).unwrap());
    let data = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(values) as Arc<dyn Array>],
    )
    .unwrap();
    (schema, Batch::new(data))
}

/// One very large batch is processed in chunks: the query succeeds with no
/// stalls, and the yield count (not time) shows the driver yielded between
/// slices.
#[tokio::test]
async fn a_very_large_batch_is_processed_in_chunks() {
    const ROWS: usize = 200_000;
    const CHUNK: usize = 1_000;
    // 200 outputs; the driver yields once per source batch and every 8
    // extra outputs.
    let runner = QueryRunner::new(executor(2));
    let pool = root(1 << 30);
    let q = counting_query(&pool, 1);
    let (schema, batch) = big_batch(ROWS);
    let scan = Arc::new(Scan(krishiv_exec::testing::Batches::new(
        schema,
        vec![batch],
    )));
    let plan = Arc::new(krishiv_exec::testing::Pipe(
        scan,
        Arc::new(Chunked { chunk: CHUNK }),
    ));
    let out = match run(&runner, plan, &q).await {
        Ok(out) => out,
        Err(e)
            if e.to_string().contains("without yielding")
                && excused_by_load("the chunked operator") =>
        {
            // `run` has finished the query: nothing else is checkable, but its memory is back.
            assert_released(&pool);
            return;
        }
        Err(e) => panic!("{e}"),
    };
    assert_eq!(rows(&out), ROWS);
    if q.metrics().drivers.stalls == 0 || !excused_by_load("the chunked operator") {
        assert_no_stalls(&q, "the chunked operator");
    }
    let yields = q.metrics().drivers.yields;
    assert!(
        yields >= 20,
        "the driver yielded between slices: {yields} yields"
    );
    assert_released(&pool);
}

/// Blocks its thread in every `execute` call.
struct BlockingSleep;

impl Operator for BlockingSleep {
    fn schema(&self) -> SchemaRef {
        int_schema()
    }

    fn local_state(&self, _ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(()))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the operator exists to block a worker, which the detector must catch"
    )]
    fn execute(&self, input: &Batch, _local: &mut LocalState) -> Result<OperatorOutput> {
        std::thread::sleep(stall_threshold() * 3);
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
}

/// Time off a CPU counts when it isn't paging: a poll that blocks trips the
/// detector with almost no CPU time. The first polls may also page code in,
/// which can excuse them, so it blocks on several.
#[tokio::test]
async fn a_blocking_operator_trips_the_stall_detector() {
    let runner = QueryRunner::new(executor(1));
    let pool = root(1 << 30);
    let q = query(&pool, 1);
    let (schema, batch) = big_batch(10);
    let scan = Arc::new(Scan(krishiv_exec::testing::Batches::new(
        schema,
        vec![batch; 16],
    )));
    let plan = Arc::new(krishiv_exec::testing::Pipe(scan, Arc::new(BlockingSleep)));
    let e = run(&runner, plan, &q).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert!(e.to_string().contains("without yielding"), "{e}");
    assert!(q.metrics().drivers.stalls >= 1);
    assert_released(&pool);
}

/// Without chunking, one long `execute` call trips the stall detector: the
/// query fails and the counters record the stall.
#[tokio::test]
async fn an_unchunked_operator_trips_the_stall_detector() {
    let runner = QueryRunner::new(executor(1));
    let pool = root(1 << 30);
    let q = query(&pool, 1);
    let (schema, batch) = big_batch(1_000);
    let scan = Arc::new(Scan(krishiv_exec::testing::Batches::new(
        schema,
        vec![batch],
    )));
    let plan: Arc<dyn ExecNode> = Arc::new(krishiv_exec::testing::Pipe(scan, Arc::new(Spin(3))));
    let e = run(&runner, plan, &q).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert!(e.to_string().contains("without yielding"), "{e}");
    assert!(q.metrics().drivers.stalls >= 1);
    assert_released(&pool);
}

/// The pause excuse never hides a real stall: an operator that spins for twenty thresholds without
/// yielding fails, and the pauses measured in the same run do not explain its stalled poll (the
/// pauses this excuse is for are up to about four thresholds).
#[tokio::test]
async fn a_busy_loop_stays_a_stall_under_the_pause_probe() {
    let runner = QueryRunner::new(executor(1));
    let pool = root(1 << 30);
    let q = query(&pool, 1);
    let (schema, batch) = big_batch(1_000);
    let scan = Arc::new(Scan(krishiv_exec::testing::Batches::new(
        schema,
        vec![batch],
    )));
    let plan: Arc<dyn ExecNode> = Arc::new(krishiv_exec::testing::Pipe(scan, Arc::new(Spin(20))));
    let probe = PauseProbe::start();
    let e = run(&runner, plan, &q).await.unwrap_err();
    let pauses = probe.finish();
    assert!(e.to_string().contains("without yielding"), "{e}");
    assert!(q.metrics().drivers.stalls >= 1);
    assert!(
        stalled_poll(&e.to_string()).is_some(),
        "the stall error names its poll: {e}"
    );
    assert!(
        !excused_by_pause(&q, Some(&e), pauses.as_deref(), "the busy loop"),
        "a {:?} busy loop was excused by the pauses {pauses:?}",
        stall_threshold() * 20
    );
    assert_released(&pool);
}
