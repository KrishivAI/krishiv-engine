// SPDX-License-Identifier: Apache-2.0
//! Streaming queries of a session (design DS-2 §1, §3): [`StreamingQuery`], the handle of one
//! query, and [`StreamingQueryManager`], the queries of one session.
//!
//! A query runs on an operating-system thread of its own (`registry.rs` starts it), because the
//! driver's future is not `Send`; its tasks run on the engine runtime's executor. A handle holds
//! no session: a session that is dropped stops its queries, and dropping a handle stops nothing.

mod dynamic_target;
mod env;
mod manager;
mod registry;
mod rights;
mod run;
mod start;
mod table_target;
#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use krishiv_common::error::{
    KrishivError, KrishivStreamStopTimeout, KrishivStreamTimeoutNotPositive,
    KrishivStreamWaitOnOwnThread, StreamFailed,
};
use krishiv_memory::{Clock, SystemClock};
use tokio::sync::watch;

pub use manager::StreamingQueryManager;
pub(crate) use registry::{SessionStreams, close_timeout};
pub(crate) use start::{Request, Target, plain, start};

use crate::conf::ConfStore;
use crate::runtime::EngineRuntime;
use crate::streams::StreamInfo;

/// How long `stop()` waits, zero for no limit (Spark's key).
const STOP_TIMEOUT: &str = "spark.sql.streaming.stopTimeout";
/// How many progress reports a query keeps (Spark's key).
const NUM_PROGRESS: &str = "spark.sql.streaming.numRecentProgressUpdates";

type Hook = Box<dyn Fn() + Send + Sync>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Where a query is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Its source and sink are not open yet: `start()` has not returned.
    Starting,
    Running,
    /// Its thread is over; `Inner::result` is set.
    Ended,
}

/// What an asynchronous waiter watches.
#[derive(Debug, Clone, Copy)]
struct Signals {
    phase: Phase,
    /// The number of the last tick that found no new data.
    idle_tick: u64,
}

#[derive(Default)]
struct StopState {
    requested: bool,
    /// The query is over, whether it was asked to stop or not.
    ended: bool,
    hooks: Vec<Hook>,
    /// Run at the request to stop or at the end of the query, whichever comes first.
    end_hooks: Vec<Hook>,
}

/// One run of a streaming query, shared by its handles, its thread and the registry.
struct Inner {
    id: String,
    run_id: String,
    name: Option<String>,
    /// The runtime it runs on. Weak: the runtime's owner decides how long it lives.
    runtime: Weak<EngineRuntime>,
    /// The starting principal ([`crate::sessions::owner_key`]).
    owner: String,
    conf: Arc<ConfStore>,
    streams: Arc<SessionStreams>,
    signals: watch::Sender<Signals>,
    /// The first error, or `None` for a query that was stopped or finished its data.
    result: OnceLock<Option<KrishivError>>,
    ended: Mutex<bool>,
    ended_cv: Condvar,
    stop: Mutex<StopState>,
    /// Ticks started so far; see [`StreamingQuery::process_all_available`].
    ticks: AtomicU64,
    status: Mutex<StreamingQueryStatus>,
    progress: Mutex<VecDeque<StreamingQueryProgress>>,
    plan: OnceLock<String>,
    /// Whether the source and the sink were opened: an error before that is the start's own.
    started: AtomicBool,
    /// See [`registry::Launch::session_gone`].
    session_gone: AtomicBool,
    /// The query's row of `system.streams`.
    row: Mutex<StreamInfo>,
}

thread_local! {
    /// The runs this thread is working for: a query's own thread, or an executor thread inside
    /// one of its `foreach` or `foreach_batch` calls. Waiting for such a query here would never end.
    static WORKING_FOR: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Marks this thread as working for a run until it is dropped.
struct WorkingFor;

impl WorkingFor {
    fn enter(run_id: &str) -> Self {
        WORKING_FOR.with(|w| w.borrow_mut().push(run_id.to_owned()));
        Self
    }
}

impl Drop for WorkingFor {
    fn drop(&mut self) {
        WORKING_FOR.with(|w| w.borrow_mut().pop());
    }
}

/// The streaming runs the calling thread works for. A server that runs a query's own code on
/// another thread (a `foreachBatch` function's calls back into its session) captures this on the
/// query's thread and enters it there, so that waiting for the query is still refused.
#[derive(Clone, Debug, Default)]
pub struct OwnThread(Vec<String>);

impl OwnThread {
    /// The runs of the calling thread.
    #[must_use]
    pub fn current() -> Self {
        Self(WORKING_FOR.with(|w| w.borrow().clone()))
    }

    /// Marks the calling thread as working for these runs until the guard is dropped.
    #[must_use]
    pub fn enter(&self) -> OwnThreadGuard {
        OwnThreadGuard {
            _runs: self.0.iter().map(|run| WorkingFor::enter(run)).collect(),
            _this_thread: PhantomData,
        }
    }
}

/// The mark of [`OwnThread::enter`]; it stays on its thread.
pub struct OwnThreadGuard {
    _runs: Vec<WorkingFor>,
    _this_thread: PhantomData<*const ()>,
}

impl std::fmt::Debug for OwnThreadGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OwnThreadGuard")
    }
}

impl Inner {
    fn on_own_thread(&self) -> bool {
        WORKING_FOR.with(|w| w.borrow().contains(&self.run_id))
    }

    fn refuse_own_thread(&self) -> Result<(), KrishivError> {
        if self.on_own_thread() {
            return Err(KrishivStreamWaitOnOwnThread {}.into());
        }
        Ok(())
    }

    fn phase(&self) -> Phase {
        self.signals.borrow().phase
    }

    fn has_started(&self) -> bool {
        self.started.load(Ordering::Acquire)
    }

    fn error(&self) -> Option<&KrishivError> {
        self.result.get().and_then(Option::as_ref)
    }

    /// The name, or the id of a query without one.
    fn label(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.id)
    }

    /// Asks the query to stop, without waiting. Does nothing the second time.
    fn request_stop(&self) {
        let (hooks, end_hooks) = {
            let mut stop = lock(&self.stop);
            stop.requested = true;
            (
                std::mem::take(&mut stop.hooks),
                std::mem::take(&mut stop.end_hooks),
            )
        };
        for hook in hooks.iter().chain(&end_hooks) {
            hook();
        }
    }

    /// The query is over: runs the end hooks a stop has not run. The others are dropped, as
    /// nothing is left to stop: they hold the query's context.
    fn note_end(&self) {
        let (hooks, end_hooks) = {
            let mut stop = lock(&self.stop);
            stop.ended = true;
            (
                std::mem::take(&mut stop.hooks),
                std::mem::take(&mut stop.end_hooks),
            )
        };
        drop(hooks);
        for hook in &end_hooks {
            hook();
        }
    }

    /// Runs `hook` when the query is asked to stop or ends by itself, at once if it did already.
    fn on_end(&self, hook: Hook) {
        {
            let mut stop = lock(&self.stop);
            if !stop.requested && !stop.ended {
                stop.end_hooks.push(hook);
                return;
            }
        }
        hook();
    }

    /// Runs `hook` when the query is asked to stop, at once if it was already.
    fn on_stop(&self, hook: Hook) {
        {
            let mut stop = lock(&self.stop);
            if !stop.requested {
                stop.hooks.push(hook);
                return;
            }
        }
        hook();
    }

    async fn wait_until(&self, done: impl Fn(Signals) -> bool) {
        let mut rx = self.signals.subscribe();
        // The sender lives in `self`, so this fails never.
        let _ = rx.wait_for(|s| done(*s)).await;
    }

    async fn wait_ended(&self) {
        self.wait_until(|s| s.phase == Phase::Ended).await;
    }

    /// Blocks this thread until the query ended or `deadline` passed: for places that cannot
    /// await (`Drop`). Returns whether it ended.
    fn block_ended(&self, deadline: Instant) -> bool {
        let mut ended = lock(&self.ended);
        while !*ended {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            ended = self
                .ended_cv
                .wait_timeout(ended, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    async fn stop(&self) -> Result<(), KrishivError> {
        self.request_stop();
        if self.on_own_thread() {
            return Ok(());
        }
        let limit = self
            .conf
            .value(STOP_TIMEOUT)
            .and_then(|v| krishiv_stream::trigger::spark_time(&v))
            .unwrap_or_default();
        if limit.is_zero() {
            self.wait_ended().await;
            return Ok(());
        }
        if within(limit, self.wait_ended()).await?.is_some() {
            return Ok(());
        }
        Err(KrishivStreamStopTimeout {
            query: self.label().to_owned(),
            timeout: limit.as_millis().to_string(),
        }
        .into())
    }

    /// The death cause as Spark reports it to a waiter.
    fn failure(&self) -> Result<(), KrishivError> {
        match self.error() {
            None => Ok(()),
            Some(e) => Err(self.stream_failed(e)),
        }
    }

    fn stream_failed(&self, e: &KrishivError) -> KrishivError {
        StreamFailed {
            id: self.id.clone(),
            run_id: self.run_id.clone(),
            message: cause_text(e),
        }
        .into()
    }

    fn report(&self, progress: StreamingQueryProgress) {
        let keep = self
            .conf
            .value(NUM_PROGRESS)
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(100);
        let mut ring = lock(&self.progress);
        ring.push_back(progress);
        // Spark drops the oldest while the count is at the limit, so it keeps one fewer.
        while !ring.is_empty() && ring.len() >= keep {
            ring.pop_front();
        }
    }
}

/// `f`'s output, or `None` once `limit` has passed. A limit past the clock's range never does.
async fn within<F: Future>(limit: Duration, f: F) -> Result<Option<F::Output>, KrishivError> {
    let f = std::pin::pin!(f);
    let Some(deadline) = Instant::now().checked_add(limit) else {
        return Ok(Some(f.await));
    };
    let timer = SystemClock::default().sleep_until(deadline)?;
    Ok(match futures::future::select(f, timer).await {
        futures::future::Either::Left((out, _)) => Some(out),
        futures::future::Either::Right(_) => None,
    })
}

/// One epoch, or one check that found no new data, of a streaming query.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamingQueryProgress {
    /// The query's id, the same across restarts from its checkpoint.
    pub id: String,
    /// The id of this run.
    pub run_id: String,
    /// The query's name, if it has one.
    pub name: Option<String>,
    /// When the epoch started, in milliseconds since the Unix epoch.
    pub timestamp_ms: i64,
    /// The epoch; for a check that found nothing, the one that waits for data.
    pub batch_id: u64,
    /// How long the epoch took; zero for a check that found nothing.
    pub batch_duration_ms: i64,
    /// When the check before this one started, if there was one.
    pub previous_timestamp_ms: Option<i64>,
    /// What each source was asked for and gave.
    pub sources: Vec<SourceProgress>,
    /// What the sink was given.
    pub sink: SinkProgress,
}

/// `e` as `STREAM_FAILED` quotes it: an error of a Spark class in full (`[CLASS] text SQLSTATE: x`),
/// one of a Krishiv-only class as its text alone, since Spark's is a Java exception without a class.
fn cause_text(e: &KrishivError) -> String {
    if e.error_class().name().starts_with("KRISHIV_") {
        e.message().to_owned()
    } else {
        e.to_string()
    }
}

impl StreamingQueryProgress {
    /// The rows read from all sources.
    #[must_use]
    pub fn num_input_rows(&self) -> u64 {
        self.sources
            .iter()
            .map(|source| source.num_input_rows)
            .sum()
    }

    /// Rows that arrived per second since the check before this one; zero for the first.
    #[must_use]
    pub fn input_rows_per_second(&self) -> f64 {
        let since = self
            .previous_timestamp_ms
            .map_or(0, |previous| self.timestamp_ms.saturating_sub(previous));
        if since <= 0 {
            0.0
        } else {
            per_second(self.num_input_rows(), since)
        }
    }

    /// Rows processed per second of the epoch.
    #[must_use]
    pub fn processed_rows_per_second(&self) -> f64 {
        per_second(self.num_input_rows(), self.batch_duration_ms.max(1))
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a rate is approximate, as in Spark"
)]
fn per_second(rows: u64, millis: i64) -> f64 {
    rows as f64 * 1_000.0 / millis as f64
}

/// One source's part of a [`StreamingQueryProgress`]. Offsets are not reported yet.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SourceProgress {
    /// Spark's name for the source, with its options.
    pub description: String,
    /// The rows read from it.
    pub num_input_rows: u64,
}

/// The sink's part of a [`StreamingQueryProgress`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SinkProgress {
    /// Spark's name for the sink.
    pub description: String,
    /// The rows written to it; -1 when that is not known, as in Spark.
    pub num_output_rows: i64,
    /// Automatic compactions of the sink's tables that committed since the query started
    /// (`krishiv.stream.sink.autoCompact.enabled`).
    pub compactions: u64,
    /// Automatic compactions given up because another writer changed the table.
    pub compactions_lost: u64,
    /// Automatic compactions that failed. The query goes on.
    pub compactions_failed: u64,
    /// Bytes of the files that the committed compactions replaced.
    pub compacted_bytes: u64,
    /// What the sink itself reports, by name; empty for most sinks.
    pub metrics: BTreeMap<String, String>,
}

/// What a streaming query is doing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamingQueryStatus {
    /// A line for people.
    pub message: String,
    /// Whether the last check found new data.
    pub is_data_available: bool,
    /// Whether an epoch is being processed.
    pub is_trigger_active: bool,
}

impl StreamingQueryStatus {
    fn new(message: &str, is_data_available: bool, is_trigger_active: bool) -> Self {
        Self {
            message: message.to_owned(),
            is_data_available,
            is_trigger_active,
        }
    }
}

/// A streaming query that was started. Clones are handles of the same run, and dropping them
/// does not stop it: call [`Self::stop`], or close the session.
#[derive(Clone)]
pub struct StreamingQuery(Arc<Inner>);

impl std::fmt::Debug for StreamingQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamingQuery")
            .field("id", &self.0.id)
            .field("run_id", &self.0.run_id)
            .field("name", &self.0.name)
            .field("is_active", &self.is_active())
            .finish_non_exhaustive()
    }
}

impl crate::Session {
    /// The streaming queries of this session.
    #[must_use]
    pub fn streams(&self) -> StreamingQueryManager {
        StreamingQueryManager::new(Arc::clone(&self.state.streams))
    }
}

impl StreamingQuery {
    /// The query's id, a UUID. It comes from the checkpoint, so a restart keeps it.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// The id of this run, a UUID that every start makes anew.
    #[must_use]
    pub fn run_id(&self) -> &str {
        &self.0.run_id
    }

    /// The name given with `query_name`.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.0.name.as_deref()
    }

    /// Whether the query is still running.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.0.phase() != Phase::Ended
    }

    /// The error that ended the query, if one did: `STREAM_FAILED`, as [`Self::await_termination`] raises it.
    #[must_use]
    pub fn exception(&self) -> Option<KrishivError> {
        self.0.failure().err()
    }

    /// Stops the query and waits until it has ended, for at most
    /// `spark.sql.streaming.stopTimeout` (zero: no limit). A query that ended already is no error,
    /// whatever ended it. Called from the query's own `foreach` or `foreach_batch`, it only asks for the stop:
    /// the query ends once that call returns.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_STOP_TIMEOUT` when the query has not ended in time. It stays active and
    /// keeps its name.
    pub async fn stop(&self) -> Result<(), KrishivError> {
        self.0.stop().await
    }

    /// Waits until the query ends.
    ///
    /// # Errors
    /// `STREAM_FAILED` when an error ended it; `KRISHIV_STREAM_WAIT_ON_OWN_THREAD` from the
    /// query's own `foreach` or `foreach_batch`.
    pub async fn await_termination(&self) -> Result<(), KrishivError> {
        self.0.refuse_own_thread()?;
        self.0.wait_ended().await;
        self.0.failure()
    }

    /// Waits until the query ends, for at most `timeout`. Returns whether it ended.
    ///
    /// # Errors
    /// As [`Self::await_termination`], and `KRISHIV_STREAM_TIMEOUT_NOT_POSITIVE` for a zero
    /// `timeout`.
    pub async fn await_termination_timeout(&self, timeout: Duration) -> Result<bool, KrishivError> {
        self.0.refuse_own_thread()?;
        if timeout.is_zero() {
            return Err(KrishivStreamTimeoutNotPositive {}.into());
        }
        let ended = within(timeout, self.0.wait_ended()).await?.is_some();
        self.0.failure()?;
        Ok(ended)
    }

    /// Waits until all data that was available at the call is processed and committed: until a
    /// check of the sources that began after the call finds nothing new. With data that never
    /// stops coming this may never return. Meant for tests.
    ///
    /// # Errors
    /// `STREAM_FAILED` when an error ends the query; `KRISHIV_STREAM_WAIT_ON_OWN_THREAD` from the
    /// query's own `foreach` or `foreach_batch`.
    pub async fn process_all_available(&self) -> Result<(), KrishivError> {
        self.0.refuse_own_thread()?;
        let seen = self.0.ticks.load(Ordering::Acquire);
        self.0
            .wait_until(|s| s.phase == Phase::Ended || s.idle_tick > seen)
            .await;
        self.0.failure()
    }

    /// What the query is doing now.
    #[must_use]
    pub fn status(&self) -> StreamingQueryStatus {
        lock(&self.0.status).clone()
    }

    /// The last progress reports, oldest first: as in Spark, one fewer than
    /// `spark.sql.streaming.numRecentProgressUpdates`.
    #[must_use]
    pub fn recent_progress(&self) -> Vec<StreamingQueryProgress> {
        lock(&self.0.progress).iter().cloned().collect()
    }

    /// The newest progress report. `None` before the first one, and always when
    /// `spark.sql.streaming.numRecentProgressUpdates` is 1.
    #[must_use]
    pub fn last_progress(&self) -> Option<StreamingQueryProgress> {
        lock(&self.0.progress).back().cloned()
    }

    /// The physical plan as text, under Spark's header.
    #[must_use]
    pub fn explain(&self) -> String {
        self.0.plan.get().map_or_else(
            || "No physical plan. Waiting for data.".to_owned(),
            |plan| format!("== Physical Plan ==\n{plan}"),
        )
    }
}
