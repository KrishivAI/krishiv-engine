// SPDX-License-Identifier: Apache-2.0
//! The active streaming queries of the process, and how one starts and ends (design DS-2 §3,
//! §3.1).
//!
//! The map of active queries is process state: a query's id comes from its checkpoint, and two
//! runs over one checkpoint conflict whatever session or runtime started them. Everything else
//! (names, limits, the manager's list) looks at the entries of one session or one runtime.
//!
//! The rules follow Spark's `StreamingQueryManager`: the name is checked before the id, an old
//! run of the same id is stopped outside the lock, and the loser of a race for one id gets
//! `CONCURRENT_QUERY`.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::config::{
    STREAM_MAX_ACTIVE_QUERIES, STREAM_MAX_ACTIVE_QUERIES_PER_PRINCIPAL,
    STREAM_RECOVERY_CLOSE_TIMEOUT,
};
use krishiv_common::error::{
    ConcurrentQuery, KrishivError, KrishivStreamQueryIdActive, KrishivStreamQueryNameActive,
    KrishivStreamTooManyQueries,
};
use krishiv_stream::coordinator::drive::DriveEnd;
use krishiv_stream::recovery::WriterClaim;
use krishiv_stream::sinks::memory::MemoryTables;
use tokio::sync::watch;

use super::run::TempCheckpoint;
use super::{
    Hook, Inner, Phase, Signals, SinkProgress, SourceProgress, StopState, StreamingQuery,
    StreamingQueryProgress, StreamingQueryStatus, WorkingFor, lock,
};
use crate::partitions::internal;
use crate::session::SessionState;
use crate::streams::{DeliveryGuarantee, StreamInfo, StreamState};

/// Whether a start with the id of an active query stops that one (Spark's key).
const STOP_ACTIVE_RUN: &str = "spark.sql.streaming.stopActiveRunOnRestart";

static ACTIVE: Mutex<Vec<Arc<Inner>>> = Mutex::new(Vec::new());

/// What a session keeps about its streaming queries. The session and each of its queries hold it.
pub(crate) struct SessionStreams {
    /// Set under the [`ACTIVE`] lock, so no query is admitted after [`Self::close`] looked.
    closed: Mutex<bool>,
    /// The end of a query since the last `reset_terminated`: its `STREAM_FAILED` error, if any.
    pub(super) terminated: watch::Sender<Option<Option<KrishivError>>>,
    /// The temporary checkpoints of failed queries, removed when the session closes.
    kept: Mutex<Vec<TempCheckpoint>>,
    /// The tables of the memory sink, read through their temporary views.
    pub(super) tables: Arc<MemoryTables>,
}

impl SessionStreams {
    pub(crate) fn new() -> Self {
        Self {
            closed: Mutex::new(false),
            terminated: watch::Sender::new(None),
            kept: Mutex::new(Vec::new()),
            tables: MemoryTables::new(),
        }
    }

    /// Keeps a failed query's temporary checkpoint until the session closes. A session that is
    /// closed already removes it at once.
    pub(super) fn keep(&self, checkpoint: TempCheckpoint) {
        let closed = lock(&self.closed);
        if !*closed {
            lock(&self.kept).push(checkpoint);
        }
    }

    /// The active queries of this session.
    pub(super) fn active(self: &Arc<Self>) -> Vec<Arc<Inner>> {
        lock(&ACTIVE)
            .iter()
            .filter(|q| Arc::ptr_eq(&q.streams, self))
            .cloned()
            .collect()
    }

    /// Stops this session's queries and admits no more. Blocks until they have ended, together for
    /// at most `limit`; one that has not ended by then keeps its stop request and is named in a
    /// warning. A query whose own thread closes the session is not waited for, and none is on a
    /// current-thread tokio runtime: the wait would stop every other task of that runtime.
    pub(crate) fn close(self: &Arc<Self>, limit: Duration) {
        let queries = self.request_stops();
        let now = Instant::now();
        let deadline = now
            .checked_add(limit)
            .unwrap_or_else(|| now + Duration::from_secs(86_400));
        let wait = || {
            for q in queries.iter().filter(|q| !q.on_own_thread()) {
                if !q.block_ended(deadline) {
                    tracing::warn!(
                        id = %q.id, run_id = %q.run_id,
                        "a streaming query has not ended {} ms after its session closed",
                        limit.as_millis()
                    );
                }
            }
        };
        match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
            Ok(tokio::runtime::RuntimeFlavor::CurrentThread) => {}
            // Not `block_in_place`: it panics in a `LocalSet`, and this runs in a `Drop`.
            _ => wait(),
        }
        let kept = std::mem::take(&mut *lock(&self.kept));
        drop(kept);
    }

    /// Refuses new queries and asks the running ones to stop, without waiting for them: the
    /// callers that end another session (an administrator, a drain) may be on an async worker.
    pub(crate) fn request_close(self: &Arc<Self>) {
        drop(self.request_stops());
    }

    fn request_stops(self: &Arc<Self>) -> Vec<Arc<Inner>> {
        let queries = {
            let active = lock(&ACTIVE);
            *lock(&self.closed) = true;
            active
                .iter()
                .filter(|q| Arc::ptr_eq(&q.streams, self))
                .cloned()
                .collect::<Vec<_>>()
        };
        for q in &queries {
            q.request_stop();
        }
        queries
    }

    /// A query of this session ended: kept if it is the first since the last reset, or failed.
    fn note_terminated(&self, error: Option<KrishivError>) {
        self.terminated.send_if_modified(|last| {
            if last.is_none() || error.is_some() {
                *last = Some(error);
                return true;
            }
            false
        });
    }
}

/// How long closing a session waits for its queries.
pub(crate) fn close_timeout(state: &SessionState) -> Duration {
    state
        .conf
        .snapshot()
        .get(&STREAM_RECOVERY_CLOSE_TIMEOUT)
        .and_then(krishiv_common::config::ConfigValue::as_duration)
        .unwrap_or(Duration::from_secs(10))
}

/// A query to start.
pub(super) struct NewQuery {
    pub(super) id: String,
    pub(super) run_id: String,
    pub(super) name: Option<String>,
    pub(super) guarantee: DeliveryGuarantee,
    /// The writer it starts as.
    pub(super) claim: WriterClaim,
    /// Whether the checkpoint would take this start. Asked only before an active run of the same id is stopped for it:
    /// a start that is refused leaves that run as it is.
    pub(super) admitted: BoxFuture<'static, Result<(), KrishivError>>,
}

/// What a query's thread tells the query's handles.
#[derive(Clone)]
pub(super) struct Launch(Arc<Inner>);

impl Launch {
    /// Runs `hook` when the query is asked to stop, at once if it was already.
    pub(super) fn on_stop(&self, hook: impl Fn() + Send + Sync + 'static) {
        self.0.on_stop(Box::new(hook) as Hook);
    }

    /// The source and the sink are open: `start()` returns.
    pub(super) fn started(&self) {
        self.set_status("Waiting for next trigger", false, false);
        self.publish(StreamState::Running, None);
        self.0.started.store(true, Ordering::Release);
        self.0.signals.send_modify(|s| s.phase = Phase::Running);
    }

    /// A batch found its session dropped, so its error is the stop that the drop is about to ask for.
    pub(super) fn session_gone(&self) {
        self.0.session_gone.store(true, Ordering::Release);
    }

    /// Whether [`Self::session_gone`] was called.
    pub(super) fn is_session_gone(&self) -> bool {
        self.0.session_gone.load(Ordering::Acquire)
    }

    pub(super) fn set_plan(&self, plan: String) {
        // One run has one plan.
        let _ = self.0.plan.set(plan);
    }

    pub(super) fn set_status(&self, message: &str, data: bool, active: bool) {
        *lock(&self.0.status) = StreamingQueryStatus::new(message, data, active);
    }

    /// A check of the sources begins.
    pub(super) fn tick(&self) {
        self.0.ticks.fetch_add(1, Ordering::AcqRel);
        self.set_status("Getting offsets from the source", false, true);
    }

    /// The check that began last found nothing new.
    pub(super) fn idle(&self) {
        self.set_status("Waiting for data to arrive", false, false);
        let tick = self.0.ticks.load(Ordering::Acquire);
        self.0.signals.send_modify(|s| s.idle_tick = tick);
    }

    /// Epoch `batch_id` is committed, or, with no duration, nothing arrived for it.
    pub(super) fn progress(
        &self,
        batch_id: u64,
        timestamp_ms: i64,
        duration_ms: Option<i64>,
        previous_timestamp_ms: Option<i64>,
        source: SourceProgress,
        sink: SinkProgress,
    ) {
        self.0.report(StreamingQueryProgress {
            id: self.0.id.clone(),
            run_id: self.0.run_id.clone(),
            name: self.0.name.clone(),
            timestamp_ms,
            batch_id,
            batch_duration_ms: duration_ms.unwrap_or(0),
            previous_timestamp_ms,
            sources: vec![source],
            sink,
        });
        if let Some(took) = duration_ms {
            self.set_status("Waiting for next trigger", true, false);
            self.update_row(|row| {
                row.last_progress_ms = Some(timestamp_ms.saturating_add(took));
                row.epoch_latency_ms = Some(took);
            });
        }
    }

    /// Marks the current thread as working for this query until the guard is dropped, so waits
    /// for the query on it are refused instead of never ending (`foreach_batch`,
    /// `foreach`).
    pub(super) fn enter(&self) -> impl Drop + use<> {
        WorkingFor::enter(&self.0.run_id)
    }

    fn publish(&self, state: StreamState, error: Option<&KrishivError>) {
        let error = error.map(|e| self.shown_cause(e));
        self.update_row(|row| {
            row.state = state;
            row.error = error;
        });
    }

    /// The text of `e` as other principals may read it in `system.streams` and the status: cut and
    /// redacted as every error text of the `system` tables is.
    fn shown_cause(&self, e: &KrishivError) -> String {
        let policy = self
            .0
            .runtime
            .upgrade()
            .map_or_else(crate::system::TextPolicy::default, |rt| {
                crate::system::TextPolicy::from_config(&rt.config)
            });
        match e.text_for_others() {
            Some(text) => policy.apply_message_with(&text, &[]),
            None => policy.apply_message_with(&super::cause_text(e), e.message_parameters()),
        }
    }

    /// Changes this query's row of `system.streams`.
    fn update_row(&self, change: impl FnOnce(&mut StreamInfo)) {
        if let Some(runtime) = self.0.runtime.upgrade() {
            let mut row = lock(&self.0.row);
            change(&mut row);
            runtime.streams.upsert(row.clone());
        }
    }
}

/// Removes the entry of exactly this run.
fn unregister(q: &Arc<Inner>) {
    lock(&ACTIVE).retain(|a| !Arc::ptr_eq(a, q));
}

/// Takes `query` off this process's list, as a query that another process runs: a start with its id does not stop it.
#[cfg(test)]
pub(super) fn run_elsewhere(query: &StreamingQuery) {
    unregister(&query.0);
}

/// How many wait for the one active query of the session `state` to get on.
#[cfg(test)]
pub(super) fn waiting_for(state: &SessionState) -> usize {
    let active = lock(&ACTIVE);
    let query = active
        .iter()
        .find(|a| Arc::ptr_eq(&a.streams, &state.streams));
    query.map_or(0, |q| q.signals.receiver_count())
}

/// Stops the query if the caller of `start()` gives up before it returned.
struct Abandoned<'a>(Option<&'a Inner>);

impl Drop for Abandoned<'_> {
    fn drop(&mut self) {
        if let Some(q) = self.0 {
            q.request_stop();
        }
    }
}

/// Starts `new` for the session `state`: registers it, runs `body` on a thread of its own and
/// returns once `body` called [`Launch::started`] or ended. `body` must end soon after the hooks
/// it gave [`Launch::on_stop`] ran.
///
/// An error `body` returns before `started` is the error of the start, as it is; a later one is
/// the query's `exception()`.
pub(super) async fn launch<B>(
    state: &SessionState,
    new: NewQuery,
    body: B,
) -> Result<StreamingQuery, KrishivError>
where
    B: FnOnce(Launch) -> Result<DriveEnd, KrishivError> + Send + 'static,
{
    let mut row = StreamInfo::new(
        new.id.clone(),
        &state.principal,
        crate::system::now_ms(),
        new.guarantee,
    );
    row.name.clone_from(&new.name);
    let q = Arc::new(Inner {
        id: new.id,
        run_id: new.run_id,
        name: new.name,
        runtime: Arc::downgrade(&state.runtime),
        claim: new.claim,
        owner: crate::sessions::owner_key(&state.principal),
        conf: Arc::clone(&state.conf),
        streams: Arc::clone(&state.streams),
        signals: watch::Sender::new(Signals {
            phase: Phase::Starting,
            idle_tick: 0,
        }),
        result: OnceLock::new(),
        ended: Mutex::new(false),
        ended_cv: Condvar::new(),
        stop: Mutex::new(StopState::default()),
        ticks: AtomicU64::new(0),
        status: Mutex::new(StreamingQueryStatus::new(
            "Initializing sources",
            false,
            false,
        )),
        progress: Mutex::new(VecDeque::new()),
        plan: OnceLock::new(),
        started: AtomicBool::new(false),
        session_gone: AtomicBool::new(false),
        row: Mutex::new(row),
    });
    let operates = operates_sessions(state).await;
    if let Some(old) = admit(state, &q, Some(operates))? {
        // An active run that is still starting may not be in the log yet. One that this start would lose against is
        // waited for, so that the log answers with it.
        if q.claim.is_behind(&old.claim) {
            old.wait_until(|s| s.phase != Phase::Starting).await;
        }
        new.admitted.await?;
        tracing::warn!(
            "Stopping existing streaming query [id={}, runId={}], as a new run is being started.",
            old.id,
            old.run_id
        );
        old.stop().await?;
        admit(state, &q, None)?;
    }
    let thread = std::thread::Builder::new()
        .name(format!("krishiv-stream-{}", q.label().replace('\0', "?")))
        // The thread plans and runs queries, `foreachBatch` code included.
        .stack_size(krishiv_common::stack::BIG_STACK);
    let launch = Launch(Arc::clone(&q));
    launch.update_row(|_| {});
    let spawned = thread.spawn(move || run_thread(&launch, body));
    if let Err(e) = spawned {
        let error = internal(format!("cannot start a streaming query's thread: {e}"));
        finish(&Launch(Arc::clone(&q)), Err(error.clone()));
        return Err(error);
    }
    let mut abandoned = Abandoned(Some(&q));
    q.wait_until(|s| s.phase != Phase::Starting).await;
    abandoned.0 = None;
    drop(abandoned);
    if !q.has_started()
        && let Some(e) = q.error()
    {
        return Err(e.clone());
    }
    Ok(StreamingQuery(q))
}

/// Whether the session may touch the queries of other principals: an admin of the grants whose
/// session policy allows it too, so a read-only or no-paths session of an admin may not.
async fn operates_sessions(state: &SessionState) -> bool {
    if !state.grants.as_ref().is_some_and(|g| g.is_admin()) {
        return false;
    }
    krishiv_plan::analyzer::authorize_quietly(
        &*state.policy,
        &state.principal,
        &krishiv_plan::analyzer::Securable::System("sessions".into()),
        krishiv_plan::analyzer::Privilege::Operate,
    )
    .await
    .is_ok()
}

/// Registers `q`, or returns the active run of the same id that must be stopped first (only with
/// `replace`, which says whether the session may stop another principal's run; without it such a
/// run has won a race).
fn admit(
    state: &SessionState,
    q: &Arc<Inner>,
    replace: Option<bool>,
) -> Result<Option<Arc<Inner>>, KrishivError> {
    let mut active = lock(&ACTIVE);
    if *lock(&q.streams.closed) {
        return Err(internal(
            "the session was closed while a streaming query was starting".to_owned(),
        ));
    }
    if let Some(name) = &q.name
        && active
            .iter()
            .any(|a| Arc::ptr_eq(&a.streams, &q.streams) && a.name.as_ref() == Some(name))
    {
        return Err(KrishivStreamQueryNameActive { name: name.clone() }.into());
    }
    let old = active.iter().find(|a| a.id == q.id).cloned();
    if let Some(old) = &old {
        let Some(operates) = replace else {
            return Err(ConcurrentQuery {}.into());
        };
        let wanted = state
            .conf
            .value(STOP_ACTIVE_RUN)
            .is_none_or(|v| v.trim().eq_ignore_ascii_case("true"));
        // Another engine's queries are not this session's to touch, whoever asks.
        let may = old.owner == q.owner || (operates && old.runtime.ptr_eq(&q.runtime));
        if !wanted || !may {
            return Err(KrishivStreamQueryIdActive { id: q.id.clone() }.into());
        }
    }
    // The run about to be replaced gives its place back.
    let others = |of_owner: bool| {
        active
            .iter()
            .filter(|a| old.as_ref().is_none_or(|o| !Arc::ptr_eq(o, a)))
            .filter(|a| a.runtime.ptr_eq(&q.runtime) && (!of_owner || a.owner == q.owner))
            .count()
    };
    for (entry, of_owner, scope) in [
        (&STREAM_MAX_ACTIVE_QUERIES, false, "in this engine"),
        (
            &STREAM_MAX_ACTIVE_QUERIES_PER_PRINCIPAL,
            true,
            "for this principal",
        ),
    ] {
        let limit = state
            .runtime
            .config
            .get(entry)
            .and_then(krishiv_common::config::ConfigValue::as_int)
            .and_then(|n| usize::try_from(n).ok());
        let n = others(of_owner);
        if let Some(limit) = limit.filter(|limit| n >= *limit) {
            return Err(KrishivStreamTooManyQueries {
                active: n.to_string(),
                scope: scope.to_owned(),
                key: entry.key.to_owned(),
                limit: limit.to_string(),
            }
            .into());
        }
    }
    if old.is_none() {
        active.push(Arc::clone(q));
    }
    Ok(old)
}

fn run_thread<B>(launch: &Launch, body: B)
where
    B: FnOnce(Launch) -> Result<DriveEnd, KrishivError>,
{
    let _own = launch.enter();
    let given = launch.clone();
    let end = catch_unwind(AssertUnwindSafe(move || body(given))).unwrap_or_else(|panic| {
        let what = panic
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "no message".to_owned());
        Err(internal(format!(
            "a streaming query's thread panicked: {what}"
        )))
    });
    finish(launch, end);
}

/// The end of a run. The order matters: a waiter that sees `Ended` finds the result, no entry in
/// the registry (the name is free) and the session's termination record.
fn finish(launch: &Launch, end: Result<DriveEnd, KrishivError>) {
    let q = &launch.0;
    let error = end.err();
    let state = if error.is_some() {
        StreamState::Failed
    } else {
        StreamState::Stopped
    };
    launch.publish(state, error.as_ref());
    let message = match &error {
        Some(e) => format!("Terminated with exception: {}", launch.shown_cause(e)),
        None => "Stopped".to_owned(),
    };
    launch.set_status(&message, false, false);
    let failed = error.as_ref().map(|e| q.stream_failed(e));
    // Only this function sets it, once per run.
    let _ = q.result.set(error);
    unregister(q);
    if q.has_started() || failed.is_none() {
        q.streams.note_terminated(failed);
    }
    // The hooks hold the query's context: nothing is left to stop.
    let hooks = std::mem::take(&mut lock(&q.stop).hooks);
    drop(hooks);
    q.signals.send_modify(|s| s.phase = Phase::Ended);
    *lock(&q.ended) = true;
    q.ended_cv.notify_all();
}
