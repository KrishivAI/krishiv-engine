// SPDX-License-Identifier: Apache-2.0
//! Automatic compaction of the Iceberg tables a streaming query appends to (design
//! `0.4-ice-auto-compact.md` §4): `krishiv.stream.sink.autoCompact.enabled`, with the limits of
//! `krishiv.iceberg.autoCompact.*`, all read when the query starts.
//!
//! The sink reports each commit in its table ([`SinkCommitObserver`]). A table that is due waits
//! for the process's one slot and then gets one run, in a task of its own: the sink waits
//! for its commit at most (`commit_turn.rs` of the connector), and a failure is counted and
//! logged while the query goes on. A query that was stopped,
//! failed or finished its data starts no run and cancels the one it has, whose staged files are
//! then dropped; `stop()` does not wait for that.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use krishiv_common::config::{Config, ConfigValue, STREAM_SINK_AUTO_COMPACT_ENABLED};
use krishiv_exec::WorkloadClass;
use krishiv_exec::mv_table::{SinkCommitObserver, SinkCommitted};
use tokio::sync::watch;

use super::state::Turn;
use super::{CLASS, Limits, Ran};
use crate::CancelReason;
use crate::catalog_registry::Inbound;
use crate::runtime::EngineRuntime;
use crate::session::{Session, SessionState};

/// What became of the runs of one streaming query since it started.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    compacted: AtomicU64,
    lost: AtomicU64,
    failed: AtomicU64,
    bytes: AtomicU64,
}

/// The values of [`Counters`] at one moment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    /// Runs that committed.
    pub(crate) compacted: u64,
    /// Runs given up because another writer changed the table.
    pub(crate) lost: u64,
    /// Runs that failed.
    pub(crate) failed: u64,
    /// Bytes of the files the committed runs replaced.
    pub(crate) bytes: u64,
}

impl Counters {
    pub(crate) fn now(&self) -> Counts {
        Counts {
            compacted: self.compacted.load(Ordering::Relaxed),
            lost: self.lost.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }

    fn add(&self, ran: Ran) {
        match ran {
            Ran::Compacted(bytes) => {
                self.bytes.fetch_add(bytes, Ordering::Relaxed);
                self.compacted.fetch_add(1, Ordering::Relaxed);
            }
            Ran::Lost => {
                self.lost.fetch_add(1, Ordering::Relaxed);
            }
            Ran::Failed => {
                self.failed.fetch_add(1, Ordering::Relaxed);
            }
            Ran::Nothing | Ran::Cancelled => {}
        }
    }
}

/// The limits of a streaming query's runs; `None` when they are off. Without the setting,
/// `by_default` decides: on for the queries of a pipeline, off for those of the Spark API.
fn limits(config: &Config, by_default: bool) -> Option<Limits> {
    config
        .get(&STREAM_SINK_AUTO_COMPACT_ENABLED)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(by_default)
        .then(|| Limits::read(config))
        .flatten()
}

/// How a streaming query of a session compacts, as its start found the settings. Everything of the
/// session is weak, as all a query keeps of it: a session its owner dropped has to stop its
/// queries.
pub(crate) struct CompactionPlan {
    session: Weak<SessionState>,
    session_number: u64,
    runtime: Weak<EngineRuntime>,
    limits: Limits,
    /// How the request that started the query reached the `delegated` catalogs: a run uses it too,
    /// never the credential of whatever request came last.
    inbound: Option<Inbound>,
    counters: Arc<Counters>,
}

impl CompactionPlan {
    /// For a query `session` starts now, whose runs `counters` counts; `None` when they are off.
    pub(crate) fn of(
        session: &Session,
        by_default: bool,
        counters: &Arc<Counters>,
    ) -> Option<Self> {
        let (config, _) = session.state.conf.query_snapshot();
        Some(Self {
            session: Arc::downgrade(&session.state),
            session_number: session.state.number,
            runtime: Arc::downgrade(&session.state.runtime),
            limits: limits(&config, by_default)?,
            inbound: session.inbound(),
            counters: Arc::clone(counters),
        })
    }

    /// The handle a run works with: signed in as the request that started the query, not as the
    /// session's latest.
    fn handle(&self, held: &Held) -> Option<Session> {
        let mut session = held.session()?;
        session.request_inbound.clone_from(&self.inbound);
        Some(session)
    }

    /// For the query `query_id`, which writes the table `target` or, with a sink of many tables,
    /// those of the catalog `target`.
    pub(crate) fn of_query(self, target: String, query_id: String) -> StreamCompaction {
        StreamCompaction(Arc::new(Inner {
            plan: self,
            target,
            query_id,
            stopping: watch::Sender::new(false),
        }))
    }
}

/// Counts the commits of one streaming query and compacts the tables they make due.
pub(crate) struct StreamCompaction(Arc<Inner>);

struct Inner {
    plan: CompactionPlan,
    /// The table's name in SQL; for a sink of many tables, what stands before theirs.
    target: String,
    /// The streaming query, as the runs name their cause.
    query_id: String,
    /// Whether the query was asked to stop.
    stopping: watch::Sender<bool>,
}

impl StreamCompaction {
    /// What the query's stop or end calls: no run starts after it, and a running one is cancelled.
    pub(crate) fn stopper(&self) -> impl Fn() + Send + Sync + 'static {
        let inner = Arc::clone(&self.0);
        move || inner.stop()
    }
}

impl fmt::Debug for StreamCompaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamCompaction")
            .field("target", &self.0.target)
            .field("query_id", &self.0.query_id)
            .field("limits", &self.0.plan.limits)
            .finish_non_exhaustive()
    }
}

impl SinkCommitObserver for StreamCompaction {
    fn committed(&self, commit: &SinkCommitted<'_>) {
        let inner = &self.0;
        // Never the session here: the last handle on it, dropped on the query's own thread, would
        // wait for the query.
        let Some(runtime) = inner.plan.runtime.upgrade() else {
            return;
        };
        let state = &runtime.auto_compact;
        state.committed(
            commit.table_uuid,
            commit.snapshot_id,
            small_files(commit.file_sizes, inner.plan.limits.small_below()),
        );
        if *inner.stopping.borrow() || !state.is_due(commit.table_uuid, inner.plan.limits.min_files)
        {
            return;
        }
        let Some(turn) = state.queue(commit.table_uuid, inner.plan.limits.min_files) else {
            return;
        };
        let quoted = match commit.table {
            Some(table) => format!("{}.{table}", inner.target),
            None => inner.target.clone(),
        };
        let inner = Arc::clone(inner);
        // Detached: it ends by itself once the query stops.
        drop(runtime.executor.spawn(
            WorkloadClass::Background,
            Box::pin(async move { inner.run(turn, &quoted).await }),
        ));
    }
}

/// How many of the files are smaller than `small_below` bytes.
fn small_files(sizes: &[u64], small_below: u64) -> u64 {
    let small = sizes.iter().filter(|size| **size < small_below).count();
    u64::try_from(small).unwrap_or(u64::MAX)
}

impl Inner {
    /// The id the runs of the query are cancelled by.
    fn operation(&self) -> String {
        format!("auto-compact-{}", self.query_id)
    }

    fn stop(&self) {
        // The flag first: a run that begins now either sees it or is cancelled below.
        self.stopping.send_replace(true);
        if let Some(runtime) = self.plan.runtime.upgrade() {
            let operation = self.operation();
            runtime.cancel_where(CancelReason::User, |session, id| {
                session == self.plan.session_number && id == operation
            });
        }
    }

    /// Waits for the table's turn and runs one compaction, unless the query stops first.
    async fn run(&self, turn: Turn, quoted: &str) {
        let mut stopping = self.stopping.subscribe();
        let run = {
            let stopped = std::pin::pin!(async {
                // The sender is this query's: it outlives the wait.
                let _ = stopping.wait_for(|stopping| *stopping).await;
            });
            let turn = std::pin::pin!(turn.wait());
            match futures::future::select(stopped, turn).await {
                futures::future::Either::Right((Some(run), _)) => run,
                _ => return,
            }
        };
        let Some(held) = self.plan.session.upgrade().map(Held::new) else {
            return;
        };
        let Some(session) = self.plan.handle(&held) else {
            return;
        };
        let action = session.state.runtime.actions.begin_tagged(
            session.state.number,
            Some(&self.operation()),
            session.tagging(),
        );
        if *self.stopping.borrow() {
            return;
        }
        let text = format!(
            "automatic compaction of {quoted} for streaming query {}",
            self.query_id
        );
        let work = crate::session::as_script_statement(
            &text,
            CLASS,
            session.auto_compact(quoted, self.plan.limits, run),
        );
        // Boxed: the future of a whole query. An error is the cancellation that ended it.
        let ran = Box::pin(action.run(async { Ok(work.await) }))
            .await
            .unwrap_or(Ran::Cancelled);
        self.plan.counters.add(ran);
        match ran {
            Ran::Compacted(bytes) => tracing::info!(
                target: "krishiv::session",
                table = quoted,
                query = self.query_id,
                bytes,
                "compacted a table of a streaming query"
            ),
            Ran::Cancelled => tracing::debug!(
                target: "krishiv::session",
                table = quoted,
                query = self.query_id,
                "automatic compaction was cancelled; the query's commits are in the table"
            ),
            Ran::Nothing | Ran::Lost | Ran::Failed => {}
        }
    }
}

/// The session for as long as a run needs it. When its owner dropped it meanwhile, this is the last
/// handle, and the end of a session waits for its streaming queries: on a thread of its own, never
/// on the executor's.
struct Held(Option<Arc<SessionState>>);

impl Held {
    fn new(state: Arc<SessionState>) -> Self {
        Self(Some(state))
    }

    fn session(&self) -> Option<Session> {
        self.0.clone().map(Session::of_state)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let Some(last) = self.0.take().and_then(Arc::into_inner) else {
            return;
        };
        // When no thread can be made the closure is dropped here, and the session with it.
        if let Err(error) = std::thread::Builder::new()
            .name("krishiv-session-end".to_owned())
            .spawn(move || drop(last))
        {
            tracing::warn!(
                target: "krishiv::session",
                %error,
                "a session ends on an executor thread"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_switch_of_streams_is_their_own() {
        let mut config = Config::new();
        assert_eq!(limits(&config, false), None);
        assert!(limits(&config, true).is_some());
        // The switch of batch writes changes nothing here.
        config
            .set("krishiv.iceberg.autoCompact.enabled", "true")
            .unwrap();
        assert_eq!(limits(&config, false), None);
        config
            .set("krishiv.stream.sink.autoCompact.enabled", "false")
            .unwrap();
        assert_eq!(limits(&config, true), None);
        config
            .set("krishiv.stream.sink.autoCompact.enabled", "true")
            .unwrap();
        config
            .set("krishiv.iceberg.autoCompact.minFiles", "7")
            .unwrap();
        assert_eq!(limits(&config, false).map(|l| l.min_files), Some(7));
    }

    #[test]
    fn only_files_below_the_size_are_small() {
        assert_eq!(small_files(&[1, 99, 100, 5_000], 100), 2);
        assert_eq!(small_files(&[], 100), 0);
    }

    #[test]
    fn each_end_of_a_run_has_its_counter() {
        let counters = Counters::default();
        for ran in [
            Ran::Compacted(10),
            Ran::Compacted(5),
            Ran::Nothing,
            Ran::Lost,
            Ran::Failed,
            Ran::Cancelled,
        ] {
            counters.add(ran);
        }
        assert_eq!(
            counters.now(),
            Counts {
                compacted: 2,
                lost: 1,
                failed: 1,
                bytes: 15,
            }
        );
    }

    /// Later requests of the session, with other tokens or ways to sign in, change nothing for the
    /// runs of a query that started before them.
    #[test]
    fn a_run_signs_in_as_the_request_that_started_the_query() {
        use crate::auth::{CredentialKind, ExchangeClaims, InboundCredential, Method};
        let credential = |audience: &str| {
            Some(InboundCredential::new(
                CredentialKind::Oidc,
                "token".to_owned().into(),
                ExchangeClaims::with_audiences(vec![audience.to_owned()]),
                std::time::SystemTime::now() + std::time::Duration::from_secs(60),
            ))
        };
        let session = Session::builder().build().unwrap();
        let counters = Arc::new(Counters::default());
        let signed_in = |plan: &CompactionPlan| {
            let held = Held::new(Arc::clone(&session.state));
            format!("{:?}", plan.handle(&held).unwrap().inbound())
        };

        // By a request of its own.
        let request = session.with_inbound_credential(Method::Oidc, credential("first"));
        let of_request = CompactionPlan::of(&request, true, &counters).unwrap();
        // By the session's latest.
        session.set_inbound_credential(Method::Oidc, credential("second"));
        let of_session = CompactionPlan::of(&session, true, &counters).unwrap();
        let (first, second) = (
            format!("{:?}", request.inbound()),
            format!("{:?}", session.inbound()),
        );
        assert_ne!(first, second);

        session.set_inbound_credential(Method::Oidc, credential("third"));
        assert_eq!(signed_in(&of_request), first);
        assert_eq!(signed_in(&of_session), second);
    }

    /// A stop before the turn ends the wait and gives the place up; after it no commit queues.
    #[test]
    fn a_stopped_query_starts_no_run() {
        let session = Session::builder().build().unwrap();
        session
            .conf()
            .set("krishiv.iceberg.autoCompact.minFiles", "5")
            .unwrap();
        let counters = Arc::new(Counters::default());
        let compaction = CompactionPlan::of(&session, true, &counters)
            .unwrap()
            .of_query("`c`.`d`.`t`".to_owned(), "q".to_owned());
        let state = &session.state.runtime.auto_compact;
        // Another table holds the slot, so the query's table has to wait.
        state.committed("other", 1, 5);
        let other = state.start("other").unwrap();
        compaction.committed(&SinkCommitted::new("u", 2, &[1; 5]));
        assert!(state.queue("u", 5).is_none(), "it waits already");

        compaction.stopper()();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if let Some(mine) = state.queue("u", 5) {
                drop(mine);
                break;
            }
            assert!(std::time::Instant::now() < deadline, "it still waits");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        compaction.committed(&SinkCommitted::new("u", 3, &[1; 5]));
        assert!(state.queue("u", 5).is_some(), "a commit queued it again");
        drop(other);
        assert!(state.is_due("u", 10), "the counts stay");
        assert_eq!(counters.now(), Counts::default());
    }
}
