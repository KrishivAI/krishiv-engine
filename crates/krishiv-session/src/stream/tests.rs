// SPDX-License-Identifier: Apache-2.0
//! The life of a streaming query around its run: names, ids, limits, stop, failure, waits and
//! what a session's end does. The runs are fake bodies on the real query threads.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use futures::executor::block_on;
use krishiv_common::error::{ConcurrentQuery, ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_stream::coordinator::drive::DriveEnd;

use super::StreamingQuery;
use super::registry::{Launch, NewQuery, launch};
use crate::cancel::CancelReason;
use crate::runtime::EngineRuntime;
use crate::session::Session;
use crate::streams::{DeliveryGuarantee, StreamInfo, StreamState};

type Ended = Result<DriveEnd, KrishivError>;

/// An id no other test uses: the map of active queries belongs to the process.
fn unique() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!("test-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

fn query(id: &str, name: Option<&str>) -> NewQuery {
    NewQuery {
        id: id.to_owned(),
        run_id: unique(),
        name: name.map(str::to_owned),
        guarantee: DeliveryGuarantee::AtLeastOnce,
    }
}

/// A body that starts and runs until it is asked to stop.
fn until_stopped(q: &Launch) -> Ended {
    let (tx, rx) = mpsc::channel();
    q.on_stop(move || {
        let _ = tx.send(());
    });
    q.started();
    let _ = rx.recv();
    Ok(DriveEnd::Cancelled)
}

/// A body that starts, then ends as the test says.
fn until_told(told: mpsc::Receiver<Ended>) -> impl FnOnce(Launch) -> Ended + Send + 'static {
    move |q| {
        q.started();
        told.recv().unwrap_or(Ok(DriveEnd::Terminated))
    }
}

fn some_error() -> KrishivError {
    ConcurrentQuery {}.into()
}

fn start(s: &Session, new: NewQuery) -> Result<StreamingQuery, KrishivError> {
    block_on(launch(&s.state, new, |q| until_stopped(&q)))
}

fn start_told(s: &Session, name: Option<&str>) -> (StreamingQuery, mpsc::Sender<Ended>) {
    let (tx, rx) = mpsc::channel();
    let q = block_on(launch(&s.state, query(&unique(), name), until_told(rx))).unwrap();
    (q, tx)
}

fn session(conf: &[(&str, &str)]) -> Session {
    conf.iter()
        .fold(Session::builder(), |b, (k, v)| b.config(*k, *v))
        .build()
        .unwrap()
}

/// The `system.streams` row of the query called `name`.
fn row(rt: &EngineRuntime, name: &str) -> StreamInfo {
    rt.streams
        .snapshot()
        .into_iter()
        .find(|r| r.name.as_deref() == Some(name))
        .unwrap()
}

#[test]
fn a_query_is_listed_while_it_runs_and_not_after() {
    let s = session(&[]);
    let id = unique();
    let q = start(&s, query(&id, Some("listed"))).unwrap();
    assert!(q.is_active());
    assert_eq!((q.id(), q.name()), (id.as_str(), Some("listed")));
    assert_eq!(s.streams().active().len(), 1);
    assert_eq!(s.streams().get(&id).unwrap().run_id(), q.run_id());
    assert_eq!(row(s.runtime(), "listed").state, StreamState::Running);

    block_on(q.stop()).unwrap();
    assert!(!q.is_active());
    assert!(q.exception().is_none());
    assert_eq!(q.status().message, "Stopped");
    assert!(s.streams().active().is_empty());
    assert!(s.streams().get(&id).is_none());
    assert_eq!(row(s.runtime(), "listed").state, StreamState::Stopped);
    // An ended query can be stopped again and awaited.
    block_on(q.stop()).unwrap();
    block_on(q.await_termination()).unwrap();
}

#[test]
fn another_sessions_queries_are_not_listed() {
    let a = session(&[]);
    let b = a.new_session();
    let id = unique();
    let q = start(&a, query(&id, None)).unwrap();
    assert!(b.streams().active().is_empty());
    assert!(b.streams().get(&id).is_none());
    block_on(q.stop()).unwrap();
}

#[test]
fn a_name_is_taken_within_its_session_only() {
    let s = session(&[]);
    let q = start(&s, query(&unique(), Some("n"))).unwrap();
    let err = start(&s, query(&unique(), Some("n"))).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivStreamQueryNameActive);
    // The name is checked first: the same id and name do not replace the run.
    let err = start(&s, query(q.id(), Some("n"))).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivStreamQueryNameActive);
    assert!(q.is_active());

    let other = s.new_session();
    let same = start(&other, query(&unique(), Some("n"))).unwrap();
    block_on(same.stop()).unwrap();
    block_on(q.stop()).unwrap();
    // The name is free again.
    let again = start(&s, query(&unique(), Some("n"))).unwrap();
    block_on(again.stop()).unwrap();
}

#[test]
fn a_restart_of_an_active_id_stops_the_old_run() {
    let s = session(&[]);
    let id = unique();
    let old = start(&s, query(&id, None)).unwrap();
    // Also from another session of the same owner.
    let other = s.new_session();
    let new = start(&other, query(&id, None)).unwrap();
    assert!(!old.is_active());
    assert!(old.exception().is_none());
    assert!(new.is_active());
    assert_ne!(old.run_id(), new.run_id());
    block_on(new.stop()).unwrap();
}

#[test]
fn a_restart_is_refused_when_the_session_keeps_active_runs() {
    let s = session(&[("spark.sql.streaming.stopActiveRunOnRestart", "false")]);
    let id = unique();
    let old = start(&s, query(&id, None)).unwrap();
    let err = start(&s, query(&id, None)).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivStreamQueryIdActive);
    assert!(old.is_active());
    block_on(old.stop()).unwrap();
}

#[test]
fn another_principal_does_not_replace_a_run() {
    let rt = EngineRuntime::builder().build().unwrap();
    let of = |name: &str| {
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .build()
            .unwrap()
    };
    let (ana, bob) = (of("ana"), of("bob"));
    let id = unique();
    let old = start(&ana, query(&id, None)).unwrap();
    let err = start(&bob, query(&id, None)).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivStreamQueryIdActive);
    assert!(old.is_active());
    block_on(old.stop()).unwrap();
}

/// A session of `name` on `rt`; `ana` is an administrator there.
fn granted(rt: &Arc<EngineRuntime>, name: &str) -> Session {
    let grants = crate::grants::Grants::new(Arc::new(crate::grants::MemoryGrantStore::new()));
    let policy = Arc::new(crate::grants::GrantsPolicy::new(
        grants,
        Arc::new(crate::AllowAll),
        name == "ana",
    ));
    Session::builder()
        .runtime(Arc::clone(rt))
        .principal(Principal::new(name, PrincipalKind::User))
        .access_policy(Arc::clone(&policy) as Arc<dyn crate::AccessPolicy>)
        .grants(policy)
        .build()
        .unwrap()
}

#[test]
fn an_administrator_replaces_a_run_of_the_same_runtime_only() {
    let rt = EngineRuntime::builder().build().unwrap();
    let other = EngineRuntime::builder().build().unwrap();
    let id = unique();
    let bob = granted(&rt, "bob");
    let old = start(&bob, query(&id, None)).unwrap();
    assert!(old.is_active());

    let admin = granted(&rt, "ana");
    let limited = admin.new_read_only_session_with_profile(admin.spark_profile());
    for refused in [&granted(&rt, "mia"), &limited, &granted(&other, "ana")] {
        let err = start(refused, query(&id, None)).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivStreamQueryIdActive);
        assert!(old.is_active());
    }

    let new = start(&admin, query(&id, None)).unwrap();
    assert!(!old.is_active());
    assert!(new.is_active());
    block_on(new.stop()).unwrap();
}

#[test]
fn starts_racing_for_one_id_leave_one_run() {
    let s = session(&[]);
    let id = unique();
    let results: Vec<_> = std::thread::scope(|scope| {
        let runs: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| start(&s, query(&id, None))))
            .collect();
        runs.into_iter().map(|r| r.join().unwrap()).collect()
    });
    let mut active = 0;
    for r in &results {
        match r {
            Ok(q) => active += usize::from(q.is_active()),
            Err(e) => assert_eq!(e.error_class(), ErrorClass::ConcurrentQuery),
        }
    }
    assert_eq!(active, 1);
    block_on(s.streams().get(&id).unwrap().stop()).unwrap();
}

#[test]
fn the_engine_limit_refuses_one_query_too_many() {
    let rt = EngineRuntime::builder()
        .config("krishiv.stream.maxActiveQueries", "1")
        .build()
        .unwrap();
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let id = unique();
    let q = start(&s, query(&id, None)).unwrap();
    let err = start(&s.new_session(), query(&unique(), None)).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivStreamTooManyQueries);
    assert!(err.message().contains("krishiv.stream.maxActiveQueries"));
    // The run it replaces does not count.
    let again = start(&s, query(&id, None)).unwrap();
    assert!(!q.is_active());
    block_on(again.stop()).unwrap();
    // An ended query gives its place back.
    let next = start(&s, query(&unique(), None)).unwrap();
    block_on(next.stop()).unwrap();
}

#[test]
fn the_principal_limit_counts_each_principal_alone() {
    let rt = EngineRuntime::builder()
        .config("krishiv.stream.maxActiveQueriesPerPrincipal", "1")
        .build()
        .unwrap();
    let of = |name: &str| {
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .build()
            .unwrap()
    };
    let (ana, bob) = (of("ana"), of("bob"));
    let a = start(&ana, query(&unique(), None)).unwrap();
    let err = start(&ana, query(&unique(), None)).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivStreamTooManyQueries);
    let b = start(&bob, query(&unique(), None)).unwrap();
    block_on(a.stop()).unwrap();
    block_on(b.stop()).unwrap();
}

#[test]
fn a_failure_to_start_is_the_starts_own_error() {
    let s = session(&[]);
    let id = unique();
    let err = block_on(launch(&s.state, query(&id, Some("bad")), |_q: Launch| {
        Err(some_error())
    }))
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::ConcurrentQuery);
    assert!(s.streams().active().is_empty());
    // It never ran, so nothing terminated.
    assert!(!block_on(s.streams().await_any_termination_timeout(Duration::ZERO)).unwrap());
    // Its name and id are free.
    let q = start(&s, query(&id, Some("bad"))).unwrap();
    block_on(q.stop()).unwrap();
}

#[test]
fn a_failure_while_running_ends_the_query_with_stream_failed() {
    let s = session(&[]);
    let (q, tell) = start_told(&s, Some("fails"));
    tell.send(Err(some_error())).unwrap();
    let err = block_on(q.await_termination()).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::StreamFailed);
    let params = err.message_parameters();
    assert!(params.contains(&("id", q.id().to_owned())), "{params:?}");
    assert!(
        params.contains(&("runId", q.run_id().to_owned())),
        "{params:?}"
    );
    assert_eq!(
        q.exception().unwrap().error_class(),
        ErrorClass::StreamFailed
    );
    assert!(q.status().message.starts_with("Terminated with exception"));
    let row = row(s.runtime(), "fails");
    assert_eq!(row.state, StreamState::Failed);
    assert!(row.error.is_some());
    // Stopping a failed query is not an error.
    block_on(q.stop()).unwrap();
}

#[test]
fn a_failed_query_shows_its_error_redacted_and_cut() {
    let s = session(&[]);
    let (q, tell) = start_told(&s, Some("fails_with_a_secret"));
    let message = format!("password=Canary-7f3a9c, user=bob {}", "x".repeat(100_000));
    tell.send(Err(krishiv_common::error::InternalError { message }.into()))
        .unwrap();
    block_on(q.await_termination()).unwrap_err();
    let shown = [
        q.status().message,
        row(s.runtime(), "fails_with_a_secret").error.unwrap(),
    ];
    for text in shown {
        assert!(text.contains("user=bob"), "{text}");
        assert!(!text.contains("Canary-7f3a9c"), "{text}");
        assert!(text.len() < 10_000, "{} bytes", text.len());
    }
}

#[test]
fn a_panic_on_the_query_thread_fails_the_query() {
    let s = session(&[]);
    let q = block_on(launch(
        &s.state,
        query(&unique(), None),
        |q: Launch| -> Ended {
            q.started();
            panic!("boom")
        },
    ))
    .unwrap();
    let err = block_on(q.await_termination()).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::StreamFailed);
    assert!(err.message().contains("boom"), "{}", err.message());
    assert!(s.streams().active().is_empty());

    // Before it started, the panic is the start's error.
    let err = block_on(launch(
        &s.state,
        query(&unique(), None),
        |_q: Launch| -> Ended { panic!("early") },
    ))
    .unwrap_err();
    assert!(err.message().contains("early"), "{}", err.message());
}

#[test]
fn a_stop_that_takes_too_long_is_an_error_and_the_query_stays() {
    let s = session(&[("spark.sql.streaming.stopTimeout", "50ms")]);
    let (q, tell) = start_told(&s, None);
    let err = block_on(q.stop()).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivStreamStopTimeout);
    assert!(q.is_active());
    tell.send(Ok(DriveEnd::Cancelled)).unwrap();
    block_on(q.await_termination()).unwrap();
}

#[test]
fn a_hook_added_after_the_stop_request_runs_at_once() {
    let s = session(&[]);
    let (at_body, in_body) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let state = Arc::clone(&s.state);
    let starting = std::thread::spawn(move || {
        block_on(launch(&state, query(&unique(), None), move |q: Launch| {
            at_body.send(()).unwrap();
            let _ = wait.recv();
            until_stopped(&q)
        }))
    });
    in_body.recv().unwrap();
    // The query has no hook yet when the session asks its queries to stop.
    s.state.streams.request_close();
    go.send(()).unwrap();
    let q = starting.join().unwrap().unwrap();
    block_on(q.await_termination()).unwrap();
}

#[test]
fn a_wait_with_a_limit_says_whether_the_query_ended() {
    let s = session(&[]);
    let (q, tell) = start_told(&s, None);
    let short = Duration::from_millis(20);
    assert!(!block_on(q.await_termination_timeout(short)).unwrap());
    let err = block_on(q.await_termination_timeout(Duration::ZERO)).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivStreamTimeoutNotPositive
    );
    tell.send(Ok(DriveEnd::Terminated)).unwrap();
    assert!(block_on(q.await_termination_timeout(Duration::from_secs(60))).unwrap());
}

#[test]
fn waits_on_the_own_thread_of_the_query_are_refused_and_stop_returns() {
    let s = session(&[]);
    let (give, take) = mpsc::channel::<StreamingQuery>();
    let (tx, rx) = mpsc::channel();
    let q = block_on(launch(
        &s.state,
        query(&unique(), None),
        move |l: Launch| {
            l.started();
            let q = take.recv().unwrap();
            let refused = [
                block_on(q.await_termination()).map(|()| true),
                block_on(q.await_termination_timeout(Duration::from_secs(1))),
                block_on(q.process_all_available()).map(|()| true),
            ]
            .map(|r| r.unwrap_err().error_class());
            // A callback's `stop()` cannot wait for the thread it runs on.
            tx.send((refused, block_on(q.stop()))).unwrap();
            Ok(DriveEnd::Cancelled)
        },
    ))
    .unwrap();
    give.send(q.clone()).unwrap();
    let (refused, stopped) = rx.recv().unwrap();
    assert_eq!(refused, [ErrorClass::KrishivStreamWaitOnOwnThread; 3]);
    stopped.unwrap();
    block_on(q.await_termination()).unwrap();
}

#[test]
fn a_callback_thread_that_entered_the_query_counts_as_its_own() {
    let s = session(&[]);
    let (send, recv) = mpsc::channel::<Launch>();
    let q = block_on(launch(
        &s.state,
        query(&unique(), None),
        move |l: Launch| {
            send.send(l.clone()).unwrap();
            until_stopped(&l)
        },
    ))
    .unwrap();
    let l = recv.recv().unwrap();
    {
        let _in = l.enter();
        let err = block_on(q.await_termination()).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivStreamWaitOnOwnThread);
    }
    // Outside the callback the same thread may wait again.
    block_on(q.stop()).unwrap();
}

#[test]
fn process_all_available_waits_for_an_idle_tick_that_began_after_it() {
    let s = session(&[]);
    let (send, recv) = mpsc::channel::<Launch>();
    let q = block_on(launch(
        &s.state,
        query(&unique(), None),
        move |l: Launch| {
            send.send(l.clone()).unwrap();
            until_stopped(&l)
        },
    ))
    .unwrap();
    let l = recv.recv().unwrap();
    // This tick may have read the source before the caller added its data.
    l.tick();
    let mut wait = Box::pin(q.process_all_available());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    l.idle();
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    l.tick();
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    l.idle();
    block_on(wait).unwrap();

    // A query that ends does not leave the caller waiting.
    let wait = q.process_all_available();
    s.state.streams.request_close();
    block_on(wait).unwrap();
}

#[test]
fn any_termination_is_remembered_until_it_is_reset() {
    let s = session(&[]);
    let short = Duration::from_millis(20);
    let (ok, tell_ok) = start_told(&s, None);
    let (bad, tell_bad) = start_told(&s, None);
    assert!(!block_on(s.streams().await_any_termination_timeout(short)).unwrap());

    tell_ok.send(Ok(DriveEnd::Terminated)).unwrap();
    block_on(ok.await_termination()).unwrap();
    block_on(s.streams().await_any_termination()).unwrap();
    assert!(block_on(s.streams().await_any_termination_timeout(Duration::ZERO)).unwrap());
    s.streams().reset_terminated();
    assert!(!block_on(s.streams().await_any_termination_timeout(short)).unwrap());

    tell_bad.send(Err(some_error())).unwrap();
    let err = block_on(s.streams().await_any_termination()).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::StreamFailed);
    assert!(block_on(bad.await_termination()).is_err());
}

/// Goldens `recent-progress-limit-one` and `recent-progress-limit-two` (Spark 3.5.9, 4.2.0, 4.3.0).
#[test]
fn a_query_keeps_one_progress_fewer_than_the_limit() {
    for (limit, kept) in [("1", &[][..]), ("2", &[2][..])] {
        let s = session(&[("spark.sql.streaming.numRecentProgressUpdates", limit)]);
        let q = block_on(launch(&s.state, query(&unique(), None), |l: Launch| {
            for batch in 0..3 {
                l.progress(
                    batch,
                    1_000,
                    Some(7),
                    None,
                    super::SourceProgress {
                        description: "source".to_owned(),
                        num_input_rows: 3,
                    },
                    super::SinkProgress {
                        description: "sink".to_owned(),
                        num_output_rows: 3,
                        compactions: 0,
                        compactions_lost: 0,
                        compactions_failed: 0,
                        compacted_bytes: 0,
                        metrics: std::collections::BTreeMap::new(),
                    },
                );
            }
            until_stopped(&l)
        }))
        .unwrap();
        let batches: Vec<u64> = q.recent_progress().iter().map(|p| p.batch_id).collect();
        assert_eq!(batches, kept, "limit {limit}");
        assert_eq!(q.last_progress().map(|p| p.batch_id), kept.last().copied());
        block_on(q.stop()).unwrap();
    }
}

#[test]
fn the_newest_progress_reports_are_kept() {
    let s = session(&[("spark.sql.streaming.numRecentProgressUpdates", "3")]);
    let q = block_on(launch(
        &s.state,
        query(&unique(), Some("reports")),
        |l: Launch| {
            l.set_plan("the plan".to_owned());
            for batch in 0..3 {
                l.progress(
                    batch,
                    1_000,
                    Some(7),
                    None,
                    super::SourceProgress {
                        description: "source".to_owned(),
                        num_input_rows: 3,
                    },
                    super::SinkProgress {
                        description: "sink".to_owned(),
                        num_output_rows: 3,
                        compactions: 0,
                        compactions_lost: 0,
                        compactions_failed: 0,
                        compacted_bytes: 0,
                        metrics: std::collections::BTreeMap::new(),
                    },
                );
            }
            until_stopped(&l)
        },
    ))
    .unwrap();
    let batches: Vec<u64> = q.recent_progress().iter().map(|p| p.batch_id).collect();
    assert_eq!(batches, [1, 2]);
    let last = q.last_progress().unwrap();
    assert_eq!((last.batch_id, last.batch_duration_ms), (2, 7));
    assert_eq!(last.run_id, q.run_id());
    assert_eq!(q.explain(), "== Physical Plan ==\nthe plan");
    let row = row(s.runtime(), "reports");
    assert_eq!(row.last_progress_ms, Some(1_007));
    assert_eq!(row.epoch_latency_ms, Some(7));
    block_on(q.stop()).unwrap();
}

#[test]
fn closing_dropping_or_killing_a_session_stops_its_queries() {
    let base = session(&[]);
    let started = |s: &Session| start(s, query(&unique(), None)).unwrap();

    let closed = base.new_session();
    let q = started(&closed);
    closed.close();
    assert!(!q.is_active(), "close waits for the queries");
    assert!(start(&closed, query(&unique(), None)).is_err());

    let dropped = base.new_session();
    let q = started(&dropped);
    drop(dropped);
    assert!(!q.is_active(), "the last handle's drop waits too");

    let killed = base.new_session();
    let q = started(&killed);
    let id = killed.state.queries.session_id().to_owned();
    base.runtime()
        .kill_session(&id, CancelReason::Admin)
        .unwrap();
    // The kill asks and does not wait.
    block_on(q.await_termination()).unwrap();

    // The first session was not touched.
    let q = started(&base);
    assert!(q.is_active());
    block_on(q.stop()).unwrap();
}

#[test]
fn a_session_that_closes_does_not_wait_forever() {
    let rt = EngineRuntime::builder()
        .config("krishiv.stream.recovery.closeTimeout", "50ms")
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    let (q, tell) = start_told(&s, None);
    s.close();
    assert!(q.is_active(), "the body ignored the request");
    tell.send(Ok(DriveEnd::Cancelled)).unwrap();
    block_on(q.await_termination()).unwrap();
}

#[test]
fn a_session_closed_on_a_current_thread_runtime_does_not_block_it() {
    let s = session(&[]);
    let (q, tell) = start_told(&s, None);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let begun = std::time::Instant::now();
    // The body ignores the request to stop: a wait would last the whole default time.
    runtime.block_on(async { s.close() });
    assert!(begun.elapsed() < Duration::from_secs(2));
    assert!(q.is_active());
    tell.send(Ok(DriveEnd::Cancelled)).unwrap();
    block_on(q.await_termination()).unwrap();
}

#[test]
fn a_session_closed_on_a_multi_thread_runtime_waits_for_its_queries() {
    let s = session(&[]);
    let q = start(&s, query(&unique(), None)).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async { s.close() });
    assert!(!q.is_active());
}

#[test]
fn end_hooks_run_once_however_the_query_ends() {
    for how in ["stopped", "finished", "failed"] {
        let s = session(&[]);
        let runs = Arc::new(Mutex::new((0, 0)));
        let (ends, stops) = (Arc::clone(&runs), Arc::clone(&runs));
        let q = block_on(launch(
            &s.state,
            query(&unique(), None),
            move |l: Launch| {
                l.on_end(move || ends.lock().unwrap().0 += 1);
                l.on_stop(move || stops.lock().unwrap().1 += 1);
                match how {
                    "stopped" => until_stopped(&l),
                    "finished" => {
                        l.started();
                        Ok(DriveEnd::Terminated)
                    }
                    _ => {
                        l.started();
                        Err(crate::session::internal("broken".to_owned()))
                    }
                }
            },
        ))
        .unwrap();
        if how == "stopped" {
            block_on(q.stop()).unwrap();
        }
        // The hooks have run when the waiter learns of the end.
        assert_eq!(block_on(q.await_termination()).is_err(), how == "failed");
        let stopped = i32::from(how == "stopped");
        assert_eq!(*runs.lock().unwrap(), (1, stopped), "{how}");
        block_on(q.stop()).unwrap();
        assert_eq!(*runs.lock().unwrap(), (1, stopped), "{how}");
    }
}

#[test]
fn stop_hooks_run_once() {
    let s = session(&[]);
    let runs = Arc::new(Mutex::new(0));
    let seen = Arc::clone(&runs);
    let q = block_on(launch(
        &s.state,
        query(&unique(), None),
        move |l: Launch| {
            l.on_stop(move || *seen.lock().unwrap() += 1);
            until_stopped(&l)
        },
    ))
    .unwrap();
    block_on(q.stop()).unwrap();
    block_on(q.stop()).unwrap();
    assert_eq!(*runs.lock().unwrap(), 1);
}
