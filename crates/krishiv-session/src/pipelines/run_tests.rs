// SPDX-License-Identifier: Apache-2.0
//! Runs and lifecycle changes end to end, over deployed pipelines and a refresher that only records its jobs.

use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{Principal, PrincipalKind, Privilege};
use tokio::sync::Semaphore;

#[path = "run_continuous_tests.rs"]
mod continuous;
#[path = "run_durable_tests.rs"]
mod durable;

use super::{
    Events, Found, RefreshJob, RefreshKind, Refresher, Streams, Taken, execute, find, queue,
    run_with, take,
};
use crate::Session;
use crate::pipelines::deploy::tests::{Fixture, dataset, deploy, mv, table, view};
use crate::pipelines::lifecycle::{self, Target};
use crate::pipelines::record::{Member, PipelineDeployment};
use crate::pipelines::refresh;
use crate::pipelines::run_record::RunRecord;
use crate::pipelines::store::runs::StateChange;
use crate::pipelines::store::{DeployNames, PipelineState, runs::tests as runs};
use crate::pipelines::{
    Decision, Definition, DeployRequest, FlowSpec, LifecycleState, MemberKind, MemberSpec,
    OwnerIdentity, PipelineKey, PipelineRun, RunEvent, RunRequest, RunStatus, RunTrigger,
    RunWriter, Surface,
};

/// Records each job as `(member, kind, user)`. A member in `fails` fails; with a gate, each job says it began and then
/// waits for a permit.
#[derive(Default)]
struct Recorder {
    jobs: Mutex<Vec<(String, RefreshKind, String)>>,
    /// The run each job's session names to its catalogs.
    named: Mutex<Vec<Option<String>>>,
    fails: Mutex<Vec<&'static str>>,
    gate: Option<Gate>,
    /// Computes every member in full, as the engine's refresher does.
    full_only: bool,
    /// Members whose flows end with an error once they run.
    breaks: Mutex<Vec<&'static str>>,
    /// How many members' flows were started and how many were stopped.
    started: AtomicUsize,
    stopped: Arc<AtomicUsize>,
}

/// The flows of one member, which run as long as the run may go on.
struct FakeStreams {
    breaks: bool,
    stopped: Arc<AtomicUsize>,
}

impl Streams for FakeStreams {
    fn keep<'a>(
        &'a mut self,
        session: &'a Session,
        run: &'a RunRecord,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            if self.breaks {
                return Err(crate::pipelines::unsupported("this flow"));
            }
            let store = &session.state.runtime.catalog_store;
            while store.pipelines(|catalog| catalog.run_may_continue(run)) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        })
    }

    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.stopped.fetch_add(1, Ordering::SeqCst);
        })
    }
}

struct Gate {
    began: Semaphore,
    go: Semaphore,
}

impl Recorder {
    fn gated() -> Self {
        Self {
            gate: Some(Gate {
                began: Semaphore::new(0),
                go: Semaphore::new(0),
            }),
            ..Self::default()
        }
    }

    fn gate(&self) -> &Gate {
        self.gate.as_ref().unwrap()
    }

    /// Waits until one more job began.
    async fn began(&self) {
        self.gate().began.acquire().await.unwrap().forget();
    }

    fn release(&self, jobs: usize) {
        self.gate().go.add_permits(jobs);
    }

    /// The jobs since the last call, without the user.
    fn take(&self) -> Vec<(String, RefreshKind)> {
        let jobs = std::mem::take(&mut *self.jobs.lock().unwrap());
        jobs.into_iter()
            .map(|(name, kind, _)| (name, kind))
            .collect()
    }
}

impl Refresher for Recorder {
    fn effective(
        &self,
        member: &Member,
        planned: RefreshKind,
    ) -> (RefreshKind, Option<&'static str>) {
        if self.full_only {
            refresh::FullRefresher.effective(member, planned)
        } else {
            (planned, None)
        }
    }

    fn refresh<'a>(&'a self, job: RefreshJob<'a>) -> BoxFuture<'a, Result<String, KrishivError>> {
        Box::pin(async move {
            let name = job.member.ident.last().unwrap().clone();
            let user = job.session.state.principal.name.clone();
            let run_as = crate::pipelines::deploy::owner_principal(
                &job.run.run_as,
                &job.session.state.principal,
            );
            assert_eq!(user, run_as.name, "a refresh runs as the run's user");
            self.jobs
                .lock()
                .unwrap()
                .push((name.clone(), job.kind, user));
            let named = job.session.state.pipeline_run.as_deref();
            self.named.lock().unwrap().push(named.map(str::to_owned));
            if let Some(gate) = &self.gate {
                gate.began.add_permits(1);
                gate.go.acquire().await.unwrap().forget();
            }
            if self.fails.lock().unwrap().contains(&name.as_str()) {
                return Err(crate::pipelines::unsupported("this refresh"));
            }
            Ok(format!("refresh-{name}"))
        })
    }

    fn start_streams<'a>(
        &'a self,
        job: RefreshJob<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn Streams>, KrishivError>> {
        Box::pin(async move {
            let name = job.member.ident.last().unwrap().clone();
            self.refresh(job).await?;
            self.started.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(FakeStreams {
                breaks: self.breaks.lock().unwrap().contains(&name.as_str()),
                stopped: Arc::clone(&self.stopped),
            }) as Box<dyn Streams>)
        })
    }
}

fn first(name: &str) -> (String, RefreshKind) {
    (name.to_owned(), RefreshKind::Initial)
}

fn again(name: &str) -> (String, RefreshKind) {
    (name.to_owned(), RefreshKind::Incremental)
}

fn full(name: &str) -> (String, RefreshKind) {
    (name.to_owned(), RefreshKind::Full)
}

/// `top` reads `base` through a view; `other` reads neither.
fn chain() -> Vec<MemberSpec> {
    vec![
        mv("top", "SELECT k FROM narrowed"),
        view("narrowed", "SELECT k FROM base"),
        mv("base", "SELECT k, v FROM src"),
        mv("other", "SELECT v FROM src"),
    ]
}

fn everything(key: &PipelineKey) -> RunRequest {
    RunRequest::new(key.clone(), RunTrigger::Manual)
}

async fn start(
    session: &Session,
    request: RunRequest,
    refresher: &Arc<Recorder>,
) -> Result<PipelineRun, KrishivError> {
    let refresher: Arc<dyn Refresher> = Arc::<Recorder>::clone(refresher);
    run_with(session, request, &mut |_| {}, refresher).await
}

/// Runs in a task of its own.
fn spawn(
    session: &Session,
    request: RunRequest,
    refresher: &Arc<Recorder>,
) -> tokio::task::JoinHandle<Result<PipelineRun, KrishivError>> {
    let (session, refresher) = (session.clone(), Arc::clone(refresher));
    tokio::spawn(async move { start(&session, request, &refresher).await })
}

async fn deployed(f: &Fixture, members: Vec<MemberSpec>) -> (PipelineKey, DeployRequest) {
    let request = f.request("p", members);
    deploy(&f.session, request.clone()).await;
    (request.key.clone(), request)
}

/// Like [`deployed`], with the strict rule: a changed definition nobody decided about is refused.
/// A Spark declarative pipeline refreshes such a member in full unless it asks for this.
async fn deployed_strict(f: &Fixture, members: Vec<MemberSpec>) -> (PipelineKey, DeployRequest) {
    let mut request = f.request("p", members);
    request.analysis.conf.insert(
        "krishiv.pipeline.onDefinitionChange".to_owned(),
        "error".to_owned(),
    );
    deploy(&f.session, request.clone()).await;
    (request.key.clone(), request)
}

fn fails_with<T: std::fmt::Debug>(result: Result<T, KrishivError>, class: &str) -> String {
    let error = result.unwrap_err().to_string();
    assert!(error.contains(class), "expected {class}, got: {error}");
    error
}

#[tokio::test]
async fn a_run_records_why_each_member_was_refreshed_and_how() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();

    let mut request = everything(&key);
    request.full_refresh_all = true;
    let mut events: Vec<RunEvent> = Vec::new();
    let refresher: Arc<dyn Refresher> = Arc::<Recorder>::clone(&recorder);
    run_with(
        &f.session,
        request,
        &mut |event| events.push(event),
        refresher,
    )
    .await
    .unwrap();
    let why = vec!["full_refresh_requested".to_owned()];
    assert_eq!(events.len(), 2, "{events:?}");
    for event in &events {
        assert_eq!(event.refresh_kind, Some(RefreshKind::Full));
        assert_eq!(event.refresh_reasons, why);
    }
    assert!(
        events[0].message.ends_with(" (full_refresh_requested)"),
        "{}",
        events[0].message
    );
    let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert_eq!(runs[0].members[0].refresh_kind, Some(RefreshKind::Full));
    assert_eq!(runs[0].members[0].refresh_reasons, why);
    assert_eq!(runs[1].members[0].refresh_kind, Some(RefreshKind::Initial));
    assert!(runs[1].members[0].refresh_reasons.is_empty());
}

#[tokio::test]
async fn a_run_records_the_kind_of_refresh_that_happened() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder {
        full_only: true,
        ..Recorder::default()
    });
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();

    let mut events: Vec<RunEvent> = Vec::new();
    let refresher: Arc<dyn Refresher> = Arc::<Recorder>::clone(&recorder);
    run_with(
        &f.session,
        everything(&key),
        &mut |event| events.push(event),
        refresher,
    )
    .await
    .unwrap();
    let why = vec!["full_recompute_only".to_owned()];
    assert_eq!(events.len(), 2, "{events:?}");
    for event in &events {
        assert_eq!(event.refresh_kind, Some(RefreshKind::Full));
        assert_eq!(event.refresh_reasons, why);
    }
    assert!(
        events[0].message.starts_with("full refresh of ")
            && events[0].message.ends_with(" (full_recompute_only)"),
        "{}",
        events[0].message
    );
    assert_eq!(recorder.take()[1].1, RefreshKind::Full);
    let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert_eq!(runs[0].members[0].refresh_kind, Some(RefreshKind::Full));
    assert_eq!(runs[0].members[0].refresh_reasons, why);
    assert_eq!(runs[1].members[0].refresh_kind, Some(RefreshKind::Initial));
    assert!(runs[1].members[0].refresh_reasons.is_empty());
}

#[tokio::test]
async fn a_run_refreshes_members_in_dependency_order_and_the_next_one_continues() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, chain()).await;
    let recorder = Arc::new(Recorder::default());
    let mut events: Vec<RunEvent> = Vec::new();
    let refresher: Arc<dyn Refresher> = Arc::<Recorder>::clone(&recorder);
    let done = run_with(
        &f.session,
        everything(&key),
        &mut |event| events.push(event),
        refresher,
    )
    .await
    .unwrap();
    assert_eq!(done.status, RunStatus::Succeeded);
    let jobs = recorder.take();
    let at = |name: &str| jobs.iter().position(|job| *job == first(name)).unwrap();
    assert_eq!(jobs.len(), 3, "a view is not refreshed: {jobs:?}");
    assert!(at("base") < at("top"));
    assert_eq!(events.len(), 6, "a start and an end for each: {events:?}");

    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    let mut jobs = recorder.take();
    jobs.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(jobs, [again("base"), again("other"), again("top")]);

    let status = f.session.pipelines().status(&key).await.unwrap();
    assert_eq!(status.last_epoch, Some(2));
    assert!(status.stale_members.is_empty());
    let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].epoch, Some(2), "the newest run comes first");
    assert_eq!(runs[1].run_id, done.run_id);
    assert_eq!(f.session.pipelines().runs(&key, 1).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_selected_member_brings_what_reads_it_and_nothing_else() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, chain()).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    recorder.take();

    let mut request = everything(&key);
    request.full_refresh_selection = vec![vec!["base".to_owned()]];
    start(&f.session, request, &recorder).await.unwrap();
    assert_eq!(recorder.take(), [full("base"), again("top")]);

    let mut request = everything(&key);
    request.refresh_selection = vec![dataset("missing")];
    fails_with(
        start(&f.session, request, &recorder).await,
        "KRISHIV_PIPELINE_SELECTION_INVALID",
    );
    assert!(recorder.take().is_empty());
}

/// The order is over members, so a table with two flows does not move what comes after it.
#[tokio::test]
async fn a_table_with_two_flows_runs_before_its_readers_and_selects_them_all() {
    let f = Fixture::new().await;
    let flow = |name: &str| {
        FlowSpec::new(
            dataset(name),
            Definition::Sql("SELECT k FROM STREAM src".to_owned()),
        )
    };
    let mut table = MemberSpec::new(dataset("t"), MemberKind::StreamingTable);
    table.flows = vec![flow("t"), flow("t_more")];
    let members = vec![
        table,
        mv("mv1", "SELECT k FROM t"),
        mv("mv2", "SELECT k FROM mv1"),
    ];
    let (key, _) = deployed(&f, members).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [first("t"), first("mv1"), first("mv2")]);

    let mut request = everything(&key);
    request.refresh_selection = vec![dataset("t")];
    start(&f.session, request, &recorder).await.unwrap();
    assert_eq!(recorder.take(), [again("t"), again("mv1"), again("mv2")]);
}

#[tokio::test]
async fn a_failed_member_ends_the_run_and_its_readers_catch_up_in_the_next() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, chain()).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    recorder.take();

    recorder.fails.lock().unwrap().push("top");
    let mut only_base = everything(&key);
    only_base.refresh_selection = vec![dataset("base")];
    start(&f.session, only_base, &recorder).await.unwrap_err();
    assert_eq!(recorder.take(), [again("base"), again("top")]);
    let last = f.session.pipelines().status(&key).await.unwrap();
    assert_eq!(last.last_epoch, Some(1), "a failed run ends no epoch");
    let last = last.last_run.unwrap();
    assert_eq!(last.status, RunStatus::Failed);
    assert!(last.error_class.is_some());
    assert_eq!(last.members.len(), 2);

    recorder.fails.lock().unwrap().clear();
    let mut only_other = everything(&key);
    only_other.refresh_selection = vec![dataset("other")];
    start(&f.session, only_other, &recorder).await.unwrap();
    let mut jobs = recorder.take();
    jobs.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(jobs, [again("base"), again("other"), again("top")]);
}

#[tokio::test]
async fn a_changed_definition_needs_a_decision_and_a_full_refresh_is_not_repeated() {
    let f = Fixture::new().await;
    let (key, request) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    recorder.take();

    let mut changed = f.request("p", vec![mv("base", "SELECT k, v FROM src WHERE k > 1")]);
    changed.analysis = request.analysis;
    changed
        .decisions
        .insert(dataset("base"), Decision::FullRefresh);
    deploy(&f.session, changed).await;
    recorder.fails.lock().unwrap().push("base");
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap_err();
    recorder.fails.lock().unwrap().clear();
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(
        recorder.take(),
        [full("base"), full("base"), again("base")],
        "owed until it succeeds, then never again"
    );
}

#[tokio::test]
async fn pending_survives_concurrent_deploy() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let quick = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &quick).await.unwrap();

    let gated = Arc::new(Recorder::gated());
    let running = spawn(&f.session, everything(&key), &gated);
    gated.began().await;
    let mut changed = f.request("p", vec![mv("base", "SELECT k, v FROM src WHERE k > 1")]);
    changed
        .decisions
        .insert(dataset("base"), Decision::FullRefresh);
    deploy(&f.session, changed).await;
    gated.release(1);
    running.await.unwrap().unwrap();

    quick.take();
    start(&f.session, everything(&key), &quick).await.unwrap();
    assert_eq!(quick.take(), [full("base")]);
}

#[tokio::test]
async fn one_run_at_a_time_coalesces() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&f.session, everything(&key), &recorder);
    recorder.began().await;

    let waiting: Vec<_> = (0..3)
        .map(|_| spawn(&f.session, everything(&key), &recorder))
        .collect();
    // Every caller waits for the one queued run.
    let locks = &f.session.state.runtime.pipeline_runs;
    tokio::time::timeout(Duration::from_secs(60), async {
        // The driving caller and the three of the queued run.
        while locks.waiters().values().sum::<usize>() < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every caller joins a run");
    assert_eq!(recorder.jobs.lock().unwrap().len(), 1, "the lock is held");
    recorder.release(8);
    let ran = running.await.unwrap().unwrap();
    let mut ids = Vec::new();
    for run in waiting {
        let run = run.await.unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Succeeded);
        ids.push(run.run_id);
    }
    ids.dedup();
    assert_eq!(ids.len(), 1, "the waiting triggers share one run");
    assert!(!ids.contains(&ran.run_id));
    let recorded = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert_eq!(recorded.len(), 2, "joined triggers have one record");
    assert_eq!(recorder.take().len(), 2, "and do the work once");
}

#[tokio::test]
async fn stop_cancels_and_keeps_epoch() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, chain()).await;
    let quick = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &quick).await.unwrap();

    let gated = Arc::new(Recorder::gated());
    let running = spawn(&f.session, everything(&key), &gated);
    gated.began().await;
    let stopped = f.session.pipelines().stop(&key).await.unwrap();
    assert_eq!(stopped.state, LifecycleState::Stopped);
    gated.release(8);
    assert_eq!(running.await.unwrap().unwrap().status, RunStatus::Cancelled);
    assert_eq!(gated.take().len(), 1, "no member starts after the stop");
    let status = f.session.pipelines().status(&key).await.unwrap();
    assert_eq!(status.last_epoch, Some(1));

    fails_with(
        start(&f.session, everything(&key), &quick).await,
        "KRISHIV_PIPELINE_PAUSED",
    );
    f.session.pipelines().resume(&key).await.unwrap();
    start(&f.session, everything(&key), &quick).await.unwrap();
}

/// A run that waits for a slow caller looks for a `stop` after the wait, not before it.
#[tokio::test]
async fn a_stop_while_events_wait_starts_no_member() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Recorder::default();
    let (send, mut receive) = tokio::sync::mpsc::channel(1);
    let events = Events(send);
    events.send(None, "fills the queue".to_owned()).await;
    let mut run = pin!(execute(
        &f.session,
        everything(&key),
        &events,
        None,
        &recorder
    ));
    let waiting = tokio::time::timeout(Duration::from_millis(500), run.as_mut()).await;
    assert!(waiting.is_err(), "the run waits for room");

    f.session.pipelines().stop(&key).await.unwrap();
    let ran = loop {
        tokio::select! {
            ran = run.as_mut() => break ran,
            _ = receive.recv() => {}
        }
    };
    assert_eq!(ran.unwrap().run.status, RunStatus::Cancelled);
    assert_eq!(recorder.take(), [], "no member starts after the stop");
}

#[tokio::test]
async fn pause_blocks_start() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    let paused = f.session.pipelines().pause(&key).await.unwrap();
    assert_eq!(paused.state, LifecycleState::Paused);
    fails_with(
        start(&f.session, everything(&key), &recorder).await,
        "KRISHIV_PIPELINE_PAUSED",
    );
    assert!(recorder.take().is_empty());
    let resumed = f.session.pipelines().resume(&key).await.unwrap();
    assert_eq!(resumed.state, LifecycleState::Active);
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_dropped_run_is_recorded_as_cancelled_and_frees_the_pipeline() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let gated = Arc::new(Recorder::gated());
    let running = spawn(&f.session, everything(&key), &gated);
    gated.began().await;
    running.abort();
    running.await.unwrap_err();

    let quick = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &quick).await.unwrap();
    let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[1].status, RunStatus::Cancelled);
    assert_eq!(quick.take(), [first("base")]);
}

#[tokio::test]
async fn run_as_owner_when_admin_triggers() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let admin = f.as_user("admin", &[]);
    let recorder = Arc::new(Recorder::default());
    start(&admin, everything(&key), &recorder).await.unwrap();
    let jobs = recorder.jobs.lock().unwrap().clone();
    assert_eq!(jobs[0].2, "owner");
    let runs = f.session.pipelines().runs(&key, 1).await.unwrap();
    assert!(runs[0].triggered_by.contains("admin"), "{runs:?}");
    assert!(runs[0].run_as.contains("owner"), "{runs:?}");
}

/// The sessions of a run carry its request id only when the run was vouched for. What the caller's settings say is not
/// enough, and the session that asked for the run carries none.
#[tokio::test]
async fn the_sessions_of_a_run_name_the_run() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    let named = || std::mem::take(&mut *recorder.named.lock().unwrap());
    let plain = start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(named(), [None]);

    let scope = id_of(&f, &key).await;
    for (setting, value) in [
        ("krishiv.stream.writerToken", "1"),
        ("krishiv.stream.writerScope", scope.as_str()),
        ("krishiv.pipelines.requestId", "req-1"),
    ] {
        let set = format!("SET {setting} = {value}");
        f.session.sql(&set).await.unwrap().collect().await.unwrap();
    }
    let mut request = everything(&key);
    request.writer = RunWriter::of_session(&f.session).unwrap();
    assert_eq!(request.writer.as_ref().unwrap().request_id, "req-1");
    let second = start(&f.session, request, &recorder).await.unwrap();
    assert_ne!(second.run_id, plain.run_id);
    assert_eq!(named(), [None]);

    let mut request = everything(&key);
    request.writer = RunWriter::of_session(&f.session).unwrap();
    request.writer.as_mut().unwrap().request_id = "req-2".to_owned();
    request.vouched = true;
    start(&f.session, request, &recorder).await.unwrap();
    assert_eq!(named(), [Some("req-2".to_owned())]);
    assert_eq!(f.session.state.pipeline_run, None);
}

/// Another session of the run's user keeps the id; a session of another principal does not get it.
#[tokio::test]
async fn a_runs_id_stays_with_its_principal() {
    let f = Fixture::new().await;
    let state = &f.session.state;
    let run = f.session.run_session(
        Arc::clone(&state.runtime.catalog_store),
        (*state.principal).clone(),
        Arc::clone(&state.policy),
        Some("run-1"),
    );
    assert_eq!(
        run.new_session().state.pipeline_run.as_deref(),
        Some("run-1")
    );
    let other = run.new_session_as(
        Principal::new("other", PrincipalKind::User),
        Arc::clone(&state.policy),
    );
    assert_eq!(other.state.pipeline_run, None);
    let deploy_as = |name: Principal| {
        let store = Arc::clone(&state.runtime.catalog_store);
        run.deploy_session(store, name, Arc::clone(&state.policy))
            .state
            .pipeline_run
            .as_deref()
            .map(str::to_owned)
    };
    assert_eq!(
        deploy_as((*state.principal).clone()),
        Some("run-1".to_owned())
    );
    assert_eq!(
        deploy_as(Principal::new("other", PrincipalKind::User)),
        None
    );
    let deploy = f.session.deploy_session(
        Arc::clone(&state.runtime.catalog_store),
        (*state.principal).clone(),
        Arc::clone(&state.policy),
    );
    assert_eq!(deploy.state.pipeline_run, None);
}

#[tokio::test]
async fn an_adopted_table_starts_with_its_first_refresh() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("src", "SELECT 1 AS other")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [first("src")]);
}

#[tokio::test]
async fn a_run_reads_an_adopted_table_only_with_the_grant_on_it() {
    let f = Fixture::new().await;
    let members = vec![
        mv("src", "SELECT 1 AS k"),
        mv("reader", "SELECT k FROM src"),
    ];
    let (key, _) = deployed(&f, members).await;
    // The grant went away after the deploy; the table still holds the rows it had before.
    let session = f.as_user("owner", &[("src", Privilege::Select)]);
    let recorder = Arc::new(Recorder::default());
    let run = start(&session, everything(&key), &recorder).await;
    fails_with(run, "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert!(recorder.take().is_empty());
}

#[tokio::test]
async fn a_pipeline_of_another_user_looks_like_a_missing_one() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let other = f.as_user("other", &[("cluster", Privilege::Manage)]);
    let recorder = Arc::new(Recorder::default());
    let missing = PipelineKey::Storage(f.storage("missing"));
    let class = "KRISHIV_PIPELINE_NOT_FOUND";
    let seen = fails_with(start(&other, everything(&key), &recorder).await, class);
    let none = fails_with(start(&other, everything(&missing), &recorder).await, class);
    assert_eq!(seen.replace("pipeline p ", "pipeline missing "), none);
    let pipelines = other.pipelines();
    fails_with(pipelines.status(&key).await, class);
    fails_with(pipelines.runs(&key, 5).await, class);
    fails_with(pipelines.stop(&key).await, class);
    fails_with(pipelines.pause(&key).await, class);
    fails_with(pipelines.resume(&key).await, class);
    assert!(pipelines.list().await.unwrap().is_empty());
    assert_eq!(f.session.pipelines().list().await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_status_names_a_pipeline_that_its_id_finds() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, chain()).await;
    let status = f.session.pipelines().status(&key).await.unwrap();
    let by_id = PipelineKey::Id(status.pipeline_id.clone());
    let same = f.session.pipelines().status(&by_id).await.unwrap();
    assert_eq!(same.pipeline_id, status.pipeline_id);
    assert_eq!((same.version, same.members), (1, 4));
    assert_eq!(same.last_epoch, None);
}

#[tokio::test]
async fn a_run_claims_its_storage_and_refuses_another_pipelines() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    let id = f
        .session
        .pipelines()
        .status(&key)
        .await
        .unwrap()
        .pipeline_id;
    let written = f.files();
    let marker = written
        .iter()
        .find(|(path, _)| path.ends_with(super::super::deploy::MARKER))
        .unwrap();
    assert_eq!(*marker.1, marker_of(&f.session, &id));

    std::fs::write(marker.0, "someone-else").unwrap();
    recorder.take();
    fails_with(
        start(&f.session, everything(&key), &recorder).await,
        "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY",
    );
    assert!(recorder.take().is_empty());
}

/// The marker files below the test's folder, each with the id it holds.
fn markers(f: &Fixture) -> Vec<(String, Vec<u8>)> {
    f.files()
        .into_iter()
        .filter(|(path, _)| path.ends_with(super::super::deploy::MARKER))
        .collect()
}

/// Deploys to the first fixture's folder from a catalog of its own, which knows nothing of the first one's.
async fn deployed_from_elsewhere(f: &Fixture, name: &str) -> (Fixture, PipelineKey) {
    let other = Fixture::new().await;
    let request = f.request(name, vec![mv("base", "SELECT k, v FROM src")]);
    let key = request.key.clone();
    deploy(&other.session, request).await;
    (other, key)
}

#[tokio::test]
async fn racing_first_deploys_one_marker() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let (other, _) = deployed_from_elsewhere(&f, "p").await;
    let sessions = [&f.session, &other.session];
    let recorders = [Arc::new(Recorder::default()), Arc::new(Recorder::default())];
    let runs = [
        spawn(sessions[0], everything(&key), &recorders[0]),
        spawn(sessions[1], everything(&key), &recorders[1]),
    ];
    let [one, two] = runs;
    let (one, two) = tokio::join!(one, two);
    let results = [one.unwrap(), two.unwrap()];

    let winner = usize::from(results[0].is_err());
    let id = sessions[winner]
        .pipelines()
        .status(&key)
        .await
        .unwrap()
        .pipeline_id;
    let [first_result, second_result] = results;
    let (won, lost) = if winner == 0 {
        (first_result, second_result)
    } else {
        (second_result, first_result)
    };
    assert_eq!(won.unwrap().status, RunStatus::Succeeded);
    fails_with(lost, "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY");
    assert_eq!(recorders[winner].take(), [first("base")]);
    assert!(recorders[1 - winner].take().is_empty());
    let found = markers(&f);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].1, marker_of(sessions[winner], &id));
}

/// The marker of the pipeline `id` in the catalog of `session`.
fn marker_of(session: &Session, id: &str) -> Vec<u8> {
    crate::pipelines::marker::content(session.state.runtime.pipeline_runs.instance(), id)
}

#[tokio::test]
async fn two_catalogs_with_one_chosen_id_do_not_share_a_storage() {
    const SCOPE: &str = "0b9f1c52-7d3e-4a86-9c11-5e2f60718293";
    let f = Fixture::new().await;
    let other = Fixture::new().await;
    let mut request = f.request("p", vec![mv("base", "SELECT k, v FROM src")]);
    let key = request.key.clone();
    request.writer = written(&key, 1, SCOPE, "q1").writer;
    // Both before either left a marker, so both catalogs take the chosen id.
    deploy(&f.session, request.clone()).await;
    deploy(&other.session, request).await;
    assert_eq!(id_of(&f, &key).await, SCOPE);
    assert_eq!(id_of(&other, &key).await, SCOPE);

    let recorder = Arc::new(Recorder::default());
    start(&f.session, written(&key, 1, SCOPE, "q1"), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [first("base")]);
    fails_with(
        start(&other.session, written(&key, 1, SCOPE, "q1"), &recorder).await,
        "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY",
    );
    assert!(recorder.take().is_empty());
    let found = markers(&f);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].1, marker_of(&f.session, SCOPE));
}

#[tokio::test]
async fn a_run_refuses_a_storage_below_another_catalogs_pipeline() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    // Deployed before the pipeline above it left a marker.
    let (other, inner) = deployed_from_elsewhere(&f, "p/inner").await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    recorder.take();
    fails_with(
        start(&other.session, everything(&inner), &recorder).await,
        "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY",
    );
    assert!(recorder.take().is_empty());
    assert_eq!(markers(&f).len(), 1, "the refused run leaves no marker");
}

#[tokio::test]
async fn a_run_refuses_a_storage_above_another_catalogs_pipeline() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    // Deployed before either left a marker, and run first.
    let (other, inner) = deployed_from_elsewhere(&f, "p/inner").await;
    let recorder = Arc::new(Recorder::default());
    start(&other.session, everything(&inner), &recorder)
        .await
        .unwrap();
    recorder.take();
    fails_with(
        start(&f.session, everything(&key), &recorder).await,
        "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY",
    );
    assert!(recorder.take().is_empty());
    assert_eq!(markers(&f).len(), 1, "the refused run leaves no marker");
}

#[tokio::test]
async fn run_after_owner_transfer_checks_storage_write() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    transfer(&f, &key, "heir").await;
    let heir = f.as_user("heir", &[("Path", Privilege::Modify)]);
    heir.pipelines().resume(&key).await.unwrap();
    let recorder = Arc::new(Recorder::default());
    fails_with(
        start(&heir, everything(&key), &recorder).await,
        "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED",
    );
    assert!(recorder.take().is_empty());
    assert!(markers(&f).is_empty());
}

#[tokio::test]
async fn revoked_owner_grant_fails_next_run() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [first("base")]);

    let revoked = f.as_user("owner", &[("src", Privilege::Select)]);
    fails_with(
        start(&revoked, everything(&key), &recorder).await,
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
    );
    assert!(recorder.take().is_empty(), "no member is refreshed");
}

#[tokio::test]
async fn a_changed_view_outside_the_pipeline_stops_the_run_until_a_full_refresh() {
    let f = Fixture::new().await;
    f.sql("CREATE VIEW outside AS SELECT k, v FROM src").await;
    let (key, _) = deployed_strict(&f, vec![mv("base", "SELECT k, v FROM outside")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    recorder.take();
    f.sql("CREATE OR REPLACE VIEW outside AS SELECT k, v FROM src WHERE k > 1")
        .await;
    let refused = fails_with(
        start(&f.session, everything(&key), &recorder).await,
        "KRISHIV_PIPELINE_DEFINITION_CHANGED",
    );
    assert!(refused.contains("base"), "{refused}");
    assert!(recorder.take().is_empty());

    let mut request = everything(&key);
    request.full_refresh_all = true;
    start(&f.session, request, &recorder).await.unwrap();
    assert_eq!(recorder.take(), [full("base")]);
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [again("base")]);
}

#[tokio::test]
async fn a_changed_view_outside_a_spark_pipeline_refreshes_its_reader_in_full_once() {
    let f = Fixture::new().await;
    f.sql("CREATE VIEW outside AS SELECT k, v FROM src").await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM outside")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [first("base")]);
    f.sql("CREATE OR REPLACE VIEW outside AS SELECT k, v FROM src WHERE k > 1")
        .await;
    for expected in [full("base"), again("base")] {
        start(&f.session, everything(&key), &recorder)
            .await
            .unwrap();
        assert_eq!(recorder.take(), [expected]);
    }
}

/// Deploys and refreshes `base` with `sql` under the strict rule, runs `change`, and gives what the next run answers with
/// what it refreshed.
async fn rerun_after(
    f: &Fixture,
    sql: &str,
    change: &str,
) -> (
    Result<PipelineRun, KrishivError>,
    Vec<(String, RefreshKind)>,
) {
    let (key, _) = deployed_strict(f, vec![mv("base", sql)]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [first("base")]);
    f.sql(change).await;
    let next = start(&f.session, everything(&key), &recorder).await;
    (next, recorder.take())
}

#[tokio::test]
async fn fingerprint_same_on_unreferenced_source_column() {
    let f = Fixture::new().await;
    let add = "ALTER TABLE src ADD COLUMNS (w INT)";
    let (next, refreshed) = rerun_after(&f, "SELECT k, v FROM src", add).await;
    next.unwrap();
    assert_eq!(refreshed, [again("base")]);
}

#[tokio::test]
async fn select_star_over_a_source_with_a_new_column_is_a_changed_definition() {
    let f = Fixture::new().await;
    let add = "ALTER TABLE src ADD COLUMNS (w INT)";
    let (next, refreshed) = rerun_after(&f, "SELECT * FROM src", add).await;
    let refused = fails_with(next, "KRISHIV_PIPELINE_DEFINITION_CHANGED");
    assert!(refused.contains("base"), "{refused}");
    assert!(!refused.contains("history_expired"), "{refused}");
    assert!(refreshed.is_empty());
}

#[tokio::test]
async fn persisted_function_body_change_is_definition_change() {
    let f = Fixture::new().await;
    f.sql("CREATE FUNCTION bump(x INT) RETURNS INT RETURN x + 1")
        .await;
    let replace = "CREATE OR REPLACE FUNCTION bump(x INT) RETURNS INT RETURN x + 2";
    let (next, refreshed) = rerun_after(&f, "SELECT bump(k) AS k FROM src", replace).await;
    let refused = fails_with(next, "KRISHIV_PIPELINE_DEFINITION_CHANGED");
    assert!(refused.contains("base"), "{refused}");
    assert!(refreshed.is_empty());
}

#[tokio::test]
async fn a_full_refresh_of_an_unchanged_streaming_table_needs_force() {
    let f = Fixture::new().await;
    let members = vec![table("base", "SELECT k, v FROM STREAM src")];
    // A Spark declarative pipeline has its own flag for a full refresh and takes no `force`.
    let (key, mut request) = deployed_strict(&f, members).await;
    request.surface = Surface::Api;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    request
        .decisions
        .insert(dataset("base"), Decision::FullRefresh);
    let refused = f.session.pipelines().deploy(request.clone()).await;
    let refused = refused.unwrap_err();
    assert_eq!(
        refused.error_class().name(),
        "KRISHIV_PIPELINE_DEFINITION_CHANGED",
        "{refused}"
    );
    request.force = true;
    deploy(&f.session, request).await;
}

#[tokio::test]
async fn reanalysis_failure_reported() {
    let f = Fixture::new().await;
    let (next, refreshed) = rerun_after(&f, "SELECT k, v FROM src", "DROP TABLE src").await;
    let refused = fails_with(next, "TABLE_OR_VIEW_NOT_FOUND");
    assert!(refused.contains("src"), "{refused}");
    assert!(refreshed.is_empty());
}

#[tokio::test]
async fn an_unchanged_member_stays_known_past_the_deployment_retention() {
    let f = Fixture::new().await;
    f.sql("SET krishiv.pipeline.deploymentRetention=1").await;
    let (key, request) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    recorder.take();
    // Each deploy adds a member, so each is a new version.
    let mut request = request;
    for name in ["one", "two"] {
        let member = mv(name, "SELECT k FROM src");
        request.graph.members.push(member);
        deploy(&f.session, request.clone()).await;
    }
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    let refreshed = recorder.take();
    assert!(refreshed.contains(&again("base")), "{refreshed:?}");
}

#[tokio::test]
async fn aged_out_refreshed_def_is_history_expired() {
    let f = Fixture::new().await;
    let (key, mut request) = deployed_strict(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    recorder.take();
    request.graph.members.push(mv("one", "SELECT k FROM src"));
    deploy(&f.session, request).await;
    let id = f
        .session
        .pipelines()
        .status(&key)
        .await
        .unwrap()
        .pipeline_id;
    let store = &f.session.state.runtime.catalog_store;
    store.change_pipelines(|catalog| catalog.forget_version_for_test(&id, 1));

    let refused = fails_with(
        start(&f.session, everything(&key), &recorder).await,
        "KRISHIV_PIPELINE_DEFINITION_CHANGED",
    );
    assert!(refused.contains("(history_expired)"), "{refused}");
    assert!(!refused.contains("one"), "{refused}");
    assert!(recorder.take().is_empty());
}

/// What an owner transfer writes: the new owner, whose consent is awaited, and a stopped pipeline.
async fn transfer(f: &Fixture, key: &PipelineKey, to: &str) {
    let id = f.session.pipelines().status(key).await.unwrap().pipeline_id;
    let store = &f.session.state.runtime.catalog_store;
    let admin = OwnerIdentity::of(&f.session.state.principal).unwrap();
    let heir = OwnerIdentity {
        name: to.to_owned(),
        ..admin.clone()
    };
    store
        .change_pipelines(|catalog| catalog.transfer(&id, heir, &admin, 0))
        .unwrap();
}

#[tokio::test]
async fn admin_cannot_resume_after_transfer() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    transfer(&f, &key, "heir").await;
    let class = "KRISHIV_PIPELINE_AWAITING_OWNER";
    let admin = f.as_user("admin", &[]);
    let recorder = Arc::new(Recorder::default());
    fails_with(admin.pipelines().resume(&key).await, class);
    fails_with(start(&admin, everything(&key), &recorder).await, class);
    assert!(admin.pipelines().status(&key).await.unwrap().awaiting_owner);
    assert!(recorder.take().is_empty());

    let heir = f.as_user("heir", &[]);
    let resumed = heir.pipelines().resume(&key).await.unwrap();
    assert_eq!(resumed.state, LifecycleState::Active);
    assert!(!resumed.awaiting_owner);
    start(&admin, everything(&key), &recorder).await.unwrap();
    assert_eq!(recorder.jobs.lock().unwrap()[0].2, "heir");
}

/// The pipeline changes hands and is resumed after the caller's right was looked up and before the write.
#[tokio::test]
async fn a_right_that_a_transfer_took_is_checked_again_in_the_write() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let owner = f.as_user("owner", &[("cluster", Privilege::Manage)]);
    let request = everything(&key);
    let mut target = lifecycle::resolve(&owner, &key).await.unwrap();
    let Ok(Found::New(deployment)) = find(&owner, &request, &target) else {
        panic!("the request is new");
    };
    transfer(&f, &key, "heir").await;
    let heir = f.as_user("heir", &[]);
    heir.pipelines().resume(&key).await.unwrap();

    let class = "KRISHIV_PIPELINE_NOT_FOUND";
    let queued = queue(&owner, &request, &target, &deployment, false).await;
    fails_with(queued.map(|_| ()), class);
    fails_with(
        take(&owner, &request, &target, false).await.map(|_| ()),
        class,
    );
    let stopped = lifecycle::apply(&owner, &target, StateChange::Stop).await;
    let error = stopped.unwrap_err();
    assert_eq!(error.error_class().name(), class);
    assert!(!target.manages_instead(&owner, &error).await);
    let status = heir.pipelines().status(&key).await.unwrap();
    assert_eq!(status.state, LifecycleState::Active);
    assert!(heir.pipelines().runs(&key, 10).await.unwrap().is_empty());

    // A holder of `MANAGE` goes on by that right, and the run is the new owner's.
    target.owned = true;
    let admin = f.as_user("owner", &[]);
    assert!(target.manages_instead(&admin, &error).await);
    let Taken::Waiting(waiter) = take(&admin, &request, &target, false).await.unwrap() else {
        panic!("the request is new");
    };
    let store = &f.session.state.runtime.catalog_store;
    let run_as = store.pipelines(|c| c.run(&target.id, &waiter.run).unwrap().run_as.clone());
    assert_eq!(run_as.name, "heir");
}

#[tokio::test]
async fn a_new_owner_cannot_resume_over_the_previous_owners_code() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let status = f.session.pipelines().status(&key).await.unwrap();
    let store = &f.session.state.runtime.catalog_store;
    store.change_pipelines(|catalog| {
        let owner = catalog.row(&status.pipeline_id).unwrap().owner.clone();
        catalog.add_client_code_for_test(&status.pipeline_id, &owner);
    });
    let by_id = PipelineKey::Id(status.pipeline_id);
    let moved = f
        .session
        .pipelines()
        .transfer(&by_id, PrincipalKind::User, "heir")
        .await
        .unwrap();
    assert_eq!(moved.owner, "heir");

    let heir = f.as_user("heir", &[]);
    let class = "KRISHIV_PIPELINE_USER_CODE_REQUIRES_OWNER";
    fails_with(heir.pipelines().resume(&by_id).await, class);
    let status = heir.pipelines().status(&by_id).await.unwrap();
    assert!(status.awaiting_owner);
    assert_eq!(status.state, LifecycleState::Stopped);
}

/// A user, a service and a user of another tenant may share a name. Only one of them is the owner.
#[tokio::test]
async fn an_owner_is_not_everyone_of_that_name() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let as_principal = |principal| {
        let policy = Arc::clone(&f.session.state.policy);
        f.session.new_session_as(principal, policy)
    };
    let user = Principal::new("owner", PrincipalKind::User);
    let service = Principal::new("owner", PrincipalKind::Service);
    let mut elsewhere = user.clone();
    elsewhere.tenant = Some("other".to_owned());
    for (principal, owns) in [(user, true), (service, false), (elsewhere, false)] {
        let session = as_principal(principal);
        assert_eq!(session.pipelines().is_owner(&key).await.unwrap(), owns);
    }
    // Who may not see the pipeline is told that there is none.
    let plain = f.as_user("plain", &[("cluster", Privilege::Manage)]);
    fails_with(
        plain.pipelines().is_owner(&key).await,
        "KRISHIV_PIPELINE_NOT_FOUND",
    );
}

#[tokio::test]
async fn owner_transfer_admin_only() {
    let f = Fixture::new().await;
    // `ALTER PIPELINE` names a pipeline by its name, so this one is keyed by it.
    let mut request = f.request("p", vec![mv("base", "SELECT k, v FROM src")]);
    request.key = PipelineKey::Name("daily".to_owned());
    request.surface = Surface::Api;
    deploy(&f.session, request.clone()).await;
    let key = request.key;
    let text = "ALTER PIPELINE daily OWNER TO heir";
    // A stranger is not told the pipeline exists; its owner is told what it lacks.
    let plain = f.as_user("plain", &[("cluster", Privilege::Manage)]);
    fails_with(plain.sql(text).await, "KRISHIV_PIPELINE_NOT_FOUND");
    let owner = f.as_user("owner", &[("cluster", Privilege::Manage)]);
    fails_with(owner.sql(text).await, "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert!(
        !f.session
            .pipelines()
            .status(&key)
            .await
            .unwrap()
            .awaiting_owner
    );

    f.sql(text).await;
    let status = f.session.pipelines().status(&key).await.unwrap();
    assert!(status.awaiting_owner);
    assert_eq!(status.state, LifecycleState::Stopped);
    let heir = f.as_user("heir", &[]);
    assert_eq!(
        heir.pipelines().resume(&key).await.unwrap().state,
        LifecycleState::Active
    );
}

#[tokio::test]
async fn transfer_cancels_run_in_flight() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, chain()).await;
    let gated = Arc::new(Recorder::gated());
    let running = spawn(&f.session, everything(&key), &gated);
    gated.began().await;
    transfer(&f, &key, "heir").await;
    gated.release(8);
    assert_eq!(running.await.unwrap().unwrap().status, RunStatus::Cancelled);
    assert_eq!(gated.take().len(), 1, "no member starts after the transfer");
}

#[tokio::test]
async fn runs_past_the_history_retention_are_dropped() {
    const KEY: &str = "krishiv.pipeline.historyRetention";
    let f = Fixture::new().await;
    let (key, mut request) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    let history = async || -> Vec<String> {
        let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
        runs.into_iter().map(|run| run.run_id).collect()
    };
    let run = async || {
        let run = start(&f.session, everything(&key), &recorder).await;
        run.unwrap().run_id
    };

    f.sql(&format!("SET {KEY}=2")).await;
    let _oldest = run().await;
    let (second, third) = (run().await, run().await);
    assert_eq!(history().await, [third, second], "newest first");

    // The deployed configuration wins over the session's.
    request.analysis.conf.insert(KEY.to_owned(), "1".to_owned());
    deploy(&f.session, request).await;
    let last = run().await;
    assert_eq!(history().await, [last]);
}

#[tokio::test]
async fn a_queued_selection_of_a_dataset_a_deploy_dropped_fails_the_run() {
    let f = Fixture::new().await;
    let base = mv("base", "SELECT k, v FROM src");
    let other = mv("other", "SELECT v FROM src");
    let (key, _) = deployed(&f, vec![base.clone(), other]).await;
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&f.session, everything(&key), &recorder);
    recorder.began().await;

    let mut request = everything(&key);
    request.refresh_selection = vec![vec!["other".to_owned()]];
    let queued = spawn(&f.session, request, &recorder);
    let locks = &f.session.state.runtime.pipeline_runs;
    tokio::time::timeout(Duration::from_secs(60), async {
        while locks.waiters().values().sum::<usize>() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the second run is queued");
    deploy(&f.session, f.request("p", vec![base])).await;
    recorder.release(8);
    running.await.unwrap().unwrap();
    let error = fails_with(queued.await.unwrap(), "has no dataset");
    assert!(error.contains("other"), "{error}");
}

/// A dataset a deploy removed and a later one adds again is new: refreshed from the start, also
/// when its query changed under the strict rule.
#[tokio::test]
async fn a_dataset_removed_and_added_again_starts_over() {
    for query in ["SELECT k, v FROM src", "SELECT k, v FROM src WHERE k > 1"] {
        let f = Fixture::new().await;
        let base = mv("base", "SELECT k, v FROM src");
        let other = mv("other", "SELECT k FROM src");
        let (key, request) = deployed_strict(&f, vec![base, other.clone()]).await;
        let recorder = Arc::new(Recorder::default());
        start(&f.session, everything(&key), &recorder)
            .await
            .unwrap();
        recorder.take();

        for members in [vec![other.clone()], vec![mv("base", query), other.clone()]] {
            let mut next = f.request("p", members);
            next.analysis = request.analysis.clone();
            deploy(&f.session, next).await;
        }
        start(&f.session, everything(&key), &recorder)
            .await
            .unwrap();
        let mut jobs = recorder.take();
        jobs.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(jobs, [first("base"), again("other")], "{query}");
    }
}

/// A run that is still open when a deploy removes its member records no refresh of it.
#[tokio::test]
async fn an_open_run_records_nothing_of_a_removed_member() {
    let f = Fixture::new().await;
    let other = mv("other", "SELECT k FROM src");
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let gated = Arc::new(Recorder::gated());
    let running = spawn(&f.session, everything(&key), &gated);
    gated.began().await;
    deploy(&f.session, f.request("p", vec![other.clone()])).await;
    gated.release(1);
    running.await.unwrap().unwrap();

    deploy(
        &f.session,
        f.request("p", vec![mv("base", "SELECT k, v FROM src"), other]),
    )
    .await;
    let recorder = Arc::new(Recorder::default());
    start(&f.session, everything(&key), &recorder)
        .await
        .unwrap();
    assert!(recorder.take().contains(&first("base")));
}

/// A request for a run of everything by the writer `token` of `scope` in the request `request_id`.
fn written(key: &PipelineKey, token: u64, scope: &str, request_id: &str) -> RunRequest {
    let mut request = everything(key);
    request.writer = Some(RunWriter {
        token,
        scope: scope.to_owned(),
        request_id: request_id.to_owned(),
    });
    request
}

async fn id_of(f: &Fixture, key: &PipelineKey) -> String {
    let status = f.session.pipelines().status(key).await.unwrap();
    status.pipeline_id
}

#[tokio::test]
async fn a_repeated_request_returns_the_first_run_and_starts_nothing() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let id = id_of(&f, &key).await;
    let recorder = Arc::new(Recorder::default());
    let first = start(&f.session, written(&key, 1, &id, "q1"), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take().len(), 1);
    let repeat = start(&f.session, written(&key, 1, &id, "q1"), &recorder)
        .await
        .unwrap();
    assert_eq!(
        (repeat.run_id, repeat.status),
        (first.run_id, RunStatus::Succeeded)
    );
    fails_with(
        start(&f.session, written(&key, 2, &id, "q1"), &recorder).await,
        "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_IN_USE",
    );
    assert!(recorder.take().is_empty(), "neither refreshed anything");
    let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert_eq!(runs.len(), 1);
}

#[tokio::test]
async fn a_repeated_request_waits_for_the_run_in_progress() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let id = id_of(&f, &key).await;
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&f.session, written(&key, 1, &id, "q1"), &recorder);
    recorder.began().await;
    let repeat = spawn(&f.session, written(&key, 1, &id, "q1"), &recorder);
    let locks = &f.session.state.runtime.pipeline_runs;
    tokio::time::timeout(Duration::from_secs(60), async {
        while locks.waiters().values().sum::<usize>() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the repeat joins the run");
    recorder.release(8);
    let ran = running.await.unwrap().unwrap();
    assert_eq!(repeat.await.unwrap().unwrap().run_id, ran.run_id);
    assert_eq!(recorder.take().len(), 1, "the work is done once");
}

#[tokio::test]
async fn a_repeated_request_joins_its_run_after_a_deploy_removed_what_it_selected() {
    let f = Fixture::new().await;
    let (key, request) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let id = id_of(&f, &key).await;
    let selected = || {
        let mut run = written(&key, 1, &id, "q1");
        run.refresh_selection = vec![request.graph.members[0].name.clone()];
        run
    };
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&f.session, selected(), &recorder);
    recorder.began().await;
    let newer = f.request("p", vec![mv("other", "SELECT k FROM src")]);
    deploy(&f.session, newer).await;
    let repeat = spawn(&f.session, selected(), &recorder);
    let locks = &f.session.state.runtime.pipeline_runs;
    tokio::time::timeout(Duration::from_secs(60), async {
        while locks.waiters().values().sum::<usize>() < 2 && !repeat.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the repeat joins the run");
    recorder.release(8);
    let ran = running.await.unwrap().unwrap();
    assert_eq!(repeat.await.unwrap().unwrap().run_id, ran.run_id);
    assert_eq!(recorder.take().len(), 1, "the work is done once");
}

#[tokio::test]
async fn a_writer_of_another_scope_is_refused_and_leaves_no_run() {
    let f = Fixture::new().await;
    let (key, _) = deployed(&f, vec![mv("base", "SELECT k, v FROM src")]).await;
    let recorder = Arc::new(Recorder::default());
    fails_with(
        start(&f.session, written(&key, 1, "other", "q1"), &recorder).await,
        "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_MISMATCH",
    );
    assert!(recorder.take().is_empty());
    let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert!(runs.is_empty());
}

#[tokio::test]
async fn an_owner_without_write_files_runs_a_pipeline_in_the_managed_root() {
    let f = Fixture::managed("root").await;
    let ann = f.as_user("ann", &[("Path", Privilege::Modify)]);
    let request = f.request("root/p", vec![mv("base", "SELECT k, v FROM src")]);
    deploy(&ann, request.clone()).await;
    let recorder = Arc::new(Recorder::default());
    start(&ann, everything(&request.key), &recorder)
        .await
        .unwrap();
    assert_eq!(recorder.take(), [first("base")]);
    assert_eq!(markers(&f).len(), 1);
}

/// Another deploy comes between the look-up of a new owner's first run and its queueing.
#[tokio::test]
async fn a_run_refused_when_it_is_queued_does_not_accept_a_transfer() {
    let f = Fixture::new().await;
    let store = &f.session.state.runtime.catalog_store;
    let writer = runs::written("none", 1, "q1").writer;
    let heir = runs::bob();
    store.change_pipelines(|catalog| {
        runs::deploy(catalog, 1);
        catalog.transfer("p", heir.clone(), &heir, 5).unwrap();
        let names = DeployNames {
            deploy_id: None,
            writer: writer.clone(),
        };
        catalog.record_unchanged_deploy("p", &names, 2);
    });
    let mut request = RunRequest::new(PipelineKey::Id("p".to_owned()), RunTrigger::Manual);
    request.writer = writer;
    let target = Target {
        id: "p".to_owned(),
        shown: "p".to_owned(),
        caller: heir,
        owned: true,
    };
    let Ok(Found::New(deployment)) = find(&f.session, &request, &target) else {
        panic!("a new request of the awaited owner");
    };
    store.change_pipelines(|catalog| runs::deploy(catalog, 3));
    let refused = queue(&f.session, &request, &target, &deployment, false).await;
    fails_with(refused.map(|_| ()), "KRISHIV_PIPELINE_CONCURRENT_DEPLOY");
    let waits = || store.pipelines(|catalog| catalog.row("p").unwrap().awaiting_owner.is_some());
    assert!(waits());

    // A request without a graph of its own runs the current one, and accepts the transfer.
    request.writer = runs::written("none", 1, "q2").writer;
    queue(&f.session, &request, &target, &deployment, false)
        .await
        .unwrap();
    assert!(!waits());
}

/// The pipeline goes to another owner, who resumes it, between the look-up of the former owner's run and its queueing.
#[tokio::test]
async fn a_former_owners_run_is_not_queued_under_the_next_owner() {
    let bob = runs::bob();
    let eve = OwnerIdentity {
        name: "eve".to_owned(),
        ..bob.clone()
    };
    for awaited in [true, false] {
        let f = Fixture::new().await;
        let store = &f.session.state.runtime.catalog_store;
        store.change_pipelines(|catalog| {
            runs::deploy(catalog, 1);
            catalog.transfer("p", bob.clone(), &eve, 5).unwrap();
            if !awaited {
                let none = |_: &PipelineDeployment, _: &OwnerIdentity| Vec::new();
                catalog
                    .change_state("p", &bob, StateChange::Resume, none, 5)
                    .unwrap();
            }
        });
        let request = RunRequest::new(PipelineKey::Id("p".to_owned()), RunTrigger::Manual);
        let target = Target {
            id: "p".to_owned(),
            shown: "p".to_owned(),
            caller: bob.clone(),
            owned: true,
        };
        let Ok(Found::New(deployment)) = find(&f.session, &request, &target) else {
            panic!("a new request of the owner");
        };
        store.change_pipelines(|catalog| {
            catalog.transfer("p", eve.clone(), &bob, 6).unwrap();
            let none = |_: &PipelineDeployment, _: &OwnerIdentity| Vec::new();
            catalog
                .change_state("p", &eve, StateChange::Resume, none, 7)
                .unwrap();
        });
        let queued = queue(&f.session, &request, &target, &deployment, false).await;
        let error = queued.err().unwrap();
        assert_eq!(error.error_class(), ErrorClass::KrishivPipelineNotFound);
        store.pipelines(|catalog| assert!(catalog.runs_of("p").is_empty()));
    }
}

/// The new owner accepts the transfer and then pauses or stops the pipeline, between the look-up of a run of theirs and
/// its queueing: the run does not make it active again.
#[tokio::test]
async fn a_run_does_not_undo_a_pause_or_stop_that_followed_the_transfer() {
    let bob = runs::bob();
    for (change, state) in [
        (StateChange::Pause, PipelineState::Paused),
        (StateChange::Stop, PipelineState::Stopped),
    ] {
        let f = Fixture::new().await;
        let store = &f.session.state.runtime.catalog_store;
        store.change_pipelines(|catalog| {
            runs::deploy(catalog, 1);
            catalog.transfer("p", bob.clone(), &bob, 5).unwrap();
        });
        let request = RunRequest::new(PipelineKey::Id("p".to_owned()), RunTrigger::Manual);
        let target = Target {
            id: "p".to_owned(),
            shown: "p".to_owned(),
            caller: bob.clone(),
            owned: true,
        };
        let Ok(Found::New(deployment)) = find(&f.session, &request, &target) else {
            panic!("a new request of the awaited owner");
        };
        store.change_pipelines(|catalog| {
            for change in [StateChange::Resume, change] {
                let none = |_: &PipelineDeployment, _: &OwnerIdentity| Vec::new();
                catalog.change_state("p", &bob, change, none, 6).unwrap();
            }
        });
        let queued = queue(&f.session, &request, &target, &deployment, false).await;
        fails_with(queued.map(|_| ()), "KRISHIV_PIPELINE_PAUSED");
        store.pipelines(|catalog| {
            assert_eq!(catalog.row("p").unwrap().state, state);
            assert!(catalog.runs_of("p").is_empty());
        });
    }
}
