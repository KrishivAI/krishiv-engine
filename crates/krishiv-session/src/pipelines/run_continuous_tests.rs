// SPDX-License-Identifier: Apache-2.0
//! Continuous runs over flows that only wait: how they end, which run follows, and what the next server starts again.

use std::path::Path;

use super::*;
use crate::pipelines::durable::tests::{build, request};
use crate::pipelines::lifecycle;

const ABANDONED: &str = "KRISHIV_PIPELINE_RUN_ABANDONED";
const UNSUPPORTED: &str = "KRISHIV_UNSUPPORTED_FEATURE";

/// A server on `dir` whose table `src` is there again after a restart.
async fn server(dir: &Path) -> Session {
    let session = build(dir).unwrap();
    let at = dir.join("src");
    let text = format!(
        "CREATE TABLE src (k INT, v STRING) USING parquet LOCATION '{}'",
        at.display()
    );
    session.sql(&text).await.unwrap().collect().await.unwrap();
    session
}

fn streamed() -> Vec<MemberSpec> {
    vec![
        table("p", "SELECT k FROM STREAM src"),
        table("q", "SELECT v FROM STREAM src"),
    ]
}

/// A server on `dir` with a pipeline of the streaming tables `p` and `q`.
async fn served(dir: &Path) -> (Session, PipelineKey) {
    let session = server(dir).await;
    let mut asked = request(dir, "p", 0, "a");
    asked.graph.members = streamed();
    let key = asked.key.clone();
    deploy(&session, asked).await;
    (session, key)
}

fn continuous(key: &PipelineKey) -> RunRequest {
    let mut request = everything(key);
    request.continuous = true;
    request
}

async fn runs(session: &Session, key: &PipelineKey) -> Vec<lifecycle::RunRecord> {
    session.pipelines().runs(key, 10).await.unwrap()
}

async fn until(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(60), async {
        while !holds().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    waited.await.unwrap_or_else(|_| panic!("never: {what}"));
}

async fn started(recorder: &Recorder, members: usize) {
    until("the flows run", async || {
        recorder.started.load(Ordering::SeqCst) >= members
    })
    .await;
}

fn stopped(recorder: &Recorder) -> usize {
    recorder.stopped.load(Ordering::SeqCst)
}

/// Starts a run as `Pipelines::start` does, over `recorder`. Aborting the task is the end of the server.
async fn detached(
    session: &Session,
    request: RunRequest,
    recorder: &Arc<Recorder>,
) -> (tokio::task::JoinHandle<()>, String) {
    let (session, recorder) = (session.clone(), Arc::clone(recorder));
    let (queued, id) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let (events, _) = tokio::sync::mpsc::channel(8);
        let events = Events(events);
        let _ = execute(&session, request, &events, Some(queued), &*recorder).await;
    });
    (task, id.await.unwrap())
}

#[tokio::test]
async fn a_continuous_run_needs_a_kept_catalog_and_no_materialized_view() {
    let f = Fixture::new().await;
    let recorder = Arc::new(Recorder::default());
    let (key, _) = deployed(&f, streamed()).await;
    let refused = start(&f.session, continuous(&key), &recorder).await;
    let text = fails_with(refused, UNSUPPORTED);
    assert!(text.contains("krishiv.pipeline.catalogLocation"), "{text}");
    let recorded = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert!(recorded.is_empty(), "no run was queued");

    let dir = tempfile::tempdir().unwrap();
    let session = server(dir.path()).await;
    let mut asked = request(dir.path(), "p", 0, "a");
    let view = mv("m", "SELECT k FROM range(3) AS t(k)");
    asked.graph.members = vec![table("p", "SELECT k FROM STREAM src"), view];
    deploy(&session, asked.clone()).await;
    let refused = start(&session, continuous(&asked.key), &recorder).await;
    let text = fails_with(refused, UNSUPPORTED);
    assert!(text.contains("materialized views"), "{text}");
    assert!(recorder.take().is_empty(), "no flow was started");
}

#[tokio::test]
async fn a_stop_ends_the_flows_and_the_next_run_goes_on_from_them() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::default());
    let running = spawn(&session, continuous(&key), &recorder);
    started(&recorder, 2).await;
    session.pipelines().stop(&key).await.unwrap();
    let ran = running.await.unwrap().unwrap();
    assert_eq!(ran.status, RunStatus::Cancelled);
    assert_eq!(stopped(&recorder), 2);
    let run = &runs(&session, &key).await[0];
    assert!(run.continuous);
    assert_eq!((run.status, run.epoch), (RunStatus::Cancelled, None));
    let ends: Vec<_> = run.members.iter().map(|member| member.status).collect();
    assert_eq!(ends, [RunStatus::Succeeded; 2]);
    assert_eq!(recorder.take().len(), 2);

    session.pipelines().resume(&key).await.unwrap();
    start(&session, everything(&key), &recorder).await.unwrap();
    let mut jobs = recorder.take();
    jobs.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(jobs, [again("p"), again("q")]);
}

#[tokio::test]
async fn a_flow_that_fails_for_good_fails_the_run_and_stops_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::default());
    recorder.breaks.lock().unwrap().push("q");
    fails_with(
        start(&session, continuous(&key), &recorder).await,
        UNSUPPORTED,
    );
    assert_eq!(stopped(&recorder), 2);
    let run = &runs(&session, &key).await[0];
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(run.error_class.as_deref(), Some(UNSUPPORTED));
}

#[tokio::test]
async fn a_member_that_does_not_start_stops_the_ones_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::default());
    recorder.fails.lock().unwrap().extend(["p", "q"]);
    fails_with(
        start(&session, continuous(&key), &recorder).await,
        UNSUPPORTED,
    );
    assert_eq!(recorder.take().len(), 1, "the second is not tried");
    assert_eq!(stopped(&recorder), 0);
}

#[tokio::test]
async fn a_newer_writer_takes_the_pipeline_over_and_others_wait() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let id = session.pipelines().status(&key).await.unwrap().pipeline_id;
    let writer = |token: u64| {
        Some(RunWriter {
            token,
            scope: id.clone(),
            request_id: format!("q{token}"),
        })
    };
    let recorder = Arc::new(Recorder::default());
    let mut first = continuous(&key);
    first.writer = writer(1);
    let first = spawn(&session, first, &recorder);
    started(&recorder, 2).await;

    // One without a writer waits behind it.
    let waiting = spawn(&session, everything(&key), &recorder);
    until("the second run waits", async || {
        runs(&session, &key).await.len() == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!first.is_finished());

    let mut next = continuous(&key);
    next.writer = writer(2);
    let next = spawn(&session, next, &recorder);
    let ended = first.await.unwrap().unwrap();
    assert_eq!(ended.status, RunStatus::Cancelled);
    started(&recorder, 4).await;
    waiting.await.unwrap().unwrap();
    session.pipelines().stop(&key).await.unwrap();
    assert_eq!(next.await.unwrap().unwrap().status, RunStatus::Cancelled);
}

/// The newest run as the catalog has it.
async fn newest(session: &Session, key: &PipelineKey) -> RunRecord {
    let id = session.pipelines().status(key).await.unwrap().pipeline_id;
    let store = &session.state.runtime.catalog_store;
    let run = store.pipelines(|catalog| catalog.runs_of(&id).last().cloned());
    run.unwrap()
}

#[tokio::test]
async fn the_next_server_starts_a_run_that_was_cut_off_once() {
    let dir = tempfile::tempdir().unwrap();
    let (old, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::default());
    let mut asked = continuous(&key);
    asked.full_refresh_all = true;
    let (_task, first) = detached(&old, asked, &recorder).await;
    until("both members are recorded", async || {
        newest(&old, &key).await.members.len() == 2
    })
    .await;
    // While it runs there is nothing to start.
    assert!(
        old.pipelines()
            .resume_continuous()
            .await
            .unwrap()
            .is_empty()
    );

    let new = server(dir.path()).await;
    assert_eq!(
        runs(&new, &key).await[0].error_class.as_deref(),
        Some(ABANDONED)
    );
    let ids = new.pipelines().resume_continuous().await.unwrap();
    let run = newest(&new, &key).await;
    assert_eq!(ids, [run.run_id.clone()]);
    assert_ne!(run.run_id, first);
    assert!(run.continuous);
    // The full refresh is done: the flows go on from their checkpoints.
    assert!(!run.selections.full_refresh_all);
    assert!(run.selections.full_refresh.is_empty());
    assert_eq!(run.selections.refresh.len(), 2);
    assert!(
        new.pipelines()
            .resume_continuous()
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_server_that_ends_in_order_leaves_the_run_to_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::default());
    let (task, _) = detached(&session, continuous(&key), &recorder).await;
    started(&recorder, 2).await;
    task.abort();
    until("the run ended", async || {
        runs(&session, &key).await[0].status == RunStatus::Failed
    })
    .await;
    let run = &runs(&session, &key).await[0];
    assert_eq!(run.error_class.as_deref(), Some(ABANDONED));
    let next = server(dir.path()).await;
    assert_eq!(next.pipelines().resume_continuous().await.unwrap().len(), 1);
}

#[tokio::test]
async fn only_an_unwanted_end_is_made_good() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::default());
    let none = async |session: &Session| {
        let started = session.pipelines().resume_continuous().await.unwrap();
        assert!(started.is_empty(), "{started:?}");
    };
    // A caller that drops its run cancels it.
    let running = spawn(&session, continuous(&key), &recorder);
    started(&recorder, 2).await;
    running.abort();
    until("the run is cancelled", async || {
        runs(&session, &key).await[0].status == RunStatus::Cancelled
    })
    .await;
    none(&session).await;

    // The platform starts its own run again, with the next token.
    let id = session.pipelines().status(&key).await.unwrap().pipeline_id;
    let mut asked = continuous(&key);
    asked.writer = Some(RunWriter {
        token: 1,
        scope: id,
        request_id: "q1".to_owned(),
    });
    let (task, _) = detached(&session, asked, &recorder).await;
    started(&recorder, 4).await;
    task.abort();
    until("the run failed", async || {
        runs(&session, &key).await[0].status == RunStatus::Failed
    })
    .await;
    none(&session).await;

    // Paused after the run was cut off; once it may run again, it does.
    let (task, _) = detached(&session, continuous(&key), &recorder).await;
    started(&recorder, 6).await;
    session.pipelines().pause(&key).await.unwrap();
    task.abort();
    until("the run failed", async || {
        runs(&session, &key).await[0].status == RunStatus::Failed
    })
    .await;
    none(&session).await;
    session.pipelines().resume(&key).await.unwrap();
    let started = session.pipelines().resume_continuous().await.unwrap();
    assert_eq!(started.len(), 1);
}
