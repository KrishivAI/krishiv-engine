// SPDX-License-Identifier: Apache-2.0
//! Runs of a server with a durable pipeline catalog: what a restart keeps, a store that is down in the middle of a run,
//! and whose data the marker at a storage says it is.

use std::path::Path;

use super::*;
use crate::pipelines::catalog_file::tests::Faults;
use crate::pipelines::durable::tests::{build, request};
use crate::pipelines::{lifecycle, marker};

const UNAVAILABLE: &str = "KRISHIV_PIPELINE_CATALOG_UNAVAILABLE";
const NOT_EMPTY: &str = "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY";
const CHOSEN: &str = "0b9f1c52-7d3e-4a86-9c11-5e2f60718293";

/// A server on `dir` with the pipeline `p` of the materialized views `p` and `q`.
async fn served(dir: &Path) -> (Session, PipelineKey) {
    let session = build(dir).unwrap();
    let mut both = request(dir, "p", 0, "a");
    let more = mv("q", "SELECT k FROM range(3) AS t(k)");
    both.graph.members.push(more);
    let key = both.key.clone();
    deploy(&session, both).await;
    (session, key)
}

async fn runs(session: &Session, key: &PipelineKey) -> Vec<lifecycle::RunRecord> {
    session.pipelines().runs(key, 10).await.unwrap()
}

fn faults(session: &Session) -> Arc<Faults> {
    let store = &session.state.runtime.catalog_store;
    Arc::clone(&store.pipeline_files().faults)
}

fn sorted(recorder: &Recorder) -> Vec<(String, RefreshKind)> {
    let mut jobs = recorder.take();
    jobs.sort_by(|a, b| a.0.cmp(&b.0));
    jobs
}

#[tokio::test]
async fn a_restart_keeps_the_runs_and_the_next_run_goes_on_from_them() {
    let dir = tempfile::tempdir().unwrap();
    let (old, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::default());
    let ran = start(&old, everything(&key), &recorder).await.unwrap();
    assert_eq!(sorted(&recorder), [first("p"), first("q")]);
    let before = runs(&old, &key).await;

    let new = build(dir.path()).unwrap();
    let kept = runs(&new, &key).await;
    assert_eq!(format!("{kept:?}"), format!("{before:?}"));
    assert_eq!(kept[0].run_id, ran.run_id);
    // The same pipeline: its marker is its own, and its data is brought forward.
    let status = new.pipelines().status(&key).await.unwrap();
    assert_eq!(status.last_epoch, Some(1));
    start(&new, everything(&key), &recorder).await.unwrap();
    assert_eq!(sorted(&recorder), [again("p"), again("q")]);
    let status = new.pipelines().status(&key).await.unwrap();
    assert_eq!(status.last_epoch, Some(2));
}

/// What a control plane asks after a restart: the run by its request, and the checkpoint of each flow.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_restart_keeps_the_writer_the_flows_and_their_checkpoint_roots() {
    use crate::pipelines::flow_start::FlowStart;
    use crate::pipelines::{AtWork, EndedBy, RunRef, RunWriter};

    let dir = tempfile::tempdir().unwrap();
    let (old, key) = served(dir.path()).await;
    let id = old.pipelines().status(&key).await.unwrap().pipeline_id;
    let writer = RunWriter {
        token: 3,
        scope: id.clone(),
        request_id: "req-1".to_owned(),
    };
    let mut wanted = everything(&key);
    wanted.writer = Some(writer.clone());
    wanted.vouched = true;
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&old, wanted, &recorder);
    recorder.began().await;
    let store = &old.state.runtime.catalog_store;
    let run = store.pipelines(|catalog| catalog.runs_of(&id).last().unwrap().clone());
    let root = format!("file://{}/c", dir.path().display());
    let flow = FlowStart::new(&old, &run, "f".to_owned()).unwrap();
    let flow = flow.begin("query".to_owned(), root.clone()).await.unwrap();
    flow.ended();
    recorder.release(8);
    running.await.unwrap().unwrap();

    let new = build(dir.path()).unwrap();
    let store = &new.state.runtime.catalog_store;
    let kept = store.pipelines(|catalog| catalog.runs_of(&id).last().unwrap().clone());
    assert_eq!(kept.catalog_name(), Some("req-1"));
    let (pipelines, by_request) = (new.pipelines(), RunRef::Request("req-1".to_owned()));
    let state = pipelines.run_state(&key, &by_request).await.unwrap();
    let state = state.expect("the run is kept");
    assert_eq!(state.run.run_id, run.run_id);
    assert_eq!(state.writer, Some(writer));
    // The record proves that the run ended after its work had stopped. This server never held the run, so it says no
    // more than that (D6).
    assert_eq!(state.ended_by, Some(EndedBy::Run));
    assert_eq!(state.at_work, AtWork::Unknown);
    assert_eq!(state.flows[0].checkpoint_root, root);
    let roots = pipelines.roots(&key).await.unwrap();
    assert_eq!(roots.len(), 1);
    assert_eq!(
        (&roots[0].flow, &roots[0].run_id),
        (&"f".to_owned(), &run.run_id)
    );
    assert_eq!(
        (&roots[0].checkpoint_root, roots[0].sealed),
        (&root, Some(false))
    );
}

#[tokio::test]
async fn a_run_whose_server_was_replaced_fails_and_is_closed_by_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let (old, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&old, everything(&key), &recorder);
    recorder.began().await;
    let new = build(dir.path()).unwrap();
    let closed = runs(&new, &key).await;
    assert_eq!(closed[0].status, RunStatus::Failed);

    recorder.release(8);
    fails_with(running.await.unwrap(), "KRISHIV_PIPELINE_CATALOG_REPLACED");
    assert_eq!(recorder.take().len(), 1, "nothing is refreshed after it");
    assert_eq!(runs(&new, &key).await[0].status, RunStatus::Failed);
}

#[tokio::test]
async fn the_end_of_a_member_is_recorded_when_the_store_is_back() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    // At the first member's end, and at the last one's.
    for member in [1, 2] {
        let recorder = Arc::new(Recorder::gated());
        let running = spawn(&session, everything(&key), &recorder);
        for _ in 1..member {
            recorder.began().await;
            recorder.release(1);
        }
        recorder.began().await;
        faults(&session).set(0, false);
        recorder.release(2);
        running.await.unwrap().unwrap();
        assert!(!faults(&session).clear(), "one write failed");
        let run = &runs(&session, &key).await[0];
        assert_eq!(run.status, RunStatus::Succeeded);
        let ends: Vec<_> = run.members.iter().map(|member| member.status).collect();
        assert_eq!(ends, [RunStatus::Succeeded; 2]);
    }
}

#[tokio::test]
async fn a_run_that_cannot_record_its_end_fails_and_is_closed_later() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&session, everything(&key), &recorder);
    recorder.began().await;
    faults(&session).down();
    recorder.release(2);
    fails_with(running.await.unwrap(), UNAVAILABLE);
    assert_eq!(sorted(&recorder), [first("p"), first("q")]);

    // No start while the store is down, and none is left behind.
    let next = Arc::new(Recorder::default());
    let refused = start(&session, everything(&key), &next).await;
    fails_with(refused, UNAVAILABLE);
    assert!(next.take().is_empty());

    faults(&session).clear();
    start(&session, everything(&key), &next).await.unwrap();
    // The members were refreshed, which is recorded before anything else is.
    assert_eq!(sorted(&next), [again("p"), again("q")]);
    let runs = runs(&session, &key).await;
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].status, RunStatus::Succeeded);
    assert_eq!(runs[1].status, RunStatus::Failed);
    assert_eq!(runs[1].error_class.as_deref(), Some(UNAVAILABLE));
    let ends: Vec<_> = runs[1].members.iter().map(|member| member.status).collect();
    assert_eq!(ends, [RunStatus::Succeeded; 2]);
}

/// `q` reads `p`, which was refreshed by a run that could not record it: a run of `q` alone must know that it is behind.
#[tokio::test]
async fn a_member_whose_end_was_not_written_still_puts_its_readers_out_of_step() {
    // The run ends by itself, or its caller goes away during the second member.
    for dropped in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let session = build(dir.path()).unwrap();
        let mut both = request(dir.path(), "p", 0, "a");
        both.graph.members.push(mv("q", "SELECT k FROM p"));
        let key = both.key.clone();
        deploy(&session, both).await;
        let id = session.pipelines().status(&key).await.unwrap().pipeline_id;
        let store = &session.state.runtime.catalog_store;
        let behind = || store.pipelines(|catalog| catalog.out_of_step(&id).len());
        start(&session, everything(&key), &Arc::new(Recorder::default()))
            .await
            .unwrap();
        assert_eq!(behind(), 0);

        let recorder = Arc::new(Recorder::gated());
        let running = spawn(&session, everything(&key), &recorder);
        recorder.began().await;
        faults(&session).down();
        recorder.release(1);
        recorder.began().await;
        if dropped {
            running.abort();
            assert!(running.await.unwrap_err().is_cancelled());
        } else {
            recorder.release(1);
            fails_with(running.await.unwrap(), UNAVAILABLE);
        }
        assert_eq!(behind(), 0, "nothing could be written");

        faults(&session).clear();
        tokio::time::timeout(Duration::from_secs(60), async {
            while behind() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the refresh is recorded");
        let ends = runs(&session, &key).await[0].members.len();
        assert_eq!(ends, if dropped { 1 } else { 2 });
    }
}

/// A member is refreshed, and the server goes away before it could say so: the next server refreshes that member and its
/// readers with a run of another member.
#[tokio::test]
async fn what_an_abandoned_run_may_have_refreshed_is_refreshed_by_the_next_run() {
    // The store is down when the server ends, or another server takes over from one that still runs.
    for taken_over in [false, true] {
        // A run of everything, or of `p`, which `q` reads.
        for selected in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let old = build(dir.path()).unwrap();
            let mut graph = request(dir.path(), "p", 0, "a");
            graph.graph.members.push(mv("q", "SELECT k FROM p"));
            let more = mv("r", "SELECT k FROM range(3) AS t(k)");
            graph.graph.members.push(more);
            let key = graph.key.clone();
            deploy(&old, graph).await;
            let only = |name: &str| {
                let mut run = everything(&key);
                run.refresh_selection = vec![vec![name.to_owned()]];
                run
            };
            let done = Arc::new(Recorder::default());
            start(&old, everything(&key), &done).await.unwrap();

            let recorder = Arc::new(Recorder::gated());
            let asked = if selected {
                only("p")
            } else {
                everything(&key)
            };
            let running = spawn(&old, asked, &recorder);
            recorder.began().await;
            let new = if taken_over {
                let new = build(dir.path()).unwrap();
                recorder.release(8);
                fails_with(running.await.unwrap(), "KRISHIV_PIPELINE_CATALOG_REPLACED");
                new
            } else {
                faults(&old).down();
                recorder.release(1);
                recorder.began().await;
                running.abort();
                assert!(running.await.unwrap_err().is_cancelled());
                drop(old);
                build(dir.path()).unwrap()
            };
            assert_eq!(runs(&new, &key).await[0].status, RunStatus::Failed);

            let next = Arc::new(Recorder::default());
            start(&new, only("r"), &next).await.unwrap();
            assert_eq!(sorted(&next), [again("p"), again("q"), again("r")]);
            // Once only.
            start(&new, only("r"), &next).await.unwrap();
            assert_eq!(sorted(&next), [again("r")]);
        }
    }
}

/// The names a run was asked for are those of the version it was queued at. A deploy in between can give the same name
/// to another kind of dataset.
#[tokio::test]
async fn an_abandoned_run_queued_before_a_deploy_counts_for_the_datasets_of_its_version() {
    let dir = tempfile::tempdir().unwrap();
    let old = build(dir.path()).unwrap();
    let mut graph = request(dir.path(), "p", 0, "a");
    let more = [
        mv("q", "SELECT k FROM p"),
        mv("r", "SELECT k FROM range(3) AS t(k)"),
    ];
    graph.graph.members = vec![view("p", "SELECT k FROM range(9) AS t(k)")];
    graph.graph.members.extend(more.clone());
    let key = graph.key.clone();
    deploy(&old, graph).await;
    let only = |name: &str| {
        let mut run = everything(&key);
        run.refresh_selection = vec![vec![name.to_owned()]];
        run
    };

    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&old, everything(&key), &recorder);
    recorder.began().await;
    let second = Arc::new(Recorder::gated());
    let queued = spawn(&old, only("p"), &second);
    let locks = &old.state.runtime.pipeline_runs;
    tokio::time::timeout(Duration::from_secs(60), async {
        while locks.waiters().values().sum::<usize>() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the second run is queued");
    let mut graph = request(dir.path(), "p", 0, "b");
    graph.graph.members.extend(more);
    deploy(&old, graph).await;
    recorder.release(8);
    running.await.unwrap().unwrap();

    second.began().await;
    assert_eq!(second.take()[0].0, "p");
    let new = build(dir.path()).unwrap();
    second.release(8);
    fails_with(queued.await.unwrap(), "KRISHIV_PIPELINE_CATALOG_REPLACED");

    let next = Arc::new(Recorder::default());
    start(&new, only("r"), &next).await.unwrap();
    let names: Vec<_> = sorted(&next).into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["p", "q", "r"]);
}

#[tokio::test]
async fn a_run_dropped_while_the_store_is_down_is_cancelled_later() {
    let dir = tempfile::tempdir().unwrap();
    let (session, key) = served(dir.path()).await;
    let recorder = Arc::new(Recorder::gated());
    let running = spawn(&session, everything(&key), &recorder);
    recorder.began().await;
    faults(&session).down();
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    assert_eq!(runs(&session, &key).await[0].status, RunStatus::Running);
    faults(&session).clear();
    // Without another change.
    tokio::time::timeout(Duration::from_secs(60), async {
        while runs(&session, &key).await[0].status != RunStatus::Cancelled {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the cancel is tried again");
}

#[tokio::test]
async fn a_request_whose_run_was_dropped_is_still_refused_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let session = build(dir).unwrap();
    session
        .sql("SET krishiv.pipeline.historyRetention=1")
        .await
        .unwrap();
    let writer = |token, request_id: &str| {
        Some(RunWriter {
            token,
            scope: CHOSEN.to_owned(),
            request_id: request_id.to_owned(),
        })
    };
    let mut asked = request(dir, "p", 0, "a");
    asked.writer = writer(1, "q1");
    deploy(&session, asked.clone()).await;
    let recorder = Arc::new(Recorder::default());
    let run = |token, request_id: &str| {
        let mut run = everything(&asked.key);
        run.writer = writer(token, request_id);
        run
    };
    start(&session, run(1, "q1"), &recorder).await.unwrap();
    start(&session, run(2, "q2"), &recorder).await.unwrap();
    assert_eq!(runs(&session, &asked.key).await.len(), 1);

    let session = build(dir).unwrap();
    let expired = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_EXPIRED";
    fails_with(start(&session, run(1, "q1"), &recorder).await, expired);
    let mut late = request(dir, "p", 5, "late");
    late.writer = writer(1, "q1");
    fails_with(session.pipelines().deploy(late).await, expired);
    let status = session.pipelines().status(&asked.key).await.unwrap();
    assert_eq!(status.version, 1);
    assert_eq!(runs(&session, &asked.key).await.len(), 1);
}

fn write_marker(dir: &Path, content: &[u8]) {
    std::fs::create_dir_all(dir.join("p")).unwrap();
    std::fs::write(dir.join("p/_krishiv_pipeline"), content).unwrap();
}

fn read_marker(dir: &Path) -> Vec<u8> {
    std::fs::read(dir.join("p/_krishiv_pipeline")).unwrap()
}

#[tokio::test]
async fn the_storage_of_a_lost_pipeline_of_this_catalog_is_adopted_on_request() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let session = build(dir).unwrap();
    let store = &session.state.runtime.catalog_store;
    let catalog = store.pipeline_catalog_id().unwrap().to_owned();
    write_marker(dir, &marker::content(&catalog, "lost"));

    let mut asked = request(dir, "p", 0, "a");
    let refused = session.pipelines().deploy(asked.clone()).await;
    fails_with(refused, NOT_EMPTY);
    asked.adopt = true;
    let id = deploy(&session, asked.clone()).await.pipeline_id.unwrap();
    // The run takes it over also after a restart.
    let session = build(dir).unwrap();
    let recorder = Arc::new(Recorder::default());
    start(&session, everything(&asked.key), &recorder)
        .await
        .unwrap();
    assert_eq!(read_marker(dir), marker::content(&catalog, &id));
}

#[tokio::test]
async fn a_first_start_finds_its_own_marker_and_no_other() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let session = build(dir).unwrap();
    let store = &session.state.runtime.catalog_store;
    let catalog = store.pipeline_catalog_id().unwrap();
    let mut asked = request(dir, "p", 0, "a");
    asked.writer = Some(RunWriter {
        token: 1,
        scope: CHOSEN.to_owned(),
        request_id: "q1".to_owned(),
    });
    write_marker(dir, &marker::content(catalog, "another"));
    let refused = session.pipelines().deploy(asked.clone()).await;
    fails_with(refused, NOT_EMPTY);

    let own = marker::content(catalog, CHOSEN);
    write_marker(dir, &own);
    let plan = deploy(&session, asked.clone()).await;
    assert_eq!(plan.pipeline_id.as_deref(), Some(CHOSEN));
    let recorder = Arc::new(Recorder::default());
    start(&session, everything(&asked.key), &recorder)
        .await
        .unwrap();
    assert_eq!(read_marker(dir), own);
}

#[tokio::test]
async fn a_marker_of_another_catalog_is_refused_even_when_adopting() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let session = build(dir).unwrap();
    // A catalog in memory is named by its process, which may be this one.
    let process = session.state.runtime.pipeline_runs.instance();
    for content in [
        marker::content("another", CHOSEN),
        marker::content(process, CHOSEN),
        CHOSEN.into(),
    ] {
        write_marker(dir, &content);
        let mut asked = request(dir, "p", 0, "a");
        asked.adopt = true;
        fails_with(session.pipelines().deploy(asked).await, NOT_EMPTY);
        assert_eq!(read_marker(dir), content);
    }
}
