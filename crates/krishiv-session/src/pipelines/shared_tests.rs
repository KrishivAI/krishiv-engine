// SPDX-License-Identifier: Apache-2.0
//! The pipeline of `tests/fixtures/pipelines/shared`, which every surface's test loads, through the Rust API.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use krishiv_plan::analyzer::{PrincipalKind, Privilege};

use super::deploy::Point;
use super::deploy::tests::{Fixture, overtaken};
use super::{
    DeployPlan, Effect, FirstSent, LifecycleState, PipelineKey, PipelineRun, RunRequest, RunStatus,
    RunTrigger, RunWriter,
};
use crate::pipeline_graph::{
    NameScope, PipelineGraphBuilder, PipelineSpec, PipelineStart, RunSelection, register_sql,
};

/// Copies the shared pipeline next to the test's tables, with a storage of its own.
async fn shared(f: &Fixture) -> (PathBuf, String) {
    f.sql("CREATE TABLE shared_src (k INT, v STRING) USING parquet")
        .await;
    f.sql("INSERT INTO shared_src VALUES (1, 'a'), (1, 'b'), (2, 'c')")
        .await;
    let from = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/pipelines/shared");
    let to = f.dir.path().join("project");
    std::fs::create_dir_all(to.join("transformations")).unwrap();
    for file in ["01_events.sql", "02_views.sql"] {
        let file = Path::new("transformations").join(file);
        std::fs::copy(from.join(&file), to.join(&file)).unwrap();
    }
    let storage = f.storage("shared");
    let spec = std::fs::read_to_string(from.join("spark-pipeline.yml")).unwrap();
    let written = spec.replace("file:///replaced/by/the/test", &storage);
    assert_ne!(spec, written);
    std::fs::write(to.join("spark-pipeline.yml"), written).unwrap();
    (to, storage)
}

fn start(f: &Fixture, folder: &Path, dry: bool) -> PipelineStart {
    start_of(f, folder, |_| RunSelection::Refresh, dry)
}

fn start_of(
    f: &Fixture,
    folder: &Path,
    selection: impl Fn(&NameScope) -> RunSelection,
    dry: bool,
) -> PipelineStart {
    // Found from a folder below the specification, as a client started there finds it.
    let path = PipelineSpec::find(&folder.join("transformations")).unwrap();
    let spec = PipelineSpec::load(&path).unwrap();
    let catalog = f.session.catalog();
    let scope = NameScope {
        catalog: catalog.current_catalog(),
        database: catalog.current_database(),
    };
    let selection = selection(&scope);
    let mut graph = spec.graph(scope);
    for file in spec.files().unwrap() {
        file.register(&mut graph, &f.session.parser_options())
            .unwrap();
    }
    let graph = graph.finish().unwrap();
    PipelineStart::new(&graph, spec.storage, selection, dry)
        .unwrap()
        .by_hand()
        .named(Some(spec.name))
}

fn names(plan: &DeployPlan) -> Vec<&str> {
    let mut names: Vec<_> = plan
        .members
        .iter()
        .map(|m| m.name.last().unwrap().as_str())
        .collect();
    names.sort_unstable();
    names
}

const MEMBERS: [&str; 4] = [
    "shared_counts",
    "shared_events",
    "shared_keyed",
    "shared_total",
];

#[tokio::test]
async fn a_dry_run_of_the_shared_pipeline_writes_nothing() {
    let f = Fixture::new().await;
    let (folder, storage) = shared(&f).await;
    let before = f.files();
    let mut events = Vec::new();
    let (plan, run) = start(&f, &folder, true)
        .run(&f.session, &mut |event| events.push(event))
        .await
        .unwrap();
    assert_eq!(names(&plan), MEMBERS);
    assert!(run.is_none() && events.is_empty());
    assert_eq!(plan.version, None);
    assert_eq!(f.files(), before);
    let pipelines = f.session.pipelines();
    assert!(pipelines.list().await.unwrap().is_empty());
    let missing = pipelines.status(&PipelineKey::Storage(storage)).await;
    let missing = missing.unwrap_err().to_string();
    assert!(missing.contains("KRISHIV_PIPELINE_NOT_FOUND"), "{missing}");
}

#[tokio::test]
async fn the_shared_pipeline_is_deployed_and_found_by_storage_name_and_id() {
    let f = Fixture::new().await;
    let (folder, storage) = shared(&f).await;
    // The deployment is recorded before the run starts, whatever the run ends with.
    let _ended = start(&f, &folder, false).run(&f.session, &mut |_| {}).await;
    let pipelines = f.session.pipelines();
    let status = pipelines
        .status(&PipelineKey::Storage(storage))
        .await
        .unwrap();
    assert_eq!(status.name, "shared");
    assert_eq!(status.members, MEMBERS.len());
    for key in [
        PipelineKey::Name("shared".to_owned()),
        PipelineKey::Id(status.pipeline_id.clone()),
    ] {
        let same = pipelines.status(&key).await.unwrap();
        assert_eq!(same.pipeline_id, status.pipeline_id);
        assert_eq!(same.graph_fingerprint, status.graph_fingerprint);
    }
    assert_eq!(pipelines.list().await.unwrap().len(), 1);

    let (again, _) = start(&f, &folder, true)
        .run(&f.session, &mut |_| {})
        .await
        .unwrap();
    assert_eq!(again.pipeline_id.as_ref(), Some(&status.pipeline_id));
    let unchanged = again.members.iter().all(|m| m.effect != Effect::Full);
    assert!(unchanged, "{again:?}");
}

/// The members a plan marks as updated only because they read a selected one.
fn downstream(plan: &DeployPlan) -> Vec<&str> {
    let mut names: Vec<_> = plan
        .members
        .iter()
        .filter(|m| m.downstream)
        .map(|m| m.name.last().unwrap().as_str())
        .collect();
    names.sort_unstable();
    names
}

fn selecting(f: &Fixture, folder: &Path, name: &str, dry: bool) -> PipelineStart {
    let parser = f.session.parser_options();
    start_of(
        f,
        folder,
        |scope| RunSelection::new(false, &[name.to_owned()], &[], scope, &parser).unwrap(),
        dry,
    )
}

#[tokio::test]
async fn a_selection_marks_the_datasets_it_adds_downstream() {
    let f = Fixture::new().await;
    let (folder, _) = shared(&f).await;
    let (whole, _) = start(&f, &folder, true)
        .run(&f.session, &mut |_| {})
        .await
        .unwrap();
    assert!(downstream(&whole).is_empty(), "{whole:?}");
    // The temporary view between them is nothing a run updates, so it is not marked.
    for (selected, added) in [
        ("shared_total", &[][..]),
        ("shared_counts", &["shared_total"]),
        ("shared_events", &["shared_counts", "shared_total"]),
    ] {
        let (plan, _) = selecting(&f, &folder, selected, true)
            .run(&f.session, &mut |_| {})
            .await
            .unwrap();
        assert_eq!(downstream(&plan), added, "{selected}");
        assert_eq!(names(&plan), MEMBERS, "{selected}");
    }
}

#[tokio::test]
async fn an_unknown_selection_is_refused_before_anything_is_written() {
    let f = Fixture::new().await;
    let (folder, _) = shared(&f).await;
    let before = f.files();
    for dry in [true, false] {
        let refused = selecting(&f, &folder, "nowhere", dry)
            .run(&f.session, &mut |_| {})
            .await;
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("nowhere"), "{refused}");
    }
    assert_eq!(f.files(), before);
    assert!(f.session.pipelines().list().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_stopped_pipeline_runs_again_only_after_resume() {
    let f = Fixture::new().await;
    let (folder, storage) = shared(&f).await;
    let _ended = start(&f, &folder, false).run(&f.session, &mut |_| {}).await;
    let pipelines = f.session.pipelines();
    let key = PipelineKey::Storage(storage);
    pipelines.stop(&key).await.unwrap();
    let refused = start(&f, &folder, false)
        .run(&f.session, &mut |_| {})
        .await
        .unwrap_err()
        .to_string();
    assert!(refused.contains("KRISHIV_PIPELINE_PAUSED"), "{refused}");
    pipelines.resume(&key).await.unwrap();
    if let Err(ended) = start(&f, &folder, false).run(&f.session, &mut |_| {}).await {
        let ended = ended.to_string();
        assert!(!ended.contains("KRISHIV_PIPELINE_PAUSED"), "{ended}");
    }
}

#[tokio::test]
async fn a_started_run_is_recorded_under_the_id_the_call_returns() {
    let f = Fixture::new().await;
    let (folder, storage) = shared(&f).await;
    let _ended = start(&f, &folder, false).run(&f.session, &mut |_| {}).await;
    let pipelines = f.session.pipelines();
    let key = PipelineKey::Storage(storage);
    let request = || RunRequest::new(key.clone(), RunTrigger::Manual);

    let id = pipelines.start(request()).await.unwrap();
    let ended = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let runs = pipelines.runs(&key, 10).await.unwrap();
            let run = runs.into_iter().find(|run| run.run_id == id).unwrap();
            if run.ended_at.is_some() {
                break run;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(ended.trigger, RunTrigger::Manual);

    pipelines.stop(&key).await.unwrap();
    let refused = pipelines.start(request()).await.unwrap_err().to_string();
    assert!(refused.contains("KRISHIV_PIPELINE_PAUSED"), "{refused}");
    let unknown = RunRequest::new(PipelineKey::Name("nothing".to_owned()), RunTrigger::Manual);
    let refused = pipelines.start(unknown).await.unwrap_err().to_string();
    assert!(refused.contains("KRISHIV_PIPELINE_NOT_FOUND"), "{refused}");
}

#[tokio::test]
async fn the_datasets_a_client_names_are_checked_and_kept_as_written() {
    let f = Fixture::new().await;
    let pipelines = f.session.pipelines();
    let request = || RunRequest::new(PipelineKey::Name("shared".into()), RunTrigger::Manual);
    let own = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();

    let run = pipelines
        .select(request(), false, &own(&["events"]), &own(&["`a.b`.c"]))
        .unwrap();
    assert_eq!(run.refresh_selection, [own(&["events"])]);
    assert_eq!(run.full_refresh_selection, [own(&["a.b", "c"])]);
    assert!(!run.full_refresh_all);

    for (all, refresh, full) in [
        (true, own(&["events"]), own(&[])),
        (true, own(&[]), own(&["events"])),
        (false, own(&["events"]), own(&["events"])),
    ] {
        let e = pipelines
            .select(request(), all, &refresh, &full)
            .unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_PIPELINE_SELECTION_INVALID");
    }
    assert!(
        pipelines
            .select(request(), false, &own(&["a..b"]), &[])
            .is_err()
    );
}

#[tokio::test]
async fn a_pipeline_of_someone_else_is_not_found() {
    let f = Fixture::new().await;
    let (folder, storage) = shared(&f).await;
    let _ended = start(&f, &folder, false).run(&f.session, &mut |_| {}).await;
    let id = f.session.pipelines().list().await.unwrap()[0]
        .pipeline_id
        .clone();
    let user = f.as_user("ann", &[("System", Privilege::Manage)]);
    let pipelines = user.pipelines();
    assert!(pipelines.list().await.unwrap().is_empty());
    for key in [
        PipelineKey::Storage(storage),
        PipelineKey::Name("shared".to_owned()),
        PipelineKey::Id(id),
    ] {
        let hidden = pipelines.status(&key).await.unwrap_err().to_string();
        assert!(hidden.contains("KRISHIV_PIPELINE_NOT_FOUND"), "{hidden}");
    }
}

const CHOSEN: &str = "0b9f1c52-7d3e-4a86-9c11-5e2f60718293";
const OTHER: &str = "1c8e2d63-8e4f-4b97-8d22-6f3071829304";

/// A start of a pipeline of one view, `name`, by the writer of `scope` in the request `request_id`.
fn by_writer(f: &Fixture, name: &str, scope: &str, request_id: &str) -> PipelineStart {
    by_writer_of(f, name, "SELECT k FROM src", (1, scope, request_id))
}

/// Like [`by_writer`], with the view's `query` and the writer's token, scope and request id.
fn by_writer_of(f: &Fixture, name: &str, query: &str, writer: (u64, &str, &str)) -> PipelineStart {
    by_writer_with(f, name, query, writer, BTreeMap::new())
}

/// Like [`by_writer_of`], with the graph's configuration.
fn by_writer_with(
    f: &Fixture,
    name: &str,
    query: &str,
    (token, scope, request_id): (u64, &str, &str),
    conf: BTreeMap<String, String>,
) -> PipelineStart {
    let writer = RunWriter::from_parts(
        Some(token),
        Some(scope.to_owned()),
        Some(request_id.to_owned()),
    );
    unwritten(f, name, query, conf, false).written_by(writer.unwrap())
}

/// A start of a pipeline of one view, `name`, before it has a writer.
fn unwritten(
    f: &Fixture,
    name: &str,
    query: &str,
    conf: BTreeMap<String, String>,
    dry: bool,
) -> PipelineStart {
    let catalog = f.session.catalog();
    let scope_of_names = NameScope {
        catalog: catalog.current_catalog(),
        database: catalog.current_database(),
    };
    let mut graph = PipelineGraphBuilder::new(scope_of_names, conf);
    let text = format!("CREATE MATERIALIZED VIEW {name} AS {query};");
    register_sql(&mut graph, "f.sql", &text, &f.session.parser_options()).unwrap();
    let graph = graph.finish().unwrap();
    PipelineStart::new(&graph, f.storage(name), RunSelection::Refresh, dry).unwrap()
}

/// The run someone names for the user must be the one the writer names; then the run's record says so.
#[tokio::test]
async fn a_named_start_must_be_the_writers_and_is_recorded() {
    let f = Fixture::new().await;
    let writer = |id: &str| {
        let scope = Some(CHOSEN.to_owned());
        RunWriter::from_parts(Some(1), scope, Some(id.to_owned())).unwrap()
    };
    let new = |dry| unwritten(&f, "a", "SELECT k FROM src", BTreeMap::new(), dry);
    for (writer, dry) in [(writer("q1"), false), (None, false), (writer("q1"), true)] {
        let error = new(dry).written_by_named(writer, "q2").unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_MISMATCH"
        );
    }
    new(true).written_by_named(writer("q1"), "q1").unwrap();

    let names = || {
        let store = &f.session.state.runtime.catalog_store;
        store.pipelines(|catalog| {
            let runs = catalog.runs_of(CHOSEN).iter();
            runs.map(|r| r.catalog_name().map(str::to_owned))
                .collect::<Vec<_>>()
        })
    };
    started(&f, new(false).written_by(writer("q1"))).await;
    assert_eq!(names(), [None]);
    // The same request again is the same run, which nobody vouched for when it started.
    let again = new(false).written_by_named(writer("q1"), "q1").unwrap();
    started(&f, again).await;
    assert_eq!(names(), [None]);
    let start = new(false).written_by_named(writer("q2"), "q2").unwrap();
    started(&f, start).await;
    assert_eq!(names(), [None, Some("q2".to_owned())]);
}

async fn started(f: &Fixture, start: PipelineStart) -> (DeployPlan, PipelineRun) {
    let (plan, run) = Box::pin(start.run(&f.session, &mut |_| {})).await.unwrap();
    (plan, run.unwrap())
}

async fn refused(f: &Fixture, start: PipelineStart, class: &str) {
    let error = Box::pin(start.run(&f.session, &mut |_| {})).await;
    let error = error.unwrap_err();
    assert_eq!(error.error_class().name(), class, "{error}");
}

#[tokio::test]
async fn a_first_start_takes_the_writers_scope_as_the_pipelines_id() {
    let f = Fixture::new().await;
    let (plan, run) = started(&f, by_writer(&f, "a", CHOSEN, "q1")).await;
    assert_eq!(plan.pipeline_id.as_deref(), Some(CHOSEN));
    assert_eq!(plan.version, Some(1));
    let pipelines = f.session.pipelines();
    let key = PipelineKey::Storage(f.storage("a"));
    assert_eq!(pipelines.status(&key).await.unwrap().pipeline_id, CHOSEN);
    for table in ["pipelines", "pipeline_runs"] {
        let text = format!("SELECT 1 FROM system.{table} WHERE pipeline_id = '{CHOSEN}'");
        let rows = f.session.sql(&text).await.unwrap().collect().await.unwrap();
        let rows: usize = rows.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(rows, 1, "{table}");
    }

    // The answer was lost: the same request gets the first run.
    let (_, repeat) = started(&f, by_writer(&f, "a", CHOSEN, "q1")).await;
    assert_eq!(repeat.run_id, run.run_id);
    assert_eq!(pipelines.runs(&key, 10).await.unwrap().len(), 1);
    // The next start names the id the pipeline has now.
    let (_, next) = started(&f, by_writer(&f, "a", CHOSEN, "q2")).await;
    assert_ne!(next.run_id, run.run_id);
}

#[tokio::test]
async fn a_scope_that_cannot_be_the_id_is_refused_and_deploys_nothing() {
    let f = Fixture::new().await;
    let unusable = "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_NOT_USABLE";
    refused(&f, by_writer(&f, "a", "p", "q1"), unusable).await;
    assert!(f.session.pipelines().list().await.unwrap().is_empty());
    started(&f, by_writer(&f, "a", CHOSEN, "q1")).await;
    let before = f.files();
    // The id of another pipeline, for a new one; then another id, for a pipeline that has one.
    refused(&f, by_writer(&f, "b", CHOSEN, "q2"), unusable).await;
    let mismatch = "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_MISMATCH";
    refused(&f, by_writer(&f, "a", OTHER, "q3"), mismatch).await;
    assert_eq!(f.session.pipelines().list().await.unwrap().len(), 1);
    assert_eq!(f.files(), before);
}

#[tokio::test]
async fn a_first_start_overtaken_by_its_repeat_joins_that_run() {
    for at in [Point::AfterSnapshot, Point::BeforeWrite] {
        let f = Fixture::new().await;
        let ((plan, held), (_, first)) = overtaken(
            at,
            Box::pin(started(&f, by_writer(&f, "a", CHOSEN, "q1"))),
            Box::pin(started(&f, by_writer(&f, "a", CHOSEN, "q1"))),
        )
        .await;
        assert_eq!(plan.pipeline_id.as_deref(), Some(CHOSEN));
        assert_eq!(held.run_id, first.run_id);
        let key = PipelineKey::Storage(f.storage("a"));
        let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
        assert_eq!(runs.len(), 1);
    }
}

#[tokio::test]
async fn a_late_copy_of_a_request_does_not_replace_a_newer_deployment() {
    const OLD: &str = "SELECT k FROM src";
    const NEW: &str = "SELECT k, k + 1 AS next FROM src";
    for at in [Point::AfterSnapshot, Point::BeforeWrite] {
        let f = Fixture::new().await;
        let (held, (first, newer)) = overtaken(
            at,
            Box::pin(started(&f, by_writer_of(&f, "a", OLD, (1, CHOSEN, "q1")))),
            async {
                let first = by_writer_of(&f, "a", OLD, (1, CHOSEN, "q1"));
                let first = Box::pin(started(&f, first)).await;
                let newer = by_writer_of(&f, "a", NEW, (2, CHOSEN, "q2"));
                (first, Box::pin(started(&f, newer)).await)
            },
        )
        .await;
        assert_eq!((first.0.version, newer.0.version), (Some(1), Some(2)));
        assert_eq!(held.0.version, Some(1));
        assert_eq!(held.1.run_id, first.1.run_id);
        let key = PipelineKey::Storage(f.storage("a"));
        let status = f.session.pipelines().status(&key).await.unwrap();
        assert_eq!(status.version, 2, "the newer graph stays");
        let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
        assert_eq!(runs.len(), 2);
    }
}

#[tokio::test]
async fn a_request_id_of_another_token_deploys_nothing() {
    let f = Fixture::new().await;
    started(&f, by_writer(&f, "a", CHOSEN, "q1")).await;
    let other = by_writer_of(&f, "a", "SELECT k + 1 AS k FROM src", (2, CHOSEN, "q1"));
    let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_IN_USE";
    refused(&f, other, class).await;
    let key = PipelineKey::Storage(f.storage("a"));
    let status = f.session.pipelines().status(&key).await.unwrap();
    assert_eq!(status.version, 1);
}

/// A run of everything at the storage `a`, without a graph, by the writer `token` in the request `request_id`.
fn run_by_writer(f: &Fixture, token: u64, request_id: &str) -> RunRequest {
    let mut run = RunRequest::new(PipelineKey::Storage(f.storage("a")), RunTrigger::Manual);
    run.writer = RunWriter::from_parts(
        Some(token),
        Some(CHOSEN.to_owned()),
        Some(request_id.to_owned()),
    )
    .unwrap();
    run
}

/// The id of the run `run` asked for, once it ended: as failed, because a run here refreshes no Iceberg table.
async fn ran(f: &Fixture, run: RunRequest) -> String {
    let (pipelines, key) = (f.session.pipelines(), run.key.clone());
    let failed = Box::pin(pipelines.run(run, &mut |_| {})).await.unwrap_err();
    assert_eq!(failed.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    let newest = pipelines.runs(&key, 1).await.unwrap().remove(0);
    assert_eq!(newest.status, RunStatus::Failed);
    newest.run_id
}

async fn version(f: &Fixture) -> u64 {
    let key = PipelineKey::Storage(f.storage("a"));
    f.session.pipelines().status(&key).await.unwrap().version
}

async fn run_count(f: &Fixture) -> usize {
    let key = PipelineKey::Storage(f.storage("a"));
    f.session.pipelines().runs(&key, 10).await.unwrap().len()
}

const GRAPH_1: &str = "SELECT k FROM src";
const GRAPH_2: &str = "SELECT k + 1 AS k FROM src";
const GRAPH_3: &str = "SELECT k + 2 AS k FROM src";

/// The start without a graph records no deploy, so only its run says that the request was used.
#[tokio::test]
async fn a_graph_overtaken_by_a_run_of_its_request_is_not_deployed() {
    for at in [Point::AfterSnapshot, Point::BeforeWrite] {
        for (query, token) in [(GRAPH_1, 1), (GRAPH_2, 1), (GRAPH_1, 2), (GRAPH_2, 2)] {
            // An unchanged graph writes no version, so it never comes to this point.
            if query == GRAPH_1 && at == Point::BeforeWrite {
                continue;
            }
            let f = Fixture::new().await;
            started(&f, by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q1"))).await;
            let pipelines = f.session.pipelines();
            let other = async {
                pipelines
                    .start(run_by_writer(&f, token, "q2"))
                    .await
                    .unwrap()
            };
            let held = by_writer_of(&f, "a", query, (1, CHOSEN, "q2"));
            if token == 1 {
                let held = Box::pin(started(&f, held));
                let ((plan, run), id) = overtaken(at, held, Box::pin(other)).await;
                assert_eq!(run.run_id, id);
                assert_eq!(plan.version, Some(1));
            } else {
                let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_IN_USE";
                let held = Box::pin(refused(&f, held, class));
                overtaken(at, held, Box::pin(other)).await;
            }
            assert_eq!(version(&f).await, 1, "{query} of token {token}");
            assert_eq!(run_count(&f).await, 2);
        }
    }
}

#[tokio::test]
async fn a_deploy_id_that_looks_like_a_request_is_not_one() {
    let f = Fixture::new().await;
    let id = ("krishiv.pipelines.deployId", "request:q1");
    let conf = BTreeMap::from([(id.0.to_owned(), id.1.to_owned())]);
    started(
        &f,
        by_writer_with(&f, "a", GRAPH_1, (1, CHOSEN, "q0"), conf),
    )
    .await;
    let (plan, _) = started(&f, by_writer_of(&f, "a", GRAPH_2, (1, CHOSEN, "q1"))).await;
    assert_eq!(plan.version, Some(2), "the graph of q1 is deployed");
}

#[tokio::test]
async fn a_start_refused_its_run_never_runs_the_graph_that_replaced_its_own() {
    let paused = "KRISHIV_PIPELINE_PAUSED";
    for replaced in [false, true] {
        let f = Fixture::new().await;
        started(&f, by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q0"))).await;
        let key = PipelineKey::Storage(f.storage("a"));
        let pipelines = f.session.pipelines();
        pipelines.pause(&key).await.unwrap();
        let start = || by_writer_of(&f, "a", GRAPH_2, (1, CHOSEN, "q1"));
        refused(&f, start(), paused).await;
        assert_eq!(version(&f).await, 2, "deployed, not run");
        if replaced {
            let newer = by_writer_of(&f, "a", GRAPH_3, (1, CHOSEN, "q2"));
            refused(&f, newer, paused).await;
            assert_eq!(version(&f).await, 3);
        }
        pipelines.resume(&key).await.unwrap();
        if replaced {
            refused(&f, start(), "KRISHIV_PIPELINE_CONCURRENT_DEPLOY").await;
            assert_eq!((version(&f).await, run_count(&f).await), (3, 1));
        } else {
            let (plan, _) = started(&f, start()).await;
            assert_eq!((plan.version, version(&f).await), (Some(2), 2));
            assert_eq!(run_count(&f).await, 2);
        }
    }
}

#[tokio::test]
async fn a_request_whose_run_left_the_history_is_refused() {
    let f = Fixture::new().await;
    f.sql("SET krishiv.pipeline.historyRetention=1").await;
    let first = || by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q1"));
    started(&f, first()).await;
    started(&f, by_writer_of(&f, "a", GRAPH_2, (2, CHOSEN, "q2"))).await;
    assert_eq!(run_count(&f).await, 1);
    let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_EXPIRED";
    refused(&f, first(), class).await;
    let again = f
        .session
        .pipelines()
        .start(run_by_writer(&f, 1, "q1"))
        .await;
    assert_eq!(again.unwrap_err().error_class().name(), class);
    assert_eq!((version(&f).await, run_count(&f).await), (2, 1));
}

/// A paused pipeline takes a start's graph and refuses its run; then `replaced` by another graph, and resumed.
async fn paused_start(f: &Fixture, start: PipelineStart, replaced: bool) {
    let paused = "KRISHIV_PIPELINE_PAUSED";
    started(f, by_writer_of(f, "a", GRAPH_1, (1, CHOSEN, "q0"))).await;
    let key = PipelineKey::Storage(f.storage("a"));
    f.session.pipelines().pause(&key).await.unwrap();
    refused(f, start, paused).await;
    assert_eq!(version(f).await, 2, "deployed, not run");
    if replaced {
        let newer = by_writer_of(f, "a", GRAPH_3, (1, CHOSEN, "q2"));
        refused(f, newer, paused).await;
        assert_eq!(version(f).await, 3);
    }
    f.session.pipelines().resume(&key).await.unwrap();
}

/// The deploy of a repeated start and its run are two steps, and another deploy may come between them.
#[tokio::test]
async fn a_request_is_not_queued_for_the_graph_that_replaced_its_own() {
    let f = Fixture::new().await;
    let start = by_writer_of(&f, "a", GRAPH_2, (1, CHOSEN, "q1"));
    paused_start(&f, start, true).await;
    let queued = f
        .session
        .pipelines()
        .start(run_by_writer(&f, 1, "q1"))
        .await;
    assert_eq!(
        queued.unwrap_err().error_class().name(),
        "KRISHIV_PIPELINE_CONCURRENT_DEPLOY"
    );
    assert_eq!(run_count(&f).await, 1);
}

/// The first run of a new owner accepts the transfer, a refused one does not.
#[tokio::test]
async fn a_refused_start_does_not_accept_a_transfer() {
    let f = Fixture::new().await;
    let start = by_writer_of(&f, "a", GRAPH_2, (1, CHOSEN, "q1"));
    paused_start(&f, start, true).await;
    let key = PipelineKey::Id(CHOSEN.to_owned());
    let pipelines = f.session.pipelines();
    pipelines
        .transfer(&key, PrincipalKind::User, "heir")
        .await
        .unwrap();

    let heir = f.as_user("heir", &[]);
    let mut run = run_by_writer(&f, 1, "q1");
    run.key = key.clone();
    let refused = heir.pipelines().start(run).await.unwrap_err();
    assert_eq!(
        refused.error_class().name(),
        "KRISHIV_PIPELINE_CONCURRENT_DEPLOY"
    );
    let status = heir.pipelines().status(&key).await.unwrap();
    assert!(status.awaiting_owner);
    assert_eq!(status.state, LifecycleState::Stopped);
}

#[tokio::test]
async fn a_start_without_a_run_is_remembered_after_its_version_is_gone() {
    let f = Fixture::new().await;
    f.sql("SET krishiv.pipeline.deploymentRetention=1").await;
    let start = || by_writer_of(&f, "a", GRAPH_2, (1, CHOSEN, "q1"));
    paused_start(&f, start(), true).await;
    let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_EXPIRED";
    refused(&f, start(), class).await;
    assert_eq!((version(&f).await, run_count(&f).await), (3, 1));
}

#[tokio::test]
async fn a_start_without_a_run_holds_its_request_for_its_token() {
    let f = Fixture::new().await;
    let start = |query, token, deploy_id: &str| {
        let conf = (
            "krishiv.pipelines.deployId".to_owned(),
            deploy_id.to_owned(),
        );
        by_writer_with(&f, "a", query, (token, CHOSEN, "q1"), [conf].into())
    };
    paused_start(&f, start(GRAPH_2, 1, "d1"), false).await;
    let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_IN_USE";
    refused(&f, start(GRAPH_3, 2, "d2"), class).await;
    assert_eq!((version(&f).await, run_count(&f).await), (2, 1));
    let (plan, _) = started(&f, start(GRAPH_2, 1, "d1")).await;
    assert_eq!((plan.version, run_count(&f).await), (Some(2), 2));
}

/// Drops as many later requests as the catalog remembers, so that it forgets the ones dropped before.
fn forget_dropped(f: &Fixture) {
    let later = (0..1_000).map(|index| {
        let writer = RunWriter::from_parts(
            Some(1),
            Some(CHOSEN.to_owned()),
            Some(format!("later{index}")),
        );
        writer.unwrap().unwrap()
    });
    let store = &f.session.state.runtime.catalog_store;
    store.change_pipelines(|catalog| catalog.drop_starts(CHOSEN, later));
}

#[tokio::test]
async fn a_start_whose_first_send_joined_a_run_is_refused_once_forgotten() {
    let f = Fixture::new().await;
    f.sql("SET krishiv.pipeline.historyRetention=1").await;
    started(&f, by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q0"))).await;
    let run_id = ran(&f, run_by_writer(&f, 1, "q1")).await;
    let held = FirstSent::default();
    let start = || by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q1")).sent_again(&held);
    assert_eq!(started(&f, start()).await.1.run_id, run_id);

    started(&f, by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q2"))).await;
    forget_dropped(&f);
    let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_EXPIRED";
    refused(&f, start(), class).await;
}

/// The look-up of a request, its deploy and its run are separate steps: each asks again.
#[tokio::test]
async fn a_start_forgotten_while_it_is_deployed_or_queued_is_refused() {
    let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_EXPIRED";
    for at in [Point::AfterSnapshot, Point::BeforeWrite] {
        for query in [GRAPH_1, GRAPH_2] {
            let f = Fixture::new().await;
            f.sql("SET krishiv.pipeline.historyRetention=1").await;
            started(&f, by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q0"))).await;
            let first = FirstSent::default();
            let held = by_writer_of(&f, "a", query, (1, CHOSEN, "q1")).sent_again(&first);
            // Its other send runs and is forgotten.
            let other = async {
                for request in ["q1", "q2"] {
                    ran(&f, run_by_writer(&f, 1, request)).await;
                }
                forget_dropped(&f);
            };
            overtaken(at, Box::pin(refused(&f, held, class)), Box::pin(other)).await;
            assert_eq!((version(&f).await, run_count(&f).await), (1, 1), "{query}");

            let mut run = run_by_writer(&f, 1, "q1");
            run.first_sent = Some(first);
            let queued = f.session.pipelines().start(run).await;
            assert_eq!(queued.unwrap_err().error_class().name(), class);
            assert_eq!(run_count(&f).await, 1);
        }
    }
}

#[tokio::test]
async fn a_queued_run_does_not_execute_the_graph_that_replaced_its_own() {
    let f = Fixture::new().await;
    started(&f, by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q0"))).await;
    let first = || by_writer_of(&f, "a", GRAPH_2, (1, CHOSEN, "q1"));
    // Another run is at work.
    let lock = f.session.state.runtime.pipeline_runs.of(CHOSEN);
    let at_work = lock.lock_owned().await;
    let queued = async |runs| {
        while run_count(&f).await < runs {
            tokio::task::yield_now().await;
        }
    };
    let class = "KRISHIV_PIPELINE_CONCURRENT_DEPLOY";
    let waiting = Box::pin(refused(&f, first(), class));
    let newer = Box::pin(async {
        queued(2).await;
        started(&f, by_writer_of(&f, "a", GRAPH_3, (1, CHOSEN, "q2"))).await
    });
    let release = async {
        queued(3).await;
        drop(at_work);
    };
    let ((), (plan, run), ()) = tokio::join!(waiting, newer, release);
    // It reached its dataset, which these tests cannot refresh.
    assert_eq!((plan.version, run.status), (Some(3), RunStatus::Failed));

    // Sent again, it gets the run that did nothing.
    let (plan, run) = started(&f, first()).await;
    assert_eq!((plan.version, run.status), (Some(2), RunStatus::Cancelled));
    assert_eq!((version(&f).await, run_count(&f).await), (3, 3));
}

#[tokio::test]
async fn a_deploy_id_is_forgotten_with_its_version_after_a_start_found_by_it() {
    let f = Fixture::new().await;
    f.sql("SET krishiv.pipeline.deploymentRetention=1").await;
    let start = |query, request: &str, deploy_id: &str| {
        let conf = (
            "krishiv.pipelines.deployId".to_owned(),
            deploy_id.to_owned(),
        );
        by_writer_with(&f, "a", query, (1, CHOSEN, request), [conf].into())
    };
    started(&f, start(GRAPH_1, "q1", "d1")).await;
    // Found by its deploy id: nothing is deployed.
    started(&f, start(GRAPH_2, "q2", "d1")).await;
    assert_eq!(version(&f).await, 1);
    started(&f, start(GRAPH_3, "q3", "d3")).await;
    assert_eq!(version(&f).await, 2);
    let (plan, _) = started(&f, start(GRAPH_2, "q4", "d1")).await;
    assert_eq!(plan.version, Some(3), "version 1 and its id are gone");
}

#[tokio::test]
async fn a_start_sent_again_after_its_request_is_forgotten_is_refused() {
    let f = Fixture::new().await;
    f.sql("SET krishiv.pipeline.historyRetention=1").await;
    let held = FirstSent::default();
    let first = || by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q1")).sent_again(&held);
    started(&f, first()).await;
    started(&f, by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q2"))).await;
    forget_dropped(&f);

    let class = "KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_EXPIRED";
    refused(&f, first(), class).await;
    let key = PipelineKey::Storage(f.storage("a"));
    let runs = f.session.pipelines().runs(&key, 10).await.unwrap();
    assert_eq!(runs.len(), 1);

    // A start first sent now is no repeat, whatever was forgotten before.
    let new = FirstSent::default();
    let start = || by_writer_of(&f, "a", GRAPH_1, (1, CHOSEN, "q3")).sent_again(&new);
    let (_, run) = started(&f, start()).await;
    assert_ne!(run.run_id, runs[0].run_id);
    assert_eq!(started(&f, start()).await.1.run_id, run.run_id);
}

#[tokio::test]
async fn a_background_start_sent_again_after_its_end_returns_the_first_run() {
    let f = Fixture::new().await;
    let (_, run) = started(&f, by_writer(&f, "a", CHOSEN, "q1")).await;
    let key = PipelineKey::Storage(f.storage("a"));
    let mut again = RunRequest::new(key, RunTrigger::Manual);
    again.writer =
        RunWriter::from_parts(Some(1), Some(CHOSEN.to_owned()), Some("q1".to_owned())).unwrap();
    let id = f.session.pipelines().start(again).await.unwrap();
    assert_eq!(id, run.run_id);
}

#[tokio::test]
async fn two_first_starts_with_one_scope_make_one_pipeline() {
    let f = Fixture::new().await;
    let class = "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_NOT_USABLE";
    overtaken(
        Point::BeforeWrite,
        Box::pin(refused(&f, by_writer(&f, "b", CHOSEN, "q2"), class)),
        Box::pin(started(&f, by_writer(&f, "a", CHOSEN, "q1"))),
    )
    .await;
    assert_eq!(f.session.pipelines().list().await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_storage_with_another_catalogs_marker_is_not_given_the_scope() {
    let f = Fixture::new().await;
    let folder = f.dir.path().join("a");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("_krishiv_pipeline"), CHOSEN).unwrap();
    let class = "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY";
    refused(&f, by_writer(&f, "a", CHOSEN, "q1"), class).await;
    assert!(f.session.pipelines().list().await.unwrap().is_empty());
}

fn keys(value: &serde_json::Value) -> Vec<&str> {
    let object = value.as_object().unwrap();
    let mut keys: Vec<_> = object.keys().map(String::as_str).collect();
    keys.sort_unstable();
    keys
}

/// The CLI, the Node.js addon and the admin API answer this JSON, so a renamed field breaks all three.
#[tokio::test]
async fn the_json_of_a_plan_and_a_status_keeps_its_field_names() {
    let f = Fixture::new().await;
    let (folder, storage) = shared(&f).await;
    let (plan, _) = start(&f, &folder, true)
        .run(&f.session, &mut |_| {})
        .await
        .unwrap();
    let plan = plan.to_json();
    assert_eq!(keys(&plan), ["members", "pipeline_id", "version"]);
    let member = [
        "auto_cdc",
        "auto_cdc_flow",
        "change",
        "check_actions",
        "connections",
        "decision",
        "downstream",
        "effect",
        "lints",
        "name",
        "refresh_reasons",
        "schema",
        "user_code",
    ];
    assert_eq!(keys(&plan["members"][0]), member);

    // Recorded before the run starts, whatever the run ends with.
    let _ended = start(&f, &folder, false).run(&f.session, &mut |_| {}).await;
    let key = PipelineKey::Storage(storage);
    let status = f.session.pipelines().status(&key).await.unwrap();
    let json = status.to_json();
    let fields = [
        "awaiting_owner",
        "graph_fingerprint",
        "last_epoch",
        "last_run",
        "members",
        "name",
        "owner",
        "pipeline_id",
        "stale_members",
        "state",
        "storage",
        "updated_at",
        "version",
    ];
    assert_eq!(keys(&json), fields);
    assert_eq!(json["state"], status.state.as_str());
    assert_eq!(json["pipeline_id"], status.pipeline_id.as_str());

    let runs = f.session.pipelines().runs(&key, 1).await.unwrap();
    let run = runs.first().expect("the run was recorded").to_json();
    let fields = [
        "continuous",
        "ended_at",
        "epoch",
        "error_class",
        "members",
        "pipeline_id",
        "run_as",
        "run_id",
        "sqlstate",
        "started_at",
        "status",
        "trigger",
        "triggered_by",
        "version",
    ];
    assert_eq!(keys(&run), fields);
    let fields = [
        "downstream",
        "error_class",
        "member",
        "refresh_id",
        "refresh_kind",
        "refresh_reasons",
        "status",
    ];
    assert_eq!(keys(&run["members"][0]), fields);
    // A streaming table of the session catalog cannot run, and the run names it.
    let first = run["members"][0]["member"].to_string();
    assert!(first.contains("shared_events"), "{first}");
    assert_eq!(run["members"][0]["status"], "failed");
}
