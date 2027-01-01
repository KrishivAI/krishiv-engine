// SPDX-License-Identifier: Apache-2.0
//! The pipeline of `tests/fixtures/pipelines/shared`, which every surface's test loads, through the Rust API.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use krishiv_plan::analyzer::Privilege;

use super::deploy::Point;
use super::deploy::tests::{Fixture, overtaken};
use super::{DeployPlan, Effect, PipelineKey, PipelineRun, RunRequest, RunTrigger, RunWriter};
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
fn by_writer_of(
    f: &Fixture,
    name: &str,
    query: &str,
    (token, scope, request_id): (u64, &str, &str),
) -> PipelineStart {
    let catalog = f.session.catalog();
    let scope_of_names = NameScope {
        catalog: catalog.current_catalog(),
        database: catalog.current_database(),
    };
    let mut graph = PipelineGraphBuilder::new(scope_of_names, BTreeMap::new());
    let text = format!("CREATE MATERIALIZED VIEW {name} AS {query};");
    register_sql(&mut graph, "f.sql", &text, &f.session.parser_options()).unwrap();
    let writer = RunWriter::from_parts(
        Some(token),
        Some(scope.to_owned()),
        Some(request_id.to_owned()),
    );
    let graph = graph.finish().unwrap();
    PipelineStart::new(&graph, f.storage(name), RunSelection::Refresh, false)
        .unwrap()
        .written_by(writer.unwrap())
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
        "status",
    ];
    assert_eq!(keys(&run["members"][0]), fields);
}
