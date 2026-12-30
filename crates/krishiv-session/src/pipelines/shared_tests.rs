// SPDX-License-Identifier: Apache-2.0
//! The pipeline of `tests/fixtures/pipelines/shared`, which every surface's test loads, through the Rust API.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use krishiv_plan::analyzer::Privilege;

use super::deploy::Point;
use super::deploy::tests::{Fixture, overtaken};
use super::{DeployPlan, Effect, PipelineKey, PipelineRun, RunWriter};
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
    let catalog = f.session.catalog();
    let scope_of_names = NameScope {
        catalog: catalog.current_catalog(),
        database: catalog.current_database(),
    };
    let mut graph = PipelineGraphBuilder::new(scope_of_names, BTreeMap::new());
    let text = format!("CREATE MATERIALIZED VIEW {name} AS SELECT k FROM src;");
    register_sql(&mut graph, "f.sql", &text, &f.session.parser_options()).unwrap();
    let writer =
        RunWriter::from_parts(Some(1), Some(scope.to_owned()), Some(request_id.to_owned()));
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
