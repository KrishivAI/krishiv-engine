// SPDX-License-Identifier: Apache-2.0
//! The pipeline of `tests/fixtures/pipelines/shared`, which every surface's test loads, through the Rust API.

use std::path::{Path, PathBuf};

use krishiv_plan::analyzer::Privilege;

use super::deploy::tests::Fixture;
use super::{DeployPlan, Effect, PipelineKey, RunRequest, RunTrigger};
use crate::pipeline_graph::{NameScope, PipelineSpec, PipelineStart, RunSelection};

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
        "refresh_kind",
        "refresh_reasons",
        "status",
    ];
    assert_eq!(keys(&run["members"][0]), fields);
}
