// SPDX-License-Identifier: Apache-2.0
//! The pipeline of `tests/fixtures/pipelines/shared`, which every surface's test loads, through the Rust API.

use std::path::{Path, PathBuf};

use super::deploy::tests::Fixture;
use super::{DeployPlan, Effect, PipelineKey};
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
    // Found from a folder below the specification, as a client started there finds it.
    let path = PipelineSpec::find(&folder.join("transformations")).unwrap();
    let spec = PipelineSpec::load(&path).unwrap();
    let catalog = f.session.catalog();
    let mut graph = spec.graph(NameScope {
        catalog: catalog.current_catalog(),
        database: catalog.current_database(),
    });
    for file in spec.files().unwrap() {
        file.register(&mut graph, &f.session.parser_options())
            .unwrap();
    }
    let graph = graph.finish().unwrap();
    PipelineStart::new(&graph, spec.storage, RunSelection::Refresh, dry)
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
