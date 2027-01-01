// SPDX-License-Identifier: Apache-2.0
//! The durable catalog behind a server: what a restart keeps, what readers see of a write that fails, and who may
//! reach the files.

use std::path::Path;

use krishiv_plan::analyzer::{Principal, PrincipalKind};

use super::*;
use crate::Session;
use crate::pipelines::catalog_file::tests::{image, run};
use crate::pipelines::deploy::tests::mv;
use crate::pipelines::{DeployPlan, DeployRequest, PipelineGraph, PipelineKey, RunStatus, Surface};
use crate::store::CatalogStore as _;

const UNAVAILABLE: &str = "KRISHIV_PIPELINE_CATALOG_UNAVAILABLE";
const REPLACED: &str = "KRISHIV_PIPELINE_CATALOG_REPLACED";

/// The warehouse folder of a server on `dir`, made if it is missing.
fn warehouse(dir: &Path) -> String {
    let warehouse = dir.join("warehouse");
    std::fs::create_dir_all(&warehouse).unwrap();
    warehouse.to_str().unwrap().to_owned()
}

/// A server whose pipelines are kept in `<dir>/catalog`.
pub(in crate::pipelines) fn build(dir: &Path) -> Result<Session, KrishivError> {
    Session::builder()
        .config("spark.sql.warehouse.dir", warehouse(dir))
        .config(
            "krishiv.pipeline.catalogLocation",
            format!("file://{}/catalog", dir.display()),
        )
        .principal(Principal::new("owner", PrincipalKind::User))
        .build()
}

/// A deploy of one materialized view filtered by `filter`, with the request id `id`.
pub(in crate::pipelines) fn request(
    dir: &Path,
    storage: &str,
    filter: u32,
    id: &str,
) -> DeployRequest {
    let sql = format!("SELECT k FROM range(9) AS t(k) WHERE k > {filter}");
    let key = PipelineKey::Storage(format!("file://{}/{storage}", dir.display()));
    let members = vec![mv(storage, &sql)];
    let mut request = DeployRequest::new(key, Surface::Sdp, PipelineGraph { members });
    let conf = &mut request.analysis.conf;
    conf.insert("krishiv.pipelines.deployId".to_owned(), id.to_owned());
    request
}

async fn deploy(session: &Session, request: DeployRequest) -> Result<DeployPlan, KrishivError> {
    session.pipelines().deploy(request).await
}

fn class(error: &KrishivError) -> &str {
    error.error_class().name()
}

#[tokio::test]
async fn a_restart_keeps_ids_versions_and_request_ids_and_stops_the_older_server() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let old = build(dir).unwrap();
    let first = deploy(&old, request(dir, "p", 0, "a")).await.unwrap();
    assert_eq!(first.version, Some(1));

    let new = build(dir).unwrap();
    let again = deploy(&new, request(dir, "p", 0, "a")).await.unwrap();
    assert_eq!(
        (&again.pipeline_id, again.version),
        (&first.pipeline_id, Some(1))
    );
    let changed = deploy(&new, request(dir, "p", 1, "b")).await.unwrap();
    assert_eq!(
        (&changed.pipeline_id, changed.version),
        (&first.pipeline_id, Some(2))
    );

    // The first write of the older server fails, and from then on every call, one that only reads included.
    for filter in [2, 0] {
        let refused = deploy(&old, request(dir, "p", filter, "c")).await;
        assert_eq!(class(&refused.unwrap_err()), REPLACED);
    }
    let mut dry = request(dir, "q", 0, "d");
    dry.dry_run = true;
    assert_eq!(class(&deploy(&old, dry).await.unwrap_err()), REPLACED);

    let third = build(dir).unwrap();
    let again = deploy(&third, request(dir, "p", 1, "b")).await.unwrap();
    assert_eq!(
        (again.pipeline_id, again.version),
        (first.pipeline_id, Some(2))
    );
}

#[tokio::test]
async fn a_restart_keeps_every_display_name() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let named = |storage, name: &str, id| {
        let mut request = request(dir, storage, 0, id);
        request.display_name = Some(name.to_owned());
        request
    };
    let found = |session: &Session, name: &str| {
        let store = &session.state.runtime.catalog_store;
        store.pipelines(|catalog| catalog.id_of_name_or_alias(name).map(str::to_owned))
    };
    let old = build(dir).unwrap();
    let first = deploy(&old, named("p", "a", "1")).await.unwrap();
    // The same graph: the second name is all that is new.
    let second = deploy(&old, named("p", "b", "2")).await.unwrap();
    assert_eq!(second.version, Some(1));

    let new = build(dir).unwrap();
    assert!(first.pipeline_id.is_some());
    assert_eq!(found(&new, "a"), first.pipeline_id);
    assert_eq!(found(&new, "b"), first.pipeline_id);
    let other = deploy(&new, named("q", "b", "3")).await.unwrap();
    assert_ne!(other.pipeline_id, first.pipeline_id);
    assert_eq!(found(&new, "b"), first.pipeline_id);
}

#[tokio::test]
async fn a_damaged_catalog_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let old = build(dir.path()).unwrap();
    deploy(&old, request(dir.path(), "p", 0, "a"))
        .await
        .unwrap();
    for head in std::fs::read_dir(dir.path().join("catalog/heads")).unwrap() {
        std::fs::write(head.unwrap().path(), "{").unwrap();
    }
    let error = build(dir.path()).expect_err("the start must fail");
    assert_eq!(class(&error), "KRISHIV_PIPELINE_RECORD_UNREADABLE");
    assert!(error.to_string().contains("heads/"), "{error}");
}

#[tokio::test]
async fn no_session_reaches_the_files_and_no_pipeline_is_stored_among_them() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let session = build(dir).unwrap();
    let at = dir.display();
    for text in [
        format!("SELECT * FROM text.`file://{at}/catalog/heads`"),
        format!("SELECT * FROM text.`{at}/x/../catalog/heads/*`"),
        format!("SELECT * FROM text.`{at}/cat*/heads`"),
        format!("INSERT OVERWRITE DIRECTORY '{at}/catalog' USING json SELECT 1 AS k"),
    ] {
        let ran = match session.sql(&text).await {
            Ok(frame) => frame.collect().await.map(drop),
            Err(e) => Err(e),
        };
        let error = ran.expect_err(&text);
        assert_eq!(
            error.error_class().sql_state(),
            Some("42501"),
            "{text}: {error}"
        );
    }
    for storage in ["catalog", "catalog/p"] {
        let mut inside = request(dir, "p", 0, "a");
        inside.key = PipelineKey::Storage(format!("file://{at}/{storage}"));
        let error = deploy(&session, inside).await.unwrap_err();
        assert_eq!(class(&error), "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED");
    }
}

/// The parts of one server, over files whose creates can be made to fail.
struct Parts {
    store: Arc<InMemoryCatalogStore>,
    files: Files,
    _session: Session,
}

async fn parts(dir: &Path, instance: &str) -> Parts {
    let session = Session::builder().build().unwrap();
    let runtime = session.runtime();
    let files = Files::local(dir.join("catalog"));
    let (file, files, catalog) = open_files(files, instance.to_owned()).await.unwrap();
    let opened = Opened {
        location: format!("file://{}/catalog", dir.display()),
        file,
        files: files.clone(),
        catalog,
        stores: Arc::new(krishiv_io::query_registry(
            Arc::clone(&runtime.config),
            &runtime.io,
        )),
    };
    let store = Arc::new(InMemoryCatalogStore::default());
    store.keep_pipelines(opened, &*runtime.executor);
    Parts {
        store,
        files,
        _session: session,
    }
}

fn heads(dir: &Path) -> usize {
    std::fs::read_dir(dir.join("catalog/heads"))
        .unwrap()
        .count()
}

/// Puts one pipeline into the catalog at `dir`.
async fn with_pipeline(dir: &Path, change: impl FnOnce(&mut PipelineImage)) {
    let files = Files::local(dir.join("catalog"));
    let (mut file, _) = CatalogFile::open(files, "before".to_owned()).await.unwrap();
    let mut p = image("p", 1);
    change(&mut p);
    file.commit(&[p]).await.unwrap();
}

fn created_at(catalog: &PipelineCatalog) -> i64 {
    catalog.row("p").unwrap().created_at
}

#[tokio::test]
async fn a_change_that_is_not_written_is_not_seen() {
    // Before each of the two files of the change, and with only the answer of the head lost.
    for (after, written) in [(0, false), (1, false), (1, true)] {
        let dir = tempfile::tempdir().unwrap();
        with_pipeline(dir.path(), |_| {}).await;
        let server = parts(dir.path(), "one").await;
        let epoch = server.store.epoch();
        let set = |to| move |c: &mut PipelineCatalog| c.row_mut("p").created_at = to;

        server.files.faults.set(after, written);
        let error = server.store.commit_pipelines(set(100)).await.unwrap_err();
        assert_eq!(class(&error), UNAVAILABLE);
        assert_eq!(server.store.pipelines(created_at), 7);
        server.store.check_pipelines().unwrap();

        // The next change is made to what was seen, and is what a restart finds.
        let add = |c: &mut PipelineCatalog| c.row_mut("p").created_at += 1;
        server.store.commit_pipelines(add).await.unwrap();
        assert_eq!(server.store.pipelines(created_at), 8);
        assert_eq!(server.store.epoch(), epoch);
        let next = parts(dir.path(), "two").await;
        assert_eq!(next.store.pipelines(created_at), 8);
    }
}

#[tokio::test]
async fn changes_that_wait_share_one_head_and_none_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    with_pipeline(dir.path(), |_| {}).await;
    let server = parts(dir.path(), "one").await;
    let before = heads(dir.path());
    server.store.commit_pipelines(|_| ()).await.unwrap();
    assert_eq!(heads(dir.path()), before, "nothing changed");

    // The first change holds the writer until the others wait behind it.
    let (go, wait) = std::sync::mpsc::channel::<()>();
    server.store.hand_over(move |_| wait.recv().unwrap(), || {});
    for _ in 0..10 {
        // Nobody waits for these, as in the drop of a run's waiter.
        server
            .store
            .hand_over(|c| c.row_mut("p").created_at += 1, || {});
    }
    let last = server.store.commit_pipelines(|c| created_at(c));
    let release = async { go.send(()).unwrap() };
    let (last, ()) = tokio::join!(last, release);
    assert_eq!(last.unwrap(), 17);
    assert_eq!(heads(dir.path()), before + 1);

    let next = parts(dir.path(), "two").await;
    assert_eq!(next.store.pipelines(created_at), 17);
}

#[tokio::test]
async fn a_change_nobody_waits_for_is_made_once_the_store_is_back() {
    for (after, written) in [(0, false), (1, false), (1, true)] {
        let dir = tempfile::tempdir().unwrap();
        with_pipeline(dir.path(), |_| {}).await;
        let server = parts(dir.path(), "one").await;
        server.files.faults.set(after, written);
        let (told, done) = oneshot::channel();
        let add = |c: &mut PipelineCatalog| c.row_mut("p").created_at += 1;
        server.store.hand_over(add, || told.send(()).unwrap());
        let done = tokio::time::timeout(Duration::from_secs(60), done).await;
        done.expect("the change is tried again").unwrap();
        assert_eq!(server.store.pipelines(created_at), 8);
        let next = parts(dir.path(), "two").await;
        assert_eq!(next.store.pipelines(created_at), 8);
    }
}

#[tokio::test]
async fn a_failed_write_loses_the_change_of_a_caller_that_was_told_and_no_other() {
    let dir = tempfile::tempdir().unwrap();
    with_pipeline(dir.path(), |_| {}).await;
    let server = parts(dir.path(), "one").await;
    server.files.faults.down();
    let add = |by| move |c: &mut PipelineCatalog| c.row_mut("p").created_at += by;
    server.store.hand_over(add(1), || {});
    for _ in 0..2 {
        let error = server.store.commit_pipelines(add(10)).await.unwrap_err();
        assert_eq!(class(&error), UNAVAILABLE);
        assert_eq!(server.store.pipelines(created_at), 7);
    }
    server.files.faults.clear();
    server.store.commit_pipelines(add(100)).await.unwrap();
    assert_eq!(server.store.pipelines(created_at), 108);
}

#[tokio::test]
async fn racing_first_deploys_of_nested_storages_make_one_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let session = build(dir.path()).unwrap();
    let mut inner = request(dir.path(), "q", 0, "b");
    inner.key = PipelineKey::Storage(format!("file://{}/p/inner", dir.path().display()));
    let (outer, inner) = tokio::join!(
        deploy(&session, request(dir.path(), "p", 0, "a")),
        deploy(&session, inner)
    );
    let refused = match (outer, inner) {
        (Ok(_), Err(e)) | (Err(e), Ok(_)) => e,
        both => panic!("one of the two must be refused: {both:?}"),
    };
    assert_eq!(class(&refused), "KRISHIV_PIPELINE_IDENTITY_CONFLICT");
    let next = build(dir.path()).unwrap();
    assert_eq!(next.pipelines().list().await.unwrap().len(), 1);
}

#[tokio::test]
async fn the_runs_of_a_server_that_is_gone_are_closed_at_the_start() {
    let dir = tempfile::tempdir().unwrap();
    with_pipeline(dir.path(), |p| {
        p.runs = vec![run("p", 0, false), run("p", 1, true)];
    })
    .await;
    // Twice: the second start finds them closed already.
    for instance in ["one", "two"] {
        let server = parts(dir.path(), instance).await;
        let runs = server.store.pipelines(|c| c.runs_of("p").to_vec());
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0], run("p", 0, false));
        assert_eq!(runs[1].status, RunStatus::Failed);
        assert!(runs[1].ended_at.is_some());
        let error = runs[1].error.as_ref().unwrap();
        assert_eq!(error.class, "KRISHIV_PIPELINE_RUN_ABANDONED");
        assert_eq!(error.sqlstate.as_deref(), Some("57000"));
    }
}
