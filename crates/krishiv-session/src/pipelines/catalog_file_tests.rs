// SPDX-License-Identifier: Apache-2.0
//! The durable catalog against stops, lost answers, a second server and damaged files, on a disk and in a store.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_io::{IoConfig, IoScheduler, StoreId};
use object_store::memory::InMemory;

use super::clean::{delete, list};
use super::*;
use crate::pipelines::RunWriter;
use crate::pipelines::record::tests::{ann, name, sample};
use crate::pipelines::run_record::tests::finished;
use crate::pipelines::store::{CarriedDecision, DeployNames, PipelineRow, PipelineState};

/// Makes one create of a [`Files`] fail.
#[derive(Debug, Default)]
pub(in crate::pipelines) struct Faults(Mutex<Option<Fault>>);

#[derive(Debug, Clone, Copy)]
struct Fault {
    /// How many creates still succeed.
    after: usize,
    /// The file is written and only the answer is lost.
    written: bool,
    /// Every later create fails too, until [`Faults::clear`].
    lasting: bool,
}

impl Faults {
    pub(in crate::pipelines) fn set(&self, after: usize, written: bool) {
        *self.0.lock().unwrap() = Some(Fault {
            after,
            written,
            lasting: false,
        });
    }

    /// Nothing can be created from now on, until [`clear`](Self::clear).
    pub(in crate::pipelines) fn down(&self) {
        *self.0.lock().unwrap() = Some(Fault {
            after: 0,
            written: false,
            lasting: true,
        });
    }

    /// Whether the fault was still to come.
    pub(in crate::pipelines) fn clear(&self) -> bool {
        self.0.lock().unwrap().take().is_some()
    }

    pub(super) fn before_create(&self, path: &str) -> Result<(), KrishivError> {
        self.step(path, false)
    }

    pub(super) fn after_create(&self, path: &str) -> Result<(), KrishivError> {
        self.step(path, true)
    }

    fn step(&self, path: &str, written: bool) -> Result<(), KrishivError> {
        let mut fault = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *fault {
            Some(next) if next.written == written => {
                if next.after == 0 {
                    if !next.lasting {
                        *fault = None;
                    }
                    return Err(krishiv_common::error::KrishivPipelineCatalogUnavailable {
                        reason: format!("test: {path}"),
                    }
                    .into());
                }
                next.after -= 1;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

fn remote(store: Arc<dyn object_store::ObjectStore>) -> Files {
    let id = StoreId::new("s3://bucket");
    let io = IoScheduler::new(IoConfig::default());
    io.register_store(id.clone(), store);
    Files::remote(io.context(), id, "some/catalog".into())
}

/// An empty directory on a disk, and one in an object store.
fn places() -> (tempfile::TempDir, [Files; 2]) {
    let dir = tempfile::tempdir().unwrap();
    let local = Files::local(dir.path().join("a/catalog"));
    (dir, [local, remote(Arc::new(InMemory::new()))])
}

pub(in crate::pipelines) fn run(id: &str, n: u64, open: bool) -> RunRecord {
    let mut run = finished();
    run.pipeline_id = id.to_owned();
    run.run_id = format!("{id}-run-{n}");
    if open {
        run.ended_at = None;
        run.status = crate::pipelines::RunStatus::Running;
    }
    run
}

/// A pipeline with `versions` deployments and a value in every field.
pub(in crate::pipelines) fn image(id: &str, versions: u64) -> PipelineImage {
    let own = name(&format!("c.s.{id}"));
    PipelineImage {
        id: id.to_owned(),
        row: PipelineRow {
            current_version: versions,
            created_at: 7,
            owner: ann(),
            state: PipelineState::Paused,
            awaiting_owner: Some(ann()),
            storage: Some(format!("s3://data/{id}")),
            carried_decisions: BTreeMap::from([(
                own.clone(),
                CarriedDecision {
                    decision: crate::pipelines::record::StoredDecision::Keep,
                    version: 1,
                },
            )]),
            untag_pending: BTreeSet::from([own.clone()]),
        },
        name: Some(format!("name-{id}")),
        aliases: BTreeSet::from([format!("alias-{id}"), format!("other-{id}")]),
        adopted_marker: Some("m".to_owned()),
        members: BTreeSet::from([own.clone()]),
        deployments: (1..=versions)
            .map(|version| {
                let mut deployment = sample();
                deployment.pipeline_id = id.to_owned();
                deployment.version = version;
                (version, Arc::new(deployment))
            })
            .collect(),
        runs: vec![run(id, 0, false)],
        refreshed: BTreeMap::from([(own.clone(), 1)]),
        refreshed_defs: BTreeMap::new(),
        epoch: Some(4),
        out_of_step: BTreeSet::from([own.clone()]),
        removed_at: BTreeMap::from([(own, 1)]),
        unchanged_deploys: [(sent(Some("d-1"), None), 1), (sent(None, Some("q-1")), 1)].into(),
        dropped_requests: ["q-0".to_owned(), "q-9".to_owned()].into(),
        forgotten_requests: 3,
        forgotten_but_named: BTreeSet::from(["q-1".to_owned()]),
    }
}

fn sent(deploy_id: Option<&str>, request_id: Option<&str>) -> DeployNames {
    DeployNames {
        deploy_id: deploy_id.map(str::to_owned),
        writer: request_id.map(|request_id| RunWriter {
            token: 1,
            scope: "p".to_owned(),
            request_id: request_id.to_owned(),
        }),
    }
}

async fn open(files: &Files, instance: &str) -> (CatalogFile, PipelineCatalog) {
    CatalogFile::open(files.clone(), instance.to_owned())
        .await
        .unwrap()
}

async fn refused(files: &Files) -> KrishivError {
    let opened = CatalogFile::open(files.clone(), "refused".to_owned()).await;
    opened.err().expect("the start must fail")
}

fn class(error: &KrishivError) -> &str {
    error.error_class().name()
}

const DAY: i64 = 24 * 60 * 60 * 1000;

fn now() -> i64 {
    crate::table_commands::now_ms()
}

async fn paths(files: &Files) -> BTreeSet<String> {
    let listing = [HEADS, PIPELINES, DEPLOYMENTS, RUNS].map(|dir| files.list(dir));
    let listed = futures::future::try_join_all(listing).await.unwrap();
    listed.into_iter().flatten().map(|file| file.path).collect()
}

/// Puts `bytes` at `path` in place of what is there.
async fn overwrite(files: &Files, path: &str, bytes: Vec<u8>) {
    files.delete(path).await.unwrap();
    assert!(files.create(path, bytes).await.unwrap());
}

#[tokio::test]
async fn a_restart_finds_every_pipeline_as_it_was() {
    let (_dir, places) = places();
    for files in places {
        let (mut first, empty) = open(&files, "one").await;
        assert_eq!(empty.rows().count(), 0);
        let (mut p, q) = (image("p", 2), image("q", 1));
        first.commit(&[p.clone(), q.clone()]).await.unwrap();
        // A version that retention dropped, and a change of one pipeline only.
        p.deployments.remove(&1);
        p.row.state = PipelineState::Active;
        first.commit(std::slice::from_ref(&p)).await.unwrap();

        let (second, catalog) = open(&files, "two").await;
        assert_eq!(catalog.image("p"), Some(p));
        assert_eq!(catalog.image("q"), Some(q));
        assert_eq!(second.catalog_id(), first.catalog_id());
    }
}

#[tokio::test]
async fn a_commit_without_a_change_writes_nothing() {
    let (_dir, places) = places();
    for files in places {
        let (mut first, _) = open(&files, "one").await;
        first.commit(&[image("p", 1)]).await.unwrap();
        let before = paths(&files).await;
        first.commit(&[image("p", 1)]).await.unwrap();
        first.commit::<PipelineImage>(&[]).await.unwrap();
        assert_eq!(paths(&files).await, before);
        // Nor does the first one after a restart.
        let (mut second, catalog) = open(&files, "two").await;
        let before = paths(&files).await;
        second.commit(&[catalog.image("p").unwrap()]).await.unwrap();
        assert_eq!(paths(&files).await, before);
    }
}

#[tokio::test]
async fn closed_runs_move_to_files_and_keep_their_order() {
    let (_dir, places) = places();
    for files in places {
        let (mut writer, _) = open(&files, "one").await;
        let mut p = image("p", 1);
        // The first run stays open while all the others end.
        p.runs = vec![run("p", 0, true)];
        for n in 1..=45 {
            p.runs.push(run("p", n, false));
            writer.commit(std::slice::from_ref(&p)).await.unwrap();
        }
        assert_eq!(files.list(RUNS).await.unwrap().len(), 2);
        let (mut writer, catalog) = open(&files, "two").await;
        assert_eq!(catalog.image("p").unwrap().runs, p.runs);

        // The first run ends, and the runs of the first file are dropped but for one: the file stays whole, and a restart
        // does not bring them back.
        p.runs[0] = run("p", 0, false);
        p.runs.drain(1..20);
        writer.commit(std::slice::from_ref(&p)).await.unwrap();
        let (mut writer, catalog) = open(&files, "three").await;
        assert_eq!(catalog.image("p").unwrap().runs, p.runs);
        // With the last one the file goes.
        p.runs.remove(1);
        writer.commit(std::slice::from_ref(&p)).await.unwrap();
        let (_, catalog) = open(&files, "four").await;
        assert_eq!(catalog.image("p").unwrap().runs, p.runs);
    }
}

#[tokio::test]
async fn a_lost_answer_is_settled_before_anything_is_deleted() {
    let (_dir, places) = places();
    for files in places {
        let (mut writer, _) = open(&files, "one").await;
        let old = image("p", 1);
        writer.commit(std::slice::from_ref(&old)).await.unwrap();
        let new = image("p", 2);
        // The commit whose lost answer is that of its head, after those of its other files.
        let heads = files.list(HEADS).await.unwrap().len();
        for after in 0.. {
            files.faults.set(after, true);
            let failed = writer.commit(std::slice::from_ref(&new)).await;
            assert!(!files.faults.clear(), "no head was written");
            failed.unwrap_err();
            if files.list(HEADS).await.unwrap().len() > heads {
                break;
            }
        }
        // The next commit finds that head, and the one it then tries to write fails.
        files.faults.set(1, false);
        writer.commit(std::slice::from_ref(&old)).await.unwrap_err();
        assert!(!files.faults.clear());
        let listing = list(&files, now() + 2 * DAY).await.unwrap();
        assert_eq!(writer.stale(listing), Vec::<String>::new());

        // A commit without a change still takes the head back that was reported as failed.
        writer.commit(std::slice::from_ref(&old)).await.unwrap();
        let listing = list(&files, now() + 2 * DAY).await.unwrap();
        let stale = writer.stale(listing);
        assert!(!stale.is_empty());
        delete(&files, &stale).await.unwrap();
        let before = paths(&files).await;
        writer.commit(std::slice::from_ref(&old)).await.unwrap();
        assert_eq!(paths(&files).await, before);
        let (_, catalog) = open(&files, "two").await;
        assert_eq!(catalog.image("p").unwrap(), old);
    }
}

#[tokio::test]
async fn a_stop_at_any_write_leaves_the_old_or_the_new_catalog() {
    for written in [false, true] {
        for after in 0.. {
            let (_dir, places) = places();
            let mut reached = 0;
            for files in places {
                let (mut writer, _) = open(&files, "one").await;
                let old = image("p", 1);
                writer.commit(std::slice::from_ref(&old)).await.unwrap();
                let mut new = image("p", 3);
                new.runs = (0..25).map(|n| run("p", n, false)).collect();
                files.faults.set(after, written);
                let failed = writer.commit(std::slice::from_ref(&new)).await;
                if files.faults.clear() {
                    failed.unwrap();
                    continue;
                }
                reached += 1;
                let error = failed.unwrap_err();
                assert_eq!(class(&error), "KRISHIV_PIPELINE_CATALOG_UNAVAILABLE");

                // The writer goes on from either state: it can take the change back, or make it again.
                let mut other = old.clone();
                other.row.state = PipelineState::Stopped;
                writer.commit(std::slice::from_ref(&other)).await.unwrap();
                let (mut next, catalog) = open(&files, "two").await;
                assert_eq!(catalog.image("p"), Some(other));

                // And so does a server that starts after the stop.
                files.faults.set(after, written);
                next.commit(std::slice::from_ref(&new)).await.unwrap_err();
                let (_, catalog) = open(&files, "three").await;
                let found = catalog.image("p").unwrap();
                if found != new {
                    assert_eq!(found.row.state, PipelineState::Stopped);
                    assert_eq!(found.deployments, old.deployments);
                }
            }
            if reached == 0 {
                // Two deployments, a run file, the record and the head.
                assert_eq!(after, 5);
                break;
            }
        }
    }
}

#[tokio::test]
async fn the_older_of_two_servers_stops_for_good() {
    let (_dir, places) = places();
    for files in places {
        let (mut old, _) = open(&files, "old").await;
        old.commit(&[image("p", 1)]).await.unwrap();
        let (mut new, _) = open(&files, "new").await;
        new.commit(&[image("p", 2)]).await.unwrap();
        for _ in 0..2 {
            let error = old.commit(&[image("p", 3)]).await.unwrap_err();
            assert_eq!(class(&error), "KRISHIV_PIPELINE_CATALOG_REPLACED");
        }
        // It deletes nothing either.
        let listing = list(&files, now() + 2 * DAY).await.unwrap();
        assert!(old.stale(listing).is_empty());
        new.commit(&[image("q", 1)]).await.unwrap();
        let (_, catalog) = open(&files, "third").await;
        assert_eq!(catalog.image("p"), Some(image("p", 2)));
    }
}

#[tokio::test]
async fn a_server_holds_the_catalog_until_another_one_opens_it() {
    let (_dir, places) = places();
    for files in places {
        let (mut old, _) = open(&files, "old").await;
        let held = old.tenure();
        held.check().await.unwrap();
        for version in 1..=14 {
            old.commit(&[image("p", version)]).await.unwrap();
        }
        let listing = list(&files, now()).await.unwrap();
        delete(&files, &old.stale(listing)).await.unwrap();
        held.check().await.unwrap();
        assert!(!format!("{held:?}").contains('/'), "{held:?}");

        let (mut new, _) = open(&files, "new").await;
        let next = new.tenure();
        assert!(next.term() > held.term());
        for _ in 0..2 {
            let error = held.check().await.unwrap_err();
            assert_eq!(class(&error), "KRISHIV_PIPELINE_CATALOG_REPLACED");
            next.check().await.unwrap();
            new.commit(&[image("p", 15)]).await.unwrap();
        }
    }
}

/// An empty folder, or one with an older catalog, was put in the place of the one this server opened.
#[tokio::test]
async fn a_server_does_not_hold_a_catalog_older_than_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let place = dir.path().join("catalog");
    let files = Files::local(place.clone());
    let (mut server, _) = open(&files, "first").await;
    server.commit(&[image("p", 1)]).await.unwrap();
    let (server, _) = open(&files, "second").await;
    let held = server.tenure();
    held.check().await.unwrap();
    std::fs::rename(&place, dir.path().join("away")).unwrap();
    let (_other, _) = open(&files, "first").await;
    let error = held.check().await.unwrap_err();
    assert_eq!(class(&error), "KRISHIV_PIPELINE_CATALOG_REPLACED");
}

/// A store that does not answer does not say that this server still holds the catalog.
#[cfg(unix)]
#[tokio::test]
async fn a_store_that_does_not_answer_fails_the_check() {
    let dir = tempfile::tempdir().unwrap();
    let place = dir.path().join("catalog");
    let files = Files::local(place.clone());
    let (server, _) = open(&files, "one").await;
    let held = server.tenure();
    std::fs::rename(&place, dir.path().join("away")).unwrap();
    std::fs::write(&place, "not a folder").unwrap();
    let error = held.check().await.unwrap_err();
    assert_eq!(class(&error), "KRISHIV_PIPELINE_CATALOG_UNAVAILABLE");
}

#[tokio::test]
async fn a_server_that_slept_past_the_cleaning_does_not_take_a_free_number() {
    let (_dir, places) = places();
    for files in places {
        let (mut old, _) = open(&files, "old").await;
        old.commit(&[image("p", 1)]).await.unwrap();
        let (mut new, _) = open(&files, "new").await;
        for version in 2..=14 {
            new.commit(&[image("p", version)]).await.unwrap();
        }
        let listing = list(&files, now()).await.unwrap();
        delete(&files, &new.stale(listing)).await.unwrap();
        let free = head_path(old.number + 1);
        assert_eq!(files.read(&free).await.unwrap(), None);
        let error = old.commit(&[image("p", 2)]).await.unwrap_err();
        assert_eq!(class(&error), "KRISHIV_PIPELINE_CATALOG_REPLACED");
        new.commit(&[image("p", 15)]).await.unwrap();
        let (_, catalog) = open(&files, "third").await;
        assert_eq!(catalog.image("p"), Some(image("p", 15)));
    }
}

#[tokio::test]
async fn a_damaged_catalog_fails_the_start_and_leaves_the_older_server_the_writer() {
    let (_dir, places) = places();
    for files in places {
        let (mut writer, _) = open(&files, "one").await;
        let mut p = image("p", 1);
        p.runs = (0..20).map(|n| run("p", n, false)).collect();
        writer.commit(std::slice::from_ref(&p)).await.unwrap();
        let newest = head_path(writer.number);
        for path in paths(&files).await {
            if path.starts_with(HEADS) && path != newest {
                continue;
            }
            let good = files.read(&path).await.unwrap().unwrap();
            let text = String::from_utf8(good.clone()).unwrap();
            let newer = text.replacen("\"version\":1", "\"version\":9", 1).replacen(
                "\"entry_format_version\":1",
                "\"entry_format_version\":9",
                1,
            );
            for bad in [None, Some(newer), Some(text[..text.len() - 1].to_owned())] {
                files.delete(&path).await.unwrap();
                // Without the newest head the one before is the catalog, which nothing tells from an older state.
                if bad.is_none() && path == newest {
                    continue;
                }
                if let Some(bad) = bad {
                    overwrite(&files, &path, bad.into_bytes()).await;
                }
                let error = refused(&files).await;
                assert_eq!(class(&error), "KRISHIV_PIPELINE_RECORD_UNREADABLE");
                assert!(error.to_string().contains(&path), "{error}");
            }
            overwrite(&files, &path, good).await;
        }
        writer.commit(&[image("q", 1)]).await.unwrap();

        // Files without any head are a catalog too.
        for head in files.list(HEADS).await.unwrap() {
            files.delete(&head.path).await.unwrap();
        }
        let error = refused(&files).await;
        assert!(error.to_string().contains("no head"), "{error}");
        assert!(files.list(HEADS).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn cleaning_deletes_only_old_files_without_a_name() {
    let (_dir, places) = places();
    for files in places {
        let (mut writer, _) = open(&files, "one").await;
        let mut p = image("p", 2);
        p.runs = (0..20).map(|n| run("p", n, false)).collect();
        writer.commit(std::slice::from_ref(&p)).await.unwrap();
        p.deployments.remove(&1);
        p.runs = vec![run("p", 20, false)];
        writer.commit(std::slice::from_ref(&p)).await.unwrap();
        assert_eq!(paths(&files).await.len(), 3 + 2 + 2 + 1);

        // Too young.
        let listing = list(&files, now()).await.unwrap();
        assert!(writer.stale(listing).is_empty());
        let listing = list(&files, now() + 2 * DAY).await.unwrap();
        delete(&files, &writer.stale(listing)).await.unwrap();
        // The heads, the last record and the version that is left.
        assert_eq!(paths(&files).await.len(), 3 + 1 + 1);

        // While a commit that was reported as failed is the newest head, both states stay readable.
        let before = p.clone();
        p.deployments.clear();
        p.deployments.extend(image("p", 3).deployments.pop_last());
        p.row.current_version = 3;
        files.faults.set(2, true);
        writer.commit(std::slice::from_ref(&p)).await.unwrap_err();
        let listing = list(&files, now() + 2 * DAY).await.unwrap();
        assert!(writer.stale(listing).is_empty());
        let mut other = before;
        other.row.state = PipelineState::Active;
        writer.commit(std::slice::from_ref(&other)).await.unwrap();
        let listing = list(&files, now() + 2 * DAY).await.unwrap();
        delete(&files, &writer.stale(listing)).await.unwrap();
        let (_, catalog) = open(&files, "two").await;
        assert_eq!(catalog.image("p"), Some(other));
    }
}

#[tokio::test]
async fn two_pipelines_with_one_claim_fail_the_start() {
    let (_dir, [files, _]) = places();
    let (mut writer, _) = open(&files, "one").await;
    let mut q = image("q", 1);
    q.row.storage = Some("s3://data/p/below".to_owned());
    writer.commit(&[image("p", 1), q]).await.unwrap();
    let text = refused(&files).await.to_string();
    assert!(text.contains("same storage location"), "{text}");
    assert!(!text.contains("s3://"), "{text}");
}

#[tokio::test]
async fn a_name_that_leaves_its_directory_is_refused() {
    let (_dir, [files, _]) = places();
    let (mut writer, _) = open(&files, "one").await;
    for id in ["../p", "a/b", "", ".p", "a b"] {
        let error = writer.commit(&[image(id, 1)]).await.unwrap_err();
        assert_eq!(class(&error), "KRISHIV_PIPELINE_RECORD_UNREADABLE");
    }
    // In a head too.
    let mut head = writer.head.clone();
    let file = FileRef {
        name: "../../../secret.json".to_owned(),
        sha256: digest(b""),
    };
    head.pipelines.insert("p".to_owned(), file);
    let bytes = format::encode(&head).unwrap();
    overwrite(&files, &head_path(writer.number), bytes).await;
    let error = refused(&files).await;
    assert!(!error.to_string().contains("secret"), "{error}");
}

#[tokio::test]
async fn a_store_that_lets_two_writers_create_one_file_is_refused() {
    let store = krishiv_io::io::FaultStore::new(Arc::new(InMemory::new()));
    store.ignore_create(true);
    let files = remote(store);
    let error = refused(&files).await;
    assert_eq!(class(&error), "KRISHIV_OBJECT_STORE_CREATE_NOT_EXCLUSIVE");
}

#[tokio::test]
async fn a_store_that_is_down_fails_the_commit_without_naming_the_place() {
    let store = krishiv_io::io::FaultStore::new(Arc::new(InMemory::new()));
    let files = remote(Arc::<krishiv_io::io::FaultStore>::clone(&store));
    let (mut writer, _) = open(&files, "one").await;
    store.fail_next_puts(1_000);
    let error = writer.commit(&[image("p", 1)]).await.unwrap_err();
    assert_eq!(class(&error), "KRISHIV_PIPELINE_CATALOG_UNAVAILABLE");
    assert!(!error.to_string().contains("bucket"), "{error}");
    store.fail_next_puts(0);
    writer.commit(&[image("p", 1)]).await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn local_files_and_directories_are_the_owners_alone() {
    use std::os::unix::fs::PermissionsExt as _;
    let (dir, [files, _]) = places();
    let (mut writer, _) = open(&files, "one").await;
    writer.commit(&[image("p", 1)]).await.unwrap();
    let root = dir.path().join("a/catalog");
    let mode =
        |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    for path in paths(&files).await {
        let file = root.join(path);
        assert_eq!(mode(&file), 0o600, "{file:?}");
        assert_eq!(mode(file.parent().unwrap()), 0o700, "{file:?}");
    }
    assert_eq!(mode(&root), 0o700);
}
