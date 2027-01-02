// SPDX-License-Identifier: Apache-2.0
//! The views outlive the process; a change is whole or absent; a newer file is refused.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use krishiv_common::PrincipalKind;

use krishiv_session::mv::store::{
    CheckOutcome, CheckRecord, ENTRY_FORMAT_VERSION, MvDefinition, MvEntry, MvFormat, MvOwner,
    MvState, MvStorage, MvStore, RefreshOutcome, RefreshRecord, RefreshTrigger,
};
use rusqlite::Connection;

use crate::sqlite::SqliteCatalog;

fn open(path: &Path) -> SqliteCatalog {
    SqliteCatalog::open("mv", path, false).expect("open")
}

fn entry(id: &str, name: &[&str]) -> MvEntry {
    MvEntry {
        entry_format_version: ENTRY_FORMAT_VERSION,
        id: id.to_owned(),
        name: name.iter().map(|p| (*p).to_owned()).collect(),
        owner: MvOwner::new("ann", None, PrincipalKind::User),
        definition: MvDefinition {
            query: "SELECT 1".to_owned(),
            current_catalog: "spark_catalog".to_owned(),
            current_namespace: vec!["default".to_owned()],
            primary_key: Vec::new(),
            every: None,
            incremental: "AUTO".to_owned(),
            settings: std::collections::BTreeMap::default(),
        },
        storage: MvStorage::Lake {
            format: MvFormat::Delta,
            location: "file:///lake/v".to_owned(),
            table_ident: None,
        },
        table_id: None,
        state: MvState::default(),
    }
}

fn record(started_us: i64) -> RefreshRecord {
    RefreshRecord {
        started_us,
        duration_us: 5,
        trigger: RefreshTrigger::Manual,
        reasons: Vec::new(),
        source_versions: BTreeMap::new(),
        outcome: RefreshOutcome::Skipped,
        data_time_before_us: None,
        data_time_after_us: None,
        plan_error: None,
        cost: None,
        rows_are_a_sum: false,
    }
}

fn check(started_us: i64) -> CheckRecord {
    CheckRecord {
        started_us,
        duration_us: 5,
        table_version: Some(1),
        source_versions: BTreeMap::new(),
        rows: 2,
        outcome: CheckOutcome::Clean,
    }
}

fn checked(store: &SqliteCatalog, name: &[String]) -> Vec<i64> {
    let checks = store.checks(name).expect("checks");
    checks.iter().map(|r| r.started_us).collect()
}

fn starts(store: &SqliteCatalog, name: &[String]) -> Vec<i64> {
    let history = store.history(name).expect("history");
    history.iter().map(|r| r.started_us).collect()
}

#[test]
fn views_and_history_survive_a_restart() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("catalog.db");
    let v = entry("mv-1", &["c", "d", "v"]);
    let store = open(&path);
    let first = store.create(v.clone()).expect("create").expect("free name");
    assert_eq!(store.create(v.clone()).expect("create"), None);
    for i in 0..4 {
        store.record(&v.name, "mv-1", record(i), 3).expect("record");
    }
    store
        .record(&v.name, "other", record(9), 3)
        .expect("record");
    for i in 0..3 {
        store
            .record_check(&v.name, "mv-1", check(i), 2)
            .expect("check");
    }
    store
        .record_check(&v.name, "other", check(9), 2)
        .expect("check");
    drop(store);

    let store = open(&path);
    let held = store.get(&v.name).expect("get").expect("kept");
    assert_eq!((&held.entry, held.revision), (&v, first));
    assert_eq!(starts(&store, &v.name), [1, 2, 3]);
    assert_eq!(checked(&store, &v.name), [1, 2]);

    assert!(store.remove(&v.name).expect("remove"));
    assert!(!store.remove(&v.name).expect("remove"));
    assert_eq!(starts(&store, &v.name), Vec::<i64>::new());
    assert_eq!(checked(&store, &v.name), Vec::<i64>::new());
    let again = store.create(v).expect("create").expect("free name");
    assert!(again > first, "a view made again repeats no revision");
}

#[test]
fn a_replace_needs_the_revision_it_read() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("catalog.db");
    let (one, two) = (open(&path), open(&path));
    let mut v = entry("mv-1", &["c", "d", "v"]);
    assert_eq!(one.replace(v.clone(), 1).expect("replace"), None);
    let read = one.create(v.clone()).expect("create").expect("free name");
    v.state.epoch = 1;
    let next = two
        .replace(v.clone(), read)
        .expect("replace")
        .expect("current");
    v.state.epoch = 2;
    assert_eq!(one.replace(v.clone(), read).expect("replace"), None);
    let held = one.get(&v.name).expect("get").expect("kept");
    assert_eq!((held.entry.state.epoch, held.revision), (1, next));
}

#[test]
fn an_entry_replaced_under_another_id_starts_without_records() {
    let dir = tempfile::tempdir().expect("dir");
    let store = open(&dir.path().join("catalog.db"));
    let mut v = entry("mv-1", &["c", "d", "v"]);
    let first = store.create(v.clone()).expect("create").expect("free name");
    store.record(&v.name, "mv-1", record(1), 3).expect("record");
    store
        .record_check(&v.name, "mv-1", check(1), 3)
        .expect("check");
    let next = store.replace(v.clone(), first).expect("replace");
    v.id = "mv-2".to_owned();
    // A replace that loses the race removes nothing.
    assert_eq!(store.replace(v.clone(), first).expect("replace"), None);
    assert_eq!(starts(&store, &v.name), [1]);
    assert_eq!(checked(&store, &v.name), [1]);
    let replaced = store.replace(v.clone(), next.expect("current"));
    assert!(replaced.expect("replace").is_some());
    assert_eq!(starts(&store, &v.name), Vec::<i64>::new());
    assert_eq!(checked(&store, &v.name), Vec::<i64>::new());
}

#[test]
fn the_list_is_ordered_by_the_parts_of_the_name() {
    let dir = tempfile::tempdir().expect("dir");
    let store = open(&dir.path().join("catalog.db"));
    for name in [["c", "a b", "v"], ["c", "a", "v"]] {
        store.create(entry(name[1], &name)).expect("create");
    }
    let ids: Vec<String> = store
        .list()
        .expect("list")
        .into_iter()
        .map(|v| v.entry.id)
        .collect();
    assert_eq!(ids, ["a", "a b"]);
}

#[test]
fn two_servers_over_one_file_share_one_schedule() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("catalog.db");
    let (one, two) = (open(&path), open(&path));
    let lease = |store: &SqliteCatalog, holder: &str, now, length| {
        store.lease_schedule(holder, now, length).expect("lease")
    };
    assert!(lease(&one, "a", 0, 10));
    assert!(!lease(&two, "b", 9, 10));
    assert!(lease(&one, "a", 9, 10));
    assert!(!lease(&two, "b", 18, 10));
    assert!(lease(&two, "b", 19, 10));
    assert!(!lease(&one, "a", 20, 0));
    assert!(lease(&two, "b", 20, 0));
    assert!(lease(&one, "a", 20, 10));
}

#[test]
fn a_version_3_file_gains_the_schedule_and_keeps_its_views() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("catalog.db");
    let v = entry("mv-1", &["c", "d", "v"]);
    open(&path).create(v.clone()).expect("create");
    let raw = Connection::open(&path).expect("raw");
    raw.execute("DROP TABLE mv_schedule", []).expect("drop");
    raw.pragma_update(None, "user_version", 3).expect("version");
    drop(raw);

    let store = open(&path);
    assert!(store.lease_schedule("a", 0, 10).expect("lease"));
    let held = store.get(&v.name).expect("get").expect("kept");
    assert_eq!(held.entry, v);
}

#[test]
fn a_newer_entry_and_a_newer_file_are_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("catalog.db");
    let store = open(&path);
    let mut v = entry("mv-1", &["c", "d", "v"]);
    v.entry_format_version = ENTRY_FORMAT_VERSION + 1;
    store.create(v.clone()).expect("create");
    let error = store.get(&v.name).expect_err("newer entry");
    assert!(
        error.to_string().contains("KRISHIV_MV_CATALOG_UNREADABLE"),
        "{error}"
    );
    drop(store);
    Connection::open(&path)
        .expect("raw")
        .pragma_update(None, "user_version", 99)
        .expect("version");
    assert!(SqliteCatalog::open("mv", &path, false).is_err());
}

/// The body of the child process below: makes view after view, each with a record, until it is killed.
#[test]
fn child_writer() {
    let Ok(path) = std::env::var("KRISHIV_MV_CHILD_PATH") else {
        return;
    };
    let store = open(Path::new(&path));
    for i in 0..usize::MAX {
        let id = format!("mv-{i}");
        let v = entry(&id, &["c", "d", &id]);
        store.create(v.clone()).expect("create");
        store.record(&v.name, &id, record(0), 1).expect("record");
    }
}

/// Killed on drop, so a failed assertion does not leave the unbounded writer running.
struct Victim(Child);

impl Drop for Victim {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn a_process_killed_in_the_middle_of_a_change_leaves_whole_views() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("catalog.db");
    let observer = open(&path);
    let child = Command::new(std::env::current_exe().expect("exe"))
        .args(["--exact", "sqlite::mvs::tests::child_writer", "--nocapture"])
        .env("KRISHIV_MV_CHILD_PATH", &path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn");
    let mut victim = Victim(child);
    let deadline = Instant::now() + Duration::from_secs(60);
    while observer.list().expect("list").len() < 5 {
        assert!(Instant::now() < deadline, "the child made no views");
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(observer);
    victim.0.kill().expect("kill");
    victim.0.wait().expect("wait");

    let store = open(&path);
    let views = store.list().expect("every view decodes");
    let last = views.iter().map(|v| v.revision).max().expect("views");
    assert_eq!(last, views.len() as u64, "a revision per committed view");
    let next = store
        .create(entry("after", &["c", "d", "after"]))
        .expect("create");
    assert_eq!(next, Some(last + 1));
}
