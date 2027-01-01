// SPDX-License-Identifier: Apache-2.0
//! Which versions of a table the views of a store hold, and what a `VACUUM` keeps for them.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::PrincipalKind;

use super::*;
#[cfg(feature = "streaming-state")]
use crate::mv::maintain::tests::{GROUPED, World, root};
use crate::mv::store::{
    CheckRecord, ENTRY_FORMAT_VERSION, MemoryMvStore, MvDefinition, MvEntry, MvFormat, MvOwner,
    MvState, MvStorage, PendingRoot, RefreshRecord, SourceMark, StoredMv,
};
use crate::runtime::EngineRuntime;
use crate::session::Session;

fn add(store: &MemoryMvStore, name: &str, state: MvState) {
    let entry = MvEntry {
        entry_format_version: ENTRY_FORMAT_VERSION,
        id: name.to_owned(),
        name: vec![name.to_owned()],
        owner: MvOwner::new("ann", None, PrincipalKind::User),
        definition: MvDefinition {
            query: "q".to_owned(),
            current_catalog: "c".to_owned(),
            current_namespace: Vec::new(),
            primary_key: Vec::new(),
            every: None,
            incremental: "AUTO".to_owned(),
            settings: std::collections::BTreeMap::new(),
        },
        storage: MvStorage::Lake {
            format: MvFormat::Delta,
            location: "file:///v".to_owned(),
            table_ident: None,
        },
        table_id: None,
        state,
    };
    assert!(store.create(entry).unwrap().is_some());
}

fn read(root: &str, table_id: &str, version: u64) -> MvState {
    let mark = SourceMark {
        table_id: table_id.to_owned(),
        version,
    };
    MvState {
        source_reads: BTreeMap::from([(root.to_owned(), mark)]),
        ..MvState::default()
    }
}

fn floors(store: &MemoryMvStore, table_id: &str) -> Vec<(u64, String)> {
    let found = history_floors(store, table_id).unwrap();
    found.into_iter().map(|f| (f.version, f.reader)).collect()
}

#[test]
fn floor_matches_recreated_table_by_id() {
    let store = MemoryMvStore::new();
    add(&store, "before", read("file:///t", "old", 7));
    add(&store, "moved", read("file:///elsewhere", "new", 3));
    add(&store, "after", read("file:///t", "new", 5));
    add(&store, "never_refreshed", MvState::default());
    let mut found = floors(&store, "new");
    found.sort();
    assert_eq!(
        found,
        [(3, "`moved`".to_owned()), (5, "`after`".to_owned())]
    );
    assert_eq!(floors(&store, "old"), [(7, "`before`".to_owned())]);
    assert_eq!(floors(&store, "other"), []);
}

#[test]
fn an_entry_without_marks_is_read_by_its_versions() {
    let versions = |at: &str| MvState {
        source_versions: BTreeMap::from([("file:///t".to_owned(), at.to_owned())]),
        ..MvState::default()
    };
    let store = MemoryMvStore::new();
    add(&store, "v", versions("t@4"));
    assert_eq!(floors(&store, "t"), [(4, "`v`".to_owned())]);
    // One that cannot be read may be the view that needs the files.
    add(&store, "w", versions("4"));
    history_floors(&store, "t").unwrap_err();
}

#[test]
fn an_unfinished_full_refresh_holds_what_it_began_at() {
    let pending = |version| PendingRoot {
        location: "file:///v/state".to_owned(),
        query_id: "q".to_owned(),
        def_fp: "f".to_owned(),
        deployment_version: None,
        reasons: Vec::new(),
        overwrite: true,
        source_rows: BTreeMap::new(),
        source_reads: read("file:///t", "t", version).source_reads,
        taken_over_at: Vec::new(),
    };
    let store = MemoryMvStore::new();
    let first = MvState {
        pending_root: Some(pending(4)),
        ..MvState::default()
    };
    add(&store, "first", first);
    assert_eq!(floors(&store, "t"), [(4, "`first`".to_owned())]);
    let again = MvState {
        pending_root: Some(pending(9)),
        ..read("file:///t", "t", 6)
    };
    add(&store, "again", again);
    let mut found = floors(&store, "t");
    found.sort();
    let again = || "`again`".to_owned();
    assert_eq!(
        found,
        [(4, "`first`".to_owned()), (6, again()), (9, again())]
    );
    assert_eq!(floors(&store, "other"), []);
}

/// A Delta write uses Tokio's blocking pool, so these tests need its runtime.
fn block_on<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// The number of rows `query` gives.
fn sql(session: &Session, query: &str) -> Result<usize, KrishivError> {
    let batches = block_on(async { session.sql(query).await?.collect().await })?;
    Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

fn data_files(table: &Path) -> BTreeSet<OsString> {
    let entries = std::fs::read_dir(table).unwrap();
    entries
        .map(|e| e.unwrap().file_name())
        .filter(|n| Path::new(n).extension().is_some_and(|x| x == "parquet"))
        .collect()
}

/// A table of two files at `<dir>/source` and the view `v`, `SELECT <select> FROM <the table> <rest>`, refreshed, then a commit that rewrites
/// the table into one new file.
fn view_behind_its_source(dir: &Path, session: &Session) -> PathBuf {
    let source = dir.join("source");
    let t = format!("delta.`{}`", source.display());
    let run = |text: &str| sql(session, text).unwrap();
    run(&format!("CREATE TABLE {t} (a INT) USING delta"));
    run(&format!("INSERT INTO {t} VALUES (1)"));
    run(&format!("INSERT INTO {t} VALUES (2)"));
    let (current_catalog, current_namespace) = session.state.catalog.position_parts();
    let definition = MvDefinition {
        query: format!("SELECT a FROM {t}"),
        current_catalog,
        current_namespace,
        primary_key: Vec::new(),
        every: None,
        incremental: "AUTO".to_owned(),
        settings: std::collections::BTreeMap::new(),
    };
    let (name, at) = (["v".to_owned()], dir.join("mv"));
    let created = session.create_materialized_view(&name, definition, &at);
    block_on(created).unwrap();
    run(&format!("INSERT OVERWRITE {t} VALUES (3)"));
    run("SET spark.databricks.delta.retentionDurationCheck.enabled = false");
    source
}

#[test]
fn vacuum_retain_zero_keeps_what_a_view_reads_until_its_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_behind_its_source(dir.path(), &session);
    let before = data_files(&source);
    assert_eq!(before.len(), 3);
    let vacuum = format!("VACUUM delta.`{}` RETAIN 0 HOURS", source.display());
    assert_eq!(sql(&session, &format!("{vacuum} DRY RUN")).unwrap(), 0);
    sql(&session, &vacuum).unwrap();
    assert_eq!(data_files(&source), before);

    sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap();
    sql(&session, &vacuum).unwrap();
    assert_eq!(data_files(&source).len(), 1);
}

/// A store whose views can be read one by one, but not listed.
#[derive(Default)]
struct NoList {
    views: MemoryMvStore,
    broken: AtomicBool,
    /// Every entry saved over an older one.
    replaced: Mutex<Vec<MvEntry>>,
}

impl MvStore for NoList {
    fn list(&self) -> Result<Vec<StoredMv>, KrishivError> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(crate::session::internal(
                "the views cannot be listed".to_owned(),
            ));
        }
        self.views.list()
    }

    fn get(&self, name: &[String]) -> Result<Option<StoredMv>, KrishivError> {
        self.views.get(name)
    }

    fn create(&self, entry: MvEntry) -> Result<Option<u64>, KrishivError> {
        self.views.create(entry)
    }

    fn replace(&self, entry: MvEntry, revision: u64) -> Result<Option<u64>, KrishivError> {
        let mut replaced = self.replaced.lock().unwrap_or_else(PoisonError::into_inner);
        replaced.push(entry.clone());
        drop(replaced);
        self.views.replace(entry, revision)
    }

    fn remove(&self, name: &[String]) -> Result<bool, KrishivError> {
        self.views.remove(name)
    }

    fn record(
        &self,
        name: &[String],
        id: &str,
        record: RefreshRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.views.record(name, id, record, keep)
    }

    fn history(&self, name: &[String]) -> Result<Vec<RefreshRecord>, KrishivError> {
        self.views.history(name)
    }

    fn record_check(
        &self,
        name: &[String],
        id: &str,
        record: CheckRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.views.record_check(name, id, record, keep)
    }

    fn checks(&self, name: &[String]) -> Result<Vec<CheckRecord>, KrishivError> {
        self.views.checks(name)
    }
}

#[test]
fn vacuum_fails_when_views_unreadable() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(NoList::default());
    let runtime = EngineRuntime::builder()
        .mv_store(Arc::clone(&store) as Arc<dyn MvStore>)
        .build()
        .unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    let source = view_behind_its_source(dir.path(), &session);
    sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap();
    let before = data_files(&source);
    let vacuum = format!("VACUUM delta.`{}` RETAIN 0 HOURS", source.display());
    store.broken.store(true, Ordering::Relaxed);
    let e = sql(&session, &vacuum).unwrap_err();
    assert!(e.to_string().contains("cannot be listed"), "{e}");
    assert_eq!(data_files(&source), before);
    store.broken.store(false, Ordering::Relaxed);
    sql(&session, &vacuum).unwrap();
    assert_eq!(data_files(&source).len(), 1);
}

/// A refresh crashed before its first epoch, and the one that takes it over reads a newer version. Should that one
/// crash after its commit, the log may have lost the older version by the next `VACUUM`.
#[cfg(feature = "streaming-state")]
#[test]
fn a_refresh_that_takes_over_holds_its_own_versions_too() {
    let store = Arc::new(NoList::default());
    let w = World::on(EngineRuntime::builder().mv_store(Arc::clone(&store) as Arc<dyn MvStore>));
    w.create("INCREMENTAL AUTO", GROUPED);
    let done = w.state();
    let query_id = uuid::Uuid::new_v4().to_string();
    let folder = Path::new(&root(&done).location).with_file_name(&query_id);
    let unfinished = PendingRoot {
        location: folder.to_str().unwrap().to_owned(),
        query_id: query_id.clone(),
        def_fp: done.plan_fp.clone().unwrap(),
        deployment_version: None,
        reasons: vec!["initial_refresh".to_owned()],
        overwrite: true,
        source_rows: root(&done).source_rows.clone(),
        source_reads: done.source_reads.clone(),
        taken_over_at: Vec::new(),
    };
    w.edit(|entry| {
        entry.state = MvState {
            pending_root: Some(unfinished),
            ..MvState::default()
        };
    });
    w.ok("INSERT INTO s VALUES (3, 30)");
    store.replaced.lock().unwrap().clear();

    w.refresh(GROUPED);
    let state = w.state();
    assert_eq!(root(&state).query_id, query_id);
    let (began, now) = (
        done.source_reads.values().next().unwrap(),
        state.source_reads.values().next().unwrap(),
    );
    assert!(began.version < now.version);
    // The entry as a crash during the run leaves it.
    let left = MemoryMvStore::new();
    let running = store.replaced.lock().unwrap().iter().rev().find_map(|e| {
        let pending = e.state.pending_root.is_some();
        pending.then(|| e.clone())
    });
    left.create(running.unwrap()).unwrap();
    let held: Vec<u64> = floors(&left, &now.table_id)
        .into_iter()
        .map(|f| f.0)
        .collect();
    assert_eq!(held, [began.version, now.version]);
}
