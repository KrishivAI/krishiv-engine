// SPDX-License-Identifier: Apache-2.0
//! `CREATE MATERIALIZED VIEW` from SQL: what it stores, what it refuses, and what a failure leaves.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use krishiv_common::error::{ErrorClass, KrishivError};

use super::*;
use crate::mv::refresh::tests::sql;
use crate::mv::store::{CheckRecord, MemoryMvStore, MvState, RefreshRecord, StoredMv};

/// A session of its own process, as far as its catalog goes, over the warehouse in `dir` and the view records `store`.
fn session_on(dir: &Path, store: Arc<dyn MvStore>) -> Session {
    session_with(dir, store, &[])
}

/// [`session_on`] on a server started with `settings`.
fn session_with(dir: &Path, store: Arc<dyn MvStore>, settings: &[(&str, &str)]) -> Session {
    let mut runtime = crate::EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.join("wh").to_str().unwrap())
        .mv_store(store);
    for (key, value) in settings {
        runtime = runtime.config(*key, *value);
    }
    let runtime = runtime.build().unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

pub(in crate::mv) struct World {
    pub(in crate::mv) dir: tempfile::TempDir,
    pub(in crate::mv) session: Session,
}

impl World {
    /// A session with its own warehouse and the Delta table `src (a INT, b STRING)` of two rows.
    pub(in crate::mv) fn new() -> Self {
        Self::with(&[])
    }

    /// [`Self::new`] on a server started with `settings`.
    pub(in crate::mv) fn with(settings: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let session = session_with(dir.path(), Arc::new(MemoryMvStore::new()), settings);
        let w = Self { dir, session };
        w.ok("CREATE TABLE src (a INT, b STRING) USING delta");
        w.ok("INSERT INTO src VALUES (1, 'x'), (2, 'y')");
        w
    }

    pub(in crate::mv) fn ok(&self, text: &str) -> usize {
        sql(&self.session, text)
            .unwrap_or_else(|e| panic!("{text}: {e}"))
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    pub(in crate::mv) fn err(&self, text: &str) -> KrishivError {
        match sql(&self.session, text) {
            Ok(_) => panic!("{text}: expected an error"),
            Err(e) => e,
        }
    }

    pub(in crate::mv) fn class(&self, text: &str) -> ErrorClass {
        self.err(text).error_class()
    }

    pub(in crate::mv) fn definition(&self, view: &str) -> Option<MvDefinition> {
        let name = self.session.mv_name(&[view.to_owned()]);
        let store = &self.session.runtime().mvs.store;
        store.get(&name).unwrap().map(|s| s.entry.definition)
    }

    /// Neither the catalog, the view store nor the warehouse knows `view`.
    pub(in crate::mv) fn assert_absent(&self, view: &str) {
        let store = &self.session.state.catalog.store;
        assert!(store.table("default", view).is_none(), "{view}");
        assert!(self.definition(view).is_none(), "{view}");
        assert!(!self.dir.path().join("wh").join(view).exists(), "{view}");
    }
}

#[test]
fn a_view_is_created_filled_and_refreshed_by_name() {
    let w = World::new();
    w.ok(
        "CREATE MATERIALIZED VIEW V PRIMARY KEY (A) INCREMENTAL AUTO COMMENT 'mine' \
          AS SELECT a, upper(b) AS c FROM src",
    );
    assert_eq!(w.ok("SELECT * FROM v WHERE c IN ('X', 'Y')"), 2);
    let definition = w.definition("v").unwrap();
    assert_eq!(definition.query, "SELECT a, upper(b) AS c FROM src");
    assert_eq!(definition.primary_key, ["a"]);
    assert_eq!(definition.incremental, "auto");
    let table = w.session.state.catalog.store.table("default", "v").unwrap();
    assert_eq!(table.comment.as_deref(), Some("mine"));

    w.ok("INSERT INTO src VALUES (3, 'z')");
    assert_eq!(w.ok("SELECT * FROM v"), 2);
    w.ok("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v"), 3);
}

#[test]
fn a_server_can_leave_views_to_its_pipelines() {
    const KEY: &str = "krishiv.ivm.sessionStatements.enabled";
    let w = World::with(&[(KEY, "false")]);
    for (text, statement) in [
        (
            "CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src",
            "CREATE MATERIALIZED VIEW",
        ),
        (
            "CREATE MATERIALIZED VIEW v AS SELECT a FROM src",
            "CREATE MATERIALIZED VIEW",
        ),
        (
            "CREATE STREAMING TABLE v AS SELECT a FROM src",
            "CREATE STREAMING TABLE",
        ),
        ("REFRESH MATERIALIZED VIEW v", "REFRESH MATERIALIZED VIEW"),
    ] {
        let e = w.err(text);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivMvSessionStatementsDisabled,
            "{text}: {e}"
        );
        assert!(e.to_string().contains(statement), "{e}");
    }
    w.assert_absent("v");

    // A session cannot lift it.
    for text in [format!("SET {KEY} = true"), format!("RESET {KEY}")] {
        assert_eq!(
            w.class(&text),
            ErrorClass::CannotModifyStaticConfig,
            "{text}"
        );
    }
    assert_eq!(
        w.class("REFRESH MATERIALIZED VIEW v"),
        ErrorClass::KrishivMvSessionStatementsDisabled
    );
}

#[test]
fn a_view_in_another_schema_is_found_there() {
    let w = World::new();
    w.ok("CREATE SCHEMA s");
    w.ok("CREATE MATERIALIZED VIEW s.v REFRESH MANUAL AS SELECT a FROM src");
    w.ok("INSERT INTO src VALUES (3, 'z')");
    w.ok("REFRESH MATERIALIZED VIEW s.v");
    assert_eq!(w.ok("SELECT * FROM s.v"), 3);
    assert_eq!(
        w.class("CREATE MATERIALIZED VIEW nowhere.v INCREMENTAL AUTO AS SELECT 1 AS a"),
        ErrorClass::SchemaNotFound
    );
}

#[test]
fn a_taken_name_is_refused_or_left_alone() {
    let w = World::new();
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    let again = "INCREMENTAL AUTO AS SELECT 1 AS other";
    for name in ["v", "src"] {
        assert_eq!(
            w.class(&format!("CREATE MATERIALIZED VIEW {name} {again}")),
            ErrorClass::TableOrViewAlreadyExists,
            "{name}"
        );
        w.ok(&format!(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS {name} {again}"
        ));
    }
    assert_eq!(w.definition("v").unwrap().query, "SELECT a FROM src");
    assert!(w.definition("src").is_none());
}

#[test]
fn clauses_that_do_not_run_yet_are_refused_by_name() {
    let w = World::new();
    for (create, clauses, named) in [
        ("CREATE OR REPLACE", "INCREMENTAL AUTO", "OR REPLACE"),
        ("CREATE", "REFRESH EVERY '1 hour'", "REFRESH EVERY"),
        ("CREATE", "USING iceberg INCREMENTAL AUTO", "USING"),
        (
            "CREATE",
            "PARTITIONED BY (a) INCREMENTAL AUTO",
            "PARTITIONED BY",
        ),
        (
            "CREATE",
            "TBLPROPERTIES ('k'='v') INCREMENTAL AUTO",
            "TBLPROPERTIES",
        ),
    ] {
        let text = format!("{create} MATERIALIZED VIEW v {clauses} AS SELECT a FROM src");
        let e = w.err(&text);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{text}: {e}"
        );
        assert!(e.to_string().contains(named), "{text}: {e}");
        w.assert_absent("v");
    }
    // Spark's own form keeps Spark's refusal.
    assert_eq!(
        w.class("CREATE MATERIALIZED VIEW v AS SELECT a FROM src"),
        ErrorClass::UnsupportedFeatureCreatePipelineDatasetQueryExecution
    );
}

#[test]
fn a_query_no_view_can_store_leaves_nothing() {
    let w = World::new();
    w.ok("CREATE TEMPORARY VIEW tv AS SELECT 1 AS a");
    for (clauses, query, class) in [
        (
            "INCREMENTAL AUTO",
            "SELECT a, a FROM src",
            ErrorClass::ColumnAlreadyExists,
        ),
        (
            "INCREMENTAL AUTO",
            "SELECT a, b AS A FROM src",
            ErrorClass::ColumnAlreadyExists,
        ),
        (
            "PRIMARY KEY (zz)",
            "SELECT a FROM src",
            ErrorClass::UnresolvedColumnWithSuggestion,
        ),
        (
            "INCREMENTAL AUTO",
            "SELECT a FROM tv",
            ErrorClass::InvalidTempObjReference,
        ),
        (
            "INCREMENTAL AUTO",
            "SELECT a FROM missing",
            ErrorClass::TableOrViewNotFound,
        ),
        (
            "INCREMENTAL ALWAYS",
            "SELECT a FROM src LIMIT 1",
            ErrorClass::KrishivMvNotIncrementalizable,
        ),
    ] {
        let text = format!("CREATE MATERIALIZED VIEW v {clauses} AS {query}");
        let e = w.err(&text);
        assert_eq!(e.error_class(), class, "{text}: {e}");
        w.assert_absent("v");
    }
}

#[test]
fn a_directory_in_the_way_is_refused_and_kept() {
    let w = World::new();
    let location = w.dir.path().join("wh").join("v");
    std::fs::create_dir_all(&location).unwrap();
    std::fs::write(location.join("theirs"), "x").unwrap();
    assert_eq!(
        w.class("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src"),
        ErrorClass::LocationAlreadyExists
    );
    assert!(location.join("theirs").exists());
    assert!(w.definition("v").is_none());
}

#[test]
fn a_failed_first_refresh_is_retried_by_refresh() {
    let w = World::new();
    w.ok("INSERT INTO src VALUES (0, 'zero')");
    w.err(
        "CREATE MATERIALIZED VIEW v INCREMENTAL AUTO \
         AS SELECT CAST(raise_error('zero') AS INT) AS q FROM src WHERE a = 0",
    );
    assert!(w.definition("v").is_some());
    w.ok("DELETE FROM src WHERE a = 0");
    w.ok("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v"), 0);
}

#[test]
fn a_dropped_view_can_be_created_again() {
    let w = World::new();
    let create = "CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src";
    w.ok(create);
    w.ok("DROP TABLE v");
    w.ok(create);
    assert_eq!(w.ok("SELECT * FROM v"), 2);
}

/// A refresh by a session whose temporary view hides the source would fill the view for everyone with its rows.
#[test]
fn a_refresh_does_not_read_a_temporary_view_made_later() {
    let w = World::new();
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    w.ok("CREATE TEMPORARY VIEW src AS SELECT 7 AS a");
    for refresh in [
        "REFRESH MATERIALIZED VIEW v",
        "REFRESH MATERIALIZED VIEW v FULL",
    ] {
        assert_eq!(
            w.class(refresh),
            ErrorClass::InvalidTempObjReference,
            "{refresh}"
        );
        assert_eq!(w.ok("SELECT * FROM v WHERE a < 3"), 2);
    }
    w.ok("DROP VIEW src");
    w.ok("INSERT INTO src VALUES (3, 'z')");
    w.ok("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v"), 3);
}

/// A table that takes the name of a dropped view later is nobody's view.
#[test]
fn a_dropped_view_leaves_no_record() {
    let w = World::new();
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    w.ok("DROP TABLE v");
    w.assert_absent("v");
    w.ok("CREATE TABLE v (a INT) USING delta");
    w.ok("INSERT INTO v VALUES (9)");
    w.err("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v WHERE a = 9"), 1);
}

/// A view over the files of `src`, which a session of another process can read too.
fn create_over_path(w: &World) -> String {
    let src = w.dir.path().join("wh").join("src");
    format!(
        "CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM delta.`{}`",
        src.display()
    )
}

/// Two processes may share the view records and not the catalog. A record whose view has no table yet may be of a view
/// the other one is creating, so a second `CREATE` of the name does not take it.
#[test]
fn a_view_without_a_table_keeps_its_name_in_another_runtime() {
    let w = World::new();
    let create = create_over_path(&w);
    w.ok(&create);
    let store = Arc::clone(&w.session.runtime().mvs.store);
    let name = w.session.mv_name(&["v".to_owned()]);
    let place = w.dir.path().join("wh").join("v");
    // As the first session left it right after it recorded the view.
    std::fs::remove_dir_all(&place).unwrap();
    let mut first = store.get(&name).unwrap().unwrap();
    first.entry.table_id = None;
    first.entry.state = MvState::default();
    let written = store.replace(first.entry.clone(), first.revision).unwrap();
    assert!(written.is_some());

    let other = session_on(w.dir.path(), Arc::clone(&store));
    let refused = sql(&other, &create).unwrap_err();
    assert_eq!(refused.error_class(), ErrorClass::TableOrViewAlreadyExists);
    assert_eq!(store.get(&name).unwrap().unwrap().entry, first.entry);
    assert!(other.state.catalog.store.table("default", "v").is_none());
    assert!(!place.exists());
    // Its owner completes it, from either session.
    sql(&other, "REFRESH MATERIALIZED VIEW v").unwrap();
    assert_eq!(w.ok("SELECT * FROM v"), 2);
}

/// The record of a view whose table was there and is gone gives way to a new view, which starts without its history.
#[test]
fn a_record_whose_table_is_gone_gives_way_to_a_new_view() {
    let w = World::new();
    let create = create_over_path(&w);
    w.ok(&create);
    let store = Arc::clone(&w.session.runtime().mvs.store);
    let name = w.session.mv_name(&["v".to_owned()]);
    let old = store.get(&name).unwrap().unwrap().entry;
    std::fs::remove_dir_all(w.dir.path().join("wh").join("v")).unwrap();

    let other = session_on(w.dir.path(), Arc::clone(&store));
    sql(&other, &create).unwrap();
    let new = store.get(&name).unwrap().unwrap().entry;
    assert_ne!(new.id, old.id);
    assert_eq!(store.history(&name).unwrap().len(), 1);
}

/// The warehouse may be written as `missing/../wh`: reads and writes fold that in the text, while the file system says
/// there is no such directory. The live view of another session is not taken for one whose table is gone.
#[test]
fn a_live_view_keeps_its_name_however_the_warehouse_is_written() {
    let w = World::new();
    let create = create_over_path(&w);
    w.ok(&create);
    let store = Arc::clone(&w.session.runtime().mvs.store);
    let name = w.session.mv_name(&["v".to_owned()]);
    let old = store.get(&name).unwrap().unwrap().entry;

    let other = session_on(&w.dir.path().join("missing").join(".."), Arc::clone(&store));
    let warehouse = other.warehouse_dir().unwrap();
    assert!(
        warehouse
            .components()
            .any(|c| c == std::path::Component::ParentDir)
    );
    // As another process does that looked for the directory just before the first one made it.
    let location = crate::store::managed_location(&warehouse, "default", "v");
    let entry = MvEntry {
        id: "another".to_owned(),
        ..old.clone()
    };
    let refused = other.record_new_view(entry, &location).unwrap_err();
    assert_eq!(refused.error_class(), ErrorClass::TableOrViewAlreadyExists);
    assert_eq!(
        sql(&other, &create).unwrap_err().error_class(),
        ErrorClass::LocationAlreadyExists
    );
    assert_eq!(store.get(&name).unwrap().unwrap().entry, old);
    // The drop finds the record of a view by the same directory.
    let table = crate::store::CatalogTable {
        location,
        ..w.session
            .state
            .catalog
            .store
            .table("default", "v")
            .unwrap()
            .as_ref()
            .clone()
    };
    assert_eq!(views_in(store.as_ref(), &table).unwrap(), [name]);
}

#[test]
fn a_dropped_schema_takes_the_records_of_its_views() {
    let w = World::new();
    w.ok("CREATE SCHEMA s");
    w.ok("CREATE MATERIALIZED VIEW s.v INCREMENTAL AUTO AS SELECT a FROM src");
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    w.ok("DROP SCHEMA s CASCADE");
    let store = &w.session.runtime().mvs.store;
    let left: Vec<_> = (store.list().unwrap().into_iter())
        .map(|stored| stored.entry.name)
        .collect();
    assert_eq!(left, [w.session.mv_name(&["v".to_owned()])]);
    w.ok("CREATE SCHEMA s");
    w.ok("CREATE TABLE s.v (a INT) USING delta");
    w.err("REFRESH MATERIALIZED VIEW s.v");
}

#[test]
fn a_view_is_not_renamed() {
    let w = World::new();
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    // Its table is a Delta table, and no Delta table is renamed.
    assert_eq!(
        w.class("ALTER TABLE v RENAME TO other"),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert_eq!(w.ok("SELECT * FROM v"), 2);
    w.ok("REFRESH MATERIALIZED VIEW v");
    // A table of files is, beside a view.
    w.ok("CREATE TABLE plain (a INT) USING parquet");
    w.ok("ALTER TABLE plain RENAME TO moved");
}

/// View records that cannot be listed while `down` is set.
#[derive(Default)]
struct Unlisted {
    records: MemoryMvStore,
    down: AtomicBool,
}

impl MvStore for Unlisted {
    fn get(&self, name: &[String]) -> Result<Option<StoredMv>, KrishivError> {
        self.records.get(name)
    }

    fn list(&self) -> Result<Vec<StoredMv>, KrishivError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(krishiv_common::error::InternalError {
                message: "the view records are unavailable".to_owned(),
            }
            .into());
        }
        self.records.list()
    }

    fn create(&self, entry: MvEntry) -> Result<Option<u64>, KrishivError> {
        self.records.create(entry)
    }

    fn replace(&self, entry: MvEntry, revision: u64) -> Result<Option<u64>, KrishivError> {
        self.records.replace(entry, revision)
    }

    fn remove(&self, name: &[String]) -> Result<bool, KrishivError> {
        self.records.remove(name)
    }

    fn record(
        &self,
        name: &[String],
        id: &str,
        record: RefreshRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.records.record(name, id, record, keep)
    }

    fn history(&self, name: &[String]) -> Result<Vec<RefreshRecord>, KrishivError> {
        self.records.history(name)
    }

    fn record_check(
        &self,
        name: &[String],
        id: &str,
        record: CheckRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.records.record_check(name, id, record, keep)
    }

    fn checks(&self, name: &[String]) -> Result<Vec<CheckRecord>, KrishivError> {
        self.records.checks(name)
    }
}

/// A drop that fails because the view records cannot be read has removed nothing, also of a table that is no view.
#[test]
fn a_drop_that_cannot_read_the_view_records_removes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Unlisted::default());
    let session = session_on(dir.path(), Arc::clone(&store) as Arc<dyn MvStore>);
    let w = World { dir, session };
    w.ok("CREATE SCHEMA s");
    w.ok("CREATE TABLE plain (a INT) USING delta");
    w.ok("INSERT INTO plain VALUES (1), (2)");
    w.ok("CREATE TABLE s.plain (a INT) USING delta");
    w.ok("INSERT INTO s.plain VALUES (3)");

    store.down.store(true, Ordering::SeqCst);
    assert_eq!(w.class("DROP TABLE plain"), ErrorClass::InternalError);
    assert_eq!(w.class("DROP SCHEMA s CASCADE"), ErrorClass::InternalError);
    assert_eq!(w.ok("SELECT * FROM plain"), 2);
    assert_eq!(w.ok("SELECT * FROM s.plain"), 1);

    store.down.store(false, Ordering::SeqCst);
    w.ok("DROP TABLE plain");
    w.ok("DROP SCHEMA s CASCADE");
    w.assert_absent("plain");
}
