// SPDX-License-Identifier: Apache-2.0
//! `CREATE MATERIALIZED VIEW` from SQL: what it stores, what it refuses, and what a failure leaves.

use std::sync::Arc;

use arrow_array::RecordBatch;
use krishiv_common::error::{ErrorClass, KrishivError};

use super::*;
use crate::mv::refresh::tests::sql;
use crate::mv::store::{MemoryMvStore, MvState};

/// A session of its own process, as far as its catalog goes, over the warehouse in `dir` and the view records `store`.
fn session_on(dir: &Path, store: Arc<dyn MvStore>) -> Session {
    let runtime = crate::EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.join("wh").to_str().unwrap())
        .mv_store(store)
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

struct World {
    dir: tempfile::TempDir,
    session: Session,
}

impl World {
    /// A session with its own warehouse and the Delta table `src (a INT, b STRING)` of two rows.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let session = session_on(dir.path(), Arc::new(MemoryMvStore::new()));
        let w = Self { dir, session };
        w.ok("CREATE TABLE src (a INT, b STRING) USING delta");
        w.ok("INSERT INTO src VALUES (1, 'x'), (2, 'y')");
        w
    }

    fn ok(&self, text: &str) -> usize {
        sql(&self.session, text)
            .unwrap_or_else(|e| panic!("{text}: {e}"))
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    fn err(&self, text: &str) -> KrishivError {
        match sql(&self.session, text) {
            Ok(_) => panic!("{text}: expected an error"),
            Err(e) => e,
        }
    }

    fn class(&self, text: &str) -> ErrorClass {
        self.err(text).error_class()
    }

    fn definition(&self, view: &str) -> Option<MvDefinition> {
        let name = self.session.mv_name(&[view.to_owned()]);
        let store = &self.session.runtime().mvs.store;
        store.get(&name).unwrap().map(|s| s.entry.definition)
    }

    /// Neither the catalog, the view store nor the warehouse knows `view`.
    fn assert_absent(&self, view: &str) {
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
