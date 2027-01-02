// SPDX-License-Identifier: Apache-2.0
//! Views kept up to date from their sources' changes: after each refresh the view holds what its query gives,
//! and the entry says which state the next refresh goes on from.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};

use super::STATE_DIR;
use crate::mv::refresh::ViewWritten;
use crate::mv::refresh::tests::{block_on, sql};
use crate::mv::store::{MvEntry, MvState, PendingRoot, RefreshOutcome, RootRef};
use crate::session::Session;

/// The rows as text, so that the batch layout and nullability of the schema do not count.
fn texts(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let options = FormatOptions::new().with_null("NULL");
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column, &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            rows.push(columns.iter().map(|c| c.value(row).to_string()).collect());
        }
    }
    rows
}

struct World {
    dir: tempfile::TempDir,
    session: Session,
}

impl World {
    /// Two tables, `s (k, v)` and `d (k, name)`, with a change data feed: a view follows
    /// removed rows through it. Krishiv removes only whole partitions of such a table.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let runtime = crate::EngineRuntime::builder()
            .config(
                "spark.sql.warehouse.dir",
                dir.path().join("wh").to_str().unwrap(),
            )
            .build()
            .unwrap();
        let session = Session::builder().runtime(runtime).build().unwrap();
        let w = Self { dir, session };
        w.ok(&format!(
            "CREATE TABLE s (k INT, v INT) USING delta PARTITIONED BY (k) {FEED}"
        ));
        w.ok("INSERT INTO s VALUES (1, 10), (1, 11), (2, 20)");
        w.ok(&format!(
            "CREATE TABLE d (k INT, name STRING) USING delta {FEED}"
        ));
        w.ok("INSERT INTO d VALUES (1, 'one'), (2, 'two')");
        w
    }

    fn ok(&self, text: &str) -> Vec<RecordBatch> {
        sql(&self.session, text).unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    fn create(&self, clauses: &str, query: &str) {
        self.ok(&format!("CREATE MATERIALIZED VIEW v {clauses} AS {query}"));
    }

    /// Refreshes `v`, compares it with `query`, and returns the reasons in the history: none is incremental.
    fn refresh(&self, query: &str) -> Vec<String> {
        self.ok("REFRESH MATERIALIZED VIEW v");
        self.assert_holds(query);
        let store = &self.session.runtime().mvs.store;
        let name = self.session.mv_name(&["v".to_owned()]);
        store.history(&name).unwrap().pop().unwrap().reasons
    }

    fn assert_holds(&self, query: &str) {
        let sorted = |query: &str| {
            let rows = self.ok(&format!("SELECT * FROM ({query}) ORDER BY ALL"));
            texts(&rows)
        };
        assert_eq!(sorted("SELECT * FROM v"), sorted(query));
    }

    /// Keeps the rows of `v` in the session and removes its data files: only the kept rows answer a read.
    fn cache_only(&self) {
        self.ok("CACHE TABLE v");
        let mut removed = 0;
        for file in std::fs::read_dir(self.dir.path().join("wh/v")).unwrap() {
            let file = file.unwrap().path();
            if file.extension().is_some_and(|e| e == "parquet") {
                std::fs::remove_file(file).unwrap();
                removed += 1;
            }
        }
        assert!(removed > 0);
        // The footer cache holds files as small as these whole, and would serve a fresh scan of the deleted files.
        // Without it only the view's cached rows can answer, so a read that succeeds after this is a stale one.
        self.session.state.io.cache().clear();
        self.ok("SELECT * FROM v");
    }

    fn state(&self) -> MvState {
        let mut state = None;
        self.edit(|entry| state = Some(entry.state.clone()));
        state.unwrap()
    }

    fn edit(&self, edit: impl FnOnce(&mut MvEntry)) {
        let store = &self.session.runtime().mvs.store;
        let name = self.session.mv_name(&["v".to_owned()]);
        let mut stored = store.get(&name).unwrap().unwrap();
        edit(&mut stored.entry);
        let saved = store.replace(stored.entry, stored.revision).unwrap();
        assert!(saved.is_some());
    }
}

fn root(state: &MvState) -> &RootRef {
    state.root.as_ref().expect("the refresh saved its state")
}

const FEED: &str = "TBLPROPERTIES (delta.enableChangeDataFeed = true)";
const GROUPED: &str = "SELECT k, count(*) AS n, sum(v) AS total FROM s GROUP BY k";

#[test]
fn a_grouped_view_follows_its_source() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.assert_holds(GROUPED);
    let first = w.state();
    let folder = w.dir.path().join("wh/v").join(STATE_DIR);
    assert!(folder.join(&root(&first).query_id).is_dir());
    assert!(first.pending_root.is_none());

    for change in [
        "INSERT INTO s VALUES (2, 21), (3, 30)",
        "DELETE FROM s WHERE k = 2",
        "INSERT INTO s VALUES (2, 5)",
        "DELETE FROM s WHERE k = 1",
    ] {
        w.ok(change);
        assert_eq!(w.refresh(GROUPED), [""; 0], "{change}");
        // The lineage names the tables this refresh read, not those of the first one.
        let state = w.state();
        assert!(!state.source_tables.is_empty());
        assert_eq!(state.source_tables, state.source_versions, "{change}");
    }
    let last = w.state();
    assert_eq!(root(&last).query_id, root(&first).query_id);
    assert!(root(&last).epoch > root(&first).epoch);
    assert_eq!(w.refresh(GROUPED), ["no_source_change"]);
}

#[test]
fn other_shapes_follow_their_sources() {
    for query in [
        "SELECT k, v * 2 AS twice FROM s WHERE v > 10",
        "SELECT count(*) AS n, sum(v) AS total FROM s",
        "SELECT s.k, d.name, s.v FROM s JOIN d ON s.k = d.k",
    ] {
        let w = World::new();
        w.create("INCREMENTAL AUTO", query);
        w.assert_holds(query);
        for change in [
            "INSERT INTO s VALUES (2, 21), (3, 30)",
            "INSERT INTO d VALUES (3, 'three')",
            "DELETE FROM s WHERE k = 1",
            "DELETE FROM s WHERE k >= 2",
        ] {
            w.ok(change);
            let read = !change.contains(" d ") || query.contains(" d ");
            let reasons: &[&str] = if read { &[] } else { &["no_source_change"] };
            assert_eq!(w.refresh(query), reasons, "{query}: {change}");
        }
    }
}

/// Without a change data feed only added rows can be followed; the view is right all the same.
#[test]
fn rows_removed_without_a_change_data_feed_are_recomputed() {
    let w = World::new();
    let query = "SELECT k, count(*) AS n, sum(v) AS total FROM p GROUP BY k";
    w.ok("CREATE TABLE p (k INT, v INT) USING delta");
    w.ok("INSERT INTO p VALUES (1, 10), (1, 11), (2, 20)");
    w.create("INCREMENTAL AUTO", query);
    w.ok("INSERT INTO p VALUES (1, 12)");
    assert_eq!(w.refresh(query), [""; 0]);
    w.ok("UPDATE p SET v = v + 1 WHERE k = 1");
    assert_eq!(w.refresh(query), ["expired_source_snapshot"]);
    w.ok("INSERT INTO p VALUES (1, 13)");
    assert_eq!(w.refresh(query), [""; 0]);
}

#[test]
fn an_always_incremental_view_refreshes() {
    let w = World::new();
    w.create("INCREMENTAL ALWAYS", GROUPED);
    w.ok("INSERT INTO s VALUES (1, 12)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

#[test]
fn a_full_refresh_starts_new_state() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let first = w.state();
    w.ok("INSERT INTO s VALUES (1, 12)");
    w.ok("REFRESH MATERIALIZED VIEW v FULL");
    w.assert_holds(GROUPED);
    let second = w.state();
    assert_ne!(root(&second).query_id, root(&first).query_id);
    assert_eq!(second.abandoned_roots[0].query_id, root(&first).query_id);
    w.ok("INSERT INTO s VALUES (1, 13)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

#[test]
fn a_source_that_was_created_again_is_read_from_its_start() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.ok("DROP TABLE s");
    w.ok("CREATE TABLE s (k INT, v INT) USING delta");
    w.ok("INSERT INTO s VALUES (7, 70)");
    let reasons = w.refresh(GROUPED);
    assert!(!reasons.is_empty(), "the old state was used");
    w.ok("INSERT INTO s VALUES (7, 71)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

/// The process ended between the table's commit and the entry's.
#[test]
fn a_commit_that_was_not_recorded_is_adopted() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let done = w.state();
    w.edit(|entry| {
        entry.state = MvState {
            pending_root: Some(pending(root(&done), &done)),
            ..MvState::default()
        };
    });
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert_eq!(root(&w.state()).query_id, root(&done).query_id);
}

/// The process ended before the first epoch.
#[test]
fn a_root_without_a_commit_is_taken_over() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let done = w.state();
    let query_id = uuid::Uuid::new_v4().to_string();
    let folder = w.dir.path().join("wh/v").join(STATE_DIR).join(&query_id);
    let new = RootRef {
        location: folder.to_str().unwrap().to_owned(),
        query_id,
        epoch: 0,
    };
    w.edit(|entry| {
        entry.state.root = None;
        entry.state.pending_root = Some(pending(&new, &done));
    });
    // The state's commit is a foreign one now.
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
    assert_eq!(root(&w.state()).query_id, new.query_id);
}

/// The same, or the table committed too, and then the source was dropped and created again: the rows the root was
/// built from are not the view's.
#[test]
fn a_root_of_a_dropped_source_is_not_taken_over() {
    for committed in [false, true] {
        let w = World::new();
        w.create("INCREMENTAL AUTO", GROUPED);
        let done = w.state();
        let mut left = root(&done).clone();
        if !committed {
            left.query_id = uuid::Uuid::new_v4().to_string();
            let folder = w.dir.path().join("wh/v").join(STATE_DIR);
            left.location = (folder.join(&left.query_id).to_str().unwrap()).to_owned();
        }
        w.edit(|entry| {
            entry.state = MvState {
                pending_root: Some(pending(&left, &done)),
                ..MvState::default()
            };
        });
        w.ok("DROP TABLE s");
        w.ok("CREATE TABLE s (k INT, v INT) USING delta");
        w.ok("INSERT INTO s VALUES (7, 70)");
        assert_ne!(w.refresh(GROUPED), [""; 0]);
        assert_ne!(root(&w.state()).query_id, left.query_id);
        w.ok("INSERT INTO s VALUES (7, 71)");
        assert_eq!(w.refresh(GROUPED), [""; 0]);
    }
}

/// A run on an empty folder would start over, and the table would refuse its commits as repeats.
#[test]
fn a_view_whose_checkpoint_is_gone_is_recomputed() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    for keep_folder in [false, true] {
        let folder = root(&w.state()).location.clone();
        std::fs::remove_dir_all(&folder).unwrap();
        if keep_folder {
            std::fs::create_dir(&folder).unwrap();
        }
        w.ok("INSERT INTO s VALUES (2, 21)");
        assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
        w.ok("INSERT INTO s VALUES (2, 22)");
        assert_eq!(w.refresh(GROUPED), [""; 0]);
    }
}

/// A run on it would use the numbers of the epochs in between again, and the table would leave out their commits.
#[test]
fn an_older_copy_of_the_checkpoint_is_not_used() {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let to = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), to).unwrap();
            }
        }
    }
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let folder = std::path::PathBuf::from(&root(&w.state()).location);
    let old = w.dir.path().join("old");
    copy(&folder, &old);
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    std::fs::remove_dir_all(&folder).unwrap();
    copy(&old, &folder);
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
    w.ok("INSERT INTO s VALUES (2, 23)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

/// The view's table serves the declared key; its operators are those of the view without one.
#[test]
fn a_view_with_a_primary_key_follows_its_source() {
    let w = World::new();
    w.create("PRIMARY KEY (k) INCREMENTAL ALWAYS", GROUPED);
    w.ok("INSERT INTO s VALUES (2, 21), (3, 30)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    w.ok("DELETE FROM s WHERE k = 1");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

/// A scan with options is not followed; the view is recomputed each time instead of failing.
#[test]
fn a_source_read_with_options_is_recomputed() {
    let query = "SELECT k, sum(v) AS total FROM s WITH ('ignoreMissingFiles' = 'false') GROUP BY k";
    let w = World::new();
    w.create("INCREMENTAL AUTO", query);
    w.assert_holds(query);
    for text in [
        "REFRESH MATERIALIZED VIEW v",
        "REFRESH MATERIALIZED VIEW v FULL",
    ] {
        w.ok("INSERT INTO s VALUES (2, 21)");
        w.ok(text);
        w.assert_holds(query);
        assert!(w.state().root.is_none(), "{text}");
    }
}

/// The process ended after an incremental commit.
#[test]
fn an_incremental_commit_that_was_not_recorded_is_not_applied_twice() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let before = w.state();
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    let committed = root(&w.state()).epoch;
    w.edit(|entry| entry.state = before);
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert!(root(&w.state()).epoch >= committed);
    w.ok("INSERT INTO s VALUES (2, 23)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

/// Changes a refresh cannot evaluate do not block the view once the source is corrected.
#[test]
fn a_failed_refresh_does_not_block_the_view() {
    let query = "SELECT k, 100 / v AS share FROM s";
    let w = World::new();
    w.create("INCREMENTAL AUTO", query);
    w.ok("INSERT INTO s VALUES (9, 0)");
    let failed = sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert_eq!(failed.error_class().name(), "DIVIDE_BY_ZERO");
    assert!(w.state().root.is_none());
    w.ok("DELETE FROM s WHERE k = 9");
    assert_eq!(w.refresh(query), ["missing_operator_state"]);
    w.ok("INSERT INTO s VALUES (9, 1)");
    assert_eq!(w.refresh(query), [""; 0]);
}

/// The folder with the saved state is gone: the changes since then are not the whole view.
#[test]
fn a_view_whose_saved_state_is_gone_is_recomputed() {
    for query in [GROUPED, "SELECT k, v + 1 AS w FROM s"] {
        let w = World::new();
        w.create("INCREMENTAL AUTO", query);
        let state = (w.dir.path().join("wh/v").join(STATE_DIR)).join(&root(&w.state()).query_id);
        std::fs::remove_dir_all(state).unwrap();
        w.ok("INSERT INTO s VALUES (2, 22)");
        assert_eq!(w.refresh(query), ["missing_operator_state"], "{query}");
        w.ok("INSERT INTO s VALUES (2, 23)");
        assert_eq!(w.refresh(query), [""; 0], "{query}");
    }
}

/// A cached view shows the rows of its last refresh, in every session of the runtime.
#[test]
fn a_refresh_replaces_the_cached_rows_of_the_view() {
    for clauses in ["INCREMENTAL AUTO", "INCREMENTAL NEVER"] {
        let w = World::new();
        w.create(clauses, GROUPED);
        let other = Session::builder()
            .runtime(std::sync::Arc::clone(w.session.runtime()))
            .build()
            .unwrap();
        for session in [&w.session, &other] {
            sql(session, "CACHE TABLE v").unwrap();
        }
        w.ok("INSERT INTO s VALUES (2, 22)");
        w.refresh(GROUPED);
        let all = "SELECT * FROM v ORDER BY ALL";
        assert_eq!(texts(&sql(&other, all).unwrap()), texts(&w.ok(all)));
    }
}

/// The process ended after the table's commit: the refresh that records it writes nothing, and the rows kept since
/// before that commit are dropped all the same.
#[test]
fn an_adopted_commit_drops_the_cached_rows_of_the_view() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let done = w.state();
    w.edit(|entry| {
        entry.state = MvState {
            pending_root: Some(pending(root(&done), &done)),
            ..MvState::default()
        };
    });
    w.cache_only();
    w.ok("REFRESH MATERIALIZED VIEW v");
    let store = &w.session.runtime().mvs.store;
    let name = w.session.mv_name(&["v".to_owned()]);
    let last = store.history(&name).unwrap().pop().unwrap();
    assert_eq!(last.outcome, RefreshOutcome::Skipped);
    sql(&w.session, "SELECT * FROM v").expect_err("the kept rows are gone");
}

/// A refresh that fails can have committed.
#[test]
fn a_failed_refresh_drops_the_cached_rows_of_the_view() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", "SELECT k, 100 / v AS share FROM s");
    w.cache_only();
    w.ok("INSERT INTO s VALUES (9, 0)");
    sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    sql(&w.session, "SELECT * FROM v").expect_err("the kept rows are gone");
}

/// A commit that goes on after its statement was dropped can still change the table: the kept rows go when it ends, not
/// before, as a reader could keep the old rows again in between. It holds what the statement registered until then.
#[test]
fn a_dropped_refresh_drops_the_cached_rows_when_its_commit_ends() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.cache_only();
    let statement = Arc::new(());
    let registered = Arc::downgrade(&statement);
    let job = block_on(async {
        let (started, job) = tokio::sync::oneshot::channel();
        let name = w.session.mv_name(&["v".to_owned()]);
        let written = ViewWritten::new(&w.session, &name);
        let mut commit = None;
        krishiv_exec::keeping(statement, async {
            // On another task, as an incremental refresh runs.
            commit = Some(tokio::spawn(written.after(async move {
                started.send(krishiv_exec::kept()).unwrap();
                std::future::pending::<()>().await;
            })));
        })
        .await;
        let commit = commit.unwrap();
        let job = job.await.unwrap().unwrap();
        commit.abort();
        assert!(commit.await.unwrap_err().is_cancelled());
        job
    });
    w.ok("SELECT * FROM v");
    assert!(registered.upgrade().is_some());
    drop(job);
    sql(&w.session, "SELECT * FROM v").expect_err("the kept rows are gone");
    assert!(registered.upgrade().is_none());
}

/// A full refresh that went on with newer changes counts the rows of all its commits.
#[test]
fn a_sum_of_written_rows_is_not_the_row_count_of_a_view() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let store = &w.session.runtime().mvs.store;
    let name = w.session.mv_name(&["v".to_owned()]);
    let id = store.get(&name).unwrap().unwrap().entry.id;
    let count = || texts(&w.ok("SELECT row_count FROM system.materialized_views"));
    let mut record = store.history(&name).unwrap().pop().unwrap();
    for (rows_are_a_sum, expected) in [(false, "2"), (true, "NULL")] {
        record.rows_are_a_sum = rows_are_a_sum;
        store.record(&name, &id, record.clone(), 10).unwrap();
        assert_eq!(count(), [[expected]]);
    }
}

/// The history tells a recomputed view from one that took its sources' changes.
#[test]
fn the_system_tables_tell_how_a_view_was_refreshed() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let view = "SELECT refresh_mode, last_refresh_kind, row_count FROM system.materialized_views";
    assert_eq!(texts(&w.ok(view)), [["incremental", "full", "2"]]);
    w.ok("INSERT INTO s VALUES (2, 22)");
    w.refresh(GROUPED);
    assert_eq!(texts(&w.ok(view)), [["incremental", "incremental", "NULL"]]);
    w.refresh(GROUPED);
    let history = "SELECT kind, reason FROM system.mv_refreshes ORDER BY started_at";
    assert_eq!(
        texts(&w.ok(history)),
        [
            ["full", "initial_refresh"],
            ["incremental", ""],
            ["incremental", "no_source_change"]
        ]
    );
}

fn pending(root: &RootRef, state: &MvState) -> PendingRoot {
    PendingRoot {
        location: root.location.clone(),
        query_id: root.query_id.clone(),
        def_fp: state.plan_fp.clone().unwrap(),
        deployment_version: None,
        reasons: vec!["initial_refresh".to_owned()],
        overwrite: true,
        source_reads: state.source_reads.clone(),
    }
}
