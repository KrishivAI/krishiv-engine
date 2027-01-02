// SPDX-License-Identifier: Apache-2.0
//! Views kept up to date from their sources' changes: after each refresh the view holds what its query gives,
//! and the entry says which state the next refresh goes on from.

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use krishiv_common::error::ErrorClass;

use super::STATE_DIR;

use crate::mv::refresh::tests::sql;
use crate::mv::store::{MvEntry, MvState, PendingRoot, RefreshOutcome, RefreshRecord, RootRef};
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

mod upkeep;

pub(in crate::mv) struct World {
    pub(in crate::mv) dir: tempfile::TempDir,
    session: Session,
}

impl World {
    /// Two tables, `s (k, v)` and `d (k, name)`, with a change data feed: a view follows
    /// removed rows through it. Krishiv removes only whole partitions of such a table.
    pub(in crate::mv) fn new() -> Self {
        Self::on(crate::EngineRuntime::builder())
    }

    /// The same on a runtime of the caller's.
    pub(in crate::mv) fn on(runtime: crate::runtime::EngineRuntimeBuilder) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let runtime = runtime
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

    pub(in crate::mv) fn ok(&self, text: &str) -> Vec<RecordBatch> {
        sql(&self.session, text).unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    pub(in crate::mv) fn create(&self, clauses: &str, query: &str) {
        self.ok(&format!("CREATE MATERIALIZED VIEW v {clauses} AS {query}"));
    }

    /// Refreshes `v`, compares it with `query`, and returns the reasons in the history: none is incremental.
    pub(in crate::mv) fn refresh(&self, query: &str) -> Vec<String> {
        self.ok("REFRESH MATERIALIZED VIEW v");
        self.assert_holds(query);
        self.last().reasons
    }

    /// The newest refresh in the history.
    pub(in crate::mv) fn last(&self) -> RefreshRecord {
        let store = &self.session.runtime().mvs.store;
        let name = self.session.mv_name(&["v".to_owned()]);
        store.history(&name).unwrap().pop().unwrap()
    }

    pub(in crate::mv) fn assert_holds(&self, query: &str) {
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

    pub(in crate::mv) fn state(&self) -> MvState {
        let mut state = None;
        self.edit(|entry| state = Some(entry.state.clone()));
        state.unwrap()
    }

    pub(in crate::mv) fn edit(&self, edit: impl FnOnce(&mut MvEntry)) {
        let store = &self.session.runtime().mvs.store;
        let name = self.session.mv_name(&["v".to_owned()]);
        let mut stored = store.get(&name).unwrap().unwrap();
        edit(&mut stored.entry);
        let saved = store.replace(stored.entry, stored.revision).unwrap();
        assert!(saved.is_some());
    }
}

pub(in crate::mv) fn root(state: &MvState) -> &RootRef {
    state.root.as_ref().expect("the refresh saved its state")
}

pub(in crate::mv) const FEED: &str = "TBLPROPERTIES (delta.enableChangeDataFeed = true)";
pub(in crate::mv) const GROUPED: &str =
    "SELECT k, count(*) AS n, sum(v) AS total FROM s GROUP BY k";
/// These tables are so small that a change of a few rows would make a recompute cheaper.
const NO_COST_RULE: &str = "SET krishiv.ivm.recomputeThreshold.mixedPercent = 100";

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
    }
    let last = w.state();
    assert_eq!(root(&last).query_id, root(&first).query_id);
    assert!(root(&last).epoch > root(&first).epoch);
    assert_eq!(w.refresh(GROUPED), ["no_source_change"]);
}

#[test]
fn the_system_tables_tell_an_incremental_refresh_from_a_full_one() {
    let w = World::new();
    let count = |table: &str, filter: &str| {
        let found = w.ok(&format!("SELECT 1 FROM system.{table} WHERE {filter}"));
        found.iter().map(RecordBatch::num_rows).sum::<usize>()
    };
    let is = |mode: &str, last: &str| {
        let filter = format!("refresh_mode = '{mode}' AND last_refresh_kind = '{last}'");
        count("materialized_views", &filter) == 1
    };
    w.create("INCREMENTAL AUTO", GROUPED);
    assert!(is("incremental", "full"));

    w.ok("INSERT INTO s VALUES (3, 30)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert!(is("incremental", "incremental"));
    assert_eq!(count("mv_refreshes", "kind = 'full'"), 1);
    assert_eq!(count("mv_refreshes", "kind = 'incremental'"), 1);

    // A refresh that finds nothing new recomputes nothing.
    assert_eq!(w.refresh(GROUPED), ["no_source_change"]);
    assert!(is("incremental", "incremental"));

    // Without saved state the next refresh is a full one.
    w.edit(|entry| entry.state.root = None);
    assert!(is("full", "incremental"));

    w.ok("DROP TABLE v");
    w.create("INCREMENTAL NEVER", GROUPED);
    assert!(is("full", "full"));
}

#[test]
fn other_shapes_follow_their_sources() {
    for query in [
        "SELECT k, v * 2 AS twice FROM s WHERE v > 10",
        "SELECT count(*) AS n, sum(v) AS total FROM s",
        "SELECT s.k, d.name, s.v FROM s JOIN d ON s.k = d.k",
    ] {
        let w = World::new();
        w.ok(NO_COST_RULE);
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
    w.ok(NO_COST_RULE);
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

/// The session's step size reaches the first refresh: the table `s` has two data files, one per partition.
#[test]
fn the_first_refresh_reads_its_sources_in_steps() {
    let last_epoch = |bytes: Option<&str>| {
        let w = World::new();
        if let Some(bytes) = bytes {
            w.ok(&format!("SET krishiv.ivm.snapshotBytesPerEpoch = {bytes}"));
        }
        w.create("INCREMENTAL AUTO", GROUPED);
        w.assert_holds(GROUPED);
        let epoch = root(&w.state()).epoch;
        w.ok("INSERT INTO s VALUES (2, 21)");
        assert_eq!(w.refresh(GROUPED), [""; 0], "{bytes:?}");
        epoch
    };
    let whole = last_epoch(None);
    assert_eq!(last_epoch(Some("0")), whole);
    assert_eq!(last_epoch(Some("1")), whole + 1);
}

/// Whichever part comes first has sums the query never sees: a division by zero, a map with one key twice, text that
/// does not match a format, each with an SQLSTATE of another class, and the bounds of a sequence, without an SQLSTATE.
#[test]
fn a_first_refresh_that_fails_on_a_part_reads_its_sources_whole() {
    let zero = ["(1, 5), (1, -5), (2, 1)", "(2, 5), (2, -5), (1, 1)"];
    let long = ["(1, 100), (2, -99)", "(2, 100), (1, -99)"];
    let six = ["(1, 6), (2, 10)", "(1, 6)"];
    for (files, value) in [
        (zero, "100 / sum(v)"),
        (zero, "size(map(sum(v), 1, 0L, 2))"),
        (long, "to_number(CAST(sum(v) AS STRING), '99')"),
        (six, "size(sequence(10L, sum(v), 1L))"),
    ] {
        let w = World::new();
        w.ok("SET krishiv.ivm.snapshotBytesPerEpoch = 1");
        w.ok("CREATE TABLE z1 (k INT, v INT) USING delta");
        // One file a statement, read one a step, in any order.
        for rows in files {
            w.ok(&format!("INSERT INTO z1 VALUES {rows}"));
        }
        let query = format!("SELECT k, {value} AS x FROM z1 GROUP BY k");
        w.create("INCREMENTAL ALWAYS", &query);
        w.assert_holds(&query);
        let state = w.state();
        assert_eq!(state.abandoned_roots.len(), 1, "{value}");
        assert!(state.pending_root.is_none());
        w.ok("INSERT INTO z1 VALUES (1, 1)");
        assert_eq!(w.refresh(&query), [""; 0], "{value}");
    }

    // A row the query does have fails the view.
    let w = World::new();
    w.ok("SET krishiv.ivm.snapshotBytesPerEpoch = 1");
    w.ok("CREATE TABLE z2 (v INT) USING delta");
    w.ok("INSERT INTO z2 VALUES (0)");
    let refused = sql(
        &w.session,
        "CREATE MATERIALIZED VIEW u INCREMENTAL ALWAYS AS SELECT 100 / sum(v) AS share FROM z2",
    );
    assert_eq!(refused.unwrap_err().error_class(), ErrorClass::DivideByZero);
}

/// One file has one value, so a step alone would divide by zero.
#[test]
fn a_distinct_count_over_a_split_snapshot_is_the_whole_count() {
    let w = World::new();
    w.ok("SET krishiv.ivm.snapshotBytesPerEpoch = 1");
    w.ok("CREATE TABLE z (v INT) USING delta");
    w.ok("INSERT INTO z VALUES (1)");
    w.ok("INSERT INTO z VALUES (2)");
    let query = "SELECT 1 / (count(DISTINCT v) - 1) AS share FROM z";
    w.create("INCREMENTAL ALWAYS", query);
    w.assert_holds(query);
    w.ok("INSERT INTO z VALUES (2), (3)");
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
        source_rows: std::collections::BTreeMap::new(),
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

/// Changes the middle byte of `file`.
fn damage(file: &std::path::Path) {
    let mut bytes = std::fs::read(file).unwrap();
    let middle = bytes.len() / 2;
    if let Some(byte) = bytes.get_mut(middle) {
        *byte ^= 0x55;
    }
    std::fs::write(file, bytes).unwrap();
}

/// Damages the body of the newest checkpoint of `v`, an entry of its log; an older one is there too.
fn damage_newest_checkpoint(w: &World) {
    let log = std::path::Path::new(&root(&w.state()).location).join("log");
    let mut checkpoints: Vec<_> = std::fs::read_dir(&log)
        .unwrap()
        .map(|file| file.unwrap().path())
        .filter(|file| {
            let bytes = std::fs::read(file).unwrap();
            let header = bytes.split(|b| *b == b'\n').next().unwrap();
            String::from_utf8_lossy(header).contains("\"checkpoint\"")
        })
        .collect();
    checkpoints.sort_unstable();
    assert!(checkpoints.len() > 1, "{checkpoints:?}");
    let newest = checkpoints.pop().unwrap();
    let mut bytes = std::fs::read(&newest).unwrap();
    let at = bytes.len() - 2;
    bytes[at] ^= 1;
    std::fs::write(newest, bytes).unwrap();
}

/// Damages the newest epoch record of `v`.
fn damage_newest_record(w: &World) {
    let epochs = std::path::Path::new(&root(&w.state()).location).join("epochs");
    let mut numbers: Vec<u64> = std::fs::read_dir(&epochs)
        .unwrap()
        .filter_map(|file| file.unwrap().path().file_stem()?.to_str()?.parse().ok())
        .collect();
    numbers.sort_unstable();
    assert!(numbers.len() > 1, "{numbers:?}");
    let newest = numbers.pop().unwrap();
    damage(&epochs.join(format!("{newest}.json")));
}

/// The lost epochs are in the table already, so no refresh runs them again from the checkpoint before: it recomputes.
#[test]
fn a_damaged_newest_checkpoint_recomputes_the_view() {
    let w = World::new();
    w.ok(NO_COST_RULE);
    w.create("INCREMENTAL AUTO", GROUPED);
    let first = root(&w.state()).query_id.clone();
    for change in ["INSERT INTO s VALUES (2, 21)", "DELETE FROM s WHERE k = 2"] {
        w.ok(change);
        assert_eq!(w.refresh(GROUPED), [""; 0], "{change}");
    }
    damage_newest_checkpoint(&w);
    w.ok("INSERT INTO s VALUES (1, 12), (2, 23)");
    assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
    assert_ne!(root(&w.state()).query_id, first);
    w.ok("DELETE FROM s WHERE k = 1");
    assert_eq!(w.refresh(GROUPED), [""; 0], "the new state goes on");
}

/// An `ALWAYS` view is never recomputed on its own: it says why and keeps its rows until a full refresh.
#[test]
fn a_damaged_checkpoint_fails_an_always_view_until_a_full_refresh() {
    let w = World::new();
    w.create("INCREMENTAL ALWAYS", GROUPED);
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    let held = texts(&w.ok("SELECT * FROM v ORDER BY ALL"));
    damage_newest_checkpoint(&w);
    w.ok("INSERT INTO s VALUES (2, 22)");
    for _ in 0..2 {
        let error = sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
        assert!(
            error.to_string().contains("missing_operator_state"),
            "{error}"
        );
        assert_eq!(texts(&w.ok("SELECT * FROM v ORDER BY ALL")), held);
    }
    w.ok("REFRESH MATERIALIZED VIEW v FULL");
    w.ok("INSERT INTO s VALUES (2, 23)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

/// The newest epoch record says which source ids are in use, so no refresh goes on without it.
#[test]
fn a_damaged_epoch_record_recomputes_the_view() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    damage_newest_record(&w);
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
    w.ok("INSERT INTO s VALUES (2, 23)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

/// With `fail` the damage is reported and the view keeps its rows; the refresh after it starts new state.
#[test]
fn a_damaged_checkpoint_is_reported_when_asked_for() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    let held = texts(&w.ok("SELECT * FROM v ORDER BY ALL"));
    damage_newest_checkpoint(&w);
    w.ok("SET krishiv.stream.recovery.onCorruptCheckpoint = fail");
    w.ok("INSERT INTO s VALUES (2, 22)");
    sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert_eq!(texts(&w.ok("SELECT * FROM v ORDER BY ALL")), held);
    assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
    w.ok("INSERT INTO s VALUES (2, 23)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

const DISTINCT: &str = "SELECT DISTINCT k, v FROM s";

/// A view of `s` whose change feed then removes the row `(2, 20)` a second time: the commit that deleted it is
/// written to the log again, as a faulty writer would.
fn removed_twice(mode: &str, query: &str) -> World {
    let w = World::new();
    w.ok(NO_COST_RULE);
    w.create(mode, query);
    w.ok("DELETE FROM s WHERE k = 2");
    assert_eq!(w.refresh(query), [""; 0]);
    let log = w.dir.path().join("wh/s/_delta_log");
    let newest = (0..)
        .take_while(|version| log.join(format!("{version:020}.json")).is_file())
        .last()
        .unwrap();
    let [from, to] = [newest, newest + 1].map(|version| log.join(format!("{version:020}.json")));
    std::fs::copy(from, to).unwrap();
    w
}

#[test]
fn a_late_retraction_fails_the_refresh_by_default() {
    for query in [DISTINCT, GROUPED] {
        let w = removed_twice("INCREMENTAL AUTO", query);
        let error = sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivIvmLateRetraction);
        w.assert_holds(query);
        assert_eq!(w.refresh(query), ["missing_operator_state"]);
    }
}

#[test]
fn a_late_retraction_recomputes_the_view_when_asked_to() {
    for mode in ["INCREMENTAL AUTO", "INCREMENTAL ALWAYS"] {
        let w = removed_twice(mode, DISTINCT);
        w.ok("SET krishiv.ivm.lateRetraction = full_refresh");
        assert_eq!(
            w.refresh(DISTINCT),
            ["late_retraction_full_refresh"],
            "{mode}"
        );
        w.ok("INSERT INTO s VALUES (2, 22)");
        assert_eq!(
            w.refresh(DISTINCT),
            [""; 0],
            "{mode}: the new state goes on"
        );
    }
}

/// An aggregate cannot drop a retraction from its totals, so its view is recomputed.
#[test]
fn a_late_retraction_is_dropped_where_it_can_be() {
    for (query, reasons) in [
        (DISTINCT, &[][..]),
        (GROUPED, &["late_retraction_full_refresh"][..]),
    ] {
        let w = removed_twice("INCREMENTAL AUTO", query);
        w.ok("SET krishiv.ivm.lateRetraction = warn_drop");
        assert_eq!(w.refresh(query), reasons, "{query}");
        w.ok("INSERT INTO s VALUES (2, 22)");
        assert_eq!(w.refresh(query), [""; 0], "{query}");
    }
}

/// Damages every file under `folder`; returns how many.
fn damage_all(folder: &std::path::Path) -> usize {
    std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| {
            if path.is_dir() {
                damage_all(&path)
            } else {
                damage(&path);
                1
            }
        })
        .sum()
}

/// No checkpoint can be used when the state itself is damaged: nothing wrong is committed, and a recompute, which
/// reads no state, mends the view.
#[test]
fn damaged_state_files_commit_nothing() {
    for full in ["", " FULL"] {
        let w = World::new();
        w.create("INCREMENTAL AUTO", GROUPED);
        w.ok("INSERT INTO s VALUES (2, 21)");
        assert_eq!(w.refresh(GROUPED), [""; 0]);
        let held = texts(&w.ok("SELECT * FROM v ORDER BY ALL"));
        let folder = std::path::Path::new(&root(&w.state()).location).join("state");
        assert!(damage_all(&folder) > 0);
        w.ok("INSERT INTO s VALUES (2, 22)");
        if full.is_empty() {
            sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
            assert_eq!(texts(&w.ok("SELECT * FROM v ORDER BY ALL")), held);
        }
        w.ok(&format!("REFRESH MATERIALIZED VIEW v{full}"));
        w.assert_holds(GROUPED);
        w.ok("INSERT INTO s VALUES (2, 23)");
        assert_eq!(w.refresh(GROUPED), [""; 0]);
    }
}

/// It reads no state, so damage there cannot stop it.
#[test]
fn a_never_incremental_view_is_refreshed_over_a_damaged_root() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert!(damage_all(std::path::Path::new(&root(&w.state()).location)) > 0);
    w.edit(|entry| entry.definition.incremental = "NEVER".to_owned());
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), ["incremental_never"]);
}

/// `CREATE .. INCREMENTAL ALWAYS` refuses exactly the queries whose refresh is a recompute.
#[test]
fn a_create_and_a_refresh_classify_a_query_alike() {
    for (query, incremental) in [
        (GROUPED, true),
        (DISTINCT, true),
        ("SELECT s.k, d.name FROM s LEFT JOIN d ON s.k = d.k", true),
        ("SELECT k, v, rand() AS r FROM s", false),
        ("SELECT k, current_timestamp() AS at FROM s", false),
    ] {
        let w = World::new();
        w.ok(NO_COST_RULE);
        let always = format!("CREATE MATERIALIZED VIEW w INCREMENTAL ALWAYS AS {query}");
        match sql(&w.session, &always) {
            Ok(_) => assert!(incremental, "{query}"),
            Err(error) => {
                assert!(!incremental, "{query}: {error}");
                let class = error.error_class().name();
                assert_eq!(class, "KRISHIV_MV_NOT_INCREMENTALIZABLE", "{query}");
            }
        }
        w.create("INCREMENTAL AUTO", query);
        w.ok("INSERT INTO s VALUES (2, 21)");
        w.ok("REFRESH MATERIALIZED VIEW v");
        let reasons = w.last().reasons;
        assert_eq!(reasons.is_empty(), incremental, "{query}: {reasons:?}");
    }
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

/// The newest data file of table `s` cannot be read for a while.
#[cfg(unix)]
#[test]
fn a_store_failure_keeps_the_state_of_the_view() {
    use std::os::unix::fs::PermissionsExt as _;

    let w = World::new();
    w.ok(NO_COST_RULE);
    w.create("INCREMENTAL AUTO", GROUPED);
    let data = || {
        let mut files = Vec::new();
        let mut dirs = vec![w.dir.path().join("wh").join("s")];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|e| e == "parquet") {
                    files.push(path);
                }
            }
        }
        files
    };
    let old = data();
    w.ok("INSERT INTO s VALUES (2, 22)");
    let new: Vec<_> = data().into_iter().filter(|f| !old.contains(f)).collect();
    assert!(!new.is_empty());
    let allow = |mode| {
        for file in &new {
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(mode)).unwrap();
        }
    };
    let kept = root(&w.state()).location.clone();
    allow(0o000);
    let failed = sql(&w.session, "REFRESH MATERIALIZED VIEW v");
    allow(0o644);
    // Root reads the file whatever its mode.
    let Err(failed) = failed else {
        return;
    };
    assert_eq!(root(&w.state()).location, kept, "{failed:?}");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert_eq!(root(&w.state()).location, kept);
}

/// `c (k, v, w)` maps its columns by name, so that they can be dropped; no view reads `w`.
fn mapped() -> World {
    let w = World::new();
    w.ok("CREATE TABLE c (k INT, v INT, w INT) USING delta");
    w.ok("ALTER TABLE c SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')");
    w.ok("INSERT INTO c VALUES (1, 10, 5), (1, 11, 6), (2, 20, 7)");
    w
}

const MAPPED: &str = "SELECT k, count(*) AS n, sum(v) AS total FROM c GROUP BY k";

/// The plan is the same after each of these, but the saved sums are of other values.
#[test]
fn a_column_that_is_not_the_one_read_before_recomputes_the_view() {
    for change in [
        &[
            "ALTER TABLE c DROP COLUMN v",
            "ALTER TABLE c ADD COLUMN v INT",
        ][..],
        &[
            "ALTER TABLE c RENAME COLUMN v TO x",
            "ALTER TABLE c RENAME COLUMN w TO v",
            "ALTER TABLE c RENAME COLUMN x TO w",
        ],
    ] {
        let w = mapped();
        w.create("INCREMENTAL AUTO", MAPPED);
        change.iter().for_each(|text| drop(w.ok(text)));
        assert_eq!(w.refresh(MAPPED), ["source_schema_changed"], "{change:?}");
        w.ok("INSERT INTO c (k, v) VALUES (1, 12)");
        assert_eq!(w.refresh(MAPPED), [""; 0], "{change:?}");
    }
}

#[test]
fn a_column_that_the_view_does_not_read_may_change() {
    let w = mapped();
    w.create("INCREMENTAL ALWAYS", MAPPED);
    w.ok("ALTER TABLE c DROP COLUMN w");
    w.ok("ALTER TABLE c ADD COLUMN extra INT");
    w.ok("INSERT INTO c (k, v) VALUES (1, 12)");
    assert_eq!(w.refresh(MAPPED), [""; 0]);
}

#[test]
fn an_always_view_fails_when_its_source_has_another_column() {
    let w = mapped();
    w.create("INCREMENTAL ALWAYS", MAPPED);
    let before = w.state();
    w.ok("ALTER TABLE c DROP COLUMN v");
    w.ok("ALTER TABLE c ADD COLUMN v INT");
    let e = sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert!(e.to_string().contains("source_schema_changed"), "{e}");
    assert_eq!(w.state().root, before.root);
}

/// The files of the saved state, without the checkpoint's own.
fn state_files(w: &World) -> Vec<std::path::PathBuf> {
    let mut folders = vec![std::path::PathBuf::from(&root(&w.state()).location)];
    let mut files = Vec::new();
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|e| e == "sst") {
                files.push(path);
            }
        }
    }
    assert!(!files.is_empty(), "no state files");
    files
}

#[test]
fn a_view_whose_state_is_gone_is_recomputed() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let first = w.state();
    for file in state_files(&w) {
        std::fs::remove_file(file).unwrap();
    }
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
    assert_ne!(root(&w.state()).query_id, root(&first).query_id);
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}

#[test]
fn an_always_view_fails_when_its_state_is_gone() {
    let w = World::new();
    w.create("INCREMENTAL ALWAYS", GROUPED);
    for file in state_files(&w) {
        std::fs::remove_file(file).unwrap();
    }
    w.ok("INSERT INTO s VALUES (2, 21)");
    let e = sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert!(e.to_string().contains("missing_operator_state"), "{e}");
}

/// Damaged state is no lost state: `onCorruptCheckpoint` says whether the view is recomputed or the refresh fails.
#[test]
fn damaged_state_recomputes_or_fails_as_asked() {
    for fails in [false, true] {
        let w = World::new();
        w.create("INCREMENTAL AUTO", GROUPED);
        for file in state_files(&w) {
            let mut bytes = std::fs::read(&file).unwrap();
            bytes.iter_mut().for_each(|b| *b ^= 0x5a);
            std::fs::write(&file, bytes).unwrap();
        }
        w.ok("INSERT INTO s VALUES (2, 21)");
        if fails {
            w.ok("SET krishiv.stream.recovery.onCorruptCheckpoint = fail");
            let e = sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
            let class = e.error_class().name();
            assert_eq!(class, "CANNOT_LOAD_STATE_STORE.UNCATEGORIZED", "{e}");
        } else {
            assert_eq!(w.refresh(GROUPED), ["missing_operator_state"]);
        }
    }
}

/// No operator of a refresh keeps the spelling of a group without an aggregate: the plan of the changes cannot be
/// built.
const UNPLANNED: &str =
    "SELECT c FROM (SELECT CAST(v AS STRING) COLLATE UTF8_LCASE AS c FROM s) GROUP BY c";

#[test]
fn the_error_that_stopped_the_planning_is_in_the_history() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", UNPLANNED);
    w.ok("INSERT INTO s VALUES (2, 21)");
    let reasons = w.refresh(UNPLANNED);
    assert!(
        reasons.contains(&"incremental_plan_failed".to_owned()),
        "{reasons:?}"
    );
    let store = &w.session.runtime().mvs.store;
    let name = w.session.mv_name(&["v".to_owned()]);
    let error = store.history(&name).unwrap().pop().unwrap().plan_error;
    let error = error.expect("the record has the error");
    assert!(error.message.contains("collated"), "{error:?}");
}

#[test]
fn an_always_view_that_cannot_be_planned_fails_with_the_error() {
    let w = World::new();
    let text = format!("CREATE MATERIALIZED VIEW v INCREMENTAL ALWAYS AS {UNPLANNED}");
    let e = sql(&w.session, &text).unwrap_err();
    assert!(e.to_string().contains("collated"), "{e}");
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
        source_rows: root.source_rows.clone(),
        source_reads: state.source_reads.clone(),
        taken_over_at: Vec::new(),
    }
}
