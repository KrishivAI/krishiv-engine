// SPDX-License-Identifier: Apache-2.0
//! Refreshes of one materialized view: full recomputes, and the skip when nothing changed.

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use krishiv_plan::analyzer::{AllowAll, Principal, PrincipalKind};

use super::*;
use crate::mv::store::{RefreshOutcome, RefreshRecord};

/// A Delta write uses Tokio's blocking pool, so these tests need its runtime.
pub(in crate::mv) fn block_on<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn definition(session: &Session, query: &str, incremental: &str) -> MvDefinition {
    let (current_catalog, current_namespace) = session.state.catalog.position_parts();
    MvDefinition {
        query: query.to_owned(),
        current_catalog,
        current_namespace,
        primary_key: Vec::new(),
        every: None,
        incremental: incremental.to_owned(),
    }
}

pub(in crate::mv) fn sql(session: &Session, query: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { session.sql(query).await?.collect().await })
}

pub(super) fn rows(session: &Session, table: &Path) -> usize {
    let query = format!("SELECT * FROM delta.`{}`", table.display());
    sql(session, &query)
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

pub(super) fn name(session: &Session) -> MvName {
    session.mv_name(&["v".to_owned()])
}

#[test]
fn create_and_refresh_full_recompute_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let (source, table) = (dir.path().join("source"), dir.path().join("mv"));
    let session = Session::new().unwrap();
    let insert = format!("INSERT INTO delta.`{}` VALUES (1)", source.display());
    sql(
        &session,
        &format!(
            "CREATE TABLE delta.`{}` (a INT) USING delta",
            source.display()
        ),
    )
    .unwrap();
    sql(&session, &insert).unwrap();
    let query = format!("SELECT a, 'x' AS b FROM delta.`{}`", source.display());
    let definition = definition(&session, &query, "auto");
    block_on(session.create_materialized_view(&["v".to_owned()], definition.clone(), &table))
        .unwrap();
    assert_eq!(rows(&session, &table), 1);

    sql(&session, &insert).unwrap();
    sql(&session, "REFRESH MATERIALIZED VIEW V FULL").unwrap();
    assert_eq!(rows(&session, &table), 2);
    sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap();
    assert_eq!(rows(&session, &table), 2);

    let history = session
        .runtime()
        .mvs
        .store
        .history(&name(&session))
        .unwrap();
    assert_eq!(history.len(), 3);
    let mut reasons: Vec<_> = history.iter().map(|r| r.reasons.join(",")).collect();
    reasons.sort();
    assert_eq!(
        reasons,
        ["full_requested", "initial_refresh", "no_source_change"]
    );
    let state = session.runtime().mvs.store.get(&name(&session)).unwrap();
    assert_eq!(state.unwrap().entry.state.epoch, 2);

    let taken = block_on(session.create_materialized_view(&["v".to_owned()], definition, &table));
    assert_eq!(
        taken.unwrap_err().error_class().name(),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
}

/// A view over a one-row Delta table at `dir/source`, stored at `dir/mv`.
pub(super) fn view_over_source(dir: &Path, session: &Session, select: &str) -> String {
    let source = format!("delta.`{}`", dir.join("source").display());
    sql(
        session,
        &format!("CREATE TABLE {source} (a INT) USING delta"),
    )
    .unwrap();
    sql(session, &format!("INSERT INTO {source} VALUES (1)")).unwrap();
    let definition = definition(session, &format!("SELECT {select} FROM {source}"), "auto");
    let table = dir.join("mv");
    block_on(session.create_materialized_view(&["v".to_owned()], definition, &table)).unwrap();
    source
}

/// Runs a plain refresh and returns the reasons it recorded.
pub(super) fn refresh_reasons(session: &Session) -> Vec<String> {
    sql(session, "REFRESH MATERIALIZED VIEW v").unwrap();
    let store = &session.runtime().mvs.store;
    let history = store.history(&name(session)).unwrap();
    history.last().unwrap().reasons.clone()
}

/// The view's stored state, and the newest refresh record of view `v`.
fn times(session: &Session) -> (MvState, RefreshRecord) {
    let store = &session.runtime().mvs.store;
    let state = store.get(&name(session)).unwrap().unwrap().entry.state;
    let last = store.history(&name(session)).unwrap().pop();
    (state, last.unwrap())
}

fn edit_state(session: &Session, edit: impl FnOnce(&mut MvState)) {
    edit_entry(session, |entry| edit(&mut entry.state));
}

fn edit_definition(session: &Session, edit: impl FnOnce(&mut MvDefinition)) {
    edit_entry(session, |entry| edit(&mut entry.definition));
}

fn edit_entry(session: &Session, edit: impl FnOnce(&mut MvEntry)) {
    let store = &session.runtime().mvs.store;
    let mut stored = store.get(&name(session)).unwrap().unwrap();
    edit(&mut stored.entry);
    store
        .replace(stored.entry, stored.revision)
        .unwrap()
        .unwrap();
}

/// Gives commit `version` of the Delta table at `table` the time `at_us`: a commit's time is its
/// file's modification time.
fn set_commit_time(table: &Path, version: u64, at_us: u64) {
    let file = table.join(format!("_delta_log/{version:020}.json"));
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_micros(at_us);
    std::fs::File::options()
        .write(true)
        .open(file)
        .unwrap()
        .set_modified(at)
        .unwrap();
}

/// No assertion compares two readings of the clock: the exact times of a refresh are tested with
/// a given clock in `data_time.rs`.
#[test]
fn an_idle_view_moves_its_data_time_and_not_its_source_commit_time() {
    const FIRST: u64 = 1_700_000_000_000_000;
    const SECOND: u64 = FIRST + 5_000;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("source");
    let source = format!("delta.`{}`", root.display());
    // Another session writes the source, so the view's session first sees each commit with the
    // time set here.
    let writer = Session::new().unwrap();
    let create = format!("CREATE TABLE {source} (a INT) USING delta");
    sql(&writer, &create).unwrap();
    sql(&writer, &format!("INSERT INTO {source} VALUES (1)")).unwrap();
    set_commit_time(&root, 1, FIRST);

    let session = Session::new().unwrap();
    let definition = definition(&session, &format!("SELECT a FROM {source}"), "auto");
    let table = dir.path().join("mv");
    block_on(session.create_materialized_view(&["v".to_owned()], definition, &table)).unwrap();
    let (first, record) = times(&session);
    assert!(first.data_time_us.is_some());
    assert_eq!(record.data_time_before_us, None);
    assert_eq!(record.data_time_after_us, first.data_time_us);
    assert_eq!(first.source_commit_time_us, i64::try_from(FIRST).ok());

    // A stored time older than any clock.
    edit_state(&session, |state| state.data_time_us = Some(1));
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
    let (second, record) = times(&session);
    assert!(second.data_time_us > Some(1));
    assert_eq!(second.source_commit_time_us, first.source_commit_time_us);
    assert_eq!(record.data_time_before_us, Some(1));
    assert_eq!(record.data_time_after_us, second.data_time_us);

    edit_state(&session, |state| state.data_time_us = Some(1));
    sql(&writer, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    set_commit_time(&root, 2, SECOND);
    assert_eq!(refresh_reasons(&session), ["missing_operator_state"]);
    let (third, _) = times(&session);
    assert!(third.data_time_us > Some(1));
    assert_eq!(third.source_commit_time_us, i64::try_from(SECOND).ok());
}

#[test]
fn a_view_over_a_view_is_as_old_as_that_view() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    let upstream = times(&session).0.data_time_us;
    assert!(upstream.is_some());
    let query = format!(
        "SELECT v.a FROM delta.`{}` v JOIN {source} s ON v.a = s.a",
        dir.path().join("mv").display()
    );
    let create = |view: &str| {
        let parts = [view.to_owned()];
        let definition = definition(&session, &query, "auto");
        let table = dir.path().join(view);
        block_on(session.create_materialized_view(&parts, definition, &table)).unwrap();
        let store = &session.runtime().mvs.store;
        let stored = store.get(&session.mv_name(&parts)).unwrap().unwrap();
        stored.entry.state.data_time_us
    };
    assert_eq!(create("w"), upstream);
    edit_state(&session, |state| state.data_time_us = None);
    assert_eq!(create("x"), None);
}

#[test]
fn a_failed_refresh_keeps_the_data_time() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(
        dir.path(),
        &session,
        "IF(a < 5, a, raise_error('too big')) AS a",
    );
    let before = times(&session).0;
    sql(&session, &format!("INSERT INTO {source} VALUES (7)")).unwrap();
    sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    let (after, record) = times(&session);
    assert_eq!(after, before);
    assert!(matches!(record.outcome, RefreshOutcome::Failed { .. }));
    assert_eq!(record.data_time_before_us, before.data_time_us);
    assert_eq!(record.data_time_after_us, before.data_time_us);
}

#[test]
fn a_clock_set_back_does_not_move_the_data_time_back() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    let ahead = Some(i64::MAX);
    edit_state(&session, |state| state.data_time_us = ahead);
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
    assert_eq!(times(&session).0.data_time_us, ahead);
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["missing_operator_state"]);
    assert_eq!(times(&session).0.data_time_us, ahead);
}

#[test]
fn a_refresh_runs_again_when_a_source_changed() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["missing_operator_state"]);
    assert_eq!(rows(&session, &dir.path().join("mv")), 2);
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
}

#[test]
fn a_refresh_runs_again_when_the_view_table_was_written() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    view_over_source(dir.path(), &session, "a");
    let table = dir.path().join("mv");
    let write = format!("INSERT INTO delta.`{}` VALUES (9)", table.display());
    sql(&session, &write).unwrap();
    assert_eq!(
        refresh_reasons(&session),
        ["missing_operator_state", "mv_table_modified_externally"]
    );
    assert_eq!(rows(&session, &table), 1);
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
}

#[test]
fn a_refresh_runs_again_when_its_commit_did_not_reach_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    view_over_source(dir.path(), &session, "a");
    let store = &session.runtime().mvs.store;
    let mut stored = store.get(&name(&session)).unwrap().unwrap();
    stored.entry.state.epoch -= 1;
    store.replace(stored.entry, stored.revision).unwrap();
    assert_eq!(refresh_reasons(&session), ["missing_operator_state"]);
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
}

#[test]
fn a_time_dependent_view_is_never_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    view_over_source(dir.path(), &session, "a, current_timestamp() AS at");
    assert_eq!(refresh_reasons(&session), ["time_dependent_projection"]);
}

#[test]
fn a_sourceless_view_is_skipped_only_after_its_first_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let definition = definition(&session, "SELECT 1 AS a", "auto");
    block_on(session.create_materialized_view(&["v".to_owned()], definition, dir.path())).unwrap();
    assert_eq!(rows(&session, dir.path()), 1);
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
}

/// An `ALWAYS` view that has no saved state: only the first refresh and `FULL` recompute it.
#[test]
fn an_always_incremental_view_refuses_a_plain_refresh_with_work() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    edit_definition(&session, |d| d.incremental = "always".to_owned());
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);

    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    let table = dir.path().join("mv");
    let before = commits(&table);
    let old = times(&session).0;
    let error = sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_MV_INCREMENTAL_REFRESH_FAILED"
    );
    let (state, record) = times(&session);
    assert_eq!((state, commits(&table)), (old.clone(), before));
    assert!(matches!(record.outcome, RefreshOutcome::Failed { .. }));
    assert_eq!(record.reasons, ["missing_operator_state"]);

    sql(&session, "REFRESH MATERIALIZED VIEW v FULL").unwrap();
    let (new, record) = times(&session);
    assert_eq!(record.reasons, ["full_requested"]);
    assert_eq!(new.epoch, old.epoch + 1);
    assert!(new.table_version > old.table_version);
    assert_eq!(
        record.outcome,
        RefreshOutcome::Committed {
            table_version: new.table_version.unwrap(),
            rows: 2
        }
    );
    assert_eq!(rows(&session, &table), 2);
}

/// An entry edited behind `CREATE`'s back: `CREATE` refuses such a view.
#[test]
fn an_always_incremental_view_over_a_full_only_query_names_the_query() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    view_over_source(dir.path(), &session, "a, current_timestamp() AS at");
    edit_definition(&session, |d| d.incremental = "ALWAYS".to_owned());
    let error = sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_MV_NOT_INCREMENTALIZABLE"
    );
}

/// `mv/plan_reasons.rs` and `EXPLAIN INCREMENTAL` classify one query the same way.
#[test]
fn a_refresh_and_explain_give_the_same_reasons_of_a_query() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    for (select, key) in [
        ("SELECT a FROM {t}", ""),
        ("SELECT a, current_timestamp() AS at FROM {t}", ""),
        ("SELECT percentile(a, 0.5) AS p FROM {t}", ""),
        ("SELECT DISTINCT a FROM {t}", ""),
        (
            "SELECT a, count(*) AS n, rand() AS r FROM {t} GROUP BY a",
            "",
        ),
        (
            "SELECT a, count(*) AS n, rand() AS r FROM {t} GROUP BY a",
            "n",
        ),
        (
            "SELECT a, count(*) AS n, rand() AS r FROM {t} GROUP BY a",
            "A",
        ),
    ] {
        let query = select.replace("{t}", &source);
        let declared = if key.is_empty() {
            query.clone()
        } else {
            format!("CREATE MATERIALIZED VIEW x PRIMARY KEY ({key}) AS {query}")
        };
        let explained = sql(&session, &format!("EXPLAIN INCREMENTAL {declared}")).unwrap();
        let text = explained[0].column(0).as_string_view().value(0);
        let shown: Vec<&str> = text
            .lines()
            .skip_while(|l| *l != "== Refresh-Level Reasons ==")
            .skip(1)
            .take_while(|l| !l.starts_with("== "))
            .filter(|l| *l != "(none)")
            .map(|l| l.split(':').next().unwrap())
            .collect();
        let key: Vec<String> = Some(key.to_owned())
            .filter(|k| !k.is_empty())
            .into_iter()
            .collect();
        let reasons = block_on(async {
            let analysis = session.mv_frame(&query, None).await?.analysis().await?;
            session.plan_reasons(&analysis, &key)
        })
        .unwrap();
        let reasons = RefreshReasons::new(reasons.reasons);
        let reasons: Vec<_> = reasons.as_slice().iter().map(ToString::to_string).collect();
        assert_eq!(reasons, shown, "{query}, key {key:?}: {text}");
    }
}

#[test]
fn a_never_incremental_view_says_so_and_not_that_state_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    edit_definition(&session, |d| d.incremental = "NEVER".to_owned());
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["incremental_never"]);
    assert_eq!(rows(&session, &dir.path().join("mv")), 2);
}

#[test]
fn a_changed_definition_is_the_reason_of_the_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    edit_definition(&session, |d| {
        d.query = format!("SELECT a + 1 AS a FROM {source}");
    });
    edit_entry(&session, |e| e.state.row_sum = Some("old".to_owned()));
    assert_eq!(refresh_reasons(&session), ["definition_changed"]);
    edit_entry(&session, |e| assert_eq!(e.state.row_sum, None));
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
}

/// A recompute writes no state, so the state from before it is given up, and what it read is recorded.
#[test]
fn a_recompute_gives_up_the_saved_state_and_marks_its_sources() {
    const OLD: &str = "0a5a6b1e-6d0c-4f0e-9a51-0c5a3a1f7b11";
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    let marked = |state: &MvState| {
        let marks = state.source_reads.values();
        marks.map(|m| m.version).collect::<Vec<_>>()
    };
    assert_eq!(marked(&times(&session).0), [1]);
    edit_state(&session, |state| {
        state.root = Some(crate::mv::store::RootRef {
            location: "file:///state".to_owned(),
            query_id: OLD.to_owned(),
            epoch: 0,
            source_rows: std::collections::BTreeMap::new(),
        });
    });
    edit_definition(&session, |d| d.incremental = "NEVER".to_owned());
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["incremental_never"]);
    let state = times(&session).0;
    assert_eq!(marked(&state), [2]);
    assert_eq!(state.root, None);
    assert_eq!(state.abandoned_roots.last().unwrap().query_id, OLD);
}

/// How many versions the Delta log of the table at `path` holds.
fn commits(path: &Path) -> usize {
    std::fs::read_dir(path.join("_delta_log")).map_or(0, |entries| {
        entries
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "json")
            })
            .count()
    })
}

#[test]
fn another_principals_view_reads_as_missing() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let definition = definition(&session, "SELECT 1 AS a", "auto");
    block_on(session.create_materialized_view(&["v".to_owned()], definition, dir.path())).unwrap();
    let eve = Principal::new("eve", PrincipalKind::User);
    let other = session.new_session_as(eve, Arc::new(AllowAll));
    let hidden = sql(&other, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    let missing = sql(&other, "REFRESH MATERIALIZED VIEW nothing").unwrap_err();
    assert_eq!(hidden.message(), missing.message());
}

#[test]
fn a_refresh_after_a_source_overwrite_holds_only_the_new_rows() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    let view = view_table(dir.path());
    let values = || ints(&session, &format!("SELECT a FROM {view} ORDER BY a"));
    assert_eq!(values(), [1]);

    // The overwrite replaces the row and keeps the row count: nothing to undo the old row with.
    sql(&session, &format!("INSERT OVERWRITE {source} VALUES (7)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["missing_operator_state"]);
    assert_eq!(values(), [7]);
}

/// The rows tied on `a` that a view's limit keeps are the first by its other columns, whatever order the table holds
/// them in and whatever a cached run of the same query kept.
#[test]
fn a_limit_keeps_the_same_tied_rows_whatever_their_order() {
    for (values, cached) in [
        ("(1, 9), (1, 3), (1, 7), (1, 2)", false),
        ("(1, 2), (1, 7), (1, 3), (1, 9)", false),
        ("(1, 9), (1, 7), (1, 3), (1, 2)", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let session = Session::new().unwrap();
        let source = format!("delta.`{}`", dir.path().join("source").display());
        sql(
            &session,
            &format!("CREATE TABLE {source} (a INT, b INT) USING delta"),
        )
        .unwrap();
        sql(&session, &format!("INSERT INTO {source} VALUES {values}")).unwrap();
        let query = format!("SELECT a, b FROM {source} ORDER BY a LIMIT 2");
        if cached {
            block_on(async { session.sql(&query).await?.cache().collect().await }).unwrap();
        }
        let table = dir.path().join("mv");
        let definition = definition(&session, &query, "auto");
        block_on(session.create_materialized_view(&["v".to_owned()], definition, &table)).unwrap();
        let kept = format!("SELECT b FROM delta.`{}` ORDER BY b", table.display());
        let kept: Vec<i32> = sql(&session, &kept)
            .unwrap()
            .iter()
            .flat_map(|batch| {
                let column = batch.column(0);
                column.as_primitive::<Int32Type>().values().to_vec()
            })
            .collect();
        assert_eq!(kept, [2, 3], "{values}, cached: {cached}");
    }
}

/// The actions of each commit in the log of the Delta table at `table`, oldest first.
#[cfg(feature = "streaming-state")]
pub(in crate::mv) fn log_actions(table: &Path) -> Vec<Vec<serde_json::Value>> {
    let commit = |version: usize| {
        let file = table.join(format!("_delta_log/{version:020}.json"));
        let text = std::fs::read_to_string(file).unwrap();
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    (0..commits(table)).map(commit).collect()
}

/// The names of the data files the newest version of the unpartitioned Delta table at `table` reads.
#[cfg(feature = "streaming-state")]
pub(in crate::mv) fn live_files(table: &Path) -> std::collections::BTreeSet<String> {
    let mut live = std::collections::BTreeSet::new();
    for actions in log_actions(table) {
        // A file with a new deletion vector is removed and added in one commit.
        for path in actions.iter().filter_map(|a| a["remove"]["path"].as_str()) {
            live.remove(path);
        }
        let added = actions.iter().filter_map(|a| a["add"]["path"].as_str());
        live.extend(added.map(str::to_owned));
    }
    live
}

/// Deletes the data files of the Delta table at `table` that its newest version does not read, as a `VACUUM`
/// without retention does; returns how many.
#[cfg(feature = "streaming-state")]
pub(in crate::mv) fn delete_unread_files(table: &Path) -> usize {
    let live = live_files(table);
    assert!(!live.is_empty());
    let mut deleted = 0;
    for file in std::fs::read_dir(table).unwrap() {
        let path = file.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if path.extension().is_some_and(|e| e == "parquet") && !live.contains(name) {
            std::fs::remove_file(&path).unwrap();
            deleted += 1;
        }
    }
    deleted
}

/// The view's table as [`view_over_source`] stores it.
fn view_table(dir: &Path) -> String {
    format!("delta.`{}`", dir.join("mv").display())
}

/// The first column of `query`'s rows.
fn ints(session: &Session, query: &str) -> Vec<i32> {
    sql(session, query)
        .unwrap()
        .iter()
        .flat_map(|batch| {
            let column = batch.column(0).as_primitive::<Int32Type>();
            column.values().to_vec()
        })
        .collect()
}

#[test]
fn a_refresh_reads_the_source_and_not_a_cached_relation() {
    // A refresh drops cached file reads, so each kind starts from its own
    // stale cache.
    for refresh in ["", " FULL"] {
        let dir = tempfile::tempdir().unwrap();
        let session = Session::new().unwrap();
        let source = view_over_source(dir.path(), &session, "a");
        let read = format!("SELECT a FROM {source}");
        let _cached = block_on(session.sql(&read)).unwrap().cache();
        assert_eq!(ints(&session, &read), [1]);

        // Another session's write leaves this session's cached rows as they were.
        let writer = Session::new().unwrap();
        sql(&writer, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
        assert_eq!(ints(&session, &read), [1], "the cached relation is stale");

        sql(&session, &format!("REFRESH MATERIALIZED VIEW v{refresh}")).unwrap();
        let stored = format!("SELECT a FROM {} ORDER BY a", view_table(dir.path()));
        assert_eq!(ints(&writer, &stored), [1, 2], "refresh{refresh}");
    }
}

#[test]
fn a_refresh_drops_cached_reads_of_the_view_table() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    let read = format!("SELECT a FROM {} ORDER BY a", view_table(dir.path()));
    let _cached = block_on(session.sql(&read)).unwrap().cache();
    assert_eq!(ints(&session, &read), [1]);

    let writer = Session::new().unwrap();
    sql(&writer, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap();
    assert_eq!(ints(&session, &read), [1, 2]);
}

/// The local directory the stored view `v` names as its table.
#[cfg(any(unix, feature = "streaming-state"))]
pub(in crate::mv) fn stored_location(session: &Session) -> std::path::PathBuf {
    let stored = session.runtime().mvs.store.get(&name(session)).unwrap();
    let MvStorage::Lake { location, .. } = stored.unwrap().entry.storage;
    url::Url::parse(&location).unwrap().to_file_path().unwrap()
}

#[cfg(unix)]
#[test]
fn a_refresh_writes_the_directory_the_create_was_allowed() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let (allowed, other, link) = (root.join("allowed"), root.join("other"), root.join("link"));
    std::fs::create_dir(&allowed).unwrap();
    std::fs::create_dir(&other).unwrap();
    symlink(&allowed, &link).unwrap();
    let session = Session::new().unwrap();
    let definition = definition(&session, "SELECT 1 AS a", "auto");
    let table = link.join("mv");
    block_on(session.create_materialized_view(&["v".to_owned()], definition, &table)).unwrap();
    assert_eq!(stored_location(&session), allowed.join("mv"));

    let before = commits(&allowed.join("mv"));
    std::fs::remove_file(&link).unwrap();
    symlink(&other, &link).unwrap();
    sql(&session, "REFRESH MATERIALIZED VIEW v FULL").unwrap();
    assert!(commits(&allowed.join("mv")) > before);
    assert!(!other.join("mv").exists(), "the link was followed again");
}

#[test]
fn a_first_refresh_is_retried_over_the_table_it_created() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    view_over_source(dir.path(), &session, "a");
    // As if the first refresh stopped between creating the table and recording its id.
    let store = &session.runtime().mvs.store;
    let mut stored = store.get(&name(&session)).unwrap().unwrap();
    stored.entry.table_id = None;
    stored.entry.state = MvState::default();
    let mut other = stored.entry.clone();
    let revision = store.replace(stored.entry, stored.revision).unwrap();
    sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap();
    assert_eq!(rows(&session, &dir.path().join("mv")), 1);
    assert!(revision.is_some());

    // Another view does not take that table over.
    let stored = store.get(&name(&session)).unwrap().unwrap();
    other.id = crate::session::job_uuid();
    store.replace(other, stored.revision).unwrap().unwrap();
    sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
}

#[test]
fn a_result_row_limit_does_not_cap_a_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("resource-groups.json");
    std::fs::write(
        &path,
        r#"{"rootGroups": [{"name": "root", "hardConcurrencyLimit": 8, "maxQueued": 8,
            "perQueryResultRowsLimit": 1}], "defaultGroup": "root"}"#,
    )
    .unwrap();
    let runtime = crate::EngineRuntime::builder()
        .config(
            "krishiv.workload.resourceGroups.file",
            path.to_string_lossy().into_owned(),
        )
        .build()
        .unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    let query = "SELECT * FROM VALUES (1), (2), (3) AS t(a)";
    sql(&session, query).unwrap_err();
    let definition = definition(&session, query, "auto");
    let table = dir.path().join("mv");
    block_on(session.create_materialized_view(&["v".to_owned()], definition, &table)).unwrap();
    assert_eq!(rows(&Session::new().unwrap(), &table), 3);
}

#[test]
fn a_refresh_charges_its_rows_and_stops_at_the_memory_limit() {
    let session = Session::new().unwrap();
    let pool = |limit| -> Arc<dyn MemoryPool> {
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            spill_scratch_reserve: 0,
            resident_guard: false,
            ..krishiv_memory::MemoryConfig::default()
        })
    };
    let frame = || block_on(session.sql("SELECT id FROM range(10000)")).unwrap();
    let roomy = pool(64 << 20);
    let (_, rows, reservation) = block_on(mv_rows(frame(), &roomy)).unwrap();
    let held: usize = rows.iter().map(RecordBatch::get_array_memory_size).sum();
    assert!(roomy.reserved() >= held, "the rows are charged");
    drop(reservation);
    assert_eq!(roomy.reserved(), 0);

    let tiny = pool(1 << 10);
    assert!(block_on(mv_rows(frame(), &tiny)).is_err());
    assert_eq!(
        tiny.reserved(),
        0,
        "a refused refresh gives its memory back"
    );
}
