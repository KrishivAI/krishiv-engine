// SPDX-License-Identifier: Apache-2.0
//! Refreshes of one materialized view: full recomputes, and the skip when nothing changed.

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use krishiv_plan::analyzer::{AllowAll, Principal, PrincipalKind};

use super::*;

/// A Delta write uses Tokio's blocking pool, so these tests need its runtime.
fn block_on<T>(f: impl Future<Output = T>) -> T {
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

fn sql(session: &Session, query: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { session.sql(query).await?.collect().await })
}

fn rows(session: &Session, table: &Path) -> usize {
    let query = format!("SELECT * FROM delta.`{}`", table.display());
    sql(session, &query)
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

fn name(session: &Session) -> MvName {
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
    assert_eq!(reasons, ["", "initial_refresh", "no_source_change"]);
    let state = session.runtime().mvs.store.get(&name(&session)).unwrap();
    assert_eq!(state.unwrap().entry.state.epoch, 2);

    let taken = block_on(session.create_materialized_view(&["v".to_owned()], definition, &table));
    assert_eq!(
        taken.unwrap_err().error_class().name(),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
}

/// A view over a one-row Delta table at `dir/source`, stored at `dir/mv`.
fn view_over_source(dir: &Path, session: &Session, select: &str) -> String {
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
fn refresh_reasons(session: &Session) -> Vec<String> {
    sql(session, "REFRESH MATERIALIZED VIEW v").unwrap();
    let store = &session.runtime().mvs.store;
    let history = store.history(&name(session)).unwrap();
    let last = history.iter().max_by_key(|r| r.started_us).unwrap();
    last.reasons.clone()
}

/// The view's stored state, and the newest refresh record of view `v`.
fn times(session: &Session) -> (MvState, RefreshRecord) {
    let store = &session.runtime().mvs.store;
    let state = store.get(&name(session)).unwrap().unwrap().entry.state;
    let history = store.history(&name(session)).unwrap();
    let last = history.into_iter().max_by_key(|r| r.started_us).unwrap();
    (state, last)
}

fn edit_state(session: &Session, edit: impl FnOnce(&mut MvState)) {
    let store = &session.runtime().mvs.store;
    let mut stored = store.get(&name(session)).unwrap().unwrap();
    edit(&mut stored.entry.state);
    store
        .replace(stored.entry, stored.revision)
        .unwrap()
        .unwrap();
}

#[test]
fn an_idle_view_moves_its_data_time_and_not_its_source_commit_time() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let start = now_us();
    let source = view_over_source(dir.path(), &session, "a");
    let (first, record) = times(&session);
    let t1 = first.data_time_us.unwrap();
    assert!(t1 >= start && t1 <= now_us());
    assert_eq!(record.data_time_before_us, None);
    assert_eq!(record.data_time_after_us, Some(t1));
    let committed = first.source_commit_time_us.unwrap();

    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
    let (second, record) = times(&session);
    let t2 = second.data_time_us.unwrap();
    assert!(t2 > t1);
    assert_eq!(second.source_commit_time_us, Some(committed));
    assert_eq!(record.data_time_before_us, Some(t1));
    assert_eq!(record.data_time_after_us, Some(t2));

    // Delta's commit times are in milliseconds.
    std::thread::sleep(std::time::Duration::from_millis(5));
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["incremental_unavailable"]);
    let (third, _) = times(&session);
    assert!(third.data_time_us.unwrap() > t2);
    assert!(third.source_commit_time_us.unwrap() > committed);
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
    let ahead = Some(now_us() + 3_600_000_000);
    edit_state(&session, |state| state.data_time_us = ahead);
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
    assert_eq!(times(&session).0.data_time_us, ahead);
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["incremental_unavailable"]);
    assert_eq!(times(&session).0.data_time_us, ahead);
}

#[test]
fn a_refresh_runs_again_when_a_source_changed() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let source = view_over_source(dir.path(), &session, "a");
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["incremental_unavailable"]);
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
        ["incremental_unavailable", "mv_table_modified_externally"]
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
    assert_eq!(refresh_reasons(&session), ["incremental_unavailable"]);
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
}

#[test]
fn a_time_dependent_view_is_never_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    view_over_source(dir.path(), &session, "a, current_timestamp() AS at");
    assert_eq!(refresh_reasons(&session), ["incremental_unavailable"]);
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

#[test]
fn an_always_incremental_view_refuses_a_plain_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let definition = definition(&session, "SELECT 1 AS a", "always");
    block_on(session.create_materialized_view(&["v".to_owned()], definition, dir.path())).unwrap();
    let error = sql(&session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_MV_NOT_INCREMENTALIZABLE"
    );
    sql(&session, "REFRESH MATERIALIZED VIEW v FULL").unwrap();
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
    assert_eq!(refresh_reasons(&session), ["incremental_unavailable"]);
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
