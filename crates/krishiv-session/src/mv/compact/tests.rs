// SPDX-License-Identifier: Apache-2.0
//! The small files of a view's table are merged after a refresh, and the view goes on as before.

#[cfg(feature = "streaming-state")]
use krishiv_common::config::MV_COMPACT_AFTER_FILES;
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

use super::sort_columns;
#[cfg(feature = "streaming-state")]
use crate::mv::refresh::tests::{
    block_on, delete_unread_files, live_files, log_actions, sql, stored_location,
};
#[cfg(feature = "streaming-state")]
use crate::session::Session;

#[cfg(feature = "streaming-state")]
const QUERY: &str = "SELECT k, v FROM s";

#[cfg(feature = "streaming-state")]
/// A view `v` of `s (k, v)`, whose table is merged from `after_files` files on.
fn world(after_files: u32) -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("wh");
    let runtime = crate::EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", warehouse.to_str().unwrap())
        .build()
        .unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    let key = MV_COMPACT_AFTER_FILES.key;
    for text in [
        format!("SET {key} = {after_files}"),
        "CREATE TABLE s (k INT, v INT) USING delta".to_owned(),
        "INSERT INTO s VALUES (100, 0)".to_owned(),
        format!("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS {QUERY}"),
    ] {
        sql(&session, &text).unwrap_or_else(|e| panic!("{text}: {e}"));
    }
    (dir, session)
}

#[cfg(feature = "streaming-state")]
fn count(session: &Session, query: &str) -> i64 {
    let rows = sql(session, query).unwrap();
    let column = rows[0].column(0);
    arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(column).value(0)
}

#[cfg(feature = "streaming-state")]
/// Adds the row `(k, k)` to `s` and refreshes `v`, which then holds the rows of its query.
fn step(session: &Session, k: i32) {
    sql(session, &format!("INSERT INTO s VALUES ({k}, {k})")).unwrap();
    sql(session, "REFRESH MATERIALIZED VIEW v").unwrap();
    let differ = format!(
        "SELECT count(*) FROM ((SELECT * FROM v EXCEPT ALL {QUERY}) \
         UNION ALL ({QUERY} EXCEPT ALL SELECT * FROM v))"
    );
    assert_eq!(count(session, &differ), 0, "after row {k}");
}

#[cfg(feature = "streaming-state")]
fn files(session: &Session) -> usize {
    live_files(&stored_location(session)).len()
}

#[cfg(feature = "streaming-state")]
/// The commits of `v` that `OPTIMIZE` its table.
fn merges(session: &Session) -> usize {
    let log = log_actions(&stored_location(session));
    let operations = log.iter().flatten().map(|a| &a["commitInfo"]["operation"]);
    operations.filter(|o| *o == "OPTIMIZE").count()
}

#[test]
#[cfg(feature = "streaming-state")]
fn a_refresh_merges_the_small_files_and_the_next_one_goes_on_from_changes() {
    let (_dir, session) = world(4);
    for k in (0..12).rev() {
        step(&session, k);
        assert!(files(&session) < 4, "after row {k}");
        let store = &session.runtime().mvs.store;
        let name = session.mv_name(&["v".to_owned()]);
        let last = store.history(&name).unwrap().pop().unwrap();
        assert_eq!(last.reasons, [""; 0], "after row {k}");
    }
    assert!(merges(&session) >= 3);
}

/// The drift check reads the view's table at the recorded version, so a merge has to move it: the files of the
/// version before the merge may be gone.
#[test]
#[cfg(feature = "streaming-state")]
fn a_merge_is_recorded_as_the_version_of_the_view() {
    use crate::mv::store::CheckOutcome;
    let (_dir, session) = world(4);
    for k in 0..3 {
        step(&session, k);
    }
    assert_eq!(merges(&session), 1);
    let store = &session.runtime().mvs.store;
    let name = session.mv_name(&["v".to_owned()]);
    let recorded = store.get(&name).unwrap().unwrap().entry.state.table_version;
    let table = stored_location(&session);
    let newest = log_actions(&table).len() - 1;
    assert_eq!(recorded, Some(i64::try_from(newest).unwrap()));

    assert!(delete_unread_files(&table) >= 4);
    // The cache can still hold them.
    session.state.io.cache().clear();
    let key = krishiv_common::config::IVM_DRIFT_CHECK_INTERVAL.key;
    session.conf().set(key, "1us").unwrap();
    block_on(session.check_drift_when_due(&name, 0)).unwrap();
    let checks = store.checks(&name).unwrap();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].outcome, CheckOutcome::Clean);
    session.conf().set(key, "0").unwrap();
    step(&session, 3);
}

/// Another table at the view's path is not merged.
#[test]
#[cfg(feature = "streaming-state")]
fn a_table_that_is_not_the_view_s_is_left_alone() {
    let (_dir, session) = world(0);
    for k in 0..4 {
        step(&session, k);
    }
    let after = MV_COMPACT_AFTER_FILES.key;
    sql(&session, &format!("SET {after} = 2")).unwrap();
    let store = &session.runtime().mvs.store;
    let name = session.mv_name(&["v".to_owned()]);
    let own = store.get(&name).unwrap().unwrap();
    for id in [Some("another".to_owned()), None] {
        let mut stored = store.get(&name).unwrap().unwrap();
        stored.entry.table_id = id;
        store
            .replace(stored.entry, stored.revision)
            .unwrap()
            .unwrap();
        assert!(!block_on(session.compact_view(&name)).unwrap());
    }
    assert_eq!(merges(&session), 0);

    let revision = store.get(&name).unwrap().unwrap().revision;
    store.replace(own.entry, revision).unwrap().unwrap();
    assert!(block_on(session.compact_view(&name)).unwrap());
    assert_eq!(merges(&session), 1);
}

#[test]
#[cfg(feature = "streaming-state")]
fn zero_turns_the_merges_off() {
    let (_dir, session) = world(0);
    for k in 0..5 {
        step(&session, k);
    }
    assert_eq!(files(&session), 6);
    assert_eq!(merges(&session), 0);
}

#[test]
fn a_view_is_sorted_by_its_key_or_by_all_its_columns() {
    let column = |name: &str, data_type| TableColumn {
        name: name.to_owned(),
        data_type,
        nullable: true,
        char_varchar: None,
    };
    let columns = [
        column("a", DataType::Integer),
        column("b", DataType::Binary),
        column("c", DataType::String),
        column("d", DataType::Date),
        column("e", DataType::Long),
        column("f", DataType::Long),
    ];
    assert_eq!(sort_columns(&columns, None), ["a", "c", "d", "e"]);
    assert_eq!(sort_columns(&columns, Some(vec![5, 1, 0])), ["f", "a"]);
    // One row has no order.
    assert!(sort_columns(&columns, Some(Vec::new())).is_empty());
}
