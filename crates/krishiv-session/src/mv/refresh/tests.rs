// SPDX-License-Identifier: Apache-2.0
//! Full refreshes of one materialized view over a Delta table.

use futures::executor::block_on;
use krishiv_plan::analyzer::{AllowAll, Principal, PrincipalKind};

use super::*;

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
    assert_eq!(reasons, ["", "incremental_unavailable", "initial_refresh"]);
    let state = session.runtime().mvs.store.get(&name(&session)).unwrap();
    assert_eq!(state.unwrap().entry.state.epoch, 3);

    let taken = block_on(session.create_materialized_view(&["v".to_owned()], definition, &table));
    assert_eq!(
        taken.unwrap_err().error_class().name(),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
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
