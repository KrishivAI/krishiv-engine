// SPDX-License-Identifier: Apache-2.0
//! Global temporary views are shared by the sessions of one principal on a runtime and by no other
//! principal's (Spark's `GlobalTempViewManager` of `SharedState`). The expectations are a Spark
//! 4.2.0 run of `s1` and `s2 = s1.newSession()` (`createGlobalTempView` over a `createDataFrame`,
//! `CREATE GLOBAL TEMPORARY VIEW`, `SHOW VIEWS IN global_temp`, `listTables`, create, replace and
//! drop from the other session, a view over the other session's function), in
//! `tests/fixtures/spark-4.2.0/global-temp-views/`.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_session::{AllowAll, Principal, PrincipalKind, Session};

async fn ints(s: &Session, sql: &str) -> Vec<i32> {
    let batches = s
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect()
}

async fn strings(s: &Session, sql: &str, column: usize) -> Vec<String> {
    let batches = s
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut out = Vec::new();
    for b in &batches {
        let c = arrow_cast::cast(b.column(column), &DataType::Utf8).expect("cast");
        out.extend(
            c.as_string::<i32>()
                .iter()
                .map(|v| v.unwrap_or("").to_owned()),
        );
    }
    out
}

async fn fails(s: &Session, sql: &str) -> String {
    failure(s, sql).await.error_class().name().to_owned()
}

async fn failure(s: &Session, sql: &str) -> krishiv_common::error::KrishivError {
    match s.sql(sql).await {
        Ok(df) => df.collect().await.expect_err("fails"),
        Err(e) => e,
    }
}

async fn run(s: &Session, sql: &str) {
    s.sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
}

/// `s1`'s temporary table `loc` (ids 1, 2), as `createDataFrame` would make it.
fn register_loc(s: &Session) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .expect("batch");
    s.register_batches("loc", schema, vec![batch])
        .expect("register");
}

#[tokio::test]
async fn a_new_session_reads_lists_replaces_and_drops_the_other_sessions_global_views() {
    let s1 = Session::new().expect("session");
    register_loc(&s1);
    s1.table("loc")
        .create_global_temp_view("g1")
        .await
        .expect("g1");
    run(&s1, "CREATE GLOBAL TEMPORARY VIEW g2 AS SELECT 42 AS x").await;
    let s2 = s1.new_session();

    // The in-memory data of `s1` is read through the view's pin.
    assert_eq!(
        ints(&s2, "SELECT id FROM global_temp.g1 ORDER BY id").await,
        [1, 2]
    );
    assert_eq!(ints(&s2, "SELECT x FROM global_temp.g2").await, [42]);
    // `s1`'s local temporary table is not listed in `global_temp`.
    assert_eq!(
        strings(&s2, "SHOW VIEWS IN global_temp", 1).await,
        ["g1", "g2"]
    );
    let listed: Vec<(String, bool)> = s2
        .catalog()
        .list_tables(Some("global_temp"), None)
        .await
        .expect("list")
        .into_iter()
        .map(|t| (t.name, t.is_temporary))
        .collect();
    assert_eq!(listed, [("g1".to_owned(), true), ("g2".to_owned(), true)]);
    assert!(s2.sql("SELECT * FROM loc").await.is_err());

    let taken = failure(&s2, "CREATE GLOBAL TEMPORARY VIEW g2 AS SELECT 1 AS y").await;
    assert_eq!(
        taken.error_class().name(),
        "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    // Spark names the SQL statement's view without its namespace.
    assert!(
        taken
            .to_string()
            .contains("Cannot create the temporary view `g2` because it already exists"),
        "{taken}"
    );
    // `s1` read `g2` before: its cached analysis must see the replacement.
    run(
        &s2,
        "CREATE OR REPLACE GLOBAL TEMPORARY VIEW g2 AS SELECT 7 AS y",
    )
    .await;
    assert_eq!(ints(&s1, "SELECT * FROM global_temp.g2").await, [7]);

    assert!(
        s2.catalog()
            .drop_global_temp_view("g1")
            .await
            .expect("drop")
    );
    assert_eq!(
        fails(&s1, "SELECT * FROM global_temp.g1").await,
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert!(
        !s1.catalog()
            .drop_global_temp_view("nope")
            .await
            .expect("drop")
    );
    run(&s1, "DROP VIEW global_temp.g2").await;
    assert!(
        !s2.catalog()
            .table_exists("global_temp.g2")
            .await
            .expect("exists")
    );
}

#[tokio::test]
async fn a_global_view_over_another_sessions_function_is_unresolved_there() {
    let s1 = Session::new().expect("session");
    let s2 = s1.new_session();
    run(
        &s2,
        "CREATE TEMPORARY FUNCTION plus1(x INT) RETURNS INT RETURN x + 1",
    )
    .await;
    run(
        &s2,
        "CREATE GLOBAL TEMPORARY VIEW gu AS SELECT plus1(1) AS z",
    )
    .await;
    assert_eq!(ints(&s2, "SELECT z FROM global_temp.gu").await, [2]);
    // The view's text is analysed in the reader's session, which has no `plus1`.
    assert_eq!(
        fails(&s1, "SELECT * FROM global_temp.gu").await,
        "UNRESOLVED_ROUTINE"
    );
}

#[tokio::test]
async fn a_dataframe_global_view_keeps_what_it_read_after_the_creator_changes_its_names() {
    let s1 = Session::new().expect("session");
    register_loc(&s1);
    // A local DataFrame view over `loc` (its own pin), then a global view over the local view.
    s1.table("loc")
        .create_or_replace_temp_view("lv")
        .await
        .expect("lv");
    s1.sql("SELECT id FROM lv WHERE id > 1")
        .await
        .expect("sql")
        .create_global_temp_view("g")
        .await
        .expect("g");
    let s2 = s1.new_session();
    run(&s1, "DROP VIEW lv").await;
    run(
        &s1,
        "CREATE OR REPLACE TEMPORARY VIEW loc AS SELECT 9 AS id",
    )
    .await;
    assert_eq!(ints(&s2, "SELECT * FROM global_temp.g").await, [2]);
    assert_eq!(ints(&s1, "SELECT * FROM global_temp.g").await, [2]);
    // Dropped from either session, the view and its pins go.
    run(&s2, "DROP VIEW global_temp.g").await;
    assert_eq!(
        fails(&s1, "SELECT * FROM global_temp.g").await,
        "TABLE_OR_VIEW_NOT_FOUND"
    );
}

#[tokio::test]
async fn a_cloned_session_shares_the_global_views() {
    let s1 = Session::new().expect("session");
    let s3 = s1.clone_session().expect("clone");
    run(&s3, "CREATE GLOBAL TEMPORARY VIEW gc AS SELECT 5 AS c").await;
    assert_eq!(ints(&s1, "SELECT c FROM global_temp.gc").await, [5]);
}

#[tokio::test]
async fn another_principal_has_global_views_of_its_own() {
    let owner = Session::builder()
        .principal(Principal::new("alice", PrincipalKind::User))
        .build()
        .expect("session");
    run(&owner, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 1 AS a").await;
    let other = owner.new_session_as(
        Principal::new("bob", PrincipalKind::User),
        Arc::new(AllowAll),
    );
    assert_eq!(
        fails(&other, "SELECT * FROM global_temp.g").await,
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert!(
        strings(&other, "SHOW VIEWS IN global_temp", 1)
            .await
            .is_empty()
    );
    // Bob's view of the same name is his own.
    run(&other, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 2 AS a").await;
    assert_eq!(ints(&owner, "SELECT a FROM global_temp.g").await, [1]);
    assert_eq!(ints(&other, "SELECT a FROM global_temp.g").await, [2]);
    // A second session of Alice's (as a server makes one per connection) shares hers.
    let again = owner.new_session_as(
        Principal::new("alice", PrincipalKind::User),
        Arc::new(AllowAll),
    );
    assert_eq!(ints(&again, "SELECT a FROM global_temp.g").await, [1]);
}

/// A local DataFrame view made in `maker` over the global view `g` (over `s1`'s in-memory
/// `loc`), then `g` changed by `s1` with `change`: the local view still reads what it read.
/// Spark 4.2.0 gives `[1, 2]` in all four cases (`global-temp-views/local-over-global.out`).
async fn local_view_outlives_its_global_view(same_session: bool, change: &str) {
    let s1 = Session::new().expect("session");
    register_loc(&s1);
    s1.table("loc")
        .create_global_temp_view("g")
        .await
        .expect("g");
    let s2 = s1.new_session();
    let maker = if same_session { &s1 } else { &s2 };
    maker
        .sql("SELECT id FROM global_temp.g")
        .await
        .expect("sql")
        .create_or_replace_temp_view("lv")
        .await
        .expect("lv");
    run(&s1, change).await;
    assert_eq!(ints(maker, "SELECT id FROM lv ORDER BY id").await, [1, 2]);
}

#[tokio::test]
async fn a_local_view_over_a_global_view_keeps_its_data_when_the_global_view_is_dropped() {
    local_view_outlives_its_global_view(true, "DROP VIEW global_temp.g").await;
    local_view_outlives_its_global_view(false, "DROP VIEW global_temp.g").await;
}

#[tokio::test]
async fn a_local_view_over_a_global_view_keeps_its_data_when_the_global_view_is_replaced() {
    let replace = "CREATE OR REPLACE GLOBAL TEMPORARY VIEW g AS SELECT 9 AS id";
    local_view_outlives_its_global_view(true, replace).await;
    local_view_outlives_its_global_view(false, replace).await;
}

/// `ALTER VIEW global_temp.g RENAME TO h` in a new session renames the view its parent reads, and a
/// taken name is refused (`global-temp-views/rename.out`, Spark 4.2.0).
#[tokio::test]
async fn a_global_view_renamed_in_a_new_session_is_renamed_for_its_parent() {
    let s1 = Session::new().expect("session");
    run(&s1, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 1 AS id").await;
    run(&s1, "CREATE GLOBAL TEMPORARY VIEW taken AS SELECT 2 AS id").await;
    let s2 = s1.new_session();
    run(&s2, "ALTER VIEW global_temp.g RENAME TO h").await;
    assert_eq!(ints(&s1, "SELECT id FROM global_temp.h").await, [1]);
    assert_eq!(
        fails(&s1, "SELECT id FROM global_temp.g").await,
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        fails(&s1, "ALTER VIEW global_temp.h RENAME TO taken").await,
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
}
