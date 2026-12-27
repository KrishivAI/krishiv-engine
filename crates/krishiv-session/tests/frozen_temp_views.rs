// SPDX-License-Identifier: Apache-2.0
//! A DataFrame keeps the temporary views it was made from: replacing or dropping a name later does
//! not change what the frame reads (EX-E8). The expected rows are what Spark 4.2.0 answered to the
//! same steps (2026-12-25).

#![cfg(test)]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::{DataFrame, Session};

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await.unwrap().collect().await }).unwrap();
}

fn frame(s: &Session, sql: &str) -> DataFrame {
    block_on(s.sql(sql)).unwrap()
}

/// The first column of `df`, sorted.
fn values(df: &DataFrame) -> Vec<String> {
    let mut out = Vec::new();
    for batch in block_on(df.collect()).unwrap() {
        let text = arrow_cast::cast(batch.column(0), &arrow_schema::DataType::Utf8).unwrap();
        out.extend(
            text.as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_owned()),
        );
    }
    out.sort();
    out
}

fn register(df: &DataFrame, name: &str) {
    block_on(df.create_or_replace_temp_view(name)).unwrap();
}

fn view(s: &Session, name: &str, rows: u32) {
    run(
        s,
        &format!("CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT id FROM range({rows})"),
    );
}

#[test]
fn a_replaced_view_does_not_change_a_frame_made_before() {
    let s = Session::new().unwrap();
    register(&frame(&s, "SELECT id FROM range(3)"), "o");
    let raw = s.table("o");
    register(&raw.filter(s.expr("id > 0").unwrap()), "o");
    assert_eq!(values(&raw), ["0", "1", "2"]);
    assert_eq!(values(&s.table("o")), ["1", "2"]);
    assert_eq!(values(&raw.subtract(&s.table("o"))), ["0"]);
    // The kept frame's columns are still qualified by the name it read.
    assert_eq!(values(&raw.filter(s.expr("o.id > 1").unwrap())), ["2"]);
    // A view made from the kept frame reads what the frame reads.
    register(&raw, "again");
    assert_eq!(values(&s.table("again")), ["0", "1", "2"]);
}

#[test]
fn a_dropped_view_is_still_read_by_frames_made_before() {
    let s = Session::new().unwrap();
    view(&s, "d", 3);
    let table = s.table("d");
    let query = frame(&s, "SELECT id FROM d");
    let cte = frame(&s, "WITH x AS (SELECT * FROM d) SELECT id FROM x");
    let subquery = frame(&s, "SELECT (SELECT max(id) FROM d) AS m");
    run(&s, "DROP VIEW d");
    assert_eq!(values(&table), ["0", "1", "2"]);
    assert_eq!(values(&query), ["0", "1", "2"]);
    assert_eq!(values(&cte), ["0", "1", "2"]);
    assert_eq!(values(&subquery), ["2"]);
}

#[test]
fn a_view_replaced_from_itself_in_a_loop() {
    let s = Session::new().unwrap();
    view(&s, "v", 3);
    let mut df = s.table("v");
    for _ in 0..3 {
        df = frame(&s, "SELECT id + 1 AS id FROM v");
        register(&df, "v");
    }
    assert_eq!(values(&s.table("v")), ["3", "4", "5"]);
    assert_eq!(values(&df), ["3", "4", "5"]);
}

#[test]
fn a_frame_of_a_sql_view_keeps_the_views_it_follows() {
    let s = Session::new().unwrap();
    view(&s, "b", 2);
    run(&s, "CREATE TEMPORARY VIEW sv AS SELECT * FROM b");
    let before = s.table("sv");
    view(&s, "b", 5);
    assert_eq!(values(&before), ["0", "1"]);
    assert_eq!(values(&s.table("sv")), ["0", "1", "2", "3", "4"]);
}

#[test]
fn frames_of_two_definitions_of_one_name_keep_their_own() {
    let s = Session::new().unwrap();
    view(&s, "m", 2);
    let old = s.table("m");
    view(&s, "m", 3);
    let new = s.table("m");
    view(&s, "m", 1);
    assert_eq!(values(&old.union(&new)), ["0", "0", "1", "1", "2"]);
}

#[test]
fn a_frame_of_a_global_view_keeps_it() {
    let s = Session::new().unwrap();
    view(&s, "src", 2);
    block_on(s.table("src").create_or_replace_global_temp_view("g")).unwrap();
    let kept = s.table("global_temp.g");
    block_on(frame(&s, "SELECT id FROM range(4)").create_or_replace_global_temp_view("g")).unwrap();
    assert_eq!(values(&kept), ["0", "1"]);
    run(&s, "DROP VIEW global_temp.g");
    assert_eq!(values(&kept), ["0", "1"]);
}

#[test]
fn frames_of_one_definition_share_what_they_keep() {
    let s = Session::new().unwrap();
    view(&s, "r", 2);
    let frames: Vec<DataFrame> = (0..50).map(|_| s.table("r")).collect();
    drop(frames);
    let last = s.table("r");
    view(&s, "r", 1);
    assert_eq!(values(&last), ["0", "1"]);
}

/// The frame keeps the copies of the views a global SQL view reads, not only a copy of the global
/// view.
#[test]
fn a_frame_of_a_global_sql_view_keeps_the_views_it_follows() {
    let s = Session::new().unwrap();
    view(&s, "src", 2);
    run(&s, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT * FROM src");
    let kept = s.table("global_temp.g");
    view(&s, "src", 5);
    // Another frame makes the session drop the copies nobody keeps.
    let after = s.table("global_temp.g");
    assert_eq!(values(&kept), ["0", "1"]);
    assert_eq!(values(&after), ["0", "1", "2", "3", "4"]);
    run(&s, "DROP VIEW src");
    assert_eq!(values(&kept), ["0", "1"]);
}

#[test]
fn a_view_over_a_table_does_not_take_a_later_temporary_view_of_that_name() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    run(&s, "CREATE TABLE t (id BIGINT) USING parquet");
    run(&s, "INSERT INTO t VALUES (7)");
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT * FROM t");
    view(&s, "t", 2);
    let kept = s.table("v");
    assert_eq!(values(&kept), ["7"]);
    view(&s, "t", 3);
    assert_eq!(values(&kept), ["7"]);
    run(&s, "DROP VIEW t");
    assert_eq!(values(&kept), ["7"]);
    assert_eq!(values(&s.table("v")), ["7"]);
}

#[test]
fn a_with_clause_hides_a_view_only_where_its_name_is_in_scope() {
    let s = Session::new().unwrap();
    view(&s, "v", 2);
    // The body of `v` reads the view `v`.
    let own_name = frame(
        &s,
        "WITH v AS (SELECT id + 10 AS id FROM v) SELECT id FROM v",
    );
    // The second branch is outside the clause.
    let outside = frame(
        &s,
        "SELECT id FROM (WITH v AS (SELECT 7L AS id) SELECT id FROM v) UNION ALL SELECT id FROM v",
    );
    view(&s, "v", 4);
    assert_eq!(values(&own_name), ["10", "11"]);
    assert_eq!(values(&outside), ["0", "1", "7"]);
    run(&s, "DROP VIEW v");
    assert_eq!(values(&own_name), ["10", "11"]);
    assert_eq!(values(&outside), ["0", "1", "7"]);
}

/// Before Spark 4.2, `session.t` is the table `t` of the schema `session`.
#[test]
fn before_4_2_the_session_qualifier_reads_a_table() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .profile(krishiv_plan::analyzer::SparkProfile::V4_1)
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    run(&s, "CREATE SCHEMA session");
    run(&s, "CREATE TABLE session.t (id BIGINT) USING parquet");
    run(&s, "INSERT INTO session.t VALUES (7)");
    view(&s, "t", 2);
    let kept = s.table("session.t");
    assert_eq!(values(&kept), ["7"]);
    // Replacing the view must not make the frame read a copy of it.
    view(&s, "t", 3);
    assert_eq!(values(&kept), ["7"]);
}
