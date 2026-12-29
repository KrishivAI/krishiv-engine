// SPDX-License-Identifier: Apache-2.0
//! `spark.read.format("jdbc")` from a running PostgreSQL server: what the write put there is read back.
//! The server and the variables are those of `jdbc_write_live.rs`:
//!
//! ```text
//! KRISHIV_TEST_POSTGRES_URL='jdbc:postgresql://127.0.0.1:35432/krishiv?user=postgres&password=krishiv' \
//!     cargo nextest run -p krishiv-session --features jdbc --test jdbc_read_live --run-ignored only
//! ```
#![cfg(test)]

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_session::{DataFrame, EngineRuntime, Session};

const ROWS: &str = "SELECT * FROM VALUES \
     (1, -9223372036854775807L, 'a,b \"c\"', CAST('-12345678901234567.890' AS DECIMAL(20, 3)), \
      DATE '1582-10-04', TIMESTAMP '2024-02-29 12:34:56.789012', true, array(1, NULL, 3)), \
     (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL) \
     AS t(id, i8, s, n, d, ts, b, ai)";

fn url() -> String {
    std::env::var("KRISHIV_TEST_POSTGRES_URL").unwrap()
}

fn session() -> Session {
    let runtime: Arc<EngineRuntime> = EngineRuntime::builder()
        .config("krishiv.experimental.jdbc", "true")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    s.conf()
        .set("spark.sql.session.timeZone", "Asia/Kolkata")
        .unwrap();
    s
}

fn put(s: &Session, table: &str) {
    block_on(async {
        s.sql(ROWS)
            .await?
            .write()
            .format("jdbc")
            .mode("overwrite")
            .option("url", &url())
            .option("dbtable", table)
            .save("")
            .await
    })
    .unwrap();
}

fn load(s: &Session, name: &str, value: &str) -> DataFrame {
    s.read()
        .format("jdbc")
        .option("url", &url())
        .option(name, value)
        .load(Vec::<String>::new())
}

fn view(df: &DataFrame, name: &str) {
    block_on(df.create_or_replace_temp_view(name)).unwrap();
}

/// The columns of the rows of `query`, printed.
fn shown(s: &Session, query: &str) -> String {
    let batches = block_on(async { s.sql(query).await?.collect().await }).unwrap();
    batches
        .iter()
        .map(|b| format!("{:?}", b.columns()))
        .collect()
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn what_was_written_is_read_back() {
    let s = session();
    put(&s, "live_read");
    view(&load(&s, "dbtable", "live_read"), "back");
    let wrote = format!("SELECT * FROM ({ROWS}) ORDER BY id");
    assert_eq!(
        shown(&s, "SELECT * FROM back ORDER BY id"),
        shown(&s, &wrote)
    );
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn a_projection_a_filter_and_a_query_are_answered() {
    let s = session();
    put(&s, "live_read_parts");
    view(&load(&s, "dbtable", "live_read_parts"), "parts");
    assert_eq!(
        shown(&s, "SELECT s, id FROM parts WHERE id = 1"),
        shown(&s, "SELECT 'a,b \"c\"' AS s, 1 AS id")
    );
    let counted = load(
        &s,
        "query",
        "SELECT count(*)::int AS c FROM live_read_parts",
    );
    view(&counted, "counted");
    assert_eq!(
        shown(&s, "SELECT c FROM counted"),
        shown(&s, "SELECT 2 AS c")
    );
}

#[test]
#[ignore = "needs a live PostgreSQL server"]
fn a_frame_read_is_viewed_cached_and_joined() {
    let s = session();
    put(&s, "krishiv_read_views");
    let df = load(&s, "dbtable", "krishiv_read_views");
    block_on(df.create_or_replace_global_temp_view("g")).unwrap();
    let count = shown(&s, "select count(*) from global_temp.g");
    let cached = load(&s, "dbtable", "krishiv_read_views");
    let cached = cached.cache();
    view(&cached, "c");
    assert_eq!(shown(&s, "select count(*) from c"), count);
    let computed = load(&s, "dbtable", "krishiv_read_views");
    let computed = computed.select([krishiv_session::functions::col("id")]);
    view(&computed, "f");
    assert_eq!(shown(&s, "select count(*) from f"), count);
    assert_eq!(
        shown(&s, "select count(*) from c join global_temp.g using (id)"),
        count
    );
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn a_missing_table_is_the_syntax_error_of_the_schema_statement() {
    let df = load(&session(), "dbtable", "no_such_table");
    let error = block_on(df.collect()).unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains("JDBC_EXTERNAL_ENGINE_SYNTAX_ERROR.DURING_OUTPUT_SCHEMA_RESOLUTION"),
        "{text}"
    );
    assert!(text.contains("SELECT * FROM no_such_table"), "{text}");
    assert!(text.contains("SQLSTATE 42P01"), "{text}");
}
