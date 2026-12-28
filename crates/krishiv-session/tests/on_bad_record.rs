// SPDX-License-Identifier: Apache-2.0
//! `onBadRecord` end to end: with `skip`, a record that does not parse and a
//! row an expression fails on are both left out; with `fail` or without the
//! option the query fails on the expression, as in Spark (ANSI mode); with
//! `dead_letter` a write into a table stores what it left out in `<table>__bad`.
#![cfg(test)]

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

/// A session with the view `t(id INT, v STRING)` over four CSV records, of
/// which `x` is no number and `0` no divisor.
fn session(dir: &std::path::Path, options: &str) -> Session {
    let file = dir.join("in.csv");
    std::fs::write(&file, "1,10\n2,x\n3,0\n4,5\n").unwrap();
    let session = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.join("warehouse").to_str().unwrap(),
        )
        .build()
        .unwrap();
    let ddl = format!(
        "CREATE TEMPORARY VIEW t (id INT, v STRING) USING csv OPTIONS (path '{}'{options})",
        file.display()
    );
    block_on(block_on(session.sql(&ddl)).unwrap().collect()).unwrap();
    session
}

/// The one BIGINT column of `sql`, sorted.
fn longs(session: &Session, sql: &str) -> Result<Vec<i64>, KrishivError> {
    let batches = block_on(block_on(session.sql(sql))?.collect())?;
    let mut out: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    out.sort_unstable();
    Ok(out)
}

const CAST: &str = "SELECT CAST(v AS BIGINT) FROM t";
const DIVIDE: &str = "SELECT 100 DIV CAST(v AS BIGINT) FROM t";
const FILTER: &str = "SELECT CAST(id AS BIGINT) FROM t WHERE 100 DIV CAST(v AS BIGINT) > 0";

#[test]
fn skip_leaves_out_the_rows_an_expression_fails_on() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), ", onBadRecord 'skip'");
    assert_eq!(longs(&s, CAST).unwrap(), [0, 5, 10]);
    assert_eq!(longs(&s, DIVIDE).unwrap(), [10, 20]);
    assert_eq!(longs(&s, FILTER).unwrap(), [1, 4]);
    // Below an aggregate the rows are left out before it.
    let sum = "SELECT sum(c) FROM (SELECT /*+ REPARTITION(2) */ CAST(v AS BIGINT) AS c FROM t)";
    assert_eq!(longs(&s, sum).unwrap(), [15]);
}

#[test]
fn a_padded_action_reaches_the_expressions_too() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), ", onBadRecord ' skip '");
    assert_eq!(longs(&s, CAST).unwrap(), [0, 5, 10]);
}

#[test]
fn fail_and_no_option_fail_on_the_expression() {
    for options in ["", ", onBadRecord 'fail'"] {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path(), options);
        let e = longs(&s, CAST).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::CastInvalidInput, "{options}");
    }
}

#[test]
fn skip_does_not_reach_above_an_aggregate_or_a_random_expression() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), ", onBadRecord 'skip'");
    let above = "SELECT 100 DIV m FROM (SELECT id, min(id) - id AS m FROM t GROUP BY id)";
    let e = longs(&s, above).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    let random = "SELECT CAST(v AS BIGINT) + CAST(rand() AS BIGINT) FROM t";
    let e = longs(&s, random).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::CastInvalidInput);
}

/// Runs a statement that returns no rows the test reads.
fn run(session: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(block_on(session.sql(sql))?.collect()).map(|_| ())
}

const DEAD: &str = ", onBadRecord 'dead_letter'";

/// How many bad records `table` holds of the error class `class`.
fn bad(session: &Session, table: &str, class: &str) -> i64 {
    let sql = format!("SELECT count(*) FROM {table} WHERE _error_class = '{class}'");
    longs(session, &sql).unwrap()[0]
}

#[test]
fn dead_letter_stores_what_a_table_write_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), DEAD);
    run(
        &s,
        "CREATE TABLE made USING parquet AS SELECT 100 DIV CAST(v AS BIGINT) AS q FROM t",
    )
    .unwrap();
    assert_eq!(longs(&s, "SELECT q FROM made").unwrap(), [10, 20]);
    assert_eq!(longs(&s, "SELECT count(*) FROM made__bad").unwrap(), [2]);
    assert_eq!(bad(&s, "made__bad", "CAST_INVALID_INPUT"), 1);
    assert_eq!(bad(&s, "made__bad", "DIVIDE_BY_ZERO"), 1);
    // A second write appends its own two; batch rows have no epoch.
    run(
        &s,
        "INSERT INTO made SELECT 100 DIV CAST(v AS BIGINT) FROM t",
    )
    .unwrap();
    assert_eq!(longs(&s, "SELECT q FROM made").unwrap(), [10, 10, 20, 20]);
    let no_epoch = "SELECT count(*) FROM made__bad WHERE _epoch IS NULL";
    assert_eq!(longs(&s, no_epoch).unwrap(), [4]);
}

#[test]
fn dead_letter_stores_a_record_the_decoder_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), DEAD);
    let file = dir.path().join("typed.csv");
    std::fs::write(&file, "1\nx\n3\n").unwrap();
    run(
        &s,
        &format!(
            "CREATE TEMPORARY VIEW typed (n BIGINT) USING csv OPTIONS (path '{}'{DEAD})",
            file.display()
        ),
    )
    .unwrap();
    run(
        &s,
        "CREATE TABLE decoded USING parquet AS SELECT n FROM typed",
    )
    .unwrap();
    assert_eq!(longs(&s, "SELECT n FROM decoded").unwrap(), [1, 3]);
    let raw = "SELECT count(*) FROM decoded__bad WHERE CAST(_record AS STRING) = 'x'";
    assert_eq!(longs(&s, raw).unwrap(), [1]);
    assert_eq!(longs(&s, "SELECT count(*) FROM decoded__bad").unwrap(), [1]);
}

#[test]
fn dead_letter_makes_no_table_when_no_record_is_bad() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), DEAD);
    run(&s, "CREATE TABLE clean USING parquet AS SELECT id FROM t").unwrap();
    let e = longs(&s, "SELECT count(*) FROM clean__bad").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
}

#[test]
fn dead_letter_is_refused_without_a_table_to_write() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), DEAD);
    let refused = ErrorClass::KrishivInvalidFormatOptionValue;
    assert_eq!(longs(&s, CAST).unwrap_err().error_class(), refused);
    let out = dir.path().join("out");
    let path = format!(
        "INSERT OVERWRITE DIRECTORY '{}' USING parquet {CAST}",
        out.display()
    );
    assert_eq!(run(&s, &path).unwrap_err().error_class(), refused);
}

#[test]
fn an_unusable_dead_letter_table_fails_the_write_before_it_commits() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), DEAD);
    run(&s, "CREATE TABLE kept (q BIGINT) USING parquet").unwrap();
    run(&s, "CREATE TABLE kept__bad (other INT) USING parquet").unwrap();
    run(&s, &format!("INSERT INTO kept {CAST}")).unwrap_err();
    assert_eq!(longs(&s, "SELECT q FROM kept").unwrap(), [0_i64; 0]);
}
