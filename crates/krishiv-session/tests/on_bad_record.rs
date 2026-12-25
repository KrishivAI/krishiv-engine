// SPDX-License-Identifier: Apache-2.0
//! `onBadRecord` end to end: with `skip`, a record that does not parse and a
//! row an expression fails on are both left out; with `fail` or without the
//! option the query fails on the expression, as in Spark (ANSI mode).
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
    let session = Session::new().unwrap();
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
