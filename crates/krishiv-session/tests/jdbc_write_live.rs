// SPDX-License-Identifier: Apache-2.0
//! `df.write.format("jdbc")` into a running PostgreSQL server. Run it against an empty one that is thrown
//! away afterwards:
//!
//! ```text
//! docker run --rm -d --name krishiv-postgres-test -e POSTGRES_PASSWORD=krishiv -e POSTGRES_DB=krishiv \
//!     -p 127.0.0.1:35432:5432 postgres:16
//! KRISHIV_TEST_POSTGRES_URL='jdbc:postgresql://127.0.0.1:35432/krishiv?user=postgres&password=krishiv' \
//!     cargo nextest run -p krishiv-session --features jdbc --test jdbc_write_live --run-ignored only
//! ```
//!
//! What the server holds is checked by the server, through the `psql` command that
//! `KRISHIV_TEST_PSQL` names, such as
//! `docker exec -i krishiv-postgres-test psql -U postgres -d krishiv`. It must reach
//! the server of `KRISHIV_TEST_POSTGRES_URL`.
#![cfg(test)]

use std::process::Command;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

fn url() -> String {
    std::env::var("KRISHIV_TEST_POSTGRES_URL").unwrap()
}

/// Writes the rows of `query` into `table`.
fn write(
    s: &Session,
    query: &str,
    table: &str,
    mode: &str,
    options: &[(&str, &str)],
) -> Result<(), KrishivError> {
    block_on(async {
        s.sql(query)
            .await?
            .write()
            .format("jdbc")
            .mode(mode)
            .options(options.iter().copied())
            .option("url", &url())
            .option("dbtable", table)
            .save("")
            .await
    })
}

/// Fails unless the SQL `condition` is true on the server.
fn check(condition: &str) -> Result<(), String> {
    let command = std::env::var("KRISHIV_TEST_PSQL").map_err(|e| e.to_string())?;
    let mut words = command.split_whitespace();
    let output = Command::new(words.next().unwrap_or_default())
        .args(words)
        .args(["-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c"])
        .arg(format!("SELECT ({condition}) IS TRUE"))
        .output()
        .map_err(|e| e.to_string())?;
    let said = String::from_utf8_lossy(&output.stdout);
    if output.status.success() && said.trim() == "t" {
        return Ok(());
    }
    let error = String::from_utf8_lossy(&output.stderr);
    Err(format!("not so: {said}{error}"))
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn a_check_that_does_not_hold_fails() {
    check("1 = 1").unwrap();
    assert!(check("1 = 2").unwrap_err().starts_with("not so"));
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn every_type_arrives() {
    let s = Session::new().unwrap();
    s.conf()
        .set("spark.sql.session.timeZone", "Asia/Kolkata")
        .unwrap();
    let values = "true AS b, CAST(-128 AS TINYINT) AS i1, CAST(-32768 AS SMALLINT) AS i2, \
         -2147483648 AS i4, -9223372036854775807L AS i8, CAST(1.5 AS FLOAT) AS f4, 0.1D AS f8, \
         CAST('-12345678901234567.890' AS DECIMAL(20, 3)) AS n, 'a''\\\\\u{1F600}\"' AS t, \
         X'00FF10' AS y, DATE '1582-10-04' AS d, \
         TIMESTAMP '2024-02-29 12:34:56.789012' AS ts, \
         TIMESTAMP_NTZ '2024-02-29 12:34:56.789012' AS tn, \
         array(1, NULL, 3) AS ai, array('a,b', 'c\"d', NULL, 'NULL', '') AS at";
    let nulls = "SELECT CAST(NULL AS BOOLEAN), CAST(NULL AS TINYINT), CAST(NULL AS SMALLINT), CAST(NULL AS INT), \
         CAST(NULL AS BIGINT), CAST(NULL AS FLOAT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(20, 3)), \
         CAST(NULL AS STRING), CAST(NULL AS BINARY), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), \
         CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS ARRAY<INT>), CAST(NULL AS ARRAY<STRING>)";
    let query = format!("SELECT {values} UNION ALL {nulls}");
    write(&s, &query, "live_types", "overwrite", &[]).unwrap();
    check("(SELECT count(*) FROM live_types) = 2").unwrap();
    for condition in [
        "b",
        "i1 = -128",
        "i2 = -32768",
        "i4 = -2147483648",
        "i8 = -9223372036854775807",
        "f4 = 1.5",
        "f8 = 0.1",
        "n = -12345678901234567.890",
        "t = E'a''\\\\\\U0001F600\"'",
        "y = '\\x00ff10'",
        "d = '1582-10-04'",
        "ts = '2024-02-29 12:34:56.789012+05:30'",
        "tn = '2024-02-29 12:34:56.789012'",
        "ai = ARRAY[1, NULL, 3]",
        "at = ARRAY['a,b', 'c\"d', NULL, 'NULL', '']",
    ] {
        let one = format!("(SELECT {condition} FROM live_types WHERE b IS NOT NULL)");
        check(&one).unwrap_or_else(|e| panic!("{condition}: {e}"));
    }
    check(
        "(SELECT num_nonnulls(b, i1, i2, i4, i8, f4, f8, n, t, y, d, ts, tn, ai, at) = 0 \
         FROM live_types WHERE b IS NULL)",
    )
    .unwrap();
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn the_modes_do_what_they_say() {
    let s = Session::new().unwrap();
    let table = "live_modes";
    let holds = |rows: &str| {
        check(&format!(
            "(SELECT array_agg(id ORDER BY id) FROM {table}) = ARRAY[{rows}]"
        ))
        .unwrap_or_else(|e| panic!("{rows}: {e}"));
    };
    write(&s, "SELECT 0 AS id", table, "overwrite", &[]).unwrap();
    holds("0");
    write(&s, "SELECT 1 AS id", table, "append", &[]).unwrap();
    holds("0, 1");
    write(&s, "SELECT 2 AS id", table, "ignore", &[]).unwrap();
    holds("0, 1");
    assert!(write(&s, "SELECT 3 AS id", table, "errorifexists", &[]).is_err());
    holds("0, 1");
    write(&s, "SELECT 4 AS id", table, "overwrite", &[]).unwrap();
    holds("4");
    // A column list in another case, and the table kept with its comment.
    write(
        &s,
        "SELECT 5 AS id",
        table,
        "overwrite",
        &[("tableComment", "it's \"kept\"")],
    )
    .unwrap();
    write(
        &s,
        "SELECT 6 AS ID",
        table,
        "overwrite",
        &[("truncate", "true")],
    )
    .unwrap();
    holds("6");
    check("obj_description('live_modes'::regclass) = 'it''s \"kept\"'").unwrap();
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn a_refused_row_leaves_none_of_its_transaction() {
    let s = Session::new().unwrap();
    let table = "live_refused";
    write(&s, "SELECT 1 AS id, 'a' AS t", table, "overwrite", &[]).unwrap();
    // PostgreSQL takes no zero byte in a text; it is in the last of several batches.
    let error = write(
        &s,
        "SELECT CAST(id AS INT) AS id, IF(id = 2500, 'a\\u0000b', 'a') AS t FROM range(2, 2501)",
        table,
        "append",
        &[("numPartitions", "1"), ("batchsize", "100")],
    )
    .unwrap_err()
    .to_string();
    assert!(!error.contains("password"), "{error}");
    check("(SELECT count(*) FROM live_refused) = 1").unwrap();
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn many_rows_arrive_once() {
    let s = Session::new().unwrap();
    write(
        &s,
        "SELECT id, CAST(id AS STRING) AS t FROM range(0, 50000)",
        "live_many",
        "overwrite",
        &[],
    )
    .unwrap();
    check(
        "(SELECT count(*) = 50000 AND count(DISTINCT id) = 50000 AND bool_and(id::text = t) \
         FROM live_many)",
    )
    .unwrap();
}
