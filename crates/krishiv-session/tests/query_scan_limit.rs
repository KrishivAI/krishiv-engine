// SPDX-License-Identifier: Apache-2.0
//! `krishiv.query.maxScanBytes` (AGN2): a query that reads more bytes from storage than the limit
//! is cancelled while it runs with `KRISHIV_QUERY_SCAN_LIMIT`, and `system.queries` records it as
//! `cancelled|scan_limit`; within the limit, or with `0`, it runs to the end.
#![cfg(test)]

use arrow_array::Array as _;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_session::Session;

/// About 16 MB of Parquet, in several files, written at `dir`.
fn table(s: &Session, dir: &std::path::Path) -> String {
    let path = dir.join("t").to_str().unwrap().to_owned();
    let df = block_on(s.sql(
        "SELECT id, id * 7 AS v, sha2(cast(id AS STRING), 256) AS h \
         FROM range(0, 200000, 1, 4)",
    ))
    .unwrap();
    block_on(df.write().format("parquet").save(&path)).unwrap();
    path
}

/// The query of these tests: reads every column of every file.
fn query(path: &str) -> String {
    format!("SELECT count(*), sum(v), max(h) FROM parquet.`{path}`")
}

/// `state|cancel_reason` of the row of `text`.
fn outcome(s: &Session, text: &str) -> Vec<String> {
    let df = block_on(s.sql(&format!(
        "SELECT concat(state, '|', coalesce(cancel_reason, '-')) FROM system.queries \
         WHERE query_text = '{}'",
        text.replace('\'', "''")
    )))
    .unwrap();
    block_on(df.collect())
        .unwrap()
        .iter()
        .flat_map(|b| {
            let c = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
            let c = c.as_string::<i32>();
            (0..c.len())
                .map(|i| c.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The bytes the finished query of `text` read, from `system.queries`.
fn bytes_read(s: &Session, text: &str) -> i64 {
    let df = block_on(s.sql(&format!(
        "SELECT bytes_read FROM system.queries WHERE query_text = '{}' AND state = 'finished'",
        text.replace('\'', "''")
    )))
    .unwrap();
    let batches = block_on(df.collect()).unwrap();
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

#[test]
fn a_query_past_its_scan_limit_is_cancelled_while_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = table(&s, dir.path());
    let text = query(&path);
    // What the whole query reads, to size the limits from.
    block_on(block_on(s.sql(&text)).unwrap().collect()).unwrap();
    let full = bytes_read(&s, &text);
    assert!(full > 1 << 20, "the table read only {full} bytes");

    let limited = s.new_session();
    limited
        .conf()
        .set("krishiv.query.maxScanBytes", "256k")
        .unwrap();
    let e = block_on(async { limited.sql(&text).await?.collect().await }).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_QUERY_SCAN_LIMIT", "{e}");
    assert_eq!(e.sql_state(), Some("HY008"));
    let message = e.to_string();
    assert!(
        message.contains("past its limit of 262144 bytes"),
        "{message}"
    );
    // Cancelled on the read that crossed the limit: far less than the whole table was read.
    let read: i64 = message
        .split(" read ")
        .nth(1)
        .and_then(|rest| rest.split(' ').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no byte count in {message}"));
    assert!(read > 262_144 && read < full, "{read} of {full}");
    let rows = outcome(&limited, &text);
    assert!(
        rows.contains(&"cancelled|scan_limit".to_owned()),
        "{rows:?}"
    );
}

#[test]
fn a_query_within_its_scan_limit_or_with_none_runs_to_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = table(&s, dir.path());
    let text = query(&path);
    let expected = block_on(block_on(s.sql(&text)).unwrap().collect()).unwrap();
    let full = bytes_read(&s, &text);
    // Exactly the bytes it reads is within the limit; `0` is no limit.
    for limit in [full.to_string(), "0".to_owned()] {
        let other = s.new_session();
        other
            .conf()
            .set("krishiv.query.maxScanBytes", &limit)
            .unwrap();
        let got = block_on(async { other.sql(&text).await?.collect().await })
            .unwrap_or_else(|e| panic!("limit {limit}: {e}"));
        assert_eq!(got, expected, "limit {limit}");
    }
}
