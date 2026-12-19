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

/// A batch source (the Python Data Source's reader) of about 1 MiB of rows: `table` reads it.
fn register_source(s: &Session, table: &str) {
    use std::sync::Arc;
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "k",
        arrow_schema::DataType::Int64,
        false,
    )]));
    let batch = arrow_array::RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(arrow_array::Int64Array::from_iter_values(
            0..131_072,
        ))],
    )
    .unwrap();
    let source: krishiv_session::BatchSource = Arc::new(move || Ok(vec![batch.clone()]));
    s.register_batch_source(table, table, schema, source)
        .unwrap();
}

#[test]
fn the_rows_a_batch_source_returns_count_toward_the_scan_limit() {
    // A source is a temporary table: each session registers its own.
    let s = Session::new().unwrap();
    register_source(&s, "src");
    let text = "SELECT count(*), sum(k) FROM src";
    let limited = s.new_session();
    register_source(&limited, "src");
    limited
        .conf()
        .set("krishiv.query.maxScanBytes", "256k")
        .unwrap();
    let e = block_on(async { limited.sql(text).await?.collect().await }).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_QUERY_SCAN_LIMIT", "{e}");
    assert!(
        outcome(&limited, text).contains(&"cancelled|scan_limit".to_owned()),
        "{:?}",
        outcome(&limited, text)
    );

    // Read once per query, so a self-join reads it twice and a plain scan once: 1 MiB of rows
    // fits a limit of 3 MiB both ways, and the same rows as an in-memory table are never charged.
    let roomy = s.new_session();
    register_source(&roomy, "src");
    roomy
        .conf()
        .set("krishiv.query.maxScanBytes", "3m")
        .unwrap();
    for q in [text, "SELECT count(*) FROM src a JOIN src b ON a.k = b.k"] {
        block_on(async { roomy.sql(q).await?.collect().await })
            .unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    let batches = block_on(async { s.sql("SELECT * FROM src").await?.collect().await }).unwrap();
    limited
        .register_batches("held", batches[0].schema(), batches)
        .unwrap();
    block_on(async {
        limited
            .sql("SELECT count(*) FROM held")
            .await?
            .collect()
            .await
    })
    .unwrap();
}

#[test]
fn two_overlapping_collects_of_one_frame_have_a_limit_each() {
    // Each execution charges only its own reads: with a limit of 1.5 times what one collect reads,
    // two collects of one analyzed frame at once both finish (a shared budget would charge one of
    // them about twice the table).
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = table(&s, dir.path());
    let text = query(&path);
    let expected = block_on(block_on(s.sql(&text)).unwrap().collect()).unwrap();
    let full = bytes_read(&s, &text);
    let other = s.new_session();
    other
        .conf()
        .set("krishiv.query.maxScanBytes", &(full * 3 / 2).to_string())
        .unwrap();
    let df = block_on(other.sql(&text)).unwrap();
    let start = std::sync::Barrier::new(2);
    let results: Vec<_> = std::thread::scope(|scope| {
        let runs: Vec<_> = (0..2)
            .map(|_| {
                let (df, start) = (df.clone(), &start);
                scope.spawn(move || {
                    start.wait();
                    block_on(df.collect())
                })
            })
            .collect();
        runs.into_iter().map(|r| r.join().unwrap()).collect()
    });
    for got in results {
        assert_eq!(got.unwrap_or_else(|e| panic!("{e}")), expected);
    }
}

/// Runs `text` in a new session of `s`'s runtime limited to `limit`.
fn run_limited(
    s: &Session,
    limit: &str,
    text: &str,
) -> Result<Vec<arrow_array::RecordBatch>, krishiv_common::error::KrishivError> {
    let limited = s.new_session();
    limited.conf().set("krishiv.query.maxScanBytes", limit)?;
    block_on(async { limited.sql(text).await?.collect().await })
}

#[test]
fn files_read_whole_while_planning_count_toward_the_scan_limit() {
    // Each file is smaller than the footer read (64 KiB), so planning reads it whole and the scan
    // asks the store for nothing.
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = dir.path().join("t").to_str().unwrap().to_owned();
    for i in 0..24_i64 {
        let df = block_on(s.sql(&format!(
            "SELECT id, sha2(cast(id AS STRING), 256) AS h FROM range({}, {}, 1, 1)",
            i * 500,
            (i + 1) * 500
        )))
        .unwrap();
        block_on(df.write().format("parquet").mode("append").save(&path)).unwrap();
    }
    let sizes: Vec<u64> = std::fs::read_dir(&path)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
        .map(|e| e.metadata().unwrap().len())
        .collect();
    assert!(
        sizes.len() == 24 && sizes.iter().all(|n| *n < 64 << 10),
        "{sizes:?}"
    );
    let total: u64 = sizes.iter().sum();
    assert!(total > 512 << 10, "only {total} bytes");
    let text = format!("SELECT count(*), max(h) FROM parquet.`{path}`");
    // Cold (this query's planning reads the files) and from the metadata cache.
    for run in ["cold", "hot"] {
        let e = run_limited(&s, "256k", &text).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_QUERY_SCAN_LIMIT",
            "{run}: {e}"
        );
        // The files' own size is enough: nothing is counted twice.
        run_limited(&s, &total.to_string(), &text).unwrap_or_else(|e| panic!("{run}: {e}"));
    }
}

#[test]
fn a_column_sampled_while_planning_counts_toward_the_scan_limit() {
    // Planning samples the distinct values of `h` (the filter compares it) and keeps its chunk
    // for the scan, which then reads no other column.
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = dir.path().join("t").to_str().unwrap().to_owned();
    let df =
        block_on(s.sql("SELECT id, sha2(cast(id AS STRING), 256) AS h FROM range(0, 20000, 1, 1)"))
            .unwrap();
    block_on(df.write().format("parquet").save(&path)).unwrap();
    let hash = "5feceb66ffc86f38d952786c6d696c79c2dbc239dd4e91b46729d73a27fb57e9";
    let text = format!("SELECT count(*) FROM parquet.`{path}` WHERE h = '{hash}'");
    let e = run_limited(&s, "256k", &text).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_QUERY_SCAN_LIMIT", "{e}");
    let rows = run_limited(&s, "8m", &text).unwrap();
    assert_eq!(rows[0].column(0).as_primitive::<Int64Type>().value(0), 1);
}
