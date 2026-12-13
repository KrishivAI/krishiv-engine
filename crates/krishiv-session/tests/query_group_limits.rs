// SPDX-License-Identifier: Apache-2.0
//! Per-query limits a resource group fixes (AGN1/AGN2 rest): `perQueryExecutionTimeLimit` and
//! `perQueryScanLimit` hold beside the session's `krishiv.query.maxExecutionTime` and
//! `krishiv.query.maxScanBytes`, the smaller winning, so a session can lower them but never raise
//! them; `perQueryResultRowsLimit` and `perQueryResultBytesLimit` cancel a read that returns more
//! (`KRISHIV_QUERY_RESULT_LIMIT`, `cancelled|result_limit`), counted after the whole plan, and never
//! stop a write.
#![cfg(test)]

use arrow_array::Array as _;
use arrow_array::cast::AsArray;
use futures::StreamExt as _;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{EngineRuntime, Session};

/// The group file of test `name`.
fn group_file(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("krishiv-gl-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("resource-groups.json")
}

/// A session of a runtime whose group file is `groups` (every query in group `root`).
fn session(name: &str, groups: &str) -> Session {
    let path = group_file(name);
    std::fs::write(&path, groups).unwrap();
    let rt = EngineRuntime::builder()
        .config(
            "krishiv.workload.resourceGroups.file",
            path.to_string_lossy().into_owned(),
        )
        .build()
        .unwrap();
    Session::builder().runtime(rt).build().unwrap()
}

/// A group file of one group with `limits` (JSON members).
fn groups(limits: &str) -> String {
    format!(
        r#"{{"rootGroups": [{{"name": "root", "hardConcurrencyLimit": 8, "maxQueued": 8, {limits}}}],
            "defaultGroup": "root"}}"#
    )
}

/// The error statement `sql` ended with, wherever it came; `None` when it ran to the end.
fn ended_by(s: &Session, sql: &str) -> Option<KrishivError> {
    let df = match block_on(s.sql(sql)) {
        Ok(df) => df,
        Err(e) => return Some(e),
    };
    let mut stream = match block_on(df.execute_stream()) {
        Ok(stream) => stream,
        Err(e) => return Some(e),
    };
    while let Some(item) = block_on(stream.next()) {
        if let Err(e) = item {
            return Some(e);
        }
    }
    None
}

/// `state|cancel_reason` of the rows of `text`, once none is running.
fn settled(s: &Session, text: &str) -> Vec<String> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let df = block_on(s.sql(&format!(
            "SELECT concat(state, '|', coalesce(cancel_reason, '-')) FROM system.queries \
             WHERE query_text = '{}'",
            text.replace('\'', "''")
        )))
        .unwrap();
        let rows: Vec<String> = block_on(df.collect())
            .unwrap()
            .iter()
            .flat_map(|b| {
                // `system.queries` strings are views: cast to read them as plain strings.
                let c = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
                let c = c.as_string::<i32>();
                (0..c.len())
                    .map(|i| c.value(i).to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        if rows.iter().all(|r| !r.starts_with("running|")) {
            return rows;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "still running: {rows:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

fn class(e: &KrishivError) -> &'static str {
    e.error_class().name()
}

/// About 16 MB of Parquet at `dir`, written by a session with no limits.
fn table(dir: &std::path::Path) -> String {
    let path = dir.join("t").to_str().unwrap().to_owned();
    let s = Session::new().unwrap();
    let df = block_on(s.sql(
        "SELECT id, id * 7 AS v, sha2(cast(id AS STRING), 256) AS h \
         FROM range(0, 200000, 1, 4)",
    ))
    .unwrap();
    block_on(df.write().format("parquet").save(&path)).unwrap();
    path
}

#[test]
fn a_session_cannot_raise_its_groups_scan_limit_but_can_lower_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = table(dir.path());
    let query = format!("SELECT count(*), sum(v), max(h) FROM parquet.`{path}`");
    let s = session("scan", &groups(r#""perQueryScanLimit": 65536"#));
    s.conf().set("krishiv.query.maxScanBytes", "1g").unwrap();
    let e = ended_by(&s, &query).expect("past the group's limit");
    assert_eq!(class(&e), "KRISHIV_QUERY_SCAN_LIMIT", "{e}");
    assert!(e.to_string().contains("limit of 65536 bytes"), "{e}");
    assert_eq!(settled(&s, &query), ["cancelled|scan_limit"]);

    // A smaller session limit is the one in force.
    s.conf().set("krishiv.query.maxScanBytes", "1000").unwrap();
    let e = ended_by(&s, &query).expect("past the session's limit");
    assert!(e.to_string().contains("limit of 1000 bytes"), "{e}");
}

#[test]
fn a_session_cannot_raise_its_groups_time_limit() {
    let s = session("time", &groups(r#""perQueryExecutionTimeLimit": "1s""#));
    s.conf()
        .set("krishiv.query.maxExecutionTime", "1h")
        .unwrap();
    let long = "SELECT count(*) FROM range(0, 40000000000)";
    let e = ended_by(&s, long).expect("past the group's limit");
    assert_eq!(class(&e), "KRISHIV_QUERY_TIMEOUT", "{e}");
    assert!(e.to_string().contains("limit of 1s"), "{e}");
    assert_eq!(settled(&s, long), ["cancelled|timeout"]);
}

#[test]
fn a_read_returning_more_rows_than_its_group_allows_is_cancelled() {
    let s = session("rows", &groups(r#""perQueryResultRowsLimit": 10"#));
    let many = "SELECT id FROM range(0, 100000)";
    let e = ended_by(&s, many).expect("past the row cap");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
    let text = e.to_string();
    assert!(
        text.contains("limit of 10 rows") && text.contains("perQueryResultRowsLimit"),
        "{text}"
    );
    assert_eq!(settled(&s, many), ["cancelled|result_limit"]);

    // At the cap, and after an aggregate over many more rows, the read ends normally: the rows
    // counted are those the query returns.
    assert!(ended_by(&s, "SELECT id FROM range(0, 10)").is_none());
    assert!(ended_by(&s, "SELECT count(*) FROM range(0, 100000)").is_none());
    let rows = block_on(
        block_on(s.sql("SELECT id FROM range(0, 10)"))
            .unwrap()
            .collect(),
    )
    .unwrap();
    assert_eq!(
        rows.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        10
    );
}

#[test]
fn a_write_is_not_stopped_by_a_result_cap() {
    let dir = tempfile::tempdir().unwrap();
    let s = session("write", &groups(r#""perQueryResultRowsLimit": 1"#));
    let out = dir.path().join("w").to_str().unwrap().to_owned();
    let df = block_on(s.sql("SELECT id FROM range(0, 1000)")).unwrap();
    block_on(df.write().format("parquet").save(&out)).unwrap();
    let check = Session::new().unwrap();
    let n = block_on(
        block_on(check.sql(&format!("SELECT count(*) FROM parquet.`{out}`")))
            .unwrap()
            .collect(),
    )
    .unwrap();
    assert_eq!(
        n[0].column(0)
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0),
        1000
    );
}

#[test]
fn a_read_returning_more_bytes_than_its_group_allows_is_cancelled() {
    let s = session("bytes", &groups(r#""perQueryResultBytesLimit": 4096"#));
    let wide = "SELECT id, sha2(cast(id AS STRING), 256) AS h FROM range(0, 100000)";
    let e = ended_by(&s, wide).expect("past the byte cap");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
    assert!(e.to_string().contains("limit of 4096 bytes"), "{e}");
    assert_eq!(settled(&s, wide), ["cancelled|result_limit"]);
}

#[test]
fn a_reloaded_group_file_reaches_the_next_query_of_an_open_session() {
    let s = session("reload", &groups(r#""perQueryResultRowsLimit": 1000"#));
    let q = "SELECT id FROM range(0, 100)";
    assert!(ended_by(&s, q).is_none());
    std::fs::write(
        group_file("reload"),
        groups(r#""perQueryResultRowsLimit": 10"#),
    )
    .unwrap();
    s.runtime().reload_resource_group_document().unwrap();
    let e = ended_by(&s, q).expect("the new cap holds");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
}
