// SPDX-License-Identifier: Apache-2.0
//! Per-query limits a resource group fixes (AGN1/AGN2 rest): `perQueryExecutionTimeLimit` and
//! `perQueryScanLimit` hold beside the session's `krishiv.query.maxExecutionTime` and
//! `krishiv.query.maxScanBytes`, the smaller winning, so a session can lower them but never raise
//! them, and so does `perQueryCoreLimit` beside `krishiv.query.maxCores`; `perQueryResultRowsLimit`
//! and `perQueryResultBytesLimit` cancel a read that returns more (`KRISHIV_QUERY_RESULT_LIMIT`,
//! `cancelled|result_limit`), counted after the whole plan, and never stop a write.
#![cfg(test)]

use arrow_array::Array as _;
use arrow_array::cast::AsArray;
use futures::StreamExt as _;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_exec::{ExecutorConfig, TokioExecutor};
use krishiv_session::events::{EngineEvent, EventSink, QueryEventKind};
use krishiv_session::{EngineRuntime, Session};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The group file of test `name`.
fn group_file(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("krishiv-gl-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("resource-groups.json")
}

/// A session of a runtime whose group file is `groups` (every query in group `root`), on four
/// compute threads whatever the machine has.
fn session(name: &str, groups: &str) -> Session {
    let path = group_file(name);
    std::fs::write(&path, groups).unwrap();
    let executor = TokioExecutor::new(&ExecutorConfig {
        compute_threads: 4,
        ..ExecutorConfig::default()
    })
    .unwrap();
    let rt = EngineRuntime::builder()
        .executor(executor)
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

/// The first column of every row `sql` returns, as `i64`s; the statement must run to the end.
fn ids(s: &Session, sql: &str) -> Vec<i64> {
    let batches = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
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
    // The limit in force is the group's: the advice says only an administrator can raise it.
    assert!(
        e.to_string().contains("set by \"perQueryScanLimit\""),
        "{e}"
    );
    assert!(e.to_string().contains("only an administrator"), "{e}");
    assert_eq!(settled(&s, &query), ["cancelled|scan_limit"]);

    // A smaller session limit is the one in force.
    s.conf().set("krishiv.query.maxScanBytes", "1000").unwrap();
    let e = ended_by(&s, &query).expect("past the session's limit");
    assert!(e.to_string().contains("limit of 1000 bytes"), "{e}");
    assert!(
        e.to_string()
            .contains("set by \"krishiv.query.maxScanBytes\""),
        "{e}"
    );
    assert!(e.to_string().contains("Raise it for this session"), "{e}");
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
    assert!(
        e.to_string()
            .contains("set by \"perQueryExecutionTimeLimit\""),
        "{e}"
    );
    assert!(e.to_string().contains("only an administrator"), "{e}");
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
    assert_eq!(
        ids(&s, "SELECT id FROM range(0, 10)"),
        (0..10).collect::<Vec<_>>()
    );
    assert_eq!(ids(&s, "SELECT count(*) FROM range(0, 100000)"), [100_000]);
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

/// The outcome of every ended query, as its event reports it: `cancelled|<reason>` or the state.
#[derive(Default)]
struct Ends(Mutex<Vec<String>>);

impl EventSink for Ends {
    fn name(&self) -> &str {
        "ends"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        for e in batch {
            let EngineEvent::Query(q) = &**e else {
                continue;
            };
            let end = match &q.kind {
                QueryEventKind::Finished(f) => f.state.clone(),
                QueryEventKind::Cancelled { reason, .. } => {
                    format!("cancelled|{}", reason.as_deref().unwrap_or("-"))
                }
                _ => continue,
            };
            self.0.lock().unwrap().push(end);
        }
    }
}

/// `get`'s first answer, asked until the deadline.
fn eventually<T>(what: &str, mut get: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(t) = get() {
            return t;
        }
        assert!(Instant::now() < deadline, "no {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A result small enough to be complete before the caller reads its first batch is still cut short
/// by the cap: its row, its event and its stored profile say so, as for a query stopped mid-run.
#[test]
fn a_result_read_after_its_query_finished_is_cancelled_by_the_cap_too() {
    let dir = tempfile::tempdir().unwrap();
    let path = group_file("late");
    std::fs::write(&path, groups(r#""perQueryResultRowsLimit": 10"#)).unwrap();
    let ends = Arc::new(Ends::default());
    let rt = EngineRuntime::builder()
        .config(
            "krishiv.workload.resourceGroups.file",
            path.to_string_lossy().into_owned(),
        )
        .config("krishiv.history.path", dir.path().to_str().unwrap())
        .event_sink(Arc::clone(&ends) as Arc<dyn EventSink>)
        .build()
        .unwrap();
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let small = "SELECT id FROM range(0, 1000)";
    let df = block_on(s.sql(small)).unwrap();
    let mut stream = block_on(df.execute_stream()).unwrap();
    // Time for the engine to produce every row before the first read.
    std::thread::sleep(Duration::from_secs(2));
    let e = block_on(stream.next())
        .expect("the cap ends the read with an error")
        .expect_err("past the row cap");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
    assert!(block_on(stream.next()).is_none());
    drop(stream);

    let end = eventually("event", || ends.0.lock().unwrap().first().cloned());
    assert_eq!(end, "cancelled|result_limit");
    assert_eq!(settled(&s, small), ["cancelled|result_limit"]);
    let rows = block_on(
        block_on(s.sql(&format!(
            "SELECT query_id FROM system.queries WHERE query_text = '{small}'"
        )))
        .unwrap()
        .collect(),
    )
    .unwrap();
    let id = arrow_cast::cast(rows[0].column(0), &arrow_schema::DataType::Utf8).unwrap();
    let id = id.as_string::<i32>().value(0).to_owned();
    let stored = eventually("stored profile", || rt.stored_profile(&id).unwrap());
    assert_eq!(stored.state, "cancelled");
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
    assert_eq!(ids(&s, q), (0..100).collect::<Vec<_>>());
    std::fs::write(
        group_file("reload"),
        groups(r#""perQueryResultRowsLimit": 10"#),
    )
    .unwrap();
    s.runtime().reload_resource_group_document().unwrap();
    let e = ended_by(&s, q).expect("the new cap holds");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
}

/// The rows of `system.queries` that ended `cancelled`, as `text|reason`.
fn cancelled(s: &Session) -> Vec<String> {
    let df = block_on(s.sql(
        "SELECT concat(coalesce(query_text, '?'), '|', coalesce(cancel_reason, '-')) \
         FROM system.queries WHERE state = 'cancelled'",
    ))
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

#[test]
fn a_cache_fill_is_not_stopped_by_a_result_cap() {
    let s = session("cache", &groups(r#""perQueryResultRowsLimit": 1000"#));
    let df = block_on(s.sql("SELECT id FROM range(0, 100000)"))
        .unwrap()
        .cache();
    // The fill is a query of its own whose rows the engine keeps: it is no result.
    assert_eq!(block_on(df.count()).unwrap(), 100_000);
    assert_eq!(block_on(df.count()).unwrap(), 100_000);
    assert_eq!(cancelled(&s), Vec::<String>::new());
    // The frame's own rows are a result, and the cap holds for them.
    let e = block_on(df.collect()).expect_err("past the row cap");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
}

#[test]
fn a_checkpoint_is_not_stopped_by_a_result_cap() {
    let s = session("checkpoint", &groups(r#""perQueryResultRowsLimit": 1000"#));
    let df = block_on(s.sql("SELECT id FROM range(0, 100000)")).unwrap();
    let snapshot = block_on(df.local_checkpoint(true, None)).expect("a checkpoint returns no rows");
    assert_eq!(block_on(snapshot.count()).unwrap(), 100_000);
    assert_eq!(cancelled(&s), Vec::<String>::new());
}

/// A session with the result cache on and a result cap of 1000 rows.
fn cached_session(name: &str) -> Session {
    let s = session(name, &groups(r#""perQueryResultRowsLimit": 1000"#));
    block_on(
        block_on(s.sql("SET krishiv.resultCache.enabled = true"))
            .unwrap()
            .collect(),
    )
    .unwrap();
    s
}

#[test]
fn a_checkpoint_does_not_fill_the_result_cache_past_the_cap() {
    let s = cached_session("checkpoint-cache");
    let big = "SELECT id FROM range(0, 100000)";
    let df = block_on(s.sql(big)).unwrap();
    block_on(df.local_checkpoint(true, None)).expect("a checkpoint returns no rows");
    // The checkpoint's own run took no cap; a plain read of the same query still does.
    let e = ended_by(&s, big).expect("past the row cap");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
}

#[test]
fn a_scripts_intermediate_result_does_not_fill_the_result_cache_past_the_cap() {
    let s = cached_session("script-cache");
    let big = "SELECT id FROM range(0, 100000)";
    let script = format!("BEGIN {big}; SELECT 1L; END");
    assert_eq!(ids(&s, &script), [1]);
    let e = ended_by(&s, big).expect("past the row cap");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
}

#[test]
fn a_scripts_intermediate_result_is_not_stopped_by_a_result_cap() {
    let s = session("script-rows", &groups(r#""perQueryResultRowsLimit": 1000"#));
    // The first `SELECT` is held by the script, not returned: only the last is a result.
    let script = "BEGIN SELECT id FROM range(0, 100000); SELECT id FROM range(0, 10); END";
    assert_eq!(ids(&s, script), (0..10).collect::<Vec<_>>());
    assert_eq!(cancelled(&s), Vec::<String>::new());
    // The returned one is capped like any read.
    let script = "BEGIN SELECT 1; SELECT id FROM range(0, 100000); END";
    let e = ended_by(&s, script).expect("the returned result is past the cap");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
}

#[test]
fn a_script_statement_takes_its_groups_time_limit() {
    let s = session(
        "script-time",
        &groups(r#""perQueryExecutionTimeLimit": "1s""#),
    );
    s.conf()
        .set("krishiv.query.maxExecutionTime", "1h")
        .unwrap();
    let script = "BEGIN SELECT count(*) FROM range(0, 40000000000); SELECT 1; END";
    let e = ended_by(&s, script).expect("a statement past the group's limit");
    assert_eq!(class(&e), "KRISHIV_QUERY_TIMEOUT", "{e}");
}

#[test]
fn a_script_statement_takes_its_groups_scan_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = table(dir.path());
    let s = session("script-scan", &groups(r#""perQueryScanLimit": 65536"#));
    s.conf().set("krishiv.query.maxScanBytes", "1g").unwrap();
    let script =
        format!("BEGIN SELECT count(*), sum(v), max(h) FROM parquet.`{path}`; SELECT 1; END");
    let e = ended_by(&s, &script).expect("a statement past the group's limit");
    assert_eq!(class(&e), "KRISHIV_QUERY_SCAN_LIMIT", "{e}");
}

#[test]
fn the_byte_cap_counts_the_rows_returned_not_the_buffers_behind_them() {
    let s = session(
        "bytes-slice",
        &groups(r#""perQueryResultBytesLimit": 4096"#),
    );
    // `LIMIT` slices the batch it cuts: ten 64-byte strings are returned, but the batch's buffers
    // hold thousands.
    let limited = "SELECT id, sha2(cast(id AS STRING), 256) AS h FROM range(0, 100000) LIMIT 10";
    assert_eq!(ids(&s, limited), (0..10).collect::<Vec<_>>());
    // A selective filter keeps the buffers of the batch it reads.
    let filtered = "SELECT id, sha2(cast(id AS STRING), 256) AS h FROM range(0, 100000) \
                    WHERE id % 25000 = 0";
    assert_eq!(ids(&s, filtered), [0, 25_000, 50_000, 75_000]);
    // The same query past the cap by its own rows still ends.
    let e = ended_by(
        &s,
        "SELECT id, sha2(cast(id AS STRING), 256) AS h FROM range(0, 100000) LIMIT 1000",
    )
    .expect("a thousand 64-byte strings are past 4096 bytes");
    assert_eq!(class(&e), "KRISHIV_QUERY_RESULT_LIMIT", "{e}");
}

/// The most drivers a pipeline of `sql` ran: how many cores the query took for itself.
fn drivers(s: &Session, sql: &str) -> u64 {
    let profile = block_on(block_on(s.sql(sql)).unwrap().explain_analyze()).unwrap();
    let pipelines = profile.metrics.pipelines.values();
    pipelines.map(|p| p.drivers).max().unwrap()
}

#[test]
fn a_session_cannot_raise_its_groups_core_limit_but_can_lower_it() {
    let query = "SELECT id % 7 AS k, sum(id) FROM range(0, 4000000, 1, 16) GROUP BY id % 7";
    let s = session("cores", &groups(r#""perQueryCoreLimit": 2"#));
    assert_eq!(drivers(&s, query), 2, "the group's limit");
    for (cores, used) in [("3", 2), ("1", 1), ("0", 2)] {
        s.conf().set("krishiv.query.maxCores", cores).unwrap();
        assert_eq!(drivers(&s, query), used, "krishiv.query.maxCores = {cores}");
    }

    // Without a group's limit the session's holds alone.
    let s = session("cores-session", &groups(r#""priority": 50"#));
    assert_eq!(drivers(&s, query), 4, "every core of the engine");
    s.conf().set("krishiv.query.maxCores", "2").unwrap();
    assert_eq!(drivers(&s, query), 2);
    for bad in ["-1", "two", "1.5"] {
        let e = s.conf().set("krishiv.query.maxCores", bad).expect_err(bad);
        assert_eq!(class(&e), "KRISHIV_INVALID_CONFIG_VALUE", "{bad}: {e}");
    }
}

/// Runs `sql` to its end on a thread of its own and hands over how it ended: a query that hangs
/// fails the test instead of the test run.
fn ended_in_time(
    s: &Session,
    sql: &str,
    while_running: impl FnOnce(&Session),
) -> Option<KrishivError> {
    let (tx, rx) = std::sync::mpsc::channel();
    let (on, text) = (s.clone(), sql.to_owned());
    std::thread::spawn(move || tx.send(ended_by(&on, &text)));
    while_running(s);
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A query under a core limit that fails or is cancelled while its drivers hold and wait for its
/// cores ends, and leaves the engine's threads to the queries after it.
#[test]
fn a_query_under_a_core_limit_that_fails_or_is_cancelled_gives_its_cores_back() {
    let after = "SELECT id % 7 AS k, sum(id) FROM range(0, 4000000, 1, 16) GROUP BY id % 7";
    // The rows come from a join under an aggregate, so several pipelines have run or wait.
    let fails = "SELECT a.id % 5, sum(CASE WHEN a.id = 299999 THEN CAST(raise_error('boom') AS BIGINT) \
                 ELSE b.id END) FROM range(0, 300000, 1, 8) a JOIN range(0, 300000, 1, 8) b \
                 ON a.id = b.id GROUP BY a.id % 5";
    let long = "SELECT id % 7, count(*) FROM range(0, 40000000000, 1, 16) GROUP BY id % 7";
    for cores in ["1", "2"] {
        let s = session(&format!("cores-end-{cores}"), &groups(r#""priority": 50"#));
        let limited = s.new_session();
        limited.conf().set("krishiv.query.maxCores", cores).unwrap();

        let e = ended_in_time(&limited, fails, |_| ()).expect("one row raises");
        assert_eq!(class(&e), "USER_RAISED_EXCEPTION", "{cores} cores: {e}");
        assert!(
            settled(&s, fails)[0].starts_with("failed|"),
            "{cores} cores"
        );

        // Interrupted once it has its row: before that, `interrupt_all` ends the statement
        // without listing it.
        let running = format!(
            "SELECT count(*) FROM system.queries \
             WHERE state = 'running' AND query_text = '{long}'"
        );
        let e = ended_in_time(&limited, long, |on| {
            eventually("running query", || (ids(&s, &running) == [1]).then_some(()));
            assert_eq!(on.interrupt_all().len(), 1, "{cores} cores");
        })
        .expect("cancelled");
        assert_eq!(class(&e), "OPERATION_CANCELED", "{cores} cores: {e}");

        limited
            .conf()
            .set("krishiv.query.maxExecutionTime", "1s")
            .unwrap();
        let e = ended_in_time(&limited, long, |_| ()).expect("past the time limit");
        assert_eq!(class(&e), "KRISHIV_QUERY_TIMEOUT", "{cores} cores: {e}");
        assert!(
            settled(&s, long)
                .iter()
                .all(|r| r.starts_with("cancelled|")),
            "{cores} cores"
        );

        limited
            .conf()
            .unset("krishiv.query.maxExecutionTime")
            .unwrap();

        // Both sessions share the threads: each query gets what it may use, and ends.
        assert!(ended_in_time(&limited, after, |_| ()).is_none());
        assert_eq!(drivers(&limited, after), cores.parse::<u64>().unwrap());
        assert!(ended_in_time(&s, after, |_| ()).is_none());
        assert_eq!(drivers(&s, after), 4);
    }
}

/// Every column of the rows `sql` returns (`None`: a null), sorted.
fn sorted_rows(s: &Session, sql: &str) -> Vec<Vec<Option<i64>>> {
    let batches = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        let columns: Vec<_> = b
            .columns()
            .iter()
            .map(AsArray::as_primitive::<arrow_array::types::Int64Type>)
            .collect();
        rows.extend((0..b.num_rows()).map(|i| {
            let row = columns.iter().map(|c| c.is_valid(i).then(|| c.value(i)));
            row.collect::<Vec<_>>()
        }));
    }
    rows.sort_unstable();
    rows
}

/// Every kind of plan ends on one core, where a query that kept its core while it waited for work
/// of its own would hang, with the rows it returns without a limit.
#[test]
fn a_query_on_one_core_returns_what_it_returns_on_all() {
    let s = session("cores-shapes", &groups(r#""priority": 50"#));
    let limited = s.new_session();
    limited.conf().set("krishiv.query.maxCores", "1").unwrap();
    for sql in [
        "SELECT a.id FROM range(0, 300000, 1, 8) a JOIN range(0, 300000, 3, 8) b ON a.id = b.id",
        "SELECT id % 50000, count(*), max(id) FROM range(0, 400000, 1, 8) GROUP BY id % 50000",
        "SELECT id, sum(id) OVER (PARTITION BY id % 9 ORDER BY id) FROM range(0, 100000, 1, 8)",
        "SELECT id FROM range(0, 200000, 1, 8) UNION SELECT id * 2 FROM range(0, 200000, 1, 8)",
        "WITH RECURSIVE t(n) AS (SELECT 1L UNION ALL SELECT n + 1 FROM t WHERE n < 40) \
         SELECT n FROM t",
    ] {
        let want = sorted_rows(&s, sql);
        assert!(!want.is_empty(), "{sql}");
        assert_eq!(sorted_rows(&limited, sql), want, "{sql}");
    }
}
