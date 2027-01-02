// SPDX-License-Identifier: Apache-2.0
//! `readStream` and `writeStream` (feature `streaming`, DS-2a) against Spark 4.2.0
//! (`tests/spark-golden/streaming/refusals/`): which queries Spark refuses to start, in which
//! output mode and with which error, and what a batch call over a stream says.
#![cfg(test)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{
    AccessDecision, AccessPolicy, BoxFuture, DataFrame, ExplainMode, ForeachWriter, PolicyVersion,
    Principal, Privilege, Securable, Session, StorageLevel, Trigger,
};
use serde_json::{Map, Value};

/// What this engine answers where Spark starts the query and it cannot run it yet: these queries read `rate`, and
/// most have an operator without a streaming form.
const ACCEPTED: &str = "KRISHIV_UNSUPPORTED_FEATURE";

fn cases(prefix: &str) -> Vec<(String, Value)> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/spark-golden/streaming/refusals/spark-4.2.0.json");
    let golden: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let found: Vec<_> = golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| {
            let id = c["id"].as_str().unwrap().strip_prefix(prefix)?;
            Some((id.to_owned(), c["observed"].clone()))
        })
        .collect();
    assert!(!found.is_empty(), "no {prefix} cases");
    found
}

/// A session with the views of the golden's generator: streams `s` and `s2`, batch `b`.
async fn session() -> Result<Session, KrishivError> {
    with_views(Session::new()?).await
}

async fn with_views(session: Session) -> Result<Session, KrishivError> {
    for name in ["s", "s2"] {
        let ticks = session.read_stream().format("rate").load()?;
        ticks.create_or_replace_temp_view(name).await?;
    }
    session
        .range(0, 3, 1, None)
        .select_expr(["current_timestamp() AS timestamp", "id AS value"])?
        .create_or_replace_temp_view("b")
        .await?;
    Ok(session)
}

/// `text` without expression ids (`VALUE#518L`), which differ from run to run.
fn without_ids(text: &str) -> String {
    let mut parts = text.split('#');
    let mut out = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let rest = part.trim_start_matches(|c: char| c.is_ascii_digit());
        if rest.len() == part.len() {
            out.push('#');
            out.push_str(rest);
        } else {
            out.push_str(rest.strip_prefix('L').unwrap_or(rest));
        }
    }
    out
}

/// How `got` differs from Spark's `want`: the condition, SQLSTATE and message parameters.
fn difference(want: &Value, got: &Result<(), KrishivError>) -> Option<String> {
    let shown = match got {
        Ok(()) => "ok".to_owned(),
        Err(e) => format!("{}: {e}", e.error_class().name()),
    };
    if let Some(want) = want.as_str() {
        let same = match got {
            Ok(()) => want == "ok" || want == "started",
            Err(e) => {
                let text = e.to_string();
                want == "started"
                    && e.error_class().name() == ACCEPTED
                    && (text.contains("running a streaming query over")
                        || text.contains("in a streaming query"))
            }
        };
        return (!same).then(|| format!("Spark: {want}; got {shown}"));
    }
    let Err(e) = got else {
        return Some(format!("Spark: {}; got ok", want["condition"]));
    };
    let Some(condition) = want["condition"].as_str() else {
        // A Java exception PySpark does not convert: only its message carries the condition.
        let named = format!("[{}]", e.error_class().name());
        let same = want["message"].as_str().is_some_and(|m| m.contains(&named));
        return (!same).then(|| format!("Spark: {}; got {shown}", want["message"]));
    };
    let expected: Map<String, Value> = want["parameters"]
        .as_object()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|(k, v)| (k, Value::from(without_ids(v.as_str().unwrap_or_default()))))
        .collect();
    let actual: Map<String, Value> = e
        .message_parameters()
        .iter()
        .map(|(k, v)| ((*k).to_owned(), Value::from(without_ids(v))))
        .collect();
    let same = condition == e.error_class().name()
        && expected == actual
        && want["sqlstate"]
            .as_str()
            .is_none_or(|s| Some(s) == e.sql_state());
    (!same).then(|| format!("Spark: {condition} {expected:?}; got {shown} {actual:?}"))
}

fn report(differences: &[String]) {
    assert!(
        differences.is_empty(),
        "{} differences:\n{}",
        differences.len(),
        differences.join("\n")
    );
}

#[test]
fn queries_start_or_are_refused_as_spark_does() {
    let mut differences = Vec::new();
    let dir = tempfile::tempdir().unwrap();
    for (id, case) in cases("query-") {
        let started = block_on(async {
            let session = session().await?;
            for (key, value) in case["conf"].as_object().into_iter().flatten() {
                session.conf().set(key, value.as_str().unwrap())?;
            }
            let df = session.sql(case["sql"].as_str().unwrap()).await?;
            if let Some(streaming) = case["isStreaming"].as_bool()
                && df.is_streaming().await? != streaming
            {
                differences.push(format!("{id}: isStreaming is not {streaming}"));
            }
            df.write_stream()
                .format("noop")
                .output_mode(case["mode"].as_str().unwrap())
                .option("checkpointLocation", dir.path().join(&id).to_str().unwrap())
                .start()
                .await?
                .stop()
                .await
        });
        if let Some(d) = difference(&case["result"], &started) {
            differences.push(format!("{id}: {d}"));
        }
    }
    report(&differences);
}

/// A `foreach` writer that takes nothing.
struct NoRows;

impl ForeachWriter for NoRows {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(false)
    }

    fn process(&mut self, _batch: &arrow_array::RecordBatch, _row: usize) -> Result<(), String> {
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

/// Runs one SQL statement.
async fn run(session: &Session, sql: &str) -> Result<(), KrishivError> {
    session.sql(sql).await?.collect().await.map(drop)
}

/// The call the generator makes for case `id`.
async fn call(id: &str, session: &Session, s: &DataFrame, dir: &str) -> Result<(), KrishivError> {
    let read = || session.read_stream();
    let write = || s.write_stream();
    let out = format!("{dir}/out");
    let checkpoint = format!("{dir}/checkpoint");
    match id {
        "collect" => s.collect().await.map(drop),
        "count" => s.count().await.map(drop),
        "show" => s.show().await,
        "take" => s.take(1).await.map(drop),
        "explain" => s.explain(ExplainMode::Simple).await.map(drop),
        "explain-extended" => s.explain(ExplainMode::Extended).await.map(drop),
        "explain-formatted" => s.explain(ExplainMode::Formatted).await.map(drop),
        "explain-cost" => s.explain(ExplainMode::Cost).await.map(drop),
        // `cache()` and `persist()` only register a request here: the next action is refused.
        "cache" => s.cache().count().await.map(drop),
        "persist" => s
            .persist(StorageLevel::MEMORY_AND_DISK)
            .count()
            .await
            .map(drop),
        "checkpoint" => s.local_checkpoint(true, None).await.map(drop),
        "checkpoint-lazy" => s.local_checkpoint(false, None).await.map(drop),
        "collect-limit-0" => s.limit(0).collect().await.map(drop),
        "collect-filter-false" => s.filter_expr("false")?.collect().await.map(drop),
        "write-insert-into" => s.write().insert_into("target").await,
        "sql-insert" => run(session, "INSERT INTO target SELECT value FROM s").await,
        "sql-create-table-as" => {
            let create = "CREATE TABLE made USING parquet AS SELECT value FROM s";
            run(session, create).await
        }
        "sql-create-table-as-leaves" => {
            let create = "CREATE TABLE left_over USING parquet AS SELECT value FROM s";
            // Only what it leaves behind matters: the refusal is the case above.
            drop(run(session, create).await);
            session.table("left_over").collect().await.map(drop)
        }
        "sql-create-temp-view" => {
            let create = "CREATE OR REPLACE TEMP VIEW v AS SELECT value FROM s";
            run(session, create).await
        }
        "sql-cache-table" => run(session, "CACHE TABLE s").await,
        "write-save" => s.write().format("parquet").save(&out).await,
        "write-save-as-table" => s.write().save_as_table("t").await,
        "write-to" => s.write_to_table("t").create().await,
        "batch-write-stream" => {
            // Spark refuses the property, so no later mistake may hide the refusal.
            let batch = session.table("b").write_stream();
            batch
                .format("nope")
                .output_mode("foo")
                .start()
                .await
                .map(drop)
        }
        "read-stream-no-path" => read().load().map(drop),
        "read-stream-unknown-format" => read().format("nope").load().map(drop),
        "read-stream-no-schema" => read().format("parquet").load_path(dir).map(drop),
        "read-stream-absent-table" => read().table("nope").await.map(drop),
        "read-stream-rate-schema" => read().format("rate").schema_ddl("a INT")?.load().map(drop),
        "read-stream-rate-micro-batch-schema" => {
            let reader = read().format("rate-micro-batch").schema_ddl("a INT")?;
            reader.load().map(drop)
        }
        "read-stream-rate-path" => read().format("rate").load_path(dir).map(drop),
        "read-stream-path-twice" => {
            let reader = read().format("text").option("path", dir);
            reader.load_path(dir).map(drop)
        }
        "read-stream-text" => read().format("text").load_path(dir).map(drop),
        "read-stream-text-schema" => {
            let reader = read().format("text").schema_ddl("a INT")?;
            reader.load_path(dir).map(drop)
        }
        "read-stream-schema-no-path" => {
            let reader = read().format("parquet").schema_ddl("a INT")?;
            reader.load().map(drop)
        }
        "read-stream-format-any-case" => read().format("RATE").load().map(drop),
        "write-stream-memory-no-name" => write().format("memory").start().await.map(drop),
        "write-stream-bad-mode" => write().output_mode("foo").start().await.map(drop),
        "write-stream-no-checkpoint" => write().format("parquet").start_path(&out).await.map(drop),
        "write-stream-file-no-path" => write().format("parquet").start().await.map(drop),
        "write-stream-path-twice" => {
            let writer = write().format("parquet").option("path", &out);
            writer.start_path(&out).await.map(drop)
        }
        "write-stream-unknown-format" => {
            let writer = write().format("nope");
            writer
                .option("checkpointLocation", &checkpoint)
                .start()
                .await
                .map(drop)
        }
        "write-stream-file-complete" | "write-stream-file-update" => {
            let mode = id.trim_start_matches("write-stream-file-");
            let writer = write().format("parquet").output_mode(mode);
            let writer = writer.option("checkpointLocation", &checkpoint);
            writer.start_path(&out).await.map(drop)
        }
        _ if id.starts_with("write-stream-foreach-") => {
            let mut writer = write();
            if id.contains("partitioned") {
                writer = writer.partition_by(["value"]);
            }
            if id.contains("continuous") {
                writer = writer.trigger(Trigger::Continuous { interval_ms: 1_000 });
            }
            if id.contains("complete") {
                writer = writer.output_mode("complete");
            }
            if id.contains("batch") {
                writer = writer.foreach_batch(|_, _| Ok(()));
            } else {
                writer = writer.foreach(|| NoRows);
            }
            writer.start().await.map(drop)
        }
        "write-stream-memory-partitioned" | "write-stream-memory-partitioned-no-name" => {
            let mut writer = write().partition_by(["value"]).format("memory");
            if !id.ends_with("no-name") {
                writer = writer.query_name("parts");
            }
            writer.start().await.map(drop)
        }
        "write-stream-to-table-no-checkpoint" => write().to_table("target").await.map(drop),
        "write-stream-to-table-complete" => {
            let writer = write().output_mode("complete");
            let writer = writer.option("checkpointLocation", &checkpoint);
            writer.to_table("target").await.map(drop)
        }
        "write-stream-to-table-complete-no-checkpoint" => {
            let writer = write().output_mode("complete");
            writer.to_table("target").await.map(drop)
        }
        _ => panic!("a call of the golden this test does not make: {id}"),
    }
}

#[test]
fn calls_answer_as_spark_does() {
    let dir = tempfile::tempdir().unwrap();
    let mut differences = Vec::new();
    for (id, case) in cases("call-") {
        let warehouse = tempfile::tempdir().unwrap();
        let session = Session::builder()
            .config(
                "spark.sql.warehouse.dir",
                warehouse.path().to_str().unwrap(),
            )
            .build()
            .unwrap();
        let session = block_on(with_views(session)).unwrap();
        let target = "CREATE TABLE target (value BIGINT) USING parquet";
        block_on(run(&session, target)).unwrap();
        let s = session.table("s");
        let got = block_on(call(&id, &session, &s, dir.path().to_str().unwrap()));
        if let Some(d) = difference(&case["result"], &got) {
            differences.push(format!("{id}: {d}"));
        }
    }
    report(&differences);
    let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
    assert!(left.is_empty(), "a refused call wrote {left:?}");
}

/// The conditions the golden holds, by name, so that a regenerated golden without one is noticed.
#[test]
fn conditions_are_raised_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let session = block_on(session()).unwrap();
    let s = session.table("s");
    let mut wrong = Vec::new();
    let mut check = |id: &str, want: &str, got: Result<(), KrishivError>| {
        let got = got.map_err(|e| e.error_class().name().to_owned());
        if got != Err(want.to_owned()) {
            wrong.push(format!("{id}: wanted {want}, got {got:?}"));
        }
    };
    for (id, want) in [
        ("batch-write-stream", "WRITE_STREAM_NOT_ALLOWED"),
        ("collect", "_LEGACY_ERROR_TEMP_3102"),
        ("read-stream-no-path", "_LEGACY_ERROR_TEMP_2047"),
        ("read-stream-no-schema", "_LEGACY_ERROR_TEMP_2048"),
        ("read-stream-path-twice", "_LEGACY_ERROR_TEMP_1188"),
        ("read-stream-rate-schema", "_LEGACY_ERROR_TEMP_2242"),
        (
            "write-stream-file-complete",
            "STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE",
        ),
        (
            "write-stream-foreach-batch-continuous",
            "_LEGACY_ERROR_TEMP_1195",
        ),
        ("write-stream-memory-partitioned", "_LEGACY_ERROR_TEMP_1197"),
        ("write-stream-memory-no-name", "_LEGACY_ERROR_TEMP_1194"),
        ("write-stream-no-checkpoint", "_LEGACY_ERROR_TEMP_1298"),
    ] {
        let got = block_on(call(id, &session, &s, dir.path().to_str().unwrap()));
        check(id, want, got);
    }
    let queries: BTreeMap<_, _> = cases("query-").into_iter().collect();
    for (id, want) in [
        (
            "project-complete",
            "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION",
        ),
        (
            "subquery-exists-stream",
            "INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY",
        ),
        (
            "window-row-number",
            "NON_TIME_WINDOW_NOT_SUPPORTED_IN_STREAMING",
        ),
    ] {
        let case = &queries[id];
        let got = block_on(async {
            let df = session.sql(case["sql"].as_str().unwrap()).await?;
            let writer = df.write_stream().format("noop");
            let writer = writer.output_mode(case["mode"].as_str().unwrap());
            writer.start().await.map(drop)
        });
        check(id, want, got);
    }
    // Not in the golden: a view over no stream.
    let got = block_on(session.read_stream().table("b")).map(drop);
    check("read-stream-batch-view", "_LEGACY_ERROR_TEMP_1008", got);
    report(&wrong);
}

/// Not in the golden (its README says so): every other way to run a batch query over a stream.
#[test]
fn no_batch_path_runs_a_stream() {
    const ACTION: &str = "Queries with streaming sources must be executed with writeStream.start()";
    const WRITE: &str = "CALL_ON_STREAMING_DATASET_UNSUPPORTED";
    let dir = tempfile::tempdir().unwrap();
    let mut wrong = Vec::new();
    let mut check = |what: &str, want: &str, got: Result<(), KrishivError>| match got {
        Err(e) if e.to_string().contains(want) || e.error_class().name() == want => {}
        Err(e) => wrong.push(format!("{what}: {e}")),
        Ok(()) => wrong.push(format!("{what}: not refused")),
    };
    block_on(async {
        let session = Session::builder()
            .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
            .build()
            .unwrap();
        let s = session.read_stream().format("rate").load().unwrap();
        s.create_or_replace_temp_view("s").await.unwrap();
        let create = "CREATE TABLE t (timestamp TIMESTAMP, value BIGINT) USING parquet";
        session.sql(create).await.unwrap().collect().await.unwrap();

        check("show", ACTION, s.show().await);
        // No row is needed, but the plan still reads a stream.
        check("limit 0", ACTION, s.limit(0).collect().await.map(drop));
        let none = s.filter_expr("false").unwrap();
        check("filter false", ACTION, none.collect().await.map(drop));
        for eager in [true, false] {
            let got = s.local_checkpoint(eager, None).await.map(drop);
            check(&format!("local_checkpoint({eager})"), ACTION, got);
        }
        // `cache` only registers a request: the next action is refused.
        let cached = s.cache();
        check("cache", ACTION, cached.count().await.map(drop));
        check("insert_into", WRITE, s.write().insert_into("t").await);
        let w = || s.write_to_table("t");
        check("writeTo append", WRITE, w().append().await);
        check("writeTo overwrite", WRITE, w().overwrite("true").await);
        for sql in [
            "CACHE TABLE s",
            "CACHE LAZY TABLE s",
            "INSERT INTO t SELECT * FROM s",
            "CREATE TABLE made USING parquet AS SELECT * FROM s",
        ] {
            let got = match session.sql(sql).await {
                Ok(df) => df.collect().await.map(drop),
                Err(e) => Err(e),
            };
            check(sql, ACTION, got);
        }
        let rows = session.table("t").count().await.unwrap();
        assert_eq!(rows, 0, "a refused write left rows in t");
        let made = session.table("made").count().await;
        assert!(
            made.is_err(),
            "a refused CREATE TABLE AS SELECT left its table"
        );
    });
    report(&wrong);
}

/// Denies every `SELECT` and counts the denials it is told of.
#[derive(Debug, Default)]
struct NoSelect(AtomicUsize);

impl AccessPolicy for NoSelect {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if privilege == Privilege::Select {
            AccessDecision::Deny {
                reason: "private".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }

    fn denied(&self, _: &Principal, _: &Securable, _: Privilege) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// The look for a stream before a batch write is quiet: a denied read is told to the policy as often
/// as the same read without a write, once.
#[test]
fn a_denied_batch_write_is_told_once() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Arc::new(NoSelect::default());
    let session = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
        .build()
        .unwrap();
    // Writes look for a stream only once the process has read one.
    session.read_stream().format("rate").load().unwrap();
    block_on(async {
        let create = "CREATE TABLE t (a INT) USING parquet";
        session.sql(create).await.unwrap().collect().await.unwrap();
        policy.0.store(0, Ordering::SeqCst);
        let out = dir.path().join("out");
        let write = session.table("t").write().format("parquet");
        let e = write.save(out.to_str().unwrap()).await.unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    });
    assert_eq!(policy.0.load(Ordering::SeqCst), 1);
}

/// `DataStreamReader.name` and the query evolution settings as Spark 4.2.0 runs them (F-12).
#[test]
fn source_names_and_query_evolution() {
    const SOURCE: &str = "spark.sql.streaming.queryEvolution.enableSourceEvolution";
    const SINK: &str = "spark.sql.streaming.queryEvolution.enableSinkEvolution";
    let session = Session::new().unwrap();
    let class = |e: KrishivError| e.error_class().name().to_owned();
    let named = |name: &str| session.read_stream().format("rate").name(name);
    assert_eq!(
        class(named("a").load().unwrap_err()),
        "STREAMING_QUERY_EVOLUTION_ERROR.SOURCE_NAMING_NOT_SUPPORTED"
    );
    for invalid in ["", "a-b"] {
        assert_eq!(
            class(named(invalid).load().unwrap_err()),
            "STREAMING_QUERY_EVOLUTION_ERROR.INVALID_SOURCE_NAME"
        );
    }
    assert_eq!(
        class(named("a").format("nope").load().unwrap_err()),
        "DATA_SOURCE_NOT_FOUND"
    );

    block_on(async {
        // Spark ignores a name on a table stream while source evolution is off.
        session
            .sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS a")
            .await
            .unwrap();
        let e = session
            .read_stream()
            .name("a")
            .table("v")
            .await
            .unwrap_err();
        let unnamed = session.read_stream().table("v").await.unwrap_err();
        assert_eq!(e.to_string(), unnamed.to_string());

        for setting in [SOURCE, SINK] {
            session.conf().set(setting, "true").unwrap();
            let stream = session.read_stream().format("rate").load().unwrap();
            let e = stream
                .write_stream()
                .format("noop")
                .start()
                .await
                .unwrap_err();
            assert_eq!(class(e), ACCEPTED, "{setting}");
            session.conf().set(setting, "false").unwrap();
        }
        session.conf().set(SOURCE, "true").unwrap();
        assert_eq!(class(named("a").load().unwrap_err()), ACCEPTED);
    });
}

/// A stream of the `rate` source in `session`.
fn rate(session: &Session) -> DataFrame {
    session.read_stream().format("rate").load().unwrap()
}

/// The class of a start that must be refused, with nothing left running.
async fn refused(
    session: &Session,
    writer: krishiv_session::DataStreamWriter,
    what: &str,
) -> String {
    let answer = writer.start().await;
    let class = match answer {
        Ok(_) => "started".to_owned(),
        Err(e) => e.error_class().name().to_owned(),
    };
    assert!(session.streams().active().is_empty(), "{what} left a query");
    class
}

#[test]
fn a_read_only_session_starts_no_streaming_query() {
    const REFUSED: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";
    block_on(async {
        let full = session().await.unwrap();
        let session = full.new_read_only_session_with_profile(full.spark_profile());
        for format in ["noop", "console"] {
            let writer = rate(&session).write_stream().format(format);
            assert_eq!(refused(&session, writer, format).await, REFUSED, "{format}");
        }
        let writer = rate(&session)
            .write_stream()
            .format("memory")
            .query_name("m");
        assert_eq!(refused(&session, writer, "memory").await, REFUSED);
        let writer = rate(&session).write_stream().foreach_batch(|_, _| Ok(()));
        assert_eq!(refused(&session, writer, "foreachBatch").await, REFUSED);
        let e = session
            .read_stream()
            .format("socket")
            .option("host", "127.0.0.1")
            .option("port", "9")
            .load()
            .unwrap_err();
        assert_eq!(e.error_class().name(), REFUSED);
    });
}

#[test]
fn a_session_without_paths_runs_no_callback_view_socket_or_checkpoint() {
    const REFUSED: &str = "KRISHIV_SESSION_MODE_NOT_ALLOWED";
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().to_str().unwrap();
    block_on(async {
        let full = session().await.unwrap();
        let session = full.new_no_paths_session_with_profile(full.spark_profile());
        let writer = rate(&session)
            .write_stream()
            .format("memory")
            .query_name("m");
        assert_eq!(refused(&session, writer, "memory").await, REFUSED);
        assert!(
            session.table("m").collect().await.is_err(),
            "no view is left"
        );
        let writer = rate(&session).write_stream().foreach_batch(|_, _| Ok(()));
        assert_eq!(refused(&session, writer, "foreachBatch").await, REFUSED);
        let writer = rate(&session)
            .write_stream()
            .format("noop")
            .option("checkpointLocation", dir);
        assert_eq!(refused(&session, writer, "checkpoint").await, REFUSED);
        let files = session.read_stream().format("text").load_path(dir).unwrap();
        let writer = files.write_stream().format("noop");
        assert_eq!(refused(&session, writer, "file source").await, REFUSED);
        let e = session
            .read_stream()
            .format("socket")
            .option("host", "127.0.0.1")
            .option("port", "9")
            .load()
            .unwrap_err();
        assert_eq!(e.error_class().name(), REFUSED);
    });
    assert_eq!(std::fs::read_dir(dir).unwrap().count(), 0);
}

#[test]
fn a_memory_query_with_a_reserved_view_name_never_starts() {
    const RESERVED: [&str; 2] = ["__krishiv_snapshot_a", "__KRISHIV_cache_a"];
    block_on(async {
        let session = session().await.unwrap();
        for name in RESERVED {
            let writer = rate(&session)
                .write_stream()
                .format("memory")
                .query_name(name);
            assert_ne!(refused(&session, writer, name).await, "started", "{name}");
        }
    });
}

/// The state TTL of this engine: what it cannot keep is refused before the checkpoint folder is used.
#[test]
fn a_state_ttl_the_query_cannot_apply_is_refused() {
    const TTL: &str = "krishiv.stream.stateTtl";
    const CLOCK: &str = "krishiv.stream.stateTtl.clock";
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().to_str().unwrap();
    block_on(async {
        let session = session().await.unwrap();
        session.conf().set(TTL, "1h").unwrap();
        let writer = |frame: DataFrame, mode: &str| {
            (frame.write_stream().format("noop").output_mode(mode)).option("checkpointLocation", at)
        };
        let deduplicated = || rate(&session).drop_duplicates(["value"]);
        // The default clock is the event clock.
        assert_eq!(
            refused(&session, writer(deduplicated(), "append"), "event clock").await,
            "KRISHIV_STATE_TTL_NEEDS_WATERMARK"
        );
        let marked = || {
            rate(&session)
                .with_watermark("timestamp", "1 minute")
                .unwrap()
        };
        let untimed = || marked().select_expr(["value"]).unwrap();
        for (frame, mode) in [
            (untimed().drop_duplicates(["value"]), "append"),
            (untimed().group_by(["value"]).count(), "update"),
        ] {
            assert_eq!(
                refused(&session, writer(frame, mode), "no event time").await,
                "KRISHIV_UNSUPPORTED_FEATURE",
                "{mode}"
            );
        }
        let complete = marked().group_by(["value"]).count();
        assert_eq!(
            refused(&session, writer(complete, "complete"), "complete mode").await,
            "KRISHIV_STATE_TTL_COMPLETE_MODE"
        );
        assert_eq!(std::fs::read_dir(at).unwrap().count(), 0);

        let start = async |frame: DataFrame, mode: &str| {
            let writer = frame.write_stream().format("noop").output_mode(mode);
            writer.start().await.unwrap().stop().await.unwrap();
        };
        // Nothing but the TTL reads the event time of this one.
        start(marked().group_by(["value"]).count(), "update").await;
        session.conf().set(CLOCK, "processing").unwrap();
        start(deduplicated(), "append").await;
        start(rate(&session).group_by(["value"]).count(), "update").await;
    });
}
