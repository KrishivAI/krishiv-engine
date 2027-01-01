// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY` over a stream with time windows, session windows and plain keys, started from SQL (feature `streaming`):
//! every batch's rows as Spark 4.2.0 emitted them, its refusals, and its restarts with an edited query
//! (`tests/fixtures/spark-4.2.0/stream-aggregation`). The cases of `tests/scripts/gen_stream_aggregation_goldens.py`.
#![cfg(feature = "streaming")]
#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::panic,
    reason = "test code"
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, ArrayRef, Int32Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::SchemaRef;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_session::stream::StreamingQuery;
use krishiv_session::stream_sources::{BuiltStreamSource, StreamSourceDeps, StreamSourceFactory};
use krishiv_session::{DataFrame, EngineRuntime, Session, Trigger};
use krishiv_stream::sources::memory::MemorySource;
use krishiv_types::stream::SourceId;
use krishiv_types::{DataType, StructField, StructType};
use serde_json::{Map, Value, json};

const GOLDEN: &str =
    include_str!("../../../tests/fixtures/spark-4.2.0/stream-aggregation/aggregation.json");

/// An aggregate over the rows of another one is not lowered yet.
const NOT_YET: [&str; 2] = [
    "multi_agg_windowed_chain_append",
    "multi_agg_windowed_chain_append_allowMultiple_false",
];

/// The cases of other tests: every aggregate function (`krishiv-stream`), windows of a batch, state layouts.
const ELSEWHERE: [&str; 4] = ["_meta", "agg_fn_", "expansion_", "state_format_"];

/// The rows added so far, for every source built from them.
#[derive(Debug, Default)]
struct Steps(Mutex<(Vec<RecordBatch>, Option<Arc<MemorySource>>)>);

impl Steps {
    /// One step's rows as one batch, for the running source and for the ones built later.
    fn add(&self, rows: &[Value]) {
        let text = |name: &str| -> ArrayRef {
            let cells = rows.iter().map(|r| r[name].as_str());
            Arc::new(cells.collect::<StringViewArray>())
        };
        let t: Int64Array = rows.iter().map(|r| r["t"].as_i64()).collect();
        let v: Int32Array = (rows.iter())
            .map(|r| r["v"].as_i64().map(|v| i32::try_from(v).unwrap()))
            .collect();
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("k", text("k"), true),
            ("t", Arc::new(t) as ArrayRef, true),
            ("g", text("g"), true),
            ("v", Arc::new(v) as ArrayRef, true),
        ])
        .unwrap();
        let mut held = self.0.lock().unwrap();
        if let Some(live) = &held.1 {
            live.add(batch.clone()).unwrap();
        }
        held.0.push(batch);
    }

    fn schema(&self) -> SchemaRef {
        self.0.lock().unwrap().0[0].schema()
    }
}

#[derive(Debug)]
struct Recorded(Arc<Steps>);

impl StreamSourceFactory for Recorded {
    fn name(&self) -> &str {
        "recorded"
    }

    fn schema(
        &self,
        _options: &BTreeMap<String, OptionValue>,
        _user_schema: Option<&StructType>,
    ) -> Result<StructType, KrishivError> {
        Ok(StructType::new([
            StructField::new("k", DataType::String, true),
            StructField::new("t", DataType::Long, true),
            StructField::new("g", DataType::String, true),
            StructField::new("v", DataType::Integer, true),
        ]))
    }

    fn build(
        &self,
        id: SourceId,
        _options: &BTreeMap<String, OptionValue>,
        _deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        let source = Arc::new(MemorySource::new(id, self.0.schema()));
        let mut held = self.0.0.lock().unwrap();
        for batch in &held.0 {
            source.add(batch.clone())?;
        }
        held.1 = Some(Arc::clone(&source));
        Ok(BuiltStreamSource::new(source, "Recorded"))
    }
}

/// `SELECT .. FROM s GROUP BY ..` with the window as seconds.
fn windowed(window: &str, keys: &str, results: &str) -> String {
    let (name, [start, end]) = if window.starts_with("session_window") {
        ("session_window", ["ss", "se"])
    } else {
        ("window", ["ws", "we"])
    };
    format!(
        "SELECT {keys} CAST({name}.start AS BIGINT) AS {start}, CAST({name}.end AS BIGINT) AS {end} {results} \
         FROM s GROUP BY {keys} {window}"
    )
}

/// The generator's query of the case `name`: the delay of its watermark, if it has one, and its SQL.
fn query(name: &str) -> (Option<&'static str>, String) {
    const BOTH: &str = ", count(*) AS c, sum(v) AS s";
    const COUNT: &str = ", count(*) AS c";
    let five = "session_window(ts, '5 seconds')";
    let ten = "window(ts, '10 seconds')";
    let wm = (!name.contains("_nowm")).then_some("5 seconds");
    match name {
        "session_append_dynamic_gap_expr" => {
            let gap = "CASE WHEN k = 'a' THEN '5 seconds' ELSE '10 seconds' END";
            let window = format!("session_window(ts, {gap})");
            (Some("1 second"), windowed(&window, "k,", BOTH))
        }
        "session_append_gap_column" | "session_complete_gap_column" => {
            let wm = name.contains("append").then_some("1 second");
            (wm, windowed("session_window(ts, g)", "k,", BOTH))
        }
        "session_complete_zero_gap_literal" => {
            (None, windowed("session_window(ts, '0 seconds')", "k,", ""))
        }
        "session_complete_negative_gap_literal" => {
            (None, windowed("session_window(ts, '-5 seconds')", "k,", ""))
        }
        "session_without_key_refused" => (None, windowed(five, "", COUNT)),
        "null_time_session_complete" => (None, windowed(five, "k,", COUNT)),
        "null_time_tumbling_update" | "tumbling_update_negative_times" => {
            (None, windowed(ten, "", BOTH))
        }
        "null_key_tumbling_update" => (None, windowed(ten, "k,", COUNT)),
        "sliding_10s_4s_update_nowm" => (
            None,
            windowed("window(ts, '10 seconds', '4 seconds')", "", BOTH),
        ),
        "sliding_10s_5s_update_negative_times" => (
            None,
            windowed("window(ts, '10 seconds', '5 seconds')", "", BOTH),
        ),
        _ if name.starts_with("session_") => (Some("1 second"), windowed(five, "k,", BOTH)),
        _ if name.starts_with("sliding_10s_5s") => (
            wm,
            windowed("window(ts, '10 seconds', '5 seconds')", "", BOTH),
        ),
        _ if name.starts_with("tumbling_") || name.starts_with("null_time_tumbling") => {
            (wm, windowed(ten, "", BOTH))
        }
        _ if name.starts_with("multi_agg_plain_chain") => {
            let counts = format!("SELECT k {BOTH} FROM s GROUP BY k");
            (
                None,
                format!("SELECT c, count(*) AS n FROM ({counts}) GROUP BY c"),
            )
        }
        _ if name.contains("plain_") => (None, format!("SELECT k {BOTH} FROM s GROUP BY k")),
        _ if name.starts_with("global_") => {
            (None, "SELECT count(*) AS c, sum(v) AS s FROM s".to_owned())
        }
        _ => panic!("{name} is no case of this file"),
    }
}

/// A batch's id and its rows, in one order.
type Emitted = (u64, Vec<Value>);

fn sorted(mut rows: Vec<Value>) -> Vec<Value> {
    rows.sort_by_key(ToString::to_string);
    rows
}

fn emitted(batch: &DataFrame, id: u64) -> Result<Emitted, KrishivError> {
    let mut rows = Vec::new();
    for part in block_on(batch.collect())? {
        for at in 0..part.num_rows() {
            let mut row = Map::new();
            for (field, column) in part.schema().fields().iter().zip(part.columns()) {
                let cell = if column.is_null(at) {
                    Value::Null
                } else if field.name() == "k" {
                    let text = arrow_cast::cast(column, &arrow_schema::DataType::Utf8).unwrap();
                    json!(text.as_string::<i32>().value(at))
                } else {
                    json!(column.as_primitive::<Int64Type>().value(at))
                };
                row.insert(field.name().clone(), cell);
            }
            rows.push(Value::Object(row));
        }
    }
    Ok((id, sorted(rows)))
}

/// A session, its input and what its batches gave.
struct Run {
    session: Session,
    steps: Arc<Steps>,
    told: Arc<Mutex<Vec<Emitted>>>,
}

impl Run {
    fn new(conf: &Value) -> Self {
        let steps = Arc::new(Steps::default());
        let runtime =
            EngineRuntime::builder().stream_source(Arc::new(Recorded(Arc::clone(&steps))));
        let session = (Session::builder().runtime(runtime.build().unwrap()))
            .build()
            .unwrap();
        let set = |key: &str, value: &str| session.conf().set(key, value).unwrap();
        set("spark.sql.session.timeZone", "UTC");
        for (key, value) in conf.as_object().into_iter().flatten() {
            set(key, value.as_str().unwrap());
        }
        Self {
            session,
            steps,
            told: Arc::default(),
        }
    }

    async fn start(
        &self,
        (watermark, sql): &(Option<&str>, String),
        mode: &str,
        trigger: Trigger,
        at: Option<&str>,
    ) -> Result<StreamingQuery, KrishivError> {
        let input = self.session.read_stream().format("recorded").load()?;
        let mut rows = input.select_expr(["k", "g", "v", "timestamp_seconds(t) AS ts"])?;
        if let Some(delay) = watermark {
            rows = rows.with_watermark("ts", delay)?;
        }
        rows.create_or_replace_temp_view("s").await?;
        let told = Arc::clone(&self.told);
        let writer = (self.session.sql(sql).await?.write_stream())
            .output_mode(mode)
            .trigger(trigger)
            .foreach_batch(move |batch, id| {
                let rows = emitted(&batch, id)?;
                told.lock().unwrap().push(rows);
                Ok(())
            });
        match at {
            Some(at) => writer.option("checkpointLocation", at).start().await,
            None => writer.start().await,
        }
    }

    fn take(&self) -> Vec<Emitted> {
        std::mem::take(&mut self.told.lock().unwrap())
    }
}

fn goldens() -> Map<String, Value> {
    match serde_json::from_str(GOLDEN).unwrap() {
        Value::Object(cases) => cases,
        _ => panic!("the goldens are an object"),
    }
}

/// The cases of this file that are no restart.
fn cases() -> Vec<(String, Value)> {
    let cases = goldens().into_iter().filter(|(name, _)| {
        !NOT_YET.contains(&name.as_str())
            && !name.starts_with("restart_")
            && !ELSEWHERE.iter().any(|other| name.starts_with(other))
    });
    cases.collect()
}

fn list<'a>(value: &'a Value, name: &str) -> &'a [Value] {
    value[name].as_array().map_or(&[], Vec::as_slice)
}

/// The batches Spark ran for a step.
fn expected(step: &Value) -> Vec<Emitted> {
    let batch = |b: &Value| {
        (
            b["batchId"].as_u64().unwrap(),
            sorted(list(b, "rows").to_vec()),
        )
    };
    list(step, "batches").iter().map(batch).collect()
}

/// The first of Spark's errors with a condition that is not the query's own `STREAM_FAILED`.
fn condition(errors: &[Value]) -> &str {
    let classes = errors.iter().map(|e| e["error_class"].as_str().unwrap());
    classes.into_iter().find(|c| *c != "STREAM_FAILED").unwrap()
}

/// Whether `e` is the condition `want`, or `STREAM_FAILED` with it as the cause.
fn is_condition(e: &KrishivError, want: &str) -> bool {
    let name = e.error_class().name();
    name == want || (name == "STREAM_FAILED" && e.to_string().contains(&format!("[{want}")))
}

/// One query for the whole run, its rows added while it runs.
#[test]
fn a_running_query_emits_what_spark_emitted() {
    let mut wrong = Vec::new();
    let mut ran = 0;
    for (name, case) in cases() {
        // `a_refused_query_is_refused_as_in_spark` has the others.
        if case["steps"][0]["query_error"].is_array() || case["start_error"].is_array() {
            continue;
        }
        ran += 1;
        let run = Run::new(&case["conf"]);
        let mode = case["mode"].as_str().unwrap();
        let result = block_on(async {
            let mut started = None;
            for (n, step) in list(&case, "steps").iter().enumerate() {
                if !step["input"].is_null() {
                    run.steps.add(list(step, "input"));
                }
                if started.is_none() {
                    let trigger = Trigger::default();
                    started = Some(run.start(&query(&name), mode, trigger, None).await?);
                }
                started.as_ref().unwrap().process_all_available().await?;
                let (got, want) = (run.take(), expected(step));
                if got != want {
                    wrong.push(format!("{name}, step {n}:\n  {got:?}\n  Spark: {want:?}"));
                }
            }
            started.unwrap().stop().await
        });
        if let Err(e) = result {
            wrong.push(format!("{name}: {e}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(ran, 34);
}

/// A new query over the same checkpoint for every step: the groups, the sessions and the watermark come back from it.
#[cfg(feature = "streaming-state")]
#[test]
fn a_query_restarted_before_every_step_emits_what_spark_emitted() {
    let mut wrong = Vec::new();
    for (name, case) in cases() {
        if case["steps"][0]["query_error"].is_array() || case["start_error"].is_array() {
            continue;
        }
        let run = Run::new(&case["conf"]);
        let mode = case["mode"].as_str().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let result = block_on(async {
            for (n, step) in list(&case, "steps").iter().enumerate() {
                if step["input"].is_null() {
                    continue;
                }
                run.steps.add(list(step, "input"));
                let (now, at) = (Trigger::AvailableNow, dir.path().to_str());
                let query = run.start(&query(&name), mode, now, at).await?;
                query.await_termination().await?;
                let (got, want) = (run.take(), expected(step));
                if got != want {
                    wrong.push(format!("{name}, step {n}:\n  {got:?}\n  Spark: {want:?}"));
                }
            }
            Ok::<_, KrishivError>(())
        });
        if let Err(e) = result {
            wrong.push(format!("{name}: {e}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_refused_query_is_refused_as_in_spark() {
    let mut refused = Vec::new();
    for (name, case) in cases() {
        let step = &case["steps"][0];
        let errors = [list(&case, "start_error"), list(step, "query_error")].concat();
        if errors.is_empty() {
            continue;
        }
        let run = Run::new(&case["conf"]);
        run.steps.add(list(step, "input"));
        let mode = case["mode"].as_str().unwrap();
        let sql = query(&name);
        let error = block_on(async {
            let started = run.start(&sql, mode, Trigger::AvailableNow, None);
            started.await?.await_termination().await
        })
        .expect_err(&name);
        let want = condition(&errors);
        assert!(is_condition(&error, want), "{name}, not {want}: {error}");
        refused.push(name);
    }
    assert_eq!(
        refused,
        [
            "multi_agg_plain_chain_complete",
            "multi_agg_plain_chain_update",
            "plain_append_refused",
            "session_update",
            "session_without_key_refused",
            "tumbling_append_nowm_refused",
        ]
    );
}

/// Spark runs this chain ([`NOT_YET`]). Until this engine does, it says so.
#[test]
fn a_windowed_aggregate_over_another_is_refused() {
    let sql = "SELECT sum(c) AS total FROM \
               (SELECT window AS win, count(*) AS c FROM s GROUP BY window(ts, '10 seconds')) \
               GROUP BY window(window_time(win), '20 seconds')";
    let run = Run::new(&Value::Null);
    run.steps.add(&[]);
    let query = (Some("5 seconds"), sql.to_owned());
    let error = block_on(run.start(&query, "append", Trigger::AvailableNow, None)).unwrap_err();
    let class = error.error_class().name();
    assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
}

/// The generator's `ro_*` queries.
#[cfg(feature = "streaming-state")]
fn restarted(query: &str) -> (&'static str, String) {
    const COUNT: &str = ", count(*) AS c";
    let ten = "window(ts, '10 seconds')";
    let plain = |results: &str| format!("SELECT k {results} FROM s GROUP BY k");
    match query {
        "ro_win10" => ("update", windowed(ten, "", COUNT)),
        "ro_win20" => ("update", windowed("window(ts, '20 seconds')", "", COUNT)),
        "ro_slide" => (
            "update",
            windowed("window(ts, '10 seconds', '5 seconds')", "", COUNT),
        ),
        "ro_win10_k" => ("update", windowed(ten, "k,", COUNT)),
        "ro_win10_avg" => ("update", windowed(ten, "", ", avg(v) AS c")),
        "ro_win10_max" => ("update", windowed(ten, "", ", max(v) AS c")),
        "ro_win10_count_distinct_free" => (
            "update",
            windowed(ten, "", ", count(*) AS c, collect_list(v) AS l"),
        ),
        "ro_sess5" => (
            "complete",
            windowed("session_window(ts, '5 seconds')", "k,", COUNT),
        ),
        "ro_sess10" => (
            "complete",
            windowed("session_window(ts, '10 seconds')", "k,", COUNT),
        ),
        "ro_sess5_sum" => (
            "complete",
            windowed(
                "session_window(ts, '5 seconds')",
                "k,",
                ", count(*) AS c, sum(v) AS s",
            ),
        ),
        "ro_sess5_append" => (
            "append",
            windowed("session_window(ts, '5 seconds')", "k,", COUNT),
        ),
        "ro_sess5_complete" => (
            "complete",
            windowed("session_window(ts, '5 seconds')", "k,", COUNT),
        ),
        "ro_plain_k_complete" => ("complete", plain(COUNT)),
        "ro_plain_k_update" => ("update", plain(COUNT)),
        "ro_plain_count_distinct" => ("update", plain(", count(DISTINCT v) AS c")),
        _ => panic!("{query} is no query of this file"),
    }
}

/// A row of a restart golden, whose window is a struct of two times, as this file's queries write it.
#[cfg(feature = "streaming-state")]
fn flat(row: &Value) -> Value {
    let mut flat = row.as_object().unwrap().clone();
    for (name, [start, end]) in [("window", ["ws", "we"]), ("session_window", ["ss", "se"])] {
        let Some(window) = flat.remove(name) else {
            continue;
        };
        for (column, bound) in [(start, "start"), (end, "end")] {
            let nanos =
                arrow_cast::parse::string_to_timestamp_nanos(window[bound].as_str().unwrap());
            flat.insert(column.to_owned(), json!(nanos.unwrap() / 1_000_000_000));
        }
    }
    Value::Object(flat)
}

/// An edited query on the checkpoint of the first: it goes on, or it is refused with Spark's condition.
#[cfg(feature = "streaming-state")]
#[test]
fn an_edited_query_restarts_or_is_refused_as_in_spark() {
    // `RESTART_ROWS` of the generator, which both queries are given.
    let rows = [
        json!({"k": "a", "t": 1, "v": 5}),
        json!({"k": "b", "t": 3, "v": 7}),
        json!({"k": "a", "t": 12, "v": null}),
    ];
    let mut wrong = Vec::new();
    for (name, case) in goldens() {
        if !name.starts_with("restart_") {
            continue;
        }
        let run = Run::new(&Value::Null);
        let dir = tempfile::tempdir().unwrap();
        let once = async |which: &str| {
            run.steps.add(&rows);
            let query = case[which].as_str().unwrap();
            let (mode, sql) = restarted(query);
            let timed = ["ro_sess5_append", "ro_sess5_complete"].contains(&query);
            let watermark = timed.then_some("1 second");
            let (now, at) = (Trigger::AvailableNow, dir.path().to_str());
            let started = run.start(&(watermark, sql), mode, now, at).await?;
            started.await_termination().await
        };
        block_on(once("base")).unwrap_or_else(|e| panic!("{name}: {e}"));
        run.take();
        let got = block_on(once("restart"));
        match (case["outcome"].as_str().unwrap(), got) {
            ("started", Ok(())) => {
                let batch = |b: &Value| {
                    let rows = list(b, "rows").iter().map(flat).collect();
                    (b["batchId"].as_u64().unwrap(), sorted(rows))
                };
                let want: Vec<_> = list(&case, "restart_batches").iter().map(batch).collect();
                let got = run.take();
                if got != want {
                    wrong.push(format!("{name}:\n  {got:?}\n  Spark: {want:?}"));
                }
            }
            ("refused", Err(e)) if is_condition(&e, condition(list(&case, "errors"))) => {}
            (outcome, got) => wrong.push(format!("{name}, {outcome} in Spark: {got:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
