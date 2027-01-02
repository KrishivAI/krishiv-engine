// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY` over a stream in update and complete mode, started through `Session::sql` (feature `streaming`): every
//! batch's rows and schema, and every refusal, as Spark 4.2.0 gave them
//! (`tests/fixtures/spark-4.2.0/stream-aggregation`).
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
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringViewArray};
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

const GLOBAL: &str = "SELECT count(*) AS c, sum(v) AS s FROM src";
const PLAIN: &str = "SELECT k, count(*) AS c, sum(v) AS s FROM src GROUP BY k";
#[cfg(feature = "streaming-state")]
const COUNT: &str = "SELECT k, count(*) AS c FROM src GROUP BY k";

/// The recorded runs in steps, with the generator's builder as SQL.
const STEPS: [(&str, &str); 8] = [
    ("global_complete", GLOBAL),
    ("global_update", GLOBAL),
    ("null_key_plain_complete", PLAIN),
    ("null_key_plain_update", PLAIN),
    ("plain_complete", PLAIN),
    ("plain_update", PLAIN),
    ("state_format_v1_plain_update", PLAIN),
    ("state_format_v2_plain_update", PLAIN),
];

/// The batches added so far, for the running source and for every source built later.
#[derive(Debug, Default)]
struct Input(Mutex<(Vec<RecordBatch>, Option<Arc<MemorySource>>)>);

impl Input {
    fn batch(rows: &[Value]) -> RecordBatch {
        let text = |name: &str| -> ArrayRef {
            let cells = rows.iter().map(|r| r[name].as_str());
            Arc::new(cells.collect::<StringViewArray>())
        };
        let times: Int64Array = rows.iter().map(|r| r["t"].as_i64()).collect();
        let values: Int32Array = rows
            .iter()
            .map(|r| r["v"].as_i64().map(|v| i32::try_from(v).unwrap()))
            .collect();
        RecordBatch::try_from_iter_with_nullable([
            ("k", text("k"), true),
            ("t", Arc::new(times) as ArrayRef, true),
            ("g", text("g"), true),
            ("v", Arc::new(values) as ArrayRef, true),
        ])
        .unwrap()
    }

    /// One recorded file: a batch, also when it holds no row.
    fn add(&self, rows: &[Value]) {
        let batch = Self::batch(rows);
        let mut held = self.0.lock().unwrap();
        if let Some(live) = &held.1 {
            live.add(batch.clone()).unwrap();
        }
        held.0.push(batch);
    }
}

#[derive(Debug)]
struct Recorded(Arc<Input>);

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
        let schema: SchemaRef = Input::batch(&[]).schema();
        let source = Arc::new(MemorySource::new(id, schema));
        let mut held = self.0.0.lock().unwrap();
        for batch in &held.0 {
            source.add(batch.clone())?;
        }
        held.1 = Some(Arc::clone(&source));
        Ok(BuiltStreamSource::new(source, "Recorded"))
    }
}

/// What one batch gave: its id, its columns as `[name, type, nullable]`, and its rows as Spark's JSON, which leaves
/// nulls out.
#[derive(Clone, Debug, PartialEq)]
struct Emitted {
    id: u64,
    schema: Value,
    rows: Vec<Value>,
}

fn sorted(mut rows: Vec<Value>) -> Vec<Value> {
    rows.sort_by_key(Value::to_string);
    rows
}

fn emitted(batch: &DataFrame, id: u64) -> Result<Emitted, KrishivError> {
    let schema = block_on(batch.schema())?;
    let columns = schema.fields().iter().map(|field| {
        let data_type = DataType::from_arrow_field(field).unwrap();
        json!([field.name(), data_type.simple_string(), field.is_nullable()])
    });
    let schema = columns.collect();
    let text = batch.select_expr(["to_json(struct(*))"])?;
    let mut rows = Vec::new();
    for part in block_on(text.collect())? {
        let cells = arrow_cast::cast(part.column(0), &arrow_schema::DataType::Utf8).unwrap();
        let cells = cells.as_string::<i32>().iter();
        rows.extend(cells.map(|row| serde_json::from_str::<Value>(row.unwrap()).unwrap()));
    }
    let rows = sorted(rows);
    Ok(Emitted { id, schema, rows })
}

/// A session with the recorded source as the view `src`, its input and what its batches gave.
struct Run {
    session: Session,
    input: Arc<Input>,
    told: Arc<Mutex<Vec<Emitted>>>,
}

impl Run {
    fn new(conf: &Value) -> Self {
        let input = Arc::new(Input::default());
        let runtime =
            EngineRuntime::builder().stream_source(Arc::new(Recorded(Arc::clone(&input))));
        let session = (Session::builder().runtime(runtime.build().unwrap()))
            .build()
            .unwrap();
        let set = |key: &str, value: &str| session.conf().set(key, value).unwrap();
        set("spark.sql.session.timeZone", "UTC");
        for (key, value) in conf.as_object().into_iter().flatten() {
            set(key, value.as_str().unwrap());
        }
        let source = session.read_stream().format("recorded").load().unwrap();
        block_on(source.create_or_replace_temp_view("src")).unwrap();
        Self {
            session,
            input,
            told: Arc::default(),
        }
    }

    async fn start(
        &self,
        sql: &str,
        mode: &str,
        trigger: Trigger,
        at: Option<&str>,
    ) -> Result<StreamingQuery, KrishivError> {
        let told = Arc::clone(&self.told);
        let frame = self.session.sql(sql).await?;
        let writer = (frame.write_stream().output_mode(mode).trigger(trigger)).foreach_batch(
            move |batch, id| {
                let batch = emitted(&batch, id)?;
                told.lock().unwrap().push(batch);
                Ok(())
            },
        );
        match at {
            Some(at) => writer.option("checkpointLocation", at).start().await,
            None => writer.start().await,
        }
    }

    /// Starts `sql`, runs what the source holds and stops.
    async fn once(&self, sql: &str, mode: &str) -> Result<Vec<Emitted>, KrishivError> {
        let query = self.start(sql, mode, Trigger::AvailableNow, None).await?;
        query.await_termination().await?;
        Ok(self.take())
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

fn list(value: &Value) -> &[Value] {
    value.as_array().unwrap()
}

/// The recorded rows without their nulls, which Spark's JSON leaves out.
fn rows_of(rows: &Value) -> Vec<Value> {
    let row = |row: &Value| {
        let cells = row
            .as_object()
            .unwrap()
            .iter()
            .filter(|(_, v)| !v.is_null());
        Value::Object(cells.map(|(k, v)| (k.clone(), v.clone())).collect())
    };
    sorted(list(rows).iter().map(row).collect())
}

/// The batches Spark ran for a step.
fn expected(case: &Value, step: &Value) -> Vec<Emitted> {
    let batch = |b: &Value| Emitted {
        id: b["batchId"].as_u64().unwrap(),
        schema: case["schema"].clone(),
        rows: rows_of(&b["rows"]),
    };
    list(&step["batches"]).iter().map(batch).collect()
}

/// Checks an error against the outermost recorded one. A legacy class has no text in brackets, so the messages are
/// compared without Spark's.
fn check_error(name: &str, error: &KrishivError, recorded: &Value) {
    let class = recorded[0]["error_class"].as_str().unwrap();
    assert!(
        is_error(error, class, &recorded[0]),
        "{name}: {error}\n  Spark: {}",
        recorded[0]
    );
}

/// Whether `error` has the class `class` and the text Spark recorded.
fn is_error(error: &KrishivError, class: &str, recorded: &Value) -> bool {
    error.error_class().name() == class && has_text(error, recorded)
}

fn has_text(error: &KrishivError, recorded: &Value) -> bool {
    let class = recorded["error_class"].as_str().unwrap();
    let text = recorded["message"].as_str().unwrap();
    let text = text.strip_prefix(&format!("[{class}] ")).unwrap_or(text);
    let text = text.split(" SQLSTATE: ").next().unwrap();
    error.to_string().contains(text)
}

/// One query for the whole run, its rows added while it runs.
#[test]
fn a_running_query_emits_what_spark_emitted() {
    let goldens = goldens();
    for (name, sql) in STEPS {
        let case = &goldens[name];
        let mode = case["mode"].as_str().unwrap();
        let run = Run::new(&case["conf"]);
        block_on(async {
            let mut query = None;
            for (n, step) in list(&case["steps"]).iter().enumerate() {
                if let Some(rows) = step["input"].as_array() {
                    run.input.add(rows);
                }
                if query.is_none() {
                    query = Some(run.start(sql, mode, Trigger::default(), None).await?);
                }
                query.as_ref().unwrap().process_all_available().await?;
                assert_eq!(run.take(), expected(case, step), "{name}, step {n}");
            }
            query.unwrap().stop().await
        })
        .unwrap_or_else(|e: KrishivError| panic!("{name}: {e}"));
    }
}

/// A new query over the same checkpoint for every step, so the groups come back from the checkpoint.
#[cfg(feature = "streaming-state")]
#[test]
fn a_query_restarted_before_every_step_emits_what_spark_emitted() {
    let goldens = goldens();
    for (name, sql) in STEPS {
        let case = &goldens[name];
        let mode = case["mode"].as_str().unwrap();
        let run = Run::new(&case["conf"]);
        let dir = tempfile::tempdir().unwrap();
        block_on(async {
            for (n, step) in list(&case["steps"]).iter().enumerate() {
                if let Some(rows) = step["input"].as_array() {
                    run.input.add(rows);
                }
                let query = run
                    .start(sql, mode, Trigger::AvailableNow, dir.path().to_str())
                    .await?;
                query.await_termination().await?;
                assert_eq!(run.take(), expected(case, step), "{name}, step {n}");
            }
            Ok(())
        })
        .unwrap_or_else(|e: KrishivError| panic!("{name}: {e}"));
    }
}

/// Forms Spark runs over a stream and Krishiv refuses, with what the refusal names.
const NOT_YET: [(&str, &str); 4] = [
    ("agg_fn_form_cube_", "the operator Expand"),
    ("agg_fn_form_grouping_sets_", "the operator Expand"),
    ("agg_fn_form_rollup_", "the operator Expand"),
    ("agg_fn_form_select_distinct_", "Distinct"),
];

/// Spark's updatable HLL sketch of a short list in the compact form Krishiv writes (`docs/concepts/known-differences.md`):
/// the compact flag is set, and only the filled entries follow the eight bytes in front.
fn compact(sketch: &str) -> String {
    let byte = |at: usize| u8::from_str_radix(&sketch[2 * at..2 * at + 2], 16).unwrap();
    let end = 2 * (8 + 4 * usize::from(byte(6)));
    format!("{}{:02X}{}", &sketch[..10], byte(5) | 8, &sketch[12..end])
}

/// Every recorded function and form of `GROUP BY` over the generator's four rows. All differences are reported at once.
#[test]
fn every_function_and_form_gives_what_spark_gave() {
    let input = [
        json!({"k": "a", "t": 1, "v": 5, "g": "x"}),
        json!({"k": "a", "t": 2, "v": 7, "g": "y"}),
        json!({"k": "b", "t": 3, "v": 1, "g": "x"}),
        json!({"k": "a", "t": 4, "v": null, "g": "x"}),
    ];
    let (mut ran, mut wrong) = (0, Vec::new());
    for (name, case) in goldens() {
        if !name.starts_with("agg_fn_") {
            continue;
        }
        ran += 1;
        let ansi = !name.ends_with("_ansi_off");
        let run = Run::new(&json!({"spark.sql.ansi.enabled": ansi.to_string()}));
        run.input.add(&input);
        let (sql, mode) = (
            case["sql"].as_str().unwrap(),
            case["mode"].as_str().unwrap(),
        );
        let found = block_on(run.once(sql, mode));
        if let Some((_, what)) = NOT_YET.iter().find(|(form, _)| name.starts_with(form)) {
            let want = format!("The feature {what} in a streaming query is not supported");
            match found {
                Err(e) if e.to_string().contains(&want) => {}
                found => wrong.push(format!("{name}: {found:?}\n  expected: {want}")),
            }
            continue;
        }
        match (case["outcome"].as_str().unwrap(), found) {
            ("ran", Ok(found)) => {
                let mut one = Emitted {
                    id: 0,
                    schema: case["schema"].clone(),
                    rows: rows_of(&case["rows"]),
                };
                if name.starts_with("agg_fn_hll_sketch_agg_") {
                    for row in &mut one.rows {
                        row["r"] = compact(row["r"].as_str().unwrap()).into();
                    }
                }
                if found != [one.clone()] {
                    wrong.push(format!("{name}: {found:?}\n  Spark: {one:?}"));
                }
            }
            ("ran", Err(e)) => wrong.push(format!("{name}: {e}")),
            (_, Ok(found)) => wrong.push(format!("{name}: not refused: {found:?}")),
            // The generator kept what the batch raised; the query wraps it.
            (outcome, Err(e)) => {
                let recorded = &case["errors"][0];
                let class = match outcome {
                    "failed_at_run" => "STREAM_FAILED",
                    _ => recorded["error_class"].as_str().unwrap(),
                };
                if !is_error(&e, class, recorded) {
                    wrong.push(format!("{name}: {e}\n  Spark: {recorded}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(ran, 58);
}

#[test]
fn what_spark_refuses_at_the_start_is_refused() {
    let chain = format!("SELECT c, count(*) AS n FROM ({PLAIN}) GROUP BY c");
    let goldens = goldens();
    for (name, sql) in [
        ("plain_append_refused", PLAIN),
        ("multi_agg_plain_chain_update", &chain),
        ("multi_agg_plain_chain_complete", &chain),
    ] {
        let case = &goldens[name];
        let run = Run::new(&case["conf"]);
        let mode = case["mode"].as_str().unwrap();
        let error = block_on(run.start(sql, mode, Trigger::AvailableNow, None)).unwrap_err();
        check_error(name, &error, &case["start_error"]);
    }
}

/// The recorded changes of a query between two runs on one checkpoint: another output mode keeps the groups, and a
/// `DISTINCT` is refused.
#[cfg(feature = "streaming-state")]
#[test]
fn a_query_changed_between_two_runs_does_what_spark_did() {
    let rows = [
        json!({"k": "a", "t": 1, "v": 5}),
        json!({"k": "b", "t": 3, "v": 7}),
        json!({"k": "a", "t": 12, "v": null}),
    ];
    let goldens = goldens();
    let started = |mode: &'static str, sql: &'static str| {
        let run = Run::new(&Value::Null);
        let dir = tempfile::tempdir().unwrap();
        let rows = &rows;
        async move {
            run.input.add(rows);
            let at = dir.path().to_str();
            let first = run
                .start(COUNT, "update", Trigger::AvailableNow, at)
                .await?;
            first.await_termination().await?;
            run.take();
            run.input.add(rows);
            let next = run.start(sql, mode, Trigger::AvailableNow, at).await?;
            next.await_termination().await?;
            Ok::<_, KrishivError>(run.take())
        }
    };

    let case = &goldens["restart_plain_update_to_complete"];
    let found = block_on(started("complete", COUNT)).unwrap();
    let recorded = list(&case["restart_batches"]);
    let recorded = recorded
        .iter()
        .map(|b| (b["batchId"].as_u64().unwrap(), rows_of(&b["rows"])));
    let found: Vec<_> = found.into_iter().map(|b| (b.id, b.rows)).collect();
    assert_eq!(found, recorded.collect::<Vec<_>>());

    let name = "restart_plain_count_to_count_distinct";
    let distinct = "SELECT k, count(DISTINCT v) AS c FROM src GROUP BY k";
    let error = block_on(started("update", distinct)).unwrap_err();
    check_error(name, &error, &goldens[name]["errors"]);
}
