// SPDX-License-Identifier: Apache-2.0
//! `dropDuplicates`, `dropDuplicatesWithinWatermark` and `distinct` over a stream, started through the DataFrame API
//! (feature `streaming`): every batch's rows as Spark 4.2.0 emitted them
//! (`tests/spark-golden/streaming/dedup`).
#![cfg(feature = "streaming")]
#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::expect_used,
    reason = "test code"
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray as _;
use arrow_array::{
    ArrayRef, Float64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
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
use serde_json::Value;

const GOLDEN: &str = include_str!("../../../tests/spark-golden/streaming/dedup/spark-4.2.0.json");

/// Shapes whose aggregate needs append mode, which comes with the windowed aggregates (S4).
const NOT_YET: [&str; 3] = ["dd_then_count", "ww_then_count", "count_then_dd"];

/// The steps added so far, for every source built from them.
#[derive(Debug)]
struct Steps {
    float: bool,
    batches: Mutex<(Vec<RecordBatch>, Option<Arc<MemorySource>>)>,
}

impl Steps {
    fn new(float: bool) -> Arc<Self> {
        Arc::new(Self {
            float,
            batches: Mutex::default(),
        })
    }

    fn columns(&self) -> StructType {
        let key = if self.float {
            DataType::Double
        } else {
            DataType::String
        };
        StructType::new([
            StructField::new("k", key, true),
            StructField::new("t", DataType::Timestamp, true),
            StructField::new("v", DataType::String, true),
        ])
    }

    /// One step's rows as one batch, for the running source and for the ones built later.
    fn add(&self, rows: &[Value]) {
        let text = |name: &str| -> ArrayRef {
            Arc::new(
                rows.iter()
                    .map(|r| r[name].as_str())
                    .collect::<StringViewArray>(),
            )
        };
        let key: ArrayRef = if self.float {
            let number = |v: &Value| v.as_f64().or_else(|| v.as_str()?.parse().ok());
            Arc::new(
                rows.iter()
                    .map(|r| number(&r["k"]))
                    .collect::<Float64Array>(),
            )
        } else {
            text("k")
        };
        let micros = |v: &Value| {
            let nanos = arrow_cast::parse::string_to_timestamp_nanos(v.as_str()?);
            Some(nanos.unwrap() / 1_000)
        };
        let times = rows.iter().map(|r| micros(&r["t"]));
        let times = times
            .collect::<TimestampMicrosecondArray>()
            .with_timezone("UTC");
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("k", key, true),
            ("t", Arc::new(times) as ArrayRef, true),
            ("v", text("v"), true),
        ])
        .unwrap();
        let mut held = self.batches.lock().unwrap();
        if let Some(live) = &held.1 {
            live.add(batch.clone()).unwrap();
        }
        held.0.push(batch);
    }

    fn schema(&self) -> SchemaRef {
        self.batches.lock().unwrap().0[0].schema()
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
        Ok(self.0.columns())
    }

    fn build(
        &self,
        id: SourceId,
        _options: &BTreeMap<String, OptionValue>,
        _deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        let source = Arc::new(MemorySource::new(id, self.0.schema()));
        let mut held = self.0.batches.lock().unwrap();
        for batch in &held.0 {
            source.add(batch.clone())?;
        }
        held.1 = Some(Arc::clone(&source));
        Ok(BuiltStreamSource::new(source, "Recorded"))
    }
}

/// The generator's `SHAPES`; `None` for a shape this file does not build.
fn shaped(shape: &str, s: &DataFrame) -> Result<Option<DataFrame>, KrishivError> {
    let wm = || s.with_watermark("t", "10 seconds");
    let windowed = || wm()?.select_expr(["k", "v", "window(t, '10 seconds') AS w"]);
    let all: [&str; 0] = [];
    Ok(Some(match shape {
        "dd_key" => s.drop_duplicates(["k"]),
        "dd_key_wm" => wm()?.drop_duplicates(["k"]),
        "dd_key_time_wm" => wm()?.drop_duplicates(["k", "t"]),
        "dd_time_wm" => wm()?.drop_duplicates(["t"]),
        "dd_all" => s.drop_duplicates(all),
        "dd_all_wm" => wm()?.drop_duplicates(all),
        "dd_window_wm" => windowed()?.drop_duplicates(["k", "w"]),
        "dd_upper_case" => s.drop_duplicates(["K"]),
        "dd_twice_named" => s.drop_duplicates(["k", "k"]),
        "distinct_wm" => wm()?.distinct(),
        "ww_key_wm" => wm()?.drop_duplicates_within_watermark(["k"]),
        "ww_all_wm" => wm()?.drop_duplicates_within_watermark(all),
        "ww_key_time_wm" => wm()?.drop_duplicates_within_watermark(["k", "t"]),
        "ww_zero_delay" => {
            (s.with_watermark("t", "0 seconds")?).drop_duplicates_within_watermark(["k"])
        }
        "ww_window_wm" => windowed()?.drop_duplicates_within_watermark(["k"]),
        "dd_empty_list" => s.drop_duplicates_by_nothing(false),
        "ww_empty_list_wm" => wm()?.drop_duplicates_by_nothing(true),
        "dd_then_dd" => wm()?.drop_duplicates(["k", "t"]).drop_duplicates(["t"]),
        _ => return Ok(None),
    }))
}

/// A batch's id and its rows as the golden writes them: text cells, in order.
type Emitted = (u64, Vec<Vec<Option<String>>>);

fn sorted(mut rows: Vec<Vec<Option<String>>>) -> Vec<Vec<Option<String>>> {
    rows.sort_by_key(|row| {
        row.iter()
            .map(|c| c.clone().unwrap_or_default())
            .collect::<Vec<_>>()
    });
    rows
}

fn emitted(batch: &DataFrame, id: u64, window: bool) -> Result<Emitted, KrishivError> {
    let last = if window {
        "concat(CAST(w.start AS STRING), '/', CAST(w.end AS STRING))"
    } else {
        "v"
    };
    let middle = if window { "v" } else { "CAST(t AS STRING)" };
    let text = batch.select_expr(["lower(CAST(k AS STRING))", middle, last])?;
    let mut rows = Vec::new();
    for part in block_on(text.collect())? {
        let columns: Vec<_> = (part.columns().iter())
            .map(|c| arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap())
            .collect();
        for at in 0..part.num_rows() {
            let cell = |c: &ArrayRef| {
                let c = c.as_string::<i32>();
                c.iter().nth(at).flatten().map(str::to_owned)
            };
            rows.push(columns.iter().map(cell).collect());
        }
    }
    Ok((id, sorted(rows)))
}

/// One run: its session, its input and what its batches gave.
struct Run {
    session: Session,
    steps: Arc<Steps>,
    shape: String,
    mode: String,
    told: Arc<Mutex<Vec<Emitted>>>,
}

impl Run {
    fn new(run: &Value) -> Self {
        let steps = Steps::new(run["schema"].is_string());
        let runtime =
            EngineRuntime::builder().stream_source(Arc::new(Recorded(Arc::clone(&steps))));
        let session = (Session::builder().runtime(runtime.build().unwrap()))
            .build()
            .unwrap();
        session
            .conf()
            .set("spark.sql.session.timeZone", "UTC")
            .unwrap();
        for (key, value) in run["conf"].as_object().into_iter().flatten() {
            session.conf().set(key, value.as_str().unwrap()).unwrap();
        }
        Self {
            session,
            steps,
            shape: run["shape"].as_str().unwrap().to_owned(),
            mode: run["mode"].as_str().unwrap_or("append").to_owned(),
            told: Arc::default(),
        }
    }

    async fn start(
        &self,
        trigger: Trigger,
        at: Option<&str>,
    ) -> Result<StreamingQuery, KrishivError> {
        let input = self.session.read_stream().format("recorded").load()?;
        let shape = shaped(&self.shape, &input)?.expect("a shape of this file");
        let (told, window) = (Arc::clone(&self.told), self.shape.contains("window"));
        let writer = (shape
            .write_stream()
            .output_mode(&self.mode)
            .trigger(trigger))
        .foreach_batch(move |batch, id| {
            let rows = emitted(&batch, id, window)?;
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

/// A golden's cell as a cast to a string writes it. The generator wrote a time with Python's `isoformat`, which keeps the
/// zeros at the end of a fraction (`00:01:15.500000`); Spark's cast drops them.
fn cell_text(text: &str) -> String {
    if text.len() > 19 && text.as_bytes()[19] == b'.' {
        text.trim_end_matches('0').to_owned()
    } else {
        text.to_owned()
    }
}

/// The batches Spark ran for a step.
fn expected(step: &Value) -> Vec<Emitted> {
    let row = |r: &Value| {
        let cells = r.as_array().unwrap().iter();
        cells.map(|c| c.as_str().map(cell_text)).collect()
    };
    let batch = |b: &Value| {
        let rows = b["emitted"].as_array().unwrap().iter().map(row).collect();
        (b["batchId"].as_u64().unwrap(), sorted(rows))
    };
    step["batches"]
        .as_array()
        .unwrap()
        .iter()
        .map(batch)
        .collect()
}

/// Every run that has steps and a shape this file builds. The others are named, so none is lost unseen.
fn runs() -> Vec<Value> {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let all = golden["runs"].as_array().unwrap();
    let (runs, rest): (Vec<_>, Vec<_>) = all.iter().cloned().partition(|run| {
        let shape = run["shape"].as_str().unwrap();
        run["observed"]["kind"] == "steps" && !NOT_YET.contains(&shape)
    });
    let rest: Vec<_> = rest.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(
        rest,
        [
            "dd_empty_list-basic",
            "ww_empty_list_wm-basic",
            "dd_then_count-basic",
            "ww_then_count-basic",
            "count_then_dd-basic",
        ]
    );
    assert_eq!(runs.len(), 35);
    runs
}

fn steps(run: &Value) -> impl Iterator<Item = (usize, &Value)> {
    run["observed"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
}

fn input(step: &Value) -> &[Value] {
    let sources = step["input"].as_array().unwrap();
    assert_eq!(sources.len(), 1);
    sources[0].as_array().unwrap()
}

/// One query for the whole run, its rows added while it runs.
#[test]
fn a_running_query_emits_what_spark_emitted() {
    for run in runs() {
        let id = run["id"].as_str().unwrap();
        let replay = Run::new(&run);
        block_on(async {
            let mut query = None;
            for (n, step) in steps(&run) {
                replay.steps.add(input(step));
                if query.is_none() {
                    query = Some(replay.start(Trigger::default(), None).await?);
                }
                query.as_ref().unwrap().process_all_available().await?;
                assert_eq!(replay.take(), expected(step), "{id}, step {n}");
            }
            query.unwrap().stop().await
        })
        .unwrap_or_else(|e: KrishivError| panic!("{id}: {e}"));
    }
}

/// As the golden was recorded: a new query over the same checkpoint for every step, so keys, expiry times and the
/// watermark all come back from the checkpoint.
#[cfg(feature = "streaming-state")]
#[test]
fn a_query_restarted_before_every_step_emits_what_spark_emitted() {
    for run in runs() {
        let id = run["id"].as_str().unwrap();
        let replay = Run::new(&run);
        let dir = tempfile::tempdir().unwrap();
        block_on(async {
            for (n, step) in steps(&run) {
                replay.steps.add(input(step));
                let query = replay
                    .start(Trigger::AvailableNow, dir.path().to_str())
                    .await?;
                query.await_termination().await?;
                assert_eq!(replay.take(), expected(step), "{id}, step {n}");
            }
            Ok(())
        })
        .unwrap_or_else(|e: KrishivError| panic!("{id}: {e:?}"));
    }
}

/// `dropDuplicates([])` and `dropDuplicatesWithinWatermark([])`: the query starts, and ends in its first batch.
#[test]
fn a_deduplication_by_an_empty_list_fails_as_spark_fails() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    for id in ["dd_empty_list-basic", "ww_empty_list_wm-basic"] {
        let run = (golden["runs"].as_array().unwrap().iter())
            .find(|run| run["id"] == id)
            .unwrap();
        let replay = Run::new(run);
        replay.steps.add(run["steps"][0][0].as_array().unwrap());
        let error = block_on(async {
            let query = replay.start(Trigger::default(), None).await.unwrap();
            query.await_termination().await.unwrap_err()
        });
        let seen = &run["observed"];
        assert_eq!(error.error_class().name(), seen["condition"], "{id}");
        assert_eq!(error.sql_state().unwrap(), seen["sqlstate"], "{id}");
        let message = seen["parameters"]["message"].as_str().unwrap();
        let ends = format!("terminated with exception: {message}");
        assert!(error.message().ends_with(&ends), "{id}: {error}");
        assert_eq!(replay.take(), [], "{id}");
    }
}

/// One row dated 2099 moves the watermark past every later row; `krishiv.stream.futureRows.maxAhead` keeps it out.
#[test]
fn a_row_far_in_the_future_does_not_move_the_watermark_past_the_limit() {
    let replay = |conf: Value| {
        let run = serde_json::json!({"shape": "dd_key_time_wm", "conf": conf});
        let replay = Run::new(&run);
        replay.steps.add(&[
            serde_json::json!({"k": "a", "t": "2099-01-01 00:00:00", "v": "far"}),
            serde_json::json!({"k": "b", "t": "2026-01-01 00:01:00", "v": "b1"}),
        ]);
        replay
    };
    let last = |conf: Value| {
        let replay = replay(conf);
        block_on(async {
            let query = replay.start(Trigger::default(), None).await?;
            query.process_all_available().await?;
            let first: Vec<_> = replay.take().into_iter().flat_map(|b| b.1).collect();
            assert_eq!(first.len(), 2);
            let next = serde_json::json!({"k": "c", "t": "2026-01-01 00:01:05", "v": "c1"});
            replay.steps.add(&[next]);
            query.process_all_available().await?;
            query.stop().await?;
            Ok::<_, KrishivError>(replay.take().into_iter().flat_map(|b| b.1).count())
        })
        .unwrap()
    };
    let (ahead, action) = (
        "krishiv.stream.futureRows.maxAhead",
        "krishiv.stream.futureRows.action",
    );
    // As in Spark without the limit: the third row is late.
    assert_eq!(last(serde_json::json!({})), 0);
    assert_eq!(last(serde_json::json!({ahead: "1h"})), 1);

    // No query writes the table the rows would go to.
    let side = replay(serde_json::json!({ahead: "1h", action: "side_output"}));
    let error = block_on(side.start(Trigger::default(), None)).unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    // Without a limit the action has no effect.
    assert_eq!(last(serde_json::json!({action: "side_output"})), 0);
}

/// The three recorded chains with a windowed count: in append mode the count waits for S4. When it runs, move
/// them into `shaped`.
#[test]
fn a_deduplication_and_a_windowed_count_are_refused_in_append_mode() {
    for shape in NOT_YET {
        let golden: Value = serde_json::from_str(GOLDEN).unwrap();
        let runs = golden["runs"].as_array().unwrap();
        let replay = Run::new(runs.iter().find(|r| r["shape"] == shape).unwrap());
        // The source takes its schema from a batch.
        replay.steps.add(&[]);
        let input = replay
            .session
            .read_stream()
            .format("recorded")
            .load()
            .unwrap();
        let wm = input.with_watermark("t", "10 seconds").unwrap();
        let count = |rows: DataFrame| {
            let rows = rows.select_expr(["k", "window(t, '10 seconds') AS window"]);
            rows.unwrap()
        };
        let frame = match shape {
            "dd_then_count" => count(wm.drop_duplicates(["k", "t"]))
                .group_by(["window"])
                .count(),
            "ww_then_count" => count(wm.drop_duplicates_within_watermark(["k"]))
                .group_by(["window"])
                .count(),
            _ => count(wm)
                .group_by(["window", "k"])
                .count()
                .drop_duplicates(["window"]),
        };
        let writer = frame.write_stream().format("noop").output_mode("append");
        let error = block_on(writer.start()).unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{shape}: {error}"
        );
    }
}
