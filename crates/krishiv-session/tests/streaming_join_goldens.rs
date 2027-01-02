// SPDX-License-Identifier: Apache-2.0
//! Joins of two streams, started through the DataFrame API (feature `streaming-state`): every batch's rows as Spark
//! 4.2.0 emitted them (`tests/spark-golden/streaming/join`), and what a restart with another definition does
//! (`tests/spark-golden/streaming/join-restart`).
#![cfg(feature = "streaming-state")]
#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::panic,
    reason = "test code"
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, RecordBatch, StringViewArray, TimestampMicrosecondArray};
use arrow_schema::{DataType as ArrowType, FieldRef};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_session::stream_sources::{BuiltStreamSource, StreamSourceDeps, StreamSourceFactory};
use krishiv_session::{DataFrame, EngineRuntime, JoinType, Session, Trigger};
use krishiv_stream::sources::memory::MemorySource;
use krishiv_types::stream::SourceId;
use krishiv_types::{DataType, StructField, StructType};
use serde_json::{Value, json};

const JOINS: &str = include_str!("../../../tests/spark-golden/streaming/join/spark-4.2.0.json");
const RESTARTS: &str =
    include_str!("../../../tests/spark-golden/streaming/join-restart/spark-4.2.0.json");

/// The runs' chains: an operator with state above a join is refused.
const CHAINS: [&str; 3] = [
    "chain-join-agg",
    "chain-join-join",
    "chain-join-join-one-time",
];

const UNSUPPORTED: &str = "KRISHIV_UNSUPPORTED_FEATURE";

/// One input: the columns `<side>k`, `<side>t`, `<side>v` and the rows of the steps so far.
#[derive(Debug)]
struct Input {
    side: &'static str,
    batches: Mutex<Vec<RecordBatch>>,
    /// The source of the query that runs, which gets every later step's rows too.
    running: Mutex<Option<Arc<MemorySource>>>,
}

impl Input {
    fn new(side: &'static str) -> Arc<Self> {
        let input = Self {
            side,
            batches: Mutex::default(),
            running: Mutex::default(),
        };
        Arc::new(input)
    }

    fn names(&self) -> [String; 3] {
        ["k", "t", "v"].map(|c| format!("{}{c}", self.side))
    }

    fn batch(&self, rows: &[Value]) -> RecordBatch {
        let [key, time, value] = self.names();
        let text = |name: &str| -> ArrayRef {
            let cells = rows.iter().map(|r| r[name].as_str());
            Arc::new(cells.collect::<StringViewArray>())
        };
        let micros = |v: &Value| {
            let nanos = arrow_cast::parse::string_to_timestamp_nanos(v.as_str()?);
            Some(nanos.unwrap() / 1_000)
        };
        let times = rows.iter().map(|r| micros(&r[&time]));
        let times = times
            .collect::<TimestampMicrosecondArray>()
            .with_timezone("UTC");
        RecordBatch::try_from_iter_with_nullable([
            (key.as_str(), text(&key), true),
            (time.as_str(), Arc::new(times) as ArrayRef, true),
            (value.as_str(), text(&value), true),
        ])
        .unwrap()
    }

    /// Adds a step's rows; the generator writes no file for a side without any.
    fn add(&self, rows: &Value) {
        let rows = rows.as_array().unwrap();
        if !rows.is_empty() {
            let batch = self.batch(rows);
            if let Some(source) = &*self.running.lock().unwrap() {
                source.add(batch.clone()).unwrap();
            }
            self.batches.lock().unwrap().push(batch);
        }
    }
}

#[derive(Debug)]
struct Recorded(Arc<Input>);

impl StreamSourceFactory for Recorded {
    fn name(&self) -> &str {
        self.0.side
    }

    fn schema(
        &self,
        _options: &BTreeMap<String, OptionValue>,
        _user_schema: Option<&StructType>,
    ) -> Result<StructType, KrishivError> {
        let [key, time, value] = self.0.names();
        Ok(StructType::new([
            StructField::new(key, DataType::String, true),
            StructField::new(time, DataType::Timestamp, true),
            StructField::new(value, DataType::String, true),
        ]))
    }

    fn build(
        &self,
        id: SourceId,
        _options: &BTreeMap<String, OptionValue>,
        _deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        let source = Arc::new(MemorySource::new(id, self.0.batch(&[]).schema()));
        for batch in self.0.batches.lock().unwrap().iter() {
            source.add(batch.clone())?;
        }
        *self.0.running.lock().unwrap() = Some(Arc::clone(&source));
        Ok(BuiltStreamSource::new(source, "Recorded"))
    }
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

fn emitted(batch: &DataFrame, id: u64) -> Result<Emitted, KrishivError> {
    let schema = block_on(batch.schema())?;
    let cell = |f: &FieldRef| match (f.data_type(), f.name()) {
        (ArrowType::Struct(_), name) => {
            format!("concat(CAST({name}.start AS STRING), '/', CAST({name}.end AS STRING))")
        }
        (_, name) => format!("CAST({name} AS STRING)"),
    };
    let text = batch.select_expr(schema.fields().iter().map(cell))?;
    let mut rows = Vec::new();
    for part in block_on(text.collect())? {
        let columns: Vec<_> = (part.columns().iter())
            .map(|c| arrow_cast::cast(c, &ArrowType::Utf8).unwrap())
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

fn join_type(name: &str) -> JoinType {
    match name {
        "inner" => JoinType::Inner,
        "left_outer" => JoinType::LeftOuter,
        "right_outer" => JoinType::RightOuter,
        "full_outer" => JoinType::FullOuter,
        "left_semi" => JoinType::LeftSemi,
        "left_anti" => JoinType::LeftAnti,
        other => panic!("no join type is written down for {other}"),
    }
}

/// One case: its session, its two inputs and what its batches gave.
struct Replay {
    session: Session,
    inputs: [Arc<Input>; 2],
    told: Arc<Mutex<Vec<Emitted>>>,
    checkpoint: tempfile::TempDir,
}

impl Replay {
    fn new(conf: &Value) -> Self {
        let inputs = [Input::new("l"), Input::new("r")];
        let runtime = inputs
            .iter()
            .fold(EngineRuntime::builder(), |built, input| {
                built.stream_source(Arc::new(Recorded(Arc::clone(input))))
            });
        let session = (Session::builder().runtime(runtime.build().unwrap()))
            .build()
            .unwrap();
        session
            .conf()
            .set("spark.sql.session.timeZone", "UTC")
            .unwrap();
        for (key, value) in conf.as_object().into_iter().flatten() {
            session.conf().set(key, value.as_str().unwrap()).unwrap();
        }
        Self {
            session,
            inputs,
            told: Arc::default(),
            checkpoint: tempfile::tempdir().unwrap(),
        }
    }

    /// The generators' `sides`, `make_join` and `build`; `on` is the condition in SQL.
    fn joined(&self, definition: &Value, on: &str) -> Result<DataFrame, KrishivError> {
        let flag = |name: &str| definition[name].as_bool().unwrap_or(false);
        let windowed = definition["cond"] == "window_key";
        let declared = definition["wm"].as_str().unwrap_or("both");
        let side = |side: &str, long: &str| {
            let mut frame = self.session.read_stream().format(side).load()?;
            if declared == "both" || declared == long {
                frame = frame.with_watermark(&format!("{side}t"), "10 seconds")?;
            }
            if windowed {
                let window = format!("window({side}t, '10 seconds') AS {side}w");
                frame = frame.select_expr([format!("{side}k"), format!("{side}v"), window])?;
            }
            Ok::<_, KrishivError>(frame)
        };
        let (mut left, right) = (side("l", "left")?, side("r", "right")?);
        if flag("add_column") {
            left = left.select_expr(["lk", "lt", "lv", "1 AS extra"])?;
        }
        if flag("drop_column") {
            left = left.select_expr(["lk", "lt"])?;
        }
        let how = join_type(definition["how"].as_str().unwrap());
        let on = self.session.expr(on)?;
        Ok(if flag("swap") {
            right.join(&left, on, how)
        } else {
            left.join(&right, on, how)
        })
    }

    /// The generator's `build` of a run: its join, or a chain with one.
    fn query(&self, definition: &Value, on: &str) -> Result<DataFrame, KrishivError> {
        let shape = definition["shape"].as_str().unwrap_or_default();
        if !shape.starts_with("chain_join") {
            return self.joined(definition, on);
        }
        let below = self.joined(&json!({"how": "inner", "cond": "interval_between"}), on)?;
        if shape == "chain_join_agg" {
            let window = self.session.expr("window(lt, '10 seconds')")?;
            return Ok(below.group_by([window]).count());
        }
        let below = match shape {
            "chain_join_join_one_time" => below.drop(["rt"]),
            _ => below,
        };
        let third = self.session.read_stream().format("r").load()?;
        let third = third.with_watermark("rt", "10 seconds")?;
        let third = third.select_expr(["rk AS tk", "rt AS tt", "rv AS tv"])?;
        let on = "lk = tk AND tt BETWEEN lt - INTERVAL 5 SECONDS AND lt + INTERVAL 5 SECONDS";
        Ok(below.join(&third, self.session.expr(on)?, JoinType::Inner))
    }

    /// Gives every row so far once more. Spark's file source knows its files by path, so an input that takes the
    /// other one's place in the query is read from its start; the offset of the source here is a count.
    fn read_again(&self) {
        for input in &self.inputs {
            let mut batches = input.batches.lock().unwrap();
            let again = batches.clone();
            batches.extend(again);
        }
    }

    /// Adds the step's rows and runs `definition` over everything new, from the same checkpoint, as the goldens were
    /// recorded.
    fn step(
        &self,
        input: &Value,
        definition: &Value,
        on: &str,
    ) -> Result<Vec<Emitted>, KrishivError> {
        for (side, rows) in self.inputs.iter().zip(input.as_array().unwrap()) {
            side.add(rows);
        }
        self.told.lock().unwrap().clear();
        let told = Arc::clone(&self.told);
        let writer = (self.query(definition, on)?.write_stream())
            .output_mode("append")
            .trigger(Trigger::AvailableNow)
            .option(
                "checkpointLocation",
                self.checkpoint.path().to_str().unwrap(),
            )
            .foreach_batch(move |batch, id| {
                let rows = emitted(&batch, id)?;
                told.lock().unwrap().push(rows);
                Ok(())
            });
        block_on(async { writer.start().await?.await_termination().await })?;
        Ok(std::mem::take(&mut self.told.lock().unwrap()))
    }
}

/// The error class with which Spark stopped a step; a query's failure wraps the one of its cause.
fn spark_class(step: &Value) -> Option<&str> {
    let cause = step["error"]["parameters"]["message"].as_str()?;
    Some(cause.strip_prefix('[')?.split_once(']')?.0)
}

/// A golden's cell as a cast to a string writes it. The generator wrote a time with Python's `isoformat`, which keeps the
/// zeros at the end of a fraction; Spark's cast drops them.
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
    let batches = step["batches"].as_array().unwrap();
    batches.iter().map(batch).collect()
}

fn golden(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

/// Every recorded run, each step a new query over the same checkpoint: rows, matches, the watermark and the times at
/// which state goes all come back from the checkpoint.
#[test]
fn a_join_restarted_before_every_step_emits_what_spark_emitted() {
    let golden = golden(JOINS);
    let mut counts = [0; 3];
    for run in golden["runs"].as_array().unwrap() {
        let id = run["id"].as_str().unwrap();
        let chain = CHAINS.contains(&id);
        let cond = if chain {
            "interval_between"
        } else {
            run["cond"].as_str().unwrap()
        };
        let on = golden["conditions"][cond].as_str().unwrap();
        let replay = Replay::new(&run["conf"]);
        let observed = &run["observed"];
        if observed["kind"] == "error" {
            let error = replay.step(&run["steps"][0], run, on).expect_err(id);
            let spark = observed["message"].as_str().unwrap();
            if chain {
                // Spark's query starts and then fails; here it does not start, with an error of our own.
                assert_eq!(error.error_class().name(), UNSUPPORTED, "{id}: {error}");
                let why = [
                    "More than one event time column",
                    "more than one event time column",
                ];
                assert!(
                    spark.contains(why[0]) && error.message().contains(why[1]),
                    "{id}: {error}"
                );
            } else {
                assert!(spark.contains(error.message()), "{id}: {error}");
            }
            counts[0] += 1;
            continue;
        }
        for (n, step) in observed["steps"].as_array().unwrap().iter().enumerate() {
            let got = replay.step(&step["input"], run, on);
            if chain {
                let error = got.expect_err(id);
                assert_eq!(error.error_class().name(), UNSUPPORTED, "{id}: {error}");
                counts[1] += 1;
                break;
            }
            let got = got.unwrap_or_else(|e| panic!("{id}, step {n}: {e}"));
            assert_eq!(got, expected(step), "{id}, step {n}");
        }
        counts[2] += usize::from(!chain);
    }
    // Refused by both, refused only here, and equal.
    assert_eq!(counts, [6, 2, 81]);
}

/// The input of the restart cases: the `STEPS` of their generator, which the golden file does not repeat.
fn restart_steps() -> [Value; 5] {
    let row = |side: &str, key: &str, second: u32, value: &str| {
        let time = format!("2026-01-01 00:{:02}:{:02}", second / 60, second % 60);
        json!({format!("{side}k"): key, format!("{side}t"): time, format!("{side}v"): value})
    };
    let l = |key, second, value| row("l", key, second, value);
    let r = |key, second, value| row("r", key, second, value);
    [
        json!([
            [l("pair", 15, "x"), l("nol", 16, "x")],
            [r("pair", 15, "x"), r("nor", 17, "x")]
        ]),
        json!([
            [l("later", 24, "x"), l("wide", 24, "x"), l("vkey", 24, "k")],
            [r("x", 24, "z")]
        ]),
        json!([
            [l("nor", 18, "x"), l("new", 26, "x")],
            [
                r("later", 24, "x"),
                r("wide", 40, "x"),
                r("other", 24, "k"),
                r("pair", 16, "x"),
                r("new", 26, "x")
            ]
        ]),
        json!([[l("far", 300, "x")], [r("far", 300, "x")]]),
        json!([[l("end", 500, "x")], [r("end", 500, "x")]]),
    ]
}

/// Two steps with one definition, then three with another over the same checkpoint. Where Spark goes on, the rows are
/// Spark's; where Spark stops, so does the query here, at the same step.
#[test]
fn a_join_restarted_with_another_definition_does_what_spark_did() {
    let (joins, restarts) = (golden(JOINS), golden(RESTARTS));
    // The conditions only the restart cases have, as in their generator's `CONDS`.
    let more = BTreeMap::from([
        (
            "interval_wider",
            "lk = rk AND lt BETWEEN rt - INTERVAL 60 SECONDS AND rt + INTERVAL 60 SECONDS",
        ),
        (
            "interval_narrower",
            "lk = rk AND lt BETWEEN rt - INTERVAL 1 SECONDS AND rt + INTERVAL 1 SECONDS",
        ),
        (
            "interval_residual",
            "lk = rk AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS AND lv <> rv",
        ),
        (
            "interval_other_key",
            "lv = rv AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS",
        ),
        (
            "interval_two_keys",
            "lk = rk AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS AND lv = rv",
        ),
        (
            "interval_long_key",
            "CAST(lk AS LONG) = CAST(rk AS LONG) AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS",
        ),
    ]);
    let inputs = restart_steps();
    let mut wrong = Vec::new();
    let mut refused = 0;
    let cases = restarts["cases"].as_array().unwrap();
    for case in cases {
        let id = case["id"].as_str().unwrap();
        let observed = &case["observed"];
        let replay = Replay::new(&Value::Null);
        let mut swapped = false;
        for (n, step) in observed["steps"].as_array().unwrap().iter().enumerate() {
            let definition = &observed[step["definition"].as_str().unwrap()];
            let cond = definition["cond"].as_str().unwrap();
            let on = more
                .get(cond)
                .copied()
                .or_else(|| joins["conditions"][cond].as_str())
                .unwrap();
            let swap = definition["swap"].as_bool().unwrap_or(false);
            if swap != swapped {
                replay.read_again();
                swapped = swap;
            }
            match replay.step(&inputs[n], definition, on) {
                Err(error) if step.get("error").is_some() => {
                    // The one step that fails for its rows does so in the generator's own sink.
                    let spark = spark_class(step).filter(|c| c.starts_with("STATE_STORE_"));
                    let ours = error.error_class().name();
                    if spark.is_some_and(|spark| spark != ours) {
                        wrong.push(format!("{id}, step {n}: Spark {spark:?}, here: {error}"));
                    }
                }
                // Time bounds on both ends keep the rows in another layout than the checkpoint has: refused, not converted.
                Err(error) if id == "cond-inner-equi_only-to-interval" => {
                    // The query's own failure names its cause in its text only.
                    let bounds = "restarting a stream join with other time bounds";
                    if !error.message().contains(bounds) || n != 2 {
                        wrong.push(format!("{id}, step {n}: {error}"));
                    }
                    refused += 1;
                    break;
                }
                Err(error) => {
                    wrong.push(format!("{id}, step {n}: Spark goes on, here: {error}"));
                    break;
                }
                Ok(got) if step.get("error").is_some() => {
                    wrong.push(format!("{id}, step {n}: Spark stops, here: {got:?}"));
                }
                Ok(got) if got != expected(step) => {
                    wrong.push(format!(
                        "{id}, step {n}: Spark {:?}, here {got:?}",
                        expected(step)
                    ));
                }
                _ => {}
            }
        }
    }
    assert_eq!((cases.len(), refused), (36, 1));
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// One query over a stream and a directory of files, which gains a file and then has one rewritten (rule 22 of the
/// goldens' README): the list of files is the one the query started with, their content is the current one.
#[test]
fn a_stream_joined_with_files_reads_them_again_when_they_change() {
    let golden = golden(JOINS);
    let steps = golden["static_refresh"]["steps"].as_array().unwrap();
    let replay = Replay::new(&Value::Null);
    let table = tempfile::tempdir().unwrap();
    let write = |file: &str, key: &str, value: &str| {
        let row = json!({"rk": key, "rt": "2026-01-01 00:00:15", "rv": value});
        let new = table.path().join("_new");
        std::fs::write(&new, format!("{row}\n")).unwrap();
        std::fs::rename(&new, table.path().join(file)).unwrap();
    };
    let left = |rows: &[(&str, u32)]| {
        let row = |(key, second): &(&str, u32)| json!({"lk": key, "lt": format!("2026-01-01 00:00:{second:02}"), "lv": "x"});
        replay.inputs[0].add(&rows.iter().map(row).collect());
    };
    write("part-0.json", "a", "v1");
    left(&[("a", 1), ("b", 2)]);

    let stream = replay.session.read_stream().format("l").load().unwrap();
    let files = (replay.session.read())
        .schema_ddl("rk STRING, rt TIMESTAMP, rv STRING")
        .unwrap()
        .json([table.path().to_str().unwrap()]);
    let on = replay.session.expr("lk = rk").unwrap();
    let told = Arc::clone(&replay.told);
    let writer = (stream.join(&files, on, JoinType::LeftOuter).write_stream())
        .option(
            "checkpointLocation",
            replay.checkpoint.path().to_str().unwrap(),
        )
        .foreach_batch(move |batch, id| {
            let rows = emitted(&batch, id)?;
            told.lock().unwrap().push(rows);
            Ok(())
        });
    let query = block_on(writer.start()).unwrap();
    assert_eq!(steps.len(), 3);
    for (n, step) in steps.iter().enumerate() {
        match n {
            0 => {}
            1 => {
                write("part-1.json", "b", "v1");
                left(&[("a", 3), ("b", 4)]);
            }
            _ => {
                write("part-0.json", "a", "v2");
                left(&[("a", 5)]);
            }
        }
        block_on(query.process_all_available()).unwrap();
        let got = std::mem::take(&mut *replay.told.lock().unwrap());
        assert_eq!(got, expected(step), "step {n}");
    }
    block_on(query.stop()).unwrap();
}
