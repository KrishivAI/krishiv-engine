// SPDX-License-Identifier: Apache-2.0
//! `transformWithState` and `applyInPandasWithState` over a stream, started through the DataFrame API on pool workers:
//! every batch's rows as Spark 4.2.0 emitted them (`tests/spark-golden/streaming/stateful-python`).
//!
//! The user code is the generator's own: `stateful_cases.py` runs its cases without Spark and records their queries.
//! The interpreter comes from `KRISHIV_TEST_UDF_PYTHON`, with a client of Spark 4.1 or later. Cases that go on from
//! a checkpoint need the feature `streaming-state`.
#![cfg(all(target_os = "linux", feature = "streaming"))]
#![expect(
    clippy::print_stderr,
    clippy::expect_used,
    reason = "the skip note when no interpreter is configured; test helpers sit outside #[test] fns"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_exec::python_eval::UdfRuntime;
use krishiv_plan::function::PythonEvalType;
use krishiv_session::{DataFrame, EngineRuntime, PythonUdfDef, Session, Trigger};
use krishiv_types::{DataType, StructField, StructType};
use krishiv_udf_pool::{Launcher, Owner, Pool, PoolConfig, PythonPayload, SessionUdfs};
use serde_json::{Value, json};

#[path = "stateful_goldens/recorded.rs"]
mod recorded;

use recorded::{Files, Recorded, batch};

const GOLDEN: &str =
    include_str!("../../../tests/spark-golden/streaming/stateful-python/spark-4.2.0.json");

/// A query without an end is given so long to run its batches.
const LIMIT: Duration = Duration::from_secs(60);

/// The child entry: run as the trampoline when started with `--` and spec arguments.
#[test]
fn worker_child() {
    let args: Vec<OsString> = std::env::args_os().collect();
    let Some(split) = args.iter().position(|a| a == "--") else {
        return;
    };
    let spec: Vec<OsString> = args.get(split + 1..).unwrap_or_default().to_vec();
    if spec.is_empty() {
        return;
    }
    let code = krishiv_udf_sandbox::trampoline_main(spec);
    let failed = code == ExitCode::from(krishiv_udf_sandbox::EXIT_SANDBOX_FAILED);
    std::process::exit(if failed { 125 } else { 1 });
}

/// The interpreter, when its PySpark has `transformWithState` over Connect.
fn python() -> Option<PathBuf> {
    let Some(python) = std::env::var_os("KRISHIV_TEST_UDF_PYTHON") else {
        assert!(
            std::env::var_os("KRISHIV_UDF_POOL_REQUIRED").is_none(),
            "KRISHIV_UDF_POOL_REQUIRED is set but KRISHIV_TEST_UDF_PYTHON is not"
        );
        eprintln!("note: KRISHIV_TEST_UDF_PYTHON is not set; the stateful goldens did not run");
        return None;
    };
    let check =
        "import pyspark; assert tuple(map(int, pyspark.__version__.split('.')[:2])) >= (4, 1)";
    let found = (Command::new(&python).args(["-c", check]).output())
        .expect("run the interpreter")
        .status
        .success();
    if !found {
        eprintln!("note: this PySpark has no transformWithState over Connect; no golden ran");
    }
    found.then(|| PathBuf::from(python))
}

/// The queries of every case, their files under `out`.
fn recorded(python: &Path, out: &Path) -> Value {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let ran = Command::new(python)
        .args(["-W", "ignore"])
        .arg(here.join("tests/stateful_cases.py"))
        .arg(here.join("../../tests/scripts"))
        .arg(out)
        .output()
        .expect("run the interpreter");
    let said = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{said}");
    let text = std::fs::read_to_string(out.join("cases.json")).expect("cases");
    serde_json::from_str(&text).expect("json")
}

/// A session whose Python code runs on `pool`.
struct Replay {
    session: Session,
    udfs: Arc<SessionUdfs>,
    files: Arc<Files>,
    python: String,
}

impl Replay {
    fn new(pool: &Pool, python: &str) -> Self {
        let files = Arc::new(Files::default());
        let runtime = EngineRuntime::builder()
            .stream_source(Arc::new(Recorded(Arc::clone(&files))))
            .build()
            .expect("runtime");
        let session = (Session::builder().runtime(runtime))
            .build()
            .expect("session");
        for (key, value) in [
            ("spark.sql.session.timeZone", "UTC"),
            ("spark.sql.shuffle.partitions", "1"),
        ] {
            session.conf().set(key, value).expect("set conf");
        }
        let owner = Owner {
            principal: "alice".to_owned(),
            session: "s1".to_owned(),
            tenant: None,
            capped: true,
        };
        let udfs = Arc::new(
            SessionUdfs::new(pool.clone(), owner).with_schema_parser(Arc::new(|ddl: &str| {
                krishiv_session::pipeline_graph::parse_schema(ddl, &Default::default())
            })),
        );
        session.set_python_udf_runtime(Arc::clone(&udfs) as Arc<dyn UdfRuntime>);
        Self {
            session,
            udfs,
            files,
            python: python.to_owned(),
        }
    }

    /// The query's rows of `(k, v)`, from the recorded files or rows.
    async fn input(&self, query: &Value) -> Result<DataFrame, KrishivError> {
        if let Some(rows) = query["rows"].as_array() {
            return self.rows(rows, "v").await;
        }
        let files = query["files"].as_array().expect("files").iter();
        *self.files.0.lock().expect("the files") = files
            .map(|file| batch(Path::new(file.as_str().expect("a path"))))
            .collect();
        // No recorded query has these: they change a query between two starts.
        let key = query["key"].as_str().unwrap_or("k");
        let value = query["value"].as_str().unwrap_or("v");
        let read = (self.session.read_stream().format("recorded"))
            .load()?
            .select_expr([key, "timestamp_millis(t) AS ts", value])?;
        match query["watermark"].as_str() {
            Some(delay) => read.with_watermark("ts", delay),
            None => Ok(read),
        }
    }

    async fn rows(&self, rows: &[Value], column: &str) -> Result<DataFrame, KrishivError> {
        let rows: Vec<String> = (rows.iter())
            .map(|r| format!("('{}', {}L)", r[0].as_str().expect("a key"), r[1]))
            .collect();
        let text = format!("SELECT * FROM VALUES {} AS t(k, {column})", rows.join(", "));
        self.session.sql(&text).await
    }

    /// The stateful operator of the recorded query over its input.
    async fn frame(&self, query: &Value) -> Result<DataFrame, KrishivError> {
        let input = self.input(query).await?;
        let grouped = input.group_by([input.col("k")]);
        let code = query["eval_type"].as_i64().expect("an eval type");
        let code = i32::try_from(code).expect("an eval type");
        let def = PythonUdfDef {
            name: "p".to_owned(),
            eval_type: PythonEvalType::from_code(code).expect("an eval type"),
            return_type: DataType::Struct(StructType::new([StructField::new(
                "log",
                DataType::String,
                true,
            )])),
            deterministic: true,
            thread_safe: true,
        };
        let version = self.session.register_python_udf(def.clone()).version;
        let command = std::fs::read(query["command"].as_str().expect("a path")).expect("command");
        self.udfs.register(
            "p",
            version,
            PythonPayload {
                command: Arc::from(command),
                eval_type: code,
                python_ver: self.python.clone(),
            },
        );
        let mode = query["operator_mode"].as_str().expect("a mode");
        if let Some(timeout) = query["timeout"].as_str() {
            let state = DataType::Struct(StructType::new([StructField::new(
                "n",
                DataType::Long,
                true,
            )]));
            return grouped.apply_in_pandas_with_state(&def, version, &state, mode, timeout);
        }
        let initial = match query["initial"].as_array() {
            None => None,
            Some(rows) => {
                let rows = self.rows(rows, "n").await?;
                Some(rows.group_by([rows.col("k")]))
            }
        };
        let time = query["time_mode"].as_str().expect("a time mode");
        grouped.transform_with_state_in_python(&def, version, mode, time, initial.as_ref())
    }

    /// Runs the recorded query as the generator's `run` or `collect` does.
    async fn run(&self, query: &Value, at: Option<&str>) -> Value {
        if query.get("rows").is_some_and(|r| !r.is_null()) {
            let rows = async { log(&self.frame(query).await?).await }.await;
            return rows.map_or_else(|e| failure(&e), |rows| json!(rows));
        }
        // Refused where the operator is built, before there is a query.
        let frame = match self.frame(query).await {
            Ok(frame) => frame,
            Err(e) => return failure(&e),
        };
        let limit = query["batches"].as_u64();
        let limit = limit.map(|n| usize::try_from(n).expect("a count of batches"));
        let calls: Arc<Mutex<Vec<Value>>> = Arc::default();
        let told = Arc::clone(&calls);
        let ran: Result<(), KrishivError> = async {
            let mut writer = (frame.write_stream())
                .output_mode(query["mode"].as_str().expect("a mode"))
                .trigger(Trigger::AvailableNow)
                .foreach_batch(move |batch, id| {
                    let rows = block_on(log(&batch))?;
                    let mut told = told.lock().expect("the calls");
                    if limit.is_none_or(|n| told.len() < n) {
                        told.push(json!({"batchId": id, "log": rows}));
                    }
                    Ok(())
                });
            if let Some(at) = at {
                writer = writer.option("checkpointLocation", at);
            }
            let query = writer.start().await?;
            let enough = async {
                while limit.is_none_or(|n| calls.lock().expect("the calls").len() < n) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            let ended = tokio::select! {
                ended = query.await_termination() => ended,
                () = enough => Ok(()),
                () = tokio::time::sleep(LIMIT) => panic!("the query still runs"),
            };
            query.stop().await?;
            ended.map(|_| ())
        }
        .await;
        let mut out = json!({"calls": *calls.lock().expect("the calls")});
        if let Err(e) = ran {
            out["error"] = failure(&e);
        }
        out
    }
}

async fn log(rows: &DataFrame) -> Result<Vec<String>, KrishivError> {
    let mut lines = Vec::new();
    for batch in rows.collect().await? {
        let column = arrow_cast::cast(batch.column(0), &arrow_schema::DataType::Utf8View)
            .expect("a text column");
        let column = column.as_string_view();
        lines.extend(column.iter().map(|l| l.unwrap_or("NULL").to_owned()));
    }
    Ok(lines)
}

fn failure(e: &KrishivError) -> Value {
    json!({"condition": e.error_class().name(), "text": e.to_string()})
}

/// `observed` with the results of the queries in their places.
fn filled(observed: &Value, results: &[Value]) -> Value {
    match observed {
        Value::Object(map) => match map.get("$run").and_then(Value::as_u64) {
            Some(at) => results[usize::try_from(at).expect("a place")].clone(),
            None => (map.iter())
                .map(|(k, v)| (k.clone(), filled(v, results)))
                .collect(),
        },
        Value::Array(items) => items.iter().map(|v| filled(v, results)).collect(),
        other => other.clone(),
    }
}

/// The log of a batch with the groups that timed out in the order of their first lines: Spark takes them in the order
/// of its state store's hash map.
fn in_order(log: &[Value]) -> Vec<Value> {
    let starts = |line: &Value, what: &str| line.as_str().is_some_and(|l| l.starts_with(what));
    let first = (log.iter()).position(|line| starts(line, "timeout ("));
    let (data, late) = log.split_at(first.unwrap_or(log.len()));
    let mut groups: Vec<&[Value]> = late
        .chunk_by(|_, next| !starts(next, "timeout ("))
        .collect();
    groups.sort_by_key(|group| group[0].as_str().map(str::to_owned));
    [data]
        .into_iter()
        .chain(groups)
        .flatten()
        .cloned()
        .collect()
}

/// Where `got` is not what Spark gave. Of an error, the condition and the exceptions the user's code raised count.
fn differences(at: &str, got: &Value, want: &Value, out: &mut Vec<String>) {
    match (got, want) {
        // Spark's `listTimers` without a time mode never answers. Here it lists nothing.
        (Value::Object(got), Value::Object(want)) if want.contains_key("hangs") => {
            if got.contains_key("error")
                || got.get("calls").is_none_or(|c| c[0]["log"][2] != "data=[]")
            {
                out.push(format!("{at}: {got:?}"));
            }
        }
        (Value::Object(got), Value::Object(want)) if want.contains_key("condition") => {
            let condition = got.get("condition").unwrap_or(&Value::Null);
            // PySpark's own argument checks have no condition: here any error will do.
            let same = match &want["condition"] {
                Value::Null => !condition.is_null(),
                wanted => condition == wanted,
            };
            if !same {
                let text = got.get("text").unwrap_or(&Value::Null);
                out.push(format!(
                    "{at}: {condition} for {}: {text}",
                    want["condition"]
                ));
            }
            let text = got.get("text").and_then(Value::as_str).unwrap_or("");
            // `STREAM_FAILED` wraps the error that stopped the query. The recorded run read its results in
            // `foreachBatch`, whose own class around an error of the state operator this run does not have.
            let message = want.get("message").and_then(Value::as_str).unwrap_or("");
            let inner = message
                .split_once("terminated with exception: ")
                .and_then(|(_, inner)| inner.strip_prefix('[')?.split_once(']'))
                .map(|(class, _)| class);
            let inner = inner.filter(|class| *class != "FOREACH_BATCH_USER_FUNCTION_ERROR");
            if let Some(class) = inner.filter(|class| !text.contains(class)) {
                out.push(format!("{at}: no {class} in: {text}"));
            }
            for raised in want
                .get("raised")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let raised = raised.as_str().expect("an exception");
                // The JVM's exceptions have other names here; their messages are the same.
                let raised = ["PythonException: ", "IllegalArgumentException: "]
                    .iter()
                    .find_map(|class| raised.strip_prefix(class))
                    .unwrap_or(raised);
                if !text.contains(raised) {
                    out.push(format!("{at}: no `{raised}` in: {text}"));
                }
            }
        }
        (Value::Object(got), Value::Object(want)) => {
            let keys: BTreeSet<_> = got.keys().chain(want.keys()).collect();
            for key in keys {
                let side = |of: &serde_json::Map<String, Value>| {
                    of.get(key).cloned().unwrap_or(Value::Null)
                };
                differences(&format!("{at}/{key}"), &side(got), &side(want), out);
            }
        }
        (Value::Array(got), Value::Array(want)) if got.len() == want.len() => {
            let (got, want) = (in_order(got), in_order(want));
            for (n, (got, want)) in got.iter().zip(&want).enumerate() {
                differences(&format!("{at}/{n}"), got, want, out);
            }
        }
        _ if got == want => {}
        _ => out.push(format!("{at}:\n   got {got}\n  want {want}")),
    }
}

fn pool(python: &Path) -> Pool {
    let mut config = PoolConfig::default();
    config.executables = vec![python.display().to_string()];
    config.launcher = Launcher {
        program: std::env::current_exe().expect("test binary"),
        args: ["worker_child", "--exact", "--nocapture", "--"]
            .map(OsString::from)
            .to_vec(),
    };
    let pool = Pool::new(config).expect("pool");
    assert!(pool.refusal().is_none(), "{:?}", pool.refusal());
    pool
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stateful_python_over_a_stream_gives_what_spark_gave() {
    let Some(python) = python() else { return };
    let dir = tempfile::tempdir().expect("a folder");
    let recorded = recorded(&python, dir.path());
    let golden: Value = serde_json::from_str(GOLDEN).expect("golden");
    let wanted: BTreeMap<&str, &Value> = (golden["cases"].as_array().expect("cases").iter())
        .map(|c| (c["id"].as_str().expect("an id"), &c["observed"]))
        .collect();

    let pool = pool(&python);
    let only = std::env::var("KRISHIV_TEST_CASE").ok();
    let mut differ = Vec::new();
    for case in recorded["cases"].as_array().expect("cases") {
        let id = case["id"].as_str().expect("an id");
        if only.as_deref().is_some_and(|only| only != id) {
            continue;
        }
        let queries = case["queries"].as_array().expect("queries");
        let checkpoints: Vec<_> = queries
            .iter()
            .filter_map(|q| q["checkpoint"].as_str())
            .collect();
        let restarts = checkpoints.iter().collect::<BTreeSet<_>>().len() < checkpoints.len();
        let durable = cfg!(feature = "streaming-state");
        if restarts && !durable {
            continue;
        }
        let replay = Replay::new(&pool, recorded["python"].as_str().expect("a version"));
        let mut results = Vec::new();
        for query in queries {
            let at = query["checkpoint"].as_str().filter(|_| durable);
            results.push(replay.run(query, at).await);
        }
        replay.udfs.release();
        let got = filled(&case["observed"], &results);
        differences(id, &got, wanted[id], &mut differ);
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// What the values are computed from may change between two starts, as in Spark: the query goes on with its state,
/// unless `krishiv.stream.restore.onDefinitionChange` is `error`. Another type of the key is refused.
#[cfg(feature = "streaming-state")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_takes_other_values_and_refuses_another_key_type() {
    let Some(python) = python() else { return };
    let dir = tempfile::tempdir().expect("a folder");
    let recorded = recorded(&python, dir.path());
    let pool = pool(&python);
    let case = (recorded["cases"].as_array().expect("cases").iter())
        .find(|case| case["id"] == "tws-restart-keeps-state")
        .expect("the case");
    let (first, second) = (&case["queries"][0], &case["queries"][1]);
    let at = first["checkpoint"].as_str();
    assert!(at.is_some() && at == second["checkpoint"].as_str());
    let replay = Replay::new(&pool, recorded["python"].as_str().expect("a version"));

    let ran = replay.run(first, at).await;
    assert_eq!(ran["error"], Value::Null);
    assert_eq!(
        ran["calls"][0]["log"],
        json!(["data ('a',) [1] wm=0", "get=None timers=[]"])
    );

    let mut other_key = second.clone();
    other_key["key"] = json!("length(k) AS k");
    let refused = replay.run(&other_key, at).await;
    let text = refused["error"]["text"].as_str().unwrap_or_default();
    assert!(
        text.contains("STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE"),
        "{refused}"
    );

    let mut other_values = second.clone();
    other_values["value"] = json!("v * 100 AS v");
    let on_change = |does: &str| {
        let key = "krishiv.stream.restore.onDefinitionChange";
        replay.session.conf().set(key, does).expect("set conf");
    };
    on_change("error");
    let refused = replay.run(&other_values, at).await;
    let text = refused["error"]["text"].as_str().unwrap_or_default();
    assert!(
        text.contains("STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA"),
        "{refused}"
    );
    on_change("spark");
    let ran = replay.run(&other_values, at).await;
    assert_eq!(ran["error"], Value::Null);
    // The row is this start's, the value and the timer are the first one's.
    assert_eq!(
        ran["calls"][0]["log"],
        json!(["data ('a',) [200] wm=1000", "get=(1,) timers=[50001]"])
    );
    replay.udfs.release();
}
