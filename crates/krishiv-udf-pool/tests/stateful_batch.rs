// SPDX-License-Identifier: Apache-2.0
//! `transformWithState` of a batch query through the pool with real workers, against the recorded run of Spark 4.2
//! (`tests/spark-golden/streaming/stateful-python`, case `tws-batch-query`).
//!
//! As `tests/stateful.rs`: the interpreter comes from `KRISHIV_TEST_UDF_PYTHON`, with a client of Spark 4.1 or later.
#![cfg(target_os = "linux")]
#![expect(
    clippy::print_stderr,
    clippy::expect_used,
    reason = "the skip note when no interpreter is configured; test helpers sit outside #[test] fns"
)]

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::TaskContext;
use krishiv_exec::python_eval::UdfRuntime;
use krishiv_exec::python_relation::{Frame, RelationCallSpec, RunnerConf, StatefulCall};
use krishiv_memory::MemoryPool;
use krishiv_plan::analyzer::OutputMode;
use krishiv_plan::function::PythonEvalType;
use krishiv_plan::{StatefulKind, TimeMode};
use krishiv_types::{DataType, StructField, StructType};
use krishiv_udf_pool::{Launcher, Owner, Pool, PoolConfig, PythonPayload, SessionUdfs};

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

fn python() -> Option<PathBuf> {
    match std::env::var_os("KRISHIV_TEST_UDF_PYTHON") {
        Some(p) => Some(PathBuf::from(p)),
        None => {
            assert!(
                std::env::var_os("KRISHIV_UDF_POOL_REQUIRED").is_none(),
                "KRISHIV_UDF_POOL_REQUIRED is set but KRISHIV_TEST_UDF_PYTHON is not"
            );
            eprintln!("note: KRISHIV_TEST_UDF_PYTHON is not set; the stateful tests did not run");
            None
        }
    }
}

/// The interpreter, when its PySpark has `transformWithState` over Connect.
fn python_with_processors() -> Option<PathBuf> {
    let python = python()?;
    let found = Command::new(&python)
        .args([
            "-c",
            "import pyspark; assert tuple(map(int, pyspark.__version__.split('.')[:2])) >= (4, 1)",
        ])
        .output()
        .expect("run the interpreter")
        .status
        .success();
    if !found {
        eprintln!(
            "note: this PySpark has no transformWithState over Connect; the test did not run"
        );
    }
    found.then_some(python)
}

fn pool_of(python: &Path, max_per_session: usize) -> Pool {
    let mut config = PoolConfig::default();
    config.max_per_session = max_per_session;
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

fn udfs(pool: &Pool) -> SessionUdfs {
    SessionUdfs::new(
        pool.clone(),
        Owner {
            principal: "alice".to_owned(),
            session: "s1".to_owned(),
            tenant: None,
            capped: true,
        },
    )
}

/// The generator's `Logged` processor, whose data handler also runs `data` and whose `initial` logs its rows. Keys print
/// as tuples, as the generator's `plain` does: a timer's key is a `Row`.
fn payload(python: &Path, data: &str, mode: &str, initial: bool) -> PythonPayload {
    let (function, eval_type) = if initial {
        ("transformWithStateWithInitStateUDF", 212)
    } else {
        ("transformWithStateUDF", 211)
    };
    let code = format!(
        "import sys\nimport pandas as pd\nfrom pyspark import cloudpickle\nfrom pyspark.sql.types import *\n\
         from pyspark.sql.streaming.stateful_processor import StatefulProcessor\n\
         from pyspark.sql.streaming.stateful_processor_util import TransformWithStateInPandasUdfUtils\n\
         def frame(lines):\n    return pd.DataFrame({{'log': pd.Series(list(lines), dtype='object')}})\n\
         class P(StatefulProcessor):\n\
         \x20   def init(self, handle):\n\
         \x20       self.h = handle\n\
         \x20       self.state = handle.getValueState('s', 'n LONG')\n\
         \x20   def handleInitialState(self, key, rows, times):\n\
         \x20       self.state.update((int(rows['v'].sum()),))\n\
         \x20   def handleInputRows(self, key, rows, times):\n\
         \x20       values = sorted(v for pdf in rows for v in pdf['v'].tolist())\n\
         \x20       out = [f'data {{tuple(key)}} {{values}} wm={{times.getCurrentWatermarkInMs()}}']\n\
         \x20       {data}\n\
         \x20       yield frame(out)\n\
         \x20   def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):\n\
         \x20       at = expiredTimerInfo.getExpiryTimeInMs()\n\
         \x20       yield frame([f'timer {{tuple(key)}} {{at}} wm={{timerValues.getCurrentWatermarkInMs()}}'])\n\
         \x20   def close(self):\n\x20       pass\n\
         f = TransformWithStateInPandasUdfUtils(P(), '{mode}').{function}\n\
         sys.stderr.write('%d.%d' % sys.version_info[:2])\n\
         sys.stdout.buffer.write(cloudpickle.dumps((f, StructType().add('log', 'string'))))"
    );
    let out = Command::new(python)
        .args(["-W", "ignore", "-c", &code])
        .output()
        .expect("run the interpreter");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{stderr}");
    PythonPayload {
        command: Arc::from(out.stdout),
        eval_type,
        python_ver: stderr,
    }
}

/// Rows of the key `k` before the columns `k` and `v` of the user's rows, as the planner lays them out.
fn rows(rows: &[(&str, i64)]) -> RecordBatch {
    let key: ArrayRef = Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.0)));
    let value: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1)));
    let field = |name: &str, t: ArrowType| Field::new(name, t, true);
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            field("k", ArrowType::Utf8View),
            field("k", ArrowType::Utf8View),
            field("v", ArrowType::Int64),
        ])),
        vec![Arc::clone(&key), key, value],
    )
    .expect("rows")
}

/// The initial rows and the input rows of one group.
type GroupRows<'a> = (&'a [(&'a str, i64)], &'a [(&'a str, i64)]);

/// The log of one task over `groups` (each with its initial rows, when the call has an initial state).
async fn run(
    udfs: &SessionUdfs,
    payload: PythonPayload,
    mode: TimeMode,
    groups: &[GroupRows<'_>],
    context: Arc<TaskContext>,
) -> Result<Vec<String>, KrishivError> {
    let workers = Arc::clone(context.query().python_pool());
    run_charged(udfs, payload, mode, groups, context, &workers).await
}

/// [`run`], with the worker's memory charged to `workers`.
async fn run_charged(
    udfs: &SessionUdfs,
    payload: PythonPayload,
    mode: TimeMode,
    groups: &[GroupRows<'_>],
    context: Arc<TaskContext>,
    workers: &Arc<dyn MemoryPool>,
) -> Result<Vec<String>, KrishivError> {
    let initial = payload.eval_type == 212;
    udfs.register("p", 1, payload);
    let sides = if initial { 2 } else { 1 };
    let spec = RelationCallSpec {
        name: "p".to_owned(),
        version: 1,
        eval_type: if initial {
            PythonEvalType::TransformWithStatePandasInitState
        } else {
            PythonEvalType::TransformWithStatePandas
        },
        thread_safe: true,
        input_types: vec![vec![DataType::String, DataType::String, DataType::Long]; sides],
        input_names: vec![["k", "k", "v"].map(str::to_owned).to_vec(); sides],
        key_count: 1,
        arity: 2,
        output_names: vec!["log".to_owned()],
        output_types: vec![DataType::String],
        output_arrow: Arc::new(Schema::new(vec![Field::new(
            "log",
            ArrowType::Utf8View,
            true,
        )])),
        conf: RunnerConf {
            max_records_per_batch: 10_000,
            ..RunnerConf::default()
        },
        udtf: None,
        stateful: Some(StatefulCall {
            kind: StatefulKind::TransformWithState(mode),
            event_time_ttl: false,
            output_mode: OutputMode::Update,
        }),
    };
    let prepared = udfs.prepare_relation(&spec)?;
    let task = prepared.open_in(workers, None, Some(&|| Arc::clone(&context)))?;
    let send = async {
        for (first, data) in groups {
            if initial {
                let batch = rows(first);
                task.send(Frame::Batch { side: 0, batch }).await?;
            }
            let batch = rows(data);
            let side = u8::from(initial);
            task.send(Frame::Batch { side, batch }).await?;
            task.send(Frame::EndGroup).await?;
        }
        task.send(Frame::End).await
    };
    let receive = async {
        let mut out = Vec::new();
        while let Some(batch) = task.next().await? {
            let log = batch.column(0).as_string_view();
            out.extend(log.iter().map(|l| l.unwrap_or("NULL").to_owned()));
        }
        Ok::<_, KrishivError>(out)
    };
    // As the relation sink: an error of either side ends both.
    let ((), out) = futures::future::try_join(send, receive).await?;
    Ok(out)
}

fn session(pool: &Pool) -> SessionUdfs {
    udfs(pool).with_schema_parser(Arc::new(|ddl: &str| {
        assert_eq!(ddl, "n LONG");
        Ok(StructType::new([StructField::new(
            "n",
            DataType::Long,
            true,
        )]))
    }))
}

fn context() -> Arc<TaskContext> {
    krishiv_exec::testing::standalone_task_context().expect("context")
}

/// The generator's rows: `("a", 1), ("b", 2), ("a", 3)`, grouped.
const GROUPS: &[GroupRows<'static>] = &[(&[], &[("a", 1), ("a", 3)]), (&[], &[("b", 2)])];

/// The lines of the golden case for the time mode `mode`.
fn golden(mode: &str) -> Vec<String> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/spark-golden/streaming/stateful-python/spark-4.2.0.json");
    let text = std::fs::read_to_string(path).expect("the golden file");
    let all: serde_json::Value = serde_json::from_str(&text).expect("JSON");
    let cases = all["cases"].as_array().or(all.as_array()).expect("cases");
    let case = cases
        .iter()
        .find(|c| c["id"] == "tws-batch-query")
        .expect("the case");
    let lines = case["observed"][mode].as_array().expect("lines");
    lines
        .iter()
        .map(|l| l.as_str().expect("a line").to_owned())
        .collect()
}

/// The lines by handler and key: Spark's order of the keys is its state store's.
fn by_key(lines: Vec<String>) -> Vec<Vec<String>> {
    let mut groups: Vec<Vec<String>> = Vec::new();
    for line in lines {
        match groups.last_mut() {
            Some(group) if !line.starts_with("data") && !line.starts_with("timer") => {
                group.push(line);
            }
            _ => groups.push(vec![line]),
        }
    }
    groups.sort();
    groups
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_query_gives_what_spark_gives() {
    let Some(python) = python_with_processors() else {
        return;
    };
    let pool = pool_of(&python, 1);
    let udfs = session(&pool);
    for (name, mode, timers) in [
        ("None", TimeMode::None, "[]"),
        ("ProcessingTime", TimeMode::ProcessingTime, "[1, 5000]"),
    ] {
        let data = format!(
            "out.append(f'exists={{self.state.exists()}}'); \
             out.extend(f'register={{self.h.registerTimer(at)}}' for at in {timers})"
        );
        let call = payload(&python, &data, name, false);
        let got = run(&udfs, call, mode, GROUPS, context()).await.expect(name);
        let timer = got.iter().position(|l| l.starts_with("timer"));
        let data = got.iter().rposition(|l| l.starts_with("data"));
        assert!(timer.is_none() || timer > data, "timers fire last: {got:?}");
        assert_eq!(by_key(got), by_key(golden(name)), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_initial_state_comes_before_the_rows() {
    let Some(python) = python_with_processors() else {
        return;
    };
    let pool = pool_of(&python, 1);
    let call = payload(
        &python,
        "out.append(f'state={self.state.get()}')",
        "None",
        true,
    );
    // `a` has both, `b` only rows and `c` only an initial state.
    let groups: &[GroupRows<'_>] = &[
        (&[("a", 10), ("a", 20)], &[("a", 1)]),
        (&[], &[("b", 2)]),
        (&[("c", 5)], &[]),
    ];
    let got = run(&session(&pool), call, TimeMode::None, groups, context())
        .await
        .expect("run");
    assert_eq!(
        by_key(got),
        [
            ["data ('a',) [1] wm=-1", "state=(30,)"],
            ["data ('b',) [2] wm=-1", "state=None"],
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_of_the_processor_is_the_users() {
    let Some(python) = python_with_processors() else {
        return;
    };
    let pool = pool_of(&python, 1);
    let udfs = session(&pool);
    let call = payload(&python, "raise ValueError('boom')", "None", false);
    let failed = run(&udfs, call, TimeMode::None, GROUPS, context()).await;
    let error = failed.expect_err("the processor raises");
    assert_eq!(error.error_class(), ErrorClass::PythonException, "{error}");
    assert!(error.to_string().contains("ValueError: boom"), "{error}");
    // The one worker slot is free again.
    let call = payload(&python, "pass", "None", false);
    let got = run(&udfs, call, TimeMode::None, GROUPS, context()).await;
    assert_eq!(got.expect("run").len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_that_do_not_fit_the_memory_fail_the_query() {
    let Some(python) = python_with_processors() else {
        return;
    };
    let pool = pool_of(&python, 1);
    let call = payload(&python, "pass", "None", false);
    let many: Vec<(&str, i64)> = (0..200_000).map(|n| ("a", n)).collect();
    let context = krishiv_exec::testing::limited_task_context(1 << 20).expect("context");
    // The worker alone takes more than the limit, so it is charged elsewhere: the rows are what does not fit.
    let elsewhere = self::context();
    let failed = run_charged(
        &session(&pool),
        call,
        TimeMode::None,
        &[(&[], &many)],
        context,
        elsewhere.query().python_pool(),
    )
    .await;
    let error = failed.expect_err("1 MiB is too little");
    assert_eq!(
        error.error_class(),
        ErrorClass::UnableToAcquireMemory,
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_worker_is_charged_to_the_query_only_while_it_runs() {
    let Some(python) = python_with_processors() else {
        return;
    };
    const MIB: usize = 1 << 20;
    let pool = pool_of(&python, 1);
    let udfs = session(&pool);
    let call = payload(
        &python,
        "import time; held = b'x' * (300 << 20); time.sleep(1.5)",
        "None",
        false,
    );
    let context = context();
    let workers = Arc::clone(context.query().python_pool());
    let groups: &[GroupRows<'_>] = &[(&[], &[("a", 1)])];
    let call = run(&udfs, call, TimeMode::None, groups, context);
    tokio::pin!(call);
    let mut most = 0;
    let got = loop {
        tokio::select! {
            got = &mut call => break got,
            () = tokio::time::sleep(Duration::from_millis(20)) => most = most.max(workers.reserved()),
        }
    };
    assert_eq!(got.expect("run").len(), 1);
    assert!(most >= 300 * MIB, "{most}");
    assert_eq!(workers.reserved(), 0);
}
