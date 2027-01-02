// SPDX-License-Identifier: Apache-2.0
//! The stateful streaming kinds through the pool with real workers (G19): a [`StatefulOperator`] over the in-memory
//! state backend runs PySpark's own `transformWithState` and `applyInPandasWithState` code, epoch after epoch.
//!
//! As `tests/pool.rs`: the interpreter comes from `KRISHIV_TEST_UDF_PYTHON`, and without it every test passes after a
//! note unless `KRISHIV_UDF_POOL_REQUIRED` is set. The `transformWithState` tests need a client of Spark 4.1 or later
//! and pass after a note with an older one.
#![cfg(target_os = "linux")]
#![expect(
    clippy::print_stderr,
    clippy::expect_used,
    reason = "the skip note when no interpreter is configured; test helpers sit outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::LocalState;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::python_relation::RunnerConf;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_plan::analyzer::OutputMode;
use krishiv_state::{MemoryBackend, StateOperatorId};
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::operator::{EmitStep, EmitTrigger, StreamStateOp};
use krishiv_stream::state_layout::OperatorLayout;
use krishiv_stream::stateful::{
    GroupStateTimeout, ProcessorKind, ProcessorSpec, StatefulOperator, StatefulOperatorSpec,
    TimeMode,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};
use krishiv_types::{DataType, StructField, StructType};
use krishiv_udf_pool::{
    Launcher, Owner, Pool, PoolConfig, PythonPayload, SessionUdfs, StatefulCallSpec,
};

/// The layout of an operator with one key of type `key`.
fn layout(key: DataType) -> OperatorLayout {
    let name = StatefulOperator::state_name(&[key]).expect("a state name");
    OperatorLayout::assign([name.as_str()], &BTreeMap::new(), &mut 0).expect("a slot")
}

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

/// Spark's `command` for the function `f` that `body` defines, returning rows of `k STRING, n LONG`.
fn command(python: &Path, body: &str, eval_type: i32) -> PythonPayload {
    let code = format!(
        "import sys\nfrom pyspark import cloudpickle\nfrom pyspark.sql.types import *\n{body}\n\
         out = StructType().add('k', 'string').add('n', 'long')\n\
         sys.stderr.write('%d.%d' % sys.version_info[:2])\n\
         sys.stdout.buffer.write(cloudpickle.dumps((f, out)))"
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

/// `body` with the `transformWithState` function of its processor class `P`, over rows (eval type 213).
fn processor(python: &Path, body: &str) -> PythonPayload {
    let code = format!(
        "from pyspark.sql import Row\n\
         from pyspark.sql.streaming.stateful_processor import StatefulProcessor\n\
         from pyspark.sql.streaming.stateful_processor_util import TransformWithStateInPandasUdfUtils\n\
         {body}\n\
         f = TransformWithStateInPandasUdfUtils(P(), 'ProcessingTime').transformWithStateUDF"
    );
    command(python, &code, 213)
}

fn schema(value: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Utf8View, true),
        Field::new(value, ArrowType::Int64, true),
    ]))
}

fn struct_of(name: &str, t: DataType) -> StructType {
    StructType::new([StructField::new(name, t, true)])
}

type Rows = Vec<(Option<String>, i64)>;

/// One task of a stateful operator over `(k STRING, v LONG)` that returns `(k STRING, n LONG)`.
struct Task {
    operator: StatefulOperator,
    local: LocalState,
    epoch: u64,
}

impl Task {
    async fn new(udfs: &SessionUdfs, payload: PythonPayload, kind: ProcessorKind) -> Self {
        Self::open(udfs, payload, kind).await.expect("task")
    }

    async fn open(
        udfs: &SessionUdfs,
        payload: PythonPayload,
        kind: ProcessorKind,
    ) -> Result<Self, KrishivError> {
        let eval_type = payload.eval_type;
        udfs.register("f".to_owned(), 1, payload);
        let groups = matches!(kind, ProcessorKind::GroupState(_));
        let callers = udfs
            .stateful_callers(StatefulCallSpec {
                name: "f".to_owned(),
                version: 1,
                eval_type,
                key: struct_of("k", DataType::String),
                state: groups.then(|| struct_of("n", DataType::Long)),
                leading_keys: 0,
                watermark_present: false,
                conf: RunnerConf {
                    // Two rows a frame, so a key's rows cross frames.
                    max_records_per_batch: 2,
                    max_bytes_per_batch: 1 << 20,
                    settings: BTreeMap::new(),
                },
                parse: Arc::new(|text| {
                    assert_eq!(text, "n LONG");
                    Ok(struct_of("n", DataType::Long))
                }),
            })
            .expect("callers");
        let operator = StatefulOperator::new(StatefulOperatorSpec {
            operator: StateOperatorId(3),
            layout: layout(DataType::String),
            processor: ProcessorSpec {
                kind,
                event_time_ttl: false,
                output_mode: OutputMode::Update,
                key_fields: vec![Field::new("k", ArrowType::Utf8View, true)].into(),
                input_schema: schema("v"),
                output_schema: schema("n"),
                initial_state_schema: None,
            },
            key_ordinals: vec![0],
            key_types: vec![DataType::String],
            initial_state_key_ordinals: vec![],
            event_time: None,
            backend: Arc::new(MemoryBackend::new()),
            restore: None,
            callers,
            max_rows_per_call: 1_000,
        })
        .expect("operator");
        let context = StreamTaskContext {
            query: QueryId(7),
            task: TaskId {
                fragment: 0,
                partition: 0,
            },
            generation: 0,
            writer: krishiv_stream::WriterId([1; 16]),
            conf: Arc::new(BTreeMap::new()),
            key_groups: 0..KEY_GROUPS,
            released: krishiv_stream::ReleasedThrough::default(),
            exec: krishiv_exec::testing::standalone_task_context().expect("context"),
        };
        let mut local = operator.local_state(&context).await?;
        // The start of the first epoch takes the worker and runs `init`.
        operator.emit(&epoch_start(0, 0), &mut local).await?;
        Ok(Self {
            operator,
            local,
            epoch: 0,
        })
    }

    /// One epoch at `now_ms` over `rows`; its output, sorted.
    async fn epoch(
        &mut self,
        now_ms: i64,
        rows: &[(Option<&str>, i64)],
    ) -> Result<Rows, KrishivError> {
        let epoch = EpochId(self.epoch);
        self.epoch += 1;
        self.operator
            .emit(&epoch_start(epoch.0, now_ms), &mut self.local)
            .await?;
        if !rows.is_empty() {
            self.operator
                .process(0, &Batch::new(input(rows)), &mut self.local)?;
        }
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch,
            kind: BarrierKind::Checkpoint,
        });
        let mut out = Rows::new();
        loop {
            match self.operator.emit(&barrier, &mut self.local).await? {
                EmitStep::Batch(batch) => {
                    let batch = batch.data();
                    let keys = batch.column(0).as_string_view();
                    let values = batch.column(1).as_primitive::<Int64Type>();
                    out.extend(
                        keys.iter()
                            .zip(values.values())
                            .map(|(k, n)| (k.map(str::to_owned), *n)),
                    );
                }
                EmitStep::Done(_) => break,
                EmitStep::Continue | EmitStep::NeedMemory { .. } => {}
            }
        }
        out.sort();
        Ok(out)
    }
}

fn epoch_start(epoch: u64, now_ms: i64) -> EmitTrigger {
    EmitTrigger::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: now_ms * 1_000,
        watermark: WatermarkView {
            for_late_events_us: i64::MIN,
            for_eviction_us: i64::MIN,
        },
    }))
}

/// `rows` as the operator's input batch.
fn input(rows: &[(Option<&str>, i64)]) -> RecordBatch {
    let keys: StringViewArray = rows.iter().map(|(k, _)| *k).collect();
    let values: Int64Array = rows.iter().map(|(_, v)| Some(*v)).collect();
    RecordBatch::try_new(schema("v"), vec![Arc::new(keys), Arc::new(values)]).expect("input")
}

fn row(key: &str, n: i64) -> (Option<String>, i64) {
    (Some(key.to_owned()), n)
}

const TOTAL: &str = "
class P(StatefulProcessor):
    def init(self, handle):
        self.handle = handle
        self.total = handle.getValueState('total', 'n LONG')
    def handleInputRows(self, key, rows, timerValues):
        n = (self.total.get()[0] if self.total.exists() else 0) + sum(r.v for r in rows)
        if n < 0:
            raise ValueError('negative total')
        self.total.update((n,))
        if n == 100:
            self.handle.registerTimer(timerValues.getCurrentProcessingTimeInMs() + 500)
        yield Row(k=key[0], n=n)
    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
        self.total.clear()
        yield Row(k=key[0], n=-expiredTimerInfo.getExpiryTimeInMs())
    def close(self):
        pass
";

const PROCESSING_TIME: ProcessorKind = ProcessorKind::TransformWithState(TimeMode::ProcessingTime);

#[tokio::test(flavor = "multi_thread")]
async fn a_processor_keeps_state_and_timers_over_epochs() {
    let Some(python) = python_with_processors() else {
        return;
    };
    let udfs = udfs(&pool_of(&python, 4));
    let mut task = Task::new(&udfs, processor(&python, TOTAL), PROCESSING_TIME).await;
    let rows = [
        (Some("a"), 1),
        (Some("b"), 100),
        (Some("a"), 2),
        (None, 7),
        (Some("a"), 3),
    ];
    let out = task.epoch(1_000, &rows).await.unwrap();
    assert_eq!(out, [(None, 7), row("a", 6), row("b", 100)]);
    // Not due yet.
    let out = task.epoch(1_499, &[(Some("a"), 4)]).await.unwrap();
    assert_eq!(out, [row("a", 10)]);
    // The timer's time is inclusive, and it runs without input.
    let out = task.epoch(1_500, &[]).await.unwrap();
    assert_eq!(out, [row("b", -1_500)]);
    let out = task.epoch(9_000, &[(Some("b"), 1)]).await.unwrap();
    assert_eq!(out, [row("b", 1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_processor_error_is_the_users() {
    let Some(python) = python_with_processors() else {
        return;
    };
    let udfs = udfs(&pool_of(&python, 4));
    let mut task = Task::new(&udfs, processor(&python, TOTAL), PROCESSING_TIME).await;
    let error = task.epoch(1_000, &[(Some("a"), -1)]).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::PythonException, "{error}");
    assert!(error.to_string().contains("negative total"), "{error}");
}

/// Updates the state with a value of two fields, then, for even input, with a right one.
const WRONG_UPDATE: &str = "
class P(StatefulProcessor):
    def init(self, handle):
        self.total = handle.getValueState('total', 'n LONG')
    def handleInputRows(self, key, rows, timerValues):
        n = sum(r.v for r in rows)
        try:
            self.total.update((n, n))
        except Exception as e:
            if n % 2 or 'STRUCT_ARRAY_LENGTH_MISMATCH' not in str(e):
                raise
        self.total.update((n,))
        yield Row(k=key[0], n=self.total.get()[0])
    def close(self):
        pass
";

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_state_request_raises_in_the_processor() {
    let Some(python) = python_with_processors() else {
        return;
    };
    let udfs = udfs(&pool_of(&python, 4));
    let payload = || processor(&python, WRONG_UPDATE);
    // The processor catches it, and its state still works.
    let mut task = Task::new(&udfs, payload(), PROCESSING_TIME).await;
    let out = task.epoch(1_000, &[(Some("a"), 4)]).await.unwrap();
    assert_eq!(out, [row("a", 4)]);
    // It does not catch this one.
    let error = task.epoch(2_000, &[(Some("a"), 5)]).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::PythonException, "{error}");
    let text = error.to_string();
    assert!(text.contains("STRUCT_ARRAY_LENGTH_MISMATCH"), "{text}");
}

const GROUPS: &str = "
def f(key, frames, state):
    import pandas as pd
    if state.hasTimedOut:
        state.remove()
        yield pd.DataFrame({'k': [key[0]], 'n': [-1]})
        return
    n = (state.get[0] if state.exists else 0) + sum(int(p['v'].sum()) for p in frames)
    state.update((n,))
    state.setTimeoutDuration(500)
    yield pd.DataFrame({'k': [key[0]], 'n': [n]})
";

#[tokio::test(flavor = "multi_thread")]
async fn group_states_are_kept_and_time_out() {
    let Some(python) = python() else { return };
    let udfs = udfs(&pool_of(&python, 4));
    let kind = ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime);
    let mut task = Task::new(&udfs, command(&python, GROUPS, 208), kind).await;
    let rows = [
        (Some("a"), 1),
        (Some("b"), 5),
        (Some("a"), 2),
        (Some("a"), 3),
    ];
    let out = task.epoch(1_000, &rows).await.unwrap();
    assert_eq!(out, [row("a", 6), row("b", 5)]);
    // A timeout is strict: b, set for 1,500, stays at 1,500. The rows of a move its own.
    let out = task.epoch(1_500, &[(Some("a"), 4)]).await.unwrap();
    assert_eq!(out, [row("a", 10)]);
    let out = task.epoch(1_501, &[]).await.unwrap();
    assert_eq!(out, [row("b", -1)]);
    let out = task.epoch(1_600, &[(Some("b"), 1)]).await.unwrap();
    assert_eq!(out, [row("b", 1)]);
}

/// Every task keeps its worker, so one that finds none free fails at once instead of waiting for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_without_a_free_worker_fails_at_once() {
    let Some(python) = python() else { return };
    let pool = pool_of(&python, 2);
    let udfs = udfs(&pool);
    let kind = ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime);
    let payload = command(&python, GROUPS, 208);
    let mut first = Task::new(&udfs, payload.clone(), kind).await;
    first.epoch(1_000, &[(Some("a"), 1)]).await.unwrap();
    // One of the session's two workers stays for its scalar calls.
    let error = Task::open(&udfs, payload, kind)
        .await
        .err()
        .expect("no free worker");
    assert!(error.to_string().contains("stateful"), "{error}");
    // The first is not disturbed.
    let out = first.epoch(1_100, &[(Some("a"), 1)]).await.unwrap();
    assert_eq!(out, [row("a", 2)]);
}

/// A `foreach` function of a query that keeps the session's only worker for its state.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreach_beside_a_stateful_task_runs_or_is_refused() {
    const FOREACH: &str = "
def f(partition, rows):
    assert [r.v for r in rows] == [1, 2]
    return iter(())
";
    let Some(python) = python() else { return };
    let kind = ProcessorKind::GroupState(GroupStateTimeout::ProcessingTime);
    for max_per_session in [1, 2] {
        let udfs = udfs(&pool_of(&python, max_per_session));
        let mut task = Task::new(&udfs, command(&python, GROUPS, 208), kind).await;
        task.epoch(1_000, &[(Some("a"), 1)]).await.unwrap();
        let payload = command(&python, FOREACH, 0);
        let foreach = udfs.foreach_function(payload.command, &payload.python_ver);
        let rows = input(&[(Some("a"), 1), (Some("b"), 2)]);
        let rows = rows.project(&[1]).unwrap();
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(foreach.run(vec![rows], 0)));
        let result = result
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("foreach ends while the stateful task is open");
        if max_per_session == 1 {
            let error = result.unwrap_err();
            assert_eq!(
                error.error_class(),
                ErrorClass::KrishivPythonWorkerLimit,
                "{error}"
            );
            assert!(error.to_string().contains("foreach"), "{error}");
        } else {
            result.unwrap();
        }
        // The stateful task is not disturbed.
        let out = task.epoch(1_100, &[(Some("a"), 1)]).await.unwrap();
        assert_eq!(out, [row("a", 2)]);
    }
}
