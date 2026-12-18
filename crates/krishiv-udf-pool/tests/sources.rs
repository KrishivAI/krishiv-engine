// SPDX-License-Identifier: Apache-2.0
//! Python data sources on the pool with real workers: `create`, `plan` (with filters) and `read`, what carries
//! over between them, their errors' classes, the read's limit and a cancel.
//!
//! As `tests/relations.rs`: the interpreter comes from `KRISHIV_TEST_UDF_PYTHON`, and without it every test
//! passes with a note, unless `KRISHIV_UDF_POOL_REQUIRED` is set.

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

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array as _, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::SourceFilter;
use krishiv_io::{ColumnPath, ScalarValue};
use krishiv_types::{DataType, StructField, StructType};
use krishiv_udf_pool::{
    Launcher, Owner, Pool, PoolConfig, SessionUdfs, SourceInstance, SourcePayload, SourceRead,
    SourceReadLimits,
};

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
            eprintln!(
                "note: KRISHIV_TEST_UDF_PYTHON is not set; the data source tests did not run"
            );
            None
        }
    }
}

fn udfs(python: &Path) -> (Pool, SessionUdfs) {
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
    let udfs = SessionUdfs::new(
        pool.clone(),
        Owner {
            principal: "alice".to_owned(),
            session: "s1".to_owned(),
            tenant: None,
            capped: true,
        },
    );
    (pool, udfs)
}

/// Spark Connect's `PythonDataSource.command` for `body` (a Python class `S`) registered as `demo`.
fn payload(python: &Path, body: &str) -> SourcePayload {
    let code = format!(
        "import sys\nfrom pyspark import cloudpickle\nfrom pyspark.sql import Row\n\
         from pyspark.sql.datasource import *\nfrom pyspark.sql.types import *\n{body}\n\
         print('%d.%d' % sys.version_info[:2], flush=True)\n\
         sys.stdout.buffer.write(cloudpickle.dumps(S))"
    );
    let out = Command::new(python)
        .args(["-c", &code])
        .output()
        .expect("run the interpreter");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let end = out
        .stdout
        .iter()
        .position(|b| *b == b'\n')
        .expect("version");
    let version = String::from_utf8_lossy(&out.stdout[..end]).into_owned();
    SourcePayload::new("demo", Arc::from(&out.stdout[end + 1..]), version)
}

/// The session's parser, for the one DDL text the tests use.
fn parse(text: &str) -> Result<DataType, KrishivError> {
    assert_eq!(text, "a bigint, s string");
    Ok(DataType::Struct(StructType::new([
        StructField::new("a", DataType::Long, true),
        StructField::new("s", DataType::String, true),
    ])))
}

fn create(
    udfs: &SessionUdfs,
    source: &SourcePayload,
    options: &[(&str, &str)],
) -> Result<SourceInstance, KrishivError> {
    let options: Vec<(String, String)> = options
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    block_on(udfs.source_class(source).create(&options, None, parse))
}

/// Two rows a batch, 1 MiB in all.
const LIMITS: SourceReadLimits = SourceReadLimits {
    max_records_per_batch: 2,
    max_bytes: 1 << 20,
};

fn longs(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

fn read(read: &SourceRead) -> Vec<i64> {
    longs(&block_on(read.read(LIMITS)).expect("read"))
}

/// `[class, rest of the message]` of `e`, for a user error.
fn class(e: &KrishivError) -> (ErrorClass, String) {
    (e.error_class(), e.to_string())
}

#[test]
fn a_source_reads_its_partitions_with_its_options() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = payload(
        &python,
        "class R(DataSourceReader):\n  def __init__(self, n): self.n = n; self.seen = 0\n  \
         def partitions(self):\n    self.n += 100\n    return [InputPartition(i) for i in range(2)]\n  \
         def read(self, p):\n    self.seen += 1\n    \
         for i in range(3): yield (self.n * 10 + p.value, f'{i}')\n    \
         yield Row(s='last', a=self.seen)\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'Demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def reader(self, schema): return R(int(self.options['ROWS']))",
    );
    let instance = create(&udfs, &source, &[("rows", "7")]).expect("create");
    assert_eq!(instance.schema().fields().len(), 2);
    let planned = block_on(instance.plan(&[], false)).expect("plan");
    // The reader is the one `reader()` made, pickled before `partitions()`, and each partition has its own;
    // a Row goes by name.
    let expected = [70, 70, 70, 1, 71, 71, 71, 1];
    assert_eq!(read(&planned), expected);
    assert_eq!(read(&planned), expected, "a second execution");
    let batches = block_on(planned.read(LIMITS)).expect("read");
    assert!(batches.iter().all(|b| b.num_rows() == 2), "{batches:?}");
    assert_eq!(batches[1].column(1).data_type(), &ArrowType::Utf8View);
    // The tuples' strings and the named Row's `s`, per partition.
    let strings: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let column = b.column(1).as_string_view();
            (0..column.len())
                .map(|i| column.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(strings, ["0", "1", "2", "last", "0", "1", "2", "last"]);
}

#[test]
fn filters_are_offered_and_the_kept_ones_named() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = payload(
        &python,
        "class R(DataSourceReader):\n  got = None\n  \
         def pushFilters(self, filters):\n    self.got = [repr(f) for f in filters]\n    \
         for f in filters:\n      if not isinstance(f, EqualTo): yield f\n  \
         def read(self, p): yield (len(self.got or []), '|'.join(self.got or []))\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def reader(self, schema): return R()",
    );
    let instance = create(&udfs, &source, &[]).expect("create");
    let path = || ColumnPath(vec!["a".to_owned()]);
    let filters = [
        SourceFilter::EqualTo(path(), ScalarValue::Int64(5)),
        SourceFilter::EqualTo(path(), ScalarValue::Date32(0)),
        SourceFilter::Not(Box::new(SourceFilter::IsNull(path()))),
        SourceFilter::In(path(), vec![ScalarValue::Float64(0.1), ScalarValue::Null]),
        SourceFilter::EqualNullSafe(
            path(),
            ScalarValue::Decimal128 {
                unscaled: 125,
                precision: 5,
                scale: 2,
            },
        ),
        SourceFilter::LessThan(path(), ScalarValue::TimestampMicros(1)),
    ];
    let planned = block_on(instance.plan(&filters, true)).expect("plan");
    assert_eq!(planned.pushed, [true, true, false, false, false, false]);
    let batches = block_on(planned.read(LIMITS)).expect("read");
    let text = batches[0].column(1).as_string_view().value(0).to_owned();
    for expected in [
        "EqualTo(attribute=('a',), value=5)",
        "datetime.date(1970, 1, 1)",
        "IsNull(attribute=('a',))",
        "[0.1, None]",
        "Decimal('1.25')",
        "datetime.datetime(1970, 1, 1, 0, 0, 0, 1, tzinfo=zoneinfo.ZoneInfo(key='UTC'))",
    ] {
        assert!(text.contains(expected), "{expected} not in {text}");
    }
    // A reader that takes filters is refused while the setting is off, offered any or not.
    let e = block_on(instance.plan(&[], false)).expect_err("pushdown is off");
    let (class, text) = class(&e);
    assert_eq!(class, ErrorClass::PythonDataSourceError);
    assert!(
        text.contains("initialize") && text.contains("DATA_SOURCE_PUSHDOWN_DISABLED"),
        "{text}"
    );
}

#[test]
fn each_step_s_failure_has_spark_s_class_and_the_worker_goes_on() {
    let Some(python) = python() else { return };
    let (pool, udfs) = udfs(&python);
    let source = payload(
        &python,
        "class R(DataSourceReader):\n  def __init__(self, at): self.at = at\n  \
         def partitions(self):\n    if self.at == 'partitions': raise ValueError('no parts')\n    \
         return 5 if self.at == 'type' else []\n  \
         def read(self, p):\n    if self.at == 'list': return [(1, 'a')]\n    return self.rows()\n  \
         def rows(self):\n    yield (1, 'a')\n    if self.at == 'read': raise ValueError('no rows')\n    \
         if self.at == 'width': yield (1,)\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self):\n    if self.options['at'] == 'schema': raise SystemExit('no schema')\n    \
         return 'a bigint, s string'\n  \
         def reader(self, schema):\n    if self.options['at'] == 'reader': raise ValueError('no reader')\n    \
         return None if self.options['at'] == 'none' else R(self.options['at'])",
    );
    let e = create(&udfs, &source, &[("at", "schema")]).expect_err("schema() exits");
    let (c, text) = class(&e);
    assert_eq!(c, ErrorClass::PythonDataSourceError);
    assert!(
        text.contains("Failed to create Python data source instance") && text.contains("no schema"),
        "{text}"
    );
    for (at, step, said) in [
        (
            "reader",
            "initialize Python data source reader",
            "no reader",
        ),
        ("none", "initialize Python data source reader", "NoneType"),
        (
            "partitions",
            "generate Python data source read partitions",
            "no parts",
        ),
        (
            "type",
            "generate Python data source read partitions",
            "'partitions' to return a list",
        ),
    ] {
        let instance = create(&udfs, &source, &[("at", at)]).expect("create");
        let e = block_on(instance.plan(&[], false)).expect_err(at);
        let (c, text) = class(&e);
        assert_eq!(c, ErrorClass::PythonDataSourceError, "{at}");
        assert!(text.contains(step) && text.contains(said), "{at}: {text}");
    }
    for (at, said) in [
        ("read", "no rows"),
        ("width", "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"),
        ("list", "DATA_SOURCE_INVALID_RETURN_TYPE"),
    ] {
        let instance = create(&udfs, &source, &[("at", at)]).expect("create");
        let planned = block_on(instance.plan(&[], false)).expect("plan");
        let e = block_on(planned.read(LIMITS)).expect_err(at);
        let (c, text) = class(&e);
        assert_eq!(c, ErrorClass::PythonException, "{at}");
        assert!(text.contains(said), "{at}: {text}");
    }
    let instance = create(&udfs, &source, &[("at", "")]).expect("create");
    let planned = block_on(instance.plan(&[], false)).expect("plan");
    assert_eq!(read(&planned), [1]);
    assert_eq!(pool.live_workers(), 1, "one worker served every call");
}

#[test]
fn rows_and_batches_of_every_shape_arrive_in_the_engine_s_forms() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = payload(
        &python,
        "import datetime, decimal\nimport pyarrow as pa\n\
         from pyspark.sql.pandas.types import to_arrow_schema\n\
         T = StructType([StructField('d', DecimalType(5, 2)), StructField('b', BinaryType()),\n  \
         StructField('l', ArrayType(StringType())), StructField('m', MapType(StringType(), LongType())),\n  \
         StructField('s', StructType([StructField('x', StringType())])),\n  \
         StructField('t', TimestampType()), StructField('n', TimestampNTZType())])\n\
         U = datetime.timezone.utc\n\
         V = (decimal.Decimal('1.25'), b'xy', ['p', None], {'k': 7}, {'x': 'q'},\n  \
         datetime.datetime(1970, 1, 2, tzinfo=U), datetime.datetime(1970, 1, 3))\n\
         class R(DataSourceReader):\n  def __init__(self, arrow): self.arrow = arrow\n  \
         def read(self, p):\n    if not self.arrow:\n      yield V\n      yield (None,) * 7\n      return\n    \
         s = to_arrow_schema(T, timezone='UTC')\n    \
         for _ in range(2): yield pa.RecordBatch.from_pylist([dict(zip(T.fieldNames(), V))], schema=s)\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return T\n  \
         def reader(self, schema): return R(self.options['arrow'] == 'true')",
    );
    for (arrow, batches_of) in [("false", vec![2]), ("true", vec![1, 1])] {
        let instance = create(&udfs, &source, &[("arrow", arrow)]).expect("create");
        let planned = block_on(instance.plan(&[], false)).expect("plan");
        let batches = block_on(planned.read(LIMITS)).expect("read");
        let rows: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(rows, batches_of, "arrow={arrow}");
        let first = &batches[0];
        assert_eq!(first.schema(), instance.arrow_schema());
        assert_eq!(first.column(0).data_type(), &ArrowType::Decimal128(5, 2));
        assert_eq!(
            first.column(0).as_primitive::<Decimal128Type>().value(0),
            125
        );
        assert_eq!(first.column(1).as_binary_view().value(0), b"xy");
        let list = first.column(2).as_list::<i32>().value(0);
        let list = list.as_string_view();
        assert_eq!((list.value(0), list.is_null(1)), ("p", true));
        let field = first.column(4).as_struct().column(0).as_string_view();
        assert_eq!(field.value(0), "q");
        let day = 86_400_000_000;
        let times = |i: usize| {
            first
                .column(i)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0)
        };
        assert_eq!((times(5), times(6)), (day, 2 * day));
    }
}

#[test]
fn a_read_stops_at_its_limit() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    // Endless: only the limit ends it.
    let source = payload(
        &python,
        "class R(DataSourceReader):\n  def read(self, p):\n    while True: yield (1, 'x' * 1000)\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def reader(self, schema): return R()",
    );
    let instance = create(&udfs, &source, &[]).expect("create");
    let planned = block_on(instance.plan(&[], false)).expect("plan");
    let e = block_on(planned.read(LIMITS)).expect_err("over the limit");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivPythonDataSourceLimit,
        "{e}"
    );
    assert!(e.to_string().contains("1048576"), "{e}");
}

#[test]
fn a_dropped_read_kills_its_worker() {
    let Some(python) = python() else { return };
    let (pool, udfs) = udfs(&python);
    let source = payload(
        &python,
        "import time\nclass R(DataSourceReader):\n  def read(self, p):\n    time.sleep(600)\n    yield (1, 'a')\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def reader(self, schema): return R()",
    );
    let instance = create(&udfs, &source, &[]).expect("create");
    let planned = block_on(instance.plan(&[], false)).expect("plan");
    assert_eq!(pool.snapshot().idle, 1, "the planned source's worker waits");
    // Poll the read until it has taken that worker (it is busy in `time.sleep`, so the idle reaper cannot
    // be what removes it), then drop the future: only the cancel path can end the worker now.
    let mut pending = Box::pin(planned.read(LIMITS));
    let waker = futures::task::noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    let started = std::time::Instant::now();
    while pool.snapshot().idle > 0 {
        assert!(
            pending.as_mut().poll(&mut cx).is_pending(),
            "the read cannot finish: it sleeps"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(60),
            "the read never took the worker"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(pool.live_workers(), 1, "the worker is busy with the read");
    drop(pending);
    let dropped = std::time::Instant::now();
    while pool.live_workers() > 0 && dropped.elapsed() < std::time::Duration::from_secs(60) {
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert_eq!(pool.live_workers(), 0, "the sleeping worker is killed");
}

/// A source whose worker code is hostile: `patch` replaces a step of `krishiv._udf.source` from `hook`.
fn hostile(python: &Path, hook: &str, patch: &str) -> SourcePayload {
    let init = if hook == "__init__" { patch } else { "pass" };
    let reader = if hook == "reader" { patch } else { "pass" };
    payload(
        python,
        &format!(
            "class R(DataSourceReader):\n  def read(self, p):\n    yield (1, 'a')\n\
             class S(DataSource):\n  def __init__(self, options):\n    import os, krishiv._udf.source as s\n    {init}\n  \
             @classmethod\n  def name(cls): return 'demo'\n  \
             def schema(self): return 'a bigint, s string'\n  \
             def reader(self, schema):\n    import os, krishiv._udf.source as s\n    {reader}\n    return R()"
        ),
    )
}

/// The server holds its bounds against a worker that does not: one that sends more than the read's limit, or a
/// length its file does not have.
#[test]
fn a_read_answer_is_checked_by_the_server() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    for (patch, class) in [
        (
            "s.read = lambda planned, request, fd: os.ftruncate(fd, 2 << 20) or (2 << 20)",
            ErrorClass::KrishivPythonDataSourceLimit,
        ),
        (
            "s.read = lambda planned, request, fd: 100",
            ErrorClass::KrishivPythonWorkerExited,
        ),
    ] {
        let source = hostile(&python, "reader", patch);
        let instance = create(&udfs, &source, &[]).expect("create");
        let planned = block_on(instance.plan(&[], false)).expect("plan");
        let e = block_on(planned.read(LIMITS)).expect_err("refused");
        assert_eq!(e.error_class(), class, "{e}");
    }
}

#[test]
fn an_oversized_instance_or_answer_is_the_steps_failure() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = hostile(&python, "__init__", "self.big = b'x' * (17 << 20)");
    let e = create(&udfs, &source, &[]).expect_err("the instance is too large");
    assert_eq!(e.error_class(), ErrorClass::PythonDataSourceError, "{e}");
    assert!(e.to_string().contains("16777216"), "{e}");
    let source = hostile(
        &python,
        "__init__",
        "s.plan = lambda instance, request: ({'pushed': [0] * 600000}, b'')",
    );
    let instance = create(&udfs, &source, &[]).expect("create");
    let e = block_on(instance.plan(&[], false)).expect_err("the JSON is too large");
    assert_eq!(e.error_class(), ErrorClass::PythonDataSourceError, "{e}");
    assert!(e.to_string().contains("1048576"), "{e}");
}
