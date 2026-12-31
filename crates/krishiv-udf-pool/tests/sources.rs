// SPDX-License-Identifier: Apache-2.0
//! Python data sources on the pool with real workers: `create`, `plan` (with filters) and `read`, what carries
//! over between them, their errors' classes, partitions read in parallel, a stalled read that gives way and a cancel.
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
use arrow_array::{Array as _, ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use futures::{StreamExt as _, TryStreamExt as _};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::SourceFilter;
use krishiv_io::{ColumnPath, ScalarValue};
use krishiv_types::{DataType, StructField, StructType};
use krishiv_udf_pool::{
    Launcher, Owner, PartitionRead, Pool, PoolConfig, PythonStream, SessionUdfs, SourceInstance,
    SourcePayload, SourceRead, SourceReadLimits, StreamTrigger, StreamWriteRows,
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
    udfs_with(python, PoolConfig::default())
}

fn udfs_with(python: &Path, mut config: PoolConfig) -> (Pool, SessionUdfs) {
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
fn limits() -> SourceReadLimits {
    SourceReadLimits {
        max_records_per_batch: 2,
        spill_dir: std::env::temp_dir(),
        max_spill_bytes: 1 << 20,
    }
}

/// Every partition of `read`, in turn.
fn batches(read: &SourceRead) -> Result<Vec<RecordBatch>, KrishivError> {
    let mut all = Vec::new();
    for partition in 0..read.count() {
        all.extend(block_on(
            read.open(partition, limits())?.try_collect::<Vec<_>>(),
        )?);
    }
    Ok(all)
}

fn longs(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

fn read(read: &SourceRead) -> Vec<i64> {
    longs(&batches(read).expect("read"))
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
    let batches = batches(&planned).expect("read");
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
    // An ended stream stays ended and says so.
    let mut stream = planned.open(0, limits()).expect("open");
    assert!(format!("{stream:?}").contains("ended: false"));
    while let Some(batch) = block_on(stream.next()) {
        batch.expect("batch");
    }
    assert!(block_on(stream.next()).is_none());
    assert!(format!("{stream:?}").contains("ended: true"));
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
    let batches = batches(&planned).expect("read");
    let text = batches[0].column(1).as_string_view().value(0).to_owned();
    for expected in [
        "EqualTo(attribute=('a',), value=5)",
        "datetime.date(1970, 1, 1)",
        "IsNull(attribute=('a',))",
        "(0.1, None)",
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
        let e = batches(&planned).expect_err(at);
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
        let batches = batches(&planned).expect("read");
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

/// Waits until `pool` has `workers` live workers.
fn wait_for_workers(pool: &Pool, workers: usize) {
    let started = std::time::Instant::now();
    while pool.live_workers() != workers {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(60),
            "{} live workers, not {workers}",
            pool.live_workers()
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[test]
fn partitions_are_read_side_by_side_and_lazily() {
    let Some(python) = python() else { return };
    let (pool, udfs) = udfs(&python);
    // Endless: neither read ends, and nothing is read further than one batch ahead.
    let source = payload(
        &python,
        "class R(DataSourceReader):\n  def partitions(self): return [InputPartition(i) for i in range(2)]\n  \
         def read(self, p):\n    while True: yield (p.value, 'x' * 1000)\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def reader(self, schema): return R()",
    );
    let instance = create(&udfs, &source, &[]).expect("create");
    let planned = block_on(instance.plan(&[], false)).expect("plan");
    assert_eq!(planned.count(), 2);
    assert!(planned.open(2, limits()).is_err(), "no such partition");
    let mut reads: Vec<_> = (0..2)
        .map(|i| planned.open(i, limits()).expect("open"))
        .collect();
    for _ in 0..3 {
        for (i, read) in (0_i64..).zip(&mut reads) {
            let batch = block_on(read.next()).expect("endless").expect("batch");
            assert_eq!(longs(&[batch]), [i, i]);
        }
    }
    assert_eq!(pool.live_workers(), 2, "each partition has its own worker");
    drop(reads);
    wait_for_workers(&pool, 0);
}

#[test]
fn a_stalled_read_gives_way_to_the_reads_that_wait() {
    let Some(python) = python() else { return };
    let mut config = PoolConfig::default();
    config.max_total = 2;
    config.max_per_session = 2;
    let (_pool, udfs) = udfs_with(&python, config);
    let source = payload(
        &python,
        "class R(DataSourceReader):\n  def partitions(self): return [InputPartition(i) for i in range(4)]\n  \
         def read(self, p):\n    for i in range(10): yield (p.value * 100 + i, 'x')\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def reader(self, schema): return R()",
    );
    let instance = create(&udfs, &source, &[]).expect("create");
    let planned = block_on(instance.plan(&[], false)).expect("plan");
    let rows = |i: i64| (i * 100..i * 100 + 10).collect::<Vec<_>>();
    let open = |max_spill_bytes| -> Vec<_> {
        let limits = SourceReadLimits {
            max_spill_bytes,
            ..limits()
        };
        (0..4)
            .map(|i| planned.open(i, limits.clone()).expect("open"))
            .collect()
    };
    // Two workers, and nobody takes from the first three reads: the last one would wait for ever.
    let mut reads = open(1 << 20);
    for i in (0_i64..4).rev() {
        let read = reads.pop().expect("a read");
        let batches: Vec<_> = block_on(read.try_collect()).expect("read");
        assert_eq!(longs(&batches), rows(i));
    }
    // With no room on disk a stalled read fails instead, after the batch it held; the last goes on.
    let mut reads = open(1);
    let last: Vec<_> = block_on(reads.pop().expect("a read").try_collect()).expect("read");
    assert_eq!(longs(&last), rows(3));
    let mut first = reads.swap_remove(0);
    let batch = block_on(first.next()).expect("a batch").expect("read");
    assert_eq!(longs(&[batch]), [0, 1]);
    let e = block_on(first.next())
        .expect("a failure")
        .expect_err("over the limit");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivPythonDataSourceLimit,
        "{e}"
    );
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
    // be what removes it), then drop the stream: only the cancel path can end the worker now.
    let mut pending = planned.open(0, limits()).expect("open");
    let waker = futures::task::noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    let started = std::time::Instant::now();
    while pool.snapshot().idle > 0 {
        assert!(
            pending.poll_next_unpin(&mut cx).is_pending(),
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

/// The server checks each batch of a worker that does not: its columns are the source's.
#[test]
fn a_read_answer_is_checked_by_the_server() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    for columns in ["{'a': [1]}", "{'a': ['x'], 's': ['y']}"] {
        let patch = format!(
            "import pyarrow as pa; s.read = lambda planned, request: iter([pa.record_batch({columns})])"
        );
        let source = hostile(&python, "reader", &patch);
        let instance = create(&udfs, &source, &[]).expect("create");
        let planned = block_on(instance.plan(&[], false)).expect("plan");
        let e = batches(&planned).expect_err("refused");
        assert_eq!(e.error_class(), ErrorClass::PythonException, "{e}");
        assert!(e.to_string().contains("invalid result"), "{e}");
    }
}

/// A worker that breaks the protocol of a read's batches fails that read only: its process is
/// given up and the pool serves the next read.
#[test]
fn a_broken_batch_message_fails_the_read_and_not_the_pool() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let wrap = |name: &str, body: &str| {
        format!("import krishiv._udf.pool_worker as w; real = w.{name}; w.{name} = {body}")
    };
    for (what, patch) in [
        (
            "a length past the file's end",
            wrap(
                "_write_batch",
                "lambda b: (lambda r: (r[0], r[1] + 4096))(real(b))",
            ),
        ),
        (
            "a result without its file",
            wrap(
                "_send",
                "lambda sock, msg, fds=None: real(sock, msg, None if msg.get('t') == 'result' else fds)",
            ),
        ),
        (
            "another message in place of a result",
            wrap(
                "_send",
                "lambda sock, msg, fds=None: real(sock, {'t': 'want'} if msg.get('t') == 'result' else msg, None if msg.get('t') == 'result' else fds)",
            ),
        ),
    ] {
        let source = hostile(&python, "reader", &patch);
        let instance = create(&udfs, &source, &[]).expect("create");
        let planned = block_on(instance.plan(&[], false)).expect("plan");
        assert!(batches(&planned).is_err(), "{what} was accepted");

        let source = hostile(&python, "reader", "pass");
        let instance = create(&udfs, &source, &[]).expect("create");
        let planned = block_on(instance.plan(&[], false)).expect("plan");
        let rows: usize = batches(&planned)
            .unwrap_or_else(|e| panic!("the read after {what}: {e}"))
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 1, "the read after {what}");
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

/// A source whose streaming reader counts on itself: each `latestOffset` moves two rows on. `extra` is more of its
/// class.
fn counting(python: &Path, extra: &str) -> SourcePayload {
    payload(
        python,
        &format!(
            "class R(DataSourceStreamReader):\n  def __init__(self): self.at = 0; self.log = []\n  \
             def initialOffset(self): return {{'n': 0}}\n  \
             def latestOffset(self):\n    self.at += 2\n    return {{'n': self.at, 'log': self.log}}\n  \
             def partitions(self, start, end):\n    self.log.append(['plan', start['n'], end['n']])\n    \
             return [InputPartition(i) for i in range(start['n'], end['n'])]\n  \
             def commit(self, end): self.log.append(['commit', end['n']])\n  \
             def read(self, p): yield (p.value, str(self.at))\n{extra}\n\
             class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
             def schema(self): return 'a bigint, s string'\n  \
             def streamReader(self, schema): return R()"
        ),
    )
}

/// A simple reader over the rows 0 to 2, which tells a row read ahead from one read again.
fn simple(python: &Path) -> SourcePayload {
    payload(
        python,
        "class R(SimpleDataSourceStreamReader):\n  def initialOffset(self): return {'n': 0}\n  \
         def read(self, start): return iter([(i, 'ahead') for i in range(start['n'], 3)]), {'n': 3}\n  \
         def readBetweenOffsets(self, start, end):\n    \
         return iter([(i, 'again') for i in range(start['n'], end['n'])])\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def simpleStreamReader(self, schema): return R()",
    )
}

fn open_stream(udfs: &SessionUdfs, source: &SourcePayload) -> Result<PythonStream, KrishivError> {
    let instance = create(udfs, source, &[])?;
    block_on(instance.open_stream(StreamTrigger::ProcessingTime, limits()))
}

fn rows(read: PartitionRead) -> Vec<(i64, String)> {
    let batches: Vec<RecordBatch> = block_on(read.try_collect()).expect("rows");
    batches
        .iter()
        .flat_map(|b| {
            let texts = b.column(1).as_string_view();
            let numbers = b.column(0).as_primitive::<Int64Type>();
            (0..b.num_rows())
                .map(|i| (numbers.value(i), texts.value(i).to_owned()))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn a_stream_s_reader_keeps_its_state_and_each_partition_has_its_own() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let stream = open_stream(&udfs, &counting(&python, "")).expect("open");
    let start = block_on(stream.initial_offset()).expect("initial");
    assert_eq!(start, r#"{"n": 0}"#, "Python's own JSON text");
    let end = block_on(stream.latest_offset(&start)).expect("latest");
    let batch = block_on(stream.plan_batch(&start, &end)).expect("plan");
    assert_eq!((batch.partitions.len(), batch.fetched), (2, false));
    // Another worker reads while the planner keeps its own; its reader has not counted.
    let read: Vec<_> = batch
        .partitions
        .iter()
        .flat_map(|p| rows(stream.read(p).expect("read")))
        .collect();
    assert_eq!(read, [(0, "0".to_owned()), (1, "0".to_owned())]);
    let empty = block_on(stream.plan_batch(&end, &end)).expect("plan");
    assert_eq!(empty.partitions.len(), 0);
    let next = block_on(stream.latest_offset(&end)).expect("latest");
    assert!(
        next.starts_with(r#"{"n": 4, "log": [["plan", 0, 2]"#),
        "{next}"
    );
}

#[test]
fn a_stream_reader_s_failure_names_the_call_and_ends_the_planner() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let failing = "  def stop(self): raise RuntimeError('stopped')\n  \
                   def commit(self, end): raise ValueError('not done')";
    let stream = open_stream(&udfs, &counting(&python, failing)).expect("open");
    let e = block_on(stream.commit(r#"{"n": 0}"#)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::PythonStreamingDataSourceRuntimeError
    );
    let text = e.to_string();
    assert!(
        text.contains("commitSource") && text.contains("stopped"),
        "{text}"
    );
    assert!(block_on(stream.initial_offset()).is_err(), "it has ended");

    let none = payload(
        &python,
        "class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'",
    );
    let e = open_stream(&udfs, &none).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::PythonDataSourceError);
    let text = e.to_string();
    assert!(
        text.contains("Failed to plan Python data source initialize source: "),
        "{text}"
    );
}

#[test]
fn a_simple_reader_s_rows_are_read_once_and_a_replay_reads_them_again() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = simple(&python);
    let (start, end) = (r#"{"n": 0}"#, r#"{"n": 3}"#);
    let all = |how: &str| (0..3).map(|i| (i, how.to_owned())).collect::<Vec<_>>();

    let stream = open_stream(&udfs, &source).expect("open");
    assert_eq!(block_on(stream.latest_offset(start)).expect("latest"), end);
    let batch = block_on(stream.plan_batch(start, end)).expect("plan");
    assert_eq!((batch.partitions.len(), batch.fetched), (1, true));
    // A consumer that goes away leaves the planner usable.
    drop(stream.fetched_rows(start, end).expect("rows"));
    assert_eq!(
        rows(stream.fetched_rows(start, end).expect("rows")),
        all("ahead")
    );
    drop(stream);

    // After a restart the batch is planned from the logged offsets.
    let stream = open_stream(&udfs, &source).expect("open");
    let batch = block_on(stream.plan_batch(start, end)).expect("plan");
    assert!(!batch.fetched);
    assert_eq!(
        rows(stream.read(&batch.partitions[0]).expect("read")),
        all("again")
    );
}

#[test]
fn a_stream_needs_a_worker_beside_its_reads() {
    let Some(python) = python() else { return };
    let mut config = PoolConfig::default();
    config.max_per_session = 2;
    let (_pool, udfs) = udfs_with(&python, config);
    let source = counting(&python, "");
    let first = open_stream(&udfs, &source).expect("the first");
    let e = open_stream(&udfs, &source).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivPythonWorkerLimit);
    let start = block_on(first.initial_offset()).expect("the first goes on");
    assert_eq!(start, r#"{"n": 0}"#);
    drop(first);

    let mut config = PoolConfig::default();
    config.max_per_session = 1;
    let (_pool, udfs) = udfs_with(&python, config);
    let e = open_stream(&udfs, &source).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivPythonWorkerLimit,
        "no worker for its reads"
    );
}

/// A source whose streaming writer (of class `base`) returns the types and values it saw as its message. `write` runs
/// before that, `finish` in `commit` and `abort` with their name `how`, the batch id `b` and the messages' texts `m`.
fn writing(python: &Path, base: &str, write: &str, finish: &str) -> SourcePayload {
    payload(
        python,
        &format!(
            "class M(WriterCommitMessage):\n  def __init__(self, text): self.text = text\n\
             class W({base}):\n  def __init__(self, overwrite): self.overwrite = overwrite\n  \
             def write(self, rows):\n    seen = []\n    for r in rows:\n      {write}\n      \
             seen.append(r.to_pydict() if hasattr(r, 'to_pydict') else r)\n    \
             return M(f'{{self.overwrite}} {{seen}}')\n  \
             def finish(self, how, m, b):\n    m = [x and x.text for x in m]\n    {finish}\n  \
             def commit(self, messages, batchId): self.finish('commit', messages, batchId)\n  \
             def abort(self, messages, batchId): self.finish('abort', messages, batchId)\n\
             class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
             def schema(self): return 'a bigint, s string'\n  \
             def streamWriter(self, schema, overwrite): return W(overwrite)"
        ),
    )
}

const TELL: &str = "raise ValueError(f'{how} {b} {m}')";

fn pairs(rows: &[(i64, &str)]) -> RecordBatch {
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)));
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.1)));
    // The query's own names: the writer sees the schema's.
    RecordBatch::try_from_iter([("x", numbers), ("y", texts)]).expect("batch")
}

fn to_write(
    instance: &SourceInstance,
    limits: SourceReadLimits,
    batches: &[RecordBatch],
) -> Result<StreamWriteRows, KrishivError> {
    let mut rows = StreamWriteRows::new(instance, limits);
    batches.iter().try_for_each(|b| rows.push(b))?;
    Ok(rows)
}

#[test]
fn a_stream_batch_is_written_by_partition_and_finished_with_the_messages() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = writing(&python, "DataSourceStreamWriter", "pass", TELL);
    let instance = create(&udfs, &source, &[]).expect("create");
    let writer = block_on(instance.stream_writer(true)).expect("writer");
    let write = |batches: &[RecordBatch]| {
        let rows = to_write(&instance, limits(), batches).expect("rows");
        block_on(writer.write(rows)).expect("write")
    };
    let first = write(&[pairs(&[(1, "x"), (2, "y"), (3, "z")]), pairs(&[])]);
    let empty = write(&[]);
    let messages = [Some(first), None, Some(empty)];
    let e = block_on(writer.commit(7, &messages)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::PythonStreamingDataSourceRuntimeError
    );
    let text = e.to_string();
    assert!(text.contains("perform commit"), "{text}");
    assert!(
        text.contains(
            "commit 7 [\"True [Row(a=1, s='x'), Row(a=2, s='y'), Row(a=3, s='z')]\", None, 'True []']"
        ),
        "{text}"
    );
    let text = block_on(writer.abort(8, &[None])).unwrap_err().to_string();
    assert!(
        text.contains("perform abort") && text.contains("abort 8 [None]"),
        "{text}"
    );
}

#[test]
fn an_arrow_stream_writer_gets_batches_of_at_most_the_limit_s_rows() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = writing(&python, "DataSourceStreamArrowWriter", "pass", TELL);
    let instance = create(&udfs, &source, &[]).expect("create");
    let writer = block_on(instance.stream_writer(false)).expect("writer");
    let rows = to_write(
        &instance,
        limits(),
        &[pairs(&[(1, "x"), (2, "y"), (3, "z")])],
    );
    let message = block_on(writer.write(rows.expect("rows"))).expect("write");
    let text = block_on(writer.commit(0, &[Some(message)]))
        .unwrap_err()
        .to_string();
    assert!(
        text.contains("False [{'a': [1, 2], 's': ['x', 'y']}, {'a': [3], 's': ['z']}]"),
        "{text}"
    );
}

#[test]
fn a_stream_write_s_failures_have_spark_s_classes() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let failed = |source: &SourcePayload| {
        let instance = create(&udfs, source, &[]).expect("create");
        let writer = block_on(instance.stream_writer(false))?;
        let rows = to_write(&instance, limits(), &[pairs(&[(1, "x"), (2, "y")])])?;
        block_on(writer.write(rows)).map(drop)
    };
    let raising = writing(
        &python,
        "DataSourceStreamWriter",
        "raise ValueError('write failed')",
        "pass",
    );
    let (kind, text) = class(&failed(&raising).unwrap_err());
    assert_eq!(kind, ErrorClass::PythonException, "{text}");
    assert!(text.contains("ValueError: write failed"), "{text}");

    // It answers before it was given every row, and the worker goes on.
    let early = writing(&python, "DataSourceStreamWriter", "return 'text'", "pass");
    let (kind, text) = class(&failed(&early).unwrap_err());
    assert_eq!(kind, ErrorClass::PythonException, "{text}");
    assert!(
        text.contains("'WriterCommitMessage' as the return type of the `write` method")
            && text.contains("str"),
        "{text}"
    );

    let none = counting(&python, "");
    let (kind, text) = class(&failed(&none).unwrap_err());
    assert_eq!(kind, ErrorClass::PythonDataSourceError, "{text}");
    assert!(
        text.contains("initialize Python data source writer"),
        "{text}"
    );
    let other = writing(&python, "object", "pass", "pass");
    let (kind, text) = class(&failed(&other).unwrap_err());
    assert_eq!(kind, ErrorClass::PythonDataSourceError, "{text}");
    assert!(
        text.contains("an instance of DataSourceStreamWriter"),
        "{text}"
    );
}

#[test]
fn rows_past_the_memory_bound_go_through_a_bounded_file_in_order() {
    let Some(python) = python() else { return };
    let (_pool, udfs) = udfs(&python);
    let source = payload(
        &python,
        "class M(WriterCommitMessage):\n  def __init__(self, n): self.n = n\n\
         class W(DataSourceStreamWriter):\n  def write(self, rows):\n    n = 0\n    \
         for r in rows:\n      assert (r.a, len(r.s)) == (n, 1 << 20), r.a\n      n += 1\n    return M(n)\n  \
         def commit(self, messages, batchId): raise ValueError(f'{messages[0].n} rows')\n\
         class S(DataSource):\n  @classmethod\n  def name(cls): return 'demo'\n  \
         def schema(self): return 'a bigint, s string'\n  \
         def streamWriter(self, schema, overwrite): return W()",
    );
    let instance = create(&udfs, &source, &[]).expect("create");
    let long = "x".repeat(1 << 20);
    let batches: Vec<_> = (0..24).map(|n| pairs(&[(n, long.as_str())])).collect();
    let e = to_write(&instance, limits(), &batches).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivPythonDataSourceLimit);

    let mut wide = limits();
    wide.max_spill_bytes = 1 << 30;
    let rows = to_write(&instance, wide, &batches).expect("rows");
    let writer = block_on(instance.stream_writer(false)).expect("writer");
    let message = block_on(writer.write(rows)).expect("write");
    let e = block_on(writer.commit(0, &[Some(message)])).unwrap_err();
    assert!(e.to_string().contains("24 rows"), "{e}");
}

#[cfg(feature = "streaming")]
mod runtime {
    use std::collections::BTreeMap;

    use krishiv_stream::sink::{
        Delivery, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome, StreamSink as _,
    };
    use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource as _};
    use krishiv_types::batch::Batch;
    use krishiv_types::stream::{EpochId, QueryId, SinkId, SourceId, SourceOffset, SplitId};
    use krishiv_udf_pool::{PythonStreamSink, PythonStreamSource};

    use super::*;

    fn at(offset: &SourceOffset) -> BTreeMap<SplitId, SourceOffset> {
        BTreeMap::from([(SplitId::new("0"), offset.clone())])
    }

    /// Plans and reads the batch after `from`: its end, and its first column.
    fn batch(source: &PythonStreamSource, from: &SourceOffset) -> (SourceOffset, Vec<i64>) {
        let split = SplitId::new("0");
        let end = block_on(source.latest_offset(&at(from), &ReadLimit::All)).expect("latest");
        let end = end[&split].clone();
        let units = block_on(source.read_units(split, from.clone(), Some(end.clone())));
        let mut values = Vec::new();
        for unit in units.expect("units") {
            let mut reader = block_on(source.reader(unit)).expect("reader");
            while let SplitEvent::Data(b) = block_on(reader.next()).expect("next") {
                values.extend(longs(&[b.data().clone()]));
            }
            assert_eq!(reader.position(), end, "read to its end");
        }
        (end, values)
    }

    #[test]
    fn a_batch_is_committed_when_the_next_is_planned_and_after_a_restart() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let payload = counting(&python, "");
        let open = || {
            let stream = open_stream(&udfs, &payload).expect("open");
            PythonStreamSource::new(SourceId(0), stream).expect("source")
        };
        let text = |o: &SourceOffset| String::from_utf8(o.bytes.to_vec()).expect("text");

        let source = open();
        let start = block_on(source.initial_offset(SplitId::new("0"), true)).expect("initial");
        let (first, values) = batch(&source, &start);
        assert_eq!(values, [0, 1]);
        block_on(source.committed(&at(&first))).expect("committed");
        let (second, values) = batch(&source, &first);
        assert_eq!(values, [2, 3]);
        assert!(!text(&second).contains("commit"), "{}", text(&second));
        let third = block_on(source.latest_offset(&at(&second), &ReadLimit::All)).expect("latest");
        let log = text(&third[&SplitId::new("0")]);
        assert!(
            log.contains(r#"["plan", 0, 2], ["commit", 2], ["plan", 2, 4]"#),
            "{log}"
        );
        drop(source);

        // A new reader hears where the query stands before it is asked for more.
        let source = open();
        let next = block_on(source.latest_offset(&at(&first), &ReadLimit::All)).expect("latest");
        let log = text(&next[&SplitId::new("0")]);
        assert!(log.contains(r#"[["plan", 2, 2]]"#), "{log}");
        drop(source);

        // A repeated batch is planned after the empty batch at its end.
        let source = open();
        let split = SplitId::new("0");
        let units = block_on(source.read_units(split.clone(), first, Some(second.clone())));
        assert_eq!(units.expect("units").len(), 2);
        let next = block_on(source.latest_offset(&at(&second), &ReadLimit::All)).expect("latest");
        let log = text(&next[&split]);
        assert!(log.contains(r#"[["plan", 4, 4], ["plan", 2, 4]]"#), "{log}");
    }

    #[test]
    fn available_now_is_refused_until_a_source_can_take_several_batches() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let instance = create(&udfs, &counting(&python, ""), &[]).expect("create");
        let stream = block_on(instance.open_stream(StreamTrigger::AvailableNow, limits()));
        let e = PythonStreamSource::new(SourceId(0), stream.expect("open")).unwrap_err();
        assert!(e.to_string().contains("AvailableNow"), "{e}");
    }

    /// The sink's recovery, as a restart runs it.
    fn recover(sink: &PythonStreamSink) {
        let cleanup = StagedCleanup {
            generation: 1,
            committed_through: None,
            floor: None,
            keep: &[],
            writers: &std::collections::BTreeSet::new(),
        };
        block_on(sink.recover(QueryId(1), &SinkId::default_single(), cleanup)).expect("recover");
    }

    /// Writes `epoch` with two tasks, the second without rows, and returns their transactions.
    fn prepare(sink: &PythonStreamSink, epoch: u64) -> Result<Vec<PreparedTxn>, KrishivError> {
        let mut tasks = [sink.task_writer(0), sink.task_writer(1)];
        block_on(tasks[0].write(&Batch::new(pairs(&[(1, "x")]))))?;
        tasks
            .iter_mut()
            .map(|task| block_on(task.prepare(EpochId(epoch))))
            .collect()
    }

    /// Writes `epoch` and commits it.
    fn epoch(sink: &PythonStreamSink, epoch: u64) -> Result<StreamCommitOutcome, KrishivError> {
        let txns = prepare(sink, epoch)?;
        commit(sink, epoch, txns)
    }

    fn commit(
        sink: &PythonStreamSink,
        epoch: u64,
        txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome, KrishivError> {
        block_on(sink.commit(
            StreamCommit {
                query_id: QueryId(1),
                sink_id: SinkId::default_single(),
                c: EpochId(epoch),
                committed_through: None,
                recovered: false,
                recovered_set_has_files: false,
            },
            txns,
        ))
    }

    fn sink(udfs: &SessionUdfs, source: &SourcePayload) -> PythonStreamSink {
        let instance = create(udfs, source, &[]).expect("create");
        PythonStreamSink::new(SinkId::default_single(), instance, false, limits())
    }

    #[test]
    fn an_epoch_is_committed_once_with_every_task_s_message() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let check =
            "assert (how, m) == ('commit', [\"False [Row(a=1, s='x')]\", 'False []']), (how, m)";
        let source = writing(&python, "DataSourceStreamWriter", "pass", check);
        let sink = sink(&udfs, &source);
        assert_eq!(sink.delivery(), Delivery::AtLeastOnceBatch);
        for n in 0..2 {
            assert_eq!(
                epoch(&sink, n).expect("commit"),
                StreamCommitOutcome::Committed
            );
        }
    }

    #[test]
    fn a_task_without_input_or_rows_writes_nothing_and_has_no_message() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let check = "assert (how, m) == ('commit', [\"False [Row(a=1, s='x')]\"]), (how, m)";
        let source = writing(&python, "DataSourceStreamWriter", "pass", check);
        let sink = sink(&udfs, &source);
        let mut tasks = [sink.task_writer(0), sink.task_writer(1)];
        block_on(tasks[0].write(&Batch::new(pairs(&[(1, "x")])))).expect("push");
        // The idle task first, before the epoch has a writer.
        let idle = block_on(tasks[1].prepare_unassigned(EpochId(0))).expect("idle");
        let wrote = block_on(tasks[0].prepare(EpochId(0))).expect("write");
        let txns = vec![idle, wrote];
        assert_eq!(
            commit(&sink, 0, txns.clone()).expect("commit"),
            StreamCommitOutcome::Committed
        );
        // The epoch's manifest says the same to a restarted query.
        assert_eq!(
            commit(&self::sink(&udfs, &source), 0, txns).expect("commit"),
            StreamCommitOutcome::Committed
        );
        // An epoch no task writes runs no user code, so its commit does not reach the writer's check.
        let idle = tasks
            .iter_mut()
            .map(|task| block_on(task.prepare_unassigned(EpochId(1))).expect("idle"))
            .collect();
        assert_eq!(
            commit(&sink, 1, idle).expect("nothing to commit"),
            StreamCommitOutcome::Committed
        );
    }

    /// A commit that names no transactions of an epoch still commits it.
    #[test]
    fn an_epoch_missing_from_the_transactions_is_committed_from_the_sink_s_messages() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        // The writer's error proves that `commit` ran, and with which messages.
        let telling = writing(
            &python,
            "DataSourceStreamWriter",
            "pass",
            &format!("if how == 'commit': {TELL}"),
        );
        for idle_txn in [false, true] {
            let sink = sink(&udfs, &telling);
            let mut tasks = [sink.task_writer(0), sink.task_writer(1)];
            let idle = block_on(tasks[1].prepare_unassigned(EpochId(0))).expect("idle");
            block_on(tasks[0].write(&Batch::new(pairs(&[(1, "x")])))).expect("push");
            block_on(tasks[0].prepare(EpochId(0))).expect("write");
            let txns = if idle_txn { vec![idle] } else { Vec::new() };
            let e = commit(&sink, 0, txns).unwrap_err().to_string();
            assert!(e.contains("commit 0 [\"False [Row(a=1, s='x')]\"]"), "{e}");
            // The failed epoch stays failed, also for a commit without transactions.
            let e = commit(&sink, 0, Vec::new()).unwrap_err();
            assert!(e.to_string().contains("aborted"), "{e}");
        }
        let check = "assert (how, b, m) == ('commit', 0, [\"False [Row(a=1, s='x')]\", 'False []']), (how, b, m)";
        let source = writing(&python, "DataSourceStreamWriter", "pass", check);
        let sink = sink(&udfs, &source);
        prepare(&sink, 0).expect("prepare");
        for _ in 0..2 {
            // The second call has no epoch left to commit.
            assert_eq!(
                commit(&sink, 0, Vec::new()).expect("commit"),
                StreamCommitOutcome::Committed
            );
        }
    }

    #[test]
    fn a_commit_without_transactions_refuses_a_half_written_epoch() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let source = writing(&python, "DataSourceStreamWriter", "pass", "pass");
        let sink = sink(&udfs, &source);
        let mut tasks = [sink.task_writer(0), sink.task_writer(1)];
        block_on(tasks[0].prepare(EpochId(0))).expect("written");
        let e = commit(&sink, 0, Vec::new()).unwrap_err();
        assert!(e.to_string().contains("before every task wrote it"), "{e}");
    }

    #[test]
    fn a_retried_epoch_s_abort_names_a_task_that_was_idle_before() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let source = writing(
            &python,
            "DataSourceStreamWriter",
            "if r['a'] == 2: raise ValueError('write failed')",
            "assert how == 'abort' and b == 0 and (m[1:] in ([], [None])), (how, b, m)\n    \
             if len(m) == 2: raise ValueError('two tasks')",
        );
        let sink = sink(&udfs, &source);
        let mut tasks = [sink.task_writer(0), sink.task_writer(1)];
        let row = |a| Batch::new(pairs(&[(a, "x")]));
        block_on(tasks[0].write(&row(1))).expect("push");
        let txns = vec![
            block_on(tasks[0].prepare(EpochId(0))).expect("write"),
            block_on(tasks[1].prepare_unassigned(EpochId(0))).expect("idle"),
        ];
        block_on(sink.abort(QueryId(1), &SinkId::default_single(), txns)).expect("one task");
        // The same epoch again, now with a row for the second task.
        block_on(tasks[0].write(&row(1))).expect("push");
        block_on(tasks[0].prepare(EpochId(0))).expect("write");
        block_on(tasks[1].write(&row(2))).expect("push");
        let e = block_on(tasks[1].prepare(EpochId(0))).unwrap_err();
        // Spark's error for a failed abort: the writer saw both tasks.
        assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp2070, "{e}");
    }

    #[test]
    fn a_declined_or_unfinished_epoch_blocks_no_later_commit() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let source = writing(&python, "DataSourceStreamWriter", "pass", "pass");
        let sink = sink(&udfs, &source);
        let abort = |txns| {
            block_on(sink.abort(QueryId(1), &SinkId::default_single(), txns)).expect("abort");
        };
        abort(prepare(&sink, 0).expect("prepare"));
        assert_eq!(
            epoch(&sink, 1).expect("the next epoch"),
            StreamCommitOutcome::Committed
        );
        abort(prepare(&sink, 2).expect("prepare"));
        assert_eq!(
            epoch(&sink, 2).expect("the same batch again"),
            StreamCommitOutcome::Committed
        );
        // A restart between the write and the commit: the epoch is replayed.
        prepare(&sink, 3).expect("prepare");
        recover(&sink);
        assert_eq!(
            epoch(&sink, 3).expect("replayed"),
            StreamCommitOutcome::Committed
        );
    }

    #[test]
    fn a_failed_epoch_is_aborted_and_can_be_written_again_after_a_restart() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        // Commit fails, abort does not: the query fails with the commit's error.
        let source = writing(
            &python,
            "DataSourceStreamWriter",
            "pass",
            "assert how == 'abort' and b == 3 and len(m) == 2, f'{how} {b} failed'",
        );
        let first = sink(&udfs, &source);
        let txns = prepare(&first, 3).expect("prepare");
        let e = commit(&first, 3, txns.clone()).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::PythonStreamingDataSourceRuntimeError
        );
        assert!(e.to_string().contains("commit 3 failed"), "{e}");
        let e = commit(&first, 3, txns).unwrap_err();
        assert!(e.to_string().contains("aborted"), "{e}");
        recover(&first);
        let e = epoch(&first, 3).unwrap_err();
        assert!(
            e.to_string().contains("commit 3 failed"),
            "after a recovery: {e}"
        );
        let e = epoch(&sink(&udfs, &source), 3).unwrap_err();
        assert!(
            e.to_string().contains("commit 3 failed"),
            "written again: {e}"
        );
    }

    #[test]
    fn a_restarted_query_commits_the_epoch_from_its_transactions() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let check = "assert (how, b, m) == ('commit', 4, [\"False [Row(a=1, s='x')]\", 'False []']), (how, b, m)";
        let source = writing(&python, "DataSourceStreamWriter", "pass", check);
        let txns = prepare(&sink(&udfs, &source), 4).expect("prepare");
        let restarted = sink(&udfs, &source);
        assert_eq!(
            commit(&restarted, 4, txns).expect("commit"),
            StreamCommitOutcome::Committed
        );
    }

    #[test]
    fn a_declined_epoch_is_aborted_and_the_next_one_commits() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let check = "assert (how, b) in [('abort', 1), ('commit', 2)], (how, b)";
        let source = writing(&python, "DataSourceStreamWriter", "pass", check);
        let sink = sink(&udfs, &source);
        let declined = prepare(&sink, 1).expect("prepare");
        block_on(sink.abort(QueryId(1), &SinkId::default_single(), declined)).expect("abort");
        assert_eq!(
            epoch(&sink, 2).expect("commit"),
            StreamCommitOutcome::Committed
        );
    }

    #[test]
    fn a_failed_write_aborts_with_none_for_the_task_and_a_failed_abort_is_spark_s_error() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let raising = |finish: &str| {
            let write = "raise ValueError('write failed')";
            writing(&python, "DataSourceStreamWriter", write, finish)
        };
        let quiet = raising("assert (how, b, m) == ('abort', 5, [None, None]), (how, b, m)");
        let e = epoch(&sink(&udfs, &quiet), 5).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::PythonException, "{e}");
        assert!(e.to_string().contains("write failed"), "{e}");
        let sink = sink(&udfs, &raising(TELL));
        let e = epoch(&sink, 5).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp2070, "{e}");
        assert!(e.to_string().contains("Writing job failed"), "{e}");
        let late = block_on(sink.task_writer(1).prepare(EpochId(5))).unwrap_err();
        assert!(late.to_string().contains("aborted"), "{late}");
    }

    #[test]
    fn tasks_that_fail_together_abort_once_and_wait_for_it() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        // Each failure is the abort's: the second task waited for the one abort.
        let source = writing(
            &python,
            "DataSourceStreamWriter",
            "raise ValueError('write failed')",
            "import time; time.sleep(1); raise ValueError('abort failed')",
        );
        let sink = sink(&udfs, &source);
        let mut tasks = [sink.task_writer(0), sink.task_writer(1)];
        for task in &mut tasks {
            block_on(task.write(&Batch::new(pairs(&[(1, "x")])))).expect("held");
        }
        let [a, b] = &mut tasks;
        let (a, b) = block_on(futures::future::join(
            a.prepare(EpochId(0)),
            b.prepare(EpochId(0)),
        ));
        for e in [a.unwrap_err(), b.unwrap_err()] {
            assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp2070, "{e}");
            assert!(e.to_string().contains("Writing job failed"), "{e}");
        }
    }

    #[test]
    fn a_batch_that_a_task_has_not_written_is_not_committed() {
        let Some(python) = python() else { return };
        let (_pool, udfs) = udfs(&python);
        let source = writing(&python, "DataSourceStreamWriter", "pass", "pass");
        let sink = sink(&udfs, &source);
        let mut tasks = [sink.task_writer(0), sink.task_writer(1)];
        let first = block_on(tasks[0].prepare(EpochId(0))).expect("written");
        let e = commit(&sink, 0, vec![first.clone()]).unwrap_err();
        assert!(e.to_string().contains("before every task wrote it"), "{e}");
        let second = block_on(tasks[1].prepare(EpochId(0))).expect("written");
        assert_eq!(
            commit(&sink, 0, vec![first, second]).expect("commit"),
            StreamCommitOutcome::Committed
        );
    }
}
