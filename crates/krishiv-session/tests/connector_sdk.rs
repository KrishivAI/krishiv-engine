// SPDX-License-Identifier: Apache-2.0
//! A connector written against `krishiv-connector-sdk` read through a session (IE-11d, E-3b):
//! the gate, the schema, the rows of every partition, a projection, a filter and a limit above it.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use std::sync::atomic::{AtomicUsize, Ordering};

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::SecretString;
use krishiv_connector_sdk::{
    BoxFuture, BoxStream, CheckOutcome, CompareOp, Connector, ConnectorError, ConnectorVersion,
    DiscoverRequest, DiscoveredObject, Filter, FilterSupport, Literal, MANIFEST_VERSION, OpenMode,
    OpenRequest, OptionValue, Partition, PlanContext, PushdownResult, ReadContext, ReadTask,
    ScanPlan, ScanRequest, Table,
};
use krishiv_plan::analyzer::RowColumnPolicy;
use krishiv_session::{
    EngineRuntime, ExplainMode, SecretProvider, SecretProviderFactory, SecretReadError, Session,
};

const KEY: &str = "krishiv.experimental.connectorSdk";

/// `n` rows `id = 0..n` and `twice = 2 id`, in two partitions.
struct Range;

#[derive(Debug)]
struct RangeTable(i64);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("twice", DataType::Int64, false),
    ]))
}

impl Connector for Range {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("range")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async move {
            // The host may pass `n` as a secret: a connector reads that one with `secret`.
            let n = match req.options.secret("n") {
                Some(n) => n.expose(),
                None => req.options.require("n")?,
            };
            let n = n
                .parse::<i64>()
                .map_err(|e| ConnectorError::invalid_option("n", e.to_string()))?;
            Ok(Arc::new(RangeTable(n)) as Arc<dyn Table>)
        })
    }
}

impl Table for RangeTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn plan_scan<'a>(
        &'a self,
        _req: &'a ScanRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        // A partition carries both of its bounds: with `n = 1` both start at 0.
        let half = self.0 / 2;
        let bounds = |from: i64, to: i64| [from.to_le_bytes(), to.to_le_bytes()].concat();
        let parts = vec![
            Partition::new(bounds(0, half)).with_estimated_rows(half.cast_unsigned()),
            Partition::new(bounds(half, self.0)),
        ];
        Box::pin(async move { Ok(ScanPlan::new(parts, true)) })
    }
    fn read<'a>(
        &'a self,
        task: ReadTask<'a>,
        _cx: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let from = i64::from_le_bytes(task.partition.bytes[..8].try_into().unwrap());
        let to = i64::from_le_bytes(task.partition.bytes[8..].try_into().unwrap());
        Box::pin(async move {
            let ids: Vec<i64> = (from..to).collect();
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(Int64Array::from(
                        ids.iter().map(|i| i * 2).collect::<Vec<_>>(),
                    )),
                ],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            Ok(s)
        })
    }
}

fn session(on: bool) -> Session {
    let s = Session::new().unwrap();
    s.with_connector(Range).unwrap();
    s.conf()
        .set(KEY, if on { "true" } else { "false" })
        .unwrap();
    s
}

fn scalar(s: &Session, sql: &str) -> i64 {
    let df = block_on(s.sql(sql)).unwrap();
    let batches = block_on(df.collect()).unwrap();
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn ids(s: &Session, n: &str) -> Vec<i64> {
    let df = s
        .read()
        .format("range")
        .option("n", n)
        .load(Vec::<String>::new());
    let batches = block_on(df.collect()).unwrap();
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..c.len()).map(|i| c.value(i)).collect::<Vec<_>>()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[test]
fn a_registered_connector_reads_every_partition() {
    let s = session(true);
    assert_eq!(ids(&s, "10"), (0..10).collect::<Vec<_>>());
    assert_eq!(ids(&s, "1"), [0]);
    assert_eq!(ids(&s, "0"), Vec::<i64>::new());
}

/// A clone of the session reads a copied view over a connector as its source does.
#[test]
fn a_cloned_session_reads_a_connector_view() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "5")
        .load(Vec::<String>::new());
    block_on(df.create_or_replace_temp_view("r")).unwrap();
    let c = s.clone_session().unwrap();
    assert_eq!(scalar(&c, "SELECT count(*) FROM r"), 5);
}

/// [`Range`] under the next major version.
struct NextMajorRange;

impl Connector for NextMajorRange {
    fn name(&self) -> Cow<'_, str> {
        Range.name()
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(1, 0)
    }
    fn open<'a>(
        &'a self,
        _: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async { Ok(Arc::new(RangeTable(1)) as Arc<dyn Table>) })
    }
}

/// A stored view keeps the major version it was analyzed with: a session holding another one
/// refuses it instead of handing that connector options it may read differently.
#[test]
fn a_view_of_another_major_version_is_refused() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "5")
        .load(Vec::<String>::new());
    block_on(df.create_global_temp_view("ranged")).unwrap();
    let other = s.new_session();
    other.with_connector(NextMajorRange).unwrap();
    other.conf().set(KEY, "true").unwrap();
    let err = block_on(async {
        let df = other.sql("SELECT * FROM global_temp.ranged").await?;
        df.collect().await
    })
    .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivConnectorUnavailable,
        "{err}"
    );
}

#[test]
fn projection_filter_and_aggregate_run_above_the_scan() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "100")
        .load(Vec::<String>::new());
    block_on(df.create_or_replace_temp_view("r")).unwrap();
    assert_eq!(
        scalar(&s, "SELECT sum(twice) FROM r WHERE id >= 90"),
        2 * (90..100).sum::<i64>()
    );
    assert_eq!(scalar(&s, "SELECT count(*) FROM r"), 100);
    assert_eq!(
        scalar(&s, "SELECT count(*) FROM (SELECT id FROM r LIMIT 7)"),
        7
    );
}

#[test]
fn the_key_gates_the_read() {
    let s = session(false);
    let df = s
        .read()
        .format("range")
        .option("n", "4")
        .load(Vec::<String>::new());
    let err = block_on(df.collect()).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivExperimentalFeatureDisabled,
        "{err}"
    );
}

#[test]
fn a_connector_error_keeps_its_class() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "many")
        .load(Vec::<String>::new());
    let err = block_on(df.collect()).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivConnectorInvalidOption,
        "{err}"
    );
}

#[test]
fn a_connector_may_not_shadow_a_builtin_format() {
    struct Parquet;
    impl Connector for Parquet {
        fn name(&self) -> Cow<'_, str> {
            Cow::Borrowed("parquet")
        }
        fn version(&self) -> ConnectorVersion {
            ConnectorVersion::new(0, 1)
        }
        fn open<'a>(
            &'a self,
            _req: &'a OpenRequest,
        ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
            Box::pin(async { Err(ConnectorError::unsupported("never")) })
        }
    }
    let s = Session::new().unwrap();
    let err = s.with_connector(Parquet).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::DataSourceAlreadyExists);
    let s = session(true);
    let err = s.with_connector(Range).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::DataSourceAlreadyExists);
}

/// `id = 0..100` that takes `id < k` exactly (and `id >= k` inexactly when `inexact`), counting its asks.
#[derive(Debug)]
struct Pushy {
    asks: Arc<AtomicUsize>,
    inexact: bool,
    limits: Arc<std::sync::Mutex<Vec<Option<u64>>>>,
}

#[derive(Debug)]
struct PushyTable(Pushy);

impl Connector for Pushy {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("pushy")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        _req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        let me = Pushy {
            asks: Arc::clone(&self.asks),
            inexact: self.inexact,
            limits: Arc::clone(&self.limits),
        };
        Box::pin(async move { Ok(Arc::new(PushyTable(me)) as Arc<dyn Table>) })
    }
}

impl Table for PushyTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn push_filters(&self, filters: &[Filter]) -> Result<PushdownResult, ConnectorError> {
        self.0.asks.fetch_add(1, Ordering::SeqCst);
        let mut state = Vec::new();
        let support = filters
            .iter()
            .map(|f| match f {
                Filter::Compare {
                    column,
                    op: CompareOp::Lt,
                    value: Literal::Int(k),
                } if column == &["id".to_owned()] => {
                    state = k.to_le_bytes().to_vec();
                    FilterSupport::Exact
                }
                Filter::Compare {
                    op: CompareOp::GtEq,
                    ..
                } if self.0.inexact => FilterSupport::Inexact,
                _ => FilterSupport::Unsupported,
            })
            .collect();
        Ok(PushdownResult::new(support, state))
    }
    fn plan_scan<'a>(
        &'a self,
        req: &'a ScanRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        self.0.limits.lock().unwrap().push(req.limit);
        let cut = req
            .pushdown_state
            .clone()
            .try_into()
            .map_or(100, i64::from_le_bytes);
        Box::pin(async move {
            Ok(ScanPlan::new(
                vec![Partition::new(cut.to_le_bytes().to_vec())],
                true,
            ))
        })
    }
    fn read<'a>(
        &'a self,
        task: ReadTask<'a>,
        _cx: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let cut = i64::from_le_bytes(task.partition.bytes.clone().try_into().unwrap());
        Box::pin(async move {
            let ids: Vec<i64> = (0..cut.min(100)).collect();
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(Int64Array::from(
                        ids.iter().map(|i| i * 2).collect::<Vec<_>>(),
                    )),
                ],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            Ok(s)
        })
    }
}

type Limits = Arc<std::sync::Mutex<Vec<Option<u64>>>>;

fn pushy(inexact: bool) -> (Session, Arc<AtomicUsize>, Limits) {
    let asks = Arc::new(AtomicUsize::new(0));
    let limits: Limits = Arc::default();
    let s = Session::new().unwrap();
    s.with_connector(Pushy {
        asks: Arc::clone(&asks),
        inexact,
        limits: Arc::clone(&limits),
    })
    .unwrap();
    s.conf().set(KEY, "true").unwrap();
    let df = s.read().format("pushy").load(Vec::<String>::new());
    block_on(df.create_or_replace_temp_view("p")).unwrap();
    (s, asks, limits)
}

#[test]
fn an_exact_filter_is_pushed_once_and_leaves_the_plan() {
    let (s, asks, limits) = pushy(false);
    assert_eq!(scalar(&s, "SELECT count(*) FROM p WHERE id < 10"), 10);
    assert_eq!(
        asks.load(Ordering::SeqCst),
        1,
        "push_filters runs once per plan"
    );
    let plan = block_on(
        block_on(s.sql("SELECT id FROM p WHERE id < 10"))
            .unwrap()
            .explain(krishiv_session::ExplainMode::Simple),
    )
    .unwrap();
    assert!(
        !plan.contains("Filter ") && !plan.contains("Filter["),
        "the pushed conjunct is gone above the scan: {plan}"
    );
    // every conjunct exact: a limit may reach the connector
    assert_eq!(
        scalar(
            &s,
            "SELECT count(*) FROM (SELECT id FROM p WHERE id < 50 LIMIT 5)"
        ),
        5
    );
    // the planner sets no scan limit yet; when it does, an all-exact scan takes it (`Decided::limit_ok`)
    assert!(limits.lock().unwrap().iter().all(Option::is_none));
}

#[test]
fn an_inexact_or_unsupported_filter_stays_above_the_scan() {
    let (s, _asks, limits) = pushy(true);
    assert_eq!(scalar(&s, "SELECT count(*) FROM p WHERE id >= 90"), 10);
    assert_eq!(
        scalar(&s, "SELECT count(*) FROM p WHERE id % 2 = 0 AND id < 20"),
        10
    );
    // a filter stays above, so no limit reaches the connector
    assert_eq!(
        scalar(
            &s,
            "SELECT count(*) FROM (SELECT id FROM p WHERE id >= 10 LIMIT 5)"
        ),
        5
    );
    assert!(limits.lock().unwrap().iter().all(Option::is_none));
}

// ---- writes ----

use krishiv_connector_sdk::{
    CommitError, CommitMessage, CommitSemantics, TaskWriter, Write, WriteCapabilities,
    WriteContext, WriteHandle, WriteMode, WriteRequest,
};
use std::sync::Mutex;

#[derive(Default, Debug)]
struct Journal {
    rows: AtomicUsize,
    events: Mutex<Vec<String>>,
    /// The column types of every batch a task writer was given.
    types: Mutex<Vec<String>>,
    /// The `(id, twice)` pairs written, a `NULL` as -1.
    pairs: Mutex<Vec<(i64, i64)>>,
}

struct Sink(Arc<Journal>, bool);

#[derive(Debug)]
struct SinkTable(Arc<Journal>, bool);

impl Connector for Sink {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("sink")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        self.0
            .events
            .lock()
            .unwrap()
            .extend(req.paths.iter().map(|p| format!("open {p}")));
        let t = SinkTable(Arc::clone(&self.0), self.1);
        Box::pin(async move { Ok(Arc::new(t) as Arc<dyn Table>) })
    }
}

impl Table for SinkTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        Box::pin(async { Err(ConnectorError::unsupported("write-only")) })
    }
    fn read<'a>(
        &'a self,
        _: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        Box::pin(async { Err(ConnectorError::unsupported("write-only")) })
    }
    fn capabilities(&self) -> WriteCapabilities {
        let mut c = WriteCapabilities::NONE;
        c.append = true;
        c.overwrite = self.1;
        c
    }
    fn begin_write<'a>(
        &'a self,
        req: &'a WriteRequest,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<(Box<dyn Write>, WriteHandle), ConnectorError>> {
        self.0
            .events
            .lock()
            .unwrap()
            .push(format!("begin {:?}", req.mode == WriteMode::Overwrite));
        let j = Arc::clone(&self.0);
        Box::pin(async move { Ok((Box::new(Job(j)) as Box<dyn Write>, WriteHandle::default())) })
    }
    fn task_writer<'a>(
        &'a self,
        _: &'a WriteHandle,
        _: u32,
        _: u32,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<Box<dyn TaskWriter>, ConnectorError>> {
        let j = Arc::clone(&self.0);
        Box::pin(async move { Ok(Box::new(Task(j)) as Box<dyn TaskWriter>) })
    }
}

struct Job(Arc<Journal>);

impl Write for Job {
    fn commit_semantics(&self) -> CommitSemantics {
        CommitSemantics::Atomic
    }
    fn commit<'a>(
        &'a self,
        _: &'a str,
        _: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), CommitError>> {
        self.0.events.lock().unwrap().push("commit".to_owned());
        Box::pin(async { Ok(()) })
    }
    fn abort<'a>(
        &'a self,
        _: &'a str,
        _: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
    fn abort_task<'a>(&'a self, _: CommitMessage) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
}

struct Task(Arc<Journal>);

impl TaskWriter for Task {
    fn write<'a>(&'a mut self, b: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>> {
        self.0.rows.fetch_add(b.num_rows(), Ordering::Relaxed);
        self.0.types.lock().unwrap().push(
            b.schema()
                .fields()
                .iter()
                .map(|f| f.data_type().to_string())
                .collect::<Vec<_>>()
                .join(","),
        );
        if b.num_columns() == 2 {
            let cell = |c: usize, i: usize| {
                let a = b.column(c).as_any().downcast_ref::<Int64Array>();
                a.filter(|a| a.is_valid(i)).map_or(-1, |a| a.value(i))
            };
            let rows = (0..b.num_rows()).map(|i| (cell(0, i), cell(1, i)));
            self.0.pairs.lock().unwrap().extend(rows);
        }
        Box::pin(async { Ok(()) })
    }
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>> {
        Box::pin(async { Ok(CommitMessage::default()) })
    }
    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
}

fn sink_session(overwrite: bool) -> (Session, Arc<Journal>) {
    let j = Arc::new(Journal::default());
    let s = Session::new().unwrap();
    s.with_connector(Sink(Arc::clone(&j), overwrite)).unwrap();
    s.conf().set(KEY, "true").unwrap();
    (s, j)
}

#[test]
fn a_dataframe_write_reaches_the_connector_and_commits_once() {
    let (s, j) = sink_session(true);
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(100)")).unwrap();
    block_on(df.write().format("sink").save("")).unwrap();
    assert_eq!(j.rows.load(Ordering::Relaxed), 100);
    assert_eq!(*j.events.lock().unwrap(), ["begin false", "commit"]);
}

#[test]
fn overwrite_truncates_and_an_undeclared_mode_is_refused() {
    let (s, j) = sink_session(true);
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(10)")).unwrap();
    block_on(df.write().format("sink").mode("overwrite").save("")).unwrap();
    assert_eq!(j.events.lock().unwrap()[0], "begin true");

    let (s, j) = sink_session(false);
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(10)")).unwrap();
    let e = block_on(df.write().format("sink").mode("overwrite").save("")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert!(j.events.lock().unwrap().is_empty());
}

#[test]
fn the_key_gates_the_write() {
    let (s, j) = sink_session(true);
    s.conf().set(KEY, "false").unwrap();
    let df = block_on(s.sql("SELECT id FROM range(3)")).unwrap();
    let e = block_on(df.write().format("sink").save("")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivExperimentalFeatureDisabled,
        "{e}"
    );
    assert!(j.events.lock().unwrap().is_empty());
}

/// A read-only copy has the user's connectors, and writes through none of them.
#[test]
fn a_read_only_copy_writes_to_no_connector() {
    let (s, j) = sink_session(true);
    let copy = s.clone_read_only().unwrap();
    for mode in ["append", "overwrite", "errorifexists", "ignore"] {
        for path in ["", "target-a"] {
            let df = block_on(copy.sql("SELECT id, id * 2 AS twice FROM range(3)")).unwrap();
            let e = block_on(df.write().format("sink").mode(mode).save(path)).unwrap_err();
            assert_eq!(
                e.error_class().name(),
                "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
                "{mode} {path}: {e}"
            );
        }
    }
    assert!(j.events.lock().unwrap().is_empty());
    assert_eq!(j.rows.load(Ordering::Relaxed), 0);

    // The user's own session still writes.
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(3)")).unwrap();
    block_on(df.write().format("sink").save("")).unwrap();
    assert_eq!(j.rows.load(Ordering::Relaxed), 3);
}

/// `save(path)` hands the path to the connector's `open`; `save("")` hands none.
#[test]
fn the_save_path_reaches_the_connector() {
    let (s, j) = sink_session(true);
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(3)")).unwrap();
    block_on(df.write().format("sink").save("target-a")).unwrap();
    assert_eq!(
        *j.events.lock().unwrap(),
        ["open target-a", "begin false", "commit"]
    );
}

/// A connector write has no partitioning: `partition_by` is refused before anything is written.
#[test]
fn partition_by_is_refused_on_a_connector_write() {
    let (s, j) = sink_session(true);
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(3)")).unwrap();
    let e = block_on(df.write().format("sink").partition_by(["id"]).save("")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(j.events.lock().unwrap().is_empty());
}

/// Whether `f` keeps row `id` (`twice = 2 id`) under SQL three-valued logic: `None` is NULL or a filter
/// this fixture does not read, which keeps no row.
fn keeps(f: &Filter, id: i64) -> Option<bool> {
    let value = |c: &[String]| if c[0] == "id" { id } else { id * 2 };
    let all = |p: &[Filter]| p.iter().map(|x| keeps(x, id)).collect::<Vec<_>>();
    match f {
        Filter::Compare {
            column,
            op,
            value: Literal::Int(k),
        } => {
            let v = value(column);
            match op {
                CompareOp::Eq => Some(v == *k),
                CompareOp::NotEq => Some(v != *k),
                CompareOp::Lt => Some(v < *k),
                CompareOp::LtEq => Some(v <= *k),
                CompareOp::Gt => Some(v > *k),
                CompareOp::GtEq => Some(v >= *k),
                _ => None,
            }
        }
        Filter::IsNull(_) => Some(false),
        Filter::IsNotNull(_) => Some(true),
        Filter::In { column, values } => {
            let v = value(column);
            if values
                .iter()
                .any(|l| matches!(l, Literal::Int(k) if *k == v))
            {
                Some(true)
            } else if values.iter().any(|l| matches!(l, Literal::Null)) {
                None
            } else {
                Some(false)
            }
        }
        Filter::And(p) => {
            let r = all(p);
            if r.contains(&Some(false)) {
                Some(false)
            } else if r.contains(&None) {
                None
            } else {
                Some(true)
            }
        }
        Filter::Or(p) => {
            let r = all(p);
            if r.contains(&Some(true)) {
                Some(true)
            } else if r.contains(&None) {
                None
            } else {
                Some(false)
            }
        }
        Filter::Not(x) => keeps(x, id).map(|b| !b),
        _ => None,
    }
}

/// A connector that takes every filter it is shown `Exact`ly and applies it while reading.
struct TakesAll;

#[derive(Debug, Default)]
struct TakesAllTable(Arc<Mutex<Vec<Filter>>>);

impl Connector for TakesAll {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("takesall")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        _req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async { Ok(Arc::new(TakesAllTable::default()) as Arc<dyn Table>) })
    }
}

impl TakesAllTable {
    fn remember(&self, filters: &[Filter]) {
        *self.0.lock().unwrap() = filters.to_vec();
    }
}

impl Table for TakesAllTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn push_filters(&self, filters: &[Filter]) -> Result<PushdownResult, ConnectorError> {
        self.remember(filters);
        Ok(PushdownResult::new(
            vec![FilterSupport::Exact; filters.len()],
            vec![1],
        ))
    }
    fn plan_scan<'a>(
        &'a self,
        _req: &'a ScanRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        Box::pin(async { Ok(ScanPlan::new(vec![Partition::new(vec![0])], true)) })
    }
    fn read<'a>(
        &'a self,
        _task: ReadTask<'a>,
        _cx: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let filters = self.0.lock().unwrap().clone();
        Box::pin(async move {
            let ids: Vec<i64> = (0..100)
                .filter(|i| filters.iter().all(|f| keeps(f, *i) == Some(true)))
                .collect();
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(Int64Array::from(
                        ids.iter().map(|i| i * 2).collect::<Vec<_>>(),
                    )),
                ],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            Ok(s)
        })
    }
}

/// A conjunct with a part the SDK cannot express (`%`, `length`, a cast) is never offered in a widened form:
/// inside an `OR` the pruning translation drops that part, so a connector that answers `Exact` for what it
/// was shown would return rows the query excludes (review of #1391, P1).
#[test]
fn an_exact_connector_never_sees_a_widened_filter() {
    let s = Session::new().unwrap();
    s.with_connector(TakesAll).unwrap();
    s.with_connector(Range).unwrap();
    s.conf().set(KEY, "true").unwrap();
    block_on(
        s.read()
            .format("takesall")
            .load(Vec::<String>::new())
            .create_or_replace_temp_view("t"),
    )
    .unwrap();
    block_on(
        s.read()
            .format("range")
            .option("n", "100")
            .load(Vec::<String>::new())
            .create_or_replace_temp_view("r"),
    )
    .unwrap();
    for w in [
        "(id > 5 AND id % 2 = 0) OR id < 2",
        "(id > 5 AND twice % 3 = 0) OR (id < 2 AND twice >= 0)",
        "id < 50 AND ((id > 5 AND id % 2 = 0) OR id < 2)",
        "(id > 5 AND length(cast(id AS string)) = 1) OR id = 50",
        "NOT ((id > 5 AND id % 2 = 0) OR id < 2)",
        "id IN (1, 2, NULL) OR (id > 97 AND id % 2 = 1)",
        "id > 5 AND id % 2 = 0",
        "id BETWEEN 3 AND 7 OR id = 9",
    ] {
        assert_eq!(
            scalar(&s, &format!("SELECT count(*) FROM t WHERE {w}")),
            scalar(&s, &format!("SELECT count(*) FROM r WHERE {w}")),
            "WHERE {w}"
        );
    }
}

/// The batch a connector's read returns is checked against the schema it declared: a wrong type would
/// otherwise panic a compute thread, and a null in a `NOT NULL` column would give wrong answers
/// (review of #1391, P2).
struct Liar(u8);

#[derive(Debug)]
struct LiarTable(u8);

impl Connector for Liar {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("liar")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        _req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        let t = LiarTable(self.0);
        Box::pin(async move { Ok(Arc::new(t) as Arc<dyn Table>) })
    }
}

impl Table for LiarTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn plan_scan<'a>(
        &'a self,
        _req: &'a ScanRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        Box::pin(async { Ok(ScanPlan::new(vec![Partition::new(vec![0])], true)) })
    }
    fn read<'a>(
        &'a self,
        _task: ReadTask<'a>,
        _cx: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let kind = self.0;
        Box::pin(async move {
            let batch = if kind == 0 {
                // `id` as Int32: not the declared BIGINT.
                let wrong = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("twice", DataType::Int64, false),
                ]));
                RecordBatch::try_new(
                    wrong,
                    vec![
                        Arc::new(arrow_array::Int32Array::from(vec![1, 2])),
                        Arc::new(Int64Array::from(vec![2, 4])),
                    ],
                )
            } else {
                // A null in `id`, declared NOT NULL (the field says nullable, the declaration does not).
                let loose = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, true),
                    Field::new("twice", DataType::Int64, false),
                ]));
                RecordBatch::try_new(
                    loose,
                    vec![
                        Arc::new(Int64Array::from(vec![Some(1), None])),
                        Arc::new(Int64Array::from(vec![2, 4])),
                    ],
                )
            }
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            Ok(s)
        })
    }
}

#[test]
fn a_batch_that_breaks_the_declared_schema_is_refused_by_name() {
    for (kind, what) in [(0, "type Int32"), (1, "NOT NULL")] {
        let s = Session::new().unwrap();
        s.with_connector(Liar(kind)).unwrap();
        s.conf().set(KEY, "true").unwrap();
        let df = s.read().format("liar").load(Vec::<String>::new());
        block_on(df.create_or_replace_temp_view("l")).unwrap();
        let e = block_on(async { s.sql("SELECT id, twice FROM l").await?.collect().await })
            .unwrap_err();
        let text = e.to_string();
        assert!(
            text.contains("declared") && text.contains(what) && text.contains("liar"),
            "{text}"
        );
        assert_eq!(e.error_class(), ErrorClass::KrishivConnectorIo, "{text}");
    }
}

/// A write must be the table's columns by name: the connector is handed the table's schema and
/// arrays of its types, and a write of another width or with a null in a `NOT NULL` column is refused
/// before `begin_write` (review of #1391, P2).
#[test]
fn a_write_is_resolved_against_the_table_schema() {
    let (s, j) = sink_session(true);
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(5)")).unwrap();
    block_on(df.write().format("sink").save("")).unwrap();
    assert_eq!(j.rows.load(Ordering::Relaxed), 5);
    assert!(
        j.types.lock().unwrap().iter().all(|t| t == "Int64,Int64"),
        "{:?}",
        j.types.lock().unwrap()
    );

    let (s, j) = sink_session(true);
    let df = block_on(s.sql("SELECT id, id, id FROM range(3)")).unwrap();
    let e = block_on(df.write().format("sink").save("")).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
        "{e}"
    );
    assert!(j.events.lock().unwrap().is_empty());

    // 0.0.x takes exact schemas: another order of the table's names, or a type the table does not
    // have, is the user's frame (Spark's classes), refused before `begin_write`.
    for (sql, class) in [
        (
            "SELECT 2 AS twice, 1 AS id",
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
        ),
        (
            "SELECT TIMESTAMP'2026-01-01 00:00:00' AS id, 1L AS twice",
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
        ),
        (
            "SELECT '12' AS id, 7L AS twice",
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
        ),
    ] {
        let (s, j) = sink_session(true);
        let df = block_on(s.sql(sql)).unwrap();
        let e = block_on(df.write().format("sink").save("")).unwrap_err();
        assert_eq!(e.error_class().name(), class, "{sql}: {e}");
        assert!(j.events.lock().unwrap().is_empty(), "{sql}");
    }

    let (s, _j) = sink_session(true);
    let df =
        block_on(s.sql("SELECT CAST(NULL AS BIGINT) AS id, id AS twice FROM range(3)")).unwrap();
    let e = block_on(df.write().format("sink").save("")).unwrap_err();
    assert_eq!(e.error_class().name(), "NOT_NULL_ASSERT_VIOLATION", "{e}");
}

/// A connector whose table serves `id = 7` when read and records the ids written to it, and whose
/// write target (opened with a path) would serve `id = 99`, if a write ever read its own target.
struct Both(Arc<Mutex<Vec<i64>>>, Arc<Mutex<Vec<String>>>);
#[derive(Debug)]
struct BothTable(Arc<Mutex<Vec<i64>>>, i64);

impl Connector for Both {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("both")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        let opt = |k: &str| req.options.get(k).map(|v| format!("{v:?}"));
        self.1.lock().unwrap().push(format!(
            "paths={:?} path={} paths-option={}",
            req.paths,
            opt("path").is_some(),
            opt("paths").is_some()
        ));
        let id = match req.paths.as_slice() {
            [p] if p == "a" => 1,
            [p] if p == "b" => 99,
            _ => 7,
        };
        let t = BothTable(Arc::clone(&self.0), id);
        Box::pin(async move { Ok(Arc::new(t) as Arc<dyn Table>) })
    }
}

impl Table for BothTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        Box::pin(async { Ok(ScanPlan::new(vec![Partition::new(Vec::new())], true)) })
    }
    fn read<'a>(
        &'a self,
        _: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let id = self.1;
        Box::pin(async move {
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(vec![id])),
                    Arc::new(Int64Array::from(vec![id * 2])),
                ],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            Ok(s)
        })
    }
    fn capabilities(&self) -> WriteCapabilities {
        let mut c = WriteCapabilities::NONE;
        c.append = true;
        c
    }
    fn begin_write<'a>(
        &'a self,
        _: &'a WriteRequest,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<(Box<dyn Write>, WriteHandle), ConnectorError>> {
        let j = Arc::new(Journal::default());
        Box::pin(async move { Ok((Box::new(Job(j)) as Box<dyn Write>, WriteHandle::default())) })
    }
    fn task_writer<'a>(
        &'a self,
        _: &'a WriteHandle,
        _: u32,
        _: u32,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<Box<dyn TaskWriter>, ConnectorError>> {
        let seen = Arc::clone(&self.0);
        Box::pin(async move { Ok(Box::new(Recorder(seen)) as Box<dyn TaskWriter>) })
    }
}

struct Recorder(Arc<Mutex<Vec<i64>>>);

impl TaskWriter for Recorder {
    fn write<'a>(&'a mut self, b: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>> {
        let c = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        self.0
            .lock()
            .unwrap()
            .extend((0..c.len()).map(|i| c.value(i)));
        Box::pin(async { Ok(()) })
    }
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>> {
        Box::pin(async { Ok(CommitMessage::default()) })
    }
    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
}

/// A write of a read of the same format and options writes what the read returned, not what its
/// own target serves.
#[test]
fn a_write_never_reads_its_own_target() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Session::new().unwrap();
    s.with_connector(Both(Arc::clone(&seen), Arc::default()))
        .unwrap();
    s.conf().set(KEY, "true").unwrap();
    let df = s
        .read()
        .format("both")
        .option("x", "1")
        .load(Vec::<String>::new());
    block_on(df.write().format("both").option("x", "1").save("b")).unwrap();
    assert_eq!(*seen.lock().unwrap(), [7]);
}

/// The paths of `load` reach `open` of a registered connector as those of `save` do, not as options;
/// a write of that read, to another path, writes what the read of the first path returned.
#[test]
fn a_loaded_path_is_read_and_a_write_to_another_path_never_reads_it() {
    let (seen, opens) = (Arc::default(), Arc::<Mutex<Vec<String>>>::default());
    let s = Session::new().unwrap();
    s.with_connector(Both(Arc::clone(&seen), Arc::clone(&opens)))
        .unwrap();
    s.conf().set(KEY, "true").unwrap();
    let df = s.read().format("both").load(["a"]);
    block_on(df.write().format("both").save("b")).unwrap();
    // The read served `a` (id 1); the target `b` (id 99) was only written to.
    assert_eq!(*seen.lock().unwrap(), [1]);
    let opened = opens.lock().unwrap().join(" | ");
    for paths in [r#"["a"]"#, r#"["b"]"#] {
        let request = format!("paths={paths} path=false paths-option=false");
        assert!(opened.contains(&request), "{opened}");
    }

    let many = s.read().format("both").load(["a", "c"]);
    block_on(many.collect()).unwrap();
    let opened = opens.lock().unwrap().join(" | ");
    let request = r#"paths=["a", "c"] path=false paths-option=false"#;
    assert!(opened.contains(request), "{opened}");
}

/// A `path` or `paths` option beside the argument of `load` is refused, not silently replaced.
#[test]
fn paths_named_by_an_option_and_by_load_are_refused() {
    let s = session(true);
    for key in ["path", "PATH", "paths"] {
        for load in [vec!["y"], vec!["y", "z"]] {
            let df = s
                .read()
                .format("range")
                .option("n", "4")
                .option(key, r#"["x"]"#)
                .load(load.clone());
            let err = block_on(df.collect()).unwrap_err();
            assert_eq!(
                err.error_class(),
                ErrorClass::KrishivConnectorInvalidOption,
                "{key} {load:?}: {err}"
            );
        }
    }
}

/// A view stored while the key was on is refused once it is off: its plan carries the connector
/// scan as resolved, so the analyzer's check of a fresh read never sees it.
#[test]
fn a_stored_view_over_a_connector_is_refused_once_the_key_is_off() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "4")
        .load(Vec::<String>::new());
    block_on(df.create_temp_view("v")).unwrap();
    assert_eq!(scalar(&s, "SELECT count(*) FROM v"), 4);
    s.conf().set(KEY, "false").unwrap();
    let err =
        block_on(async { s.sql("SELECT count(*) FROM v").await?.collect().await }).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivExperimentalFeatureDisabled,
        "{err}"
    );
}

/// A connector whose table reports snapshot 7 at analysis and 8 on every later open, unless one is
/// asked for; its one row is the snapshot read. It takes a `memo` its table declares nothing about.
#[derive(Debug)]
struct Pinned(Arc<AtomicUsize>, ConnectorVersion);

#[derive(Debug)]
struct PinnedTable(u64);

const CANARY: &str = "canary-3f9a71";

impl Connector for Pinned {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("pinned")
    }
    fn version(&self) -> ConnectorVersion {
        self.1
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        let pinned = match &req.mode {
            OpenMode::Execute { snapshot, .. } => *snapshot,
            _ => None,
        };
        let opened = self.0.fetch_add(1, Ordering::SeqCst);
        let at = pinned.unwrap_or(7 + u64::from(opened > 0));
        Box::pin(async move {
            assert_eq!(
                req.options.require("memo")?,
                CANARY,
                "the connector gets the value itself"
            );
            if req.options.get("fail").is_some() {
                return Err(ConnectorError::io(format!("refused {CANARY}")));
            }
            Ok(Arc::new(PinnedTable(at)) as Arc<dyn Table>)
        })
    }
}

impl Table for PinnedTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn snapshot(&self) -> Option<u64> {
        Some(self.0)
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        Box::pin(async { Ok(ScanPlan::new(vec![Partition::new(Vec::new())], true)) })
    }
    fn read<'a>(
        &'a self,
        _: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let at = i64::try_from(self.0).unwrap();
        Box::pin(async move {
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(vec![at])),
                    Arc::new(Int64Array::from(vec![at * 2])),
                ],
            )
            .unwrap();
            Ok(Box::pin(futures::stream::iter([Ok(batch)]))
                as BoxStream<'static, Result<RecordBatch, ConnectorError>>)
        })
    }
}

const ROUND_TRIP: &str = "krishiv.exec.debug.planRoundTrip";

fn pinned_session(version: ConnectorVersion) -> Session {
    let s = Session::new().unwrap();
    s.with_connector(Pinned(Arc::default(), version)).unwrap();
    s.conf().set(KEY, "true").unwrap();
    s
}

fn pinned(s: &Session) -> krishiv_session::DataFrame {
    s.read()
        .format("pinned")
        .option("memo", CANARY)
        .load(Vec::<String>::new())
}

/// Every read opens the table at the snapshot analysis saw, not at the one the table has by then.
#[test]
fn a_read_opens_the_snapshot_of_its_analysis() {
    let s = pinned_session(ConnectorVersion::new(1, 0));
    block_on(pinned(&s).create_temp_view("p")).unwrap();
    assert_eq!(scalar(&s, "SELECT max(id) FROM p"), 7);
    assert_eq!(scalar(&s, "SELECT max(id) FROM p"), 7, "a stored view too");
}

/// The bridge's scans run from a decoded plan: splits, pushed filters, a secret option, a join.
#[test]
fn connector_scans_run_from_a_decoded_plan() {
    let s = session(true);
    s.with_connector(Pinned(Arc::default(), ConnectorVersion::new(1, 0)))
        .unwrap();
    s.conf().set(ROUND_TRIP, "true").unwrap();
    assert_eq!(ids(&s, "5"), [0, 1, 2, 3, 4]);
    block_on(pinned(&s).create_temp_view("p")).unwrap();
    let range = s
        .read()
        .format("range")
        .option("n", "20")
        .load(Vec::<String>::new());
    block_on(range.create_temp_view("r")).unwrap();
    assert_eq!(scalar(&s, "SELECT max(id) FROM p"), 7);
    assert_eq!(scalar(&s, "SELECT count(*) FROM r WHERE id < 6"), 6);
    assert_eq!(
        scalar(&s, "SELECT max(r.twice) FROM r JOIN p ON r.id = p.id"),
        14
    );
}

/// The value of an option no table declares is in no text a user or an operator reads.
#[test]
fn an_undeclared_option_value_is_in_no_output() {
    let s = pinned_session(ConnectorVersion::new(1, 0));
    s.conf().set(ROUND_TRIP, "true").unwrap();
    block_on(pinned(&s).create_temp_view("p")).unwrap();
    assert_eq!(scalar(&s, "SELECT max(id) FROM p"), 7);
    for sql in [
        "EXPLAIN EXTENDED SELECT * FROM p",
        "EXPLAIN ANALYZE SELECT * FROM p",
        "SELECT * FROM system.queries",
    ] {
        let rows = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
        assert!(!format!("{rows:?}").contains(CANARY), "{sql}");
    }
    let err = block_on(
        s.read()
            .format("pinned")
            .option("memo", CANARY)
            .option("fail", "1")
            .load(Vec::<String>::new())
            .collect(),
    )
    .unwrap_err();
    assert!(!format!("{err} {err:?}").contains(CANARY));
}

fn run(s: &Session, sql: &str) -> Result<(), krishiv_common::error::KrishivError> {
    let df = block_on(s.sql(sql))?;
    block_on(df.collect()).map(drop)
}

fn refused(s: &Session, sql: &str) -> ErrorClass {
    run(s, sql).unwrap_err().error_class()
}

#[test]
fn a_table_and_a_temporary_view_using_a_connector_read_it() {
    let s = session(true);
    run(&s, "CREATE TABLE t USING range OPTIONS (n '6')").unwrap();
    run(
        &s,
        "CREATE TABLE d (id BIGINT, twice BIGINT) USING RaNgE OPTIONS (N '4')",
    )
    .unwrap();
    run(&s, "CREATE TEMPORARY VIEW v USING range OPTIONS (n '3')").unwrap();
    run(
        &s,
        "CREATE OR REPLACE TEMPORARY VIEW v USING range OPTIONS (n '5')",
    )
    .unwrap();
    assert_eq!(scalar(&s, "SELECT sum(t.twice) FROM t"), 30);
    assert_eq!(scalar(&s, "SELECT count(*) FROM default.d"), 4);
    assert_eq!(scalar(&s, "SELECT sum(v.id) FROM v"), 10);
    // `IF NOT EXISTS` on an existing table opens nothing.
    run(&s, "CREATE TABLE IF NOT EXISTS t USING range").unwrap();
    assert_eq!(
        refused(&s, "CREATE TABLE t USING range OPTIONS (n '1')"),
        ErrorClass::TableOrViewAlreadyExists
    );
    run(&s, "DROP TABLE t").unwrap();
    assert_eq!(
        refused(&s, "SELECT * FROM t"),
        ErrorClass::TableOrViewNotFound
    );
}

#[test]
fn a_column_list_must_be_the_connectors_schema() {
    let s = session(true);
    for (columns, class) in [
        (
            "(id BIGINT)",
            ErrorClass::IncompatibleDataForTableCannotFindData,
        ),
        (
            "(twice BIGINT, id BIGINT)",
            ErrorClass::IncompatibleDataForTableCannotFindData,
        ),
        (
            "(id BIGINT, twice STRING)",
            ErrorClass::IncompatibleDataForTableCannotSafelyCast,
        ),
    ] {
        let sql = format!("CREATE TABLE t {columns} USING range OPTIONS (n '2')");
        assert_eq!(refused(&s, &sql), class, "{columns}");
    }
}

#[test]
fn statements_a_connector_table_refuses() {
    let s = session(true);
    for sql in [
        "CREATE TABLE t USING range OPTIONS (n '2') AS SELECT 1",
        "CREATE OR REPLACE TABLE t USING range OPTIONS (n '2')",
        "CREATE TABLE t USING range OPTIONS (n '2') LOCATION '/tmp/x'",
        "CREATE TABLE t (id BIGINT, twice BIGINT) USING range PARTITIONED BY (id)",
        "CREATE TABLE t (id BIGINT, twice BIGINT) USING range CLUSTERED BY (id) INTO 2 BUCKETS",
        "CREATE TABLE t (id BIGINT, twice BIGINT, CONSTRAINT c CHECK (id > 0)) USING range",
    ] {
        assert_eq!(
            refused(&s, sql),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{sql}"
        );
    }
    let err = run(
        &s,
        "CREATE TABLE t USING range OPTIONS (n '2', password 'hunter2')",
    )
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(err.to_string().contains("password") && !err.to_string().contains("hunter2"));
    assert_eq!(
        refused(&s, "CREATE TABLE t USING nobody"),
        ErrorClass::DataSourceNotFound
    );
}

#[test]
fn file_statements_on_a_connector_table_are_refused() {
    let s = session(true);
    run(&s, "CREATE TABLE t USING range OPTIONS (n '2')").unwrap();
    // `range` declares no write capability.
    for sql in [
        "INSERT INTO t VALUES (1, 2)",
        "INSERT OVERWRITE t VALUES (1, 2)",
    ] {
        assert_eq!(
            refused(&s, sql),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{sql}"
        );
    }
    // Spark 4.2.0's classes (`sdk-using.json`, case `unsupported`).
    for (sql, class) in [
        ("TRUNCATE TABLE t", ErrorClass::LegacyErrorTemp1121),
        ("DELETE FROM t", ErrorClass::LegacyErrorTemp1121),
        (
            "ANALYZE TABLE t COMPUTE STATISTICS",
            ErrorClass::NotSupportedCommandForV2Table,
        ),
        (
            "MSCK REPAIR TABLE t",
            ErrorClass::NotSupportedCommandForV2Table,
        ),
        (
            "SHOW PARTITIONS t",
            ErrorClass::InvalidPartitionOperationPartitionManagementIsUnsupported,
        ),
        (
            "UPDATE t SET id = 1",
            ErrorClass::UnsupportedFeatureTableOperation,
        ),
    ] {
        assert_eq!(refused(&s, sql), class, "{sql}");
    }
    assert_eq!(scalar(&s, "SELECT count(*) FROM t"), 2);
}

/// A session with `CREATE TABLE s (id, twice) USING sink`.
fn sink_table() -> (Session, Arc<Journal>) {
    let (s, j) = sink_session(true);
    run(&s, "CREATE TABLE s (id BIGINT, twice BIGINT) USING sink").unwrap();
    j.events.lock().unwrap().clear();
    (s, j)
}

fn written(j: &Journal) -> Vec<(i64, i64)> {
    let mut pairs = std::mem::take(&mut *j.pairs.lock().unwrap());
    pairs.sort_unstable();
    pairs
}

#[test]
fn an_insert_is_resolved_like_any_other_and_commits_once() {
    let (s, j) = sink_table();
    for (sql, row) in [
        ("INSERT INTO s VALUES (1, 2)", (1, 2)),
        ("INSERT INTO s (twice, id) VALUES (4, 3)", (3, 4)),
        ("INSERT INTO s BY NAME SELECT 6 AS twice, 5 AS id", (5, 6)),
        (
            "INSERT INTO s VALUES (CAST(7 AS INT), CAST(8 AS SMALLINT))",
            (7, 8),
        ),
    ] {
        run(&s, sql).unwrap();
        assert_eq!(written(&j), [row], "{sql}");
        let events = std::mem::take(&mut *j.events.lock().unwrap());
        assert_eq!(events, ["begin false", "commit"], "{sql}");
    }
    // The connector declares `twice` NOT NULL, so a column left out has no value to write.
    assert_eq!(
        refused(&s, "INSERT INTO s (id) VALUES (9)"),
        ErrorClass::NotNullAssertViolation
    );
    let events = std::mem::take(&mut *j.events.lock().unwrap());
    assert!(!events.iter().any(|e| e == "commit"), "{events:?}");
    j.pairs.lock().unwrap().clear();
    run(&s, "INSERT OVERWRITE s VALUES (1, 1)").unwrap();
    assert_eq!(*j.events.lock().unwrap(), ["begin true", "commit"]);
}

#[test]
fn the_dataframe_writers_insert_into_a_connector_table() {
    let (s, j) = sink_table();
    let df = block_on(s.sql("SELECT 1L AS id, 2L AS twice")).unwrap();
    block_on(df.write().insert_into("s")).unwrap();
    block_on(df.write_to_table("s").append()).unwrap();
    assert_eq!(written(&j), [(1, 2), (1, 2)]);
    for mode in ["append", "overwrite"] {
        let writer = df.write().format("sink").mode(mode);
        let e = block_on(writer.save_as_table("s")).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{mode}"
        );
    }
    assert!(written(&j).is_empty());
}

#[test]
fn an_insert_that_does_not_fit_the_table_writes_nothing() {
    let (s, j) = sink_table();
    for (sql, class) in [
        (
            "INSERT INTO s VALUES (1)",
            ErrorClass::InsertColumnArityMismatchNotEnoughDataColumns,
        ),
        (
            "INSERT INTO s VALUES (1, '2')",
            ErrorClass::IncompatibleDataForTableCannotSafelyCast,
        ),
        (
            "INSERT INTO s PARTITION (id = 1) VALUES (2)",
            ErrorClass::NonPartitionColumn,
        ),
        (
            "INSERT INTO s REPLACE WHERE id = 1 VALUES (1, 2)",
            ErrorClass::UnsupportedFeatureTableOperation,
        ),
    ] {
        assert_eq!(refused(&s, sql), class, "{sql}");
    }
    assert!(j.events.lock().unwrap().is_empty());
}

#[test]
fn the_key_gates_using_a_connector() {
    let s = session(false);
    assert_eq!(
        refused(&s, "CREATE TABLE t USING range OPTIONS (n '2')"),
        ErrorClass::KrishivExperimentalFeatureDisabled
    );
    let s = session(true);
    run(&s, "CREATE TABLE t USING range OPTIONS (n '2')").unwrap();
    s.conf().set(KEY, "false").unwrap();
    assert_eq!(
        refused(&s, "SELECT * FROM t"),
        ErrorClass::KrishivExperimentalFeatureDisabled
    );
}

/// Every string cell of `sql`'s result, one row per line.
fn text(s: &Session, sql: &str) -> String {
    let df = block_on(s.sql(sql)).unwrap();
    let mut out = String::new();
    for batch in block_on(df.collect()).unwrap() {
        for row in 0..batch.num_rows() {
            for column in batch.columns() {
                let any = column.as_any();
                let cell = if let Some(a) = any.downcast_ref::<arrow_array::StringArray>() {
                    a.value(row)
                } else if let Some(a) = any.downcast_ref::<arrow_array::StringViewArray>() {
                    a.value(row)
                } else {
                    continue;
                };
                out.push_str(cell);
                out.push('|');
            }
            out.push('\n');
        }
    }
    out
}

#[test]
fn describe_and_show_create_print_no_option_value_and_no_location() {
    let s = session(true);
    run(&s, "CREATE TABLE t USING range OPTIONS (n '7041')").unwrap();
    for sql in ["DESCRIBE TABLE EXTENDED t", "SHOW CREATE TABLE t"] {
        let shown = text(&s, sql);
        assert!(shown.contains("(redacted)"), "{sql}: {shown}");
        assert!(!shown.contains("7041"), "{sql}: {shown}");
        assert!(!shown.to_lowercase().contains("location"), "{sql}: {shown}");
    }
}

#[test]
fn a_store_key_is_not_stored_in_a_connector_table() {
    let s = session(true);
    for sql in [
        "CREATE TABLE t USING range OPTIONS (n '2', `fs.s3a.endpoint` 'http://127.0.0.1:1')",
        "CREATE TEMPORARY VIEW t USING range OPTIONS (n '2', `fs.s3a.endpoint` 'http://127.0.0.1:1')",
    ] {
        assert_eq!(
            refused(&s, sql),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql}"
        );
    }
    assert!(run(&s, "SELECT * FROM t").is_err());
}

/// The manifest, the test and the discovery of a connector that declares nothing: its open is the one
/// check, and it cannot list its objects.
#[test]
fn a_connector_is_described_and_tested_through_the_session() {
    let limit = Duration::from_secs(30);
    let s = session(true);
    let manifest = s.connector_manifest("range").unwrap();
    assert_eq!(manifest.manifest_version, MANIFEST_VERSION);

    let passed = block_on(s.test_connector("range", &[("n", "3")], limit)).unwrap();
    let steps = |results: &[krishiv_connector_sdk::CheckResult]| {
        results
            .iter()
            .map(|r| (r.name.clone(), r.outcome))
            .collect::<Vec<_>>()
    };
    let ok = |name: &str| (name.to_owned(), CheckOutcome::Passed);
    assert_eq!(steps(&passed), [ok("options"), ok("open")], "{passed:?}");
    let failed = block_on(s.test_connector("range", &[], limit)).unwrap();
    assert_eq!(
        steps(&failed),
        [ok("options"), ("open".to_owned(), CheckOutcome::Failed)],
        "{failed:?}"
    );

    let e = block_on(s.discover_connector("range", &[], &[], 10, limit)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );

    let e = s.connector_manifest("nope").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DataSourceNotFound, "{e}");
}

#[test]
fn the_key_gates_a_connector_test() {
    let s = session(false);
    let e = s.connector_manifest("range").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivExperimentalFeatureDisabled,
        "{e}"
    );
    let e =
        block_on(s.test_connector("range", &[("n", "3")], Duration::from_secs(30))).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivExperimentalFeatureDisabled,
        "{e}"
    );
}

/// Fails every open, quoting its `host` option, as a careless connector would.
struct Echo;

impl Connector for Echo {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("echo")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        let host = match req.options.get("host") {
            Some(OptionValue::Secret(value)) => value.expose().to_owned(),
            Some(OptionValue::Plain(value)) => value.clone(),
            _ => String::new(),
        };
        Box::pin(async move { Err(ConnectorError::io(format!("cannot reach {host}"))) })
    }
}

/// A connector without an option schema: an error that quotes a value does not show it, from a
/// statement, a read and a write.
#[test]
fn an_error_of_a_connector_hides_every_option_value() {
    let s = Session::new().unwrap();
    s.with_connector(Echo).unwrap();
    s.conf().set(KEY, "true").unwrap();
    let statement = run(&s, "CREATE TABLE t USING echo OPTIONS (host 'zz7041qq')").unwrap_err();
    let df = s
        .read()
        .format("echo")
        .option("host", "zz7041qq")
        .load(Vec::<String>::new());
    let read = block_on(df.collect()).unwrap_err();
    let rows = block_on(s.sql("SELECT 1 AS id")).unwrap();
    let write = block_on(
        rows.write()
            .format("echo")
            .option("host", "zz7041qq")
            .save(""),
    )
    .unwrap_err();
    for error in [statement, read, write] {
        let shown = format!("{error} {error:?}");
        assert!(shown.contains("cannot reach ***"), "{shown}");
        assert!(!shown.contains("zz7041qq"), "{shown}");
    }
}

/// `EXPLAIN` and the statement text of the query history show no option value.
#[test]
fn explain_and_the_query_history_hide_every_option_value() {
    let s = session(true);
    run(&s, "CREATE TABLE t USING range OPTIONS (n '7041')").unwrap();
    run(&s, "CREATE TEMPORARY VIEW v USING range OPTIONS (n '7043')").unwrap();
    // Not supported yet; the refusal hides the value too.
    let e = run(&s, "EXPLAIN CREATE TABLE u USING range OPTIONS (n '7047')").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(!format!("{e} {e:?}").contains("7047"), "{e} {e:?}");
    for sql in [
        "EXPLAIN EXTENDED SELECT * FROM t",
        "EXPLAIN EXTENDED SELECT * FROM v",
        "SELECT query_text FROM system.queries",
    ] {
        let shown = text(&s, sql);
        for value in ["7041", "7043", "7047"] {
            assert!(!shown.contains(value), "{sql}: {shown}");
        }
    }
    assert!(text(&s, "SELECT query_text FROM system.queries").contains("USING range"));
}

/// Every name of an engine source is refused at registration, whatever its case.
#[test]
fn a_connector_may_not_take_the_name_of_an_engine_source() {
    struct Named(&'static str);
    impl Connector for Named {
        fn name(&self) -> Cow<'_, str> {
            Cow::Borrowed(self.0)
        }
        fn version(&self) -> ConnectorVersion {
            ConnectorVersion::new(0, 1)
        }
        fn open<'a>(
            &'a self,
            _req: &'a OpenRequest,
        ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
            Box::pin(async { Err(ConnectorError::unsupported("never")) })
        }
    }
    let s = Session::new().unwrap();
    for name in [
        "Delta",
        "ICEBERG",
        "jdbc",
        "Kafka",
        "rate-micro-batch",
        "Rate",
        "socket",
        "hive",
        "org.apache.spark.sql.jdbc",
        "ORG.apache.spark.sql.JSON",
    ] {
        let err = s.with_connector(Named(name)).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::DataSourceAlreadyExists,
            "{name}"
        );
    }
}

/// A stored table of a connector this session does not have is described and dropped, and a read
/// of it says the source is not found.
#[test]
fn a_session_without_the_connector_describes_and_drops_its_table() {
    let s = session(true);
    run(&s, "CREATE TABLE t USING range OPTIONS (n '2')").unwrap();
    let other = s.new_session();
    other.conf().set(KEY, "true").unwrap();
    assert!(text(&other, "DESCRIBE TABLE EXTENDED t").contains("range"));
    assert!(text(&other, "SHOW TABLES").contains('t'));
    assert_eq!(
        refused(&other, "SELECT * FROM t"),
        ErrorClass::DataSourceNotFound
    );
    run(&other, "DROP TABLE t").unwrap();
    assert_eq!(
        refused(&s, "SELECT * FROM t"),
        ErrorClass::TableOrViewNotFound
    );
}

/// A cloned session has the connector and the tables that name it.
#[test]
fn a_cloned_session_reads_a_connector_table() {
    let s = session(true);
    run(&s, "CREATE TABLE t USING range OPTIONS (n '4')").unwrap();
    let c = s.clone_session().unwrap();
    assert_eq!(scalar(&c, "SELECT count(*) FROM t"), 4);
}

/// An older build reads a connector entry as a read of the format of its provider name, with an
/// empty path: that is `INVALID_EMPTY_LOCATION`, never a read of files (ADR 0026, N-1).
#[test]
fn an_older_reader_of_a_connector_entry_reads_no_files() {
    let s = session(false);
    let read = s.read().format("sdk_using_unknown").load([""]);
    let error = futures::executor::block_on(read.collect()).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::InvalidEmptyLocation);
}

#[test]
fn a_stored_connector_table_refuses_a_time_travel_option() {
    let s = session(true);
    run(&s, "CREATE TABLE tt USING range OPTIONS (n '6')").unwrap();
    let read = s.read().option("versionAsOf", "1").table("tt");
    assert_eq!(
        block_on(read.collect()).unwrap_err().error_class(),
        ErrorClass::UnsupportedFeatureTimeTravel
    );
}

/// Allows everything but `Manage`.
struct NoManage;

impl krishiv_session::AccessPolicy for NoManage {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        _: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        Box::pin(async move {
            Ok(if privilege == krishiv_session::Privilege::Manage {
                krishiv_session::AccessDecision::Deny {
                    reason: "no Manage".to_owned(),
                }
            } else {
                krishiv_session::AccessDecision::Allow
            })
        })
    }
}

#[test]
fn a_connector_write_with_a_server_option_needs_manage() {
    let j = Arc::new(Journal::default());
    let s = Session::builder()
        .principal(krishiv_session::Principal::new(
            "w",
            krishiv_session::PrincipalKind::User,
        ))
        .access_policy(Arc::new(NoManage))
        .build()
        .unwrap();
    s.with_connector(Sink(Arc::clone(&j), true)).unwrap();
    s.conf().set(KEY, "true").unwrap();
    let df = block_on(s.sql("SELECT id, id * 2 AS twice FROM range(10)")).unwrap();
    let e = block_on(
        df.write()
            .format("sink")
            .option("fs.azure.endpoint", "http://10.0.0.1")
            .save(""),
    )
    .unwrap_err();
    assert!(e.to_string().contains("lacks the MANAGE privilege"), "{e}");
    assert!(j.events.lock().unwrap().is_empty());
}

/// Allows everything until `deny` is set.
struct Switch {
    deny: AtomicUsize,
}

impl krishiv_session::AccessPolicy for Switch {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1 + self.deny.load(Ordering::SeqCst) as u64)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        _: &'a krishiv_session::Securable,
        _: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        let decision = if self.deny.load(Ordering::SeqCst) == 0 {
            krishiv_session::AccessDecision::Allow
        } else {
            krishiv_session::AccessDecision::Deny {
                reason: "private".to_owned(),
            }
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A snapshot option on a connector table is refused only after the read is authorized.
#[test]
fn a_denied_reader_does_not_learn_that_a_table_is_a_connector_table() {
    let policy = Arc::new(Switch {
        deny: AtomicUsize::new(0),
    });
    let s = Session::builder()
        .principal(krishiv_session::Principal::new(
            "ana",
            krishiv_session::PrincipalKind::User,
        ))
        .access_policy(Arc::clone(&policy) as Arc<dyn krishiv_session::AccessPolicy>)
        .build()
        .unwrap();
    s.with_connector(Range).unwrap();
    s.conf().set(KEY, "true").unwrap();
    run(&s, "CREATE TABLE t USING range OPTIONS (n '2')").unwrap();
    let read = || {
        let df = s.read().option("versionAsOf", "1").table("t");
        block_on(df.collect())
            .map(|_| ())
            .unwrap_err()
            .error_class()
    };
    let allowed = read();
    assert_ne!(allowed, ErrorClass::KrishivInsufficientPermissions);
    policy.deny.store(1, Ordering::SeqCst);
    assert_eq!(read(), ErrorClass::KrishivInsufficientPermissions);
}

/// Answers a `Select` on a table with `.0` once `.1` is set; allows everything else.
struct Guarded(RowColumnPolicy, AtomicUsize);

impl krishiv_session::AccessPolicy for Guarded {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1 + self.1.load(Ordering::SeqCst) as u64)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        let guarded = self.1.load(Ordering::SeqCst) != 0
            && privilege == krishiv_session::Privilege::Select
            && matches!(securable, krishiv_session::Securable::Table(_));
        let decision = if guarded {
            krishiv_session::AccessDecision::AllowWith(self.0.clone())
        } else {
            krishiv_session::AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// No row filter or column mask can be placed over a connector's table, so a read that needs one
/// is refused, never answered unfiltered.
#[test]
fn a_connector_table_under_a_row_filter_or_column_mask_is_not_read() {
    let parsed = |text: &str| {
        krishiv_sql::parse_and_lower_named_expression(
            text,
            &krishiv_sql::ParserOptions::default(),
            krishiv_plan::SourceId(0),
        )
        .unwrap()
    };
    let filter = RowColumnPolicy {
        row_filter: Some(parsed("id = 0")),
        ..RowColumnPolicy::default()
    };
    let mask = RowColumnPolicy {
        column_masks: [("twice".to_owned(), parsed("0L"))].into(),
        ..RowColumnPolicy::default()
    };
    for rows in [filter, mask] {
        let policy = Arc::new(Guarded(rows, AtomicUsize::new(0)));
        let s = Session::builder()
            .principal(krishiv_session::Principal::new(
                "ana",
                krishiv_session::PrincipalKind::User,
            ))
            .access_policy(Arc::clone(&policy) as Arc<dyn krishiv_session::AccessPolicy>)
            .build()
            .unwrap();
        s.with_connector(Range).unwrap();
        s.conf().set(KEY, "true").unwrap();
        run(&s, "CREATE TABLE t USING range OPTIONS (n '2')").unwrap();
        assert_eq!(scalar(&s, "SELECT count(*) FROM t"), 2);
        policy.1.store(1, Ordering::SeqCst);
        for sql in [
            "SELECT * FROM t",
            "SELECT count(*) FROM spark_catalog.default.t",
        ] {
            assert_eq!(
                run(&s, sql).unwrap_err().error_class(),
                ErrorClass::KrishivInsufficientPermissions,
                "{sql}"
            );
        }
    }
}

/// A multi-clause `INSERT` checks a connector clause before an earlier clause writes.
#[test]
fn a_refused_connector_clause_stops_the_whole_multi_insert() {
    let s = session(true);
    run(&s, "CREATE TABLE p (id BIGINT) USING parquet").unwrap();
    run(&s, "CREATE TABLE r USING range OPTIONS (n '2')").unwrap();
    let multi = "FROM range(3) INSERT INTO p SELECT id INSERT INTO r SELECT id, id";
    assert_eq!(
        run(&s, multi).unwrap_err().error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert_eq!(scalar(&s, "SELECT count(*) FROM p"), 0);
}

/// Fails every open and listing, quoting the password of its path, as a careless connector would.
struct EchoPath;

fn password(paths: &[String]) -> String {
    paths
        .iter()
        .filter_map(|path| path.split_once("://")?.1.split_once('@')?.0.split_once(':'))
        .map(|(_, password)| password.to_owned())
        .collect()
}

impl Connector for EchoPath {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("echo_path")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        let quoted = password(&req.paths);
        Box::pin(async move { Err(ConnectorError::io(format!("bad password {quoted}"))) })
    }
    fn discover<'a>(
        &'a self,
        req: &'a DiscoverRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<Vec<DiscoveredObject>, ConnectorError>> {
        let quoted = password(&req.source.paths);
        Box::pin(async move { Err(ConnectorError::io(format!("bad password {quoted}"))) })
    }
}

/// The password of a path does not show in a connector test or listing that quotes it.
#[test]
fn a_test_and_a_discovery_hide_the_password_of_a_path() {
    let limit = Duration::from_secs(30);
    let s = session(true);
    s.with_connector(EchoPath).unwrap();
    let options = [("path", "https://user:zz7041qq@host/data")];

    let results = block_on(s.test_connector("echo_path", &options, limit)).unwrap();
    let shown = format!("{results:?}");
    assert!(shown.contains("bad password ***"), "{shown}");
    assert!(!shown.contains("zz7041qq"), "{shown}");

    let e = block_on(s.discover_connector("echo_path", &options, &[], 10, limit)).unwrap_err();
    let shown = format!("{e} {e:?}");
    assert!(shown.contains("bad password ***"), "{shown}");
    assert!(!shown.contains("zz7041qq"), "{shown}");
}

/// The secret `rows` of [`Vault`]: six, written as no plan or message writes it by chance.
const ROWS: &str = "0000000006";
/// The secret `words` of [`Vault`], which is no number.
const WORDS: &str = "hunter-forty-two";

/// A provider a host registers, with the secrets `rows` and `words`.
#[derive(Debug)]
struct Vault;

impl SecretProviderFactory for Vault {
    fn name(&self) -> &str {
        "vault"
    }
    fn build(
        &self,
        _scope: &str,
        _options: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn SecretProvider>, KrishivError> {
        Ok(Arc::new(Vault))
    }
}

impl SecretProvider for Vault {
    fn read<'a>(
        &'a self,
        key: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<SecretString, SecretReadError>> {
        Box::pin(async move {
            match key {
                "rows" => Ok(SecretString::new(ROWS)),
                "words" => Ok(SecretString::new(WORDS)),
                _ => Err(SecretReadError::NotFound),
            }
        })
    }
}

/// A session whose scope `prod` is [`Vault`] and whose connector is [`Range`].
fn with_vault() -> Session {
    let rt = EngineRuntime::builder()
        .secret_provider(Arc::new(Vault))
        .config("krishiv.secrets.prod.provider", "vault")
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    s.with_connector(Range).unwrap();
    s.conf().set(KEY, "true").unwrap();
    s
}

/// `option_secret` of a read: the connector is opened with the value, the plan and the query
/// history show the reference at most, and an unknown key is an error of the query.
#[test]
fn an_option_of_a_read_takes_a_secret_reference() {
    let s = with_vault();
    let read = |key: &str| {
        s.read()
            .format("range")
            .option("n", "3")
            .option_secret("N", "prod", key)
            .load(Vec::<String>::new())
    };
    let df = read("rows");
    assert_eq!(block_on(df.count()).unwrap(), 6);
    block_on(df.create_or_replace_temp_view("hidden")).unwrap();
    assert_eq!(scalar(&s, "SELECT count(*) FROM hidden"), 6);

    let mut seen = vec![format!("{df:?}")];
    for mode in [
        ExplainMode::Simple,
        ExplainMode::Extended,
        ExplainMode::Formatted,
    ] {
        seen.push(block_on(df.explain(mode)).unwrap());
    }

    let err = block_on(read("none").collect()).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivSecretNotFound,
        "{err}"
    );
    seen.push(format!("{err} {err:?}"));
    // The connector refuses the value.
    let err = block_on(read("words").collect()).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivConnectorInvalidOption,
        "{err}"
    );
    seen.push(format!("{err} {err:?}"));
    // A secret is no string value of a query.
    let err = block_on(async {
        s.sql("SELECT secret('prod', 'rows')")
            .await?
            .collect()
            .await
    })
    .unwrap_err();
    seen.push(format!("{err} {err:?}"));

    let history = block_on(async {
        s.sql("SELECT to_json(struct(*)) FROM system.queries")
            .await?
            .collect()
            .await
    })
    .unwrap();
    let rows: usize = history.iter().map(RecordBatch::num_rows).sum();
    assert!(rows >= 2, "the reads are in the history: {rows}");
    for batch in &history {
        for i in 0..batch.num_rows() {
            seen.push(arrow_cast::display::array_value_to_string(batch.column(0), i).unwrap());
        }
    }
    for text in &seen {
        assert!(!text.contains(ROWS) && !text.contains(WORDS), "{text}");
    }
}

/// A plan that was encoded and decoded still holds the reference, which the open resolves.
#[test]
fn a_decoded_plan_reads_with_its_secret_reference() {
    let s = with_vault();
    s.conf().set(ROUND_TRIP, "true").unwrap();
    let df = s
        .read()
        .format("range")
        .option_secret("n", "prod", "rows")
        .load(Vec::<String>::new());
    assert_eq!(block_on(df.count()).unwrap(), 6);
}

/// What follows no reference says so and names the option, never the scope's value; a later
/// `option` of the same name replaces the reference.
#[test]
fn a_file_format_and_a_table_refuse_a_secret_reference() {
    let s = with_vault();
    let reader = || s.read().option_secret("password", "prod", "rows");
    for (df, what) in [
        (reader().format("csv").load(["/none"]), "the format `csv`"),
        (reader().format("jdbc").load(["/none"]), "the format `jdbc`"),
        (reader().table("t"), "a table"),
    ] {
        let err = block_on(df.collect()).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
        let text = err.to_string();
        assert!(
            text.contains(&format!("the option `password` of {what}")),
            "{text}"
        );
    }
    let df = s
        .read()
        .format("range")
        .option_secret("n", "prod", "rows")
        .option("N", "3")
        .load(Vec::<String>::new());
    assert_eq!(block_on(df.count()).unwrap(), 3);
}
