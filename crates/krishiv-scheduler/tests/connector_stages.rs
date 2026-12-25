// SPDX-License-Identifier: Apache-2.0
//! SDK connectors on the stage runner: the driver plans each scan once and its tasks read every
//! partition once, and a write is one job with one task writer and one commit.
#![expect(
    clippy::panic,
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    reason = "test helpers sit outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::StreamExt as _;
use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{
    BoxFuture, BoxStream, CommitError, CommitMessage, CommitSemantics, ConnectorError, Options,
    Partition, PlanContext, ReadContext, ReadTask, ScanPlan, ScanRequest, Table, TaskWriter, Write,
    WriteCapabilities, WriteContext, WriteHandle, WriteRequest as SdkRequest,
};
use krishiv_exec::connector::ConnectorTable;
use krishiv_exec::physical::{
    ExchangeId, ExchangePlan, ExprEnv, HashJoinPlan, HashScheme, JoinDistribution, Partitioning,
    PhysNode, PhysicalPlan, ScanId, ScanNode, TableWriteRequest, WorkerContext,
};
use krishiv_exec::planner::{
    ExplainNode, TableProvider, TableProviderResolver, WriteMode, WriteRequest,
};
use krishiv_exec::{
    ExecConfig, ExecutorConfig, QueryContext, QueryId, Scheduler as _, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillConfig, SpillManager, TreePool};
use krishiv_plan::{AttrId, BoundColumn, ReadSource, Scan};
use krishiv_scheduler::StageRunner;

const TASKS: u32 = 4;

/// A table of `partitions` partitions of one row, the partition's number; it counts how often it is
/// planned and records what is written to it.
#[derive(Debug, Default)]
struct Counting {
    partitions: u8,
    /// The commit is refused.
    refuses: bool,
    plans: AtomicUsize,
    events: Arc<Mutex<Vec<String>>>,
    written: Arc<Mutex<Vec<i64>>>,
}

fn columns(n: usize) -> SchemaRef {
    let id = || Field::new("id", DataType::Int64, false);
    Arc::new(Schema::new((0..n).map(|_| id()).collect::<Vec<_>>()))
}

fn log(events: &Mutex<Vec<String>>, event: String) {
    events.lock().unwrap().push(event);
}

impl Table for Counting {
    fn schema(&self) -> SchemaRef {
        columns(1)
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        self.plans.fetch_add(1, Ordering::Relaxed);
        let parts = (0..self.partitions).map(|p| Partition::new(vec![p]));
        let plan = ScanPlan::new(parts.collect(), true);
        Box::pin(async move { Ok(plan) })
    }
    fn read<'a>(
        &'a self,
        task: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let ids = Int64Array::from(vec![i64::from(task.partition.bytes[0])]);
        let batch = RecordBatch::try_new(columns(1), vec![Arc::new(ids)]).unwrap();
        Box::pin(async move {
            let rows: BoxStream<'static, _> = Box::pin(futures::stream::iter([Ok(batch)]));
            Ok(rows)
        })
    }
    fn capabilities(&self) -> WriteCapabilities {
        let mut c = WriteCapabilities::NONE;
        c.append = true;
        c
    }
    fn begin_write<'a>(
        &'a self,
        request: &'a SdkRequest,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<(Box<dyn Write>, WriteHandle), ConnectorError>> {
        log(&self.events, format!("begin {}", request.write_id));
        let job = Job {
            refuses: self.refuses,
            events: Arc::clone(&self.events),
        };
        Box::pin(async move { Ok((Box::new(job) as Box<dyn Write>, WriteHandle::default())) })
    }
    fn task_writer<'a>(
        &'a self,
        _: &'a WriteHandle,
        partition: u32,
        attempt: u32,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<Box<dyn TaskWriter>, ConnectorError>> {
        log(&self.events, format!("task {partition}.{attempt}"));
        let writer = Rows(Arc::clone(&self.written));
        Box::pin(async move { Ok(Box::new(writer) as Box<dyn TaskWriter>) })
    }
}

struct Job {
    refuses: bool,
    events: Arc<Mutex<Vec<String>>>,
}

impl Write for Job {
    fn commit_semantics(&self) -> CommitSemantics {
        CommitSemantics::Atomic
    }
    fn commit<'a>(
        &'a self,
        write_id: &'a str,
        messages: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), CommitError>> {
        let given = messages.iter().flatten().count();
        log(&self.events, format!("commit {write_id} of {given}"));
        let refuses = self.refuses;
        Box::pin(async move {
            if refuses {
                return Err(CommitError::Failed(ConnectorError::io("refused")));
            }
            Ok(())
        })
    }
    fn abort<'a>(
        &'a self,
        write_id: &'a str,
        _: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        log(&self.events, format!("abort {write_id}"));
        Box::pin(async { Ok(()) })
    }
    fn abort_task<'a>(&'a self, _: CommitMessage) -> BoxFuture<'a, Result<(), ConnectorError>> {
        log(&self.events, "discard".to_owned());
        Box::pin(async { Ok(()) })
    }
}

struct Rows(Arc<Mutex<Vec<i64>>>);

impl TaskWriter for Rows {
    fn write<'a>(&'a mut self, batch: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>> {
        let ids = batch.column(0).as_primitive::<Int64Type>().values();
        self.0.lock().unwrap().extend(ids.iter());
        Box::pin(async { Ok(()) })
    }
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>> {
        Box::pin(async { Ok(CommitMessage::default()) })
    }
    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
}

/// The connector tables of a plan, by the name its scans carry.
#[derive(Debug)]
struct Tables(BTreeMap<&'static str, Arc<Counting>>);

impl TableProviderResolver for Tables {
    fn provider(&self, scan: &Scan) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let ReadSource::Connector { name, .. } = &scan.source else {
            panic!("only connector scans: {scan:?}");
        };
        let table = Arc::clone(&self.0[name.as_str()]);
        Ok(Arc::new(ConnectorTable::new(
            name.clone(),
            Options::new(),
            table,
        )))
    }
}

fn source(id: u64, name: &str) -> Scan {
    Scan {
        variant_requests: Vec::new(),
        source: ReadSource::connector(name, BTreeMap::new()),
        output: vec![BoundColumn {
            id: AttrId(id),
            name: "id".to_owned(),
            data_type: krishiv_types::DataType::Long,
            nullable: false,
        }],
        version: None,
        identity: None,
    }
}

fn scan(id: u64, name: &str) -> PhysNode {
    PhysNode::Scan(ScanNode {
        decided: None,
        id: ScanId(id),
        scan: source(id, name),
        projection: vec![krishiv_io::ColumnPath::new("id")],
        filter: None,
        runtime_filters: Vec::new(),
        row_stage: krishiv_exec::RowStageSettings::default(),
        row_id: false,
    })
}

/// `input`'s rows through a hash exchange: `input` is a stage of several tasks.
fn staged(input: PhysNode, width: usize) -> PhysicalPlan {
    let root = PhysNode::Exchange(ExchangePlan {
        schema: Some(columns(width)),
        id: ExchangeId(1),
        input: Box::new(input),
        partitioning: Partitioning::Hash {
            keys: vec![0],
            scheme: HashScheme::KeyGroupV1,
        },
        filters: Vec::new(),
    });
    let env = ExprEnv {
        ansi: true,
        legacy_statistical_aggregate: false,
        zone: Some(0),
        zone_name: None,
        query_start_micros: 0,
        user: Arc::from("u"),
        map_key_dedup_last_win: false,
        legacy_java_charsets: false,
        legacy_coding_error_action: false,
        legacy_time_parser: false,
        exception_time_parser: false,
        no_second_offsets: false,
        binary_output_style: None,
        spark_version: None,
    };
    PhysicalPlan::new(root, columns(width), ExplainNode::leaf("Root", ""), env)
}

fn table(partitions: u8) -> Arc<Counting> {
    Arc::new(Counting {
        partitions,
        ..Counting::default()
    })
}

/// The first column of the plan's rows, in order of value.
fn run<const N: usize>(
    plan: PhysicalPlan,
    tables: [(&'static str, &Arc<Counting>); N],
) -> Result<Vec<i64>, KrishivError> {
    let tables = tables.map(|(name, t)| (name, Arc::clone(t)));
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let worker = WorkerContext::new(Arc::new(Tables(BTreeMap::from(tables))) as _)
        .with_spill(spill.scope().unwrap());
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        root.child("q1", None),
    );
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let stages = StageRunner::new(executor as _, TASKS).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut rows = rt.block_on(async {
        let mut stream = stages.submit(plan, worker, Arc::clone(&query)).await?;
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?.into_parts().0;
            if batch.num_columns() > 0 {
                rows.extend(batch.column(0).as_primitive::<Int64Type>().values());
            }
        }
        query.finished().await;
        Ok::<_, KrishivError>(rows)
    })?;
    rows.sort_unstable();
    Ok(rows)
}

#[test]
fn a_scan_is_planned_once_and_each_partition_read_once() {
    // Fewer partitions than tasks, none at all, and more than tasks.
    for partitions in [2, 0, 11] {
        let t = table(partitions);
        let rows = run(staged(scan(1, "t"), 1), [("t", &t)]).unwrap();
        assert_eq!(rows, (0..i64::from(partitions)).collect::<Vec<_>>());
        assert_eq!(t.plans.load(Ordering::Relaxed), 1, "{partitions}");
    }
}

/// Every task joins its share of the probe side with the whole build side.
#[test]
fn a_build_side_is_planned_once_and_read_whole() {
    let (probe, build) = (table(9), table(6));
    let join = PhysNode::HashJoin(HashJoinPlan {
        probe: Box::new(scan(1, "probe")),
        build: Box::new(scan(2, "build")),
        join_type: krishiv_exec::JoinType::Inner,
        probe_keys: vec![0],
        build_keys: vec![0],
        null_safe: vec![false],
        residual: None,
        single_match: false,
        distinct_build: false,
        runtime_filters: Vec::new(),
        distribution: JoinDistribution::Broadcast,
        select: None,
    });
    let rows = run(staged(join, 2), [("probe", &probe), ("build", &build)]).unwrap();
    assert_eq!(rows, [0, 1, 2, 3, 4, 5]);
    for t in [probe, build] {
        assert_eq!(t.plans.load(Ordering::Relaxed), 1);
    }
}

fn append(refuses: bool) -> (Arc<Counting>, Result<Vec<i64>, KrishivError>) {
    let from = table(7);
    let into = Arc::new(Counting {
        refuses,
        ..Counting::default()
    });
    let mut request = WriteRequest::new(WriteMode::Append, "`into`", columns(1));
    request.write_id = Some("w-1".into());
    let plan = staged(scan(1, "from"), 1)
        .into_table_write(source(2, "into"), TableWriteRequest::Write(request));
    let outcome = run(plan, [("from", &from), ("into", &into)]);
    (into, outcome)
}

/// The stages below read in several tasks; the write itself is one task, so one commit covers it.
#[test]
fn a_write_is_one_job_with_one_task_and_one_commit() {
    let (into, outcome) = append(false);
    outcome.unwrap();
    let mut written = into.written.lock().unwrap().clone();
    written.sort_unstable();
    assert_eq!(written, [0, 1, 2, 3, 4, 5, 6]);
    let events = into.events.lock().unwrap().clone();
    let count = |prefix: &str| events.iter().filter(|e| e.starts_with(prefix)).count();
    assert_eq!(count("begin w-1"), 1, "{events:?}");
    assert_eq!(count("commit w-1"), 1, "{events:?}");
    assert_eq!(count("task"), 1, "{events:?}");
    assert_eq!(count("abort"), 0, "{events:?}");
}

#[test]
fn a_refused_commit_aborts_the_job_once() {
    let (into, outcome) = append(true);
    let error = outcome.unwrap_err();
    assert!(error.to_string().contains("refused"), "{error}");
    let events = into.events.lock().unwrap().clone();
    let count = |prefix: &str| events.iter().filter(|e| e.starts_with(prefix)).count();
    assert_eq!((count("commit"), count("abort")), (1, 1), "{events:?}");
}
