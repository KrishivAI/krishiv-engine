// SPDX-License-Identifier: Apache-2.0
//! The connector write through the executor: begin once, one task writer per driver, one commit, abort on failure.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as Arrow, Field, Schema, SchemaRef};
use futures::StreamExt;
use krishiv_common::error::ErrorClass;
use krishiv_connector_sdk::{
    BoxFuture, BoxStream, CommitError, CommitMessage, ConnectorError, Options, PlanContext,
    ReadContext, ReadTask, ScanPlan, ScanRequest, Table, TaskWriter, Write, WriteCapabilities,
    WriteContext, WriteHandle, WriteRequest as SdkRequest,
};
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::batch::Batch;

use super::ConnectorTable;
use crate::planner::{TableProvider, WriteMode, WriteRequest};
use crate::testing::Batches;
use crate::{
    ExecConfig, ExecNode, PipelineBuilder, QueryContext, QueryId, QueryRunner, ScanPushdowns,
    TokioExecutor, WorkloadClass,
};

#[derive(Debug, Default)]
struct Log {
    events: Mutex<Vec<String>>,
    rows: AtomicUsize,
}

impl Log {
    fn push(&self, e: impl Into<String>) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(e.into());
    }
    fn count(&self, prefix: &str) -> usize {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|e| e.starts_with(prefix))
            .count()
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", Arrow::Int64, false)]))
}

#[derive(Debug)]
struct Sinkhole {
    log: Arc<Log>,
    fail_write: bool,
}

impl Table for Sinkhole {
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
        c
    }
    fn begin_write<'a>(
        &'a self,
        req: &'a SdkRequest,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<(Box<dyn Write>, WriteHandle), ConnectorError>> {
        self.log.push(format!("begin {}", req.write_id));
        let job = Job(Arc::clone(&self.log));
        Box::pin(async move { Ok((Box::new(job) as Box<dyn Write>, WriteHandle::default())) })
    }
    fn task_writer<'a>(
        &'a self,
        _: &'a WriteHandle,
        partition: u32,
        _: u32,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<Box<dyn TaskWriter>, ConnectorError>> {
        let w = Task {
            log: Arc::clone(&self.log),
            partition,
            fail: self.fail_write,
        };
        Box::pin(async move { Ok(Box::new(w) as Box<dyn TaskWriter>) })
    }
}

struct Job(Arc<Log>);

impl Write for Job {
    fn commit_semantics(&self) -> krishiv_connector_sdk::CommitSemantics {
        krishiv_connector_sdk::CommitSemantics::Atomic
    }
    fn commit<'a>(
        &'a self,
        write_id: &'a str,
        msgs: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), CommitError>> {
        self.0.push(format!(
            "commit {write_id} {}",
            msgs.iter().filter(|m| m.is_some()).count()
        ));
        Box::pin(async { Ok(()) })
    }
    fn abort<'a>(
        &'a self,
        write_id: &'a str,
        _: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        self.0.push(format!("abort {write_id}"));
        Box::pin(async { Ok(()) })
    }
    fn abort_task<'a>(&'a self, _: CommitMessage) -> BoxFuture<'a, Result<(), ConnectorError>> {
        self.0.push("abort_task");
        Box::pin(async { Ok(()) })
    }
}

struct Task {
    log: Arc<Log>,
    partition: u32,
    fail: bool,
}

impl TaskWriter for Task {
    fn write<'a>(&'a mut self, batch: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>> {
        if self.fail {
            return Box::pin(async { Err(ConnectorError::io("disk full")) });
        }
        self.log.rows.fetch_add(batch.num_rows(), Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>> {
        self.log.push(format!("finish {}", self.partition));
        Box::pin(async { Ok(CommitMessage::default()) })
    }
    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        self.log.push("abort_writer");
        Box::pin(async { Ok(()) })
    }
}

struct Writing {
    input: Arc<dyn crate::Source>,
    sink: Arc<dyn crate::Sink>,
}

impl ExecNode for Writing {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> crate::Result<()> {
        let leaf = Arc::new(Leaf(Arc::clone(&self.input)));
        let sink = b.child_pipeline(Arc::clone(&self.sink), leaf)?;
        let empty = crate::planner::MemoryTable::new(Arc::new(Schema::empty()), Vec::new())
            .scan()?
            .build(ScanPushdowns::default())?;
        b.set_breaker_source(empty, sink)?;
        Ok(())
    }
}

struct Leaf(Arc<dyn crate::Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> crate::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one query to its end on its own thread"
)]
fn run(fail_write: bool, write_id: Option<&str>) -> (Arc<Log>, crate::Result<()>, Option<String>) {
    let log = Arc::new(Log::default());
    let provider = ConnectorTable::new(
        "sinkhole",
        Options::new(),
        Arc::new(Sinkhole {
            log: Arc::clone(&log),
            fail_write,
        }),
    );
    let mut request = WriteRequest::new(WriteMode::Append, "`t`", schema());
    request.write_id = write_id.map(str::to_owned);
    let sink = provider.writer(&request).unwrap();
    let batches: Vec<Batch> = (0..4_i64)
        .map(|i| {
            Batch::new(
                RecordBatch::try_new(
                    schema(),
                    vec![Arc::new(Int64Array::from(vec![
                        i * 10,
                        i * 10 + 1,
                        i * 10 + 2,
                    ]))],
                )
                .unwrap(),
            )
        })
        .collect();
    let node = Arc::new(Writing {
        input: Batches::new(schema(), batches),
        sink,
    });
    let pool = TreePool::new(&MemoryConfig::default());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let out = rt.block_on(async {
        let runner = QueryRunner::new(TokioExecutor::deterministic(2).unwrap());
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            pool,
        );
        let mut stream = runner.execute(node, Arc::clone(&query)).await?;
        let mut first = None;
        while let Some(b) = stream.next().await {
            if let Err(e) = b {
                first.get_or_insert(e);
            }
        }
        query.finished().await;
        first.map_or(Ok(()), Err)
    });
    let class = out.as_ref().err().map(|e| format!("{:?}", e.error_class()));
    (log, out, class)
}

#[test]
fn a_write_begins_once_writes_every_row_and_commits_once() {
    let (log, out, _) = run(false, Some("w-1"));
    out.unwrap();
    assert_eq!(log.rows.load(Ordering::Relaxed), 12);
    assert_eq!(log.count("begin w-1"), 1);
    assert_eq!(log.count("commit w-1"), 1);
    assert_eq!(log.count("abort"), 0);
    assert!(log.count("finish") >= 1);
}

#[test]
fn a_write_without_an_id_gets_one() {
    let (log, out, _) = run(false, None);
    out.unwrap();
    assert_eq!(log.count("begin krishiv-"), 1);
    assert_eq!(log.count("commit krishiv-"), 1);
}

#[test]
fn a_failed_task_aborts_the_job_and_never_commits() {
    let (log, out, class) = run(true, Some("w-2"));
    assert!(out.is_err());
    assert_eq!(
        class.as_deref(),
        Some(format!("{:?}", ErrorClass::KrishivConnectorIo).as_str())
    );
    assert_eq!(log.count("commit"), 0);
}

#[test]
fn only_declared_modes_are_writable() {
    let provider = ConnectorTable::new(
        "sinkhole",
        Options::new(),
        Arc::new(Sinkhole {
            log: Arc::default(),
            fail_write: false,
        }),
    );
    let truncate = WriteRequest::new(WriteMode::Truncate, "`t`", schema());
    let err = provider.writer(&truncate).err().unwrap();
    assert_eq!(
        err.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
}
