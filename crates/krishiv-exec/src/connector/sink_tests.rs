// SPDX-License-Identifier: Apache-2.0
//! The connector write through the executor: begin once, one task writer per driver, one commit, abort on failure.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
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
use krishiv_memory::{MemoryConfig, MemoryPool as _, TreePool};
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
    /// Where the connector fails: `begin`, `task_writer`, `finish`, `commit` or `unknown`.
    fail_at: &'static str,
    table: SchemaRef,
}

impl Table for Sinkhole {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.table)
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
        c.append = self.fail_at != "overwrite-only";
        c.overwrite = self.fail_at == "overwrite-only";
        c
    }
    fn begin_write<'a>(
        &'a self,
        req: &'a SdkRequest,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<(Box<dyn Write>, WriteHandle), ConnectorError>> {
        self.log.push(format!("begin {}", req.write_id));
        let job = Job(Arc::clone(&self.log), self.fail_at);
        let fail = self.fail_at == "begin" || self.fail_at == "slow-begin";
        let slow = (self.fail_at == "slow-begin").then(|| Arc::clone(&self.log));
        Box::pin(async move {
            if let Some(log) = slow {
                // Fails only when the test says so.
                while log.count("release") == 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            }
            if fail {
                return Err(ConnectorError::io("no such bucket"));
            }
            Ok((Box::new(job) as Box<dyn Write>, WriteHandle::default()))
        })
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
            fail_finish: self.fail_at == "finish",
            dies: self.fail_at.starts_with("dies") && partition == 0,
            stall: self.fail_at == "stall",
        };
        let fail = self.fail_at == "task_writer";
        Box::pin(async move {
            if fail {
                return Err(ConnectorError::io("no writer slot"));
            }
            Ok(Box::new(w) as Box<dyn TaskWriter>)
        })
    }
}

struct Job(Arc<Log>, &'static str);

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
        let outcome = match self.1 {
            "commit" => Err(CommitError::Failed(ConnectorError::io("rejected"))),
            "unknown" => Err(CommitError::StateUnknown(ConnectorError::io("timed out"))),
            // The request left and no answer comes back until the test releases it (the query is
            // cancelled meanwhile).
            "hang" => {
                let log = Arc::clone(&self.0);
                return Box::pin(async move {
                    while log.count("release") == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    Err(CommitError::StateUnknown(ConnectorError::io("timed out")))
                });
            }
            // The answer comes after the query was cancelled.
            "late-ok" | "late-fail" => {
                let (log, fail) = (Arc::clone(&self.0), self.1 == "late-fail");
                return Box::pin(async move {
                    // The answer is released only once the cancel has happened.
                    while log.count("cancelled") == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    log.push("commit answered");
                    if fail {
                        Err(CommitError::Failed(ConnectorError::io("rejected late")))
                    } else {
                        Ok(())
                    }
                });
            }
            _ => Ok(()),
        };
        Box::pin(async move { outcome })
    }
    fn abort<'a>(
        &'a self,
        write_id: &'a str,
        _: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        self.0.push(format!("abort {write_id}"));
        if !self.1.starts_with("dies") {
            return Box::pin(async { Ok(()) });
        }
        // The abort takes a while; under "dies" it also outlasts the query's cancel.
        let (log, cancelled) = (Arc::clone(&self.0), self.1 == "dies");
        Box::pin(async move {
            while cancelled && log.count("cancelled") == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            log.push("abort finished");
            Ok(())
        })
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
    fail_finish: bool,
    /// `finish` panics: the writer task dies without an answer.
    dies: bool,
    /// `write` never completes (a connector far behind).
    stall: bool,
}

impl TaskWriter for Task {
    fn write<'a>(&'a mut self, batch: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>> {
        if self.fail {
            return Box::pin(async { Err(ConnectorError::io("disk full")) });
        }
        if self.stall {
            return Box::pin(std::future::pending());
        }
        self.log.rows.fetch_add(batch.num_rows(), Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>> {
        self.log.push(format!("finish {}", self.partition));
        let (fail, dies) = (self.fail_finish, self.dies);
        Box::pin(async move {
            assert!(!dies, "the writer task dies");
            if fail {
                return Err(ConnectorError::io("flush failed"));
            }
            Ok(CommitMessage::default())
        })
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

fn run(fail_write: bool, write_id: Option<&str>) -> (Arc<Log>, crate::Result<()>, Option<String>) {
    run_at(fail_write, "", write_id)
}

fn run_at(
    fail_write: bool,
    fail_at: &'static str,
    write_id: Option<&str>,
) -> (Arc<Log>, crate::Result<()>, Option<String>) {
    let (log, out, _executor) = run_keeping_executor(fail_write, fail_at, write_id, None);
    let class = out.as_ref().err().map(|e| format!("{:?}", e.error_class()));
    (log, out, class)
}

/// [`run_at`], handing back the executor: a task the query leaves behind (a commit that outlives
/// a cancel) runs only while it lives.
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one query to its end on its own thread"
)]
fn run_keeping_executor(
    fail_write: bool,
    fail_at: &'static str,
    write_id: Option<&str>,
    secret_checks: Option<usize>,
) -> (
    Arc<Log>,
    crate::Result<()>,
    (tokio::runtime::Runtime, Arc<TokioExecutor>),
) {
    let log = Arc::new(Log::default());
    let provider = ConnectorTable::new(
        "sinkhole",
        Options::new(),
        Arc::new(Sinkhole {
            log: Arc::clone(&log),
            fail_write,
            fail_at,
            table: schema(),
        }),
    );
    let provider = match secret_checks {
        Some(n) => {
            let token = krishiv_common::secret::OptionValue::reference("scope", "key");
            let options = [("token".to_owned(), token)].into();
            provider.with_secrets(&options, &super::tests::revoked_after(n))
        }
        None => provider,
    };
    let mut request = WriteRequest::new(WriteMode::Append, "`t`", schema());
    request.write_id = write_id.map(str::to_owned);
    let sink = provider.writer(&request).unwrap();
    // One batch makes one driver, so the secret is checked a known number of times.
    let count: i64 = if secret_checks.is_some() { 1 } else { 4 };
    let batches: Vec<Batch> = (0..count)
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
    let (out, executor) = rt.block_on(async {
        let executor = TokioExecutor::deterministic(2).unwrap();
        let runner = QueryRunner::new(Arc::clone(&executor) as _);
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            pool,
        );
        if matches!(fail_at, "hang" | "late-ok" | "late-fail" | "dies") {
            // Cancel the query once the commit request (or, for a dead task, the abort) has left.
            let (log, query) = (Arc::clone(&log), Arc::clone(&query));
            let seen = if fail_at == "dies" {
                "abort "
            } else {
                "commit"
            };
            drop(tokio::spawn(async move {
                while log.count(seen) == 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                query.cancel();
                log.push("cancelled");
                if seen == "commit" {
                    // Time enough for the cancelled tasks to end: only the commit is left.
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    if !query.is_finished() {
                        log.push("unfinished after the cancel");
                    }
                    log.push("release");
                }
            }));
        }
        let mut stream = match runner.execute(node, Arc::clone(&query)).await {
            Ok(stream) => stream,
            Err(e) => return (Err(e), executor),
        };
        let mut first = None;
        while let Some(b) = stream.next().await {
            if let Err(e) = b {
                if first.is_none() && log.count("abort finished") == 0 {
                    log.push("error before the abort finished");
                }
                first.get_or_insert(e);
            }
        }
        query.finished().await;
        (first.map_or(Ok(()), Err), executor)
    });
    (log, out, (rt, executor))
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
    // The driver of the failed task ends before `combine`, so `finalize` never runs: the job is
    // still aborted, once.
    assert_eq!(log.count("abort w-2"), 1);
}

/// A `USAGE` taken away while a write runs stops it before its next connector call: a job that began
/// is aborted once and never committed, also when every row was written before.
#[test]
fn a_write_never_commits_once_its_secret_is_revoked() {
    // The checks of one writer with one batch: before the job begins, the writer opens, the batch is
    // written, the writer finishes and the job commits.
    for left in 0..5 {
        let (log, out, _executor) = run_keeping_executor(false, "", Some("w-r"), Some(left));
        let e = out.expect_err("the write is refused");
        assert_eq!(e.sql_state(), Some("42501"), "{left}: {e}");
        assert_eq!(log.count("commit"), 0, "{left}");
        assert_eq!(log.count("begin w-r"), usize::from(left > 0), "{left}");
        assert_eq!(log.count("abort w-r"), usize::from(left > 0), "{left}");
        let opened = left == 2 || left == 3;
        assert_eq!(log.count("abort_writer"), usize::from(opened), "{left}");
        let rows = if left > 2 { 3 } else { 0 };
        assert_eq!(log.rows.load(Ordering::Relaxed), rows, "{left}");
        assert_eq!(log.count("finish"), usize::from(left > 3), "{left}");
    }
    let (log, out, _executor) = run_keeping_executor(false, "", Some("w-r"), Some(5));
    out.unwrap();
    assert_eq!(log.count("commit w-r"), 1);
    assert_eq!(log.rows.load(Ordering::Relaxed), 3);
}

/// Gives the secret `left` times; after that its provider never answers.
#[derive(Debug)]
struct Stalled {
    left: AtomicUsize,
    stalled: Arc<tokio::sync::Notify>,
}

impl krishiv_io::SecretResolver for Stalled {
    fn resolve<'a>(
        &'a self,
        _: &'a krishiv_common::Principal,
        _: &'a str,
        _: &'a str,
    ) -> futures::future::BoxFuture<'a, krishiv_io::Result<krishiv_common::secret::SecretString>>
    {
        let given = self
            .left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        Box::pin(async move {
            if !given {
                self.stalled.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(krishiv_common::secret::SecretString::new("hunter2-hunter2"))
        })
    }
}

/// The writer task is detached and holds the query's end: a cancel ends its wait for a secret
/// provider that does not answer, and the writer and the job are aborted.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one sink on its own thread"
)]
fn a_cancel_ends_a_write_whose_secret_provider_does_not_answer() {
    use crate::{OperatorId, TaskContext};

    const LIMIT: std::time::Duration = std::time::Duration::from_secs(20);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // The provider stalls before the job begins, the writer opens, the batch is written and the
    // writer finishes.
    for left in 0..4 {
        let log = Arc::new(Log::default());
        let stalled = Arc::new(tokio::sync::Notify::new());
        let resolver = Arc::new(Stalled {
            left: left.into(),
            stalled: Arc::clone(&stalled),
        });
        let token = krishiv_common::secret::OptionValue::reference("scope", "key");
        let sink = ConnectorTable::new(
            "sinkhole",
            Options::new(),
            Arc::new(Sinkhole {
                log: Arc::clone(&log),
                fail_write: false,
                fail_at: "",
                table: schema(),
            }),
        )
        .with_secrets(
            &[("token".to_owned(), token)].into(),
            &super::tests::asking_each_time(resolver),
        )
        .writer(&WriteRequest::new(WriteMode::Append, "`t`", schema()))
        .unwrap();
        rt.block_on(async {
            let query = QueryContext::new(
                QueryId(9),
                WorkloadClass::Interactive,
                ExecConfig::default(),
                TreePool::new(&MemoryConfig::default()),
            );
            let ctx = TaskContext::new(
                Arc::clone(&query),
                TokioExecutor::deterministic(1).unwrap(),
                krishiv_memory::SpillOwner::new(),
                OperatorId(1),
                "write",
            );
            let global = sink.global_state(&ctx).unwrap();
            let mut local = sink.local_state(&ctx, &global).unwrap();
            let rows = Arc::new(Int64Array::from(vec![1, 2, 3]));
            let batch = Batch::new(RecordBatch::try_new(schema(), vec![rows]).unwrap());
            sink.sink(batch, &mut local, &global).unwrap();
            sink.combine(local, &global).unwrap();
            tokio::time::timeout(LIMIT, stalled.notified())
                .await
                .expect("the writer asks for the secret");
            query.cancel();
            tokio::time::timeout(LIMIT, query.blocking_done())
                .await
                .unwrap_or_else(|_| panic!("{left}: the writer outlives the cancel"));
        });
        assert_eq!(log.count("begin"), usize::from(left > 0), "{left}");
        assert_eq!(log.count("abort krishiv-"), log.count("begin"), "{left}");
        assert_eq!(log.count("abort_writer"), usize::from(left > 1), "{left}");
        assert_eq!(log.count("finish"), 0, "{left}");
    }
}

/// Gives the secret until the test releases the job's slow `begin_write`.
#[derive(Debug)]
struct RevokedAtRelease(Arc<Log>);

impl krishiv_io::SecretResolver for RevokedAtRelease {
    fn resolve<'a>(
        &'a self,
        principal: &'a krishiv_common::Principal,
        scope: &'a str,
        key: &'a str,
    ) -> futures::future::BoxFuture<'a, krishiv_io::Result<krishiv_common::secret::SecretString>>
    {
        let left = usize::from(self.0.count("release") == 0);
        Box::pin(async move {
            super::tests::Revoked { left: left.into() }
                .resolve(principal, scope, key)
                .await
        })
    }
}

/// A writer that waits while another one begins the job asks for the secret again before it retries
/// a failed `begin_write`: a `USAGE` taken away meanwhile stops the retry.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one sink on its own thread"
)]
fn a_failed_begin_is_not_retried_with_a_revoked_secret() {
    use crate::{OperatorId, TaskContext};

    const LIMIT: std::time::Duration = std::time::Duration::from_secs(20);
    let log = Arc::new(Log::default());
    let token = krishiv_common::secret::OptionValue::reference("scope", "key");
    let sink = ConnectorTable::new(
        "sinkhole",
        Options::new(),
        Arc::new(Sinkhole {
            log: Arc::clone(&log),
            fail_write: false,
            fail_at: "slow-begin",
            table: schema(),
        }),
    )
    .with_secrets(
        &[("token".to_owned(), token)].into(),
        &super::tests::asking_each_time(Arc::new(RevokedAtRelease(Arc::clone(&log)))),
    )
    .writer(&WriteRequest::new(WriteMode::Append, "`t`", schema()))
    .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let query = QueryContext::new(
            QueryId(9),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            TreePool::new(&MemoryConfig::default()),
        );
        let ctx = TaskContext::new(
            Arc::clone(&query),
            TokioExecutor::deterministic(1).unwrap(),
            krishiv_memory::SpillOwner::new(),
            OperatorId(1),
            "write",
        );
        let global = sink.global_state(&ctx).unwrap();
        let writers = [
            sink.local_state(&ctx, &global).unwrap(),
            sink.local_state(&ctx, &global).unwrap(),
        ];
        // One writer is inside `begin_write`; the other gets the time to wait for it.
        tokio::time::timeout(LIMIT, async {
            while log.count("begin") == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("a writer begins the job");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        log.push("release");
        tokio::time::timeout(LIMIT, query.blocking_done())
            .await
            .expect("both writers end");
        drop(writers);
    });
    assert_eq!(log.count("begin"), 1);
}

#[test]
fn only_declared_modes_are_writable() {
    let provider = ConnectorTable::new(
        "sinkhole",
        Options::new(),
        Arc::new(Sinkhole {
            log: Arc::default(),
            fail_write: false,
            fail_at: "",
            table: schema(),
        }),
    );
    let truncate = WriteRequest::new(WriteMode::Truncate, "`t`", schema());
    let err = provider.writer(&truncate).err().unwrap();
    assert_eq!(
        err.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );

    // A table that declares only overwrite takes no append, and still truncates.
    let overwrite_only = ConnectorTable::new(
        "sinkhole",
        Options::new(),
        Arc::new(Sinkhole {
            log: Arc::default(),
            fail_write: false,
            fail_at: "overwrite-only",
            table: schema(),
        }),
    );
    let append = WriteRequest::new(WriteMode::Append, "`t`", schema());
    let err = overwrite_only.writer(&append).err().unwrap();
    assert_eq!(
        err.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert!(overwrite_only.check(&WriteMode::Append, "`t`").is_err());
    overwrite_only.writer(&truncate).unwrap();
    overwrite_only.check(&WriteMode::Truncate, "`t`").unwrap();
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one query to its end on its own thread"
)]
fn the_read_host_serves_cancellation_blocking_jobs_metrics_and_memory() {
    use std::sync::atomic::AtomicBool;

    use krishiv_connector_sdk::ContextHost as _;

    use super::scan::ReadHost;
    use crate::executor::Executor;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let query = QueryContext::new(
            QueryId(2),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            TreePool::new(&MemoryConfig::default()),
        );
        let executor: Arc<dyn Executor> = TokioExecutor::deterministic(2).unwrap();
        let rows = Arc::new(AtomicU64::new(0));
        let host = ReadHost {
            consumer: krishiv_memory::ConsumerHandle::register(
                Arc::clone(query.pool()),
                "host-test",
                None,
            ),
            query: Arc::clone(&query),
            executor,
            rows: Arc::clone(&rows),
        };

        // Only the `rows` metric is the scan's row count.
        host.add_metric("rows", 5);
        host.add_metric("pages", 9);
        assert_eq!(rows.load(Ordering::Relaxed), 5);

        // A blocking job runs on the executor's pool.
        // The query counts it while it runs, so the query cannot end under it.
        let ran = Arc::new(AtomicBool::new(false));
        let idle_while_running = Arc::new(AtomicBool::new(true));
        let (flag, idle, q) = (
            Arc::clone(&ran),
            Arc::clone(&idle_while_running),
            Arc::clone(&query),
        );
        host.run_blocking(Box::new(move || {
            use futures::FutureExt as _;
            idle.store(
                q.blocking_done().now_or_never().is_some(),
                Ordering::Relaxed,
            );
            flag.store(true, Ordering::Relaxed);
        }))
        .await
        .unwrap();
        assert!(ran.load(Ordering::Relaxed));
        assert!(!idle_while_running.load(Ordering::Relaxed));
        {
            use futures::FutureExt as _;
            assert!(query.blocking_done().now_or_never().is_some());
        }

        // A lease holds query memory until it drops.
        let before = query.pool().reserved();
        let lease = host.reserve(1024).unwrap();
        assert!(query.pool().reserved() >= before + 1024);
        drop(lease);
        assert_eq!(query.pool().reserved(), before);

        // Cancelling the query resolves the connector's cancellation future.
        let cancelled = host.cancelled();
        query.cancel();
        cancelled.await;
    });
}

/// A connector's blocking job runs while its query has no core free
/// (`krishiv.query.maxCores`): it may wait for a task of the query, and that
/// task needs the core.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]"
)]
async fn a_connectors_blocking_job_takes_no_core_of_its_query() {
    use krishiv_connector_sdk::ContextHost as _;

    use super::scan::ReadHost;
    use crate::executor::Executor;

    let query = QueryContext::new(
        QueryId(3),
        WorkloadClass::Interactive,
        ExecConfig {
            max_cores: Some(1),
            ..ExecConfig::default()
        },
        TreePool::new(&MemoryConfig::default()),
    );
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(2).unwrap();
    let host = ReadHost {
        consumer: krishiv_memory::ConsumerHandle::register(
            Arc::clone(query.pool()),
            "host-test",
            None,
        ),
        query: Arc::clone(&query),
        executor: crate::cores::for_query(&executor, &query),
        rows: Arc::default(),
    };
    let core = query.try_extra_core();
    assert!(core.is_some() && query.try_extra_core().is_none());
    let job = host.run_blocking(Box::new(|| {}));
    tokio::time::timeout(std::time::Duration::from_secs(10), job)
        .await
        .expect("the job waits for a core")
        .unwrap();
    drop(core);
}

#[test]
fn a_connector_failing_at_any_step_fails_the_write_and_never_commits_it() {
    for step in ["begin", "task_writer", "finish"] {
        let (log, out, class) = run_at(false, step, Some("w-3"));
        assert!(out.is_err(), "{step} must fail the write");
        assert_eq!(
            class.as_deref(),
            Some(format!("{:?}", ErrorClass::KrishivConnectorIo).as_str()),
            "{step}"
        );
        assert_eq!(log.count("commit"), 0, "{step}");
        // A job that began is aborted exactly once; one that never began has nothing to abort.
        let aborts = usize::from(step != "begin");
        assert_eq!(log.count("abort w-3"), aborts, "{step}");
    }
}

#[test]
fn a_rejected_commit_aborts_the_job_and_an_unknown_one_does_not() {
    let (log, out, _) = run_at(false, "commit", Some("w-4"));
    assert!(out.is_err());
    assert_eq!(log.count("abort w-4"), 1);

    // The outcome is unknown: aborting could undo a commit that happened.
    let (log, out, class) = run_at(false, "unknown", Some("w-5"));
    assert!(out.is_err());
    let unknown = format!("{:?}", ErrorClass::KrishivWriteCommitStateUnknown);
    assert_eq!(class, Some(unknown));
    assert_eq!(log.count("abort w-5"), 0);
}

/// Once the commit request has left, a cancelled query must not undo the tasks' work: the commit
/// may have happened.
#[test]
fn a_cancel_during_the_commit_undoes_nothing() {
    let (log, out, _) = run_at(false, "hang", Some("w-6"));
    assert!(out.is_err());
    assert_eq!(log.count("commit w-6"), 1);
    assert_eq!(log.count("abort_task"), 0);
    assert_eq!(log.count("abort w-6"), 0);
    assert_eq!(
        log.count("unfinished after the cancel"),
        1,
        "the query ended while its commit ran"
    );
}

/// The commit is not dropped with the cancelled query: its answer is read before the query ends,
/// and a definite failure still aborts the write. (An answer of success leaves nothing to undo.)
#[test]
fn a_commit_outlives_a_cancel_and_a_late_failure_still_aborts() {
    for (mode, aborts) in [("late-ok", 0), ("late-fail", 1)] {
        let (log, out, _) = run_at(false, mode, Some("w-9"));
        assert!(out.is_err(), "{mode}: the cancelled query fails");
        assert_eq!(log.count("commit w-9"), 1, "{mode}");
        assert_eq!(
            log.count("commit answered"),
            1,
            "{mode}: the query ended before the commit answered"
        );
        assert_eq!(log.count("abort w-9"), aborts, "{mode}");
        assert_eq!(log.count("abort_task"), 0, "{mode}");
    }
}

/// A caller may exit on the error, so the job abort has finished by the time it arrives.
#[test]
fn a_failed_write_returns_only_after_the_job_abort() {
    let (log, out, _) = run_at(false, "dies-uncancelled", Some("w-11"));
    assert!(out.is_err());
    assert_eq!(log.count("error before the abort finished"), 0);
    assert_eq!(log.count("abort finished"), 1);
    assert_eq!(log.count("abort_task"), 0);
    assert_eq!(log.count("commit"), 0);
}

/// A cancel while the job abort runs must not make the finished tasks undo their parts: the
/// abort already has their messages (`abort_task` is only for attempts that lost to another).
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives the executor's runtime on its own thread"
)]
fn a_cancel_during_the_job_abort_undoes_no_task() {
    let (log, out, (rt, _executor)) = run_keeping_executor(false, "dies", Some("w-10"), None);
    assert!(out.is_err());
    rt.block_on(async {
        for _ in 0..300 {
            if log.count("abort finished") == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Let a wrongly released task run its undo.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    });
    assert!(log.count("finish") >= 2, "a second task finished");
    assert_eq!(log.count("abort w-10"), 1);
    assert_eq!(log.count("abort finished"), 1);
    assert_eq!(log.count("abort_task"), 0);
    assert_eq!(log.count("commit"), 0);
}

/// A queued batch is charged to the query's memory until the connector has taken it, and a sink
/// that cannot reserve asks the driver for memory instead of queueing.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one sink on its own thread"
)]
fn queued_batches_are_charged_to_the_query() {
    use crate::operator::SinkStatus;
    use crate::{OperatorId, TaskContext};

    let batch = || {
        Batch::new(
            RecordBatch::try_new(
                schema(),
                vec![Arc::new(Int64Array::from_iter_values(0..1024))],
            )
            .unwrap(),
        )
    };
    let bytes = batch().data().get_array_memory_size();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        for limit in [None, Some(bytes / 2)] {
            let provider = ConnectorTable::new(
                "sinkhole",
                Options::new(),
                Arc::new(Sinkhole {
                    log: Arc::default(),
                    fail_write: false,
                    fail_at: "stall",
                    table: schema(),
                }),
            );
            let sink = provider
                .writer(&WriteRequest::new(WriteMode::Append, "`t`", schema()))
                .unwrap();
            let root = TreePool::new(&MemoryConfig::default());
            let query = QueryContext::new(
                QueryId(7),
                WorkloadClass::Interactive,
                ExecConfig::default(),
                root.child("q", limit),
            );
            let ctx = TaskContext::new(
                Arc::clone(&query),
                TokioExecutor::deterministic(1).unwrap(),
                krishiv_memory::SpillOwner::new(),
                OperatorId(1),
                "write",
            );
            let global = sink.global_state(&ctx).unwrap();
            let mut local = sink.local_state(&ctx, &global).unwrap();
            let status = sink.sink(batch(), &mut local, &global).unwrap();
            match limit {
                None => {
                    assert!(matches!(status, SinkStatus::NeedMoreInput), "{status:?}");
                    assert!(query.pool().reserved() >= bytes);
                }
                Some(_) => {
                    assert!(
                        matches!(status, SinkStatus::NeedMemory { bytes: b } if b == bytes),
                        "{status:?}"
                    );
                }
            }
            query.cancel();
        }
    });
}

/// A batch the table's schema widens (`Int32` to `Int64`) is charged at the converted size: a
/// limit between the two sizes makes the sink ask for the larger.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one sink on its own thread"
)]
fn a_batch_that_grows_in_conversion_is_charged_at_the_converted_size() {
    use crate::operator::SinkStatus;
    use crate::{OperatorId, TaskContext};

    // A carrier change `check_frame` accepts: the same decimal on a wider array.
    let decimals = |carrier| Arc::new(Schema::new(vec![Field::new("id", carrier, false)]));
    let table = decimals(Arrow::Decimal128(10, 0));
    let narrow = arrow_array::Decimal64Array::from_iter_values(0..1024)
        .with_precision_and_scale(10, 0)
        .unwrap();
    let batch = Batch::new(
        RecordBatch::try_new(decimals(Arrow::Decimal64(10, 0)), vec![Arc::new(narrow)]).unwrap(),
    );
    let input = batch.data().get_array_memory_size();
    let wide = arrow_array::Decimal128Array::from_iter_values(0..1024)
        .with_precision_and_scale(10, 0)
        .unwrap();
    let converted = RecordBatch::try_new(Arc::clone(&table), vec![Arc::new(wide)])
        .unwrap()
        .get_array_memory_size();
    assert!(converted > input);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let provider = ConnectorTable::new(
            "sinkhole",
            Options::new(),
            Arc::new(Sinkhole {
                log: Arc::default(),
                fail_write: false,
                fail_at: "stall",
                table: Arc::clone(&table),
            }),
        );
        let sink = provider
            .writer(&WriteRequest::new(WriteMode::Append, "`t`", table))
            .unwrap();
        let root = TreePool::new(&MemoryConfig::default());
        let query = QueryContext::new(
            QueryId(8),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            root.child("q", Some(input + (converted - input) / 2)),
        );
        let ctx = TaskContext::new(
            Arc::clone(&query),
            TokioExecutor::deterministic(1).unwrap(),
            krishiv_memory::SpillOwner::new(),
            OperatorId(1),
            "write",
        );
        let global = sink.global_state(&ctx).unwrap();
        let mut local = sink.local_state(&ctx, &global).unwrap();
        let status = sink.sink(batch, &mut local, &global).unwrap();
        assert!(
            matches!(status, SinkStatus::NeedMemory { bytes } if bytes == converted),
            "{status:?}"
        );
        assert_eq!(query.pool().reserved(), 0, "the input's charge is returned");
        query.cancel();
    });
}
