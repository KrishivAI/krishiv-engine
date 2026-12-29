// SPDX-License-Identifier: Apache-2.0
//! A query's core limit (`krishiv.query.maxCores`, `src/cores.rs`): how many
//! of its threads work at once, pipelines and blocking closures together; that
//! a query limited to one core ends whatever its drivers wait for; and that
//! the cores it leaves run other queries.
#![cfg(not(loom))]
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::SchemaRef;
use futures::StreamExt;
use krishiv_exec::testing::{BlockingGate, Break, Buffer, Count, Pipe, RangeSource, Scan, schema};
use krishiv_exec::{
    DEFAULT_BATCH_SIZE, ExecConfig, ExecNode, Executor, ExecutorConfig, GlobalState, LocalState,
    Operator, OperatorOutput, PipelineBuilder, QueryContext, QueryId, QueryRunner, Result, Sink,
    SinkStatus, Source, TaskContext, TokioClock, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{BoxFuture, MemoryConfig, MemoryPool, Spillable, TreePool};
use krishiv_types::batch::Batch;
use tokio::task::JoinHandle;

/// The rows each pipeline reads (`0..ROWS`), in morsels of [`MORSEL_ROWS`]:
/// enough of them for every thread of the tests' executors to have a driver.
const ROWS: i64 = 48 * DEFAULT_BATCH_SIZE as i64;
const MORSEL_ROWS: usize = 4 * DEFAULT_BATCH_SIZE;

fn root(limit: usize) -> Arc<TreePool> {
    TreePool::with_clock(
        &MemoryConfig {
            limit: Some(limit),
            quantum: 64 << 10,
            ..MemoryConfig::default()
        },
        Arc::new(TokioClock),
    )
}

fn query(root: &TreePool, id: u64, max_cores: Option<usize>) -> Arc<QueryContext> {
    QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        ExecConfig {
            morsel_rows: MORSEL_ROWS,
            max_cores,
            ..ExecConfig::default()
        },
        root.child(&format!("q{id}"), None),
    )
}

fn executor(threads: usize) -> Arc<TokioExecutor> {
    TokioExecutor::new(&ExecutorConfig {
        compute_threads: threads,
        blocking_threads: threads,
        ..ExecutorConfig::default()
    })
    .unwrap()
}

/// The values `plan` returns, once every task of its query has ended. A query
/// that hangs fails the test instead of the test run.
async fn run(runner: &QueryRunner, plan: Arc<dyn ExecNode>, q: &Arc<QueryContext>) -> Vec<i64> {
    let ended = async {
        let mut stream = runner.execute(plan, Arc::clone(q)).await.unwrap();
        let mut out = Vec::new();
        while let Some(b) = stream.next().await {
            let b = b.unwrap();
            out.extend_from_slice(b.data().column(0).as_primitive::<Int64Type>().values());
        }
        drop(stream);
        q.finished().await;
        out
    };
    tokio::time::timeout(PATIENCE, ended).await.unwrap()
}

fn scan() -> Arc<dyn ExecNode> {
    Arc::new(Scan(RangeSource::new(ROWS.unsigned_abs())))
}

/// A query that counts and sums the rows of [`scan`], and its result.
fn count() -> (Arc<dyn ExecNode>, [i64; 2]) {
    let plan = Break(scan(), Count::new(), false);
    (Arc::new(plan), [ROWS, ROWS * (ROWS - 1) / 2])
}

/// How long a test waits for what is bound to happen, before it fails.
const PATIENCE: Duration = Duration::from_secs(60);

/// Counts the threads that work at once.
#[derive(Default)]
struct Meter {
    /// (at work now, the most so far)
    threads: Mutex<(usize, usize)>,
    met: Condvar,
    /// The threads that have to be at work at once before one moves on.
    together: usize,
}

impl Meter {
    fn new(together: usize) -> Arc<Self> {
        Arc::new(Self {
            together,
            ..Self::default()
        })
    }

    /// Keeps the calling thread until `together` threads have been at work at
    /// once, however they are scheduled, and then for a moment, in which one
    /// thread too many would show.
    #[expect(
        clippy::disallowed_methods,
        reason = "stands in for work, so what overlaps does not depend on the machine's cores"
    )]
    fn work(&self) {
        let mut t = self.threads.lock().unwrap();
        t.0 += 1;
        t.1 = t.1.max(t.0);
        self.met.notify_all();
        let (t, late) = self
            .met
            .wait_timeout_while(t, PATIENCE / 2, |t| t.1 < self.together)
            .unwrap();
        drop(t);
        assert!(!late.timed_out(), "{} threads never met", self.together);
        std::thread::sleep(Duration::from_millis(1));
        self.threads.lock().unwrap().0 -= 1;
    }

    fn most(&self) -> usize {
        self.threads.lock().unwrap().1
    }
}

/// Waits until `query` is at `gate`. One that ends or fails before that fails
/// the test, as does one that takes longer than [`PATIENCE`].
async fn arrives<T>(query: &mut JoinHandle<T>, gate: &BlockingGate) {
    let arrived = async {
        while !gate.reached() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let ended = tokio::select! {
        ended = query => Some(ended.unwrap()),
        arrived = tokio::time::timeout(PATIENCE, arrived) => {
            arrived.unwrap();
            None
        }
    };
    assert!(ended.is_none(), "it ended before it was at the gate");
}

/// Runs `0` on every batch and passes it on.
struct Each(Arc<dyn Fn() + Send + Sync>);

impl Operator for Each {
    fn schema(&self) -> SchemaRef {
        schema()
    }

    fn local_state(&self, _ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(()))
    }

    fn execute(&self, input: &Batch, _local: &mut LocalState) -> Result<OperatorOutput> {
        (self.0)();
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
}

/// A [`Buffer`] whose `finalize` first runs closures on the blocking pool,
/// several at once.
struct Finalizing {
    buffer: Arc<Buffer>,
    meter: Arc<Meter>,
}

impl Sink for Finalizing {
    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        Sink::global_state(&*self.buffer, ctx)
    }

    fn local_state(&self, ctx: &TaskContext, g: &GlobalState) -> Result<LocalState> {
        Sink::local_state(&*self.buffer, ctx, g)
    }

    fn sink(&self, input: Batch, l: &mut LocalState, g: &GlobalState) -> Result<SinkStatus> {
        self.buffer.sink(input, l, g)
    }

    fn combine(&self, l: LocalState, g: &GlobalState) -> Result<()> {
        self.buffer.combine(l, g)
    }

    fn finalize<'a>(
        &'a self,
        g: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let closures = (0..16).map(|_| {
                let meter = Arc::clone(&self.meter);
                ctx.run_blocking(move || {
                    meter.work();
                    Ok(())
                })
            });
            futures::future::try_join_all(closures).await?;
            self.buffer.finalize(g, ctx).await
        })
    }
}

/// Pipelines that run together, each into a sink of its own; the result is
/// what the last one read.
struct Together(Vec<(Arc<dyn ExecNode>, Arc<Finalizing>)>);

impl ExecNode for Together {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        let mut last = None;
        for (input, sink) in &self.0 {
            let pipeline =
                b.child_pipeline(Arc::clone(sink) as Arc<dyn Sink>, Arc::clone(input))?;
            last = Some((Arc::clone(&sink.buffer), pipeline));
        }
        let (buffer, pipeline) = last.unwrap();
        b.set_breaker_source(buffer as Arc<dyn Source>, pipeline)
            .map(drop)
    }
}

/// Three pipelines at once, `each` run on every batch.
fn together(meter: &Arc<Meter>, each: &Arc<dyn Fn() + Send + Sync>) -> Arc<dyn ExecNode> {
    let one = || {
        let input = Pipe(scan(), Arc::new(Each(Arc::clone(each))));
        let sink = Finalizing {
            buffer: Buffer::new(false, None),
            meter: Arc::clone(meter),
        };
        (Arc::new(input) as Arc<dyn ExecNode>, Arc::new(sink))
    };
    Arc::new(Together((0..3).map(|_| one()).collect()))
}

/// The drivers of every pipeline and the closures they wait for work on as
/// many threads as the limit says, and on no more; without one the same query
/// takes more threads than either limit here.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_works_on_no_more_threads_than_its_limit() {
    let runner = QueryRunner::new(executor(4));
    let root = root(1 << 30);
    for (id, limit) in [(1, Some(1)), (2, Some(2)), (3, None)] {
        let meter = Meter::new(limit.unwrap_or(3));
        let each: Arc<dyn Fn() + Send + Sync> = {
            let meter = Arc::clone(&meter);
            Arc::new(move || meter.work())
        };
        let q = query(&root, id, limit);
        let mut values = run(&runner, together(&meter, &each), &q).await;
        values.sort_unstable();
        assert!(values.into_iter().eq(0..ROWS), "limit {limit:?}");
        // Without a limit three threads met, more than either limit allows.
        if let Some(limit) = limit {
            assert_eq!(meter.most(), limit, "threads at work at once");
            for (id, p) in q.metrics().pipelines {
                assert!(p.drivers <= limit as u64, "pipeline {id}: {p:?}");
            }
        }
    }
    assert_eq!(root.reserved(), 0);
}

/// At one core the drivers of a query still wait for memory, for spills, for
/// closures and for the reader of its result, and it ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_on_one_core_ends_whatever_its_drivers_wait_for() {
    let runner = QueryRunner::new(executor(4));
    // Room for a part of what the breakers hold, so they spill.
    let root = root(1 << 20);
    let q = query(&root, 1, Some(1));
    let buffer = || Buffer::with_finalize_yields(true, Some(Duration::from_millis(1)), 4);
    let (lower, upper) = (buffer(), buffer());
    let plan = Break(
        Arc::new(Break(scan(), Arc::clone(&lower), false)),
        Arc::clone(&upper),
        false,
    );
    let mut values = run(&runner, Arc::new(plan), &q).await;
    values.sort_unstable();
    assert!(values.into_iter().eq(0..ROWS));
    assert!(
        !lower.spilled_at().is_empty() || !upper.spilled_at().is_empty(),
        "nothing spilled"
    );
    assert_eq!(root.reserved(), 0);
}

/// A closure that holds the query's only core does not keep its driver from
/// giving memory back: the arbitrator waits only so long for the driver to
/// begin (`krishiv.memory.spillWaitTimeout`), then it aborts a query.
#[tokio::test(flavor = "multi_thread")]
async fn a_driver_gives_memory_back_while_a_closure_holds_the_only_core() {
    let runner = QueryRunner::new(executor(2));
    let root = root(1 << 30);
    let q = query(&root, 1, Some(1));
    let gate = BlockingGate::new();
    let buffer = Buffer::with_finalize_gate(Arc::clone(&gate));
    let plan = Arc::new(Break(scan(), Arc::clone(&buffer), false));
    let mut running = tokio::spawn(async move { run(&runner, plan, &q).await });
    arrives(&mut running, &gate).await;
    let asked = buffer.signals()[0].request_spill(1);
    let freed = tokio::time::timeout(Duration::from_secs(10), asked).await;
    // Before any assertion, so a failure does not leave the closure waiting.
    gate.open();
    assert!(freed.unwrap() > 0);
    let mut values = running.await.unwrap();
    values.sort_unstable();
    assert!(values.into_iter().eq(0..ROWS));
    assert_eq!(root.reserved(), 0);
}

/// A limited query that keeps its thread busy, here until the test lets it go
/// on, leaves the other thread to other queries. Without the limit it would
/// hold both, and the light query would end only after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_limited_query_leaves_the_other_cores_to_other_queries() {
    let runner = Arc::new(QueryRunner::new(executor(2)));
    let root = root(1 << 30);
    let gate = BlockingGate::new();
    let each: Arc<dyn Fn() + Send + Sync> = {
        let gate = Arc::clone(&gate);
        Arc::new(move || gate.pass())
    };
    let mut heavy = {
        let (runner, q) = (Arc::clone(&runner), query(&root, 1, Some(1)));
        let plan = together(&Arc::default(), &each);
        tokio::spawn(async move { run(&runner, plan, &q).await.len() })
    };
    arrives(&mut heavy, &gate).await;
    let (light, result) = count();
    assert_eq!(run(&runner, light, &query(&root, 2, None)).await, result);
    assert!(!heavy.is_finished());
    gate.open();
    assert_eq!(heavy.await.unwrap() as i64, ROWS);
    assert_eq!(root.reserved(), 0);
}

/// A limit past what the executor has changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_above_the_executors_threads_keeps_its_parallelism() {
    let executor = executor(2);
    let runner = QueryRunner::new(Arc::clone(&executor) as Arc<dyn Executor>);
    let root = root(1 << 30);
    let q = query(&root, 1, Some(usize::MAX));
    let (plan, result) = count();
    assert_eq!(run(&runner, plan, &q).await, result);
    let most = q.metrics().pipelines.values().map(|p| p.drivers).max();
    assert_eq!(most, Some(2));
    assert_eq!(root.reserved(), 0);
}
