// SPDX-License-Identifier: Apache-2.0
//! The sort-merge join source's metrics: its buckets' merges on the blocking
//! pool count on the source's own context.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::future::BoxFuture;
use krishiv_memory::{MemoryConfig, MemoryPool, SpillOwner, TreePool};
use krishiv_types::batch::Batch;

use super::SortMergeJoin;
use crate::context::{ExecConfig, OperatorId, QueryContext, QueryId, TaskContext};
use crate::executor::{Executor, TaskHandle, TokioExecutor, WorkloadClass};
use crate::join::{JoinSpec, JoinType};
use crate::operator::{Sink, SinkStatus, Source};

/// An executor whose clock moves at least 1 ms between two reads, and which
/// counts its blocking-pool runs: work that `counted` measures adds at least
/// 1 ms per run, so a pool run left off the counter shows as a shortfall.
/// Extra clock reads only add time, so the bound cannot fail spuriously.
#[derive(Debug)]
struct SteppingClock {
    inner: Arc<dyn Executor>,
    reads: AtomicU32,
    pool_runs: AtomicU64,
}

impl Executor for SteppingClock {
    fn spawn(&self, class: WorkloadClass, fut: BoxFuture<'static, ()>) -> TaskHandle {
        self.inner.spawn(class, fut)
    }

    fn spawn_blocking(
        &self,
        f: Box<dyn FnOnce() + Send + 'static>,
    ) -> BoxFuture<'static, crate::Result<()>> {
        self.pool_runs.fetch_add(1, Ordering::Relaxed);
        self.inner.spawn_blocking(f)
    }

    fn io_handle(&self) -> &tokio::runtime::Handle {
        self.inner.io_handle()
    }

    fn compute_handle(&self) -> &tokio::runtime::Handle {
        self.inner.compute_handle()
    }

    fn parallelism(&self) -> usize {
        self.inner.parallelism()
    }

    fn now(&self) -> Instant {
        let step = self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.now() + Duration::from_millis(u64::from(step))
    }
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test runtime's `block_on`; never runs on a compute worker"
)]
async fn a_merge_joins_bucket_merges_count_on_its_context() {
    let inner: Arc<dyn Executor> = TokioExecutor::new(&crate::ExecutorConfig {
        compute_threads: 1,
        io_threads: 1,
        blocking_threads: 1,
        io_blocking_threads: 1,
        release_when_idle: false,
    })
    .unwrap_or_else(|e| unreachable!("{e}"));
    let clock = Arc::new(SteppingClock {
        inner,
        reads: AtomicU32::new(0),
        pool_runs: AtomicU64::new(0),
    });
    let executor: Arc<dyn Executor> = Arc::clone(&clock) as Arc<dyn Executor>;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let join = SortMergeJoin::try_new(JoinSpec {
        join_type: JoinType::Inner,
        probe_schema: Arc::clone(&schema),
        build_schema: Arc::clone(&schema),
        probe_keys: vec![0],
        build_keys: vec![0],
        null_safe: vec![false],
        filter: None,
        single_match: false,
        spill: None,
    })
    .unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig {
            batch_size: 1000,
            ..ExecConfig::default()
        },
        root.child("q", None),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "SortMergeJoin",
        )
    };
    let mut sorted = Vec::new();
    for (op, sort) in [(0, &join.left_sort), (1, &join.right_sort)] {
        let sink_ctx = ctx(op);
        let global = Sink::global_state(sort.as_ref(), &sink_ctx).unwrap();
        let mut local = Sink::local_state(sort.as_ref(), &sink_ctx, &global).unwrap();
        for b in 0..10_i64 {
            let k = (b * 1000..(b + 1) * 1000).map(|i| (i * 2_654_435_761) % 4_001);
            let k: ArrayRef = Arc::new(Int64Array::from_iter_values(k));
            let batch = Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![k]).unwrap());
            assert!(matches!(
                sort.sink(batch, &mut local, &global).unwrap(),
                SinkStatus::NeedMoreInput
            ));
        }
        sort.combine(local, &global).unwrap();
        sort.finalize(&global, &sink_ctx).await.unwrap();
        sorted.push((global, sink_ctx));
    }
    let source_ctx = ctx(2)
        .with_dependency(Arc::clone(&sorted[0].0))
        .with_second_dependency(Arc::clone(&sorted[1].0));
    let runs_before = clock.pool_runs.load(Ordering::Relaxed);
    let global = join.global_state(&source_ctx).unwrap();
    let mut local = join.local_state(&source_ctx, &global).unwrap();
    let mut rows = 0;
    while let Some(b) = join.get_data(&mut local, &global).await.unwrap() {
        rows += b.num_rows();
    }
    assert!(rows > 0);
    let runs = clock.pool_runs.load(Ordering::Relaxed) - runs_before;
    assert!(runs > 0, "the source ran no work on the blocking pool");
    // Every pool run of the source phase is `counted` (each adds >= 1 ms on
    // this clock); one left off the counter would fall short of the bound.
    assert!(
        source_ctx.blocking_time() >= Duration::from_millis(runs),
        "{runs} pool runs, but only {:?} counted on the join source",
        source_ctx.blocking_time()
    );
    drop((local, global, source_ctx, sorted));
    assert_eq!(root.reserved(), 0);
}
