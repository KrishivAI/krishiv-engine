// SPDX-License-Identifier: Apache-2.0
//! A result whose `mode` may wait for another reader's replay is made on the
//! blocking pool, never on a compute worker, and is the accumulator's own.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use arrow_array::Int64Array;
use futures::future::BoxFuture;

use super::*;
use crate::aggregate::mode::ModeAcc;
use crate::{Executor, TaskHandle};

/// An executor that counts its blocking-pool runs.
#[derive(Debug)]
struct Counting {
    inner: Arc<TokioExecutor>,
    runs: AtomicU64,
}

impl Executor for Counting {
    fn spawn(&self, class: WorkloadClass, fut: BoxFuture<'static, ()>) -> TaskHandle {
        self.inner.spawn(class, fut)
    }

    fn spawn_blocking(
        &self,
        f: Box<dyn FnOnce() + Send + 'static>,
    ) -> BoxFuture<'static, crate::Result<()>> {
        self.runs.fetch_add(1, Ordering::Relaxed);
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
        self.inner.now()
    }
}

/// `SELECT k, mode(v) ... GROUP BY k` over two groups of `n` different values:
/// its rows and the blocking-pool runs it took.
async fn run(n: i64, row_layout: bool) -> (Vec<String>, u64) {
    let s = schema(vec![("k", DataType::Int64), ("v", DataType::Int64)]);
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values((0..2 * n).map(|i| i % 2)));
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..2 * n));
    let plan = node(
        scan(&s, vec![vec![keys, values]]),
        spec(&s, vec![0], vec![agg(AggregateFunction::Mode, 1, &s)]),
    );
    let executor = Arc::new(Counting {
        inner: TokioExecutor::deterministic(1).unwrap(),
        runs: AtomicU64::new(0),
    });
    let runner = QueryRunner::new(Arc::clone(&executor) as Arc<dyn Executor>);
    let root = pool(1 << 30);
    let config = ExecConfig {
        agg_row_layout: row_layout,
        ..ExecConfig::default()
    };
    let q = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", Some(1 << 30)),
    );
    let mut stream = runner.execute(plan, Arc::clone(&q)).await.unwrap();
    let mut out = Vec::new();
    while let Some(b) = stream.next().await {
        out.push(b.unwrap());
    }
    drop(stream);
    q.finished().await;
    assert_eq!(root.reserved(), 0, "memory left after the query");
    (rows(&out), executor.runs.load(Ordering::Relaxed))
}

/// The rows [`run`] should return, from an accumulator per group.
fn want(n: i64) -> Vec<String> {
    let winner = |k: i64| {
        let mut a = ModeAcc::new(DataType::Int64, &AggregateFunction::Mode).unwrap();
        a.resize(1);
        let own: ArrayRef = Arc::new(Int64Array::from_iter_values((0..n).map(|i| 2 * i + k)));
        let group = vec![0; own.len()];
        a.fold(&group, &own, &|_| true, None).unwrap();
        a.in_phases();
        let won = a.evaluate(&[0]).unwrap();
        won.as_primitive::<Int64Type>().value(0)
    };
    (0..2).map(|k| format!("{k}|{}", winner(k))).collect()
}

#[tokio::test]
async fn a_large_replay_runs_on_the_blocking_pool() {
    for row_layout in [false, true] {
        let (small, runs) = run(100, row_layout).await;
        assert_eq!((small, runs), (want(100), 0), "rows: {row_layout}");
        let (large, runs) = run(3_000, row_layout).await;
        assert_eq!(large, want(3_000), "rows: {row_layout}");
        assert!(runs > 0, "rows: {row_layout}");
    }
}
