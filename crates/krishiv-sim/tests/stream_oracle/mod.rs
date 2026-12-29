// SPDX-License-Identifier: Apache-2.0
//! What the batch == stream oracles of the streaming operators share: random numbers, test batches and the batch run.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_exec::physical::WorkerContext;
use krishiv_exec::planner::{DefaultPlanner, MemoryTables, PhysicalPlanner as _, PlanningContext};
use krishiv_exec::{
    ExecConfig, Executor, QueryContext, QueryRunner, Scheduler as _, TokioClock, TokioExecutor,
    WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::testing::context;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf};
use krishiv_types::batch::Batch;

/// One second, in microseconds.
pub(crate) const S: i64 = 1_000_000;
/// The event time the schedules start at.
pub(crate) const START: i64 = 1_700_000_000 * S;
pub(crate) const NO_WATERMARK: i64 = i64::MIN;

/// `SplitMix64`.
pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// In `0..n`.
    pub(crate) fn below(&mut self, n: i64) -> i64 {
        i64::try_from(self.next() % u64::try_from(n).unwrap()).unwrap()
    }

    /// True `percent` times in a hundred.
    pub(crate) fn chance(&mut self, percent: i64) -> bool {
        self.below(100) < percent
    }

    pub(crate) fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[usize::try_from(self.below(i64::try_from(of.len()).unwrap())).unwrap()]
    }
}

pub(crate) fn timestamp() -> ArrowType {
    ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

pub(crate) fn batch_of(columns: Vec<ArrayRef>) -> Batch {
    let fields = columns.iter().enumerate();
    let fields = fields.map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true));
    let schema = Schema::new(fields.collect::<Vec<_>>());
    Batch::new(RecordBatch::try_new(Arc::new(schema), columns).unwrap())
}

/// The rows of a query of two BIGINT columns without NULLs.
pub(crate) async fn run_batch(sql: &str) -> Vec<(i64, i64)> {
    let conf = ResolutionConf {
        ansi: true,
        ..Default::default()
    };
    let context = context(MemoryCatalog::default(), conf);
    let options = krishiv_sql::ParserOptions::default();
    let plan = krishiv_sql::parse_and_lower(sql, &options, SourceId(0)).unwrap();
    let plan = DefaultAnalyzer.analyze(&plan, &context).await.unwrap().plan;
    let plan = krishiv_optimizer::optimize(&plan).unwrap();
    let tables = Arc::new(MemoryTables::new());
    let planning = PlanningContext::new(Arc::clone(&tables) as _, Arc::new(Config::new()));
    let plan = DefaultPlanner.plan(&plan, &planning).unwrap();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let pool: Arc<dyn MemoryPool> =
        TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
    let query = QueryContext::new(
        krishiv_exec::QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig {
            seed: Some(1),
            ..Default::default()
        },
        pool.child("q", None),
    );
    let worker = WorkerContext::new(tables as _);
    let runner = QueryRunner::new(executor);
    let mut stream = runner
        .submit(plan, worker, Arc::clone(&query))
        .await
        .unwrap();
    let mut pairs = Vec::new();
    while let Some(batch) = stream.next().await {
        let (batch, _) = batch.unwrap().into_parts();
        let [l, r] = [0, 1].map(|c| batch.column(c).as_primitive::<Int64Type>());
        pairs.extend(l.values().iter().copied().zip(r.values().iter().copied()));
    }
    drop(stream);
    query.finished().await;
    pairs
}
