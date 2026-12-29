// SPDX-License-Identifier: Apache-2.0
//! Planning under a scheduler whose workers read only some plan features (ADR 0040).

use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysicalPlan, WorkerContext};
use krishiv_exec::{ExecutorConfig, QueryContext, QueryId, QueryRunner, Scheduler, TokioExecutor};
use krishiv_plan_codec::{Feature, FeatureKind, plan_features};
use krishiv_types::batch::Batch;

use crate::{EngineRuntime, Session};

/// The in-process runner, publishing `readers` as what every worker reads.
struct Readers {
    inner: QueryRunner,
    readers: Option<Vec<String>>,
}

impl Scheduler for Readers {
    fn submit(
        &self,
        plan: PhysicalPlan,
        worker: WorkerContext,
        query: Arc<QueryContext>,
    ) -> BoxFuture<'static, Result<BoxStream<'static, Result<Batch, KrishivError>>, KrishivError>>
    {
        self.inner.submit(plan, worker, query)
    }

    fn cancel(&self, query: QueryId) {
        self.inner.cancel(query);
    }

    fn reader_features(&self) -> Option<Vec<String>> {
        self.readers.clone()
    }
}

/// A session on a runtime whose scheduler publishes `readers`.
fn session_with(readers: Option<Vec<String>>) -> Session {
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let scheduler = Arc::new(Readers {
        inner: QueryRunner::new(Arc::clone(&executor) as _),
        readers,
    });
    let rt = EngineRuntime::builder()
        .executor(executor)
        .scheduler(scheduler)
        .build()
        .unwrap();
    Session::builder().runtime(rt).build().unwrap()
}

/// A query whose plan uses an optimization feature (a window group limit).
const QUERY: &str = "SELECT * FROM (SELECT id, row_number() OVER (PARTITION BY id % 3 ORDER BY id) AS rn \
     FROM range(100)) WHERE rn <= 2 ORDER BY id";

/// The features of `QUERY`'s plan and its rows, on a session whose
/// scheduler publishes `readers`.
fn plan_under(readers: Option<Vec<String>>) -> (Vec<Feature>, Vec<arrow_array::RecordBatch>) {
    let s = session_with(readers);
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let df = tokio.block_on(s.sql(QUERY)).unwrap();
    let analysis = tokio.block_on(df.analysis()).unwrap();
    let (_, physical) = tokio
        .block_on(s.physical(&analysis.analyzed, &analysis.env))
        .unwrap();
    let rows = tokio.block_on(df.collect()).unwrap();
    (plan_features(&physical).into_iter().collect(), rows)
}

fn semantic_ids() -> Vec<String> {
    Feature::ALL
        .iter()
        .filter(|f| f.kind() == FeatureKind::Semantic)
        .map(|f| f.id().to_owned())
        .collect()
}

#[test]
fn a_semantic_only_reader_gets_a_plan_without_optimization_features() {
    let (full, full_rows) = plan_under(None);
    assert!(
        full.iter().any(|f| f.kind() == FeatureKind::Optimization),
        "the query must use an optimization feature to test its mask: {full:?}"
    );
    let (masked, masked_rows) = plan_under(Some(semantic_ids()));
    assert!(
        masked.iter().all(|f| f.kind() == FeatureKind::Semantic),
        "{masked:?}"
    );
    assert_eq!(masked_rows, full_rows);
}

#[test]
fn every_feature_read_leaves_the_plan_unchanged() {
    let all = Feature::ALL.iter().map(|f| f.id().to_owned()).collect();
    assert_eq!(plan_under(Some(all)).0, plan_under(None).0);
}

#[test]
fn the_mask_never_shows_in_the_sessions_configuration() {
    let s = session_with(Some(semantic_ids()));
    let key = "spark.sql.optimizer.windowGroupLimitThreshold";
    let before = s.conf().get(key);
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio
        .block_on(async { s.sql(QUERY).await?.collect().await })
        .unwrap();
    assert_eq!(s.conf().get(key), before);
    assert_ne!(before.as_deref(), Some("-1"));
}

/// A plan field no configuration switches off is left out unless every worker reads it.
#[test]
fn a_feature_is_written_only_when_every_worker_reads_it() {
    let feature = Feature::TableWriteConflict;
    assert!(session_with(None).every_worker_reads(feature));
    let with = vec![feature.id().to_owned()];
    assert!(session_with(Some(with)).every_worker_reads(feature));
    assert!(!session_with(Some(semantic_ids())).every_worker_reads(feature));
}
