// SPDX-License-Identifier: Apache-2.0
//! The repartition's sink and source, driven by hand.

#![expect(
    clippy::disallowed_methods,
    reason = "the test removes its own spill directory"
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_memory::{
    MemoryConfig, MemoryPool, SpillConfig, SpillManager, SpillOwner, SpillScope, TreePool,
};
use krishiv_types::batch::Batch;

use super::Buckets;
use super::Repartition;
use super::Split;
use crate::ExecNode;
use crate::context::{ExecConfig, OperatorId, QueryContext, QueryId, TaskContext};
use crate::executor::{Executor, TokioExecutor, WorkloadClass};
use crate::operator::{Sink, Source};
use crate::pipeline::PipelineBuilder;
use crate::planner::WriteClustering;

/// Clusters on one column of the input.
#[derive(Debug)]
struct Column(usize);

impl WriteClustering for Column {
    fn keys(&self, batch: &RecordBatch) -> crate::error::Result<Vec<ArrayRef>> {
        Ok(vec![Arc::clone(batch.column(self.0))])
    }
}
use crate::testing::{Count, Scan};

/// `rows` rows of `(key, id)`; `key(row)` gives the key.
fn batch(rows: std::ops::Range<i64>, key: impl Fn(i64) -> i64) -> Batch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let keys = Int64Array::from_iter_values(rows.clone().map(key));
    let ids = Int64Array::from_iter_values(rows);
    Batch::new(RecordBatch::try_new(schema, vec![Arc::new(keys), Arc::new(ids)]).unwrap())
}

/// Runs two sink drivers (spilling the first batch of each when `scope` is
/// given) and two source drivers; returns what each source driver read as
/// `id -> key`.
async fn run(
    key: impl Fn(i64) -> i64 + Copy,
    scope: Option<SpillScope>,
) -> [BTreeMap<i64, i64>; 2] {
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", None),
    );
    let ctx = || {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(0),
            "Repartition",
        )
    };
    let spills = scope.is_some();
    let split = Arc::new(Split {
        keys: Arc::new(Column(0)),
        schema: batch(0..0, key).data().schema(),
        spill: scope,
        buckets: 8,
    });
    let sink_ctx = ctx();
    let global = Sink::global_state(&*split, &sink_ctx).unwrap();
    for driver in 0..2 {
        let ctx = ctx();
        let mut local = Sink::local_state(&*split, &ctx, &global).unwrap();
        let start = driver * 1000;
        split
            .sink(batch(start..start + 500, key), &mut local, &global)
            .unwrap();
        if spills {
            assert!(split.spill(&mut local, 1, &ctx).await.unwrap() > 0);
        }
        split
            .sink(batch(start + 500..start + 1000, key), &mut local, &global)
            .unwrap();
        split.combine(local, &global).unwrap();
    }

    let source = Buckets(split);
    let source_ctx = ctx().with_dependency(Arc::clone(&global));
    let shared = Source::global_state(&source, &source_ctx).unwrap();
    let mut read: [BTreeMap<i64, i64>; 2] = Default::default();
    let mut locals = [
        Source::local_state(&source, &source_ctx, &shared).unwrap(),
        Source::local_state(&source, &source_ctx, &shared).unwrap(),
    ];
    // The drivers take turns, so both claim buckets.
    let mut open = [true; 2];
    while open.contains(&true) {
        for ((local, seen), open) in locals.iter_mut().zip(&mut read).zip(&mut open) {
            if !*open {
                continue;
            }
            let Some(out) = source.get_data(local, &shared).await.unwrap() else {
                *open = false;
                continue;
            };
            let column = |i: usize| {
                out.data()
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone()
            };
            for (k, id) in column(0).values().iter().zip(column(1).values()) {
                assert_eq!(seen.insert(*id, *k), None, "row {id} read twice");
            }
        }
    }
    drop((locals, shared, global, source, source_ctx, sink_ctx));
    assert_eq!(root.reserved(), 0);
    read
}

/// Every row comes out once, and no key reaches both drivers.
fn check(read: &[BTreeMap<i64, i64>; 2], key: impl Fn(i64) -> i64) {
    assert_eq!(read[0].len() + read[1].len(), 2000);
    for (id, k) in read.iter().flatten() {
        assert_eq!(*k, key(*id), "row {id}");
    }
    let [a, b] = read;
    assert!(a.values().all(|k| !b.values().any(|other| other == k)));
}

#[tokio::test]
async fn each_key_goes_to_one_driver() {
    let key = |row| row % 37;
    check(&run(key, None).await, key);
}

#[tokio::test]
async fn a_hot_key_goes_whole_to_one_driver() {
    let key = |_| 7;
    let read = run(key, None).await;
    check(&read, key);
    assert!(read.iter().any(BTreeMap::is_empty));
}

#[tokio::test]
async fn spilled_buckets_are_read_back() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("repartition-unit-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let key = |row| row % 37;
    let read = run(key, Some(manager.scope().unwrap())).await;
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
    check(&read, key);
}

#[test]
fn one_driver_adds_no_pipeline() {
    let pipelines = |drivers| {
        let node = Arc::new(Repartition {
            input: Arc::new(Scan(Count::new())),
            keys: Arc::new(Column(0)),
            schema: batch(0..0, |row| row).data().schema(),
            spill: None,
        });
        let mut builder = PipelineBuilder::new(Count::new()).with_parallelism(drivers);
        node.build_pipelines(&mut builder).unwrap();
        builder.finish().unwrap().0.len()
    };
    assert_eq!(pipelines(1), 1);
    assert_eq!(pipelines(4), 2);
}
