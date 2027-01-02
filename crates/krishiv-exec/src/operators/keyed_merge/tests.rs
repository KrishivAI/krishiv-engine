// SPDX-License-Identifier: Apache-2.0
//! The merge against a per-key model, over random versions, batch sizes, driver counts and memory; and the
//! cases of ADR 0079, each seen in Spark.
#![expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing; never runs on a compute worker"
)]
#![expect(clippy::unwrap_used, reason = "test helpers fail the test on an error")]

use krishiv_common::error::ErrorClass;
use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Int8Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use futures::StreamExt;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use proptest::prelude::*;

use super::*;
use crate::planner::nodes::{BreakerNode, OperatorNode, SourceNode};
use crate::testing::Batches;
use crate::{
    ExecConfig, ExecNode, QueryContext, QueryId, QueryRunner, TokioClock, TokioExecutor,
    WorkloadClass,
};

fn pool(limit: usize) -> Arc<TreePool> {
    TreePool::with_clock(
        &MemoryConfig {
            limit: Some(limit),
            quantum: 16 << 10,
            spill_wait_timeout: Duration::from_secs(5),
            abort_release_timeout: Duration::from_secs(30),
            spill_scratch_reserve: krishiv_memory::DEFAULT_SPILL_SCRATCH_RESERVE,
            resident_guard: true,
        },
        Arc::new(TokioClock),
    )
}

/// Scope, key, sequence, kind, ordering. The row's number is added as `id`.
type Version = (i32, i64, i64, RowKind, Option<i64>);

use RowKind::{Base, Data, Delete, DeleteRecord};

/// The rows of each key, as the model keeps them.
type Groups = BTreeMap<(i32, i64), Vec<(i64, i64, RowKind, Option<i64>)>>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("scope", DataType::Int32, false),
        Field::new("key", DataType::Int64, false),
        Field::new("sequence", DataType::Int64, false),
        Field::new("kind", DataType::Int8, false),
        Field::new("ordering", DataType::Int64, true),
        Field::new("id", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
    ]))
}

fn batches(rows: &[Version], split: usize) -> Vec<Batch> {
    let numbered: Vec<(i64, &Version)> = (0..).zip(rows).collect();
    numbered
        .chunks(split.max(1))
        .map(|rows| {
            let columns: Vec<arrow_array::ArrayRef> = vec![
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1.2))),
                Arc::new(Int8Array::from_iter_values(
                    rows.iter().map(|r| r.1.3 as i8),
                )),
                Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.1.4))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|r| format!("the text of row {}", r.0)),
                )),
            ];
            Batch::new(RecordBatch::try_new(schema(), columns).unwrap())
        })
        .collect()
}

fn merge_plan(event_time: bool) -> KeyedMergePlan {
    KeyedMergePlan {
        key: vec![0, 1],
        sequence: 2,
        rule: MergeRule::Hudi {
            kind: 3,
            ordering: event_time.then_some(4),
        },
    }
}

/// The ids kept, in order, of `rows` sorted and merged by `drivers` drivers.
async fn run(
    rows: &[Version],
    split: usize,
    batch_size: usize,
    drivers: usize,
    event_time: bool,
) -> crate::Result<Vec<i64>> {
    let plan = merge_plan(event_time);
    let sort = Arc::new(
        super::super::Sort::new(schema(), &plan.sort_keys(), None)?.with_hash_buckets(&plan.key)?,
    );
    let node: Arc<dyn ExecNode> = Arc::new(OperatorNode {
        input: Arc::new(BreakerNode {
            input: Arc::new(SourceNode(Batches::new(schema(), batches(rows, split)))),
            sink: Arc::clone(&sort) as Arc<dyn crate::Sink>,
            source: sort,
            ordered: false,
        }),
        op: Arc::new(KeyedMerge::new(schema(), &plan)?),
    });
    let root = pool(1 << 30);
    let q = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig {
            batch_size,
            ..ExecConfig::default()
        },
        root.child("q", Some(1 << 30)),
    );
    let runner = QueryRunner::new(TokioExecutor::deterministic(drivers)?);
    let result = async {
        let mut stream = runner.execute(node, Arc::clone(&q)).await?;
        let mut ids = Vec::new();
        while let Some(b) = stream.next().await {
            let b = b?;
            let column = b.data().column(5).as_primitive::<Int64Type>().clone();
            let text = b.data().column(6).as_string::<i32>().clone();
            assert_eq!(
                b.data().column(0).as_primitive::<Int32Type>().len(),
                column.len()
            );
            for (i, id) in column.values().iter().enumerate() {
                assert_eq!(text.value(i), format!("the text of row {id}"));
                ids.push(*id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }
    .await;
    drop(q);
    assert_eq!(root.reserved(), 0, "the query pool is empty at the end");
    result
}

/// Whether `new` replaces `old`, as Hudi's event-time merge says it.
fn newer_wins(new: (RowKind, Option<i64>), old: (RowKind, Option<i64>)) -> bool {
    match (new, old) {
        (_, (Delete | DeleteRecord, None)) => new.0 != Delete,
        ((_, Some(n)), (_, Some(o))) => n >= o,
        _ => true,
    }
}

/// The ids kept of `rows`, one key at a time.
fn model(rows: &[Version], event_time: bool) -> Vec<i64> {
    let mut groups: Groups = BTreeMap::new();
    for (id, r) in (0..).zip(rows) {
        groups
            .entry((r.0, r.1))
            .or_default()
            .push((r.2, id, r.3, r.4));
    }
    let mut kept = Vec::new();
    for mut versions in groups.into_values() {
        versions.sort_by_key(|v| (v.0, v.1));
        let wins = |new: (RowKind, Option<i64>), old: (RowKind, Option<i64>)| {
            !event_time || newer_wins(new, old)
        };
        let (base, logs): (Vec<_>, Vec<_>) = versions.into_iter().partition(|v| v.2 == Base);
        let mut winner: Option<(i64, RowKind, Option<i64>)> = None;
        for (_, id, kind, ordering) in logs {
            if winner.is_none_or(|w| wins((kind, ordering), (w.1, w.2))) {
                winner = Some((id, kind, ordering));
            }
        }
        let mut base = base.into_iter();
        if let Some(first) = base.next()
            && winner.is_none_or(|w| !wins((w.1, w.2), (Base, first.3)))
        {
            winner = Some((first.1, Data, None));
        }
        kept.extend(winner.filter(|w| w.1 == Data).map(|w| w.0));
        kept.extend(base.map(|v| v.1));
    }
    kept.sort_unstable();
    kept
}

/// Versions with a distinct sequence each, bases after logs, and only deletes without an ordering value.
fn versions() -> impl Strategy<Value = Vec<Version>> {
    let row = (0..3_i32, 0..6_i64, 0..8_u8, 0..4_i64);
    proptest::collection::vec(row, 0..80).prop_map(|rows| {
        (0..)
            .zip(rows)
            .map(|(i, (scope, key, kind, ordering))| match kind {
                0..=2 => (scope, key, i, Data, Some(ordering)),
                3 => (scope, key, i, Delete, None),
                4 => (scope, key, i, Delete, Some(ordering)),
                5 => (scope, key, i, DeleteRecord, None),
                _ => (scope, key, 1_000 + i, Base, Some(ordering)),
            })
            .collect()
    })
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 200, ..ProptestConfig::default() })]

    #[test]
    fn keeps_the_rows_the_model_keeps(
        rows in versions(),
        split in 1..20_usize,
        batch_size in 1..9_usize,
        drivers in 1..5_usize,
        event_time in any::<bool>(),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ids = runtime
            .block_on(run(&rows, split, batch_size, drivers, event_time))
            .unwrap();
        prop_assert_eq!(ids, model(&rows, event_time));
    }
}

/// The ids kept of one key's versions, given oldest log first, one row a batch and all in one batch.
async fn kept(versions: &[(RowKind, Option<i64>)]) -> Vec<i64> {
    let rows: Vec<Version> = (0..)
        .zip(versions)
        .map(|(i, &(kind, ordering))| (0, 7, i, kind, ordering))
        .collect();
    let one = run(&rows, 1, 1, 1, true).await.unwrap();
    assert_eq!(one, run(&rows, 100, 100, 1, true).await.unwrap());
    one
}

#[tokio::test]
async fn a_stale_insert_after_a_delete_leaves_the_base_row() {
    // SQL DELETE writes no ordering value; the base row is merged last.
    let delete = (Delete, None);
    assert_eq!(
        kept(&[delete, (Data, Some(5)), (Base, Some(10))]).await,
        [2]
    );
    assert_eq!(
        kept(&[delete, (Data, Some(15)), (Base, Some(10))]).await,
        [1]
    );
}

#[tokio::test]
async fn at_equal_ordering_the_newer_version_wins_a_delete_too() {
    assert_eq!(
        kept(&[(Data, Some(3)), (Data, Some(3)), (Base, Some(3))]).await,
        [1]
    );
    assert_eq!(kept(&[(Data, Some(3)), (Delete, Some(3))]).await, [0; 0]);
}

#[tokio::test]
async fn a_delete_with_an_ordering_value_loses_to_a_greater_one() {
    assert_eq!(kept(&[(Delete, Some(5)), (Base, Some(10))]).await, [1]);
    assert_eq!(kept(&[(Delete, None), (Base, Some(10))]).await, [0; 0]);
}

#[tokio::test]
async fn only_a_data_row_replaces_a_delete_without_an_ordering_value() {
    let (first, insert, base) = ((Delete, None), (Data, Some(5)), (Base, Some(10)));
    assert_eq!(kept(&[first, (Delete, Some(20)), insert, base]).await, [3]);
    // A delete stored as a record takes its place, and is then newer than the insert.
    assert_eq!(
        kept(&[first, (DeleteRecord, Some(20)), insert, base]).await,
        [0; 0]
    );
}

#[tokio::test]
async fn only_the_first_base_row_of_a_key_is_merged() {
    assert_eq!(
        kept(&[(Data, Some(9)), (Base, Some(1)), (Base, Some(2))]).await,
        [0, 2]
    );
    assert_eq!(
        kept(&[(Delete, None), (Base, Some(1)), (Base, Some(2))]).await,
        [2]
    );
}

#[tokio::test]
async fn a_null_ordering_value_of_a_data_row_is_an_error_once_it_is_compared() {
    let rows = |other| [(0, 1, 0, Data, None), (0, 1, 1, other, Some(1))];
    let e = run(&rows(Data), 8, 8, 1, true).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(e.to_string().contains("ordering value is NULL"), "{e}");
    // By commit time nothing is compared, and alone the row has nothing to be compared with.
    assert_eq!(run(&rows(Data), 8, 8, 1, false).await.unwrap(), [1]);
    assert_eq!(run(&rows(Base)[..1], 8, 8, 1, true).await.unwrap(), [0]);
}

#[test]
fn a_plan_that_does_not_fit_its_input_is_refused() {
    let plan = |key: Vec<usize>, kind| KeyedMergePlan {
        key,
        sequence: 2,
        rule: MergeRule::Hudi {
            kind,
            ordering: None,
        },
    };
    assert!(KeyedMerge::new(schema(), &plan(vec![0], 3)).is_ok());
    for bad in [
        plan(vec![], 3),
        plan(vec![0], 1),
        plan(vec![0], 99),
        plan(vec![99], 3),
        KeyedMergePlan {
            sequence: 99,
            ..plan(vec![0], 3)
        },
    ] {
        let e = KeyedMerge::new(schema(), &bad).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::InternalError, "{bad:?}");
    }
}
