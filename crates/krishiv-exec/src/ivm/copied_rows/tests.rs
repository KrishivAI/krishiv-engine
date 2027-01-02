// SPDX-License-Identifier: Apache-2.0
//! The two sides of a rewrite, read batch by batch, give their difference.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Float64Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field};
use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool, TreePool};

use super::*;

fn memory(limit: Option<usize>) -> Reservation {
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit,
        quantum: 1 << 10,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    ConsumerHandle::register(pool, "test", None).reservation()
}

fn batch(rows: &[Option<i64>]) -> RecordBatch {
    let schema = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(Int64Array::from(rows.to_vec()))],
    )
    .unwrap()
}

/// The changes of a commit that replaces `removed` by `added`: the sum of their weights by row, and how many rows
/// they have.
fn changes(
    removed: &[RecordBatch],
    added: &[RecordBatch],
    memory: Reservation,
) -> (BTreeMap<Option<i64>, i64>, usize) {
    let mut rewrite = CopiedRows::new(removed[0].schema_ref(), memory);
    for batch in removed {
        rewrite.count(batch).unwrap();
    }
    let mut out = Vec::new();
    for batch in added {
        out.extend(rewrite.inserted(batch.clone()).unwrap());
    }
    // The second read of the removed files need not give the order of the first.
    for batch in removed.iter().rev() {
        out.extend(rewrite.retracted(batch.clone()).unwrap());
    }
    rewrite.finish().unwrap();
    let mut sums = BTreeMap::new();
    let mut rows = 0;
    for batch in out {
        let Weights::Const(weight) = *batch.weights() else {
            panic!("one weight per side");
        };
        rows += batch.num_rows();
        for value in batch.data().column(0).as_primitive::<Int64Type>() {
            *sums.entry(value).or_default() += weight;
        }
    }
    sums.retain(|_, weight| *weight != 0);
    (sums, rows)
}

#[test]
fn only_the_rows_that_differ_are_returned() {
    let removed = [
        batch(&[Some(1), Some(2), None]),
        batch(&[Some(2), Some(2), Some(3)]),
    ];
    let added = [
        batch(&[Some(3), Some(2), Some(9)]),
        batch(&[None, None, Some(1)]),
    ];
    let (sums, rows) = changes(&removed, &added, memory(None));
    assert_eq!(
        sums,
        BTreeMap::from([(None, 1), (Some(2), -2), (Some(9), 1)])
    );
    assert_eq!(rows, 4);
}

#[test]
fn a_copy_of_every_row_changes_nothing() {
    let rows = [batch(&[Some(1), Some(1), None])];
    assert_eq!(changes(&rows, &rows, memory(None)), (BTreeMap::new(), 0));
}

/// With too little memory fewer copies cancel, and the sum is the same.
#[test]
fn too_little_memory_returns_more_rows_with_the_same_sum() {
    let all: Vec<Option<i64>> = (0..20_000).map(Some).collect();
    let removed: Vec<_> = all.chunks(1_000).map(batch).collect();
    let mut after = all.clone();
    after[7] = Some(-7);
    let added: Vec<_> = after.chunks(1_000).map(batch).collect();
    let expected = BTreeMap::from([(Some(-7), 1), (Some(7), -1)]);

    let (sums, rows) = changes(&removed, &added, memory(None));
    assert_eq!((&sums, rows), (&expected, 2));
    let (sums, some) = changes(&removed, &added, memory(Some(600 << 10)));
    assert_eq!(sums, expected);
    assert!((3..40_000).contains(&some), "{some}");
    let (sums, none) = changes(&removed, &added, memory(Some(1)));
    assert_eq!((sums, none), (expected, 40_000));
}

/// Equal to SQL, but not the same stored value: a view that shows it must get the new one.
#[test]
fn zeros_of_both_signs_are_two_rows() {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Float64, true)]));
    let batch = |value: f64| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![value]))],
        )
        .unwrap()
    };
    let mut rewrite = CopiedRows::new(&schema, memory(None));
    rewrite.count(&batch(0.0)).unwrap();
    assert!(rewrite.inserted(batch(-0.0)).unwrap().is_some());
    assert!(rewrite.retracted(batch(0.0)).unwrap().is_some());
    rewrite.finish().unwrap();
}

#[test]
fn rows_without_columns_cancel_by_number() {
    let rows = |n| {
        let options = RecordBatchOptions::new().with_row_count(Some(n));
        RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap()
    };
    let mut rewrite = CopiedRows::new(&Schema::empty(), memory(None));
    rewrite.count(&rows(5)).unwrap();
    assert!(rewrite.inserted(rows(3)).unwrap().is_none());
    let left = rewrite.retracted(rows(5)).unwrap().unwrap();
    assert_eq!((left.num_rows(), left.weights()), (2, &Weights::Const(-1)));
    rewrite.finish().unwrap();
}

#[test]
fn a_removed_row_that_is_gone_the_second_time_is_an_error() {
    let mut rewrite = CopiedRows::new(batch(&[]).schema_ref(), memory(None));
    rewrite.count(&batch(&[Some(1), Some(2)])).unwrap();
    rewrite.retracted(batch(&[Some(1)])).unwrap();
    rewrite.finish().unwrap_err();
}
