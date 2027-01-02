// SPDX-License-Identifier: Apache-2.0
//! The rows of a constant relation, and when they are given.

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;

use super::*;

async fn batches(constant: Constant) -> Vec<Batch> {
    let units = constant.units(None, VERSION).await.unwrap();
    assert_eq!(units.len(), 1);
    let mut reader = constant.reader(units[0].clone()).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = reader.next().await.unwrap() {
        batches.push(batch);
    }
    batches
}

async fn range(start: i64, end: i64, step: i64) -> Vec<i64> {
    let batches = batches(Constant::Range { start, end, step }).await;
    let numbers = |batch: &Batch| {
        let column = batch.data().column(0).as_primitive::<Int64Type>();
        column.values().to_vec()
    };
    batches.iter().flat_map(numbers).collect()
}

#[tokio::test]
async fn a_constant_has_rows_in_the_first_refresh_only() {
    let one = batches(Constant::OneRow).await;
    assert_eq!(one.len(), 1);
    assert_eq!((one[0].num_rows(), one[0].data().num_columns()), (1, 0));
    let again = Constant::OneRow.units(Some(VERSION), VERSION).await;
    assert!(again.unwrap().is_empty());
    let other = Constant::OneRow.units(None, TableVersion(1)).await;
    other.unwrap_err();
}

#[tokio::test]
async fn a_range_has_the_numbers_spark_gives_it() {
    assert_eq!(range(0, 5, 2).await, [0, 2, 4]);
    assert_eq!(range(3, 0, -1).await, [3, 2, 1]);
    assert!(range(3, 3, 1).await.is_empty());
    assert!(range(3, 0, 1).await.is_empty());
    // The number after the last does not fit a BIGINT.
    let (max, min) = (i64::MAX, i64::MIN);
    assert_eq!(range(max - 1, max, 5).await, [max - 1]);
    assert_eq!(range(min + 1, min, -5).await, [min + 1]);
    let many = range(0, 20_000, 1).await;
    assert!(many.into_iter().eq(0..20_000));
}
