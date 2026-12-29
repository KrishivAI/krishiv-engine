// SPDX-License-Identifier: Apache-2.0
//! Tests of the tail buffer a query result keeps.

use super::{Tail, batch_bytes};
use arrow_array::cast::AsArray as _;
use arrow_array::{BinaryViewArray, Int64Array, RecordBatch, StringViewArray};
use std::sync::Arc;

fn batch(values: &[i64]) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(values.to_vec())) as arrow_array::ArrayRef,
    )])
    .expect("one column")
}

fn rows(t: Tail) -> Vec<i64> {
    t.into_batches()
        .iter()
        .flat_map(|b| {
            let a = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64");
            a.values().to_vec()
        })
        .collect()
}

#[test]
fn eviction_crosses_batches_and_keeps_the_last_rows_once() {
    // Batches of 2, 2 and 5 rows under a keep of 3: the first two pop whole, the third is cut.
    let mut t = Tail::new(3);
    t.push(&batch(&[1, 2]));
    t.push(&batch(&[3, 4]));
    t.push(&batch(&[5, 6, 7, 8, 9]));
    assert_eq!(rows(t), vec![7, 8, 9]);
}

#[test]
fn a_partial_front_batch_is_sliced_not_dropped() {
    let mut t = Tail::new(3);
    t.push(&batch(&[1, 2]));
    t.push(&batch(&[3, 4]));
    assert_eq!(t.rows, 3);
    assert_eq!(t.batches.front().map(RecordBatch::num_rows), Some(1));
}

#[test]
fn a_cut_front_batch_holds_only_the_rows_that_are_left() {
    const LONG: usize = 1000;
    let long = |n: usize| (0..n).map(|_| "x".repeat(LONG)).collect::<Vec<_>>();
    let views = |n: usize| {
        let text = StringViewArray::from_iter_values(long(n));
        let bytes = BinaryViewArray::from_iter_values(long(n));
        RecordBatch::try_from_iter([
            ("s", Arc::new(text) as arrow_array::ArrayRef),
            ("b", Arc::new(bytes) as arrow_array::ArrayRef),
        ])
        .expect("two columns")
    };
    let mut t = Tail::new(10);
    t.push(&views(10));
    t.compact_last();
    t.push(&views(8));
    t.compact_last();
    let front = t.batches.front().expect("a front batch");
    assert_eq!(front.num_rows(), 2);
    let text = front.column(0).as_string_view().data_buffers();
    let bytes = front.column(1).as_binary_view().data_buffers();
    for buffers in [text, bytes] {
        assert_eq!(buffers.iter().fold(0, |sum, b| sum + b.len()), 2 * LONG);
    }
    assert_eq!(t.bytes, t.batches.iter().map(batch_bytes).sum::<usize>());
}
