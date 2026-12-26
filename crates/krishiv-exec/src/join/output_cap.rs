// SPDX-License-Identifier: Apache-2.0
//! The size of one hash join output batch: a row count and a byte target.
//!
//! A pair copies its probe row and its build row, so a batch of
//! `batch_size` rows has no useful memory bound when the rows are wide: a
//! self-join over images of 36 MB, each row matching 24 others, makes
//! batches of 1.7 GB, one per driver, that no reservation counts. The probe
//! and the emission of build rows therefore end a batch early once its rows
//! reach [`OutputCap::bytes`], and go on from the next pair in the next call.
//!
//! Rows are measured only when an upper bound (pairs times the widest row)
//! does not fit, so joins of ordinary rows pay one multiplication a batch.
//! A batch always holds at least one pair, however wide.

use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait, RecordBatch};
use arrow_schema::DataType;

/// The byte target of an output batch without a memory limit.
const TARGET: usize = 32 << 20;
/// The least byte target under a memory limit.
const MIN_TARGET: usize = 1 << 20;
/// The share of the memory limit one output batch may take.
const LIMIT_SHARE: usize = 64;

/// How much one output batch of a hash join holds.
#[derive(Clone, Copy, Debug)]
pub(crate) struct OutputCap {
    /// The most rows (at least 1).
    pub(crate) rows: usize,
    /// The bytes after which the batch ends.
    bytes: usize,
}

impl OutputCap {
    /// `rows` a batch, and a byte target that is a share of the pool's
    /// `limit`.
    pub(crate) fn new(rows: usize, limit: Option<usize>) -> Self {
        let bytes = limit.map_or(TARGET, |l| (l / LIMIT_SHARE).clamp(MIN_TARGET, TARGET));
        Self {
            rows: rows.max(1),
            bytes,
        }
    }

    /// Whether `pairs` rows of at most `widest` bytes fit.
    pub(crate) fn holds(self, pairs: usize, widest: usize) -> bool {
        pairs.saturating_mul(widest) <= self.bytes
    }

    /// How many of the first of `pairs` rows fit, given each row's bytes: at
    /// least one, so a row wider than the target still goes out.
    pub(crate) fn cut(self, pairs: usize, mut width: impl FnMut(usize) -> usize) -> usize {
        let mut sum = 0_usize;
        for i in 0..pairs {
            sum = sum.saturating_add(width(i));
            if sum > self.bytes {
                return i.max(1);
            }
        }
        pairs
    }
}

/// The bytes a copy of each row of `batch` takes, about.
pub(crate) fn row_widths(batch: &RecordBatch) -> Vec<usize> {
    let mut out = vec![0; batch.num_rows()];
    for column in batch.columns() {
        add(&mut out, &widths(column.as_ref()));
    }
    out
}

fn add(out: &mut [usize], more: &[usize]) {
    for (o, m) in out.iter_mut().zip(more) {
        *o = o.saturating_add(*m);
    }
}

/// The bytes of each value of `array`. Views count as 16 bytes: a copy
/// shares their buffers.
fn widths(array: &dyn Array) -> Vec<usize> {
    let n = array.len();
    match array.data_type() {
        DataType::Binary => spans(array.as_binary::<i32>().value_offsets()),
        DataType::LargeBinary => spans(array.as_binary::<i64>().value_offsets()),
        DataType::Utf8 => spans(array.as_string::<i32>().value_offsets()),
        DataType::LargeUtf8 => spans(array.as_string::<i64>().value_offsets()),
        DataType::Struct(_) => {
            let mut out = vec![0; n];
            for column in array.as_struct().columns() {
                add(&mut out, &widths(column.as_ref()));
            }
            out
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            nested(list.value_offsets(), &widths(list.values().as_ref()))
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            nested(list.value_offsets(), &widths(list.values().as_ref()))
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            nested(map.value_offsets(), &widths(map.entries()))
        }
        DataType::FixedSizeList(_, size) => {
            let size = usize::try_from(*size).unwrap_or(0);
            let values = widths(array.as_fixed_size_list().values().as_ref());
            (0..n)
                .map(|i| {
                    let from = i.saturating_mul(size);
                    sum(&values, from, from.saturating_add(size))
                })
                .collect()
        }
        DataType::FixedSizeBinary(size) => vec![usize::try_from(*size).unwrap_or(0); n],
        other => vec![other.primitive_width().unwrap_or(16); n],
    }
}

fn spans<O: OffsetSizeTrait>(offsets: &[O]) -> Vec<usize> {
    let size = std::mem::size_of::<O>();
    offsets
        .windows(2)
        .map(|w| w[1].as_usize().saturating_sub(w[0].as_usize()) + size)
        .collect()
}

fn nested<O: OffsetSizeTrait>(offsets: &[O], values: &[usize]) -> Vec<usize> {
    let size = std::mem::size_of::<O>();
    offsets
        .windows(2)
        .map(|w| sum(values, w[0].as_usize(), w[1].as_usize()).saturating_add(size))
        .collect()
}

fn sum(values: &[usize], from: usize, to: usize) -> usize {
    values
        .get(from..to)
        .map_or(0, |v| v.iter().fold(0, |a, b| a.saturating_add(*b)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{Int32Builder, ListBuilder, StringBuilder};
    use arrow_array::{ArrayRef, BinaryArray, Int64Array, StructArray};
    use arrow_schema::Field;

    use super::*;

    #[test]
    fn the_byte_target_follows_the_memory_limit() {
        let bytes = |limit| OutputCap::new(8192, limit).bytes;
        assert_eq!(bytes(None), 32 << 20);
        assert_eq!(bytes(Some(64 << 30)), 32 << 20);
        assert_eq!(bytes(Some(640 << 20)), 10 << 20);
        assert_eq!(bytes(Some(1 << 20)), 1 << 20);
        assert_eq!(OutputCap::new(0, None).rows, 1);
    }

    #[test]
    fn a_cut_keeps_what_fits_and_at_least_one_row() {
        let cap = OutputCap::new(8192, Some(1)); // 1 MiB
        assert!(cap.holds(4, 1 << 18));
        assert!(!cap.holds(5, 1 << 18));
        assert_eq!(cap.cut(4, |_| 1 << 18), 4);
        assert_eq!(cap.cut(9, |_| 1 << 18), 4);
        assert_eq!(cap.cut(9, |_| 1 << 30), 1);
        assert_eq!(cap.cut(9, |i| if i == 3 { 1 << 30 } else { 1 }), 3);
        assert_eq!(cap.cut(0, |_| 1 << 30), 0);
    }

    #[test]
    fn row_widths_follow_nested_and_sliced_values() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let bytes: ArrayRef = Arc::new(BinaryArray::from_vec(vec![b"", b"12345", b"123"]));
        let mut list = ListBuilder::new(StringBuilder::new());
        list.append_value([Some("ab"), Some("c")]);
        list.append_null();
        list.append_value([Some("defg")]);
        let list: ArrayRef = Arc::new(list.finish());
        let mut fixed = arrow_array::builder::FixedSizeListBuilder::new(Int32Builder::new(), 2);
        for v in 0..3 {
            fixed.values().append_slice(&[v, v]);
            fixed.append(true);
        }
        let fixed: ArrayRef = Arc::new(fixed.finish());
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("b", DataType::Binary, true)),
            bytes,
        )]));
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("i", ints, true),
            ("s", nested, true),
            ("l", list, true),
            ("f", fixed, true),
        ])
        .unwrap();
        // 8 (int) + 4 + bytes + 4 + (4 + chars) an element + 8 (two ints)
        assert_eq!(row_widths(&batch), [24 + 11, 24 + 5, 24 + 3 + 8]);
        assert_eq!(row_widths(&batch.slice(1, 2)), [24 + 5, 24 + 3 + 8]);
    }
}
