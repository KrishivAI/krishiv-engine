// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    BinaryArray, BooleanArray, DictionaryArray, FixedSizeListArray, Int64Array, LargeListArray,
    LargeStringArray, ListArray, MapArray, StringArray, StringViewArray, StructArray, UInt32Array,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::Field;

use super::*;
use crate::aggregate::kept_bytes;

const ROWS: usize = 900;
const PARTS: usize = 5;

/// Columns of every carrier with a byte count of its own, nested ones too.
fn columns() -> Vec<ArrayRef> {
    let text = |i: usize| (!i.is_multiple_of(7)).then(|| "x".repeat(i % 40));
    let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ROWS as i64));
    let views: ArrayRef = Arc::new((0..ROWS).map(text).collect::<StringViewArray>());
    let lists = || {
        (0..ROWS)
            .map(|i| (i % 11 != 0).then(|| (0..i % 6).map(|v| Some(v as i64)).collect::<Vec<_>>()))
    };
    let field = |n: &str, a: &ArrayRef| Arc::new(Field::new(n, a.data_type().clone(), true));
    let both = StructArray::from(vec![
        (field("i", &ints), Arc::clone(&ints)),
        (field("v", &views), Arc::clone(&views)),
    ]);
    let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..ROWS).map(|i| format!("key {i}")),
    ));
    let entries = StructArray::from(vec![
        (Arc::new(Field::new("k", DataType::Utf8, false)), keys),
        (field("v", &views), Arc::clone(&views)),
    ]);
    let map = MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(3, ROWS / 3)),
        entries,
        None,
        false,
    );
    vec![
        ints,
        views,
        Arc::new(
            (0..ROWS)
                .map(|i| Some(i % 3 == 0))
                .collect::<BooleanArray>(),
        ),
        Arc::new((0..ROWS).map(text).collect::<StringArray>()),
        Arc::new((0..ROWS).map(text).collect::<LargeStringArray>()),
        Arc::new((0..ROWS).map(text).collect::<BinaryArray>()),
        Arc::new(both),
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists())),
        Arc::new(LargeListArray::from_iter_primitive::<Int64Type, _, _>(
            lists(),
        )),
        Arc::new(FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..ROWS).map(|i| (i % 4 != 0).then(|| vec![Some(i as i64); 3])),
            3,
        )),
        Arc::new(map),
        Arc::new(
            (0..ROWS)
                .map(|i| ["a", "b"][i % 2])
                .collect::<DictionaryArray<Int32Type>>(),
        ),
        arrow_array::new_null_array(&DataType::Null, ROWS),
    ]
}

/// Each partition's count and bytes cover its rows taken on their own, from a
/// slice too, and the whole is not far above what it holds.
#[test]
fn a_partition_is_bounded_by_its_own_rows() {
    for a in columns() {
        let a = a.slice(30, a.len() - 60);
        let of: Vec<u8> = (0..a.len()).map(|i| [0, 3, 3, 4][i % 4]).collect();
        let parts = Kept::of_rows(&a, false, &of, PARTS);
        let t = a.data_type();
        for (p, kept) in parts.iter().enumerate() {
            let rows = (0..a.len()).filter(|&i| usize::from(of[i]) == p);
            let rows: UInt32Array = rows.map(|i| u32::try_from(i).unwrap()).collect();
            assert_eq!(kept.values, rows.len(), "{t}");
            if rows.is_empty() {
                assert_eq!(kept.bytes, 0, "{t}");
                continue;
            }
            let own = arrow_select::take::take(a.as_ref(), &rows, None).unwrap();
            let want = kept_bytes(&own);
            assert!(kept.bytes >= want, "{t}, {p}: {} < {want}", kept.bytes);
        }
        let whole = Kept::whole(&a, false);
        assert_eq!(whole.values, a.len(), "{t}");
        assert!(whole.bytes >= kept_bytes(&a), "{t}");
        if !matches!(t, DataType::Dictionary(..)) {
            let sum: usize = parts.iter().map(|k| k.bytes).sum();
            assert!(sum >= whole.bytes && sum <= whole.bytes + 1_024, "{t}");
        }
    }
}

/// A state's values are its lists' elements, each of its row's partition.
#[test]
fn the_elements_of_states_are_counted() {
    let lists = [vec![1, 2, 3], vec![], vec![4], vec![5, 6]];
    let lists = lists.map(|l| Some(l.into_iter().map(Some).collect::<Vec<_>>()));
    let a: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists));
    let parts = Kept::of_rows(&a, true, &[1, 0, 0, 1], 2);
    assert_eq!(parts.iter().map(|k| k.values).collect::<Vec<_>>(), [1, 5]);
    assert!(parts[1].bytes >= 5 * 8 && parts[1].bytes < 5 * 8 + 16);
    assert_eq!(Kept::whole(&a, true).values, 6);
    assert_eq!(Kept::whole(&a.slice(1, 2), true).values, 1);
}
