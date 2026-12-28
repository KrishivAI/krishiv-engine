// SPDX-License-Identifier: Apache-2.0
//! Tests of the bounds on kept aggregate state.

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
        let parts = Kept::of_rows(&a, false, true, &of, PARTS);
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
        let whole = Kept::whole(&a, false, true);
        assert_eq!(whole.values, a.len(), "{t}");
        assert!(whole.bytes >= kept_bytes(&a), "{t}");
        if !matches!(t, DataType::Dictionary(..)) {
            let sum: usize = parts.iter().map(|k| k.bytes).sum();
            assert!(sum >= whole.bytes && sum <= whole.bytes + 1_024, "{t}");
        }
    }
}

/// The pair bytes of a partition cover the encoding of its values with a
/// group's number, and those of a nested type are not far above it.
#[test]
fn pairs_are_bounded_by_their_encoding() {
    for a in columns() {
        let a = a.slice(30, a.len() - 60);
        let t = a.data_type();
        let Ok(encoder) = crate::hash::KeyEncoder::new(&[DataType::UInt32, t.clone()]) else {
            continue;
        };
        let groups: ArrayRef = Arc::new(UInt32Array::from(vec![7; a.len()]));
        let rows = encoder.encode(&[groups, Arc::clone(&a)]).unwrap();
        let of: Vec<u8> = (0..a.len()).map(|i| [0, 3, 3, 4][i % 4]).collect();
        let mut want = [0; PARTS];
        for (row, &p) in rows.iter().zip(&of) {
            want[usize::from(p)] += row.data().len();
        }
        let parts = Kept::of_rows(&a, false, true, &of, PARTS);
        for (p, (kept, want)) in parts.iter().zip(want).enumerate() {
            let bound = kept.pair_bytes();
            assert!(bound >= want, "{t}, {p}: {bound} < {want}");
            if t.is_nested() {
                let encoded = kept.encoded + 5 * kept.values;
                assert!(encoded >= want && encoded <= want * 3 / 2, "{t}, {p}");
            }
        }
        let whole = Kept::whole(&a, false, true);
        let sum: usize = parts.iter().map(|k| k.encoded).sum();
        assert_eq!(whole.encoded, sum, "{t}");
        assert_eq!(Kept::whole(&a, false, false).encoded, 0, "{t}");
        // The longest row a `mode` hashes, of the partition's own rows.
        let mut widest = [0; PARTS];
        for (len, &p) in row_lens(&a).into_iter().zip(&of) {
            widest[usize::from(p)] = len.max(widest[usize::from(p)]);
        }
        assert_eq!(parts.iter().map(|k| k.widest).collect::<Vec<_>>(), widest);
        assert_eq!(whole.widest, widest.into_iter().max().unwrap(), "{t}");
        assert_eq!(
            whole.widest > 0,
            matches!(t, DataType::Struct(_) | DataType::List(_))
        );
        assert_eq!(Kept::whole(&a, false, false).widest, 0, "{t}");
    }
}

/// A state's values are its lists' elements, each of its row's partition.
#[test]
fn the_elements_of_states_are_counted() {
    let lists = [vec![1, 2, 3], vec![], vec![4], vec![5, 6]];
    let lists = lists.map(|l| Some(l.into_iter().map(Some).collect::<Vec<_>>()));
    let a: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists));
    let parts = Kept::of_rows(&a, true, true, &[1, 0, 0, 1], 2);
    assert_eq!(parts.iter().map(|k| k.values).collect::<Vec<_>>(), [1, 5]);
    assert!(parts[1].bytes >= 5 * 8 && parts[1].bytes < 5 * 8 + 16);
    assert_eq!(Kept::whole(&a, true, true).values, 6);
    assert_eq!(Kept::whole(&a.slice(1, 2), true, true).values, 1);
}
