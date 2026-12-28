// SPDX-License-Identifier: Apache-2.0
//! Version 2 of the routing hash `H_kg`: `time`, array, struct and map keys (0.4 gap 5). Golden vectors, agreement
//! with a row-at-a-time model of the definition, independence of layout, and which version a key needs.

#![expect(clippy::panic, reason = "test helpers outside #[test] fns fail loudly")]

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, DictionaryArray, FixedSizeListArray, Int32Array, Int64Array,
    LargeListArray, ListArray, MapArray, StringArray, StringViewArray, StructArray,
    Time64NanosecondArray, UInt32Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType as D, Field, Fields, IntervalUnit, TimeUnit};
use krishiv_common::error::ErrorClass;
use krishiv_kernels::hash::routing::{
    ENTRY_INIT, LIST_INIT, MAP_INIT, NULL_HASH, STRUCT_INIT, fold_column, hash_columns,
    key_group_version, routable, xxh64,
};
use proptest::prelude::*;

fn ok<T, E: std::fmt::Display>(r: Result<T, E>) -> T {
    r.unwrap_or_else(|e| panic!("{e}"))
}

/// The keys' `H_kg`, one column.
fn h_of(column: &dyn Array) -> Vec<u64> {
    let mut out = Vec::new();
    ok(hash_columns(&[column], &mut out));
    out
}

/// A key value, for the model: the definition of version 2 written over one value at a time.
#[derive(Clone, Debug)]
enum V {
    Null,
    Int(i64),
    Str(String),
    List(Vec<V>),
    Struct(Vec<V>),
    Map(Vec<(V, V)>),
}

fn model(v: &V) -> u64 {
    let len = |n: usize| xxh64(&(n as u64).to_le_bytes());
    let fold = |init: u64, parts: &[u64]| parts.iter().fold(init, |h, &p| fold_column(h, p));
    match v {
        V::Null => NULL_HASH,
        V::Int(i) => xxh64(&i.to_le_bytes()),
        V::Str(s) => xxh64(s.as_bytes()),
        V::List(items) => {
            let parts: Vec<u64> = items.iter().map(model).collect();
            fold(fold_column(LIST_INIT, len(items.len())), &parts)
        }
        V::Struct(fields) => fold(STRUCT_INIT, &fields.iter().map(model).collect::<Vec<_>>()),
        V::Map(entries) => {
            let mut parts: Vec<u64> = entries
                .iter()
                .map(|(k, v)| fold(ENTRY_INIT, &[model(k), model(v)]))
                .collect();
            parts.sort_unstable();
            fold(fold_column(MAP_INIT, len(entries.len())), &parts)
        }
    }
}

fn model_keys(rows: &[V]) -> Vec<u64> {
    rows.iter().map(model).collect()
}

fn item(t: &D) -> Arc<Field> {
    Arc::new(Field::new("item", t.clone(), true))
}

fn nulls(rows: &[bool]) -> Option<NullBuffer> {
    Some(NullBuffer::from(rows.to_vec()))
}

/// Lists of ints: a NULL row's range is not empty, so what a NULL parent holds is there to be ignored.
type IntLists = Vec<Option<Vec<Option<i64>>>>;

fn list_parts(rows: &IntLists, garbage: i64) -> (Int64Array, Vec<usize>, Vec<bool>) {
    let mut values = Vec::new();
    let mut lens = Vec::new();
    for row in rows {
        match row {
            Some(items) => {
                values.extend(items.iter().copied());
                lens.push(items.len());
            }
            None => {
                values.extend([Some(garbage), None]);
                lens.push(2);
            }
        }
    }
    (
        Int64Array::from(values),
        lens,
        rows.iter().map(Option::is_some).collect(),
    )
}

fn list(rows: &IntLists, garbage: i64) -> ListArray {
    let (values, lens, valid) = list_parts(rows, garbage);
    ok(ListArray::try_new(
        item(&D::Int64),
        OffsetBuffer::from_lengths(lens),
        Arc::new(values),
        nulls(&valid),
    ))
}

fn large_list(rows: &IntLists) -> LargeListArray {
    let (values, lens, valid) = list_parts(rows, 77);
    ok(LargeListArray::try_new(
        item(&D::Int64),
        OffsetBuffer::from_lengths(lens),
        Arc::new(values),
        nulls(&valid),
    ))
}

fn list_values(rows: &IntLists) -> Vec<V> {
    rows.iter()
        .map(|row| {
            row.as_ref().map_or(V::Null, |items| {
                V::List(items.iter().map(|i| i.map_or(V::Null, V::Int)).collect())
            })
        })
        .collect()
}

/// Maps of string to int.
type Maps = Vec<Option<Vec<(String, Option<i64>)>>>;

fn map(rows: &Maps) -> MapArray {
    let mut keys = Vec::new();
    let mut values = Vec::new();
    let mut lens = Vec::new();
    for row in rows {
        // As for the lists, a NULL map covers an entry.
        let row = row
            .clone()
            .unwrap_or_else(|| vec![("under".to_owned(), Some(9))]);
        lens.push(row.len());
        for (k, v) in row {
            keys.push(k);
            values.push(v);
        }
    }
    let fields = Fields::from(vec![
        Field::new("key", D::Utf8, false),
        Field::new("value", D::Int64, true),
    ]);
    let entries = ok(StructArray::try_new(
        fields,
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(Int64Array::from(values)),
        ],
        None,
    ));
    ok(MapArray::try_new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths(lens),
        entries,
        nulls(&rows.iter().map(Option::is_some).collect::<Vec<_>>()),
        false,
    ))
}

fn map_values(rows: &Maps) -> Vec<V> {
    rows.iter()
        .map(|row| {
            row.as_ref().map_or(V::Null, |entries| {
                V::Map(
                    entries
                        .iter()
                        .map(|(k, v)| (V::Str(k.clone()), v.map_or(V::Null, V::Int)))
                        .collect(),
                )
            })
        })
        .collect()
}

/// `struct<a: string, b: array<bigint>>`.
fn structs(names: &[Option<String>], lists: &IntLists, valid: &[bool]) -> StructArray {
    let b = list(lists, 5);
    ok(StructArray::try_new(
        Fields::from(vec![
            Field::new("a", D::Utf8, true),
            Field::new("b", b.data_type().clone(), true),
        ]),
        vec![Arc::new(StringArray::from(names.to_vec())), Arc::new(b)],
        nulls(valid),
    ))
}

/// The vectors of version 2. They are in checkpoints: a change here is a new version, never a new vector.
#[test]
fn golden_vectors_pin_h_kg_v2() {
    let time = Time64NanosecondArray::from(vec![Some(0), Some(86_399_999_999_000), None]);
    assert_eq!(h_of(&time), GOLDEN_TIME);
    let lists: IntLists = vec![
        Some(vec![]),
        Some(vec![Some(1), Some(2)]),
        Some(vec![Some(2), Some(1)]),
        Some(vec![None]),
        None,
    ];
    assert_eq!(h_of(&list(&lists, 5)), GOLDEN_LIST);
    let rows = structs(
        &[Some("a".to_owned()), None, None],
        &vec![Some(vec![Some(1)]), None, None],
        &[true, true, false],
    );
    assert_eq!(h_of(&rows), GOLDEN_STRUCT);
    let maps: Maps = vec![
        Some(vec![]),
        Some(vec![("a".to_owned(), Some(1)), ("b".to_owned(), None)]),
        None,
    ];
    assert_eq!(h_of(&map(&maps)), GOLDEN_MAP);
}

// Computed by a separate implementation of the definition (Python), not copied from this one's output.
const GOLDEN_TIME: [u64; 3] = [
    0x34C9_6ACD_CADB_1BBB,
    0x580B_2638_CED9_5C43,
    0xA5A5_5A5A_C3C3_3C3C,
];
const GOLDEN_LIST: [u64; 5] = [
    0xFB58_0533_FBE6_D57E,
    0x8EB3_2182_CADD_81C8,
    0x7D5C_BB0C_5013_B1E9,
    0x2341_D4BD_7B80_3A05,
    0xA5A5_5A5A_C3C3_3C3C,
];
const GOLDEN_STRUCT: [u64; 3] = [
    0x3989_F7DE_AC6C_0FED,
    0x8B55_2A5A_F0F7_13E7,
    0xA5A5_5A5A_C3C3_3C3C,
];
const GOLDEN_MAP: [u64; 3] = [
    0xA346_2AA0_9C98_3640,
    0xEE04_887F_34B5_447C,
    0xA5A5_5A5A_C3C3_3C3C,
];

/// A list of no elements, a list of one NULL and a NULL list are three keys; so are a struct of NULLs and a NULL
/// struct.
#[test]
fn empty_null_and_null_inside_are_different_keys() {
    let h = h_of(&list(&vec![Some(vec![]), Some(vec![None]), None], 5));
    assert!(h[0] != h[1] && h[1] != h[2] && h[0] != h[2], "{h:?}");
    let h = h_of(&structs(&[None, None], &vec![None, None], &[true, false]));
    assert_ne!(h[0], h[1]);
}

/// The boundaries between nested lists count: `[[1], [2]]` is not `[[1, 2], []]`.
#[test]
fn where_the_inner_lists_end_counts() {
    let inner = list(
        &vec![
            Some(vec![Some(1)]),
            Some(vec![Some(2)]),
            Some(vec![Some(1), Some(2)]),
            Some(vec![]),
        ],
        5,
    );
    let outer = ok(ListArray::try_new(
        item(inner.data_type()),
        OffsetBuffer::from_lengths([2, 2]),
        Arc::new(inner),
        None,
    ));
    let h = h_of(&outer);
    assert_ne!(h[0], h[1]);
    let ints = |v: &[i64]| V::List(v.iter().map(|&i| V::Int(i)).collect());
    let rows = [
        V::List(vec![ints(&[1]), ints(&[2])]),
        V::List(vec![ints(&[1, 2]), ints(&[])]),
    ];
    assert_eq!(h, model_keys(&rows));
}

/// Fixed-size lists hash as the lists of the same elements, also of size 0 and sliced.
#[test]
fn a_fixed_size_list_hashes_as_a_list() {
    let values = Int64Array::from(vec![Some(1), None, Some(7), Some(7), Some(3), Some(4)]);
    let fixed = ok(FixedSizeListArray::try_new(
        item(&D::Int64),
        2,
        Arc::new(values),
        nulls(&[true, false, true]),
    ));
    let rows = vec![
        Some(vec![Some(1), None]),
        None,
        Some(vec![Some(3), Some(4)]),
    ];
    let want = h_of(&list(&rows, 5));
    assert_eq!(h_of(&fixed), want);
    assert_eq!(h_of(&fixed.slice(1, 2)), want[1..]);
    let empty = arrow_array::new_null_array(&D::FixedSizeList(item(&D::Int64), 0), 2);
    assert_eq!(h_of(&empty), [NULL_HASH; 2]);
    let empty = ok(FixedSizeListArray::try_new_with_length(
        item(&D::Int64),
        0,
        Arc::new(Int64Array::from(Vec::<i64>::new())),
        None,
        2,
    ));
    assert_eq!(
        h_of(&empty),
        h_of(&list(&vec![Some(vec![]), Some(vec![])], 5))
    );
}

/// The children are hashed 1,024 at a time: where a chunk ends, inside a row or between two, does not count.
#[test]
fn rows_over_the_chunk_borders_hash_as_the_model() {
    let lens = [1_023_i64, 1, 1, 1_024, 0, 3_000, 5, 1_019, 1_025, 2];
    let row = |r: usize, len: i64| {
        (0..len)
            .map(|i| (i % 7 != 3).then_some(i * 31 + r as i64))
            .collect::<Vec<_>>()
    };
    let mut lists: IntLists = Vec::new();
    let mut entries: Maps = Vec::new();
    for (r, &len) in lens.iter().enumerate() {
        let items = row(r, len);
        entries.push(Some(
            items
                .iter()
                .enumerate()
                .map(|(i, v)| (format!("k{i}"), *v))
                .collect(),
        ));
        lists.push(Some(items));
        if r % 3 == 1 {
            lists.push(None);
            entries.push(None);
        }
    }
    let of_lists = model_keys(&list_values(&lists));
    let of_maps = model_keys(&map_values(&entries));
    let (l, big, m) = (list(&lists, 5), large_list(&lists), map(&entries));
    assert_eq!(h_of(&l), of_lists);
    assert_eq!(h_of(&big), of_lists);
    assert_eq!(h_of(&m), of_maps);
    let n = lists.len() - 3;
    assert_eq!(h_of(&l.slice(2, n)), of_lists[2..2 + n]);
    assert_eq!(h_of(&big.slice(2, n)), of_lists[2..2 + n]);
    assert_eq!(h_of(&m.slice(2, n)), of_maps[2..2 + n]);

    // Fixed-size lists: 700 items a row put a border inside most rows, 1,500 make each row longer than a chunk.
    for (size, items) in [(700_i32, 700_usize), (1_500, 1_500)] {
        let rows: IntLists = (0..6)
            .map(|r| (r != 2).then(|| row(r, i64::from(size))))
            .collect();
        let values: Int64Array = rows
            .iter()
            .flat_map(|r| r.clone().unwrap_or_else(|| vec![Some(9); items]))
            .collect();
        let fixed = ok(FixedSizeListArray::try_new(
            item(&D::Int64),
            size,
            Arc::new(values),
            nulls(&rows.iter().map(Option::is_some).collect::<Vec<_>>()),
        ));
        let want = model_keys(&list_values(&rows));
        assert_eq!(h_of(&fixed), want);
        assert_eq!(h_of(&fixed.slice(1, 4)), want[1..5]);
    }
}

/// The carriers of the leaves do not count, nor do the fields' names.
#[test]
fn leaf_carriers_and_names_do_not_count() {
    let of = |name: &str, leaf: ArrayRef| {
        ok(StructArray::try_new(
            Fields::from(vec![Field::new(name, leaf.data_type().clone(), true)]),
            vec![leaf],
            None,
        ))
    };
    let words = ["x", "yy", "x"];
    let dict: DictionaryArray<Int32Type> = words.into_iter().collect();
    let want = h_of(&of("a", Arc::new(StringArray::from(words.to_vec()))));
    assert_eq!(
        h_of(&of("b", Arc::new(StringViewArray::from(words.to_vec())))),
        want
    );
    assert_eq!(h_of(&of("a", Arc::new(dict))), want);
}

/// A dictionary of structs hashes as the structs, NULL keys and NULL values alike.
#[test]
fn a_dictionary_of_structs_hashes_as_the_structs() {
    let values = structs(
        &[Some("a".to_owned()), Some("b".to_owned())],
        &vec![Some(vec![Some(1)]), None],
        &[true, false],
    );
    let h = h_of(&values);
    let keys = Int32Array::from(vec![Some(1), Some(0), None, Some(0)]);
    let dict = ok(DictionaryArray::<Int32Type>::try_new(
        keys,
        Arc::new(values),
    ));
    assert_eq!(h_of(&dict), [h[1], h[0], NULL_HASH, h[0]]);
}

fn spatial() -> D {
    D::Struct(Fields::from(vec![
        Field::new("srid", D::Int32, false),
        Field::new("wkb", D::BinaryView, false),
    ]))
}

fn variant() -> D {
    krishiv_types::DataType::Variant.to_arrow()
}

/// The version of a key is the highest its columns need, and none when a column has no hash at any depth.
#[test]
fn a_key_needs_the_lowest_version_that_routes_all_its_columns() {
    let of = |t: D| D::Struct(Fields::from(vec![Field::new("a", t, true)]));
    let time = D::Time64(TimeUnit::Nanosecond);
    let ints = D::List(item(&D::Int32));
    assert_eq!(key_group_version([]), Some(1));
    assert_eq!(key_group_version([&D::Int32, &D::Utf8]), Some(1));
    assert_eq!(key_group_version([&D::Int32, &time]), Some(2));
    assert_eq!(key_group_version([&ints, &D::Int32]), Some(2));
    assert_eq!(key_group_version([&of(ints.clone())]), Some(2));
    let dict = |t: &D| D::Dictionary(Box::new(D::Int32), Box::new(t.clone()));
    assert_eq!(key_group_version([&dict(&D::Utf8)]), Some(1));
    assert_eq!(key_group_version([&dict(&ints)]), Some(2));
    for bad in [
        D::Decimal256(76, 0),
        D::Interval(IntervalUnit::MonthDayNano),
        spatial(),
        variant(),
    ] {
        for t in [
            bad.clone(),
            of(bad.clone()),
            D::List(item(&bad)),
            dict(&bad),
        ] {
            assert_eq!(key_group_version([&D::Int32, &t]), None, "{t}");
            assert!(!routable(&t), "{t}");
        }
    }
}

/// Variant and spatial values have no hash: refused, not hashed as the struct that carries them.
#[test]
fn variant_and_spatial_values_are_refused() {
    let spatial: ArrayRef = Arc::new(ok(StructArray::try_new(
        match spatial() {
            D::Struct(fields) => fields,
            t => panic!("{t}"),
        },
        vec![
            Arc::new(Int32Array::from(vec![0])),
            Arc::new(BinaryViewArray::from(vec![b"p".as_slice()])),
        ],
        None,
    )));
    let mut out = Vec::new();
    for column in [spatial, arrow_array::new_null_array(&variant(), 1)] {
        assert_eq!(
            hash_columns(&[column.as_ref()], &mut out).map_err(|e| e.error_class()),
            Err(ErrorClass::KrishivUnsupportedFeature)
        );
        let nested = ok(StructArray::try_new(
            Fields::from(vec![Field::new("a", column.data_type().clone(), true)]),
            vec![column],
            None,
        ));
        assert_eq!(
            hash_columns(&[&nested], &mut out).map_err(|e| e.error_class()),
            Err(ErrorClass::KrishivUnsupportedFeature)
        );
    }
}

fn config() -> ProptestConfig {
    let default = ProptestConfig::default();
    ProptestConfig {
        cases: if cfg!(miri) { 2 } else { default.cases },
        failure_persistence: None,
        ..default
    }
}

fn int_lists() -> impl Strategy<Value = IntLists> {
    let row = prop::collection::vec(prop::option::of(-3i64..3), 0..4);
    prop::collection::vec(prop::option::of(row), 0..24)
}

fn maps() -> impl Strategy<Value = Maps> {
    let row = prop::collection::btree_map("[a-d]{1,2}", prop::option::of(-3i64..3), 0..5)
        .prop_map(|m| m.into_iter().collect::<Vec<_>>());
    prop::collection::vec(prop::option::of(row), 0..24)
}

proptest! {
    #![proptest_config(config())]

    /// Lists agree with the model whatever is under a NULL row, whatever the offsets' width, and sliced.
    #[test]
    fn lists_match_the_model(rows in int_lists(), from in 0usize..24) {
        let want = model_keys(&list_values(&rows));
        prop_assert_eq!(&h_of(&list(&rows, 5)), &want);
        prop_assert_eq!(&h_of(&list(&rows, -1)), &want);
        prop_assert_eq!(&h_of(&large_list(&rows)), &want);
        let from = from.min(rows.len());
        let sliced = list(&rows, 5).slice(from, rows.len() - from);
        prop_assert_eq!(&h_of(&sliced)[..], &want[from..]);
    }

    /// Maps agree with the model, and the order of a map's entries does not count.
    #[test]
    fn maps_match_the_model_in_any_entry_order(rows in maps(), from in 0usize..24) {
        let want = model_keys(&map_values(&rows));
        let array = map(&rows);
        prop_assert_eq!(&h_of(&array), &want);
        let reversed: Maps = rows
            .iter()
            .map(|r| r.as_ref().map(|m| m.iter().rev().cloned().collect()))
            .collect();
        prop_assert_eq!(&h_of(&map(&reversed)), &want);
        let from = from.min(rows.len());
        prop_assert_eq!(&h_of(&array.slice(from, rows.len() - from))[..], &want[from..]);
    }

    /// Structs over strings and lists agree with the model, and gathered rows keep their hashes.
    #[test]
    fn structs_match_the_model(
        rows in prop::collection::vec((prop::option::of("[a-c]{0,3}"), any::<bool>()), 0..24),
        lists in int_lists(),
    ) {
        let n = rows.len().min(lists.len());
        let (names, valid): (Vec<_>, Vec<_>) = rows.into_iter().take(n).unzip();
        let lists: IntLists = lists.into_iter().take(n).collect();
        let array = structs(&names, &lists, &valid);
        let want: Vec<V> = names
            .iter()
            .zip(list_values(&lists))
            .zip(&valid)
            .map(|((name, b), &valid)| {
                if !valid {
                    return V::Null;
                }
                V::Struct(vec![name.clone().map_or(V::Null, V::Str), b])
            })
            .collect();
        let want = model_keys(&want);
        prop_assert_eq!(&h_of(&array), &want);
        let back = UInt32Array::from_iter_values((0..u32::try_from(n).unwrap_or(0)).rev());
        let taken = ok(arrow_select::take::take(&array, &back, None));
        prop_assert_eq!(h_of(taken.as_ref()), want.into_iter().rev().collect::<Vec<_>>());
    }
}
