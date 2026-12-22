// SPDX-License-Identifier: Apache-2.0
//! The routing hash `H_kg` (P2-T175): golden vectors, agreement of the
//! unrolled widths with XXH64, carrier independence, and key-group
//! routing.

#![expect(clippy::panic, reason = "test helpers outside #[test] fns fail loudly")]

use std::sync::Arc;

use arrow_array::types::{Int8Type, Int16Type, Int32Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal64Array,
    Decimal128Array, DictionaryArray, Float32Array, Float64Array, Int8Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeStringArray, NullArray, StringArray, StringViewArray,
};
use krishiv_kernels::hash::routing::{
    EMPTY_KEY_GROUP, FOLD_INIT, KEY_GROUPS, NULL_HASH, fold_column, hash_columns, key_group,
    key_group_range, partition_of, radix, routable, xxh64, xxh64_fixed,
};
use proptest::prelude::*;

fn h_of(columns: &[&dyn Array]) -> Vec<u64> {
    let mut out = Vec::new();
    hash_columns(columns, &mut out).unwrap_or_else(|e| panic!("{e}"));
    out
}

/// XXH64 seed 0 on the reference implementation's published vectors.
#[test]
fn xxh64_matches_the_reference_vectors() {
    assert_eq!(xxh64(b""), 0xEF46_DB37_51D8_E999);
    assert_eq!(xxh64(b"a"), 0xD24E_C4F1_A98C_6E5B);
    assert_eq!(xxh64(b"abc"), 0x44BC_2CF5_AD77_0999);
}

/// Golden vectors pinning `H_kg` version 1. The inputs are spelled as
/// explicit little-endian bytes and as typed columns: both must give the
/// pinned value on every platform, whatever its byte order. A change here
/// is a new routing-hash version (a new plan feature), never an edit.
#[test]
fn golden_vectors_pin_h_kg_v1() {
    // One column: XXH64 of the normalized little-endian bytes.
    let int64 = Int64Array::from(vec![Some(0), Some(1), Some(-1), Some(1 << 40), None]);
    let le: [&[u8]; 4] = [
        &[0, 0, 0, 0, 0, 0, 0, 0],
        &[1, 0, 0, 0, 0, 0, 0, 0],
        &[0xFF; 8],
        &[0, 0, 0, 0, 0, 1, 0, 0],
    ];
    let h = h_of(&[&int64]);
    for (i, bytes) in le.iter().enumerate() {
        assert_eq!(h[i], xxh64(bytes), "row {i}");
    }
    assert_eq!(h[4], NULL_HASH);
    assert_eq!(
        h,
        [
            GOLDEN_I64[0],
            GOLDEN_I64[1],
            GOLDEN_I64[2],
            GOLDEN_I64[3],
            NULL_HASH
        ]
    );

    let int32 = Int32Array::from(vec![7, -7]);
    assert_eq!(
        h_of(&[&int32]),
        [xxh64(&[7, 0, 0, 0]), xxh64(&[0xF9, 0xFF, 0xFF, 0xFF])]
    );
    assert_eq!(h_of(&[&int32]), GOLDEN_I32);
    let date = Date32Array::from(vec![7]);
    assert_eq!(
        h_of(&[&date])[0],
        GOLDEN_I32[0],
        "a date hashes as its days"
    );
    let int8 = Int8Array::from(vec![-1]);
    assert_eq!(h_of(&[&int8]), [xxh64(&[0xFF])]);
    let bools = BooleanArray::from(vec![false, true]);
    assert_eq!(h_of(&[&bools]), [xxh64(&[0]), xxh64(&[1])]);

    // Floats: -0.0 is 0.0, every NaN is one NaN.
    let f64s = Float64Array::from(vec![0.0, -0.0, f64::NAN, -f64::NAN, 1.5]);
    let h = h_of(&[&f64s]);
    assert_eq!(h[0], xxh64(&0.0f64.to_bits().to_le_bytes()));
    assert_eq!((h[0], h[2]), (h[1], h[3]));
    assert_eq!(h[4], xxh64(&[0, 0, 0, 0, 0, 0, 0xF8, 0x3F]));
    assert_eq!(h, GOLDEN_F64);
    let f32s = Float32Array::from(vec![-0.0f32, 1.5]);
    assert_eq!(h_of(&[&f32s]), [xxh64(&[0; 4]), xxh64(&[0, 0, 0xC0, 0x3F])]);

    // Decimals: the unscaled value as 16 little-endian bytes.
    let dec = Decimal128Array::from(vec![12_345_i128, -1])
        .with_precision_and_scale(20, 2)
        .unwrap_or_else(|e| panic!("{e}"));
    let mut unscaled = [0u8; 16];
    unscaled[..2].copy_from_slice(&[0x39, 0x30]);
    assert_eq!(h_of(&[&dec]), [xxh64(&unscaled), xxh64(&[0xFF; 16])]);
    assert_eq!(h_of(&[&dec]), GOLDEN_DEC);

    // Strings and binary: the bytes.
    let s = StringArray::from(vec![Some(""), Some("a"), Some("krishiv key group"), None]);
    assert_eq!(
        h_of(&[&s]),
        [
            0xEF46_DB37_51D8_E999,
            0xD24E_C4F1_A98C_6E5B,
            GOLDEN_STR,
            NULL_HASH
        ]
    );

    // Several columns: FOLD_INIT, then mix(h ^ h_col) per column.
    let a = Int64Array::from(vec![1, 2]);
    let b = StringArray::from(vec!["x", "y"]);
    let h = h_of(&[&a, &b]);
    let ha = h_of(&[&a]);
    let hb = h_of(&[&b]);
    for i in 0..2 {
        assert_eq!(h[i], fold_column(fold_column(FOLD_INIT, ha[i]), hb[i]));
    }
    assert_eq!(h, GOLDEN_TWO);
    assert_eq!(fold_column(0, 0), 0);
    assert_eq!(fold_column(FOLD_INIT, 0), GOLDEN_FOLD);
}

const GOLDEN_I64: [u64; 4] = [
    3_803_688_792_395_291_579,
    11_468_921_228_449_061_269,
    9_642_548_396_912_002_761,
    11_618_905_265_722_610_771,
];
const GOLDEN_I32: [u64; 2] = [13_243_476_881_813_409_038, 7_562_510_126_331_999_253];
const GOLDEN_F64: [u64; 5] = [
    3_803_688_792_395_291_579,
    3_803_688_792_395_291_579,
    16_838_308_782_748_609_196,
    16_838_308_782_748_609_196,
    5_329_932_555_030_153_977,
];
const GOLDEN_DEC: [u64; 2] = [13_438_840_123_374_532_013, 12_042_982_046_572_201_028];
const GOLDEN_STR: u64 = 807_839_895_623_716_763;
const GOLDEN_TWO: [u64; 2] = [17_888_868_210_822_470_624, 17_970_421_014_506_146_441];
const GOLDEN_FOLD: u64 = 79_260_605_269_340_283;

/// The fold is order-dependent and does not collapse equal columns.
#[test]
fn several_columns_are_ordered_and_equal_columns_do_not_collapse() {
    let a = Int64Array::from_iter_values(0..1000);
    let b = Int64Array::from_iter_values((0..1000).rev());
    let ab = h_of(&[&a, &b]);
    let ba = h_of(&[&b, &a]);
    assert!(ab.iter().zip(&ba).filter(|(x, y)| x == y).count() <= 1);
    let aa = h_of(&[&a, &a]);
    let mut distinct = aa.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), aa.len(), "(a, a) keys stay distinct");
    // A NULL column differs from a missing one and from a zero.
    let nulls = NullArray::new(1000);
    assert_ne!(h_of(&[&a, &nulls]), h_of(&[&a]));
    let zeros = Int64Array::from(vec![0; 1000]);
    assert_ne!(h_of(&[&a, &nulls]), h_of(&[&a, &zeros]));
}

/// Top key-group bits of sequential and composite keys are spread evenly:
/// every key group's count is within a few standard deviations.
#[test]
fn key_groups_are_spread_evenly() {
    // Miri interprets every hash, so it checks a smaller sample (the same
    // bound, 16 keys per group on average); natively a million keys.
    let n = if cfg!(miri) { 1 << 16 } else { 1 << 20 };
    let a = Int64Array::from_iter_values(0..n);
    let b = Int32Array::from_iter_values((0..n).map(|i| i32::try_from(i % 7).unwrap_or(0)));
    for h in [h_of(&[&a]), h_of(&[&a, &b])] {
        let mut counts = vec![0u32; KEY_GROUPS as usize];
        for &x in &h {
            counts[key_group(x) as usize] += 1;
        }
        let mean = f64::from(u32::try_from(n).unwrap_or(0)) / f64::from(KEY_GROUPS);
        let worst = counts
            .iter()
            .map(|&c| (f64::from(c) - mean).abs())
            .fold(0.0, f64::max);
        assert!(worst < 6.0 * mean.sqrt(), "worst deviation {worst}");
    }
}

#[test]
fn unsupported_types_and_bad_lengths_are_errors() {
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let list =
        arrow_array::ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)])]);
    let mut out = Vec::new();
    assert!(hash_columns(&[&list], &mut out).is_err());
    let two = Int32Array::from(vec![1, 2]);
    assert!(hash_columns(&[ints.as_ref(), &two], &mut out).is_err());
    assert!(hash_columns(&[], &mut out).is_ok() && out.is_empty());
}

/// `routable` says yes exactly for the types `hash_columns` hashes, so a
/// planner that checks it never routes a key the hash then refuses.
#[test]
fn routable_matches_what_hash_columns_hashes() {
    use arrow_schema::{DataType as D, Field, Fields, IntervalUnit, TimeUnit};
    let item = Arc::new(Field::new("item", D::Int32, true));
    let entries = Arc::new(Field::new(
        "entries",
        D::Struct(Fields::from(vec![
            Field::new("key", D::Int32, false),
            Field::new("value", D::Int32, true),
        ])),
        false,
    ));
    let types = [
        D::Null,
        D::Boolean,
        D::Int8,
        D::Int16,
        D::Int32,
        D::Int64,
        D::UInt8,
        D::UInt16,
        D::UInt32,
        D::UInt64,
        D::Float32,
        D::Float64,
        D::Date32,
        D::Date64,
        D::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        D::Timestamp(TimeUnit::Nanosecond, None),
        D::Duration(TimeUnit::Second),
        D::Interval(IntervalUnit::YearMonth),
        D::Interval(IntervalUnit::DayTime),
        D::Interval(IntervalUnit::MonthDayNano),
        D::Time32(TimeUnit::Second),
        D::Time32(TimeUnit::Millisecond),
        D::Time64(TimeUnit::Microsecond),
        D::Time64(TimeUnit::Nanosecond),
        D::Float16,
        D::Decimal32(9, 2),
        D::Decimal64(18, 2),
        D::Decimal128(38, 10),
        D::Decimal256(76, 10),
        D::Utf8,
        D::LargeUtf8,
        D::Utf8View,
        D::Binary,
        D::LargeBinary,
        D::BinaryView,
        D::FixedSizeBinary(4),
        D::List(Arc::clone(&item)),
        D::LargeList(Arc::clone(&item)),
        D::FixedSizeList(Arc::clone(&item), 2),
        D::ListView(Arc::clone(&item)),
        D::LargeListView(Arc::clone(&item)),
        D::Struct(Fields::from(vec![Field::new("a", D::Int32, true)])),
        D::Map(entries, false),
    ];
    let mut out = Vec::new();
    for t in &types {
        let column = arrow_array::new_null_array(t, 3);
        assert_eq!(
            routable(t),
            hash_columns(&[column.as_ref()], &mut out).is_ok(),
            "{t}"
        );
    }
    let list = D::List(item);
    for (values, want) in [
        (D::Utf8, true),
        (D::Decimal256(76, 0), false),
        (list, false),
    ] {
        let dict = D::Dictionary(Box::new(D::Int32), Box::new(values.clone()));
        assert_eq!(routable(&dict), want, "{dict}");
        assert_eq!(routable(&dict), routable(&values));
    }
    // A dictionary with values hashes exactly when its value type routes.
    let dict: DictionaryArray<Int32Type> = vec!["a", "b", "a"].into_iter().collect();
    assert!(routable(dict.data_type()));
    assert!(hash_columns(&[&dict], &mut out).is_ok());
}

/// A dictionary without values (all rows NULL) hashes as NULLs.
#[test]
fn a_dictionary_without_values_is_all_null() {
    let keys = arrow_array::Int32Array::from(vec![None, None]);
    let empty = Arc::new(StringArray::from(Vec::<&str>::new()));
    let dict = DictionaryArray::<Int32Type>::try_new(keys, empty).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(h_of(&[&dict]), [NULL_HASH; 2]);
    let none: DictionaryArray<Int32Type> = std::iter::empty::<&str>().collect();
    assert!(h_of(&[&none]).is_empty());
}

/// A sparse dictionary (far more values than rows) hashes each referenced
/// value as the plain column does, including out-of-range keys' NULLs.
#[test]
fn a_sparse_dictionary_hashes_like_the_plain_column() {
    let values: Vec<String> = (0..50).map(|i| format!("v{i}")).collect();
    let keys = arrow_array::Int32Array::from(vec![Some(7), None, Some(49), Some(7)]);
    let dict = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(StringArray::from(values)))
        .unwrap_or_else(|e| panic!("{e}"));
    let plain = StringArray::from(vec![Some("v7"), None, Some("v49"), Some("v7")]);
    assert_eq!(h_of(&[&dict]), h_of(&[&plain]));
}

fn strings() -> impl Strategy<Value = Vec<Option<String>>> {
    prop::collection::vec(prop::option::of("[a-c]{0,20}"), 0..60)
}

fn config() -> ProptestConfig {
    // Miri interprets each case, so it runs two; no failure file (Miri's
    // isolation has no file system, so persistence would call `getcwd`).
    let default = ProptestConfig::default();
    ProptestConfig {
        cases: if cfg!(miri) { 2 } else { default.cases },
        failure_persistence: None,
        ..default
    }
}

proptest! {
    #![proptest_config(config())]

    /// The unrolled widths agree with the general XXH64 bit for bit.
    #[test]
    fn fixed_widths_match_xxh64(v in any::<u128>()) {
        let b = v.to_le_bytes();
        prop_assert_eq!(xxh64_fixed::<1>(v & 0xFF), xxh64(&b[..1]));
        prop_assert_eq!(xxh64_fixed::<2>(v & 0xFFFF), xxh64(&b[..2]));
        prop_assert_eq!(xxh64_fixed::<4>(v & 0xFFFF_FFFF), xxh64(&b[..4]));
        prop_assert_eq!(xxh64_fixed::<8>(v & u128::from(u64::MAX)), xxh64(&b[..8]));
        prop_assert_eq!(xxh64_fixed::<16>(v), xxh64(&b));
    }

    /// Plain, large, view and dictionary carriers of one string column
    /// hash alike, alone and next to another column.
    #[test]
    fn string_carriers_agree(values in strings()) {
        let refs: Vec<Option<&str>> = values.iter().map(Option::as_deref).collect();
        let plain = StringArray::from(refs.clone());
        let large = LargeStringArray::from(refs.clone());
        let view = StringViewArray::from(refs.clone());
        let dict: DictionaryArray<Int32Type> = refs.iter().copied().collect();
        let dict8: DictionaryArray<Int8Type> = refs.iter().copied().collect();
        let bin = BinaryArray::from(refs.iter().map(|v| v.map(str::as_bytes)).collect::<Vec<_>>());
        let large_bin =
            LargeBinaryArray::from(refs.iter().map(|v| v.map(str::as_bytes)).collect::<Vec<_>>());
        let bin_view =
            BinaryViewArray::from(refs.iter().map(|v| v.map(str::as_bytes)).collect::<Vec<_>>());
        let expected = h_of(&[&plain]);
        for other in [&large as &dyn Array, &view, &dict, &dict8, &bin, &large_bin, &bin_view] {
            prop_assert_eq!(&h_of(&[other]), &expected);
        }
        let other = Int64Array::from_iter_values((0..i64::try_from(refs.len()).unwrap_or(0)).map(|i| i * 3));
        let with = h_of(&[&other, &plain]);
        prop_assert_eq!(&h_of(&[&other, &view]), &with);
        prop_assert_eq!(&h_of(&[&other, &dict]), &with);
    }

    /// Integer dictionaries and decimal carriers hash as their values.
    #[test]
    fn value_carriers_agree(values in prop::collection::vec(prop::option::of(-5i64..5), 0..60)) {
        let plain = Int64Array::from(values.clone());
        let keys = arrow_array::Int16Array::from(
            (0..i16::try_from(values.len()).unwrap_or(0)).map(Some).collect::<Vec<_>>(),
        );
        let dict = DictionaryArray::<Int16Type>::try_new(keys, Arc::new(plain.clone()))
            .unwrap_or_else(|e| panic!("{e}"));
        prop_assert_eq!(h_of(&[&dict]), h_of(&[&plain]));
        let d64 = Decimal64Array::from(values.clone()).with_precision_and_scale(18, 2)
            .unwrap_or_else(|e| panic!("{e}"));
        let d128 = Decimal128Array::from(values.iter().map(|v| v.map(i128::from)).collect::<Vec<_>>())
            .with_precision_and_scale(18, 2)
            .unwrap_or_else(|e| panic!("{e}"));
        prop_assert_eq!(h_of(&[&d64]), h_of(&[&d128]));
    }

    /// A row's partition owns its key group; partitions own contiguous,
    /// covering key-group ranges; `2^k` partitions are the top `k` bits
    /// and nest inside radix partitions of fewer bits.
    #[test]
    fn key_group_ranges_route(h in any::<u64>(), n in 1u32..=4096, k in 0u32..=20, r0 in 0u32..=8) {
        let p = partition_of(h, n);
        prop_assert!(p < n);
        prop_assert!(key_group_range(p, n).contains(&key_group(h)));
        let pow = 1u32 << k;
        prop_assert_eq!(partition_of(h, pow), radix(h, k));
        if r0 <= k {
            prop_assert_eq!(radix(h, r0), partition_of(h, pow) >> (k - r0));
        }
        prop_assert!(partition_of(h, 1 << 20) < 1 << 20);
        prop_assert!(key_group_range(partition_of(h, 1 << 20), 1 << 20).contains(&key_group(h)));
    }
}

/// Ranges of every count tile `[0, 4096)` in order, and merging adjacent
/// partitions (AQE coalescing) gives contiguous ranges.
#[test]
fn key_group_ranges_tile() {
    for n in (1..=64).chain([100, 1000, 4095, 4096]) {
        let mut at = 0;
        for p in 0..n {
            let r = key_group_range(p, n);
            assert_eq!(r.start, at, "n = {n}, p = {p}");
            assert!(!r.is_empty(), "n = {n}, p = {p}");
            at = r.end;
        }
        assert_eq!(at, KEY_GROUPS);
        assert!(key_group_range(n, n).is_empty());
    }
    assert_eq!(key_group_range(0, 0), 0..KEY_GROUPS);
    assert_eq!(partition_of(u64::MAX, 0), 0);
    assert_eq!(radix(u64::MAX, 0), 0);
    assert_eq!(key_group(u64::MAX), KEY_GROUPS - 1);
}

/// Every fixed-width key type hashes the little-endian bytes of its own
/// width (the normalized-bytes table of the module docs): integers,
/// unsigned integers, dates, timestamps and durations of every unit,
/// year-month intervals and fixed-size binary.
#[test]
fn every_fixed_width_type_hashes_its_own_bytes() {
    use arrow_array::{
        Date64Array, DurationMicrosecondArray, DurationMillisecondArray, DurationNanosecondArray,
        DurationSecondArray, FixedSizeBinaryArray, Int16Array, IntervalYearMonthArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    let v: [i64; 4] = [0, 1, -2, i64::MAX - 5];
    // The low `W` bytes of a value, little-endian.
    fn low<const W: usize>(x: i64) -> [u8; W] {
        let mut b = [0; W];
        b.copy_from_slice(&x.to_le_bytes()[..W]);
        b
    }
    let want = |bytes: &[Vec<u8>]| bytes.iter().map(|b| xxh64(b)).collect::<Vec<_>>();
    let le = |w: usize| {
        v.iter()
            .map(|x| x.to_le_bytes()[..w].to_vec())
            .collect::<Vec<_>>()
    };
    let cases: Vec<(ArrayRef, usize)> = vec![
        (
            Arc::new(Int8Array::from_iter_values(
                v.iter().map(|&x| i8::from_le_bytes(low(x))),
            )),
            1,
        ),
        (
            Arc::new(UInt8Array::from_iter_values(
                v.iter().map(|&x| u8::from_le_bytes(low(x))),
            )),
            1,
        ),
        (
            Arc::new(Int16Array::from_iter_values(
                v.iter().map(|&x| i16::from_le_bytes(low(x))),
            )),
            2,
        ),
        (
            Arc::new(UInt16Array::from_iter_values(
                v.iter().map(|&x| u16::from_le_bytes(low(x))),
            )),
            2,
        ),
        (
            Arc::new(Int32Array::from_iter_values(
                v.iter().map(|&x| i32::from_le_bytes(low(x))),
            )),
            4,
        ),
        (
            Arc::new(Date32Array::from_iter_values(
                v.iter().map(|&x| i32::from_le_bytes(low(x))),
            )),
            4,
        ),
        (
            Arc::new(IntervalYearMonthArray::from_iter_values(
                v.iter().map(|&x| i32::from_le_bytes(low(x))),
            )),
            4,
        ),
        (
            Arc::new(UInt32Array::from_iter_values(
                v.iter().map(|&x| u32::from_le_bytes(low(x))),
            )),
            4,
        ),
        (Arc::new(Int64Array::from_iter_values(v)), 8),
        (
            Arc::new(UInt64Array::from_iter_values(
                v.iter().map(|&x| x.cast_unsigned()),
            )),
            8,
        ),
        (Arc::new(Date64Array::from_iter_values(v)), 8),
        (Arc::new(TimestampSecondArray::from_iter_values(v)), 8),
        (Arc::new(TimestampMillisecondArray::from_iter_values(v)), 8),
        (Arc::new(TimestampMicrosecondArray::from_iter_values(v)), 8),
        (Arc::new(TimestampNanosecondArray::from_iter_values(v)), 8),
        (Arc::new(DurationSecondArray::from_iter_values(v)), 8),
        (Arc::new(DurationMillisecondArray::from_iter_values(v)), 8),
        (Arc::new(DurationMicrosecondArray::from_iter_values(v)), 8),
        (Arc::new(DurationNanosecondArray::from_iter_values(v)), 8),
    ];
    for (a, w) in &cases {
        assert_eq!(h_of(&[a.as_ref()]), want(&le(*w)), "{}", a.data_type());
    }
    let fixed =
        FixedSizeBinaryArray::try_from_iter(le(8).into_iter()).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(h_of(&[&fixed]), want(&le(8)));
}

/// A rescale 3 -> 8 moves a global aggregate's state (key group [`EMPTY_KEY_GROUP`]) to one task, the
/// one `partition_of(FOLD_INIT, n)` routes the key-less rows to, and with 8 tasks that is not task 0
/// (design 0.4-S0 §5 routing, r19/r20): the owner of the group's range and the router agree at both
/// parallelisms, so no group is written by two tasks.
#[test]
fn a_rescale_from_3_to_8_keeps_the_empty_key_group_with_one_owner() {
    for n in [3_u32, 8] {
        let owner = partition_of(FOLD_INIT, n);
        let owners: Vec<u32> = (0..n)
            .filter(|&p| key_group_range(p, n).contains(&EMPTY_KEY_GROUP))
            .collect();
        assert_eq!(owners, vec![owner], "n = {n}");
    }
    assert_ne!(
        partition_of(FOLD_INIT, 8),
        0,
        "8 tasks: the owner is not task 0"
    );
}

/// The seeded XXH64 entry points (HyperLogLog++ hashes with seed 42) agree with the Spark-pinned
/// `xxhash64` kernel, which hashes a column's values with the same seed (mutation run 42472191782
/// missed every constant replacement of the three).
#[test]
fn the_seeded_xxh64_entry_points_agree_with_the_xxhash64_kernel() {
    use krishiv_kernels::hash::routing::{xxh64_seed, xxh64_seed_int, xxh64_seed_long};
    let ints = Int32Array::from(vec![0, 1, -1, 123_456, i32::MIN, i32::MAX]);
    let longs = Int64Array::from(vec![0, 1, -1, 1 << 40, i64::MIN, i64::MAX]);
    let binaries = BinaryArray::from_vec(vec![
        b"",
        b"a",
        b"abcd",
        b"a longer value than 32 bytes, for sure",
    ]);
    let by_kernel = |a: &ArrayRef| {
        krishiv_kernels::hash::xxhash64(&[a.as_ref()], a.len())
            .unwrap()
            .values()
            .to_vec()
    };
    // Spark 4.2.0 `xxhash64(cast(v as int))`, `(.. as bigint)` and `(cast('..' as binary))`.
    let spark_ints = [
        3_614_696_996_920_510_707_i64,
        -6_698_625_589_789_238_999,
        2_017_008_487_422_258_757,
        8_591_465_006_815_244_696,
        2_073_849_959_933_241_805,
        1_508_894_993_788_531_228,
    ];
    let spark_longs = [
        -5_252_525_462_095_825_812_i64,
        -7_001_672_635_703_045_582,
        3_858_142_552_250_413_010,
        1_821_704_621_099_523_357,
        -8_619_748_838_626_508_300,
        -3_246_596_055_638_297_850,
    ];
    let spark_bins = [
        -7_444_071_767_201_028_348_i64,
        -8_582_455_328_737_087_284,
        -6_810_745_876_291_105_281,
        4_412_266_579_188_277_622,
    ];
    for (v, want) in ints.values().iter().zip(spark_ints) {
        assert_eq!(xxh64_seed_int(*v, 42), want, "spark int {v}");
    }
    for (v, want) in longs.values().iter().zip(spark_longs) {
        assert_eq!(xxh64_seed_long(*v, 42), want, "spark long {v}");
    }
    for (i, want) in spark_bins.into_iter().enumerate() {
        assert_eq!(xxh64_seed(binaries.value(i), 42), want, "spark binary {i}");
    }
    let ia: ArrayRef = Arc::new(ints.clone());
    for (got, want) in ints.values().iter().zip(by_kernel(&ia)) {
        assert_eq!(xxh64_seed_int(*got, 42), want, "int {got}");
    }
    let la: ArrayRef = Arc::new(longs.clone());
    for (got, want) in longs.values().iter().zip(by_kernel(&la)) {
        assert_eq!(xxh64_seed_long(*got, 42), want, "long {got}");
    }
    let ba: ArrayRef = Arc::new(binaries.clone());
    for (i, want) in by_kernel(&ba).into_iter().enumerate() {
        assert_eq!(xxh64_seed(binaries.value(i), 42), want, "binary {i}");
    }
}

/// A key of no columns is in key group 579, `key_group(FOLD_INIT)`; the stream exchange and the IVM state key
/// (krishiv-exec `rows/norm_key.rs`) both read this constant.
#[test]
fn the_empty_key_group_is_579() {
    assert_eq!(EMPTY_KEY_GROUP, 579);
    assert_eq!(EMPTY_KEY_GROUP, key_group(FOLD_INIT));
}
