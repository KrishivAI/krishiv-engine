// SPDX-License-Identifier: Apache-2.0
//! Hash kernels: values recorded from Spark 4.2, the shapes the Spark
//! fixtures do not reach (sliced and large-offset arrays, interval types,
//! operand length errors), and property tests of the layout invariants.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] fns fail loudly"
)]

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, Date32Array, DictionaryArray, DurationMicrosecondArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    IntervalYearMonthArray, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray,
    NullArray, StringArray, StringViewArray, StructArray, cast::AsArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use krishiv_common::error::ErrorClass;
use krishiv_kernels::Operand;
use krishiv_kernels::hash::{
    crc32, hash, hash_interpreted, md5, sha1, sha2, xxhash64, xxhash64_interpreted,
};
use proptest::prelude::*;

fn h(cols: &[&dyn Array]) -> Vec<i32> {
    let rows = cols.first().map_or(1, |c| c.len());
    hash(cols, rows).unwrap().values().to_vec()
}

fn x(cols: &[&dyn Array]) -> Vec<i64> {
    let rows = cols.first().map_or(1, |c| c.len());
    xxhash64(cols, rows).unwrap().values().to_vec()
}

#[test]
fn values_recorded_from_spark() {
    // hash(0), hash(1), hash(NULL) is the seed; xxhash64 likewise.
    let ints = Int32Array::from(vec![Some(0), Some(1), None]);
    assert_eq!(h(&[&ints]), [933_211_791, -559_580_957, 42]);
    assert_eq!(
        x(&[&ints]),
        [3_614_696_996_920_510_707, -6_698_625_589_789_238_999, 42]
    );
    // No columns: every row is the seed.
    assert_eq!(hash(&[], 3).unwrap().values().to_vec(), [42, 42, 42]);
    assert_eq!(xxhash64(&[], 2).unwrap().values().to_vec(), [42, 42]);
    // -0.0 hashes as 0.0 and every NaN alike.
    let f = Float64Array::from(vec![
        0.0,
        -0.0,
        f64::NAN,
        f64::from_bits(0x7ff8_0000_0000_0001),
    ]);
    let hf = h(&[&f]);
    assert_eq!((hf[0], hf[2]), (hf[1], hf[3]));
    let f = Float32Array::from(vec![0.0, -0.0, f32::NAN, f32::from_bits(0x7fc0_0001)]);
    let hf = x(&[&f]);
    assert_eq!((hf[0], hf[2]), (hf[1], hf[3]));
}

#[test]
fn float_values_hash_as_their_bit_patterns() {
    // Float.floatToIntBits / Double.doubleToLongBits, -0.0 as 0.0, NaN canonical.
    for v in [1.5_f32, -2.25, f32::INFINITY, f32::MIN_POSITIVE, 1e-40] {
        let bits = i32::from_ne_bytes(v.to_bits().to_ne_bytes());
        assert_eq!(
            h(&[&Float32Array::from(vec![v])]),
            h(&[&Int32Array::from(vec![bits])]),
            "{v}"
        );
    }
    for v in [1.5_f64, -2.25, f64::NEG_INFINITY, 1e-310, 3.0e300] {
        let bits = i64::from_ne_bytes(v.to_bits().to_ne_bytes());
        assert_eq!(
            h(&[&Float64Array::from(vec![v])]),
            h(&[&Int64Array::from(vec![bits])]),
            "{v}"
        );
    }
}

#[test]
fn wide_decimal_edge_values_hash_their_minimal_bytes() {
    let cases: [(i128, &[u8]); 8] = [
        (0, &[0]),
        (1, &[1]),
        (-1, &[0xff]),
        (127, &[0x7f]),
        (128, &[0, 0x80]),
        (-128, &[0x80]),
        (-129, &[0xff, 0x7f]),
        (
            i128::MIN,
            &[0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        ),
    ];
    for (v, bytes) in cases {
        let d = arrow_array::Decimal128Array::from(vec![v])
            .with_precision_and_scale(38, 0)
            .unwrap();
        let bin = BinaryArray::from(vec![bytes]);
        assert_eq!(h(&[&d]), h(&[&bin]), "{v}");
    }
}

#[test]
fn narrow_types_hash_as_int_and_wide_as_long() {
    let (a, b, c) = (
        Int8Array::from(vec![-3]),
        Int16Array::from(vec![-3]),
        Int32Array::from(vec![-3]),
    );
    assert_eq!(h(&[&a]), h(&[&c]));
    assert_eq!(h(&[&b]), h(&[&c]));
    assert_eq!(x(&[&a]), x(&[&c]));
    let date = Date32Array::from(vec![-3]);
    let months = IntervalYearMonthArray::from(vec![-3]);
    assert_eq!(h(&[&date]), h(&[&c]));
    assert_eq!(h(&[&months]), h(&[&c]));
    let long = Int64Array::from(vec![-3]);
    let micros = DurationMicrosecondArray::from(vec![-3]);
    assert_eq!(h(&[&micros]), h(&[&long]));
    assert_ne!(h(&[&long]), h(&[&c]));
}

#[test]
fn chains_columns_and_skips_nulls() {
    let a = Int32Array::from(vec![Some(1), None, Some(1)]);
    let b = StringArray::from(vec![Some("a"), Some("a"), None]);
    let all = h(&[&a, &b]);
    // hash(NULL, 'a') == hash('a'); hash(1, NULL) == hash(1).
    assert_eq!(all[1], h(&[&b])[1]);
    assert_eq!(all[2], h(&[&a])[2]);
    let nulls = NullArray::new(3);
    assert_eq!(h(&[&nulls, &a]), h(&[&a]));
}

#[test]
fn string_and_binary_layouts_agree() {
    let s = StringArray::from(vec!["héllo", ""]);
    let ls = LargeStringArray::from(vec!["héllo", ""]);
    let b = BinaryArray::from(vec!["héllo".as_bytes(), b""]);
    let lb = LargeBinaryArray::from(vec!["héllo".as_bytes(), b""]);
    let sv = StringViewArray::from(vec!["héllo", ""]);
    let bv = BinaryViewArray::from(vec!["héllo".as_bytes(), b""]);
    let want = (h(&[&s]), x(&[&s]));
    for other in [&ls as &dyn Array, &b, &lb, &sv, &bv] {
        assert_eq!((h(&[other]), x(&[other])), want);
    }
    // A view holds a value past 12 bytes in a data buffer, a shorter one inline.
    let long = ["a value longer than twelve bytes", "short"];
    let (plain, view) = (
        StringArray::from(long.to_vec()),
        StringViewArray::from(long.to_vec()),
    );
    assert_eq!((h(&[&view]), x(&[&view])), (h(&[&plain]), x(&[&plain])));
}

#[test]
fn sliced_and_large_lists_hash_alike() {
    let values = Int32Array::from(vec![1, 2, 3, 4, 5, 6]);
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let list = ListArray::new(
        Arc::clone(&item),
        OffsetBuffer::from_lengths([2, 0, 3, 1]),
        Arc::new(values.clone()),
        None,
    );
    let large = LargeListArray::new(
        item,
        OffsetBuffer::from_lengths([2, 0, 3, 1]),
        Arc::new(values),
        None,
    );
    let all = h(&[&list]);
    assert_eq!(all, h(&[&large]));
    // An empty list hashes to the seed; a slice hashes as its rows do.
    assert_eq!(all[1], 42);
    let tail = list.slice(2, 2);
    assert_eq!(h(&[&tail]), all[2..]);
    assert_eq!(x(&[&list.slice(1, 3)]), x(&[&list])[1..]);
    // Elements chain like columns: hash([1,2]) == hash(1, 2).
    let (one, two) = (Int32Array::from(vec![1]), Int32Array::from(vec![2]));
    assert_eq!(all[0], h(&[&one, &two])[0]);
}

#[test]
fn unsupported_types_and_bad_lengths_are_errors() {
    let keys = Int8Array::from(vec![0, 1]);
    let dict = DictionaryArray::<arrow_array::types::Int8Type>::try_new(
        keys,
        Arc::new(StringArray::from(vec!["a", "b"])),
    )
    .unwrap();
    let e = hash(&[&dict], 2).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    // Time of day and 256-bit decimals are not Spark types.
    let time = arrow_array::Time32SecondArray::from(vec![1]);
    assert!(xxhash64(&[&time], 1).is_err());
    let wide = arrow_array::Decimal256Array::from(vec![arrow_buffer::i256::ZERO]);
    assert!(hash(&[&wide], 1).is_err());
    let a = Int32Array::from(vec![1, 2]);
    let e = hash(&[&a], 3).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
}

#[test]
fn digests_match_known_values() {
    let input = StringArray::from(vec![Some("Spark"), Some(""), None]);
    let got = |a: StringArray| a.iter().map(|s| s.map(str::to_owned)).collect::<Vec<_>>();
    assert_eq!(
        got(md5(&input).unwrap()),
        [
            Some("8cde774d6f7333752ed72cacddb05126".to_owned()),
            Some("d41d8cd98f00b204e9800998ecf8427e".to_owned()),
            None
        ]
    );
    assert_eq!(
        sha1(&input).unwrap().value(0),
        "85f5955f4b27a9a4c2aab6ffe5d7189fc298b92c"
    );
    assert_eq!(
        crc32(&input).unwrap().iter().collect::<Vec<_>>(),
        [Some(1_557_323_817), Some(0), None]
    );
    // 0 is SHA-256; unsupported and NULL lengths give NULL.
    let s = |bits| sha2(&input, Operand::<Int32Type>::Scalar(bits)).unwrap();
    assert_eq!(s(Some(0)).value(0), s(Some(256)).value(0));
    assert_eq!(s(Some(224)).value(0).len(), 56);
    assert_eq!(s(Some(384)).value(0).len(), 96);
    assert_eq!(s(Some(512)).value(0).len(), 128);
    assert!(s(Some(1)).is_null(0) && s(None).is_null(0) && s(Some(-256)).is_null(0));
    assert!(s(Some(256)).is_null(2));
    // A bit-length column is per row.
    let bits = Int32Array::from(vec![Some(224), None, Some(256)]);
    let out = sha2(&input, Operand::Array(&bits)).unwrap();
    // Row 1 has a NULL length, row 2 a NULL input.
    assert_eq!(
        (out.value(0).len(), out.is_null(1), out.is_null(2)),
        (56, true, true)
    );
}

#[test]
fn digest_inputs_are_checked() {
    let input = StringArray::from(vec!["a", "b"]);
    let bits = Int32Array::from(vec![256]);
    let e = sha2(&input, Operand::Array(&bits)).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    let ints = Int32Array::from(vec![1]);
    assert!(md5(&ints).is_err() && sha1(&ints).is_err() && crc32(&ints).is_err());
    let large = LargeBinaryArray::from(vec![Some(&b"abc"[..])]);
    assert_eq!(crc32(&large).unwrap().value(0), 891_568_578);
    let ls = LargeStringArray::from(vec!["abc"]);
    assert_eq!(
        md5(&ls).unwrap().value(0),
        "900150983cd24fb0d6963f7d28e17f72"
    );
    assert_eq!(md5(&large).unwrap().value(0), md5(&ls).unwrap().value(0));
    let bin = BinaryArray::from(vec![&b"abc"[..]]);
    assert_eq!(md5(&bin).unwrap().value(0), md5(&ls).unwrap().value(0));
}

fn config() -> ProptestConfig {
    // Miri interprets each case, so it runs two; no failure file (Miri's
    // isolation has no file system).
    let default = ProptestConfig::default();
    ProptestConfig {
        cases: if cfg!(miri) { 2 } else { default.cases },
        failure_persistence: None,
        ..default
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn xxhash64_ints_equal_the_byte_stream(v in any::<i32>(), w in any::<i64>()) {
        let i = Int32Array::from(vec![v]);
        let l = Int64Array::from(vec![w]);
        // The int and long fast paths are XXH64 of 4 and 8 little-endian bytes.
        let bi = BinaryArray::from(vec![v.to_le_bytes().as_slice()]);
        let bl = BinaryArray::from(vec![w.to_le_bytes().as_slice()]);
        prop_assert_eq!(x(&[&i]), x(&[&bi]));
        prop_assert_eq!(x(&[&l]), x(&[&bl]));
        prop_assert_eq!(h(&[&i]).len(), 1);
    }

    #[test]
    fn slicing_never_changes_a_row(rows in proptest::collection::vec(proptest::option::of("[a-z]{0,40}"), 1..40), cut in 0usize..40) {
        let a = StringArray::from(rows.clone());
        let cut = cut.min(rows.len());
        let whole = (h(&[&a]), x(&[&a]));
        let part = a.slice(cut, rows.len() - cut);
        let sliced = (h(&[&part]), x(&[&part]));
        prop_assert_eq!(&whole.0[cut..], sliced.0.as_slice());
        prop_assert_eq!(&whole.1[cut..], sliced.1.as_slice());
    }

    #[test]
    fn wide_decimals_hash_their_minimal_twos_complement(v in any::<i128>()) {
        let d = arrow_array::Decimal128Array::from(vec![v]).with_precision_and_scale(38, 0).unwrap();
        // BigInteger.toByteArray: the shortest big-endian two's complement.
        let be = v.to_be_bytes();
        let lead = if v < 0 { 0xff } else { 0 };
        let mut start = 0;
        while start < 15 && be[start] == lead && (be[start + 1] & 0x80 == lead & 0x80) {
            start += 1;
        }
        let bin = BinaryArray::from(vec![&be[start..]]);
        prop_assert_eq!(h(&[&d]), h(&[&bin]));
        prop_assert_eq!(x(&[&d]), x(&[&bin]));
        let small = i64::try_from(v % 1_000_000).unwrap();
        let narrow = arrow_array::Decimal128Array::from(vec![i128::from(small)]).with_precision_and_scale(18, 0).unwrap();
        let long = Int64Array::from(vec![small]);
        prop_assert_eq!(h(&[&narrow]), h(&[&long]));
        // The carrier never changes a hash: precision decides (long for
        // p <= 18), on Decimal64 as on Decimal128.
        let d64 = arrow_array::Decimal64Array::from(vec![Some(small), None]).with_precision_and_scale(18, 0).unwrap();
        let d128 = arrow_array::Decimal128Array::from(vec![Some(i128::from(small)), None]).with_precision_and_scale(18, 0).unwrap();
        prop_assert_eq!(h(&[&d64]), h(&[&d128]));
        prop_assert_eq!(x(&[&d64]), x(&[&d128]));
    }
}

/// Spark 4.2 (`hash`/`xxhash64` of `CAST(123.45 AS DECIMAL(10,2))`, the same
/// value as `DECIMAL(20,2)`, and `CAST(-999999999999999999 AS
/// DECIMAL(18,0))`): precision, not the carrier, picks long or bytes.
#[test]
fn decimal_hashes_follow_precision_on_either_carrier() {
    let d64 = |v: i64, p, s| {
        arrow_array::Decimal64Array::from(vec![v])
            .with_precision_and_scale(p, s)
            .unwrap()
    };
    let d128 = |v: i128, p, s| {
        arrow_array::Decimal128Array::from(vec![v])
            .with_precision_and_scale(p, s)
            .unwrap()
    };
    assert_eq!(h(&[&d64(12_345, 10, 2)]), [1_416_086_240]);
    assert_eq!(h(&[&d128(12_345, 10, 2)]), [1_416_086_240]);
    assert_eq!(x(&[&d64(12_345, 10, 2)]), [8_791_244_235_932_249_694]);
    assert_eq!(h(&[&d128(12_345, 20, 2)]), [589_679_666]);
    assert_eq!(x(&[&d128(12_345, 20, 2)]), [-3_765_588_051_240_043_440]);
    let m = -999_999_999_999_999_999;
    assert_eq!(h(&[&d64(m, 18, 0)]), [1_962_370_902]);
    assert_eq!(x(&[&d64(m, 18, 0)]), [4_265_531_446_127_695_490]);
    assert_eq!(
        x(&[&d128(i128::from(m), 18, 0)]),
        [4_265_531_446_127_695_490]
    );
}

/// R1-D-6: strings nested in an array or a struct arrive as views (SQL
/// literals, scans, `createDataFrame`). Values from a Spark 4.3.0 run:
/// `hash(array('a'))`, `xxhash64(struct('a'))`.
#[test]
fn nested_string_views_hash_as_spark() {
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8View, true)),
        OffsetBuffer::from_lengths([1]),
        Arc::new(StringViewArray::from(vec!["a"])),
        None,
    );
    assert_eq!(h(&[&list]), [1_485_273_170]);
    let row = StructArray::from(vec![(
        Arc::new(Field::new("col1", DataType::Utf8View, false)),
        Arc::new(StringViewArray::from(vec!["a"])) as Arc<dyn Array>,
    )]);
    assert_eq!(x(&[&row]), [-8_582_455_328_737_087_284]);
}

#[test]
fn list_of_strings_chain_into_the_row_hash() {
    let values = StringArray::from(vec!["a", "b"]);
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::from_lengths([2]),
        Arc::new(values),
        None,
    );
    let (a, b) = (StringArray::from(vec!["a"]), StringArray::from(vec!["b"]));
    assert_eq!(h(&[&list]), h(&[&a, &b]));
    assert_eq!(list.value(0).as_string::<i32>().len(), 2);
}

/// Year-month intervals hash as `int` and day-time as `long`, with Spark
/// 4.2.0's values (ADR 0010). Fields play no part: only the count does.
#[test]
fn intervals_hash_as_spark() {
    use arrow_array::{DurationMicrosecondArray, IntervalYearMonthArray};
    const DAY: i64 = 86_400_000_000;
    let months = IntervalYearMonthArray::from(vec![1, 13]);
    assert_eq!(h(&[&months]), [-559_580_957, -1_057_351_352]);
    assert_eq!(
        x(&[&IntervalYearMonthArray::from(vec![1])]),
        [-6_698_625_589_789_238_999]
    );
    let micros = DurationMicrosecondArray::from(vec![DAY, -(DAY + 2 * 3_600_000_000)]);
    assert_eq!(h(&[&micros]), [892_267_096, -438_904_433]);
    assert_eq!(
        x(&[&DurationMicrosecondArray::from(vec![DAY])]),
        [5_650_310_968_337_874_586]
    );
    let null = DurationMicrosecondArray::from(vec![None::<i64>]);
    assert_eq!(h(&[&null]), [42]);
}

/// TIME hashes as its nanoseconds-since-midnight long (design P2-T181 section 6;
/// `hash(TIME'10:00') = hash(36000000000000L) = -1113572777` on Spark 4.2.0).
#[test]
fn time_hashes_as_its_nanosecond_long() {
    use arrow_array::Time64NanosecondArray;
    let long = Int64Array::from(vec![36_000_000_000_000]);
    let time = Time64NanosecondArray::from(vec![36_000_000_000_000]);
    assert_eq!(h(&[&time]), [-1_113_572_777]);
    assert_eq!(h(&[&time]), h(&[&long]));
    assert_eq!(x(&[&time]), x(&[&long]));
}

/// A calendar interval hashes as Spark's generated code does: its microseconds
/// as a `long`, then its months as an `int`; the days are not hashed. A NULL
/// row leaves the hash unchanged, nested and sliced columns too.
#[test]
fn calendar_intervals_hash_micros_then_months() {
    use krishiv_types::calendar::{CalendarValue, calendar_array};

    let cal = calendar_array([
        Some(CalendarValue::new(14, 25, 123_456_789_012_123_456)),
        None,
        Some(CalendarValue::new(-1, 7, -1)),
    ]);
    let micros = Int64Array::from(vec![123_456_789_012_123_456, 0, -1]);
    let months = Int32Array::from(vec![14, 0, -1]);
    let want = h(&[&micros, &months]);
    let seed = h(&[&NullArray::new(1)])[0];
    assert_eq!(h(&[cal.as_ref()]), [want[0], seed, want[2]]);
    // The days do not change the hash.
    let other_days = calendar_array([Some(CalendarValue::new(14, -3, 123_456_789_012_123_456))]);
    assert_eq!(h(&[other_days.as_ref()])[0], want[0]);
    let mx = x(&[&micros, &months]);
    assert_eq!(x(&[cal.as_ref()])[0], mx[0]);
    assert_eq!(x(&[cal.as_ref()])[2], mx[2]);
    // Sliced: the rows keep their hashes.
    assert_eq!(h(&[cal.slice(1, 2).as_ref()]), [seed, want[2]]);
    // Inside an array: the elements chain, the NULL one skipped.
    let list = ListArray::new(
        Arc::new(Field::new_list_field(cal.data_type().clone(), true)),
        OffsetBuffer::from_lengths([3]),
        Arc::clone(&cal),
        None,
    );
    let list_hash = h(&[&list])[0];
    let flat = h(&[
        &Int64Array::from(vec![123_456_789_012_123_456]),
        &Int32Array::from(vec![14]),
        &Int64Array::from(vec![-1]),
        &Int32Array::from(vec![-1]),
    ])[0];
    assert_eq!(list_hash, flat);
}

/// From Spark 4.3 a calendar interval hashes its microseconds, its days, then
/// its months. A NULL row leaves the hash unchanged, nested and sliced columns
/// too. The first value is a Spark 4.3.0 run (3.5.7 to 4.2.1 give 1663026100).
#[test]
fn calendar_intervals_hash_their_days_from_spark_4_3() {
    use krishiv_types::calendar::{CalendarValue, calendar_array};

    let one = calendar_array([Some(CalendarValue::new(1, 2, 3_000_000))]);
    assert_eq!(
        hash_interpreted(&[one.as_ref()], 1).unwrap().value(0),
        432_748_207
    );
    assert_eq!(h(&[one.as_ref()]), [1_663_026_100]);

    let cal = calendar_array([
        Some(CalendarValue::new(14, 25, 7)),
        None,
        Some(CalendarValue::new(-1, 7, -1)),
    ]);
    let micros = Int64Array::from(vec![7, 0, -1]);
    let days = Int32Array::from(vec![25, 0, 7]);
    let months = Int32Array::from(vec![14, 0, -1]);
    let parts: [&dyn Array; 3] = [&micros, &days, &months];
    let seed = h(&[&NullArray::new(1)])[0];
    let want = h(&parts);
    let got = hash_interpreted(&[cal.as_ref()], 3).unwrap();
    assert_eq!(got.values().to_vec(), [want[0], seed, want[2]]);
    let wide = xxhash64_interpreted(&[cal.as_ref()], 3).unwrap();
    assert_eq!(wide.value(0), x(&parts)[0]);
    assert_eq!(wide.value(2), x(&parts)[2]);
    let sliced = cal.slice(1, 2);
    let got = hash_interpreted(&[sliced.as_ref()], 2).unwrap();
    assert_eq!(got.values().to_vec(), [seed, want[2]]);

    // Inside an array the elements chain, the NULL one skipped.
    let list = ListArray::new(
        Arc::new(Field::new_list_field(cal.data_type().clone(), true)),
        OffsetBuffer::from_lengths([3]),
        Arc::clone(&cal),
        None,
    );
    let flat = h(&[
        &Int64Array::from(vec![7]),
        &Int32Array::from(vec![25]),
        &Int32Array::from(vec![14]),
        &Int64Array::from(vec![-1]),
        &Int32Array::from(vec![7]),
        &Int32Array::from(vec![-1]),
    ])[0];
    assert_eq!(hash_interpreted(&[&list], 1).unwrap().value(0), flat);
}
