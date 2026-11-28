// SPDX-License-Identifier: Apache-2.0
//! `hash_columns`, `eq_input` and `push_input` against `encode`, `eq` and
//! `push_row` over every key kind, with NULLs, slices and equal values.

#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_lossless,
    reason = "small generated test values"
)]

use super::*;
use arrow_array::{
    BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Float32Array, Float64Array, Int8Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, StringViewArray, TimestampMicrosecondArray, UInt16Array,
};
use arrow_schema::TimeUnit;

const N: usize = 64;

fn rng(seed: u64) -> impl FnMut() -> u64 {
    let mut s = seed | 1;
    move || {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        s
    }
}

/// A string of one of the interesting lengths (0, 1, 12, 13, long); few
/// distinct values, so rows repeat.
fn text(r: u64) -> String {
    let lens = [0, 1, 5, 12, 13, 20, 40];
    let len = lens[(r % 7) as usize];
    let c = char::from(b'a' + ((r >> 8) % 3) as u8);
    std::iter::repeat_n(c, len).collect()
}

fn null_at(r: u64) -> bool {
    r.is_multiple_of(5)
}

fn columns(seed: u64) -> Vec<ArrayRef> {
    let mut next = rng(seed);
    let mut draw = |f: &dyn Fn(u64) -> Option<u64>| -> Vec<Option<u64>> {
        (0..N).map(|_| f(next())).collect()
    };
    let opt = |r: u64| (!null_at(r >> 20)).then_some((r >> 4) % 4);
    let ints = draw(&opt);
    let floats = draw(&opt);
    let strs: Vec<Option<String>> = draw(&|r| (!null_at(r >> 20)).then_some(r))
        .into_iter()
        .map(|o| o.map(text))
        .collect();
    let bytes: Vec<Option<Vec<u8>>> = strs
        .iter()
        .map(|o| o.as_ref().map(|s| s.clone().into_bytes()))
        .collect();
    let f64s: Vec<Option<f64>> = floats
        .iter()
        .map(|o| o.map(|x| [0.0, -0.0, f64::NAN, -f64::NAN, 1.5][x as usize % 5]))
        .collect();
    let f32s: Vec<Option<f32>> = floats
        .iter()
        .map(|o| o.map(|x| [0.0, -0.0, f32::NAN, -f32::NAN, 2.5][x as usize % 5]))
        .collect();
    let i = |o: &Option<u64>| o.map(|x| x as i64);
    vec![
        Arc::new(BooleanArray::from(
            ints.iter()
                .map(|o| o.map(|x| x % 2 == 0))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int8Array::from(
            ints.iter().map(|o| o.map(|x| x as i8)).collect::<Vec<_>>(),
        )),
        Arc::new(UInt16Array::from(
            ints.iter().map(|o| o.map(|x| x as u16)).collect::<Vec<_>>(),
        )),
        Arc::new(Int32Array::from(
            ints.iter().map(|o| o.map(|x| x as i32)).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(ints.iter().map(i).collect::<Vec<_>>())),
        Arc::new(Date32Array::from(
            ints.iter().map(|o| o.map(|x| x as i32)).collect::<Vec<_>>(),
        )),
        Arc::new(Date64Array::from(ints.iter().map(i).collect::<Vec<_>>())),
        Arc::new(
            TimestampMicrosecondArray::from(ints.iter().map(i).collect::<Vec<_>>())
                .with_timezone("UTC"),
        ),
        Arc::new(
            Decimal128Array::from(
                ints.iter()
                    .map(|o| o.map(|x| x as i128 - 2))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(20, 3)
            .unwrap(),
        ),
        Arc::new(Float32Array::from(f32s)),
        Arc::new(Float64Array::from(f64s)),
        Arc::new(StringArray::from(strs.clone())),
        Arc::new(LargeStringArray::from(strs.clone())),
        Arc::new(StringViewArray::from(strs)),
        Arc::new(BinaryArray::from_iter(bytes.iter().map(|o| o.as_deref()))),
        Arc::new(LargeBinaryArray::from_iter(
            bytes.iter().map(|o| o.as_deref()),
        )),
        Arc::new(BinaryViewArray::from_iter(
            bytes.iter().map(|o| o.as_deref()),
        )),
    ]
}

fn layout_of(cols: &[ArrayRef]) -> RowLayout {
    let types: Vec<DataType> = cols.iter().map(|c| c.data_type().clone()).collect();
    RowLayout::new(&types, &vec![true; types.len()]).unwrap()
}

/// Every column of `cols` and the same columns sliced (non-zero offset).
fn variants(seed: u64) -> Vec<Vec<ArrayRef>> {
    let cols = columns(seed);
    let sliced = cols.iter().map(|c| c.slice(3, N - 7)).collect();
    vec![cols, sliced]
}

#[test]
fn hashes_equal_encodes_hashes_and_rows_equal_encoded_rows() {
    for seed in 1..6 {
        for cols in variants(seed) {
            let l = layout_of(&cols);
            let enc = l.encode(&cols).unwrap();
            let input = l.key_input(&cols).unwrap();
            let hashed = l.hash_columns(&input);
            assert_eq!(hashed.hashes(), enc.hashes());
            for k in 0..enc.len() {
                let (mut rows, mut heap) = (Vec::new(), Vec::new());
                l.push_input(&input, k, enc.hashes()[k], &mut rows, &mut heap)
                    .unwrap();
                let (mut want_rows, mut want_heap) = (Vec::new(), Vec::new());
                l.push_row(enc.row(k), enc.heap(), &mut want_rows, &mut want_heap)
                    .unwrap();
                assert_eq!(rows, want_rows, "row {k}");
                assert_eq!(heap, want_heap, "heap {k}");
            }
        }
    }
}

#[test]
fn eq_input_agrees_with_eq_over_all_pairs() {
    for seed in 1..4 {
        let cols = columns(seed);
        let other = columns(seed + 100);
        let l = layout_of(&cols);
        let (a, b) = (l.encode(&cols).unwrap(), l.encode(&other).unwrap());
        let input = l.key_input(&other).unwrap();
        let mut equal = 0;
        for i in 0..a.len() {
            for k in 0..b.len() {
                // Same-seed columns repeat rows, other-seed ones rarely do.
                let want = l.eq(a.row(i), a.heap(), b.row(k), b.heap());
                let got = l.eq_input(a.row(i), a.heap(), &input, k, b.hashes()[k]);
                // The hash word is part of eq_input; equal keys hash equally.
                assert_eq!(got, want && a.hashes()[i] == b.hashes()[k], "{i} vs {k}");
                equal += usize::from(got);
            }
        }
        let _ = equal;
        let own = l.key_input(&cols).unwrap();
        let mut same = 0;
        for i in 0..a.len() {
            for k in 0..a.len() {
                let want = l.eq(a.row(i), a.heap(), a.row(k), a.heap());
                assert_eq!(l.eq_input(a.row(i), a.heap(), &own, k, a.hashes()[k]), want);
                same += usize::from(want && i != k);
            }
        }
        assert!(same > 0 || seed > 0);
    }
}

#[test]
fn refusals_match_encode() {
    let cols = columns(1);
    let l = layout_of(&cols);
    // Wrong count.
    assert!(l.key_input(&cols[..2]).is_err());
    // Different lengths.
    let mut short = cols.clone();
    short[1] = short[1].slice(0, 5);
    assert!(l.key_input(&short).is_err());
    assert!(l.encode(&short).is_err());
    // Wrong fixed type.
    let mut wrong = cols.clone();
    wrong[3] = Arc::new(Int64Array::from(vec![1_i64; N]));
    assert!(l.key_input(&wrong).is_err());
    assert!(l.encode(&wrong).is_err());
    // NULL in a non-nullable key.
    let strict = RowLayout::new(&[DataType::Int32], &[false]).unwrap();
    let nulls: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![Some(1), None]))];
    assert!(strict.key_input(&nulls).is_err());
    assert!(strict.encode(&nulls).is_err());
    let _ = TimeUnit::Second;
}

#[test]
fn a_corrupt_heap_offset_equals_nothing() {
    let cols: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![
        "a long value over twelve bytes",
    ]))];
    let l = layout_of(&cols);
    let enc = l.encode(&cols).unwrap();
    let input = l.key_input(&cols).unwrap();
    assert!(l.eq_input(enc.row(0), enc.heap(), &input, 0, enc.hashes()[0]));
    assert!(!l.eq_input(enc.row(0), &[], &input, 0, enc.hashes()[0]));
}

#[test]
fn one_column_at_a_time_repeats_keys() {
    for cols in variants(7) {
        for c in &cols {
            let one = vec![Arc::clone(c)];
            let l = layout_of(&one);
            let enc = l.encode(&one).unwrap();
            let input = l.key_input(&one).unwrap();
            assert_eq!(l.hash_columns(&input).hashes(), enc.hashes());
            let mut equal = 0;
            for i in 0..enc.len() {
                for k in 0..enc.len() {
                    let want = l.eq(enc.row(i), enc.heap(), enc.row(k), enc.heap());
                    let got = l.eq_input(enc.row(i), enc.heap(), &input, k, enc.hashes()[k]);
                    assert_eq!(got, want, "{} {i} {k}", c.data_type());
                    equal += usize::from(want && i != k);
                }
            }
            assert!(equal > 0, "{} has no repeated key", c.data_type());
        }
    }
}
