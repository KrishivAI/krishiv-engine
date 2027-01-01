// SPDX-License-Identifier: Apache-2.0
//! Tests of the count-min sketch shape and serialization.

use super::*;

fn mk_shape(depth: u32, width: u32, seed: i32) -> Shape {
    Shape::new(depth, width, seed).expect("a shape within the coefficient budget")
}

#[test]
fn a_depth_whose_coefficients_exceed_the_budget_is_refused_unallocated() {
    let max = u32::try_from(MAX_COEFFICIENT_BYTES / 8).expect("fits");
    assert!(Shape::new(max, 1, 1).is_some());
    assert!(Shape::new(max + 1, 1, 1).is_none());
    assert!(Shape::new(50_000_000, 1, 1).is_none());
    assert!(Shape::new(i32::MAX.cast_unsigned(), 1, 1).is_none());
}

/// The serialized sketch of `total` values in `counters`.
fn serialized(shape: &Shape, total: i64, counters: &[i64]) -> Vec<u8> {
    let mut out = Vec::new();
    shape.serialize_into(total, Some(counters), &mut out);
    assert_eq!(out.len(), shape.serialized_bytes());
    out
}

/// The hex of `sketch` after counting nothing or the given items.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02X}");
        s
    })
}

#[test]
fn the_size_follows_eps_and_confidence_as_spark() {
    assert_eq!(width(0.5), 4);
    assert_eq!(width(0.2), 10);
    assert_eq!(width(2.0), 1);
    assert_eq!(width(1e-12), 2_147_483_647);
    assert_eq!(width(f64::NAN), 0);
    assert_eq!(width(f64::INFINITY), 0);
    assert_eq!(depth(0.5), 1);
    assert_eq!(depth(0.9), 4);
    assert_eq!(depth(0.99), 7);
    assert_eq!(depth(f64::NAN), 0);
}

#[test]
fn a_shape_past_two_gibibytes_does_not_serialize() {
    assert_eq!(serialized_len(1, 4), Some(60));
    assert_eq!(serialized_len(0, 4), Some(20));
    assert_eq!(serialized_len(1, 2_147_483_647), None);
    assert_eq!(serialized_len(u32::MAX, u32::MAX), None);
}

#[test]
fn one_integer_serializes_as_spark_4_3_0() {
    // `count_min_sketch(c, 0.5d, 0.5d, 1)` over the single value 1.
    let shape = mk_shape(depth(0.5), width(0.5), 1);
    let mut counters = vec![0; shape.cells()];
    shape.add_long(&mut counters, 1);
    assert_eq!(
        hex(&serialized(&shape, 1, &counters)),
        "0000000100000000000000010000000100000004000000005D8D6AB9\
         0000000000000000000000000000000100000000000000000000000000000000"
    );
}

#[test]
fn a_merge_adds_a_sketch_of_the_same_shape_only() {
    let shape = mk_shape(2, 5, 7);
    let mut counters = vec![0; shape.cells()];
    shape.add_bytes(&mut counters, b"abcde");
    shape.add_long(&mut counters, -3);
    let bytes = serialized(&shape, 2, &counters);
    let (mut total, mut into) = (2, counters.clone());
    let sketch = shape.read(&bytes).expect("a sketch of this shape");
    assert!(!sketch.is_empty());
    sketch.add_to(&mut total, &mut into);
    assert_eq!(total, 4);
    assert!(into.iter().zip(&counters).all(|(a, b)| *a == 2 * b));
    for other in [mk_shape(2, 5, 8), mk_shape(1, 10, 7), mk_shape(2, 4, 7)] {
        let foreign = serialized(&other, 1, &vec![0; other.cells()]);
        assert!(shape.read(&foreign).is_none());
    }
    assert!(shape.read(&bytes[..bytes.len() - 1]).is_none());
    assert!(shape.read(&[]).is_none());
}

#[test]
fn only_a_sketch_of_zeros_is_empty() {
    let shape = mk_shape(2, 5, 7);
    let zeros = vec![0; shape.cells()];
    let empty = |total: i64, counters: &[i64]| {
        let bytes = serialized(&shape, total, counters);
        shape.read(&bytes).expect("a sketch").is_empty()
    };
    assert!(empty(0, &zeros));
    assert!(!empty(1, &zeros));
    // A total that wrapped to zero does not hide the counters.
    let mut last = zeros;
    last[9] = 1;
    assert!(!empty(0, &last));
}

#[test]
fn a_shape_with_no_rows_counts_nothing() {
    let shape = mk_shape(0, 4, 1);
    assert!(!shape.has_empty_rows());
    shape.add_long(&mut [], 1);
    shape.add_bytes(&mut [], b"x");
    assert_eq!(serialized(&shape, 2, &[]).len(), 20);
    assert!(mk_shape(1, 0, 1).has_empty_rows());
}

#[test]
fn a_sketch_without_counters_is_the_one_of_zeros_after_what_is_there() {
    let shape = mk_shape(3, 5, 7);
    let mut out = b"ab".to_vec();
    shape.serialize_into(0, None, &mut out);
    assert_eq!(&out[..2], b"ab");
    assert_eq!(out[2..], serialized(&shape, 0, &vec![0; shape.cells()]));
}
