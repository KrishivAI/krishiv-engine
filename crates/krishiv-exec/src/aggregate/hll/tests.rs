// SPDX-License-Identifier: Apache-2.0
//! Tests of the HyperLogLog accumulator.

use arrow_array::Int64Array;
use arrow_array::builder::{Float64Builder, Int32Builder, MapBuilder};

use super::*;
use crate::aggregate::{Accumulator, AggInput, AggregateExpr, AggregateFunction};

fn acc(p: u32) -> Accumulator {
    let e = AggregateExpr {
        function: AggregateFunction::ApproxCountDistinct { p },
        args: vec![0],
        input: AggInput::Raw,
        arg_type: DataType::Int64,
        name: "h".to_owned(),
        mask: None,
        element: None,
        ansi: None,
    };
    let mut a = Accumulator::new(&e, true).unwrap();
    a.resize(1);
    a
}

fn estimate(p: u32, values: &[i64], parts: usize) -> i64 {
    let col = Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    let mut top = acc(p);
    let mut at = 0;
    for chunk in values.chunks(values.len().div_ceil(parts).max(1)) {
        let mut a = acc(p);
        let col = col.slice(at, chunk.len());
        at += chunk.len();
        a.update(
            &vec![0; chunk.len()],
            &[col],
            &krishiv_types::batch::Weights::Const(1),
        )
        .unwrap();
        let states = a.state(&[0]).unwrap();
        top.merge(&[0], &states).unwrap();
    }
    let out = top.evaluate(&[0]).unwrap();
    out.as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap()
        .value(0)
}

/// Register merge is element-wise max, so partitioning never changes
/// the estimate; small cardinalities use linear counting exactly.
#[test]
fn count_distinct_merges_identically_and_within_error() {
    let p = precision_for(0.05).unwrap();
    let values: Vec<i64> = (0..200).collect();
    let one = estimate(p, &values, 1);
    let eight = estimate(p, &values, 8);
    assert_eq!(one, eight);
    assert!((one - 200).abs() <= 10, "{one}");
    // Duplicates do not count twice; empty is 0, never NULL.
    assert_eq!(estimate(p, &[1, 1, 2, 2, 2], 2), 2);
    assert_eq!(estimate(p, &[], 1), 0);
}

/// A reserve allocates the group slots before any group exists; the size
/// counts them, so a reservation shrunk to the reported size keeps them
/// charged (#800 review).
#[test]
fn reserved_group_slots_are_counted() {
    let mut h = HllAcc::new(9);
    let empty = h.size();
    h.reserve(1000);
    assert!(h.size() >= empty + 1000 * std::mem::size_of::<Vec<u8>>());
    // Within the reserved slots only the registers grow; past them, the slots too.
    assert_eq!(h.projected(10), h.size() + 10 * 512);
    let fresh = HllAcc::new(9);
    assert!(fresh.projected(10) >= fresh.size() + 10 * (512 + std::mem::size_of::<Vec<u8>>()));
}

/// A nested value is hashed whole: a map's entry order counts, `-0.0` is
/// `0.0` and a NULL row is skipped (Spark 4.3.0 run).
#[test]
fn nested_values_are_counted() {
    let mut maps = MapBuilder::new(None, Float64Builder::new(), Int32Builder::new());
    for row in [
        Some(vec![(1.0, 1), (2.0, 2)]),
        Some(vec![(2.0, 2), (1.0, 1)]),
        Some(vec![(1.0, 1), (2.0, 2)]),
        Some(vec![(-0.0, 1)]),
        Some(vec![(0.0, 1)]),
        None,
    ] {
        let valid = row.is_some();
        for (k, v) in row.into_iter().flatten() {
            maps.keys().append_value(k);
            maps.values().append_value(v);
        }
        maps.append(valid).unwrap();
    }
    let column: ArrayRef = Arc::new(maps.finish());
    assert!(hll_supported(column.data_type()));
    let e = AggregateExpr {
        function: AggregateFunction::ApproxCountDistinct { p: 9 },
        args: vec![0],
        input: AggInput::Raw,
        arg_type: column.data_type().clone(),
        name: "h".to_owned(),
        mask: None,
        element: None,
        ansi: None,
    };
    let mut a = Accumulator::new(&e, true).unwrap();
    a.resize(1);
    a.update(&[0; 6], &[column], &krishiv_types::batch::Weights::Const(1))
        .unwrap();
    let out = a.evaluate(&[0]).unwrap();
    assert_eq!(
        out.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        3
    );
}
