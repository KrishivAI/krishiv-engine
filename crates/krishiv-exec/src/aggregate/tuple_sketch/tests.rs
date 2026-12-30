// SPDX-License-Identifier: Apache-2.0
//! Tests of the tuple sketch accumulator.

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, BinaryViewArray, Float64Array, Int32Array, Int64Array};
use krishiv_functions::sketch::tuple::{self, Mode};

use super::*;

fn keys(v: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}

fn doubles(v: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(v.to_vec()))
}

fn estimate(a: &ArrayRef, row: usize) -> f64 {
    let v = a.as_any().downcast_ref::<BinaryViewArray>().expect("view");
    tuple::estimate(&tuple::from_bytes::<f64>(v.value(row), "t").expect("sketch"))
}

/// The `Mode::Sum` total of every retained summary of a row's sketch.
fn summary_sum(a: &ArrayRef, row: usize) -> f64 {
    let v = a.as_any().downcast_ref::<BinaryViewArray>().expect("view");
    tuple::summary_double(
        &tuple::from_bytes::<f64>(v.value(row), "t").expect("sketch"),
        Mode::Sum,
    )
}

fn state_of(acc: &TupleSketchAcc) -> BinaryArray {
    acc.state(&[0])
        .unwrap()
        .remove(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap()
        .clone()
}

fn sketch_acc(lg: u8) -> TupleSketchAcc {
    let mut acc = TupleSketchAcc::new(TupleSketchOp::Sketch, false, lg, Mode::Sum).unwrap();
    acc.resize(1);
    acc
}

#[test]
fn a_sketch_counts_distinct_keys_per_group_and_skips_filtered_rows() {
    let mut acc = TupleSketchAcc::new(TupleSketchOp::Sketch, false, 12, Mode::Sum).unwrap();
    acc.resize(2);
    let k = keys(&[1, 1, 2, 3, 4]);
    let v = doubles(&[1.0; 5]);
    acc.update(&[0, 0, 0, 1, 1], &[&k, &v], |i| i != 4).unwrap();
    let out = acc.evaluate(&[0, 1]).unwrap();
    assert_eq!(estimate(&out, 0), 2.0);
    assert_eq!(estimate(&out, 1), 1.0);
    assert!(!acc.takes_sketches());
    assert!(acc.size() > 0);
    assert!(acc.state_bound(0) > 0);
    assert!(acc.projected(4, 100, true, 1000, 10) >= acc.projected(0, 1, false, 0, 0));
    acc.reserve(3);
}

#[test]
fn integer_summaries_work_too() {
    let mut acc = TupleSketchAcc::new(TupleSketchOp::Sketch, true, 12, Mode::Sum).unwrap();
    acc.resize(1);
    let k = keys(&[1, 2, 2]);
    let v: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    acc.update(&[0; 3], &[&k, &v], |_| true).unwrap();
    let out = acc.evaluate(&[0]).unwrap();
    let bytes = out
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap()
        .value(0);
    let c = tuple::from_bytes::<i32>(bytes, "t").unwrap();
    assert_eq!(tuple::estimate(&c), 2.0);
    assert_eq!(tuple::summary_integer(&c, Mode::Sum), 6);
}

#[test]
fn partials_merge_and_the_union_and_intersection_aggregates_read_sketches() {
    let mut a = sketch_acc(12);
    let mut b = sketch_acc(12);
    a.update(&[0; 3], &[&keys(&[1, 2, 3]), &doubles(&[1.0; 3])], |_| true)
        .unwrap();
    b.update(&[0; 3], &[&keys(&[3, 4, 5]), &doubles(&[1.0; 3])], |_| true)
        .unwrap();

    let mut fin = sketch_acc(12);
    fin.merge(&[0], &state_of(&a)).unwrap();
    fin.merge(&[0], &state_of(&b)).unwrap();
    assert_eq!(estimate(&fin.evaluate(&[0]).unwrap(), 0), 5.0);

    let sketches: ArrayRef = Arc::new(BinaryArray::from_iter_values([
        state_of(&a).value(0).to_vec(),
        state_of(&b).value(0).to_vec(),
    ]));
    let mut u = TupleSketchAcc::new(TupleSketchOp::Union, false, 12, Mode::Sum).unwrap();
    assert!(u.takes_sketches());
    u.resize(1);
    u.update(&[0, 0], &[&sketches], |_| true).unwrap();
    assert_eq!(estimate(&u.evaluate(&[0]).unwrap(), 0), 5.0);
    assert_eq!(summary_sum(&u.evaluate(&[0]).unwrap(), 0), 6.0);
    // A union after a merge keeps raw sketches pending and still counts them.
    u.merge(&[0], &state_of(&a)).unwrap();
    assert_eq!(estimate(&u.evaluate(&[0]).unwrap(), 0), 5.0);
    // Merging `a` again adds its three summaries: a merge that dropped it would stay at 6.
    assert_eq!(summary_sum(&u.evaluate(&[0]).unwrap(), 0), 9.0);

    let mut i = TupleSketchAcc::new(TupleSketchOp::Intersection, false, 12, Mode::Sum).unwrap();
    i.resize(1);
    i.update(&[0, 0], &[&sketches], |_| true).unwrap();
    assert_eq!(estimate(&i.evaluate(&[0]).unwrap(), 0), 1.0);
    assert!(!state_of(&i).value(0).is_empty());
}

#[test]
fn an_intersection_that_saw_nothing_is_empty_bytes_and_a_sketch_group_is_not_cut() {
    let mut i = TupleSketchAcc::new(TupleSketchOp::Intersection, false, 12, Mode::Sum).unwrap();
    i.resize(1);
    assert!(state_of(&i).value(0).is_empty());

    let mut acc = sketch_acc(4);
    let ks: Vec<i64> = (0..1000).collect();
    acc.update(&[0; 1000], &[&keys(&ks), &doubles(&[1.0; 1000])], |_| true)
        .unwrap();
    let out = acc.evaluate(&[0]).unwrap();
    let bytes = out
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap()
        .value(0);
    let c = tuple::from_bytes::<f64>(bytes, "t").unwrap();
    // A window's accumulator never merges, so its result is not cut to 2^lgNomEntries.
    assert!(c.num_retained() > 16, "{}", c.num_retained());
}

/// (bytes, entries, estimate, theta) of `tuple_sketch_agg_double(id, 1.0D, lg)` over `range(n)`.
fn measured(lg: u8, n: i64, phases: bool) -> (usize, usize, f64, f64) {
    let mut acc = sketch_acc(lg);
    if phases {
        acc.in_phases();
    }
    let ks: Vec<i64> = (0..n).collect();
    let ones = vec![1.0; ks.len()];
    acc.update(&vec![0; ks.len()], &[&keys(&ks), &doubles(&ones)], |_| true)
        .unwrap();
    let out = acc.evaluate(&[0]).unwrap();
    let view = out.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    let c = tuple::from_bytes::<f64>(view.value(0), "t").unwrap();
    (
        view.value(0).len(),
        c.num_retained(),
        tuple::estimate(&c),
        c.theta(),
    )
}

/// An accumulator that merges nothing keeps every entry, as Spark's `OVER ()` does (the planner refuses that window
/// today). At `lgNomEntries` 4 it keeps the entries of a sketch of 5, the smallest the library builds; Spark's window
/// keeps 23 here.
#[test]
fn a_windows_sketch_keeps_every_entry() {
    for (lg, n, want) in [
        (
            4,
            100,
            (891, 51, 143.059_252_062_826_4, 0.356_495_642_641_852_1),
        ),
        (
            5,
            100,
            (891, 51, 143.059_252_062_826_4, 0.356_495_642_641_852_1),
        ),
        (
            8,
            20_000,
            (7708, 452, 21_884.248_368_916_742, 0.020_654_124_938_647_538),
        ),
    ] {
        assert_eq!(measured(lg, n, false), want, "lgNomEntries {lg}");
    }
}

/// Spark 4.2.0 and 4.2.1 over one partition, and 4.3.0 over several: the final phase merges, which cuts to
/// 2^lgNomEntries.
#[test]
fn an_aggregations_sketch_is_cut_to_the_nominal_size() {
    for (lg, n, want) in [
        (
            4,
            100,
            (296, 16, 134.955_252_633_006_38, 0.118_557_815_926_660_97),
        ),
        (
            5,
            100,
            (568, 32, 130.209_545_982_599_96, 0.245_757_711_222_464_4),
        ),
        (
            8,
            20_000,
            (4376, 256, 22_362.115_921_286_848, 0.011_447_932_785_122_072),
        ),
        (
            12,
            10_000,
            (
                69_656,
                4096,
                9_897.762_845_698_651,
                0.413_830_889_247_869_87,
            ),
        ),
        // No more entries than the nominal size: nothing to cut.
        (5, 32, (560, 32, 32.0, 1.0)),
    ] {
        assert_eq!(measured(lg, n, true), want, "lgNomEntries {lg}");
    }
    // More than the nominal size, and no rebuild yet: the cut makes an exact sketch an estimating one.
    let (bytes, entries, _, theta) = measured(5, 40, true);
    assert_eq!((bytes, entries), (568, 32));
    assert!(theta < 1.0, "{theta}");
    assert_eq!(measured(5, 40, false).1, 40);
}

/// A cut partial state merges to the sketch an uncut one gives.
#[test]
fn a_cut_state_merges_to_the_same_sketch() {
    let result = |phases: bool| {
        let mut fin = sketch_acc(5);
        for part in 0..3_i64 {
            let mut acc = sketch_acc(5);
            if phases {
                acc.in_phases();
            }
            let ks: Vec<i64> = (part * 50..part * 50 + 100).collect();
            acc.update(&[0; 100], &[&keys(&ks), &doubles(&[1.0; 100])], |_| true)
                .unwrap();
            fin.merge(&[0], &state_of(&acc)).unwrap();
        }
        let out = fin.evaluate(&[0]).unwrap();
        (estimate(&out, 0), summary_sum(&out, 0))
    };
    assert_eq!(result(true), result(false));
}

#[test]
fn bad_arguments_and_state_bytes_are_errors() {
    let class = |e: krishiv_common::error::KrishivError, want: &str| {
        assert!(e.to_string().contains(want), "want {want}: {e}");
    };
    class(
        TupleSketchAcc::new(TupleSketchOp::Sketch, false, 3, Mode::Sum).unwrap_err(),
        "SKETCH_INVALID_LG_NOM_ENTRIES",
    );
    let mut acc = sketch_acc(12);
    // Wrong lengths and the wrong number of argument columns.
    class(
        acc.update(&[0], &[&keys(&[1, 2]), &doubles(&[1.0, 2.0])], |_| true)
            .unwrap_err(),
        "INTERNAL_ERROR",
    );
    class(
        acc.update(&[0], &[&keys(&[1])], |_| true).unwrap_err(),
        "INTERNAL_ERROR",
    );
    let junk = BinaryArray::from_iter_values([vec![1u8, 2, 3]]);
    class(
        acc.merge(&[0], &junk).unwrap_err(),
        "TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY",
    );
    // A summary column of a type the aggregate cannot read.
    class(
        acc.update(&[0], &[&keys(&[1]), &keys(&[1])], |_| true)
            .unwrap_err(),
        "INTERNAL_ERROR",
    );
}

#[test]
fn the_decode_scratch_is_the_largest_input_sketch_not_the_batch() {
    let mut acc = TupleSketchAcc::new(TupleSketchOp::Union, false, 12, Mode::Sum).unwrap();
    acc.resize(1);
    // One 64 KiB sketch, then the same sketch repeated: the capped union growth is already at its cap, and the
    // scratch holds one decoded input. The decode charge is what the same call adds over `largest = 0`.
    let one = 64 * 1024;
    let decode = |rows: usize| {
        acc.projected(0, rows, false, rows * one, one)
            - acc.projected(0, rows, false, rows * one, 0)
    };
    assert!(decode(1) > 0);
    assert!(decode(8192) <= decode(1));
}

#[test]
fn spare_vector_capacity_is_not_charged_as_growth() {
    let grow = |spare: bool| {
        let mut acc = Acc::<f64>::new(TupleSketchOp::Union, false, 12, Mode::Sum).unwrap();
        acc.resize(4);
        if spare {
            acc.slots.reserve_exact(64);
            acc.charges.reserve_exact(64);
        } else {
            acc.slots.shrink_to_fit();
            acc.charges.reserve_exact(64);
        }
        acc.projected(1, 0, false, 0, 0) - acc.projected(0, 0, false, 0, 0)
    };
    // Room in both vectors: only the new group's own table is charged. A vector at capacity regrows.
    assert!(grow(false) > grow(true));
}
