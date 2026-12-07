// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Float64Array, Int32Array, Int64Array,
};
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
    // A never-merged accumulator is not reachable from a query (the final stage always merges and cuts), so
    // this pins only the accumulator: its result is not cut to 2^lgNomEntries.
    assert!(c.num_retained() > 16, "{}", c.num_retained());
}

#[test]
fn a_never_merged_sketch_keeps_its_estimation_mode_entries() {
    // Spark 4.3.0: tuple_sketch_agg_double(id, 1.0D, 5) over range(100) keeps 51 entries (more than 2^5).
    let mut acc = sketch_acc(5);
    let ks: Vec<i64> = (0..100).collect();
    acc.update(&[0; 100], &[&keys(&ks), &doubles(&[1.0; 100])], |_| true)
        .unwrap();
    let out = acc.evaluate(&[0]).unwrap();
    let bytes = out
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap()
        .value(0);
    let c = tuple::from_bytes::<f64>(bytes, "t").unwrap();
    // Spark keeps 51 entries at theta 0.3564956426418521 (the library's rebuild threshold decides both).
    assert_eq!(c.num_retained(), 51);
    assert!(
        (c.theta() - 0.356_495_642_641_852_1).abs() < 1e-15,
        "{}",
        c.theta()
    );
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

/// Array keys hash their elements' little-endian words, from a sliced column's own offsets; a NULL element is 0 and
/// a NULL or empty array adds nothing.
#[test]
fn array_keys_hash_their_words_from_a_sliced_column() {
    use arrow_array::ListArray;
    use arrow_array::types::{Int32Type, Int64Type};

    let ints: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(9), Some(9)]),
        Some(vec![Some(1), None]),
        Some(vec![]),
        None,
    ]));
    let longs: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(9)]),
        Some(vec![Some(2)]),
        Some(vec![]),
        None,
    ]));
    for (list, key) in [
        (ints, vec![1, 0, 0, 0, 0, 0, 0, 0]),
        (longs, vec![2, 0, 0, 0, 0, 0, 0, 0]),
    ] {
        // The estimate and the summary total of the one key, however often the aggregate saw rows.
        let mut acc = sketch_acc(12);
        let list = list.slice(1, 3);
        acc.update(&[0; 3], &[&list, &doubles(&[1.5; 3])], |i| list.is_valid(i))
            .unwrap();
        let mut expected = tuple::new_sketch::<f64>(12, Mode::Sum, "t").unwrap();
        tuple::update_bytes(&mut expected, &key, 1.5);
        let out = acc.evaluate(&[0]).unwrap();
        let out = out.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        assert_eq!(out.value(0), tuple::to_bytes(&tuple::compact(&expected)));
    }
}
