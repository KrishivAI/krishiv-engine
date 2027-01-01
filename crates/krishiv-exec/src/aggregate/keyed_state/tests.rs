// SPDX-License-Identifier: Apache-2.0
//! Folding an input in any number of batches through stored state rows gives
//! what one batch gives; results line up with the rows asked about.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use krishiv_types::batch::Batch;
use proptest::prelude::*;

use super::*;
use crate::aggregate::{AggregateExpr, AggregateFunction};

fn input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
    ]))
}

type InputRow = (Option<i64>, Option<i64>, f64);

fn input(rows: &[InputRow]) -> Batch {
    let cols: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|r| r.0).collect::<Int64Array>()),
        Arc::new(rows.iter().map(|r| r.1).collect::<Int64Array>()),
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
    ];
    Batch::new(RecordBatch::try_new(input_schema(), cols).unwrap())
}

fn aggregate(group_by: Vec<usize>, output: AggregateOutput) -> Result<KeyedAggregate> {
    let of = |f, arg, name: &str| {
        let ty = input_schema().field(arg).data_type().clone();
        AggregateExpr::new(f, arg, ty, name)
    };
    let ignore_nulls = false;
    KeyedAggregate::new(AggregateSpec {
        input: input_schema(),
        group_by,
        aggregates: vec![
            AggregateExpr::count_star("c"),
            of(AggregateFunction::Sum, 1, "s"),
            of(AggregateFunction::Sum, 2, "fs"),
            of(AggregateFunction::Avg, 1, "a"),
            of(AggregateFunction::Max, 1, "m"),
            of(AggregateFunction::First { ignore_nulls }, 1, "first"),
            of(AggregateFunction::Last { ignore_nulls }, 1, "last"),
        ],
        output,
        ansi: true,
        spill: None,
        require_unit_weights: false,
        moments: Default::default(),
        unsorted_map_keys_from: usize::MAX,
        udafs: None,
    })
}

fn keyed(group_by: Vec<usize>) -> KeyedAggregate {
    aggregate(group_by, AggregateOutput::Final).unwrap()
}

/// The state store of the tests: one state row per group.
type Store = BTreeMap<Option<i64>, RecordBatch>;

fn key(rows: &RecordBatch, i: usize) -> Option<i64> {
    let keys = rows.column(0).as_primitive::<Int64Type>();
    keys.is_valid(i).then(|| keys.value(i))
}

/// Folds one batch into `store`, as a streaming operator does.
fn step(agg: &KeyedAggregate, store: &mut Store, batch: &Batch) {
    let all = &mut |_| true;
    let new = agg.partial(batch, all).unwrap().unwrap();
    // In reverse, so that nothing relies on the stored rows' order.
    let found: Vec<_> = (0..new.num_rows())
        .rev()
        .filter_map(|i| store.get(&key(&new, i)))
        .collect();
    let stored = concat_batches(agg.state_schema(), found).unwrap();
    let merged = agg.merge(&stored, &new, all).unwrap().unwrap();
    assert_eq!(merged.num_rows(), new.num_rows());
    for i in 0..new.num_rows() {
        assert_eq!(key(&merged, i), key(&new, i));
        store.insert(key(&new, i), merged.slice(i, 1));
    }
}

fn finished(agg: &KeyedAggregate, store: &Store) -> RecordBatch {
    let states = concat_batches(agg.state_schema(), store.values()).unwrap();
    agg.finish(&states, &mut |_| true).unwrap().unwrap()
}

fn rows() -> impl Strategy<Value = Vec<InputRow>> {
    let row = (
        proptest::option::of(0_i64..5),
        proptest::option::of(-100_i64..100),
        // Whole numbers: a float sum of them does not depend on the split.
        (-100_i32..100).prop_map(f64::from),
    );
    proptest::collection::vec(row, 0..40)
}

proptest! {
    #[test]
    fn any_split_gives_the_result_of_one_batch(
        rows in rows(),
        cuts in proptest::collection::vec(0_usize..40, 0..4),
    ) {
        let agg = keyed(vec![0]);
        let mut whole = Store::new();
        step(&agg, &mut whole, &input(&rows));

        let mut cuts: Vec<usize> = cuts.into_iter().map(|c| c.min(rows.len())).collect();
        cuts.extend([0, rows.len()]);
        cuts.sort_unstable();
        let mut split = Store::new();
        for w in cuts.windows(2) {
            step(&agg, &mut split, &input(&rows[w[0]..w[1]]));
        }
        prop_assert_eq!(finished(&agg, &split), finished(&agg, &whole));
    }
}

/// A float sum is the stored sum plus the new batch's own sum, as Spark's
/// restore, merge and save of a streaming aggregation: not one running sum
/// over all rows, and not a compensated one.
#[test]
fn a_float_sum_adds_the_batch_sum_to_the_stored_one() {
    let agg = keyed(vec![0]);
    let mut store = Store::new();
    step(&agg, &mut store, &input(&[(Some(1), None, 0.1)]));
    let batch = [(Some(1), None, 0.2), (Some(1), None, 0.3)];
    step(&agg, &mut store, &input(&batch));
    let out = finished(&agg, &store);
    let sum = out.column_by_name("fs").unwrap();
    let sum = sum.as_primitive::<Float64Type>().value(0);
    assert_eq!(sum.to_bits(), (0.1 + (0.2 + 0.3_f64)).to_bits());
    assert_ne!(sum.to_bits(), ((0.1 + 0.2) + 0.3_f64).to_bits());
}

#[test]
fn a_global_aggregate_has_its_group_without_input() {
    let agg = keyed(vec![]);
    let all = &mut |_| true;
    let new = agg.partial(&input(&[]), all).unwrap().unwrap();
    assert_eq!(new.num_rows(), 1);
    let none = RecordBatch::new_empty(Arc::clone(agg.state_schema()));
    let state = agg.merge(&none, &new, all).unwrap().unwrap();
    let out = agg.finish(&state, all).unwrap().unwrap();
    assert_eq!(out.num_rows(), 1);
    assert_eq!(out.column(0).as_primitive::<Int64Type>().value(0), 0);
    assert!(out.column(1).is_null(0));

    let more = agg.partial(&input(&[(None, Some(7), 0.0)]), all);
    let state = agg.merge(&state, &more.unwrap().unwrap(), all);
    let out = agg.finish(&state.unwrap().unwrap(), all).unwrap().unwrap();
    assert_eq!(out.column(0).as_primitive::<Int64Type>().value(0), 1);
    assert_eq!(out.column(1).as_primitive::<Int64Type>().value(0), 7);
    // `first` keeps the first row, not the empty state before it.
    assert_eq!(out.column(5).as_primitive::<Int64Type>().value(0), 7);
}

/// Every request can be the one refused, and a refusal is `None`.
#[test]
fn a_refused_reservation_stops_the_step() {
    let agg = keyed(vec![0]);
    let batch = input(&[(Some(1), Some(2), 0.5), (None, None, 1.5)]);
    let state = agg.partial(&batch, &mut |_| true).unwrap().unwrap();
    type Step<'a> = Box<dyn Fn(Reserve<'_>) -> Result<Option<RecordBatch>> + 'a>;
    let steps: [(usize, Step<'_>); 3] = [
        (2, Box::new(|r| agg.partial(&batch, r))),
        (3, Box::new(|r| agg.merge(&state, &state, r))),
        (2, Box::new(|r| agg.finish(&state, r))),
    ];
    for (requests, step) in steps {
        for refused in 0..=requests {
            let mut asked = 0;
            let out = step(&mut |bytes| {
                assert!(bytes > 0);
                asked += 1;
                asked <= refused
            });
            assert_eq!(out.unwrap().is_some(), refused == requests);
        }
    }
}

#[test]
fn partial_output_is_refused() {
    let e = aggregate(vec![0], AggregateOutput::Partial).unwrap_err();
    assert!(e.to_string().contains("final values"), "{e}");
}

fn states_of(groups: &KeyedGroups) -> RecordBatch {
    groups.states(0..groups.len()).unwrap()
}

proptest! {
    /// Any number of batches in one table give the states of their rows in
    /// one batch, in the same order.
    #[test]
    fn groups_over_batches_are_those_of_one(rows in rows(), size in 1_usize..12) {
        let all = &mut |_| true;
        let agg = keyed(vec![0]);
        let mut groups = agg.groups().unwrap();
        for part in rows.chunks(size) {
            prop_assert!(groups.add(&input(part), all).unwrap());
        }
        let whole = agg.partial(&input(&rows), all).unwrap().unwrap();
        prop_assert_eq!(groups.len(), whole.num_rows());
        prop_assert_eq!(states_of(&groups), whole);
    }

    /// Combined state rows, several of a group, finish as the rows they came
    /// from do.
    #[test]
    fn combined_states_are_those_of_their_rows(rows in rows(), size in 1_usize..12) {
        let all = &mut |_| true;
        let agg = keyed(vec![0]);
        let parts: Vec<_> = rows
            .chunks(size)
            .map(|part| agg.partial(&input(part), all).unwrap().unwrap())
            .collect();
        let states = concat_batches(agg.state_schema(), &parts).unwrap();
        let combined = agg.combine(&states, all).unwrap().unwrap();
        let whole = agg.partial(&input(&rows), all).unwrap().unwrap();
        prop_assert_eq!(
            agg.finish(&combined, all).unwrap().unwrap(),
            agg.finish(&whole, all).unwrap().unwrap()
        );
        prop_assert_eq!(combined.column(0), whole.column(0));
    }
}

#[test]
fn a_refused_batch_leaves_the_groups_as_they_were() {
    let agg = keyed(vec![0]);
    let mut groups = agg.groups().unwrap();
    assert!(groups.is_empty());
    let first = input(&[(Some(1), Some(2), 1.0), (Some(2), None, 2.0)]);
    assert!(groups.add(&first, &mut |_| true).unwrap());
    let before = states_of(&groups);
    let second = input(&[(Some(3), Some(4), 1.0), (Some(1), Some(1), 1.0)]);
    assert!(!groups.add(&second, &mut |_| false).unwrap());
    assert_eq!(states_of(&groups), before);
    assert!(groups.add(&second, &mut |_| true).unwrap());
    assert_eq!(groups.len(), 3);
    // Any range of them, and none past the end.
    assert_eq!(groups.states(1..2).unwrap(), states_of(&groups).slice(1, 1));
    assert!(groups.states(2..4).is_err());
}

#[test]
fn global_groups_are_empty_until_a_row_comes() {
    let all = &mut |_| true;
    let agg = keyed(vec![]);
    let mut groups = agg.groups().unwrap();
    assert!(groups.add(&input(&[]), all).unwrap());
    assert!(groups.is_empty());
    assert_eq!(groups.len(), 0);
    assert!(groups.add(&input(&[(None, Some(1), 0.5)]), all).unwrap());
    assert_eq!(groups.len(), 1);
    // The merging side has its group even from no state row.
    let none = RecordBatch::new_empty(Arc::clone(agg.state_schema()));
    let combined = agg.combine(&none, all).unwrap().unwrap();
    assert_eq!(combined, agg.partial(&input(&[]), all).unwrap().unwrap());
}

#[test]
fn state_rows_of_another_shape_are_refused() {
    let all = &mut |_| true;
    let agg = keyed(vec![0]);
    let state = agg
        .partial(&input(&[(Some(1), Some(2), 0.5)]), all)
        .unwrap()
        .unwrap();
    let most: Vec<usize> = (0..state.num_columns() - 1).collect();
    let narrow = state.project(&most).unwrap();
    for refused in [
        agg.combine(&narrow, all),
        agg.merge(&narrow, &state, all),
        agg.merge(&state, &narrow, all),
        agg.finish(&narrow, all),
    ] {
        let e = refused.unwrap_err().to_string();
        assert!(e.contains("INTERNAL_ERROR"), "{e}");
        assert!(e.contains("columns"), "{e}");
    }
}

/// What `cut` tells before the rows are built covers what they take, for
/// each way a state is kept.
#[test]
fn the_bytes_of_a_cut_cover_its_states() {
    use AggregateFunction as F;
    let (percentages, array) = (vec![0.5], false);
    let long = [
        F::Sum,
        F::Max,
        F::CollectList,
        F::CollectSet,
        F::Mode,
        F::ApproxCountDistinct { p: 9 },
        F::BitmapConstructAgg,
        F::HllSketchAgg { lg_k: 12 },
        F::ThetaSketchAgg { lg_nom: 12 },
        F::CountMinSketch {
            depth: 2,
            width: 3_000,
            seed: 1,
        },
        F::ApproxTopK { k: 5, max: 1_000 },
    ];
    let double = [
        F::PercentileApprox {
            percentages,
            array,
            accuracy: 10_000,
        },
        F::HistogramNumeric { nb: 50 },
    ];
    let text = [
        F::Max,
        F::First {
            ignore_nulls: false,
        },
        F::CollectList,
    ];
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("t", DataType::Utf8View, true),
    ]));
    // One group has most of the rows.
    let keys = (0..4_000_i64).map(|i| if i % 10 == 0 { i / 10 % 7 } else { 7 });
    let texts = (0..4_000).map(|i| format!("{i}").repeat(40));
    let text_keys = (0..4_000).map(|i| "key".repeat(100 * (i % 50)));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(keys)),
        Arc::new(Int64Array::from_iter_values(0..4_000)),
        Arc::new(Float64Array::from_iter_values(
            (0..4_000_i32).map(f64::from),
        )),
        Arc::new(arrow_array::StringViewArray::from_iter_values(texts)),
        Arc::new(arrow_array::StringViewArray::from_iter_values(text_keys)),
    ];
    let batch = Batch::new(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap());
    let all = (long.into_iter().map(|f| (f, 1)))
        .chain(double.into_iter().map(|f| (f, 2)))
        .chain(text.into_iter().map(|f| (f, 3)));
    let mut wrong = Vec::new();
    for (function, arg) in all {
        for group_by in [vec![], vec![0], vec![0, 4]] {
            let what = format!("{function:?} by {group_by:?}");
            let long_keys = group_by.contains(&4);
            let ty = schema.field(arg).data_type().clone();
            let agg = KeyedAggregate::new(AggregateSpec {
                input: Arc::clone(&schema),
                group_by,
                aggregates: vec![AggregateExpr::new(function.clone(), arg, ty, "a")],
                output: AggregateOutput::Final,
                ansi: false,
                spill: None,
                require_unit_weights: false,
                moments: Default::default(),
                unsorted_map_keys_from: usize::MAX,
                udafs: None,
            })
            .unwrap();
            let mut groups = agg.groups().unwrap();
            assert!(groups.add(&batch, &mut |_| true).unwrap(), "{what}");
            let held = groups.memory_size();
            // A text leaves as part of a batch's step; what every other state takes is in the room without one.
            let step = if arg == 3 || long_keys { usize::MAX } else { 0 };
            let room = groups.room(step).with(held);
            let singles = (0..groups.len()).map(|g| g..g + 1);
            for range in singles.chain([0..groups.len()]) {
                let (rows, bytes) = groups.cut(range.clone()).unwrap();
                let states = groups.states(range.clone()).unwrap();
                assert_eq!(states.num_rows(), rows, "{what} {range:?}");
                let built = states.get_array_memory_size();
                if built > bytes {
                    wrong.push(format!("{what} {range:?}: built {built} > {bytes}"));
                }
                // But for the few bytes every row takes, one group always fits into the room.
                if rows == 1 && held + bytes > room + 4_096 {
                    wrong.push(format!("{what} {range:?}: {held} + {bytes} > room {room}"));
                }
            }
            assert!(groups.cut(0..groups.len() + 1).is_err(), "{what}");
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
