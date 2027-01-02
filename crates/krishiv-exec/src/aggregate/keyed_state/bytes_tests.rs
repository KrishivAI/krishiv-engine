// SPDX-License-Identifier: Apache-2.0
//! What `cut` tells before the state rows are built covers what they take, for each way a state is kept and for groups
//! of very different sizes.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float32Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, Int64Array, ListArray, RecordBatch,
    StringViewArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use krishiv_types::DataType as SparkType;
use krishiv_types::batch::Batch;
use krishiv_udf_sdk::{
    AggregateProperties, AggregateUdf, ArgField, GroupsAccumulator, InvokeContext, ReturnField,
    Signature, StateField, UdfArg, UdfError, UdfInputType, UdfLibrary,
};

use super::*;
use crate::aggregate::{AggInput, AggregateExpr, AggregateFunction as F, UdafCall, UdafEnv};

/// A batch of `columns`, named by their position.
fn batch_of(columns: Vec<ArrayRef>) -> Batch {
    let fields = (columns.iter().enumerate())
        .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
        .collect::<Vec<_>>();
    Batch::new(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap())
}

fn call(batch: &Batch, function: F, arg: usize) -> AggregateExpr {
    let ty = batch.data().column(arg).data_type().clone();
    AggregateExpr::new(function, arg, ty, "a")
}

/// `max_by` or `min_by` of column `value` by column `key`.
fn by(batch: &Batch, function: F, value: usize, key: usize) -> AggregateExpr {
    let ty = |c: usize| batch.data().column(c).data_type().clone();
    AggregateExpr::by(function, (value, key), (ty(value), ty(key)), "a")
}

fn spec_of(
    batch: &Batch,
    aggregate: AggregateExpr,
    group_by: Vec<usize>,
    udafs: Option<UdafEnv>,
) -> AggregateSpec {
    AggregateSpec {
        input: batch.data().schema(),
        group_by,
        aggregates: vec![aggregate],
        output: AggregateOutput::Final,
        ansi: false,
        spill: None,
        require_unit_weights: false,
        moments: Default::default(),
        unsorted_map_keys_from: usize::MAX,
        udafs,
    }
}

/// Builds the states of each group of `batch` and of all groups together, and tells where they take more than `cut`
/// says. With `step`, also where a group does not fit into the room that is held for it.
fn exceeded(
    batch: &Batch,
    aggregate: AggregateExpr,
    group_by: Vec<usize>,
    step: Option<usize>,
    udafs: Option<UdafEnv>,
) -> Vec<String> {
    let what = format!(
        "{:?} by {group_by:?} of {} rows",
        aggregate.function,
        batch.data().num_rows()
    );
    let agg = KeyedAggregate::new(spec_of(batch, aggregate, group_by, udafs)).unwrap();
    let mut groups = agg.groups().unwrap();
    assert!(groups.add(batch, &mut |_| true).unwrap(), "{what}");
    let held = groups.memory_size();
    let mut wrong = Vec::new();
    let singles = (0..groups.len()).map(|g| g..g + 1);
    for range in singles.chain(std::iter::once(0..groups.len())) {
        let (rows, bytes) = groups.cut(range.clone()).unwrap();
        let states = groups.states(range.clone()).unwrap();
        assert_eq!(states.num_rows(), rows, "{what} {range:?}");
        let built = states.get_array_memory_size();
        if built > bytes {
            wrong.push(format!("{what} {range:?}: built {built} > {bytes}"));
        }
        // But for the few bytes every row takes, one group always fits into the room.
        if let Some(room) = step.map(|step| groups.room(step).with(held))
            && rows == 1
            && held + bytes > room + 4_096
        {
            wrong.push(format!("{what} {range:?}: {held} + {bytes} > room {room}"));
        }
    }
    assert!(groups.cut(0..groups.len() + 1).is_err(), "{what}");
    wrong
}

/// The aggregates, each with the column it reads: 1 integers, 2 doubles, 3 texts.
fn functions() -> Vec<(F, usize)> {
    let (percentages, array) = (vec![0.5], false);
    let ignore_nulls = false;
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
        F::Percentile {
            percentages: percentages.clone(),
            array,
            reverse: false,
        },
        F::PercentileApprox {
            percentages,
            array,
            accuracy: 10_000,
        },
        F::HistogramNumeric { nb: 50 },
    ];
    let text = [
        F::Max,
        F::First { ignore_nulls },
        F::CollectList,
        F::CollectSet,
        F::Mode,
    ];
    (long.into_iter().map(|f| (f, 1)))
        .chain(double.into_iter().map(|f| (f, 2)))
        .chain(text.into_iter().map(|f| (f, 3)))
        .collect()
}

/// `rows` rows: the key `key` gives, an integer, a double, a text and a text key.
fn rows(rows: i32, key: impl Fn(i64) -> i64) -> Batch {
    let n = i64::from(rows);
    let texts = (0..n).map(|i| format!("{i}").repeat(40));
    let text_keys = (0..rows).map(|i| "key".repeat(100 * usize::try_from(i % 50).unwrap()));
    batch_of(vec![
        Arc::new(Int64Array::from_iter_values((0..n).map(key))),
        Arc::new(Int64Array::from_iter_values(0..n)),
        Arc::new(Float64Array::from_iter_values((0..rows).map(f64::from))),
        Arc::new(StringViewArray::from_iter_values(texts)),
        Arc::new(StringViewArray::from_iter_values(text_keys)),
    ])
}

#[test]
fn the_bytes_of_a_cut_cover_its_states() {
    let batches = [
        // One group has most of the rows, beside a few and beside many others.
        rows(4_000, |i| if i % 10 == 0 { i / 10 % 7 } else { 7 }),
        rows(3_000, |i| if i % 10 == 0 { i } else { -1 }),
        // One group with one value.
        rows(1, |i| i),
    ];
    let mut wrong = Vec::new();
    for batch in &batches {
        for (function, arg) in functions() {
            for group_by in [vec![], vec![0], vec![0, 4]] {
                // A text leaves as part of a batch's step; what every other state takes is in the room without one.
                let text = arg == 3 || group_by.contains(&4);
                let step = if text { usize::MAX } else { 0 };
                let aggregate = call(batch, function.clone(), arg);
                wrong.extend(exceeded(batch, aggregate, group_by, Some(step), None));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// One group's vectors are large, those of the others short.
#[test]
fn the_bytes_of_a_cut_cover_a_large_vector() {
    let keys: Vec<i64> = (0..60).map(|i| if i % 20 == 0 { -1 } else { i }).collect();
    let vectors = keys.iter().map(|&k| {
        let dimensions = if k == -1 { 20_000 } else { 3 };
        Some(vec![Some(1.0_f32); dimensions])
    });
    let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(vectors);
    let batch = batch_of(vec![
        Arc::new(Int64Array::from(keys)),
        Arc::new(vectors) as ArrayRef,
    ]);
    let mut wrong = Vec::new();
    for function in [F::VectorSum, F::VectorAvg] {
        let aggregate = call(&batch, function, 1);
        wrong.extend(exceeded(&batch, aggregate, vec![0], Some(0), None));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Keys whose arrays take far more than their encoded bytes: a list of empty texts, and structs of several texts.
#[test]
fn the_bytes_of_a_cut_cover_nested_keys() {
    const ELEMENTS: usize = 10_000;
    let lengths = [ELEMENTS, 0, 1, 3];
    let texts = Arc::new(StringViewArray::from(vec![""; ELEMENTS + 4])) as ArrayRef;
    let offsets = OffsetBuffer::from_lengths(lengths);
    let item = |t: &ArrayRef| Arc::new(Field::new("element", t.data_type().clone(), true));
    let list = ListArray::new(item(&texts), offsets.clone(), Arc::clone(&texts), None);

    let pair = |t: &ArrayRef| -> ArrayRef {
        let fields: Fields = (0..8)
            .map(|i| Field::new(format!("f{i}"), t.data_type().clone(), true))
            .collect();
        Arc::new(StructArray::new(fields, vec![Arc::clone(t); 8], None))
    };
    let wide = pair(&texts);
    let list_of_structs = ListArray::new(item(&wide), offsets.clone(), wide, None);
    let inner = Arc::new(ListArray::new(
        item(&texts),
        OffsetBuffer::from_lengths(vec![1; ELEMENTS + 4]),
        Arc::clone(&texts),
        None,
    )) as ArrayRef;
    let list_of_lists = ListArray::new(item(&inner), offsets, inner, None);
    let long = Arc::new(StringViewArray::from_iter_values(
        (0..4).map(|i| "text".repeat(5 * i)),
    )) as ArrayRef;

    let batch = batch_of(vec![
        Arc::new(Int64Array::from_iter_values(0..4)),
        Arc::new(list),
        pair(&long),
        Arc::new(list_of_structs),
        Arc::new(list_of_lists),
    ]);
    let mut wrong = Vec::new();
    for key in 1..5 {
        let aggregate = call(&batch, F::Sum, 0);
        wrong.extend(exceeded(&batch, aggregate, vec![key], None, None));
    }
    // One short key alone.
    let one = Batch::new(batch.data().slice(2, 1));
    for key in 1..5 {
        let aggregate = call(&one, F::Sum, 0);
        wrong.extend(exceeded(&one, aggregate, vec![key], None, None));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A long text beside a short array of wide structs: the bytes of the text are not taken for elements of the array.
#[test]
fn a_long_text_does_not_count_as_elements_of_a_list_beside_it() {
    let words = Arc::new(StringViewArray::from(vec!["", "a", "b"])) as ArrayRef;
    let fields: Fields = (0..32)
        .map(|i| Field::new(format!("f{i}"), DataType::Utf8View, true))
        .collect();
    let wide = Arc::new(StructArray::new(fields, vec![Arc::clone(&words); 32], None)) as ArrayRef;
    let item = Arc::new(Field::new("element", wide.data_type().clone(), true));
    let lists = ListArray::new(item, OffsetBuffer::from_lengths([0, 3]), wide, None);
    let item = Arc::new(Field::new("element", lists.data_type().clone(), true));
    let inner = Arc::new(lists.clone());
    let nested = ListArray::new(item, OffsetBuffer::from_lengths([2, 0]), inner, None);
    for lists in [lists, nested] {
        let what = lists.data_type().clone();
        let texts = StringViewArray::from_iter_values(["x".repeat(1 << 20), "y".to_owned()]);
        let batch = batch_of(vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(texts),
            Arc::new(lists),
        ]);
        let aggregate = call(&batch, F::Sum, 0);
        let wrong = exceeded(&batch, aggregate.clone(), vec![1, 2], None, None);
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));

        let agg = KeyedAggregate::new(spec_of(&batch, aggregate, vec![1, 2], None)).unwrap();
        let mut groups = agg.groups().unwrap();
        assert!(groups.add(&batch, &mut |_| true).unwrap());
        let (rows, bytes) = groups.cut(0..1).unwrap();
        assert_eq!(rows, 1);
        assert!(groups.memory_size() + bytes < 64 << 20, "{bytes} of {what}");
    }
}

/// A list is decoded from a copy of its encoded elements, and a list in a list from one more.
#[test]
fn the_bytes_of_a_cut_cover_the_copies_a_list_is_decoded_from() {
    const LONG: usize = 1 << 20;
    let long = Arc::new(BinaryArray::from_iter_values([vec![1_u8; LONG]])) as ArrayRef;
    let list = |values: ArrayRef| {
        let item = Arc::new(Field::new("element", values.data_type().clone(), true));
        Arc::new(ListArray::new(
            item,
            OffsetBuffer::from_lengths([1]),
            values,
            None,
        )) as ArrayRef
    };
    let once = list(long);
    for (key, copies) in [(Arc::clone(&once), 2), (list(once), 3)] {
        let batch = batch_of(vec![Arc::new(Int64Array::from(vec![1])), key]);
        let aggregate = call(&batch, F::Sum, 0);
        let agg = KeyedAggregate::new(spec_of(&batch, aggregate, vec![1], None)).unwrap();
        let mut groups = agg.groups().unwrap();
        assert!(groups.add(&batch, &mut |_| true).unwrap());
        let (_, bytes) = groups.cut(0..1).unwrap();
        assert!(bytes > copies * LONG, "{bytes} of {copies} copies");
        assert!(bytes < (copies + 1) * LONG, "{bytes} of {copies} copies");
    }
}

/// Groups without a vector hold nothing, and each takes the width of one in the column.
#[test]
fn the_bytes_of_a_cut_cover_null_vectors() {
    const GROUPS: usize = 1_000;
    let element = Arc::new(Field::new("element", DataType::Float32, true));
    let vector = DataType::FixedSizeList(element, 1_536);
    let of = |ty: &DataType, rows: usize| {
        batch_of(vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            arrow_array::new_null_array(ty, rows),
        ])
    };
    let fields: Fields = (0..64)
        .map(|i| Field::new(format!("f{i}"), DataType::Utf8View, true))
        .collect();
    let wide = DataType::Struct(fields);
    let ignore_nulls = false;
    let picks = [
        F::First { ignore_nulls },
        F::Last { ignore_nulls },
        F::AnyValue { ignore_nulls },
    ];
    let mut wrong = Vec::new();
    for rows in [GROUPS, 1] {
        for group_by in [vec![], vec![0]] {
            for (ty, functions) in [
                (&vector, picks.to_vec()),
                (&wide, [&picks[..], &[F::Max]].concat()),
            ] {
                let batch = of(ty, rows);
                for function in functions {
                    let aggregate = call(&batch, function, 1);
                    let group_by = group_by.clone();
                    wrong.extend(exceeded(&batch, aggregate, group_by, Some(0), None));
                }
                for function in [F::MaxBy, F::MinBy] {
                    let aggregate = by(&batch, function, 1, 0);
                    let group_by = group_by.clone();
                    wrong.extend(exceeded(&batch, aggregate, group_by, Some(0), None));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A boolean takes two bits, its value and its validity, also in a NULL vector of them.
#[test]
fn the_bytes_of_a_cut_count_booleans_in_bits() {
    let element = Arc::new(Field::new("element", DataType::Boolean, true));
    let vector = DataType::FixedSizeList(element, 2 << 20);
    let batch = batch_of(vec![arrow_array::new_null_array(&vector, 1)]);
    let ignore_nulls = false;
    let aggregate = call(&batch, F::First { ignore_nulls }, 0);
    let agg = KeyedAggregate::new(spec_of(&batch, aggregate, vec![], None)).unwrap();
    let mut groups = agg.groups().unwrap();
    assert!(groups.add(&batch, &mut |_| true).unwrap());
    let (_, bytes) = groups.cut(0..1).unwrap();
    assert!((512 << 10..4 << 20).contains(&bytes), "{bytes}");
}

/// `keep(x)`: a state of eight bytes for every row of its group.
#[derive(Debug)]
struct Keep(Signature);

impl AggregateUdf for Keep {
    fn name(&self) -> &str {
        "keep"
    }
    fn version(&self) -> u32 {
        1
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: SparkType::Long,
            nullable: false,
        })
    }
    fn state_fields(&self, _: &[ArgField]) -> Result<Vec<StateField>, UdfError> {
        Ok(vec![StateField {
            name: "rows".to_owned(),
            data_type: SparkType::Binary,
            nullable: false,
        }])
    }
    fn properties(&self) -> AggregateProperties {
        AggregateProperties::DEFAULT
    }
    fn accumulator(
        &self,
        _: &[ArgField],
        _: &InvokeContext,
    ) -> Result<Box<dyn GroupsAccumulator>, UdfError> {
        Ok(Box::new(Kept::default()))
    }
}

#[derive(Debug, Default)]
struct Kept(Vec<Vec<u8>>);

impl GroupsAccumulator for Kept {
    fn resize(&mut self, groups: usize) {
        self.0.resize(groups, Vec::new());
    }
    fn update(&mut self, _: &[UdfArg<'_>], groups: &[u32]) -> Result<(), UdfError> {
        for &g in groups {
            self.0[g as usize].extend([1; 8]);
        }
        Ok(())
    }
    fn merge(&mut self, states: &[ArrayRef], groups: &[u32]) -> Result<(), UdfError> {
        let states = states[0].as_binary::<i32>();
        for (i, &g) in groups.iter().enumerate() {
            self.0[g as usize].extend(states.value(i));
        }
        Ok(())
    }
    fn state(&self, groups: &[u32]) -> Result<Vec<ArrayRef>, UdfError> {
        let rows = groups.iter().map(|&g| &self.0[g as usize]);
        Ok(vec![Arc::new(BinaryArray::from_iter_values(rows))])
    }
    fn evaluate(&self, groups: &[u32]) -> Result<ArrayRef, UdfError> {
        let rows = groups.iter().map(|&g| self.0[g as usize].len() as i64);
        Ok(Arc::new(Int64Array::from_iter_values(rows)))
    }
    fn size(&self) -> usize {
        self.0.iter().map(Vec::capacity).sum()
    }
}

/// An aggregate UDF tells the bytes of all its groups only; one of them may have nearly all of these.
#[test]
fn the_bytes_of_a_cut_cover_the_largest_group_of_a_udf() {
    let library = UdfLibrary::new();
    let signature = Signature::Exact(vec![UdfInputType::Exact(SparkType::Long)]);
    library
        .register_aggregate(Arc::new(Keep(signature)))
        .unwrap();
    let env = UdafEnv {
        library: Arc::new(library),
        time_zone: None,
    };
    let keep = UdafCall {
        name: "keep".to_owned(),
        version: 1,
        args: vec![Field::new("arg0", DataType::Int64, true)],
        arg_types: vec![SparkType::Long],
        result: SparkType::Long,
        nullable: false,
        state: vec![Field::new("rows", DataType::Binary, false)],
    };
    let aggregate = AggregateExpr {
        function: F::Udf(Box::new(keep)),
        args: vec![1],
        input: AggInput::Raw,
        mask: None,
        arg_type: DataType::Int64,
        name: "a".to_owned(),
        element: None,
    };
    let batch = rows(20_000, |i| if i % 50 == 0 { i } else { -1 });
    let wrong = exceeded(&batch, aggregate, vec![0], Some(0), Some(env));
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
