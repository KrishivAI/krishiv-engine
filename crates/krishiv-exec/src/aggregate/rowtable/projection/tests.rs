// SPDX-License-Identifier: Apache-2.0
//! The projection of the aggregates that keep their values bounds the table
//! after the batch, with the values spread over several partitions.

use arrow_array::types::{Int8Type, Int64Type};
use arrow_array::{Int64Array, ListArray, RecordBatch, StringArray, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_types::batch::Batch;

use super::*;
use crate::aggregate::{AggregateExpr, AggregateFunction as F, AggregateOutput, AggregateSpec};

fn list(t: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(t, true)))
}

fn core(key: usize, aggregate: AggregateExpr) -> Arc<AggCore> {
    let input = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("t", DataType::Utf8, true),
        Field::new("d", DataType::Utf8View, true),
        Field::new("b", list(DataType::Int8), true),
        Field::new("l", list(DataType::Int64), true),
    ]));
    let spec = AggregateSpec {
        input,
        group_by: vec![key],
        aggregates: vec![aggregate],
        output: AggregateOutput::Final,
        ansi: true,
        spill: None,
        require_unit_weights: false,
        moments: Default::default(),
        unsorted_map_keys_from: usize::MAX,
        udafs: None,
    };
    Arc::new(AggCore::new(spec).unwrap())
}

/// `n` rows from row `at` over `keys` keys: a distinct integer, a string of 0
/// to 49 bytes, a short one of another carrier, the key as one letter and
/// distinct arrays of 12 tiny and 12 big integers.
fn rows(core: &AggCore, at: i64, n: i64, keys: i64) -> Batch {
    let r = || at..at + n;
    let long = |i: i64| format!("{i}{}", "y".repeat(usize::try_from(i % 43).unwrap()));
    let letter = |i: i64| char::from(b'A' + u8::try_from(i * 7_919 % keys % 50).unwrap());
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(r().map(|i| i * 7_919 % keys))),
        Arc::new(Int64Array::from_iter_values(r())),
        Arc::new(StringViewArray::from_iter_values(r().map(long))),
        Arc::new(StringArray::from_iter_values(
            r().map(|i| (i % 90).to_string()),
        )),
        Arc::new(StringViewArray::from_iter_values(
            r().map(|i| letter(i).to_string()),
        )),
        Arc::new(ListArray::from_iter_primitive::<Int8Type, _, _>(r().map(
            |i| Some((0..12).map(move |d| Some((i >> d & 0x7F) as i8))),
        ))),
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            r().map(|i| Some((0..12).map(move |d| Some(i + d)))),
        )),
    ];
    Batch::new(RecordBatch::try_new(Arc::clone(&core.spec.input), cols).unwrap())
}

fn apply(t: &mut RowTable, b: &Batch, states: bool, what: &str) {
    let p = t.prepare(b, states).unwrap();
    let want = t.projected(&p);
    t.apply(&p).unwrap();
    let held = t.memory_size();
    assert!(held <= want, "{what}, states {states}: {held} > {want}");
}

#[test]
fn kept_values_are_projected_by_partition() {
    let types = [
        (1, DataType::Int64),
        (2, DataType::Utf8View),
        (3, DataType::Utf8),
        (5, list(DataType::Int8)),
        (6, list(DataType::Int64)),
    ];
    let mut cases = Vec::new();
    for (col, t) in types {
        for f in [F::CollectList, F::CollectSet, F::Mode, F::ModeMin] {
            cases.push(AggregateExpr::new(f, col, t.clone(), "a"));
        }
    }
    let joined = F::ListAgg {
        delimiter: b",".to_vec(),
        orders: vec![(false, false); 2],
    };
    let keys = vec![DataType::Int64, DataType::Utf8];
    let t = DataType::Utf8View;
    cases.push(AggregateExpr::listagg(joined, 2, t, vec![1, 3], keys, "a"));
    for a in cases {
        let what = format!("{:?} of {}", a.function, a.arg_type);
        let seed = HashSeed::new(Some(3));
        // Many keys in small and large batches, few keys, and keys of one
        // letter (the direct path, whose hashes are one per distinct key).
        let cases = [
            (500, 5_000, 0),
            (4_096, 5_000, 0),
            (1_000, 40, 0),
            (4_096, 40, 4),
        ];
        for (n, keys, key) in cases {
            let core = core(key, a.clone());
            let table = || {
                RowTable::new(&core, &seed, Mode::Grow, true, RADIX_BITS)
                    .unwrap()
                    .with_direct(key == 4)
            };
            let (mut raw, mut merged) = (table(), table());
            for i in 0..if n > 1_000 { 6 } else { 16 } {
                let b = rows(&core, i * n, n, keys);
                assert_eq!(raw.prepare(&b, false).unwrap().local.is_some(), key == 4);
                apply(&mut raw, &b, false, &what);
                // The same rows as a batch of partial states.
                let mut one = table();
                apply(&mut one, &b, false, &what);
                let refs: Vec<u32> = one.ids(0..one.len());
                let parts = refs.chunk_by(|a, b| one.same_part(*a, *b));
                let states: Vec<RecordBatch> =
                    parts.map(|ids| one.state_batch(ids).unwrap()).collect();
                let states =
                    arrow_select::concat::concat_batches(&core.state_schema, &states).unwrap();
                apply(&mut merged, &Batch::new(states), true, &what);
            }
        }
    }
}
