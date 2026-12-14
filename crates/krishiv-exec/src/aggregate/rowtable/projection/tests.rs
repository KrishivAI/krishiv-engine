// SPDX-License-Identifier: Apache-2.0
//! The projection of the aggregates that keep their values bounds the table
//! after the batch, with the values spread over several partitions.

use arrow_array::{Int64Array, RecordBatch, StringArray, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_types::batch::Batch;

use super::*;
use crate::aggregate::{AggregateExpr, AggregateFunction as F, AggregateOutput, AggregateSpec};

fn core(aggregate: AggregateExpr) -> Arc<AggCore> {
    let input = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("t", DataType::Utf8, true),
    ]));
    let spec = AggregateSpec {
        input,
        group_by: vec![0],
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
/// to 49 bytes and a short one of another carrier.
fn rows(core: &AggCore, at: i64, n: i64, keys: i64) -> Batch {
    let r = || at..at + n;
    let long = |i: i64| format!("{i}{}", "y".repeat(usize::try_from(i % 43).unwrap()));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(r().map(|i| i * 7_919 % keys))),
        Arc::new(Int64Array::from_iter_values(r())),
        Arc::new(StringViewArray::from_iter_values(r().map(long))),
        Arc::new(StringArray::from_iter_values(
            r().map(|i| (i % 90).to_string()),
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
        let core = core(a);
        let seed = HashSeed::new(Some(3));
        // The reviewer's batches, then few keys (the batch-local ids).
        for (n, keys) in [(500, 5_000), (4_096, 5_000), (1_000, 40)] {
            let table = || RowTable::new(&core, &seed, Mode::Grow, true, RADIX_BITS).unwrap();
            let (mut raw, mut merged) = (table(), table());
            for i in 0..40 {
                let b = rows(&core, i * n, n, keys);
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
