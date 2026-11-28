// SPDX-License-Identifier: Apache-2.0
//! A1: batches looked up from their key columns give the tables encoding
//! them first would, and the encode switch picks the path.

use arrow_array::{Int64Array, StringArray};
use arrow_schema::{DataType, Field, Schema};

use super::*;
use crate::aggregate::{AggregateExpr, AggregateSpec};

fn core() -> Arc<AggCore> {
    let s = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let spec = AggregateSpec {
        input: Arc::clone(&s),
        group_by: vec![0],
        aggregates: vec![AggregateExpr::count_star("c")],
        output: AggregateOutput::Final,
        ansi: true,
        spill: None,
        require_unit_weights: false,
        legacy_statistical: false,
        udafs: None,
    };
    Arc::new(AggCore::new(spec).unwrap())
}

/// Keys `i % distinct`, of several lengths (0, 5, 12, 13 and 200 bytes),
/// every seventh a NULL.
fn keys(core: &AggCore, from: usize, n: usize, distinct: usize) -> Batch {
    let k: Vec<Option<String>> = (from..from + n)
        .map(|i| {
            let d = i % distinct;
            if d % 7 == 6 {
                return None;
            }
            let len = [0, 5, 12, 13, 200][d % 5];
            Some(format!("{d:0>len$}"))
        })
        .collect();
    let v = Int64Array::from(vec![1; n]);
    let cols: Vec<ArrayRef> = vec![Arc::new(StringArray::from(k)), Arc::new(v)];
    Batch::new(RecordBatch::try_new(Arc::clone(&core.spec.input), cols).unwrap())
}

fn table(core: &Arc<AggCore>, mode: Mode, on: bool) -> RowTable {
    RowTable::new(core, &HashSeed::new(Some(3)), mode, true, RADIX_BITS)
        .unwrap()
        .with_encode_on_insert(on)
}

/// Applies `b`, checking the projections hold; whether it took A1.
fn apply(t: &mut RowTable, b: &Batch) -> bool {
    let p = t.prepare(b, false).unwrap();
    let (want, transient) = (t.projected(&p), t.transient(&p));
    t.apply(&p).unwrap();
    assert!(t.memory_size() <= want, "{} > {want}", t.memory_size());
    assert!(transient >= p.keys.bytes());
    p.key_cols.is_some()
}

fn rows(t: &RowTable) -> RecordBatch {
    t.output_batch(&t.ids(0..t.len())).unwrap()
}

#[test]
fn input_batches_give_the_tables_encoding_gives() {
    let core = core();
    for mode in [
        Mode::Grow,
        Mode::Fixed { limit: 40 },
        Mode::Fixed { limit: 1 << 20 },
    ] {
        let (mut a, mut b) = (table(&core, mode, true), table(&core, mode, false));
        let mut taken = 0;
        // Batches that repeat their keys (insert-light after the first),
        // then one of new keys (back to encoding), then repeats again.
        let plan: [(usize, usize); 7] = [
            (0, 30),
            (0, 30),
            (0, 30),
            (1_000, 5_000),
            (0, 30),
            (0, 30),
            (0, 30),
        ];
        for (from, distinct) in plan {
            let batch = keys(&core, from, 700, distinct);
            taken += usize::from(apply(&mut a, &batch));
            assert!(!apply(&mut b, &batch));
        }
        assert!(taken > 0, "{mode:?} never took the input path");
        assert_eq!(a.len(), b.len(), "{mode:?}");
        assert_eq!(rows(&a), rows(&b), "{mode:?}");
        assert_eq!(a.memory_size(), b.memory_size(), "{mode:?}");
    }
}

#[test]
fn the_first_batch_and_an_insert_heavy_one_are_encoded() {
    let core = core();
    let mut t = table(&core, Mode::Grow, true);
    assert!(!apply(&mut t, &keys(&core, 0, 700, 30)), "first batch");
    assert!(
        apply(&mut t, &keys(&core, 0, 700, 30)),
        "after a light batch"
    );
    assert!(
        !apply(&mut t, &keys(&core, 10_000, 700, 5_000))
            .then_some(())
            .is_none()
    );
    // That batch inserted most of its rows: the next one is encoded.
    assert!(!apply(&mut t, &keys(&core, 0, 700, 30)));
}

#[test]
fn a_batch_prepared_ahead_is_encoded_late_when_the_table_turns_append() {
    let core = core();
    let mut a = table(&core, Mode::Grow, true);
    let mut b = table(&core, Mode::Grow, false);
    for t in [&mut a, &mut b] {
        apply(t, &keys(&core, 0, 700, 30));
    }
    let batch = keys(&core, 5, 700, 30);
    let p = a.prepare(&batch, false).unwrap();
    assert!(p.key_cols.is_some());
    // The table settles in append mode between prepare and apply.
    a.mode = Mode::Append;
    b.mode = Mode::Append;
    a.apply(&p).unwrap();
    b.apply(&b.prepare(&batch, false).unwrap()).unwrap();
    assert_eq!(rows(&a), rows(&b));
}

#[test]
fn a_cleared_index_puts_the_next_batch_back_on_encoding() {
    let core = core();
    let mut t = table(&core, Mode::Fixed { limit: 10 }, true);
    apply(&mut t, &keys(&core, 0, 700, 30));
    // 30 keys in a 10-key index: the batch cleared it, so the next is
    // encoded; the full index then grows, finds every key, and the batch
    // after that is looked up from its columns.
    assert!(!apply(&mut t, &keys(&core, 0, 700, 30)));
    assert!(apply(&mut t, &keys(&core, 0, 700, 30)));
}
