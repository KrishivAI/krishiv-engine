// SPDX-License-Identifier: Apache-2.0
//! A cut row merges to what the whole one does, for every kind of aggregate
//! beside the collected list: the rest of the pieces carry the state of a
//! group without input, which must change nothing (a sketch's own lgK or `k`,
//! an intersection, a histogram's bins).

use std::sync::Arc;

use arrow_array::types::Float32Type;
use arrow_array::{ArrayRef, Float64Array, Int64Array, ListArray, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_memory::{MemoryError, SpillError, SpillWriter};
use krishiv_types::batch::Batch;

use super::{halves, write_cut};
use crate::aggregate::table::{AggCore, AggTable};
use crate::aggregate::{
    AggregateExpr, AggregateFunction as F, AggregateOutput, AggregateSpec, KllType, TupleMode,
};
use crate::hash::HashSeed;

const ROWS: i64 = 6_000;

/// A KLL `k` over every row count here, so a sketch keeps all its items: a
/// compaction keeps the odd or the even ones by a random bit, and two merges
/// of the same sketches then differ.
const EXACT_K: u16 = 30_000;

fn core(input: &SchemaRef, aggregates: Vec<AggregateExpr>) -> Arc<AggCore> {
    let spec = AggregateSpec {
        input: Arc::clone(input),
        group_by: vec![0],
        aggregates,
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

/// A table of `core` that folded `batches`, states or raw rows.
fn folded(core: &Arc<AggCore>, batches: &[RecordBatch], states: bool) -> AggTable {
    let mut t = AggTable::new(core, &HashSeed::new(Some(3))).unwrap();
    for b in batches {
        let p = t.prepare(&Batch::new(b.clone()), states).unwrap();
        t.apply(&p).unwrap();
    }
    t
}

/// Rows `from..from + n` of one group `k`: `y` a `bigint` (NULL every 5th),
/// `f` a `double`, `v` a vector of three floats, `one` the frequency 1.
fn raw(from: i64, n: i64) -> RecordBatch {
    let r = || from..from + n;
    let f = |i: i64| f64::from(i32::try_from(i * 7_919 % 10_007).unwrap()) / 4.0;
    let small = |i: i64| f32::from(i16::try_from(i * 7_919 % 10_007).unwrap());
    let v = ListArray::from_iter_primitive::<Float32Type, _, _>(
        r().map(|i| Some([1_u8, 2, 3].map(|d| Some(f32::from(d) * small(i) / 4.0)))),
    );
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("k", Arc::new(Int64Array::from_iter_values(r().map(|_| 7)))),
        (
            "y",
            Arc::new(Int64Array::from_iter(
                r().map(|i| (i % 5 != 0).then_some(i * 31 % 4_001)),
            )),
        ),
        ("f", Arc::new(Float64Array::from_iter_values(r().map(f)))),
        ("v", Arc::new(v)),
        (
            "one",
            Arc::new(Int64Array::from_iter_values(r().map(|_| 1))),
        ),
    ];
    let fields: Vec<Field> = cols
        .iter()
        .map(|(n, c)| Field::new(*n, c.data_type().clone(), true))
        .collect();
    let cols = cols.into_iter().map(|(_, c)| c).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
}

fn expr(f: F, col: usize, s: &SchemaRef) -> AggregateExpr {
    AggregateExpr::new(f, col, s.field(col).data_type().clone(), "a")
}

/// `f(y, f)`, or with the frequency column for a percentile.
fn pair(f: F, cols: [usize; 2], s: &SchemaRef) -> AggregateExpr {
    let mut a = expr(f, cols[0], s);
    a.args = cols.to_vec();
    a
}

/// `b` cut as often as it can be, up to a few dozen pieces.
fn pieces(core: &AggCore, b: &RecordBatch) -> Vec<RecordBatch> {
    let (mut todo, mut out, mut empty) = (vec![b.clone()], Vec::new(), None);
    while let Some(b) = todo.pop() {
        match halves(core, &b, &mut empty).unwrap() {
            // Deep enough: a few dozen pieces, not one a value.
            Some((now, later)) if out.len() + todo.len() < 40 => todo.extend([later, now]),
            _ => out.push(b),
        }
    }
    out
}

/// The group's state after `a` over `inputs` (one spill each) beside a
/// `collect_list`, merged whole and merged in pieces, and the two results.
fn check(a: AggregateExpr, inputs: &[RecordBatch]) {
    let name = format!("{:?}", a.function);
    let s = inputs[0].schema();
    let core = core(&s, vec![expr(F::CollectList, 1, &s), a]);
    let spilled: Vec<RecordBatch> = inputs
        .iter()
        .map(|b| {
            let t = folded(&core, std::slice::from_ref(b), false);
            t.state_batch(&[0]).unwrap()
        })
        .collect();
    let whole = folded(&core, &spilled, true);
    let cut: Vec<RecordBatch> = spilled.iter().flat_map(|b| pieces(&core, b)).collect();
    assert!(cut.len() > spilled.len(), "{name}: nothing was cut");
    let joined = arrow_select::concat::concat_batches(&core.state_schema, &cut).unwrap();
    for (how, batches) in [("a batch each", cut), ("one batch", vec![joined])] {
        let got = folded(&core, &batches, true);
        assert_eq!(got.len(), 1, "{name}");
        // Not `assert_eq`: the columns are long.
        let same = got.output_batch(&[0]).unwrap() == whole.output_batch(&[0]).unwrap();
        assert!(same, "{name}, {how}: another result");
        let same = got.state_batch(&[0]).unwrap() == whole.state_batch(&[0]).unwrap();
        assert!(same, "{name}, {how}: another state");
    }
}

#[test]
fn a_cut_row_changes_no_aggregate_over_values() {
    let inputs = [raw(0, ROWS / 2), raw(ROWS / 2, ROWS / 2)];
    let s = inputs[0].schema();
    let percentages = vec![0.1, 0.5, 0.9];
    let (y, f, v) = (1, 2, 3);
    let one = |func, col| expr(func, col, &s);
    let cases = vec![
        one(F::VectorSum, v),
        one(F::VectorAvg, v),
        one(F::HistogramNumeric { nb: 5 }, f),
        one(F::ApproxCountDistinct { p: 9 }, y),
        one(
            F::CountMinSketch {
                depth: 4,
                width: 64,
                seed: 1,
            },
            y,
        ),
        // Not the default sizes: an empty state must not bring its own.
        one(F::HllSketchAgg { lg_k: 10 }, y),
        one(F::ThetaSketchAgg { lg_nom: 9 }, y),
        one(
            F::KllSketchAgg {
                ty: KllType::Bigint,
                k: EXACT_K,
            },
            y,
        ),
        one(
            F::KllSketchAgg {
                ty: KllType::Double,
                k: EXACT_K,
            },
            f,
        ),
        pair(
            F::TupleSketchAgg {
                integer: false,
                lg_nom: 9,
                mode: TupleMode::Min,
            },
            [y, f],
            &s,
        ),
        one(
            F::PercentileApprox {
                percentages: percentages.clone(),
                array: true,
                accuracy: 50,
            },
            f,
        ),
        pair(
            F::Percentile {
                percentages: percentages.clone(),
                array: true,
                reverse: false,
            },
            [f, 4],
            &s,
        ),
        one(
            F::PercentileDisc {
                percentages,
                array: true,
                reverse: false,
                legacy: false,
            },
            f,
        ),
        one(F::BitmapConstructAgg, y),
        one(F::BitAnd, y),
        one(F::BitOr, y),
        one(F::BitXor, y),
        one(F::TrySum, y),
        one(F::TryAvg, y),
        one(F::StddevSamp, f),
        one(F::Kurtosis, f),
        pair(F::Corr, [f, f], &s),
        pair(F::CovarPop, [f, f], &s),
        pair(F::RegrSlope, [f, f], &s),
    ];
    for a in cases {
        check(a, &inputs);
    }
}

/// The unions, intersections and merges read sketches: here of eight runs
/// of rows that overlap, none of them of the default size.
#[test]
fn a_cut_row_changes_no_aggregate_over_sketches() {
    let mode = TupleMode::Sum;
    let kll = KllType::Double;
    let over = |build: AggregateExpr| -> [RecordBatch; 2] {
        let s = raw(0, 1).schema();
        let core = core(&s, vec![build]);
        let sketches: Vec<ArrayRef> = (0..8)
            .map(|i| {
                let t = folded(&core, &[raw(i * 300, 3_000)], false);
                Arc::clone(t.output_batch(&[0]).unwrap().column(1))
            })
            .collect();
        [0..4, 4..8].map(|r| {
            let parts: Vec<&dyn arrow_array::Array> =
                sketches[r].iter().map(AsRef::as_ref).collect();
            let sketch = arrow_select::concat::concat(&parts).unwrap();
            // Rows without a sketch, for a list that is worth a cut beside any
            // of the empty states.
            let more = 2_000;
            let none = arrow_array::new_null_array(sketch.data_type(), more);
            let sketch = arrow_select::concat::concat(&[&sketch, &none]).unwrap();
            let fields = vec![
                Field::new("k", DataType::Int64, true),
                Field::new("y", DataType::Int64, true),
                Field::new("s", sketch.data_type().clone(), true),
            ];
            let k = Arc::new(Int64Array::from(vec![7; sketch.len()]));
            let y = Arc::new(Int64Array::from_iter_values(0..sketch.len() as i64));
            RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![k, y, sketch]).unwrap()
        })
    };
    let s = raw(0, 1).schema();
    let bitmap = expr(F::BitmapConstructAgg, 1, &s);
    let hll = expr(F::HllSketchAgg { lg_k: 10 }, 1, &s);
    let theta = expr(F::ThetaSketchAgg { lg_nom: 9 }, 1, &s);
    let quantiles = expr(
        F::KllSketchAgg {
            ty: kll,
            k: EXACT_K,
        },
        2,
        &s,
    );
    let tuple = F::TupleSketchAgg {
        integer: false,
        lg_nom: 9,
        mode,
    };
    let tuple = pair(tuple, [1, 2], &s);
    let cases = [
        (&bitmap, F::BitmapOrAgg),
        (&bitmap, F::BitmapAndAgg),
        (
            &hll,
            F::HllUnionAgg {
                allow_different: false,
            },
        ),
        (
            &hll,
            F::HllUnionAgg {
                allow_different: true,
            },
        ),
        (&theta, F::ThetaUnionAgg { lg_nom: 9 }),
        (&theta, F::ThetaIntersectionAgg),
        (&quantiles, F::KllMergeAgg { ty: kll, k: None }),
        (
            &quantiles,
            F::KllMergeAgg {
                ty: kll,
                k: Some(EXACT_K + 1),
            },
        ),
        (
            &tuple,
            F::TupleUnionAgg {
                integer: false,
                lg_nom: 9,
                mode,
            },
        ),
        (
            &tuple,
            F::TupleIntersectionAgg {
                integer: false,
                mode,
            },
        ),
    ];
    for (build, merge) in cases {
        let inputs = over(build.clone());
        let a = expr(merge, 2, &inputs[0].schema());
        check(a, &inputs);
    }
}

/// What every piece repeats (a long key, an aggregate whose empty state is
/// large) bounds the cut: the pieces take a few times the row's bytes, however
/// long its list, and merge to the same. A refused write cuts no further.
#[test]
fn a_row_is_not_cut_below_what_its_pieces_repeat() {
    let n = 12_000;
    let input = |key: &str| {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringViewArray::from_iter_values(std::iter::repeat_n(
                key, n,
            ))),
            Arc::new(Int64Array::from_iter_values(0..n as i64)),
        ];
        let fields = vec![
            Field::new("k", DataType::Utf8View, true),
            Field::new("y", DataType::Int64, true),
        ];
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    };
    let sketch = F::CountMinSketch {
        depth: 7,
        width: 2_000,
        seed: 1,
    };
    let long = "k".repeat(30_000);
    for (key, beside, most) in [("k", None, 10), (&long, None, 8), ("k", Some(sketch), 2)] {
        let b = input(key);
        let s = b.schema();
        let mut aggregates = vec![expr(F::CollectList, 1, &s)];
        aggregates.extend(beside.map(|f| expr(f, 1, &s)));
        let core = core(&s, aggregates);
        let whole = folded(&core, &[b], false);
        let row = whole.state_batch(&[0]).unwrap();
        let row_bytes = SpillWriter::frame_bytes(&Batch::new(row.clone()));
        // Every frame refused once it could still be cut, or none.
        for refuse in [false, true] {
            let mut pieces: Vec<RecordBatch> = Vec::new();
            let mut tries = 0;
            let done = write_cut(&core, row.clone(), &mut |b| {
                tries += 1;
                if refuse && tries == 1 {
                    return Err(SpillError::Memory(MemoryError::Exhausted {
                        requested: 1,
                        available: 0,
                    }));
                }
                pieces.push(b.data().clone());
                Ok(())
            });
            if let Err(e) = done.unwrap() {
                // Nothing of it could be cut any more.
                assert!(refuse && tries == 1, "{e}");
                continue;
            }
            let bytes = pieces
                .iter()
                .map(|b| SpillWriter::frame_bytes(&Batch::new(b.clone())));
            let bytes: usize = bytes.sum();
            assert!(pieces.len() <= most, "{} pieces", pieces.len());
            assert!(bytes <= 4 * row_bytes, "{bytes} for {row_bytes}");
            let got = folded(&core, &pieces, true);
            assert!(got.output_batch(&[0]).unwrap() == whole.output_batch(&[0]).unwrap());
        }
    }
}
