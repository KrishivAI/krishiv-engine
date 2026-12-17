// SPDX-License-Identifier: Apache-2.0
//! `DistinctOp`'s state (`krishiv_exec::ivm::distinct`) against batch `SELECT DISTINCT`: after every epoch the
//! consolidated `Σ` of its zero crossings equals the distinct rows of `Σ` inputs, with NULLs, `-0.0`, `0.0`,
//! a NaN payload and the BIGINT bounds in the rows (Spark normalizes the floats of a `DISTINCT` key, so the
//! emitted rows hold `0.0` and the canonical NaN).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, Float64Array, Int32Array, Int64Array};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::ErrorClass;
use krishiv_exec::ivm::distinct::DistinctRows;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::rows::row_value::decode_rows;
use krishiv_types::DataType;

use crate::changes::{Bag, Changes, Epoch, Rng, Row, apply as add, fixed_seeds, seeds};
use crate::reference::{Batch, Col, Ty, double, double_text, double_value};

/// The input `t(k INT, x DOUBLE, b BIGINT)`; the whole row is the key.
const COLS: [Col; 3] = [
    Col {
        name: "k",
        ty: Ty::Int,
    },
    Col {
        name: "x",
        ty: Ty::Double,
    },
    Col {
        name: "b",
        ty: Ty::BigInt,
    },
];

const SELECT: &str = "SELECT DISTINCT k, x, b FROM t";

/// A NaN with a payload: `DISTINCT` must emit it as the canonical NaN.
const NAN_PAYLOAD: u64 = 0x7ff8_0000_0000_0001;

fn domains() -> [Vec<Option<i128>>; 3] {
    [
        vec![None, Some(0), Some(1)],
        vec![
            None,
            Some(double_value(0.0)),
            Some(double_value(-0.0)),
            Some(double_value(f64::NAN)),
            Some(i128::from(NAN_PAYLOAD)),
            Some(double_value(1.5)),
            Some(double_value(f64::NEG_INFINITY)),
        ],
        vec![None, Some(i128::from(i64::MIN)), Some(0)],
    ]
}

/// The row as Spark's `DISTINCT` keys it: `-0.0` is `0.0`, every NaN the canonical NaN.
fn normalized(row: &Row) -> Row {
    let mut row = row.clone();
    if let Some(v) = row[1] {
        let x = double(v);
        row[1] = Some(if x.is_nan() {
            double_value(f64::NAN)
        } else if x == 0.0 {
            double_value(0.0)
        } else {
            v
        });
    }
    row
}

fn columns(epoch: &Epoch) -> Vec<ArrayRef> {
    let col = |i: usize| epoch.iter().map(move |(r, _)| r[i]);
    vec![
        Arc::new(Int32Array::from_iter(
            col(0).map(|v| v.map(|v| i32::try_from(v).expect("int"))),
        )),
        Arc::new(Float64Array::from_iter(col(1).map(|v| v.map(double)))),
        Arc::new(Int64Array::from_iter(
            col(2).map(|v| v.map(|v| i64::try_from(v).expect("bigint"))),
        )),
    ]
}

fn fields() -> Fields {
    Fields::from(vec![
        Field::new("k", A::Int32, true),
        Field::new("x", A::Float64, true),
        Field::new("b", A::Int64, true),
    ])
}

/// The emitted rows (`RowValue(key)`) as the session prints them, sorted.
fn rendered(out: &BTreeMap<Vec<u8>, i64>, seed: u64, epoch: usize) -> Vec<Vec<String>> {
    for (bytes, &w) in out {
        assert_eq!(w, 1, "seed {seed} epoch {epoch}: {bytes:?} has weight {w}");
    }
    let values: Vec<&[u8]> = out.keys().map(Vec::as_slice).collect();
    let cols = decode_rows(&fields(), &values).expect("RowValue v1 rows");
    let (k, x, b) = (
        cols[0].as_primitive::<Int32Type>(),
        cols[1].as_primitive::<Float64Type>(),
        cols[2].as_primitive::<Int64Type>(),
    );
    let text = |null: bool, v: String| if null { "NULL".to_owned() } else { v };
    let mut rows: Vec<Vec<String>> = (0..values.len())
        .map(|i| {
            if x.is_valid(i) && x.value(i).is_nan() {
                assert_eq!(
                    x.value(i).to_bits(),
                    f64::NAN.to_bits(),
                    "seed {seed} epoch {epoch}: a NaN payload was emitted"
                );
            }
            vec![
                text(k.is_null(i), k.value(i).to_string()),
                text(x.is_null(i), double_text(x.value(i))),
                text(b.is_null(i), b.value(i).to_string()),
            ]
        })
        .collect();
    rows.sort();
    rows
}

/// Integrates `outputs` into `out`, dropping rows whose weight reaches zero.
pub(crate) fn integrate(
    out: &mut BTreeMap<Vec<u8>, i64>,
    outputs: Vec<krishiv_exec::ivm::recompute::OutputRow>,
) {
    for o in outputs {
        assert!(o.weight == 1 || o.weight == -1, "weight {}", o.weight);
        let e = out.entry(o.row.clone()).or_insert(0);
        *e += o.weight;
        if *e == 0 {
            out.remove(&o.row);
        }
    }
}

/// Random weighted changes, 12 epochs per seed: the consolidated zero crossings are `SELECT DISTINCT` of the
/// integrated input after every epoch. Asserts the float variants really collapsed (a `-0.0` and a `0.0`, or two
/// NaNs, held at once) and that rows really left.
#[test]
fn ivm_oracle_distinct() {
    let mut batch = Batch::new();
    let domains = domains();
    let key_types = [DataType::Integer, DataType::Double, DataType::Long];
    let (mut collapsed, mut retracted) = (0_usize, 0_usize);
    for seed in seeds() {
        let mut state = DistinctRows::new(1, &key_types).expect("a distinct state");
        let mut changes = Changes::new(seed, &domains);
        let mut bag = Bag::new();
        let mut out = BTreeMap::new();
        for epoch in 0..12 {
            let e = changes.epoch(8);
            let weights: Vec<i64> = e.iter().map(|(_, w)| *w).collect();
            let delta = state
                .prepare(&columns(&e), &weights, LateRetraction::Error)
                .unwrap_or_else(|err| panic!("seed {seed} epoch {epoch}: prepare: {err}"));
            let outputs = state
                .apply(&delta)
                .unwrap_or_else(|err| panic!("seed {seed} epoch {epoch}: apply: {err}"));
            retracted += outputs.iter().filter(|o| o.weight < 0).count();
            integrate(&mut out, outputs);
            for (row, w) in &e {
                add(&mut bag, row, *w);
            }
            let distinct: std::collections::BTreeSet<Row> = bag.keys().map(normalized).collect();
            // Only column `x` normalizes, so fewer normalized rows than held rows means a `0`/NaN variant
            // pair is held at once.
            collapsed += usize::from(distinct.len() < bag.len());
            let expected = batch
                .run(&COLS, &bag, SELECT)
                .unwrap_or_else(|class| panic!("seed {seed} epoch {epoch}: batch failed: {class}"));
            assert_eq!(
                rendered(&out, seed, epoch),
                expected,
                "seed {seed} epoch {epoch}: DistinctOp != SELECT DISTINCT\ninput {bag:?}"
            );
        }
    }
    if fixed_seeds() {
        assert!(collapsed > 0, "no epoch held two variants of one key");
        assert!(retracted > 0, "no distinct row left");
    }
}

/// A retraction of more than a row holds: `error` and `full_refresh` fail with `KRISHIV_IVM_LATE_RETRACTION`
/// and leave the state as it was; `warn_drop` clamps it, counts the excess and the row leaves.
#[test]
fn ivm_oracle_distinct_late_retraction() {
    let key_types = [DataType::Integer, DataType::Double, DataType::Long];
    let late_class =
        ErrorClass::from_name("KRISHIV_IVM_LATE_RETRACTION").expect("a registered class");
    let domains = domains();
    for policy in [
        LateRetraction::Error,
        LateRetraction::FullRefresh,
        LateRetraction::WarnDrop,
    ] {
        for seed in seeds() {
            let mut rng = Rng(seed ^ 0xd157);
            let mut state = DistinctRows::new(1, &key_types).expect("a distinct state");
            let row: Row = domains.iter().map(|d| rng.pick(d)).collect();
            let held = 1 + i64::try_from(rng.below(3)).unwrap_or(0);
            let insert: Epoch = vec![(row.clone(), held)];
            let delta = state
                .prepare(&columns(&insert), &[held], policy)
                .expect("an insert");
            assert_eq!(state.apply(&delta).expect("applied").len(), 1);
            let before: Vec<(Vec<u8>, i64)> = state.rows().map(|(k, w)| (k.to_vec(), w)).collect();
            let excess = 1 + i64::try_from(rng.below(2)).unwrap_or(0);
            let late: Epoch = vec![(row.clone(), -(held + excess))];
            let result = state.prepare(&columns(&late), &[-(held + excess)], policy);
            if policy == LateRetraction::WarnDrop {
                let delta = result.unwrap_or_else(|e| panic!("seed {seed}: warn_drop: {e}"));
                assert_eq!(delta.late_retractions_dropped(), excess.unsigned_abs());
                let outputs = state.apply(&delta).expect("applied");
                assert_eq!(outputs.len(), 1, "seed {seed}: the row's -1");
                assert_eq!(outputs[0].weight, -1);
                assert_eq!(state.rows().count(), 0, "seed {seed}: the row left");
            } else {
                let e = result.err().unwrap_or_else(|| {
                    panic!("seed {seed} {policy:?}: a late retraction prepared")
                });
                assert_eq!(e.error_class(), late_class, "seed {seed}: {e}");
                let after: Vec<(Vec<u8>, i64)> =
                    state.rows().map(|(k, w)| (k.to_vec(), w)).collect();
                assert_eq!(after, before, "seed {seed} {policy:?}: the state changed");
            }
        }
    }
}
