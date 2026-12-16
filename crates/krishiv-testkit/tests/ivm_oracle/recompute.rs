// SPDX-License-Identifier: Apache-2.0
//! `RecomputeGroupsOp`'s state (`krishiv_exec::ivm::recompute`) against batch `GROUP BY g` over a DOUBLE key
//! with NULL, `-0.0`, `0.0` and NaN variants: after every epoch the consolidated `Σ` of its `-1`/`+1` outputs
//! equals the batch answer. The evaluator here computes `count`, `min`, `max` and `sum` of a DOUBLE from the
//! rows the state hands it; the argument values are exact in any summation order (halves, one infinity, NaN),
//! so the comparison is exact. What is under test is the state: which rows a group holds after a Δ, that a
//! vanished group retracts its row, that an unchanged row emits nothing and that the group key is emitted
//! normalized.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::ErrorClass;
use krishiv_exec::ivm::recompute::{Group, RecomputeGroups};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_types::DataType;

use crate::changes::{Bag, Changes, Epoch, Rng, Row, apply as add, fixed_seeds, seeds};
use crate::distinct::integrate;
use crate::reference::{Batch, Col, Ty, double, double_text, double_value};

/// The input `t(g DOUBLE, x DOUBLE)`.
const COLS: [Col; 2] = [
    Col {
        name: "g",
        ty: Ty::Double,
    },
    Col {
        name: "x",
        ty: Ty::Double,
    },
];

const SELECT: &str = "SELECT g, count(x), min(x), max(x), sum(x) FROM t GROUP BY g";

/// A NaN with a payload: the group key must be emitted as the canonical NaN.
const NAN_PAYLOAD: u64 = 0x7ff8_0000_0000_0001;

fn domains() -> [Vec<Option<i128>>; 2] {
    [
        vec![
            None,
            Some(double_value(0.0)),
            Some(double_value(-0.0)),
            Some(double_value(f64::NAN)),
            Some(i128::from(NAN_PAYLOAD)),
            Some(double_value(1.5)),
        ],
        vec![
            None,
            Some(double_value(1.0)),
            Some(double_value(2.5)),
            Some(double_value(-3.0)),
            Some(double_value(f64::INFINITY)),
            Some(double_value(f64::NAN)),
        ],
    ]
}

fn column(epoch: &Epoch, i: usize) -> ArrayRef {
    Arc::new(Float64Array::from_iter(
        epoch.iter().map(|(r, _)| r[i].map(double)),
    ))
}

fn input_fields() -> Fields {
    Fields::from(vec![
        Field::new("g", A::Float64, true),
        Field::new("x", A::Float64, true),
    ])
}

fn output_fields() -> Fields {
    Fields::from(vec![
        Field::new("g", A::Float64, true),
        Field::new("count", A::Int64, false),
        Field::new("min", A::Float64, true),
        Field::new("max", A::Float64, true),
        Field::new("sum", A::Float64, true),
    ])
}

/// Spark's order of doubles for `min`/`max`: NaN above everything.
fn greater(a: f64, b: f64) -> bool {
    match (a.is_nan(), b.is_nan()) {
        (true, false) => true,
        (_, true) => false,
        _ => a > b,
    }
}

/// The group's output row over the rows the state holds: the key taken from its first row, then
/// `count(x)`, `min(x)`, `max(x)`, `sum(x)`. Asserts every row is a positive weight of one normalized key.
fn evaluate(group: &Group<'_>) -> krishiv_exec::Result<Vec<u8>> {
    let values: Vec<&[u8]> = group.rows.iter().map(|(r, _)| *r).collect();
    let cols = decode_rows(&input_fields(), &values)
        .unwrap_or_else(|err| panic!("RowValue(g, x) rows: {err}"));
    let (g, x) = (
        cols[0].as_primitive::<Float64Type>(),
        cols[1].as_primitive::<Float64Type>(),
    );
    assert!(!values.is_empty(), "a keyed group evaluated over no rows");
    let key = g.is_valid(0).then(|| g.value(0));
    let (mut count, mut min, mut max, mut sum) = (0_i64, None::<f64>, None::<f64>, None::<f64>);
    for (i, (_, w)) in group.rows.iter().enumerate() {
        assert!(*w > 0, "a group row of weight {w}");
        let gi = g.is_valid(i).then(|| g.value(i));
        assert_eq!(
            gi.map(f64::to_bits),
            key.map(f64::to_bits),
            "one group, two key values"
        );
        if let Some(k) = gi {
            assert!(
                !(k.is_nan() && k.to_bits() != f64::NAN.to_bits())
                    && k.to_bits() != (-0.0_f64).to_bits(),
                "a group key was not normalized: {:#x}",
                k.to_bits()
            );
        }
        if x.is_null(i) {
            continue;
        }
        let v = x.value(i);
        count += w;
        min = Some(min.map_or(v, |m| if greater(m, v) { v } else { m }));
        max = Some(max.map_or(v, |m| if greater(v, m) { v } else { m }));
        #[expect(clippy::cast_precision_loss, reason = "weights here are a few units")]
        let add = v * (*w as f64);
        sum = Some(sum.map_or(add, |s| s + add));
    }
    let row: Vec<ArrayRef> = vec![
        Arc::new(Float64Array::from(vec![key])),
        Arc::new(Int64Array::from(vec![count])),
        Arc::new(Float64Array::from(vec![min])),
        Arc::new(Float64Array::from(vec![max])),
        Arc::new(Float64Array::from(vec![sum])),
    ];
    let mut out = Vec::new();
    encode_row(&row, 0, &mut out).unwrap_or_else(|err| panic!("an output row: {err}"));
    Ok(out)
}

/// The emitted rows as the session prints them, sorted.
fn rendered(out: &BTreeMap<Vec<u8>, i64>, ctx: &str) -> Vec<Vec<String>> {
    for (bytes, &w) in out {
        assert_eq!(w, 1, "{ctx}: {bytes:?} has weight {w}");
    }
    let values: Vec<&[u8]> = out.keys().map(Vec::as_slice).collect();
    let cols = decode_rows(&output_fields(), &values).expect("RowValue v1 rows");
    let count = cols[1].as_primitive::<Int64Type>();
    let text = |c: &ArrayRef, i: usize| {
        let c = c.as_primitive::<Float64Type>();
        if c.is_null(i) {
            "NULL".to_owned()
        } else {
            double_text(c.value(i))
        }
    };
    let mut rows: Vec<Vec<String>> = (0..values.len())
        .map(|i| {
            vec![
                text(&cols[0], i),
                count.value(i).to_string(),
                text(&cols[2], i),
                text(&cols[3], i),
                text(&cols[4], i),
            ]
        })
        .collect();
    rows.sort();
    rows
}

/// Random weighted changes, 12 epochs per seed: the consolidated outputs are `GROUP BY g` of the integrated
/// input after every epoch. Asserts key variants really shared a group, groups really left and some epoch
/// touched a group whose row did not change (no output for it).
#[test]
fn ivm_oracle_recompute_groups() {
    let mut batch = Batch::new();
    let domains = domains();
    let (mut collapsed, mut left, mut quiet) = (0_usize, 0_usize, 0_usize);
    for seed in seeds() {
        let mut state = RecomputeGroups::new(1, &[DataType::Double]).expect("a recompute state");
        let mut changes = Changes::new(seed, &domains);
        let mut bag = Bag::new();
        let mut out = BTreeMap::new();
        for epoch in 0..12 {
            let ctx = format!("seed {seed} epoch {epoch}");
            let e = changes.epoch(8);
            let weights: Vec<i64> = e.iter().map(|(_, w)| *w).collect();
            let delta = state
                .prepare(
                    &[column(&e, 0)],
                    &[column(&e, 1)],
                    &weights,
                    LateRetraction::Error,
                )
                .unwrap_or_else(|err| panic!("{ctx}: prepare: {err}"));
            let mut evaluated = 0_usize;
            let outputs = state
                .apply(&delta, false, |g| {
                    evaluated += 1;
                    evaluate(g)
                })
                .unwrap_or_else(|err| panic!("{ctx}: apply: {err}"));
            let groups_before = out.len();
            let inserted = outputs.iter().filter(|o| o.weight > 0).count();
            // An evaluated group that inserts nothing kept its row unchanged. This assumes a keyed group that
            // vanished is never passed to the evaluator (true today: `apply` deletes it first).
            quiet += usize::from(evaluated > inserted);
            integrate(&mut out, outputs);
            left += usize::from(out.len() < groups_before);
            for (row, w) in &e {
                add(&mut bag, row, *w);
            }
            let keys: std::collections::BTreeSet<Option<i128>> = bag.keys().map(|r| r[0]).collect();
            collapsed += usize::from(out.len() < keys.len());
            let expected = batch
                .run(&COLS, &bag, SELECT)
                .unwrap_or_else(|class| panic!("{ctx}: batch failed: {class}"));
            assert_eq!(
                rendered(&out, &ctx),
                expected,
                "{ctx}: RecomputeGroupsOp != GROUP BY\ninput {bag:?}"
            );
            // `out` is in norm-key order, the integrated map in row-byte order.
            let mut stored: Vec<&[u8]> = state.out().map(|(_, r)| r).collect();
            stored.sort_unstable();
            assert_eq!(
                stored,
                out.keys().map(Vec::as_slice).collect::<Vec<_>>(),
                "{ctx}: out state != the integrated outputs"
            );
        }
    }
    if fixed_seeds() {
        assert!(collapsed > 0, "no epoch held two variants of one group key");
        assert!(left > 0, "no group left");
        assert!(quiet > 0, "no touched group kept its row");
    }
}

/// A retraction of more than a row holds is `KRISHIV_IVM_LATE_RETRACTION` under `error` and `full_refresh`,
/// with the state unchanged (`warn_drop`: [`ivm_oracle_recompute_late_retraction_warn_drop`]).
#[test]
fn ivm_oracle_recompute_late_retraction() {
    let late_class =
        ErrorClass::from_name("KRISHIV_IVM_LATE_RETRACTION").expect("a registered class");
    let domains = domains();
    for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
        for seed in seeds() {
            let mut rng = Rng(seed ^ 0x7ec0);
            let mut state =
                RecomputeGroups::new(1, &[DataType::Double]).expect("a recompute state");
            let row: Row = domains.iter().map(|d| rng.pick(d)).collect();
            let held = 1 + i64::try_from(rng.below(3)).unwrap_or(0);
            let insert: Epoch = vec![(row.clone(), held)];
            let delta = state
                .prepare(
                    &[column(&insert, 0)],
                    &[column(&insert, 1)],
                    &[held],
                    policy,
                )
                .expect("an insert");
            assert_eq!(
                state.apply(&delta, false, evaluate).expect("applied").len(),
                1
            );
            let before: Vec<(Vec<u8>, i64)> =
                state.groups().map(|(k, w)| (k.to_vec(), w)).collect();
            let excess = 1 + i64::try_from(rng.below(2)).unwrap_or(0);
            let late: Epoch = vec![(row.clone(), -(held + excess))];
            let e = state
                .prepare(
                    &[column(&late, 0)],
                    &[column(&late, 1)],
                    &[-(held + excess)],
                    policy,
                )
                .err()
                .unwrap_or_else(|| panic!("seed {seed} {policy:?}: a late retraction prepared"));
            assert_eq!(e.error_class(), late_class, "seed {seed} {policy:?}: {e}");
            let after: Vec<(Vec<u8>, i64)> = state.groups().map(|(k, w)| (k.to_vec(), w)).collect();
            assert_eq!(after, before, "seed {seed} {policy:?}: the state changed");
        }
    }
}

/// Under `warn_drop` a retraction of more than a row holds is clamped to the stored weight (the entry leaves)
/// and the excess is counted. Each seed runs twice: with a companion row in the same group, so the group stays and
/// its row is recomputed, and without one, so the group's row is retracted. Either way the emitted rows equal those of a
/// fresh state fed only what is left.
#[test]
fn ivm_oracle_recompute_late_retraction_warn_drop() {
    let domains = domains();
    let policy = LateRetraction::WarnDrop;
    let (mut kept, mut vanished) = (0_usize, 0_usize);
    for (seed, with_companion) in seeds()
        .into_iter()
        .flat_map(|seed| [(seed, true), (seed, false)])
    {
        let ctx = format!("seed {seed} warn_drop, companion {with_companion}");
        let mut rng = Rng(seed ^ 0x3a7e);
        let row: Row = domains.iter().map(|d| rng.pick(d)).collect();
        let held = 1 + i64::try_from(rng.below(3)).unwrap_or(0);
        let mut insert: Epoch = vec![(row.clone(), held)];
        if with_companion {
            let other = domains[1]
                .iter()
                .find(|x| **x != row[1])
                .copied()
                .unwrap_or_else(|| panic!("{ctx}: a second x value"));
            insert.push((vec![row[0], other], 1));
        }
        let companion: Epoch = insert[1..].to_vec();

        let mut state = RecomputeGroups::new(1, &[DataType::Double]).expect("a recompute state");
        let mut out = BTreeMap::new();
        let step = |state: &mut RecomputeGroups, out: &mut BTreeMap<Vec<u8>, i64>, e: &Epoch| {
            let weights: Vec<i64> = e.iter().map(|(_, w)| *w).collect();
            let delta = state
                .prepare(&[column(e, 0)], &[column(e, 1)], &weights, policy)
                .unwrap_or_else(|err| panic!("{ctx}: prepare: {err}"));
            let outputs = state
                .apply(&delta, false, evaluate)
                .unwrap_or_else(|err| panic!("{ctx}: apply: {err}"));
            integrate(out, outputs);
            delta.late_retractions_dropped()
        };
        assert_eq!(step(&mut state, &mut out, &insert), 0, "{ctx}: insert");

        let excess = 1 + i64::try_from(rng.below(2)).unwrap_or(0);
        let late: Epoch = vec![(row.clone(), -(held + excess))];
        assert_eq!(
            step(&mut state, &mut out, &late),
            excess.unsigned_abs(),
            "{ctx}: dropped weight"
        );
        assert_eq!(
            state.groups().count(),
            companion.len(),
            "{ctx}: the late row's entry is still held"
        );

        let mut fresh = RecomputeGroups::new(1, &[DataType::Double]).expect("a recompute state");
        let mut expected = BTreeMap::new();
        if !companion.is_empty() {
            step(&mut fresh, &mut expected, &companion);
        }
        assert_eq!(
            rendered(&out, &ctx),
            rendered(&expected, &ctx),
            "{ctx}: emitted rows after the clamp"
        );
        if companion.is_empty() {
            vanished += 1;
        } else {
            kept += 1;
        }
    }
    assert!(kept > 0, "no seed kept the group after the clamp");
    assert!(vanished > 0, "no seed retracted the group's row");
}
