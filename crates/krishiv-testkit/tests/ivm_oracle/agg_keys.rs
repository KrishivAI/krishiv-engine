// SPDX-License-Identifier: Apache-2.0
//! `IncAggregateOp`'s grouping (`krishiv_exec::ivm::variants` over `agg_keys` with one
//! `krishiv_exec::ivm::agg_state::GroupState` per group, its representative kept in the group) against batch
//! `GROUP BY k, x`: after every epoch the groups' rows (representative key, COUNT, SUM) equal the batch answer,
//! with NULLs, `-0.0`, `0.0` and a NaN payload in the key (Spark normalizes the floats of a grouping key, so the
//! emitted key holds `0.0` and the canonical NaN). The representative a change reports as `before` must be the
//! one the group stored, which is what the operator retracts.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type};
use arrow_array::{Array, ArrayRef, Float64Array, Int32Array};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::ErrorClass;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction as F};
use krishiv_exec::ivm::agg_state::{GroupState, IvmAggSpec};
use krishiv_exec::ivm::variants::{KeyVariants, VariantsState};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::rows::row_value::decode_rows;
use krishiv_types::DataType;

use crate::agg::render;
use crate::changes::{Bag, Changes, Epoch, Rng, Row, apply as add, fixed_seeds, seeds};
use crate::reference::{Batch, Col, Ty, double, double_text, double_value};

/// The input `t(k INT, x DOUBLE, v BIGINT)`; `(k, x)` is the group key.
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
        name: "v",
        ty: Ty::BigInt,
    },
];

const SELECT: &str = "SELECT k, x, count(v), sum(v) FROM t GROUP BY k, x";

/// A NaN with a payload: the group key must be emitted as the canonical NaN.
const NAN_PAYLOAD: u64 = 0x7ff8_0000_0000_0001;

const KEY_TYPES: [DataType; 2] = [DataType::Integer, DataType::Double];

/// One input row of a group: its aggregate arguments and its weight.
type GroupRow = (Vec<Option<i128>>, i64);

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
        ],
        vec![None, Some(-7), Some(0), Some(3), Some(40)],
    ]
}

fn specs() -> Vec<IvmAggSpec> {
    [F::Count, F::Sum]
        .into_iter()
        .map(|f| {
            IvmAggSpec::new(&AggregateExpr::new(f, 2, A::Int64, "a"), true).expect("incremental")
        })
        .collect()
}

fn key_columns(epoch: &Epoch) -> Vec<ArrayRef> {
    let col = |i: usize| epoch.iter().map(move |(r, _)| r[i]);
    vec![
        Arc::new(Int32Array::from_iter(
            col(0).map(|v| v.map(|v| i32::try_from(v).expect("int"))),
        )),
        Arc::new(Float64Array::from_iter(col(1).map(|v| v.map(double)))),
    ]
}

/// The groups' output rows (the representative's columns, then the calls' values) as the session prints them,
/// sorted.
fn rendered(
    groups: &BTreeMap<Vec<u8>, GroupState>,
    specs: &[IvmAggSpec],
    seed: u64,
    epoch: usize,
) -> Vec<Vec<String>> {
    let fields = Fields::from(vec![
        Field::new("k", A::Int32, true),
        Field::new("x", A::Float64, true),
    ]);
    let reps: Vec<&[u8]> = groups.values().map(GroupState::rep).collect();
    let cols = decode_rows(&fields, &reps).expect("RowValue v1 representatives");
    let (k, x) = (
        cols[0].as_primitive::<Int32Type>(),
        cols[1].as_primitive::<Float64Type>(),
    );
    let text = |null: bool, v: String| if null { "NULL".to_owned() } else { v };
    let mut rows: Vec<Vec<String>> = groups
        .values()
        .enumerate()
        .map(|(i, g)| {
            if x.is_valid(i) && x.value(i).is_nan() {
                assert_eq!(
                    x.value(i).to_bits(),
                    f64::NAN.to_bits(),
                    "seed {seed} epoch {epoch}: a NaN payload was emitted"
                );
            }
            let mut row = vec![
                text(k.is_null(i), k.value(i).to_string()),
                text(x.is_null(i), double_text(x.value(i))),
            ];
            for (spec, state) in specs.iter().zip(g.calls()) {
                let v = state
                    .emit(spec)
                    .unwrap_or_else(|e| panic!("seed {seed} epoch {epoch}: emit {e}"));
                row.push(render(spec, v));
            }
            row
        })
        .collect();
    rows.sort();
    rows
}

/// Applies one epoch the way `IncAggregateOp` does: the key variants first (check before emit), then each
/// touched group's Δ, then the representatives the variants report. Asserts each change's `before` is the
/// representative its group stored, and that a group leaves exactly when its key does.
fn step(
    variants: &mut KeyVariants,
    groups: &mut BTreeMap<Vec<u8>, GroupState>,
    specs: &[IvmAggSpec],
    e: &Epoch,
    ctx: &str,
) {
    let weights: Vec<i64> = e.iter().map(|(_, w)| *w).collect();
    let keys = key_columns(e);
    let delta = variants
        .prepare(&keys, &weights, LateRetraction::Error)
        .unwrap_or_else(|err| panic!("{ctx}: prepare: {err}"));
    let norms = variants
        .encoder()
        .encode(&keys, e.len())
        .unwrap_or_else(|err| panic!("{ctx}: encode: {err}"));
    let mut by_group: BTreeMap<&[u8], Vec<GroupRow>> = BTreeMap::new();
    for (norm, (row, w)) in norms.iter().zip(e) {
        by_group
            .entry(norm.as_slice())
            .or_default()
            .push((specs.iter().map(|_| row[2]).collect(), *w));
    }
    let changes = variants
        .apply(&delta)
        .unwrap_or_else(|err| panic!("{ctx}: apply: {err}"));
    for (norm, rows) in by_group {
        let rows: Vec<(&[Option<i128>], i64)> =
            rows.iter().map(|(v, w)| (v.as_slice(), *w)).collect();
        groups
            .entry(norm.to_vec())
            .or_insert_with(|| GroupState::new(specs.len()))
            .apply_delta(&rows)
            .unwrap_or_else(|err| panic!("{ctx}: group Δ {err:?}"));
    }
    for c in changes {
        let stored = groups
            .get(&c.norm_key)
            .map(|g| g.rep().to_vec())
            .filter(|r| !r.is_empty());
        assert_eq!(c.before, stored, "{ctx}: before is not the stored rep");
        match c.after {
            Some(rep) => groups
                .get_mut(&c.norm_key)
                .unwrap_or_else(|| panic!("{ctx}: a key with no group"))
                .set_rep(rep),
            None => {
                let g = groups
                    .remove(&c.norm_key)
                    .unwrap_or_else(|| panic!("{ctx}: a left key with no group"));
                assert_eq!(g.rows(), 0, "{ctx}: the key left, its group did not");
            }
        }
    }
    // A Δ that nets to zero for a key the state never held (`+r`, `-r` in one epoch) touches no variant: the
    // operator writes no group for it, so the empty group built above must never have had a representative.
    groups.retain(|_, g| {
        assert!(
            g.rows() > 0 || g.rep().is_empty(),
            "{ctx}: an emitted group is empty but kept its key"
        );
        g.rows() > 0
    });
}

/// Random weighted changes, 12 epochs per seed: the groups equal `GROUP BY k, x` of the integrated input after
/// every epoch. Asserts the float variants really shared a group and that groups really left.
#[test]
fn ivm_oracle_agg_keys() {
    let mut batch = Batch::new();
    let domains = domains();
    let specs = specs();
    let (mut collapsed, mut left) = (0_usize, 0_usize);
    for seed in seeds() {
        let mut variants =
            KeyVariants::new(1, &KEY_TYPES, VariantsState::AggKeys).expect("agg_keys state");
        let mut groups: BTreeMap<Vec<u8>, GroupState> = BTreeMap::new();
        let mut changes = Changes::new(seed, &domains);
        let mut bag = Bag::new();
        for epoch in 0..12 {
            let ctx = format!("seed {seed} epoch {epoch}");
            let e = changes.epoch(8);
            let before = groups.len();
            step(&mut variants, &mut groups, &specs, &e, &ctx);
            for (row, w) in &e {
                add(&mut bag, row, *w);
            }
            left += usize::from(groups.len() < before);
            let keys: std::collections::BTreeSet<Row> =
                bag.keys().map(|r| r[..2].to_vec()).collect();
            if groups.len() < keys.len() {
                collapsed += 1;
            }
            let expected = batch
                .run(&COLS, &bag, SELECT)
                .unwrap_or_else(|class| panic!("{ctx}: batch failed: {class}"));
            assert_eq!(
                rendered(&groups, &specs, seed, epoch),
                expected,
                "{ctx}: IncAggregateOp != GROUP BY\ninput {bag:?}"
            );
        }
    }
    if fixed_seeds() {
        assert!(collapsed > 0, "no epoch held two variants of one group key");
        assert!(left > 0, "no group left");
    }
}

/// A retraction of more than a group's key holds is `KRISHIV_IVM_LATE_RETRACTION` under every policy
/// (`agg_keys` holds no rows, so `warn_drop` cannot clamp), and the state is unchanged.
#[test]
fn ivm_oracle_agg_keys_late_retraction() {
    let late_class =
        ErrorClass::from_name("KRISHIV_IVM_LATE_RETRACTION").expect("a registered class");
    let domains = domains();
    for policy in [
        LateRetraction::Error,
        LateRetraction::FullRefresh,
        LateRetraction::WarnDrop,
    ] {
        for seed in seeds() {
            let mut rng = Rng(seed ^ 0xa66);
            let mut variants =
                KeyVariants::new(1, &KEY_TYPES, VariantsState::AggKeys).expect("agg_keys state");
            let row: Row = domains.iter().map(|d| rng.pick(d)).collect();
            let held = 1 + i64::try_from(rng.below(3)).unwrap_or(0);
            let insert: Epoch = vec![(row.clone(), held)];
            let delta = variants
                .prepare(&key_columns(&insert), &[held], policy)
                .expect("an insert");
            assert_eq!(variants.apply(&delta).expect("applied").len(), 1);
            let before: Vec<(Vec<u8>, i64)> =
                variants.rows().map(|(k, w)| (k.to_vec(), w)).collect();
            let excess = 1 + i64::try_from(rng.below(2)).unwrap_or(0);
            let late: Epoch = vec![(row.clone(), -(held + excess))];
            let e = variants
                .prepare(&key_columns(&late), &[-(held + excess)], policy)
                .err()
                .unwrap_or_else(|| panic!("seed {seed} {policy:?}: a late retraction prepared"));
            assert_eq!(e.error_class(), late_class, "seed {seed} {policy:?}: {e}");
            let after: Vec<(Vec<u8>, i64)> =
                variants.rows().map(|(k, w)| (k.to_vec(), w)).collect();
            assert_eq!(after, before, "seed {seed} {policy:?}: the state changed");
        }
    }
}
