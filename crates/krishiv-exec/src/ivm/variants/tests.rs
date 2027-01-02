// SPDX-License-Identifier: Apache-2.0
//! The variants of a key and its representative (R1): every touched key's representative before and after, the
//! `agg_keys` state name, float normalization, and an `IncAggregateOp` oracle (`KeyVariants` over `agg_keys` and
//! a [`GroupState`] per group whose representative is stored in the `agg` value): over several epochs the
//! accumulated `-1` old / `+1` new output rows equal a batch `GROUP BY` of the integrated input, the emitted key is
//! one of the group's present variants and it changes only when its own variant is gone.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, Float64Array, StringArray};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_types::parse_data_type;

use super::*;
use crate::aggregate::{AggregateExpr, AggregateFunction as F};
use crate::ivm::agg_state::{GroupState, IvmAggSpec};
use crate::ivm::testing::Lcg;
use crate::rows::row_value::decode_rows;

fn ty(s: &str) -> DataType {
    parse_data_type(s).expect("type parses")
}

fn lcase() -> KeyVariants {
    KeyVariants::new(
        4,
        &[ty("string collate utf8_lcase")],
        VariantsState::AggKeys,
    )
    .expect("state")
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn text(row: &[u8]) -> String {
    let fields = Fields::from(vec![Field::new("s", A::Utf8, true)]);
    let c = decode_rows(&fields, &[row]).expect("decodes");
    c[0].as_string::<i32>().value(0).to_owned()
}

/// (before, after) per touched key, as strings.
fn step(
    s: &mut KeyVariants,
    values: &[&str],
    weights: &[i64],
) -> Vec<(Option<String>, Option<String>)> {
    let d = s
        .prepare(&[strings(values)], weights, LateRetraction::Error)
        .expect("prepares");
    s.apply(&d)
        .expect("applies")
        .into_iter()
        .map(|c| (c.before.as_deref().map(text), c.after.as_deref().map(text)))
        .collect()
}

fn some(s: &str) -> Option<String> {
    Some(s.to_owned())
}

#[test]
fn state_names_and_no_key() {
    assert_eq!(lcase().state_name(), "agg_keys.k1.c1");
    let plain = KeyVariants::new(4, &[ty("int")], VariantsState::AggKeys).expect("state");
    assert_eq!(plain.state_name(), "agg_keys.k1");
    let e = KeyVariants::new(4, &[], VariantsState::AggKeys).expect_err("no key column");
    assert!(
        e.to_string().contains("agg_keys state of operator 4"),
        "{e}"
    );
}

/// R1 for a collated GROUP BY key: insert a smaller variant, then delete it; the representative moves only when
/// its own variant is gone, and every touched key is reported, changed or not.
#[test]
fn every_touched_key_reports_its_representative_before_and_after() {
    let mut s = lcase();
    assert_eq!(step(&mut s, &["b"], &[1]), [(None, some("b"))]);
    assert_eq!(
        step(&mut s, &["B", "c"], &[1, 1]),
        [(some("b"), some("b")), (None, some("c"))],
        "a variant sorting first keeps the representative"
    );
    assert_eq!(step(&mut s, &["B"], &[-1]), [(some("b"), some("b"))]);
    assert_eq!(
        step(&mut s, &["B", "b"], &[1, -1]),
        [(some("b"), some("B"))]
    );
    assert_eq!(
        s.rep(s.reps().next().expect("a key").0).map(text),
        some("B")
    );
    assert_eq!(
        step(&mut s, &["B", "c"], &[-1, -1]),
        [(some("B"), None), (some("c"), None)]
    );
    assert_eq!(s.rows().count() + s.reps().count(), 0);
    // A Δ that nets to zero touches nothing.
    assert_eq!(step(&mut s, &["a", "a"], &[1, -1]), []);
}

#[test]
fn group_key_floats_are_normalized() {
    let mut s = KeyVariants::new(4, &[ty("double")], VariantsState::AggKeys).expect("state");
    let x: ArrayRef = Arc::new(Float64Array::from(vec![
        -0.0,
        0.0,
        f64::from_bits(0x7ff0_0000_0000_0123),
    ]));
    let d = s
        .prepare(&[x], &[1, 1, 1], LateRetraction::Error)
        .expect("prepares");
    let fields = Fields::from(vec![Field::new("x", A::Float64, true)]);
    let reps: Vec<u64> = s
        .apply(&d)
        .expect("applies")
        .into_iter()
        .map(|c| {
            let row = c.after.expect("present");
            let col = decode_rows(&fields, &[&row]).expect("decodes");
            col[0].as_primitive::<Float64Type>().value(0).to_bits()
        })
        .collect();
    assert_eq!(reps, [0.0f64.to_bits(), 0x7ff8_0000_0000_0000]);
    assert_eq!(s.rows().map(|(_, w)| w).collect::<Vec<_>>(), [2, 1]);
}

#[test]
fn a_late_retraction_changes_nothing() {
    let mut s = lcase();
    step(&mut s, &["a"], &[1]);
    let e = s
        .prepare(&[strings(&["A"])], &[-1], LateRetraction::Error)
        .expect_err("late");
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::KrishivIvmLateRetraction
    );
    assert_eq!(s.rows().count(), 1);
    assert_eq!(s.reps().map(|(_, r)| text(r)).collect::<Vec<_>>(), ["a"]);
}

/// Review c2c204cce F2: `agg_keys` never clamps. A group holding `a` and `A` (`count(*)` 2) and the Δ `a` with
/// weight -2 would clamp `a` and pass the aggregate's row count 2 -> 0, dropping a group `agg_keys` still holds.
#[test]
fn agg_keys_refuse_a_late_variant_under_warn_drop_and_distinct_clamps_it() {
    let mut s = lcase();
    step(&mut s, &["a", "A"], &[1, 1]);
    let e = s
        .prepare(&[strings(&["a"])], &[-2], LateRetraction::WarnDrop)
        .expect_err("late under warn_drop");
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::KrishivIvmLateRetraction
    );
    assert_eq!(s.rows().count(), 2);
    assert_eq!(
        VariantsState::AggKeys.policy(LateRetraction::WarnDrop),
        LateRetraction::FullRefresh
    );

    let mut d = KeyVariants::new(
        4,
        &[ty("string collate utf8_lcase")],
        VariantsState::Distinct,
    )
    .expect("state");
    step(&mut d, &["a", "A"], &[1, 1]);
    let delta = d
        .prepare(&[strings(&["a"])], &[-2], LateRetraction::WarnDrop)
        .expect("distinct clamps under warn_drop");
    assert_eq!(delta.late_retractions_dropped(), 1);
    for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
        assert_eq!(VariantsState::Distinct.policy(policy), policy);
        assert_eq!(VariantsState::AggKeys.policy(policy), policy);
    }
}

/// One consolidated Δ row of a group: (argument values, weight).
type GroupRow<'a> = (&'a [Option<i128>], i64);

/// One `IncAggregateOp` epoch over `GROUP BY s COLLATE utf8_lcase` with `count(*)` and `sum(v)`: the `agg`
/// groups are updated from the Δ, `agg_keys` gives each touched group's representative, and the operator emits
/// `-1` (stored representative, old values) and `+1` (new representative, new values).
fn agg_epoch(
    keys: &mut KeyVariants,
    groups: &mut BTreeMap<Vec<u8>, GroupState>,
    rows: &[(&str, i64, i64)],
) -> Vec<((String, i64, i128), i64)> {
    let spec = IvmAggSpec::new(&AggregateExpr::new(F::Sum, 0, A::Int64, "v"), true).expect("spec");
    let column = strings(&rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let weights: Vec<i64> = rows.iter().map(|r| r.2).collect();
    let delta = keys
        .prepare(&[Arc::clone(&column)], &weights, LateRetraction::Error)
        .expect("prepares");
    let norm = keys.encoder().encode(&[column], rows.len()).expect("norm");
    let before: BTreeMap<Vec<u8>, GroupState> = norm
        .iter()
        .filter_map(|k| groups.get(k).map(|g| (k.clone(), g.clone())))
        .collect();
    let values: Vec<[Option<i128>; 1]> = rows.iter().map(|r| [Some(i128::from(r.1))]).collect();
    let mut per_group: BTreeMap<&[u8], Vec<GroupRow<'_>>> = BTreeMap::new();
    for ((k, v), &(_, _, w)) in norm.iter().zip(&values).zip(rows) {
        per_group.entry(k).or_default().push((v, w));
    }
    for (k, delta) in per_group {
        groups
            .entry(k.to_vec())
            .or_insert_with(|| GroupState::new(std::slice::from_ref(&spec)))
            .apply_delta(&delta)
            .expect("in range");
    }
    let row = |rep: &[u8], g: &GroupState| {
        let sum = g.calls()[0].emit(&spec).expect("emits").expect("non-null");
        (text(rep), g.rows(), sum)
    };
    let mut changes: BTreeMap<Vec<u8>, RepChange> = keys
        .apply(&delta)
        .expect("applies")
        .into_iter()
        .map(|c| (c.norm_key.clone(), c))
        .collect();
    // Every group the raw Δ touches: one whose variants net to zero keeps its representative.
    let touched: std::collections::BTreeSet<Vec<u8>> = norm.into_iter().collect();
    let mut out = Vec::new();
    for key in touched {
        let change = changes.remove(&key).unwrap_or_else(|| {
            let rep = keys.rep(&key).map(<[u8]>::to_vec);
            RepChange {
                norm_key: key,
                before: rep.clone(),
                after: rep,
            }
        });
        let old = before.get(&change.norm_key);
        assert_eq!(
            old.map(|g| g.rep().to_vec()),
            change.before,
            "the stored rep is the agg value's"
        );
        if let (Some(rep), Some(g)) = (&change.before, old) {
            out.push((row(rep, g), -1));
        }
        match change.after {
            Some(rep) => {
                let g = groups.get_mut(&change.norm_key).expect("a live group");
                g.set_rep(rep.clone());
                out.push((row(&rep, g), 1));
            }
            None => {
                let g = groups
                    .remove(&change.norm_key)
                    .expect("the group held rows");
                assert_eq!(g.rows(), 0);
            }
        }
    }
    out
}

#[test]
fn oracle_incremental_group_by_matches_the_batch_group_by() {
    const VARIANTS: [&str; 6] = ["a", "A", "b", "B", "\u{e9}", "\u{c9}"];
    for seed in 0..20u64 {
        let mut rng = Lcg(seed);
        let mut keys = lcase();
        let mut groups = BTreeMap::new();
        let mut held: Vec<(&str, i64)> = Vec::new();
        let mut output: BTreeMap<(String, i64, i128), i64> = BTreeMap::new();
        let mut last_rep: BTreeMap<String, String> = BTreeMap::new();
        for _epoch in 0..6 {
            let mut rows = Vec::new();
            for _ in 0..rng.index(8) {
                let s = VARIANTS[rng.index(VARIANTS.len())];
                let v = i64::try_from(rng.next(100)).unwrap_or(0) - 50;
                rows.push((s, v, 1));
                held.push((s, v));
            }
            for _ in 0..rng.index(5) {
                if held.is_empty() {
                    break;
                }
                let (s, v) = held.swap_remove(rng.index(held.len()));
                rows.push((s, v, -1));
            }
            for (row, w) in agg_epoch(&mut keys, &mut groups, &rows) {
                let e = output.entry(row.clone()).or_default();
                *e += w;
                if *e == 0 {
                    output.remove(&row);
                }
            }
            // The batch GROUP BY of `held`.
            let mut batch: BTreeMap<String, (i64, i128, Vec<&str>)> = BTreeMap::new();
            for &(s, v) in &held {
                let g = batch.entry(s.to_lowercase()).or_default();
                g.0 += 1;
                g.1 += i128::from(v);
                g.2.push(s);
            }
            assert_eq!(output.len(), batch.len(), "seed {seed}: one row per group");
            for ((rep, rows, sum), w) in &output {
                assert_eq!(*w, 1, "seed {seed}");
                let (n, total, present) = &batch[&rep.to_lowercase()];
                assert_eq!((rows, sum), (n, total), "seed {seed} group {rep}");
                assert!(
                    present.contains(&rep.as_str()),
                    "seed {seed}: {rep} is held"
                );
                // R1: the representative changes only when its own variant is gone.
                if let Some(prev) = last_rep.get(&rep.to_lowercase())
                    && present.contains(&prev.as_str())
                {
                    assert_eq!(prev, rep, "seed {seed}: a held representative stays");
                }
            }
            last_rep = output
                .keys()
                .map(|(rep, _, _)| (rep.to_lowercase(), rep.clone()))
                .collect();
            assert_eq!(
                groups.len(),
                batch.len(),
                "seed {seed}: no empty group is kept"
            );
        }
    }
}

#[test]
fn null_is_a_key_value() {
    let mut s = lcase();
    let x: ArrayRef = Arc::new(StringArray::from(vec![None, Some("a")]));
    let d = s
        .prepare(&[x], &[1, 1], LateRetraction::Error)
        .expect("prepares");
    let changes = s.apply(&d).expect("applies");
    assert_eq!(changes.len(), 2);
    let fields = Fields::from(vec![Field::new("s", A::Utf8, true)]);
    let first = changes[0].after.as_ref().expect("present");
    assert!(decode_rows(&fields, &[first]).expect("decodes")[0].is_null(0));
}
