// SPDX-License-Identifier: Apache-2.0
//! `RecomputeGroupsOp`'s state: state names, an oracle (over several epochs of inserts and retractions the
//! accumulated output equals a batch recompute of the integrated input), evaluation in key order rather than
//! arrival order, check before emit under each `krishiv.ivm.lateRetraction` value, NULL, `-0.0` and NaN group
//! keys, a vanishing group, an unchanged row, a global aggregate and collated group keys.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_types::parse_data_type;

use super::*;
use crate::ivm::testing::Lcg;
use crate::rows::row_value::{decode_rows, encode_row};

fn ty(s: &str) -> DataType {
    parse_data_type(s).expect("type parses")
}

fn doubles(values: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn recompute() -> RecomputeGroups {
    RecomputeGroups::new(7, &[ty("double")]).expect("state")
}

/// A Δ of rows `(g double, x double, weight)` grouped by `g`.
fn try_prepare(
    s: &RecomputeGroups,
    rows: &[(Option<f64>, Option<f64>, i64)],
    policy: LateRetraction,
) -> Result<PreparedDelta> {
    let g = doubles(&rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let x = doubles(&rows.iter().map(|r| r.1).collect::<Vec<_>>());
    let w: Vec<i64> = rows.iter().map(|r| r.2).collect();
    s.prepare(&[g], &[x], &w, policy)
}

fn prepare(
    s: &RecomputeGroups,
    rows: &[(Option<f64>, Option<f64>, i64)],
    policy: LateRetraction,
) -> PreparedDelta {
    try_prepare(s, rows, policy).expect("prepares")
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
        Field::new("first_x", A::Float64, true),
        Field::new("sum_x", A::Float64, true),
        Field::new("rows", A::Int64, false),
    ])
}

/// An input row decoded to (g, x).
fn decode_input(row: &[u8]) -> (Option<f64>, Option<f64>) {
    let columns = decode_rows(&input_fields(), &[row]).expect("decodes");
    let get = |c: &ArrayRef| {
        let a = c.as_primitive::<Float64Type>();
        (!a.is_null(0)).then(|| a.value(0))
    };
    (get(&columns[0]), get(&columns[1]))
}

/// An output row decoded to (g bits, first x bits, sum x bits, rows).
type Out = (Option<u64>, Option<u64>, Option<u64>, i64);

fn decode_output(row: &[u8]) -> Out {
    let columns = decode_rows(&output_fields(), &[row]).expect("decodes");
    let bits = |c: &ArrayRef| {
        let a = c.as_primitive::<Float64Type>();
        (!a.is_null(0)).then(|| a.value(0).to_bits())
    };
    let rows = columns[3].as_primitive::<Int64Type>().value(0);
    (
        bits(&columns[0]),
        bits(&columns[1]),
        bits(&columns[2]),
        rows,
    )
}

/// An order-dependent evaluator: the group key of the first row, `first(x)` (the first non-NULL x in the order
/// given), `sum(x)` added in that order (a float sum: the order changes its bits) and the row count. It keeps
/// the previous row's group key while that variant is still there (R1; floats normalized, so one variant).
fn evaluate(group: &Group<'_>) -> Result<Vec<u8>> {
    let mut first = None;
    let mut sum: Option<f64> = None;
    let mut rows = 0_i64;
    let mut g = None;
    for (row, w) in &group.rows {
        let (rg, x) = decode_input(row);
        g = g.or(Some(rg));
        for _ in 0..*w {
            rows += 1;
            if let Some(x) = x {
                first = first.or(Some(x));
                sum = Some(sum.unwrap_or(0.0) + x);
            }
        }
    }
    let columns: Vec<ArrayRef> = vec![
        doubles(&[g.flatten()]),
        doubles(&[first]),
        doubles(&[sum]),
        Arc::new(Int64Array::from(vec![rows])),
    ];
    let mut out = Vec::new();
    encode_row(&columns, 0, &mut out).map_err(|e| internal(e.to_string()))?;
    Ok(out)
}

fn apply(s: &mut RecomputeGroups, delta: &PreparedDelta) -> Vec<(Out, i64)> {
    s.apply(delta, false, evaluate)
        .expect("applies")
        .into_iter()
        .map(|o| (decode_output(&o.row), o.weight))
        .collect()
}

#[test]
fn state_names() {
    let s = recompute();
    assert_eq!(
        (s.groups_state_name(), s.out_state_name()),
        ("groups.k1", "out.k1")
    );
    let collated = RecomputeGroups::new(7, &[ty("string collate utf8_lcase")]).expect("state");
    assert_eq!(
        (collated.groups_state_name(), collated.out_state_name()),
        ("groups.k1.c1", "out.k1.c1")
    );
    assert!(RecomputeGroups::new(7, &[ty("variant")]).is_err());
}

#[test]
fn columns_that_do_not_match_are_refused() {
    let s = recompute();
    let g = doubles(&[Some(1.0)]);
    let x = doubles(&[Some(1.0), Some(2.0)]);
    let error = s
        .prepare(&[Arc::clone(&g)], &[x], &[1], LateRetraction::Error)
        .err();
    assert_eq!(
        error.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::InternalError)
    );
    assert!(s.prepare(&[], &[g], &[1], LateRetraction::Error).is_err());
}

#[test]
fn a_group_emits_its_row_then_retracts_it_when_it_changes_or_vanishes() {
    let mut s = recompute();
    let d = prepare(
        &s,
        &[(Some(1.0), Some(2.0), 1), (Some(1.0), Some(3.0), 1)],
        LateRetraction::Error,
    );
    let one = Some(1.0_f64.to_bits());
    assert_eq!(
        apply(&mut s, &d),
        [(
            (one, Some(2.0_f64.to_bits()), Some(5.0_f64.to_bits()), 2),
            1
        )]
    );
    let d = prepare(&s, &[(Some(1.0), Some(2.0), -1)], LateRetraction::Error);
    assert_eq!(
        apply(&mut s, &d),
        [
            (
                (one, Some(2.0_f64.to_bits()), Some(5.0_f64.to_bits()), 2),
                -1
            ),
            (
                (one, Some(3.0_f64.to_bits()), Some(3.0_f64.to_bits()), 1),
                1
            ),
        ]
    );
    let d = prepare(&s, &[(Some(1.0), Some(3.0), -1)], LateRetraction::Error);
    assert_eq!(
        apply(&mut s, &d),
        [(
            (one, Some(3.0_f64.to_bits()), Some(3.0_f64.to_bits()), 1),
            -1
        )],
        "a vanished group emits only its retraction"
    );
    assert_eq!(s.groups().count() + s.out().count(), 0);
}

#[test]
fn an_unchanged_row_emits_nothing() {
    let mut s = RecomputeGroups::new(7, &[ty("bigint")]).expect("state");
    let g: ArrayRef = Arc::new(Int64Array::from(vec![1, 1]));
    let x = doubles(&[Some(1.0), Some(1.0)]);
    let d = s
        .prepare(&[g], &[x], &[1, -1], LateRetraction::Error)
        .expect("prepares");
    assert!(d.is_empty(), "+1 and -1 of one row consolidate away");
    let first_only = |group: &Group<'_>| Ok(group.rows[0].0.to_vec());
    assert!(s.apply(&d, false, first_only).expect("applies").is_empty());
    let g: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let d = s
        .prepare(
            &[Arc::clone(&g)],
            &[doubles(&[Some(1.0)])],
            &[1],
            LateRetraction::Error,
        )
        .expect("prepares");
    assert_eq!(s.apply(&d, false, first_only).expect("applies").len(), 1);
    // A row sorting after the first one (`RowValue` doubles are little-endian: 1.5 after 1.0): the evaluator's row is
    // unchanged, nothing is emitted.
    let d = s
        .prepare(&[g], &[doubles(&[Some(1.5)])], &[1], LateRetraction::Error)
        .expect("prepares");
    assert_eq!(s.apply(&d, false, first_only).expect("applies"), []);
    assert_eq!(s.groups().count(), 2);
}

#[test]
fn null_group_key_is_a_group_and_float_keys_are_normalized() {
    let mut s = recompute();
    let payload = f64::from_bits(0x7ff0_0000_0000_0123);
    let d = prepare(
        &s,
        &[
            (None, Some(1.0), 1),
            (Some(-0.0), Some(-0.0), 1),
            (Some(0.0), Some(1.0), 1),
            (Some(payload), Some(1.0), 1),
            (Some(f64::NAN), Some(2.0), 1),
        ],
        LateRetraction::Error,
    );
    let out = apply(&mut s, &d);
    let groups: Vec<(Option<u64>, i64)> = out.iter().map(|((g, _, _, n), _)| (*g, *n)).collect();
    assert_eq!(
        groups,
        [
            (None, 1),
            (Some(0.0_f64.to_bits()), 2),
            (Some(0x7ff8_0000_0000_0000), 2)
        ],
        "NULL is a group; -0.0 and 0.0 one group; NaNs one group, emitted canonical"
    );
    // The argument keeps -0.0: the zero group's first x is -0.0 or 1.0 in key order, never a normalized 0.0.
    let zero = out
        .iter()
        .find(|((g, ..), _)| *g == Some(0.0_f64.to_bits()))
        .map(|((_, first, ..), _)| *first);
    assert!(
        zero == Some(Some((-0.0_f64).to_bits())) || zero == Some(Some(1.0_f64.to_bits())),
        "{zero:?}"
    );
    // A retraction of the NaN group through another payload finds the stored row.
    let d = prepare(&s, &[(Some(payload), Some(2.0), -1)], LateRetraction::Error);
    assert_eq!(apply(&mut s, &d).len(), 2);
}

#[test]
fn rows_are_evaluated_in_key_order_not_arrival_order() {
    let rows: Vec<(Option<f64>, Option<f64>, i64)> = [0.1, 1e16, -1e16, 0.2, 3.0, 0.3]
        .iter()
        .map(|&x| (Some(1.0), Some(x), 1))
        .collect();
    let mut reversed = rows.clone();
    reversed.reverse();
    let mut a = recompute();
    let d = prepare(&a, &rows, LateRetraction::Error);
    let out_a = apply(&mut a, &d);
    // The same multiset in another order and over three epochs.
    let mut b = recompute();
    for chunk in reversed.chunks(2) {
        let d = prepare(&b, chunk, LateRetraction::Error);
        apply(&mut b, &d);
    }
    let stored = |s: &RecomputeGroups| {
        s.out()
            .map(|(_, row)| decode_output(row))
            .collect::<Vec<_>>()
    };
    assert_eq!(stored(&a), stored(&b));
    assert_eq!(out_a.len(), 1);
}

#[test]
fn late_retractions_follow_the_policy() {
    for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
        let mut s = recompute();
        let d = prepare(&s, &[(Some(1.0), Some(1.0), 1)], policy);
        apply(&mut s, &d);
        let error = try_prepare(
            &s,
            &[(Some(1.0), Some(1.0), -2), (Some(2.0), Some(1.0), -1)],
            policy,
        )
        .err();
        assert_eq!(
            error.as_ref().map(KrishivError::error_class),
            Some(ErrorClass::KrishivIvmLateRetraction),
            "{policy:?}"
        );
        assert_eq!((s.groups().count(), s.out().count()), (1, 1));
    }
    let mut s = recompute();
    let d = prepare(&s, &[(Some(1.0), Some(1.0), 1)], LateRetraction::WarnDrop);
    apply(&mut s, &d);
    let d = prepare(
        &s,
        &[(Some(1.0), Some(1.0), -3), (Some(2.0), Some(1.0), -1)],
        LateRetraction::WarnDrop,
    );
    assert_eq!(
        d.late_retractions_dropped(),
        3,
        "excess 2 plus the row never held"
    );
    let out = apply(&mut s, &d);
    assert_eq!(out.iter().map(|(_, w)| w).collect::<Vec<_>>(), [&-1]);
    assert_eq!(s.groups().count() + s.out().count(), 0);
}

#[test]
fn weight_overflow_is_its_class() {
    let mut s = recompute();
    let d = prepare(
        &s,
        &[(Some(1.0), Some(1.0), i64::MAX)],
        LateRetraction::Error,
    );
    // `evaluate` walks each unit of weight: integrate with an evaluator that does not.
    s.apply(&d, false, |group| Ok(group.norm_key.to_vec()))
        .expect("applies");
    let error = try_prepare(&s, &[(Some(1.0), Some(1.0), 1)], LateRetraction::Error).err();
    assert_eq!(
        error.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::KrishivIvmWeightOverflow)
    );
}

#[test]
fn a_global_aggregate_is_evaluated_over_no_rows() {
    let mut s = RecomputeGroups::new(7, &[]).expect("state");
    let count = count_rows;
    let x = doubles(&[Some(1.0), Some(2.0)]);
    let d = s
        .prepare(&[], &[Arc::clone(&x)], &[1, 1], LateRetraction::Error)
        .expect("prepares");
    assert_eq!(s.apply(&d, false, count).expect("applies").len(), 1);
    let d = s
        .prepare(&[], &[x], &[-1, -1], LateRetraction::Error)
        .expect("prepares");
    let out = s.apply(&d, false, count).expect("applies");
    assert_eq!(
        out.iter().map(|o| o.weight).collect::<Vec<_>>(),
        [-1, 1],
        "the global row over no input replaces the old one"
    );
    assert_eq!((s.groups().count(), s.out().count()), (0, 1));
}

/// Counts a group's rows as one `bigint` output row.
fn count_rows(group: &Group<'_>) -> Result<Vec<u8>> {
    let n: i64 = group.rows.iter().map(|(_, w)| w).sum();
    let mut out = Vec::new();
    encode_row(
        &[Arc::new(Int64Array::from(vec![n])) as ArrayRef],
        0,
        &mut out,
    )
    .map_err(|e| internal(e.to_string()))?;
    Ok(out)
}

#[test]
fn the_owner_of_the_global_group_emits_its_row_over_an_empty_source() {
    let mut s = RecomputeGroups::new(7, &[]).expect("state");
    let empty = s
        .prepare(&[], &[doubles(&[])], &[], LateRetraction::Error)
        .expect("prepares");
    assert_eq!(
        s.apply(&empty, false, count_rows).expect("applies"),
        [],
        "a task that does not own kg(()) emits nothing"
    );
    let out = s.apply(&empty, true, count_rows).expect("applies");
    assert_eq!(out.iter().map(|o| o.weight).collect::<Vec<_>>(), [1]);
    let zero = count_rows(&Group {
        norm_key: &[],
        rows: Vec::new(),
        previous: None,
    })
    .expect("evaluates");
    assert_eq!(out[0].row, zero, "epoch 0 over no rows");
    assert_eq!(s.out().collect::<Vec<_>>(), [(&[][..], zero.as_slice())]);
    assert_eq!(
        s.apply(&empty, true, count_rows).expect("applies"),
        [],
        "a second empty epoch emits nothing"
    );
    let d = s
        .prepare(&[], &[doubles(&[Some(1.0)])], &[1], LateRetraction::Error)
        .expect("prepares");
    let out = s.apply(&d, true, count_rows).expect("applies");
    assert_eq!(out.iter().map(|o| o.weight).collect::<Vec<_>>(), [-1, 1]);
    assert_eq!(out[0].row, zero);
}

#[test]
fn touch_global_on_a_keyed_state_is_internal() {
    let mut s = recompute();
    let d = prepare(&s, &[], LateRetraction::Error);
    let error = s.apply(&d, true, evaluate).err();
    assert_eq!(
        error.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::InternalError)
    );
}

#[test]
fn collated_group_keys_keep_their_variants_and_the_previous_row() {
    let mut s = RecomputeGroups::new(7, &[ty("string collate utf8_lcase")]).expect("state");
    let fields = Fields::from(vec![Field::new("g", A::Utf8, true)]);
    // Keeps the previous representative while its variant is still a row (R1), else the first in key order.
    let representative = |group: &Group<'_>| {
        let variants: Vec<&[u8]> = group.rows.iter().map(|(r, _)| *r).collect();
        Ok(match group.previous {
            Some(p) if variants.contains(&p) => p.to_vec(),
            _ => variants[0].to_vec(),
        })
    };
    let step = |s: &mut RecomputeGroups, values: &[&str], weights: &[i64]| {
        let g: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
        let d = s
            .prepare(&[g], &[], weights, LateRetraction::Error)
            .expect("prepares");
        s.apply(&d, false, representative)
            .expect("applies")
            .into_iter()
            .map(|o| {
                let c = decode_rows(&fields, &[&o.row]).expect("decodes");
                (c[0].as_string::<i32>().value(0).to_owned(), o.weight)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(step(&mut s, &["b"], &[1]), [("b".to_owned(), 1)]);
    assert_eq!(
        step(&mut s, &["B"], &[1]),
        [],
        "a variant sorting first changes nothing"
    );
    assert_eq!(
        step(&mut s, &["b"], &[-1]),
        [("b".to_owned(), -1), ("B".to_owned(), 1)]
    );
    assert_eq!(s.groups().count(), 1);
}

const GROUPS: [Option<f64>; 5] = [None, Some(-0.0), Some(0.0), Some(1.5), Some(f64::NAN)];
const ARGS: [Option<f64>; 5] = [None, Some(-0.0), Some(0.1), Some(1e16), Some(-1e16)];

#[test]
fn oracle_matches_a_batch_recompute_of_the_integrated_input() {
    for seed in 1..=20 {
        let mut s = recompute();
        let mut g = Lcg(seed);
        // The integrated input as (group index, arg index) → weight, and the emitted output, consolidated.
        let mut input: BTreeMap<(usize, usize), i64> = BTreeMap::new();
        let mut sink: BTreeMap<Out, i64> = BTreeMap::new();
        for epoch in 0..4 {
            let mut rows = Vec::new();
            for _ in 0..g.next(8) + 1 {
                let (gi, ai) = (
                    usize::try_from(g.next(5)).expect("small"),
                    usize::try_from(g.next(5)).expect("small"),
                );
                let held = input.get(&(gi, ai)).copied().unwrap_or(0);
                let w = if held > 0 && g.next(2) == 0 { -1 } else { 1 };
                *input.entry((gi, ai)).or_insert(0) += w;
                rows.push((GROUPS[gi], ARGS[ai], w));
            }
            input.retain(|_, w| *w != 0);
            let d = prepare(&s, &rows, LateRetraction::Error);
            for (row, w) in apply(&mut s, &d) {
                *sink.entry(row).or_insert(0) += w;
            }
            sink.retain(|_, w| *w != 0);
            // The batch recompute: a fresh state given the whole integrated input at once.
            let mut batch = recompute();
            let all: Vec<_> = input
                .iter()
                .map(|(&(gi, ai), &w)| (GROUPS[gi], ARGS[ai], w))
                .collect();
            let d = prepare(&batch, &all, LateRetraction::Error);
            let expected: BTreeMap<Out, i64> = apply(&mut batch, &d).into_iter().collect();
            assert_eq!(sink, expected, "seed {seed} epoch {epoch}");
            assert!(sink.values().all(|w| *w == 1), "seed {seed} epoch {epoch}");
        }
    }
}
