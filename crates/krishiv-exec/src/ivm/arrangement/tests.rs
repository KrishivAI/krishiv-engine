// SPDX-License-Identifier: Apache-2.0
//! The join arrangement and the 2-way delta-join terms: state names, NULL keys under `=` and `<=>`, check before
//! emit under each `krishiv.ivm.lateRetraction` value, prefix probes, bit-exact rows under normalized keys,
//! collated keys, the key cap, and an oracle: over several epochs of inserts and retractions the delta-join
//! output equals `L'⋈R' − L⋈R` of a batch recompute (each pair of new rows meets exactly once).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::ErrorClass;
use krishiv_types::parse_data_type;

use super::*;
use crate::rows::row_value::decode_rows;

fn ty(s: &str) -> DataType {
    parse_data_type(s).expect("type parses")
}

fn key(s: &str, null_safe: bool) -> JoinKey {
    JoinKey {
        data_type: ty(s),
        null_safe,
    }
}

fn arrangement(input: usize, keys: &[JoinKey]) -> Arrangement {
    Arrangement::new(7, input, 0, keys).expect("arrangement")
}

fn doubles(values: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn longs(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

/// A Δ of rows `(k double, id bigint)` keyed by `k`.
fn prepare(
    a: &Arrangement,
    rows: &[(Option<f64>, i64, i64)],
    policy: LateRetraction,
) -> PreparedDelta {
    try_prepare(a, rows, policy).expect("prepares")
}

fn try_prepare(
    a: &Arrangement,
    rows: &[(Option<f64>, i64, i64)],
    policy: LateRetraction,
) -> Result<PreparedDelta> {
    let k = doubles(&rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let id = longs(&rows.iter().map(|r| r.1).collect::<Vec<_>>());
    let w: Vec<i64> = rows.iter().map(|r| r.2).collect();
    a.prepare(&[Arc::clone(&k)], &[k, id], &w, policy)
}

fn row_fields() -> Fields {
    Fields::from(vec![
        Field::new("k", A::Float64, true),
        Field::new("id", A::Int64, false),
    ])
}

/// A `RowValue` of `(k, id)` decoded to the bits of `k` and `id`.
fn decode(row: &[u8]) -> (Option<u64>, i64) {
    let columns = decode_rows(&row_fields(), &[row]).expect("decodes");
    let k = columns[0]
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("double");
    let id = columns[1]
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("bigint");
    ((!k.is_null(0)).then(|| k.value(0).to_bits()), id.value(0))
}

/// The stored rows, sorted by their bits (the state is in `norm` order: NULL, then by value).
fn stored(a: &Arrangement) -> Vec<((Option<u64>, i64), i64)> {
    let mut rows: Vec<_> = a
        .entries()
        .map(|(full, w)| {
            // The key part of a double key is 1 + 8 bytes, or 1 byte for NULL.
            let n = if full[0] == 0 { 1 } else { 9 };
            (decode(&full[n..]), w)
        })
        .collect();
    rows.sort_unstable();
    rows
}

#[test]
fn state_names_carry_input_key_and_collation() {
    assert_eq!(
        arrangement(0, &[key("bigint", false)]).state_name(),
        "arr_0_0.k1"
    );
    let collated = Arrangement::new(1, 2, 3, &[key("string collate utf8_lcase", false)]);
    assert_eq!(
        collated.map(|a| a.state_name().to_owned()).ok().as_deref(),
        Some("arr_2_3.k1.c1")
    );
}

#[test]
fn late_retraction_config_values() {
    assert_eq!(
        LateRetraction::from_config("warn_drop").ok(),
        Some(LateRetraction::WarnDrop)
    );
    assert_eq!(
        LateRetraction::from_config("error").ok(),
        Some(LateRetraction::Error)
    );
    assert_eq!(
        LateRetraction::from_config("full_refresh").ok(),
        Some(LateRetraction::FullRefresh)
    );
    assert!(LateRetraction::from_config("ignore").is_err());
}

#[test]
fn a_delta_consolidates_and_integrates_to_zero() {
    let mut a = arrangement(0, &[key("double", false)]);
    let d = prepare(
        &a,
        &[
            (Some(1.0), 1, 2),
            (Some(1.0), 1, -1),
            (Some(2.0), 2, 1),
            (Some(2.0), 2, -1),
        ],
        LateRetraction::Error,
    );
    assert_eq!(d.rows().map(|(_, _, w)| w).collect::<Vec<_>>(), [1]);
    assert!(a.integrate(&d).is_ok());
    assert_eq!(stored(&a), [((Some(1.0f64.to_bits()), 1), 1)]);
    let d = prepare(&a, &[(Some(1.0), 1, -1)], LateRetraction::Error);
    assert!(a.integrate(&d).is_ok());
    assert!(stored(&a).is_empty(), "an entry at weight 0 is deleted");
}

#[test]
fn null_equality_keys_are_dropped_and_their_retraction_is_not_late() {
    let a = arrangement(0, &[key("double", false)]);
    let d = prepare(
        &a,
        &[(None, 1, 1), (None, 2, -1), (Some(0.0), 3, 1)],
        LateRetraction::Error,
    );
    assert_eq!(d.null_keys_dropped(), 2);
    assert_eq!(d.rows().count(), 1);
}

#[test]
fn null_safe_keys_keep_null_and_match_it() {
    let keys = [key("double", true)];
    let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
    let dl = prepare(&l, &[(None, 1, 1)], LateRetraction::Error);
    let dr = prepare(
        &r,
        &[(None, 2, 1), (Some(0.0), 3, 1)],
        LateRetraction::Error,
    );
    assert_eq!(dl.null_keys_dropped(), 0);
    let out = delta_join(&mut l, &mut r, &dl, &dr).map_err(|e| e.to_string());
    let out = out.unwrap_or_default();
    assert_eq!(out.len(), 1);
    assert_eq!(
        (decode(&out[0].left), decode(&out[0].right)),
        ((None, 1), (None, 2))
    );
}

#[test]
fn a_late_retraction_fails_under_error_and_full_refresh_and_leaves_the_state() {
    let mut a = arrangement(0, &[key("double", false)]);
    let d = prepare(&a, &[(Some(1.0), 1, 1)], LateRetraction::Error);
    assert!(a.integrate(&d).is_ok());
    for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
        for rows in [
            &[(Some(1.0), 1, -2)][..],
            &[(Some(1.0), 9, -1)],
            &[(Some(5.0), 1, -1)],
        ] {
            let error = try_prepare(&a, rows, policy).err();
            assert_eq!(
                error.as_ref().map(KrishivError::error_class),
                Some(ErrorClass::KrishivIvmLateRetraction),
                "{policy:?} {rows:?}"
            );
            let message = error.map(|e| e.to_string()).unwrap_or_default();
            assert!(
                message.contains("operator 7") && message.contains("arr_0_0.k1"),
                "{message}"
            );
        }
    }
    assert_eq!(stored(&a), [((Some(1.0f64.to_bits()), 1), 1)]);
}

#[test]
fn warn_drop_clamps_a_partial_late_retraction_and_counts_the_excess() {
    let mut a = arrangement(0, &[key("double", false)]);
    let d = prepare(
        &a,
        &[(Some(1.0), 1, 1), (Some(2.0), 2, 3)],
        LateRetraction::Error,
    );
    assert!(a.integrate(&d).is_ok());
    let d = prepare(
        &a,
        &[(Some(1.0), 1, -2), (Some(2.0), 2, -1), (Some(9.0), 9, -4)],
        LateRetraction::WarnDrop,
    );
    assert_eq!(d.late_retractions_dropped(), 1 + 4);
    assert_eq!(d.rows().map(|(_, _, w)| w).collect::<Vec<_>>(), [-1, -1]);
    assert!(a.integrate(&d).is_ok());
    assert_eq!(stored(&a), [((Some(2.0f64.to_bits()), 2), 2)]);
}

#[test]
fn integrate_refuses_a_delta_prepared_against_other_state() {
    let mut a = arrangement(0, &[key("double", false)]);
    let d = prepare(&a, &[(Some(1.0), 1, 1)], LateRetraction::Error);
    let minus = prepare(&a, &[(Some(1.0), 1, 1)], LateRetraction::Error);
    assert!(a.integrate(&d).is_ok());
    let minus = PreparedDelta {
        entries: minus
            .entries
            .into_iter()
            .map(|(k, (n, w))| (k, (n, -2 * w)))
            .collect(),
        ..PreparedDelta::default()
    };
    assert!(a.integrate(&minus).is_err());
    assert_eq!(stored(&a).len(), 1);
}

#[test]
fn probes_match_normalized_keys_and_keep_rows_bit_exact() {
    let keys = [key("double", false)];
    let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
    let payload_nan = f64::from_bits(0x7ff0_0000_0000_0123);
    let dl = prepare(
        &l,
        &[
            (Some(-0.0), 1, 1),
            (Some(payload_nan), 2, 1),
            (Some(1.0), 3, 1),
        ],
        LateRetraction::Error,
    );
    let dr = prepare(
        &r,
        &[
            (Some(0.0), 10, 1),
            (Some(f64::NAN), 20, 1),
            (Some(1.5), 30, 1),
        ],
        LateRetraction::Error,
    );
    let mut out = delta_join(&mut l, &mut r, &dl, &dr).unwrap_or_default();
    out.sort();
    let pairs: BTreeMap<i64, (Option<u64>, i64)> = out
        .iter()
        .map(|j| {
            let (lk, lid) = decode(&j.left);
            (lid, (lk, decode(&j.right).1))
        })
        .collect();
    assert_eq!(pairs.len(), 2, "1.0 meets nothing");
    assert_eq!(
        pairs[&1],
        (Some((-0.0f64).to_bits()), 10),
        "-0.0 = 0.0, row kept -0.0"
    );
    assert_eq!(
        pairs[&2],
        (Some(0x7ff0_0000_0000_0123), 20),
        "NaN = NaN, payload kept"
    );
}

#[test]
fn collated_keys_join_by_collation() {
    let keys = [key("string collate utf8_lcase", false)];
    let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
    let lk = strings(&["Alpha", "beta"]);
    let rk = strings(&["ALPHA", "Beta", "gamma"]);
    let dl = l.prepare(&[Arc::clone(&lk)], &[lk], &[1, 1], LateRetraction::Error);
    let dr = r.prepare(&[Arc::clone(&rk)], &[rk], &[1, 1, 1], LateRetraction::Error);
    assert!(dl.is_ok() && dr.is_ok());
    let (dl, dr) = (dl.unwrap_or_default(), dr.unwrap_or_default());
    let out = delta_join(&mut l, &mut r, &dl, &dr).unwrap_or_default();
    // Review 0f02213b8 nit: the pairs, each row keeping its own case.
    let fields = Fields::from(vec![Field::new("k", A::Utf8, false)]);
    let text = |row: &[u8]| {
        let columns = decode_rows(&fields, &[row]).expect("decodes");
        columns[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string")
            .value(0)
            .to_owned()
    };
    let mut pairs: Vec<(String, String, i64)> = out
        .iter()
        .map(|j| (text(&j.left), text(&j.right), j.weight))
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        [
            ("Alpha".to_owned(), "ALPHA".to_owned(), 1),
            ("beta".to_owned(), "Beta".to_owned(), 1),
        ]
    );
}

/// Review 0f02213b8 F1: a `void` key column (an Arrow `NullArray`, no null buffer) is NULL in every row: under
/// `=` every row is dropped and counted, under `<=>` every row matches every other.
#[test]
fn void_keys_are_null() {
    let void = || -> ArrayRef { Arc::new(arrow_array::NullArray::new(2)) };
    let mut l = arrangement(0, &[key("void", false)]);
    let dl = l
        .prepare(&[void()], &[longs(&[1, 2])], &[1, 1], LateRetraction::Error)
        .expect("prepares");
    assert!(dl.is_empty());
    assert_eq!(dl.null_keys_dropped(), 2);
    l.integrate(&dl).expect("integrates");
    assert!(stored(&l).is_empty());

    let keys = [key("void", true)];
    let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
    let dl = l
        .prepare(&[void()], &[longs(&[1, 2])], &[1, 1], LateRetraction::Error)
        .expect("prepares");
    let dr = r
        .prepare(&[void()], &[longs(&[3, 4])], &[1, 1], LateRetraction::Error)
        .expect("prepares");
    assert_eq!(dl.null_keys_dropped(), 0);
    let out = delta_join(&mut l, &mut r, &dl, &dr).expect("joins");
    assert_eq!(out.len(), 4);
}

fn assert_overflow(result: Result<impl std::fmt::Debug>) {
    let error = result.expect_err("overflows");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmWeightOverflow);
    assert_eq!(error.sql_state(), Some("22003"));
}

/// Review 0f02213b8 F2: a weight past `i64` is `KRISHIV_IVM_WEIGHT_OVERFLOW` in the Δ's consolidation, in the
/// stored sum (refused in `prepare`, the state unchanged) and in a term's product.
#[test]
fn weights_past_i64_are_weight_overflow() {
    let keys = [key("double", false)];
    let a = arrangement(0, &keys);
    assert_overflow(try_prepare(
        &a,
        &[(Some(1.0), 1, i64::MAX), (Some(1.0), 1, 1)],
        LateRetraction::Error,
    ));

    let mut a = arrangement(0, &keys);
    let d = prepare(&a, &[(Some(1.0), 1, i64::MAX)], LateRetraction::Error);
    a.integrate(&d).expect("integrates");
    let before = stored(&a);
    assert_overflow(try_prepare(&a, &[(Some(1.0), 1, 1)], LateRetraction::Error));
    assert_eq!(stored(&a), before);
    // A retraction of the same row still prepares.
    assert!(try_prepare(&a, &[(Some(1.0), 1, -1)], LateRetraction::Error).is_ok());

    let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
    let dl = prepare(&l, &[(Some(1.0), 1, 1 << 62)], LateRetraction::Error);
    delta_join(&mut l, &mut r, &dl, &PreparedDelta::default()).expect("joins");
    let dr = prepare(&r, &[(Some(1.0), 2, 4)], LateRetraction::Error);
    let error = delta_join(&mut l, &mut r, &PreparedDelta::default(), &dr).expect_err("overflows");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmWeightOverflow);
    assert!(error.to_string().contains("arr_0_0"), "{error}");
}

/// Review 0f02213b8 P3: sides with other key types or edges are refused before anything is integrated.
#[test]
fn sides_with_other_key_tuples_are_refused() {
    let cases = [
        (key("int", false), key("bigint", false)),
        (key("double", true), key("double", false)),
    ];
    for (lk, rk) in cases {
        let (mut l, mut r) = (
            arrangement(0, std::slice::from_ref(&lk)),
            arrangement(1, std::slice::from_ref(&rk)),
        );
        let dl = PreparedDelta::default();
        let dr = PreparedDelta::default();
        let error = delta_join(&mut l, &mut r, &dl, &dr).err();
        assert_eq!(
            error.as_ref().map(KrishivError::error_class),
            Some(ErrorClass::InternalError),
            "{lk:?} {rk:?}"
        );
    }
    let mut l = arrangement(0, &[key("double", false)]);
    let mut r = arrangement(1, &[key("double", true)]);
    let dl = prepare(&l, &[(Some(1.0), 1, 1)], LateRetraction::Error);
    let dr = prepare(&r, &[(Some(1.0), 2, 1)], LateRetraction::Error);
    assert!(delta_join(&mut l, &mut r, &dl, &dr).is_err());
    assert!(
        stored(&l).is_empty() && stored(&r).is_empty(),
        "nothing integrated"
    );
    assert_eq!(l.keys(), [key("double", false)]);
}

#[test]
fn a_state_key_past_the_cap_is_refused() {
    let a = arrangement(0, &[key("bigint", false)]);
    let k = longs(&[1]);
    let big = strings(&[&"x".repeat(crate::rows::norm_key::MAX_STATE_KEY_BYTES)]);
    let error = a
        .prepare(&[Arc::clone(&k)], &[k, big], &[1], LateRetraction::Error)
        .err();
    assert_eq!(
        error.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::KrishivIvmStateKeyTooLarge)
    );
}

#[test]
fn columns_of_other_lengths_are_refused() {
    let a = arrangement(0, &[key("bigint", false)]);
    let k = longs(&[1, 2]);
    assert!(
        a.prepare(&[Arc::clone(&k)], &[k], &[1], LateRetraction::Error)
            .is_err()
    );
    let k = longs(&[1]);
    assert!(a.prepare(&[], &[k], &[1], LateRetraction::Error).is_err());
}

/// A weighted multiset of `(k, id)` rows, `k` by its bits.
type Bag = BTreeMap<(Option<u64>, i64), i64>;

/// A weighted multiset of joined (left row, right row) pairs.
type Joined = BTreeMap<((Option<u64>, i64), (Option<u64>, i64)), i64>;

/// Spark's join equality on a double key: NULL never matches under `=` and matches NULL under `<=>`; floats
/// compare normalized (`-0.0 = 0.0`, NaN = NaN).
fn keys_equal(a: Option<u64>, b: Option<u64>, null_safe: bool) -> bool {
    match (a.map(f64::from_bits), b.map(f64::from_bits)) {
        (None, None) => null_safe,
        (Some(x), Some(y)) => x == y || (x.is_nan() && y.is_nan()),
        _ => false,
    }
}

/// The batch join of two bags: ((left row, right row) → weight).
fn batch_join(l: &Bag, r: &Bag, null_safe: bool) -> Joined {
    let mut out = BTreeMap::new();
    for (&lr, &lw) in l {
        for (&rr, &rw) in r {
            if keys_equal(lr.0, rr.0, null_safe) {
                *out.entry((lr, rr)).or_insert(0) += lw * rw;
            }
        }
    }
    out
}

/// A small deterministic generator (an LCG), so the oracle needs no new dependency.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

const KEYS: [Option<u64>; 6] = [
    None,
    Some(0x0000_0000_0000_0000),
    Some(0x8000_0000_0000_0000),
    Some(0x7ff8_0000_0000_0000),
    Some(0x7ff0_0000_0000_0123),
    Some(0x3ff0_0000_0000_0000),
];

/// One epoch's Δ for a bag: inserts of new or held rows and retractions of held rows only (no late ones).
fn epoch_delta(g: &mut Lcg, bag: &Bag, ids: std::ops::Range<i64>) -> Vec<(Option<f64>, i64, i64)> {
    let mut rows = Vec::new();
    for _ in 0..12 {
        let held: Vec<_> = bag.iter().filter(|(_, w)| **w > 0).collect();
        if !held.is_empty() && g.next(3) == 0 {
            let ((k, id), w) = held[usize::try_from(g.next(held.len() as u64)).unwrap_or(0)];
            let w = -i64::try_from(g.next(u64::try_from(*w).unwrap_or(1)) + 1).unwrap_or(1);
            if !rows
                .iter()
                .any(|r: &(Option<f64>, i64, i64)| r.1 == *id && r.0.map(f64::to_bits) == *k)
            {
                rows.push((k.map(f64::from_bits), *id, w));
            }
        } else {
            let k = KEYS[usize::try_from(g.next(KEYS.len() as u64)).unwrap_or(0)];
            let id = ids.start
                + i64::try_from(g.next(u64::try_from(ids.end - ids.start).unwrap_or(1)))
                    .unwrap_or(0);
            rows.push((
                k.map(f64::from_bits),
                id,
                i64::try_from(g.next(2) + 1).unwrap_or(1),
            ));
        }
    }
    rows
}

fn apply(bag: &mut Bag, rows: &[(Option<f64>, i64, i64)], null_safe: bool) {
    for &(k, id, w) in rows {
        if k.is_none() && !null_safe {
            continue;
        }
        let e = bag.entry((k.map(f64::to_bits), id)).or_insert(0);
        *e += w;
        if *e == 0 {
            bag.remove(&(k.map(f64::to_bits), id));
        }
    }
}

#[test]
fn the_delta_join_equals_a_batch_recompute_over_epochs() {
    for null_safe in [false, true] {
        for seed in 1..=20 {
            let keys = [key("double", null_safe)];
            let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
            let (mut lb, mut rb) = (Bag::new(), Bag::new());
            let mut g = Lcg(seed);
            for epoch in 0..4 {
                let before = batch_join(&lb, &rb, null_safe);
                let dl_rows = epoch_delta(&mut g, &lb, 0..6);
                let dr_rows = epoch_delta(&mut g, &rb, 100..106);
                let dl = prepare(&l, &dl_rows, LateRetraction::Error);
                let dr = prepare(&r, &dr_rows, LateRetraction::Error);
                let out = delta_join(&mut l, &mut r, &dl, &dr).map_err(|e| e.to_string());
                assert!(out.is_ok(), "{out:?}");
                apply(&mut lb, &dl_rows, null_safe);
                apply(&mut rb, &dr_rows, null_safe);
                assert_eq!(
                    stored(&l),
                    lb.iter().map(|(k, w)| (*k, *w)).collect::<Vec<_>>()
                );
                assert_eq!(
                    stored(&r),
                    rb.iter().map(|(k, w)| (*k, *w)).collect::<Vec<_>>()
                );
                let mut expected = batch_join(&lb, &rb, null_safe);
                for (pair, w) in before {
                    *expected.entry(pair).or_insert(0) -= w;
                }
                expected.retain(|_, w| *w != 0);
                let mut got = BTreeMap::new();
                for j in out.unwrap_or_default() {
                    *got.entry((decode(&j.left), decode(&j.right))).or_insert(0) += j.weight;
                }
                got.retain(|_, w: &mut i64| *w != 0);
                assert_eq!(
                    got, expected,
                    "null_safe {null_safe} seed {seed} epoch {epoch}"
                );
            }
        }
    }
}
