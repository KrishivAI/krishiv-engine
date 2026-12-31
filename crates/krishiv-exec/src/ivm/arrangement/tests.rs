// SPDX-License-Identifier: Apache-2.0
//! The join arrangement and the n-way delta-join terms: state names, NULL keys under `=` and `<=>`, check before
//! emit under each `krishiv.ivm.lateRetraction` value, prefix probes, bit-exact rows under normalized keys,
//! collated keys, the key cap, and an oracle: over several epochs of inserts and retractions the delta-join
//! output equals `L'⋈R' − L⋈R` of a batch recompute (each pair of new rows meets exactly once), and the 3-way
//! output on one key equals `A'⋈B'⋈C' − A⋈B⋈C` under every probe order; and a chain of two 2-way links on two
//! keys (`A ⋈_a B ⋈_b C`, link 1's output arranged by link 2 through [`joined_columns`]) equals the same batch
//! recompute, with link 2's left arrangement holding `A'⋈B'` (commit 6c).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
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

/// The 2-way delta join: left probes first.
fn join2(
    l: &mut Arrangement,
    r: &mut Arrangement,
    dl: &PreparedDelta,
    dr: &PreparedDelta,
) -> Result<Vec<JoinedRow>> {
    delta_join(&mut [l, r], &[dl, dr], &[0, 1])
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
    let out = join2(&mut l, &mut r, &dl, &dr).map_err(|e| e.to_string());
    let out = out.unwrap_or_default();
    assert_eq!(out.len(), 1);
    assert_eq!(
        (decode(&out[0].rows[0]), decode(&out[0].rows[1])),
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
    let mut out = join2(&mut l, &mut r, &dl, &dr).unwrap_or_default();
    out.sort();
    let pairs: BTreeMap<i64, (Option<u64>, i64)> = out
        .iter()
        .map(|j| {
            let (lk, lid) = decode(&j.rows[0]);
            (lid, (lk, decode(&j.rows[1]).1))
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
    let out = join2(&mut l, &mut r, &dl, &dr).unwrap_or_default();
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
        .map(|j| (text(&j.rows[0]), text(&j.rows[1]), j.weight))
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
    let out = join2(&mut l, &mut r, &dl, &dr).expect("joins");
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
    join2(&mut l, &mut r, &dl, &PreparedDelta::default()).expect("joins");
    let dr = prepare(&r, &[(Some(1.0), 2, 4)], LateRetraction::Error);
    let error = join2(&mut l, &mut r, &PreparedDelta::default(), &dr).expect_err("overflows");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmWeightOverflow);
    assert!(error.to_string().contains("arr_0_0"), "{error}");
}

/// Review of #1799: a pair that one term inserts and another deletes is in neither snapshot, so it is not in the
/// output; one the terms change by different amounts is there once, with its net weight.
#[test]
fn a_pair_two_terms_meet_is_returned_once_with_its_net_weight() {
    let keys = [key("double", false)];
    for (stored_copies, change, net) in [(1, -1, None), (3, -1, Some(2)), (1, 2, Some(3))] {
        let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
        let dr = prepare(&r, &[(Some(1.0), 2, stored_copies)], LateRetraction::Error);
        join2(&mut l, &mut r, &PreparedDelta::default(), &dr).expect("joins");
        let dl = prepare(&l, &[(Some(1.0), 1, 1)], LateRetraction::Error);
        let dr = prepare(&r, &[(Some(1.0), 2, change)], LateRetraction::Error);
        let out = join2(&mut l, &mut r, &dl, &dr).expect("joins");
        let weights: Vec<i64> = out.iter().map(|row| row.weight).collect();
        assert_eq!(weights, Vec::from_iter(net), "{stored_copies} {change}");
    }
}

/// Two terms whose weights fit but whose sum does not are `KRISHIV_IVM_WEIGHT_OVERFLOW`.
#[test]
fn a_net_weight_past_i64_is_weight_overflow() {
    let keys = [key("double", false)];
    let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
    let dr = prepare(&r, &[(Some(1.0), 2, 1 << 61)], LateRetraction::Error);
    join2(&mut l, &mut r, &PreparedDelta::default(), &dr).expect("joins");
    let dl = prepare(&l, &[(Some(1.0), 1, 2)], LateRetraction::Error);
    let dr = prepare(&r, &[(Some(1.0), 2, 1 << 61)], LateRetraction::Error);
    assert_overflow(join2(&mut l, &mut r, &dl, &dr));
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
        let error = join2(&mut l, &mut r, &dl, &dr).err();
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
    assert!(join2(&mut l, &mut r, &dl, &dr).is_err());
    assert!(
        stored(&l).is_empty() && stored(&r).is_empty(),
        "nothing integrated"
    );
    assert_eq!(l.keys(), [key("double", false)]);
    // Every input is compared with input 0, not only the first two.
    let mut a = arrangement(0, &[key("double", false)]);
    let mut b = arrangement(1, &[key("double", false)]);
    let mut c = arrangement(2, &[key("bigint", false)]);
    let d = PreparedDelta::default();
    let error = delta_join(&mut [&mut a, &mut b, &mut c], &[&d, &d, &d], &[0, 1, 2]).err();
    assert_eq!(
        error.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::InternalError)
    );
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
                let out = join2(&mut l, &mut r, &dl, &dr).map_err(|e| e.to_string());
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
                    *got.entry((decode(&j.rows[0]), decode(&j.rows[1])))
                        .or_insert(0) += j.weight;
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

/// Review 717edb226: key types that differ only in nested nullability or field-name case give the same
/// `norm v1` bytes and join (Spark's `sameType`, no cast); a collation or an edge still differs.
#[test]
fn struct_keys_that_differ_only_in_nullability_or_name_case_join() {
    let s = |ty_text: &str| key(ty_text, false);
    let x: ArrayRef = Arc::new(arrow_array::StructArray::from(vec![(
        Arc::new(Field::new("x", A::Int32, true)),
        Arc::new(arrow_array::Int32Array::from(vec![1])) as ArrayRef,
    )]));
    for other in ["struct<x:int not null>", "struct<X:int>"] {
        let mut l = arrangement(0, &[s("struct<x:int>")]);
        let mut r = arrangement(1, &[s(other)]);
        let dl = l
            .prepare(
                &[Arc::clone(&x)],
                &[longs(&[1])],
                &[1],
                LateRetraction::Error,
            )
            .expect("prepares");
        let dr = r
            .prepare(
                &[Arc::clone(&x)],
                &[longs(&[2])],
                &[1],
                LateRetraction::Error,
            )
            .expect("prepares");
        let out = join2(&mut l, &mut r, &dl, &dr).map_err(|e| e.to_string());
        assert_eq!(out.map(|o| o.len()), Ok(1), "{other}");
    }
    let cases = [
        (
            key("string", false),
            key("string collate utf8_lcase", false),
        ),
        (key("struct<x:int>", false), key("struct<x:bigint>", false)),
        (key("struct<x:int>", true), key("struct<x:int>", false)),
    ];
    for (lk, rk) in cases {
        assert!(
            !same_key_tuple(std::slice::from_ref(&lk), std::slice::from_ref(&rk)),
            "{lk:?} {rk:?}"
        );
    }
}

#[test]
fn inputs_deltas_and_probe_orders_that_do_not_match_are_refused() {
    let keys = [key("double", false)];
    let (mut a, mut b, mut c) = (
        arrangement(0, &keys),
        arrangement(1, &keys),
        arrangement(2, &keys),
    );
    let d = prepare(&a, &[(Some(1.0), 1, 1)], LateRetraction::Error);
    let e = PreparedDelta::default();
    let refused = |r: Result<Vec<JoinedRow>>| {
        assert_eq!(
            r.err().as_ref().map(KrishivError::error_class),
            Some(ErrorClass::InternalError)
        );
    };
    refused(delta_join(&mut [&mut a], &[&d], &[0]));
    refused(delta_join(&mut [&mut a, &mut b], &[&d], &[0, 1]));
    refused(delta_join(
        &mut [&mut a, &mut b, &mut c],
        &[&d, &e, &e],
        &[0, 1],
    ));
    refused(delta_join(
        &mut [&mut a, &mut b, &mut c],
        &[&d, &e, &e],
        &[0, 1, 1],
    ));
    refused(delta_join(
        &mut [&mut a, &mut b, &mut c],
        &[&d, &e, &e],
        &[0, 1, 3],
    ));
    assert!(stored(&a).is_empty(), "nothing integrated");
    let out = delta_join(&mut [&mut a, &mut b, &mut c], &[&d, &e, &e], &[2, 0, 1]);
    assert_eq!(out.map(|o| o.len()).ok(), Some(0));
    assert_eq!(stored(&a).len(), 1);
}

/// A weighted multiset of joined (a, b, c) rows.
type Joined3 = BTreeMap<[(Option<u64>, i64); 3], i64>;

fn batch_join3(bags: &[Bag; 3], null_safe: bool) -> Joined3 {
    let mut out = BTreeMap::new();
    for (&a, &wa) in &bags[0] {
        for (&b, &wb) in &bags[1] {
            for (&c, &wc) in &bags[2] {
                if keys_equal(a.0, b.0, null_safe) && keys_equal(b.0, c.0, null_safe) {
                    *out.entry([a, b, c]).or_insert(0) += wa * wb * wc;
                }
            }
        }
    }
    out
}

#[test]
fn the_three_way_delta_join_on_one_key_equals_a_batch_recompute_under_every_probe_order() {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for null_safe in [false, true] {
        for (seed, order) in (1..=18).zip(orders.iter().cycle()) {
            let keys = [key("double", null_safe)];
            let mut arr = [0, 1, 2].map(|i| arrangement(i, &keys));
            let mut bags: [Bag; 3] = Default::default();
            let mut g = Lcg(seed);
            for epoch in 0..4 {
                let before = batch_join3(&bags, null_safe);
                let rows: Vec<_> = (0..3_i64)
                    .zip(&bags)
                    .map(|(i, bag)| epoch_delta(&mut g, bag, i * 100..i * 100 + 4))
                    .collect();
                let deltas: Vec<_> = arr
                    .iter()
                    .zip(&rows)
                    .map(|(a, r)| prepare(a, r, LateRetraction::Error))
                    .collect();
                let [a, b, c] = &mut arr;
                let out = delta_join(&mut [a, b, c], &[&deltas[0], &deltas[1], &deltas[2]], order)
                    .map_err(|e| e.to_string());
                assert!(out.is_ok(), "{out:?}");
                for (bag, r) in bags.iter_mut().zip(&rows) {
                    apply(bag, r, null_safe);
                }
                for (a, bag) in arr.iter().zip(&bags) {
                    assert_eq!(
                        stored(a),
                        bag.iter().map(|(k, w)| (*k, *w)).collect::<Vec<_>>()
                    );
                }
                let mut expected = batch_join3(&bags, null_safe);
                for (tuple, w) in before {
                    *expected.entry(tuple).or_insert(0) -= w;
                }
                expected.retain(|_, w| *w != 0);
                let mut got = BTreeMap::new();
                for j in out.unwrap_or_default() {
                    let tuple = [decode(&j.rows[0]), decode(&j.rows[1]), decode(&j.rows[2])];
                    *got.entry(tuple).or_insert(0) += j.weight;
                }
                got.retain(|_, w: &mut i64| *w != 0);
                assert_eq!(
                    got, expected,
                    "null_safe {null_safe} seed {seed} order {order:?} epoch {epoch}"
                );
            }
        }
    }
}

/// Commit 6c: a link's output decodes to each input's columns in input order, with the weights.
#[test]
fn joined_columns_decode_each_input_in_order() {
    let keys = [key("double", false)];
    let (mut l, mut r) = (arrangement(0, &keys), arrangement(1, &keys));
    let dl = prepare(
        &l,
        &[(Some(1.0), 1, 2), (Some(-0.0), 2, 1)],
        LateRetraction::Error,
    );
    let dr = prepare(
        &r,
        &[(Some(0.0), 10, 3), (Some(1.0), 11, 1)],
        LateRetraction::Error,
    );
    let out = join2(&mut l, &mut r, &dl, &dr).expect("joins");
    let (columns, weights) =
        joined_columns(&out, &[&l, &r], &[row_fields(), row_fields()], 5).expect("decodes");
    assert_eq!(columns.len(), 4);
    assert_eq!(weights, out.iter().map(|j| j.weight).collect::<Vec<_>>());
    let mut got: Vec<_> = (0..weights.len())
        .map(|i| {
            let bits = |c: &ArrayRef| {
                let c = c.as_any().downcast_ref::<Float64Array>().expect("double");
                c.value(i).to_bits()
            };
            let id = |c: &ArrayRef| {
                c.as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("bigint")
                    .value(i)
            };
            (
                bits(&columns[0]),
                id(&columns[1]),
                bits(&columns[2]),
                id(&columns[3]),
                weights[i],
            )
        })
        .collect();
    got.sort_unstable();
    // -0.0 meets 0.0 under the normalized key; each side keeps its own bits.
    let mut expected = vec![
        (1.0_f64.to_bits(), 1, 1.0_f64.to_bits(), 11, 2),
        ((-0.0_f64).to_bits(), 2, 0.0_f64.to_bits(), 10, 3),
    ];
    expected.sort_unstable();
    assert_eq!(got, expected);
    let (empty, no_weights) =
        joined_columns(&[], &[&l, &r], &[row_fields(), row_fields()], 5).expect("empty");
    assert_eq!(empty.iter().map(Array::len).collect::<Vec<_>>(), [0; 4]);
    assert!(no_weights.is_empty());
}

/// Commit 6c: a stored row that does not decode is `KRISHIV_IVM_STATE_CORRUPT` of its input's arrangement;
/// row types or joined rows that do not match the inputs are internal errors.
#[test]
fn joined_columns_refuse_corrupt_rows_and_mismatched_inputs() {
    let keys = [key("double", false)];
    let (l, r) = (arrangement(0, &keys), arrangement(1, &keys));
    let good = encode_one(Some(1.0), 1);
    let corrupt = JoinedRow {
        rows: vec![good.clone(), vec![0x02]],
        weight: 1,
    };
    let error = joined_columns(&[corrupt], &[&l, &r], &[row_fields(), row_fields()], 17)
        .expect_err("corrupt");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmStateCorrupt);
    let text = error.to_string();
    for part in ["arr_1_0.k1", "operator 7", "key group 17"] {
        assert!(text.contains(part), "{part} in {text}");
    }
    let short = JoinedRow {
        rows: vec![good.clone()],
        weight: 1,
    };
    for (rows, fields) in [
        (vec![short], vec![row_fields(), row_fields()]),
        (
            vec![JoinedRow {
                rows: vec![good.clone(), good],
                weight: 1,
            }],
            vec![row_fields()],
        ),
    ] {
        assert_eq!(
            joined_columns(&rows, &[&l, &r], &fields, 0)
                .err()
                .map(|e| e.error_class()),
            Some(ErrorClass::InternalError)
        );
    }
}

/// Review 34605bb6d nit 2: a row type with no `RowValue` encoding is a caller bug, never corrupt state.
#[test]
fn joined_columns_refuse_an_unencodable_row_type_as_internal() {
    let keys = [key("double", false)];
    let (l, r) = (arrangement(0, &keys), arrangement(1, &keys));
    let good = encode_one(Some(1.0), 1);
    let rows = [JoinedRow {
        rows: vec![good.clone(), good],
        weight: 1,
    }];
    let dictionary = Fields::from(vec![Field::new(
        "k",
        A::Dictionary(Box::new(A::Int32), Box::new(A::Utf8)),
        true,
    )]);
    let error =
        joined_columns(&rows, &[&l, &r], &[row_fields(), dictionary], 3).expect_err("unencodable");
    assert_eq!(error.error_class(), ErrorClass::InternalError);
    assert!(error.to_string().contains("arr_1_0.k1"), "{error}");
}

/// A `RowValue` of one `(k, id)` row, through an arrangement's own encoding.
fn encode_one(k: Option<f64>, id: i64) -> Vec<u8> {
    let a = arrangement(0, &[key("double", true)]);
    let d = prepare(&a, &[(k, id, 1)], LateRetraction::Error);
    let (_, row, _) = d.rows().next().expect("one row");
    row.to_vec()
}

/// A B row `(a, b, id)`, the two key columns by their bits.
type BRow = (Option<u64>, Option<u64>, i64);

fn b_fields() -> Fields {
    Fields::from(vec![
        Field::new("a", A::Float64, true),
        Field::new("b", A::Float64, true),
        Field::new("id", A::Int64, false),
    ])
}

/// Link 1's output row type: A's fields, then B's.
fn link_fields() -> Fields {
    row_fields()
        .iter()
        .chain(b_fields().iter())
        .cloned()
        .collect()
}

/// One epoch's Δ for B: inserts and retractions of held rows only.
fn b_delta(g: &mut Lcg, bag: &BTreeMap<BRow, i64>) -> Vec<(BRow, i64)> {
    let mut rows: Vec<(BRow, i64)> = Vec::new();
    for _ in 0..8 {
        let held: Vec<_> = bag.iter().filter(|(_, w)| **w > 0).collect();
        if !held.is_empty() && g.next(3) == 0 {
            let (row, w) = held[usize::try_from(g.next(held.len() as u64)).unwrap_or(0)];
            if !rows.iter().any(|(r, _)| r == row) {
                rows.push((
                    *row,
                    -i64::try_from(g.next(u64::try_from(*w).unwrap_or(1)) + 1).unwrap_or(1),
                ));
            }
        } else {
            let pick = |g: &mut Lcg| KEYS[usize::try_from(g.next(KEYS.len() as u64)).unwrap_or(0)];
            let row = (
                pick(g),
                pick(g),
                200 + i64::try_from(g.next(4)).unwrap_or(0),
            );
            rows.push((row, i64::try_from(g.next(2) + 1).unwrap_or(1)));
        }
    }
    rows
}

/// A weighted multiset of chained (a row, b row, c row) tuples.
type Chained = BTreeMap<((Option<u64>, i64), BRow, (Option<u64>, i64)), i64>;

/// The batch chain `A ⋈_{A.k = B.a} B ⋈_{B.b = C.k} C`: ((a row, b row, c row) → weight).
fn batch_chain(a: &Bag, b: &BTreeMap<BRow, i64>, c: &Bag, null_safe: [bool; 2]) -> Chained {
    let mut out = BTreeMap::new();
    for (&ar, &aw) in a {
        for (&br, &bw) in b {
            for (&cr, &cw) in c {
                if keys_equal(ar.0, br.0, null_safe[0]) && keys_equal(br.1, cr.0, null_safe[1]) {
                    *out.entry((ar, br, cr)).or_insert(0) += aw * bw * cw;
                }
            }
        }
    }
    out
}

/// A link-1 output `RowValue` decoded to (a row, b row).
fn decode_link(row: &[u8]) -> ((Option<u64>, i64), BRow) {
    let columns = decode_rows(&link_fields(), &[row]).expect("decodes");
    let double = |c: &ArrayRef| {
        let c = c.as_any().downcast_ref::<Float64Array>().expect("double");
        (!c.is_null(0)).then(|| c.value(0).to_bits())
    };
    let long = |c: &ArrayRef| {
        c.as_any()
            .downcast_ref::<Int64Array>()
            .expect("bigint")
            .value(0)
    };
    (
        (double(&columns[0]), long(&columns[1])),
        (double(&columns[2]), double(&columns[3]), long(&columns[4])),
    )
}

/// Commit 6c (§2 "Chains", §6 oracle "3-way over two keys"): `A ⋈_a B ⋈_b C` as two 2-way links over
/// several epochs, every edge `=` or `<=>`, link 2 under both term orders: the chain's output equals
/// `A'⋈B'⋈C' − A⋈B⋈C`, and link 2's left arrangement holds `A'⋈B'` without the rows link 2 drops (a NULL `b`
/// under `=`).
#[test]
fn a_chain_of_two_links_on_two_keys_equals_a_batch_recompute() {
    for null_safe in [[false, false], [false, true], [true, false], [true, true]] {
        for seed in 1..=12 {
            let (ka, kb) = ([key("double", null_safe[0])], [key("double", null_safe[1])]);
            let mut a = Arrangement::new(7, 0, 0, &ka).expect("a");
            let mut b = Arrangement::new(7, 1, 0, &ka).expect("b");
            let mut left = Arrangement::new(8, 0, 0, &kb).expect("link");
            let mut c = Arrangement::new(8, 1, 0, &kb).expect("c");
            let (mut ab, mut bb, mut cb) = (Bag::new(), BTreeMap::new(), Bag::new());
            let mut g = Lcg(seed);
            for epoch in 0..4 {
                let before = batch_chain(&ab, &bb, &cb, null_safe);
                let da_rows = epoch_delta(&mut g, &ab, 0..4);
                let db_rows = b_delta(&mut g, &bb);
                let dc_rows = epoch_delta(&mut g, &cb, 100..104);
                let da = prepare(&a, &da_rows, LateRetraction::Error);
                let (ba, bbits, bid, bw): (Vec<_>, Vec<_>, Vec<_>, Vec<_>) =
                    db_rows
                        .iter()
                        .fold(Default::default(), |mut acc, ((x, y, id), w)| {
                            acc.0.push(x.map(f64::from_bits));
                            acc.1.push(y.map(f64::from_bits));
                            acc.2.push(*id);
                            acc.3.push(*w);
                            acc
                        });
                let (ba, bbits) = (doubles(&ba), doubles(&bbits));
                let db = b
                    .prepare(
                        &[Arc::clone(&ba)],
                        &[ba, bbits, longs(&bid)],
                        &bw,
                        LateRetraction::Error,
                    )
                    .expect("b prepares");
                let out1 = delta_join(&mut [&mut a, &mut b], &[&da, &db], &[0, 1]).expect("link 1");
                let (columns, weights) =
                    joined_columns(&out1, &[&a, &b], &[row_fields(), b_fields()], 0)
                        .expect("columns");
                // Link 1's output is never a late retraction at link 2: check under `error`.
                let dl = left
                    .prepare(
                        &[Arc::clone(&columns[3])],
                        &columns,
                        &weights,
                        LateRetraction::Error,
                    )
                    .expect("link output prepares");
                let dc = prepare(&c, &dc_rows, LateRetraction::Error);
                let order = if seed % 2 == 0 { [0, 1] } else { [1, 0] };
                let out2 =
                    delta_join(&mut [&mut left, &mut c], &[&dl, &dc], &order).expect("link 2");

                apply(&mut ab, &da_rows, null_safe[0]);
                apply(&mut cb, &dc_rows, null_safe[1]);
                for &(row, w) in &db_rows {
                    if row.0.is_none() && !null_safe[0] {
                        continue;
                    }
                    let e = bb.entry(row).or_insert(0);
                    *e += w;
                    if *e == 0 {
                        bb.remove(&row);
                    }
                }
                let ctx = format!("null_safe {null_safe:?} seed {seed} epoch {epoch}");

                // Link 2's left arrangement is `A'⋈B'` (as link 1 sees it) less NULL `b` keys under `=`.
                let mut held: BTreeMap<_, i64> = BTreeMap::new();
                for (&ar, &aw) in &ab {
                    for (&br, &bw) in &bb {
                        if keys_equal(ar.0, br.0, null_safe[0]) && (null_safe[1] || br.1.is_some())
                        {
                            *held.entry((ar, br)).or_insert(0) += aw * bw;
                        }
                    }
                }
                held.retain(|_, w| *w != 0);
                let stored_left: BTreeMap<_, i64> = left
                    .entries()
                    .map(|(full, w)| {
                        let n = if full[0] == 0 { 1 } else { 9 };
                        (decode_link(&full[n..]), w)
                    })
                    .collect();
                assert_eq!(stored_left, held, "{ctx}");

                let mut expected = batch_chain(&ab, &bb, &cb, null_safe);
                for (tuple, w) in before {
                    *expected.entry(tuple).or_insert(0) -= w;
                }
                expected.retain(|_, w| *w != 0);
                let mut got = BTreeMap::new();
                for j in out2 {
                    let (ar, br) = decode_link(&j.rows[0]);
                    *got.entry((ar, br, decode(&j.rows[1]))).or_insert(0) += j.weight;
                }
                got.retain(|_, w: &mut i64| *w != 0);
                assert_eq!(got, expected, "{ctx}");
            }
        }
    }
}
