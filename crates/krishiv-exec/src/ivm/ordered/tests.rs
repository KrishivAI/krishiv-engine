// SPDX-License-Identifier: Apache-2.0
//! The ordered states against oracles over random epochs: a sort code compares as the `ORDER BY` does, the
//! accumulated output of a top-N and of an as-of join equals the query over the integrated input (every
//! direction, exactness, join kind and residual condition), and the errors.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, Float64Array, Int64Array, StringArray};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_types::{DataType, parse_data_type};

use super::*;
use crate::ivm::recompute::OutputRow;
use crate::ivm::testing::Lcg;
use crate::rows::row_value::decode_rows;

type Row = Vec<Option<i64>>;
type Rows = BTreeMap<Row, i64>;

fn ints(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn bigint() -> DataType {
    parse_data_type("bigint").expect("type")
}

fn sort(data_type: &str, descending: bool, nulls_first: bool) -> SortColumn {
    SortColumn {
        data_type: parse_data_type(data_type).expect("type"),
        descending,
        nulls_first,
    }
}

fn columns(rows: &[(Row, i64)], width: usize) -> (Vec<ArrayRef>, Vec<i64>) {
    let columns = (0..width)
        .map(|c| ints(rows.iter().map(|(r, _)| r[c]).collect()))
        .collect();
    (columns, rows.iter().map(|r| r.1).collect())
}

fn decode(row: &[u8], width: usize) -> Row {
    let fields: Fields = (0..width)
        .map(|i| Field::new(format!("c{i}"), A::Int64, true))
        .collect();
    decode_rows(&fields, &[row])
        .expect("decodes")
        .iter()
        .map(|c| {
            let c = c.as_primitive::<Int64Type>();
            c.is_valid(0).then(|| c.value(0))
        })
        .collect()
}

fn small(rng: &mut Lcg, n: u64) -> i64 {
    i64::try_from(rng.next(n)).expect("small")
}

/// One in five is NULL.
fn value(rng: &mut Lcg) -> Option<i64> {
    (rng.next(5) > 0).then(|| small(rng, 6))
}

fn add(into: &mut Rows, row: &Row, weight: i64) {
    let stored = into.entry(row.clone()).or_insert(0);
    *stored += weight;
    assert!(*stored >= 0, "retracts {row:?}, which is not there");
    if *stored == 0 {
        into.remove(row);
    }
}

/// A random Δ of three-column rows, a third of it retractions of live rows; integrates it into `input`.
fn random_delta(rng: &mut Lcg, input: &mut Rows) -> Vec<(Row, i64)> {
    (0..rng.index(6))
        .map(|_| {
            let live: Vec<Row> = input.keys().cloned().collect();
            let change = if !live.is_empty() && rng.index(3) == 0 {
                (live[rng.index(live.len())].clone(), -1)
            } else {
                let key = (rng.next(6) > 0).then(|| small(rng, 2));
                (vec![key, value(rng), Some(small(rng, 3))], 1)
            };
            add(input, &change.0, change.1);
            change
        })
        .collect()
}

fn check_order<T>(
    sort: &SortColumn,
    column: ArrayRef,
    values: &[T],
    order: impl Fn(&T, &T) -> Ordering,
) {
    let codes = SortCode::new(vec![sort.clone()])
        .expect("code")
        .encode(&[column], values.len())
        .expect("encodes");
    for (a, x) in codes.iter().zip(values) {
        for (b, y) in codes.iter().zip(values) {
            assert_eq!(a.cmp(b), order(x, y), "{sort:?}");
            assert!(a == b || !b.starts_with(a), "not prefix-free: {sort:?}");
        }
    }
}

/// The order of an `ORDER BY` column, from the ascending order of its values.
fn directed<T>(
    sort: &SortColumn,
    ascending: impl Fn(&T, &T) -> Ordering,
) -> impl Fn(&Option<T>, &Option<T>) -> Ordering {
    let (descending, nulls_first) = (sort.descending, sort.nulls_first);
    move |a, b| {
        let null = if nulls_first {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        match (a, b) {
            (None, None) => Ordering::Equal,
            (None, _) => null,
            (_, None) => null.reverse(),
            (Some(a), Some(b)) if descending => ascending(b, a),
            (Some(a), Some(b)) => ascending(a, b),
        }
    }
}

#[test]
fn a_sort_code_compares_as_the_order_by_does() {
    for (descending, nulls_first) in [(false, true), (false, false), (true, true), (true, false)] {
        let s = sort("bigint", descending, nulls_first);
        let v = [
            None,
            Some(i64::MIN),
            Some(-1),
            Some(0),
            Some(1),
            Some(256),
            Some(i64::MAX),
        ];
        check_order(&s, ints(v.to_vec()), &v, directed(&s, i64::cmp));

        let s = sort("string", descending, nulls_first);
        let v = [
            None,
            Some(""),
            Some("\0"),
            Some("a"),
            Some("a\0"),
            Some("a\0b"),
            Some("ab"),
            Some("b"),
            Some("é"),
        ];
        let column = Arc::new(StringArray::from(v.to_vec()));
        check_order(
            &s,
            column,
            &v,
            directed(&s, |a: &&str, b: &&str| a.as_bytes().cmp(b.as_bytes())),
        );

        // -0.0 and 0.0 are one value and NaN is the greatest.
        let s = sort("double", descending, nulls_first);
        let v = [
            None,
            Some(f64::NEG_INFINITY),
            Some(-1.5),
            Some(-0.0),
            Some(0.0),
            Some(2.0),
            Some(f64::INFINITY),
            Some(f64::NAN),
        ];
        let column = Arc::new(Float64Array::from(v.to_vec()));
        check_order(
            &s,
            column,
            &v,
            directed(&s, |a: &f64, b: &f64| {
                a.partial_cmp(b)
                    .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
            }),
        );
    }
}

/// `ORDER BY c1 DESC NULLS LAST, c2, c0`, per partition `c0` or over all rows.
fn topn(partitioned: bool, offset: u64, limit: Option<u64>) -> TopN {
    let code = SortCode::new(vec![
        sort("bigint", true, false),
        sort("bigint", false, true),
        sort("bigint", false, true),
    ])
    .expect("code");
    let types = if partitioned { vec![bigint()] } else { vec![] };
    TopN::new(4, &types, code, RowRange { offset, limit }).expect("state")
}

fn topn_prepare(
    s: &TopN,
    partitioned: bool,
    rows: &[(Row, i64)],
    policy: LateRetraction,
) -> Result<PreparedDelta> {
    let (c, w) = columns(rows, 3);
    let order = [Arc::clone(&c[1]), Arc::clone(&c[2]), Arc::clone(&c[0])];
    s.prepare(
        &OrderedBatch {
            key: if partitioned { &c[..1] } else { &[] },
            sort: &order,
            columns: &c,
            weights: &w,
        },
        policy,
    )
}

fn topn_step(s: &mut TopN, partitioned: bool, rows: &[(Row, i64)]) -> Vec<OutputRow> {
    let delta = topn_prepare(s, partitioned, rows, LateRetraction::Error).expect("prepares");
    s.apply(&delta).expect("applies")
}

/// The query over the integrated input.
fn topn_oracle(input: &Rows, partitioned: bool, offset: u64, limit: Option<u64>) -> Rows {
    let mut partitions: BTreeMap<Option<Option<i64>>, Vec<Row>> = BTreeMap::new();
    for (row, &weight) in input {
        for _ in 0..weight {
            let key = partitioned.then_some(row[0]);
            partitions.entry(key).or_default().push(row.clone());
        }
    }
    let mut out = Rows::new();
    for rows in partitions.values_mut() {
        // `None` is below every `Some`, so the reverse order has the NULLs last.
        rows.sort_by_key(|r| (std::cmp::Reverse(r[1]), r[2], r[0]));
        let skip = usize::try_from(offset).expect("small");
        let take = limit.map_or(usize::MAX, |l| usize::try_from(l).expect("small"));
        for row in rows.iter().skip(skip).take(take) {
            add(&mut out, row, 1);
        }
    }
    out
}

#[test]
fn accumulated_top_n_equals_the_query_over_the_integrated_input() {
    let mut rng = Lcg(5);
    for (offset, limit) in [(0, Some(3)), (2, Some(2)), (1, None), (0, Some(0))] {
        for partitioned in [false, true] {
            for _ in 0..12 {
                let mut s = topn(partitioned, offset, limit);
                let (mut input, mut output) = (Rows::new(), Rows::new());
                for _ in 0..12 {
                    let delta = random_delta(&mut rng, &mut input);
                    for out in topn_step(&mut s, partitioned, &delta) {
                        assert_ne!(out.weight, 0);
                        add(&mut output, &decode(&out.row, 3), out.weight);
                    }
                    assert_eq!(output, topn_oracle(&input, partitioned, offset, limit));
                }
            }
        }
    }
}

#[test]
fn a_row_past_the_limit_emits_nothing_and_a_retraction_brings_it_in() {
    let mut s = topn(false, 0, Some(1));
    assert_eq!(s.state_name(), "topn_rows.k1");
    let (best, next) = (
        vec![Some(1), Some(9), Some(1)],
        vec![Some(1), Some(8), Some(1)],
    );
    topn_step(&mut s, false, &[(best.clone(), 1)]);
    assert!(topn_step(&mut s, false, &[(next.clone(), 1)]).is_empty());
    let out = topn_step(&mut s, false, &[(best.clone(), -1)]);
    let out: Vec<_> = out.iter().map(|o| (decode(&o.row, 3), o.weight)).collect();
    assert_eq!(out, [(next, 1), (best, -1)]);
    assert_eq!(s.entries().count(), 1);
}

#[test]
fn a_late_retraction_follows_the_policy() {
    let s = topn(true, 0, Some(1));
    let late = [(vec![Some(1), Some(1), Some(1)], -1)];
    let dropped = topn_prepare(&s, true, &late, LateRetraction::WarnDrop).expect("drops");
    assert!(dropped.is_empty());
    assert_eq!(dropped.late_retractions_dropped(), 1);
    for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
        assert!(topn_prepare(&s, true, &late, policy).is_err());
    }
}

#[test]
fn columns_must_match_the_state() {
    let s = topn(true, 0, Some(1));
    let (c, w) = columns(&[(vec![Some(1), Some(1), Some(1)], 1)], 3);
    let good = OrderedBatch {
        key: &c[..1],
        sort: &c,
        columns: &c,
        weights: &w,
    };
    let policy = LateRetraction::Error;
    assert!(s.prepare(&good, policy).is_ok());
    for bad in [
        OrderedBatch { key: &[], ..good },
        OrderedBatch {
            sort: &c[..1],
            ..good
        },
        OrderedBatch {
            weights: &[1, 1],
            ..good
        },
    ] {
        assert!(s.prepare(&bad, policy).is_err());
    }
    let code = SortCode::new(vec![sort("bigint", false, true)]).expect("code");
    assert!(code.encode(&[], 1).is_err());
}

#[test]
fn a_corrupt_entry_is_an_error() {
    assert!(split(&[1, 2]).is_err());
    assert!(split(&[1, 0, 0, 0, 1]).is_err());
    assert!(split(&[1, 0, 0, 0, 0, 0, 0, 0, 2]).is_err());
    assert!(split(&[1, 0, 0, 0, 1, 0, 0, 0, 1]).is_err());
    let entry = split(&[7, 8, 9, 0, 0, 0, 1, 0, 0, 0, 1]).expect("splits");
    assert_eq!((entry.code, entry.row), (&[7][..], &[9][..]));
}

const TOLERANCE: i64 = 2;

/// How the test joins judge a pair: the tolerance, then `L.c2 <> R.c2` when conditional.
fn judge(options: AsOfOptions, left: &Row, right: &Row) -> Candidate {
    let distance = left[1]
        .expect("not null")
        .abs_diff(right[1].expect("not null"));
    if distance > TOLERANCE.unsigned_abs() {
        Candidate::Stop
    } else if options.conditional && left[2] == right[2] {
        Candidate::Skip
    } else {
        Candidate::Match
    }
}

fn asof(options: AsOfOptions) -> AsOf {
    AsOf::new(6, &[bigint()], &bigint(), &[bigint()], options).expect("state")
}

fn asof_prepare(
    s: &AsOf,
    left: &[(Row, i64)],
    right: &[(Row, i64)],
    policy: LateRetraction,
) -> Result<AsOfDelta> {
    let ((l, lw), (r, rw)) = (columns(left, 3), columns(right, 3));
    // The third column orders the right rows of one value.
    let right = OrderedBatch {
        sort: &r[1..3],
        ..batch_of(&r, &rw)
    };
    s.prepare(&batch_of(&l, &lw), &right, policy)
}

fn batch_of<'a>(columns: &'a [ArrayRef], weights: &'a [i64]) -> OrderedBatch<'a> {
    OrderedBatch {
        key: &columns[..1],
        sort: &columns[1..2],
        columns,
        weights,
    }
}

fn asof_step(
    s: &mut AsOf,
    options: AsOfOptions,
    left: &[(Row, i64)],
    right: &[(Row, i64)],
) -> Vec<(Row, i64)> {
    let delta = asof_prepare(s, left, right, LateRetraction::Error).expect("prepares");
    s.apply(&delta, |l, r| {
        Ok(judge(options, &decode(l, 3), &decode(r, 3)))
    })
    .expect("applies")
    .into_iter()
    .map(|m| {
        let mut row = decode(&m.left, 3);
        row.extend(m.right.map_or(vec![None; 3], |r| decode(&r, 3)));
        (row, m.weight)
    })
    .collect()
}

/// The join over the integrated inputs, by looking at every pair.
fn asof_oracle(options: AsOfOptions, left: &Rows, right: &Rows) -> Rows {
    let mut out = Rows::new();
    for (l, &weight) in left {
        let best = right
            .keys()
            .filter(|r| {
                let (Some(lk), Some(rk), Some(lv), Some(rv)) = (l[0], r[0], l[1], r[1]) else {
                    return false;
                };
                let side = if options.forward { rv > lv } else { rv < lv };
                lk == rk
                    && (side || (options.allow_exact && lv == rv))
                    && judge(options, l, r) == Candidate::Match
            })
            // Tied rows differ in c2 alone, the tie column.
            .min_by_key(|r| {
                let key = (r[1], r[2]);
                if options.forward {
                    (Some(key), None)
                } else {
                    (None, Some(std::cmp::Reverse(key)))
                }
            });
        let mut row = l.clone();
        match best {
            Some(r) => row.extend(r),
            None if options.left_outer => row.extend([None; 3]),
            None => continue,
        }
        add(&mut out, &row, weight);
    }
    out
}

#[test]
fn accumulated_as_of_join_equals_the_join_over_the_integrated_inputs() {
    let mut rng = Lcg(23);
    for case in 0_u32..16 {
        let options = AsOfOptions {
            forward: case & 1 != 0,
            allow_exact: case & 2 != 0,
            left_outer: case & 4 != 0,
            conditional: case & 8 != 0,
        };
        for _ in 0..12 {
            let mut s = asof(options);
            let (mut left, mut right, mut output) = (Rows::new(), Rows::new(), Rows::new());
            for _ in 0..12 {
                let dl = random_delta(&mut rng, &mut left);
                let dr = random_delta(&mut rng, &mut right);
                // The changes of one row can come in any order, so apply them all before the check.
                let mut changes = asof_step(&mut s, options, &dl, &dr);
                assert!(changes.iter().all(|c| c.1 != 0));
                changes.sort_by_key(|c| std::cmp::Reverse(c.1));
                for (row, weight) in changes {
                    add(&mut output, &row, weight);
                }
                assert_eq!(output, asof_oracle(options, &left, &right), "{options:?}");
            }
        }
    }
}

const BACKWARD: AsOfOptions = AsOfOptions {
    forward: false,
    allow_exact: true,
    left_outer: true,
    conditional: false,
};

fn row(k: i64, v: i64, x: i64) -> Row {
    vec![Some(k), Some(v), Some(x)]
}

#[test]
fn a_right_row_touches_the_left_rows_up_to_the_next_right_value() {
    let mut s = asof(BACKWARD);
    assert_eq!(s.state_names(), ["asof_left.k1", "asof_right.k1"]);
    let left: Vec<_> = (1..=5).map(|v| (row(1, v, 0), 1)).collect();
    asof_step(
        &mut s,
        BACKWARD,
        &left,
        &[(row(1, 1, 0), 1), (row(1, 4, 0), 1)],
    );
    let delta = asof_prepare(&s, &[], &[(row(1, 2, 0), 1)], LateRetraction::Error).expect("ok");
    let affected: Vec<_> = s.affected(&delta).expect("affected").into_iter().collect();
    // 2 and 3: 1 is before it, and 4 hides it from 4 and 5.
    assert_eq!(affected.len(), 2);
    let out = asof_step(&mut s, BACKWARD, &[], &[(row(1, 2, 0), 1)]);
    assert_eq!(out.len(), 4);
}

#[test]
fn overlapping_ranges_of_one_key_are_read_once() {
    let changed = [
        (row(1, 1, 0), 1),
        (row(1, 2, 0), 1),
        (row(1, 3, 0), 1),
        (row(2, 1, 0), 1),
        (row(2, 5, 0), 1),
    ];
    for forward in [false, true] {
        let conditional = AsOfOptions {
            forward,
            conditional: true,
            ..BACKWARD
        };
        let mut s = asof(conditional);
        let left: Vec<_> = (1..=2)
            .flat_map(|k| (0..=6).map(move |v| (row(k, v, 0), 1)))
            .collect();
        asof_step(&mut s, conditional, &left, &[]);
        let delta = asof_prepare(&s, &[], &changed, LateRetraction::Error).expect("ok");
        // Without a nearer row that hides one, every changed row reaches to the end of its key.
        let ranges = s.affected_ranges(&delta).expect("ranges");
        assert_eq!(ranges.len(), 2, "one range for each key: {ranges:?}");
        // Backward: 1..=6 of both keys. Forward: 0..=3 of key 1 and 0..=5 of key 2.
        let affected = s.affected(&delta).expect("affected");
        assert_eq!(affected.len(), if forward { 10 } else { 12 });
    }
}

#[test]
fn rows_that_match_nothing_are_not_stored() {
    let null = vec![None, Some(1), Some(1)];
    let policy = LateRetraction::Error;
    let outer = asof(BACKWARD);
    let delta = asof_prepare(&outer, &[(null.clone(), 1)], &[(null.clone(), 1)], policy);
    assert_eq!(delta.expect("ok").null_keys_dropped(), 1);
    let inner = asof(AsOfOptions {
        left_outer: false,
        ..BACKWARD
    });
    let delta = asof_prepare(&inner, &[(null.clone(), 1)], &[(null, 1)], policy).expect("ok");
    assert!(delta.is_empty());
    assert_eq!(delta.null_keys_dropped(), 2);
    let late = asof_prepare(&inner, &[], &[(row(1, 1, 1), -1)], LateRetraction::WarnDrop);
    assert_eq!(late.expect("ok").late_retractions_dropped(), 1);
}

#[test]
fn a_skip_needs_the_conditional_option() {
    let mut s = asof(BACKWARD);
    let delta = asof_prepare(
        &s,
        &[(row(1, 1, 1), 1)],
        &[(row(1, 1, 1), 1)],
        LateRetraction::Error,
    )
    .expect("ok");
    assert!(s.apply(&delta, |_, _| Ok(Candidate::Skip)).is_err());
}
