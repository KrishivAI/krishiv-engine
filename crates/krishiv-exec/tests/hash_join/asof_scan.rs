// SPDX-License-Identifier: Apache-2.0
//! The as-of merge out of sort order (`AsOfSortColumns::monotone` false: Spark sorts a STRING
//! operand as text and compares it cast to a number) against a brute-force `findBestBackward` per
//! left row: groups over several chunks and spilled, with and without a residual, more open left
//! rows than one pair batch, a key over several left batches, and the as-of values' cast checks
//! raised only where the scan reaches them.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_exec::{
    AsOfChecks, AsOfDistance, AsOfMergeDirection, AsOfMergeSpec, AsOfSortColumns, ExecConfig,
    JoinSpec, JoinType, Predicate, Result, SortMergeJoin, SortMergeJoinNode,
};
use krishiv_memory::TreePool;

use super::util::*;

/// One row: key `k`, as-of value `t` (the comparison's value: the cast of `s` on the right), payload
/// `w`, sort operand `s` (the right side's; on the left the sort operand is `t`).
#[derive(Clone, Debug)]
struct Row {
    k: Option<i64>,
    t: Option<i64>,
    w: i64,
    s: Option<String>,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("t", DataType::Int64, true),
        Field::new("w", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
    ]))
}

fn data(rows: &[Row]) -> RecordBatch {
    let col = |f: &dyn Fn(&Row) -> Option<i64>| {
        Arc::new(Int64Array::from(rows.iter().map(f).collect::<Vec<_>>())) as _
    };
    RecordBatch::try_new(
        schema(),
        vec![
            col(&|r| r.k),
            col(&|r| r.t),
            col(&|r| Some(r.w)),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.s.clone()).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// `(left.w + right.w) % 3 != 0`, NULL when the sum is a multiple of 5.
#[derive(Debug)]
struct Residual;

fn allows(l: i64, r: i64) -> bool {
    (l + r) % 5 != 0 && (l + r) % 3 != 0
}

impl Predicate for Residual {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let l = batch.column(2).as_primitive::<Int64Type>();
        let r = batch.column(6).as_primitive::<Int64Type>();
        Ok(l.iter()
            .zip(r.iter())
            .map(|(l, r)| {
                let s = l.unwrap_or(0) + r.unwrap_or(0);
                (s % 5 != 0).then_some(s % 3 != 0)
            })
            .collect())
    }
}

/// A cast check that raises on any row it is given (the merge gives it only a row whose value
/// failed), over the sort column `s`.
#[derive(Debug)]
struct Raises;

impl Predicate for Raises {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let s = batch.column(0).as_string::<i32>();
        Err(krishiv_common::error::InternalError {
            message: format!("cast of {}", s.value(0)),
        }
        .into())
    }
}

fn cast_check(left: bool) -> AsOfDistance {
    let (left_columns, right_columns) = if left {
        (vec![3], vec![])
    } else {
        (vec![], vec![3])
    };
    AsOfDistance {
        check: Arc::new(Raises),
        left_columns,
        right_columns,
        schema: Arc::new(Schema::new(vec![schema().field(3).clone()])),
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    join_type: JoinType,
    exact: bool,
    residual: bool,
}

impl Case {
    /// Spark's `findBestBackward` per left row over its group in sort order (`s` ascending, NULLs
    /// first; the inputs are stable-sorted, so ties keep input order).
    fn oracle(&self, left: &[Row], right: &[Row]) -> Vec<String> {
        let fmt = |r: &Row| {
            let s = |v: Option<i64>| v.map_or("∅".to_owned(), |v| v.to_string());
            format!(
                "{}|{}|{}|{}",
                s(r.k),
                s(r.t),
                r.w,
                r.s.clone().unwrap_or_else(|| "∅".to_owned())
            )
        };
        let mut sorted: Vec<&Row> = right.iter().collect();
        sorted.sort_by(|a, b| a.s.cmp(&b.s));
        let mut out = Vec::new();
        for l in left {
            let mut best: Option<&Row> = None;
            if let (Some(k), Some(lt)) = (l.k, l.t) {
                for r in sorted.iter().filter(|r| r.k == Some(k)) {
                    let passes = r.t.map(|rt| if self.exact { rt <= lt } else { rt < lt });
                    match passes {
                        Some(true) => {
                            if !self.residual || allows(l.w, r.w) {
                                best = Some(r);
                            }
                        }
                        _ if best.is_some() => break,
                        _ => {}
                    }
                }
            }
            match best {
                Some(r) => out.push(format!("{}|{}", fmt(l), fmt(r))),
                None if self.join_type == JoinType::LeftOuter => {
                    out.push(format!("{}|∅|∅|∅|∅", fmt(l)));
                }
                None => {}
            }
        }
        out.sort();
        out
    }

    fn join(&self, checks: AsOfChecks, scope: krishiv_memory::SpillScope) -> SortMergeJoin {
        let spec = JoinSpec {
            join_type: self.join_type,
            probe_schema: schema(),
            build_schema: schema(),
            probe_keys: vec![0],
            build_keys: vec![0],
            null_safe: vec![false],
            filter: self
                .residual
                .then(|| Arc::new(Residual) as Arc<dyn Predicate>),
            single_match: false,
            spill: Some(scope),
        };
        let as_of = AsOfMergeSpec {
            left_column: 1,
            right_column: 1,
            direction: AsOfMergeDirection::Backward,
            allow_exact: self.exact,
            distance: None,
            distance_on_every_pair: false,
            // A left value with a cast to check sorts by its operand as written (`s`), as the
            // planner's does; otherwise by the value itself.
            sort: Some(AsOfSortColumns {
                left: if checks.left_cast.is_some() { 3 } else { 1 },
                right: 3,
                monotone: false,
            }),
            left_cast: None,
            right_cast: None,
            local_zone: None,
        };
        SortMergeJoin::try_new_with_checks(spec, Some(as_of), checks).unwrap()
    }
}

/// What a run returned and its merge's counters.
struct Run {
    rows: Vec<String>,
    groups_spilled: u64,
}

async fn run_case(
    case: Case,
    left: &[Row],
    right: &[Row],
    batch_rows: usize,
    group_bytes: usize,
    checks: AsOfChecks,
) -> Result<Run> {
    run_sized(case, left, right, (batch_rows, 5), group_bytes, checks).await
}

/// [`run_case`] with the engine's batch size too: `(input batch rows, engine batch rows)`. Five
/// engine rows put chunk and slice boundaries everywhere; a slice is the left rows of one key in
/// one engine batch, and each slice reads the group from its start.
async fn run_sized(
    case: Case,
    left: &[Row],
    right: &[Row],
    (batch_rows, batch_size): (usize, usize),
    group_bytes: usize,
    checks: AsOfChecks,
) -> Result<Run> {
    let limit = 64 << 20;
    let root: Arc<TreePool> = root(limit);
    let (_manager, scope) = spill();
    let config = ExecConfig {
        batch_size,
        join_merge_buffer_bytes: group_bytes,
        ..ExecConfig::default()
    };
    let q = query(&root, 1, config);
    let plan: Arc<dyn krishiv_exec::ExecNode> = Arc::new(SortMergeJoinNode {
        join: Arc::new(case.join(checks, scope.clone())),
        probe: scan(&schema(), batches(&data(left), batch_rows)),
        build: scan(&schema(), batches(&data(right), batch_rows)),
    });
    let out = run(&runner_for(1, limit), plan, &q).await;
    assert_released(&root);
    assert_eq!(spill_files(&scope), 0, "spill files are deleted");
    let out = out?;
    Ok(Run {
        rows: render(&out),
        groups_spilled: metric(&q, "SortMergeAsOfJoin", "groups_spilled"),
    })
}

/// A small deterministic generator (SplitMix64).
struct Gen(u64);

impl Gen {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

fn left_row(k: Option<i64>, t: Option<i64>, w: i64) -> Row {
    Row {
        k,
        t,
        w,
        s: t.map(|t| t.to_string()),
    }
}

/// A right row whose sort operand is `s` and whose value is `s` as a number (NULL when it is not
/// one, as a non-ANSI cast).
fn right_row(k: Option<i64>, s: Option<String>, w: i64) -> Row {
    Row {
        k,
        t: s.as_deref().and_then(|s| s.parse().ok()),
        w,
        s,
    }
}

/// `keys` keys; per key up to `left_n` left rows with values below `span` and up to `right_n`
/// right rows whose sort operands are distinct per key: numbers below `span` as text (so `'10'`
/// sorts before `'9'`), a few that are not numbers and a few NULLs. Some keys are NULL.
fn generated(seed: u64, keys: i64, left_n: u64, right_n: u64, span: u64) -> (Vec<Row>, Vec<Row>) {
    let mut g = Gen(seed);
    let (mut left, mut right) = (Vec::new(), Vec::new());
    let mut w = 0;
    for key in 0..keys {
        let k = (key % 7 != 6).then_some(key);
        for _ in 0..g.next(left_n + 1) {
            w += 1;
            let t = (g.next(10) != 0).then(|| g.next(span) as i64);
            left.push(left_row(k, t, w));
        }
        let mut used = std::collections::HashSet::new();
        for _ in 0..g.next(right_n + 1) {
            w += 1;
            let s = match g.next(20) {
                0 => None,
                1 => Some(format!("{}x", g.next(span))),
                _ => {
                    let v = g.next(span);
                    if !used.insert(v) {
                        continue;
                    }
                    Some(v.to_string())
                }
            };
            right.push(right_row(k, s, w));
        }
    }
    (left, right)
}

fn cases() -> Vec<Case> {
    let mut out = Vec::new();
    for join_type in [JoinType::Inner, JoinType::LeftOuter] {
        for exact in [true, false] {
            for residual in [false, true] {
                out.push(Case {
                    join_type,
                    exact,
                    residual,
                });
            }
        }
    }
    out
}

/// Many small groups: keys over several left batches, groups over several chunks and spilled.
#[tokio::test]
async fn the_scan_matches_find_best_backward() {
    for seed in 0..4 {
        let (left, right) = generated(seed, 12, 9, 14, 120);
        for case in cases() {
            for batch_rows in [1, 3, 7, 100] {
                for group_bytes in [usize::MAX, 64] {
                    let got = run_case(
                        case,
                        &left,
                        &right,
                        batch_rows,
                        group_bytes,
                        AsOfChecks::default(),
                    )
                    .await
                    .unwrap();
                    assert_eq!(
                        got.rows,
                        case.oracle(&left, &right),
                        "seed {seed} {case:?} batch_rows {batch_rows} group_bytes {group_bytes}"
                    );
                }
            }
        }
    }
}

/// One key with more open left rows than one pair batch (1,024) and a group of thousands of
/// rows: with a residual a batch of pairs ends mid-chunk and the open rows' best rows carry
/// across chunks of a spilled group. Engine batches of thousands of rows: a slice then holds
/// more open rows than a pair batch (and its scan yields between steps), and the spilled group
/// is read a few times, not once per five left rows.
#[tokio::test]
async fn many_open_rows_over_a_spilled_group() {
    let mut g = Gen(7);
    let left: Vec<Row> = (0..2_000)
        .map(|i| left_row(Some(1), Some(g.next(5_000) as i64), i))
        .collect();
    let right: Vec<Row> = (0..4_000)
        .map(|i| {
            // Distinct per key: a permutation of 0..4000 as text.
            let v = (i * 7_919) % 4_000;
            right_row(Some(1), Some(v.to_string()), 10_000 + i)
        })
        .collect();
    for residual in [false, true] {
        let case = Case {
            join_type: JoinType::LeftOuter,
            exact: true,
            residual,
        };
        for (batch_rows, group_bytes) in [(4_096, usize::MAX), (2_048, 16_384)] {
            let got = run_sized(
                case,
                &left,
                &right,
                (batch_rows, batch_rows),
                group_bytes,
                AsOfChecks::default(),
            )
            .await
            .unwrap();
            assert_eq!(
                got.rows,
                case.oracle(&left, &right),
                "{case:?} batch_rows {batch_rows}"
            );
            if group_bytes != usize::MAX {
                assert!(got.groups_spilled > 0, "{case:?}: the group spilled");
            }
        }
    }
}

/// The right value's cast check raises only on a failed row the scan reaches with a left row
/// open: `'7'` ends the scan of 5 before `'abc'`, and key 2 has no left row.
#[tokio::test]
async fn a_right_cast_raises_only_where_the_scan_reaches() {
    let checks = || AsOfChecks {
        right_cast: Some(cast_check(false)),
        ..AsOfChecks::default()
    };
    let left = vec![left_row(Some(1), Some(5), 1)];
    let right = |bad: &str| {
        vec![
            right_row(Some(1), Some("1".to_owned()), 10),
            right_row(Some(1), Some(bad.to_owned()), 11),
            right_row(Some(1), Some("7".to_owned()), 12),
            right_row(Some(2), Some("zzz".to_owned()), 13),
        ]
    };
    for residual in [false, true] {
        let case = Case {
            join_type: JoinType::Inner,
            exact: true,
            residual,
        };
        for batch_rows in [1, 100] {
            let right_ok = right("abc");
            let got = run_case(case, &left, &right_ok, batch_rows, usize::MAX, checks())
                .await
                .unwrap();
            assert_eq!(got.rows, case.oracle(&left, &right_ok), "{case:?}");
            let err = run_case(case, &left, &right("2x"), batch_rows, usize::MAX, checks())
                .await
                .err()
                .map(|e| e.to_string());
            assert!(
                err.as_deref().is_some_and(|e| e.contains("cast of 2x")),
                "{case:?}: {err:?}"
            );
        }
    }
}

/// The left value's cast check raises at the row's first right row, and not in an empty group.
#[tokio::test]
async fn a_left_cast_raises_at_its_first_right_row() {
    let checks = || AsOfChecks {
        left_cast: Some(cast_check(true)),
        ..AsOfChecks::default()
    };
    let bad = |k| Row {
        k: Some(k),
        t: None,
        w: 1,
        s: Some("y".to_owned()),
    };
    let right = vec![right_row(Some(1), Some("1".to_owned()), 10)];
    let case = Case {
        join_type: JoinType::LeftOuter,
        exact: true,
        residual: false,
    };
    // Key 3 has no right row: no pair, no cast.
    let left = vec![bad(3)];
    let got = run_case(case, &left, &right, 10, usize::MAX, checks())
        .await
        .unwrap();
    assert_eq!(got.rows, ["3|∅|1|y|∅|∅|∅|∅"]);
    let err = run_case(case, &[bad(1)], &right, 10, usize::MAX, checks())
        .await
        .err()
        .map(|e| e.to_string());
    assert!(
        err.as_deref().is_some_and(|e| e.contains("cast of y")),
        "{err:?}"
    );
}

/// A spec that plans a cast check (or a distance) is refused without its compiled check: the scan
/// would read a failed try-mode value as a plain NULL and never raise Spark's error.
#[test]
fn a_planned_check_without_its_compiled_check_is_refused() {
    let spec = || JoinSpec {
        join_type: JoinType::Inner,
        probe_schema: schema(),
        build_schema: schema(),
        probe_keys: vec![0],
        build_keys: vec![0],
        null_safe: vec![false],
        filter: None,
        single_match: false,
        spill: None,
    };
    let planned = || krishiv_exec::physical::Residual {
        layout: vec![],
        conjuncts: vec![],
    };
    let as_of = AsOfMergeSpec {
        left_column: 1,
        right_column: 1,
        direction: AsOfMergeDirection::Backward,
        allow_exact: true,
        distance: None,
        distance_on_every_pair: false,
        sort: Some(AsOfSortColumns {
            left: 3,
            right: 3,
            monotone: false,
        }),
        left_cast: None,
        right_cast: None,
        local_zone: None,
    };
    for side in 0..3 {
        let mut as_of = as_of.clone();
        match side {
            0 => as_of.left_cast = Some(planned()),
            1 => as_of.right_cast = Some(planned()),
            _ => as_of.distance = Some(planned()),
        }
        let Err(e) = SortMergeJoin::try_new_as_of(spec(), Some(as_of)) else {
            panic!("check {side} without its compiled check was accepted");
        };
        assert!(e.to_string().contains("no compiled check"), "{side}: {e}");
    }
}
