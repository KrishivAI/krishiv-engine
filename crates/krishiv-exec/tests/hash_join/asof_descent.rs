// SPDX-License-Identifier: Apache-2.0
//! The as-of merge's forward descent (`AsOfMergeSpec::local_zone`) against Spark 4.3.0's forward
//! scan (`findBestForwardNearest`): over a key's right rows that pass the comparison and the
//! residual, in sort order, a left row keeps its first one and moves on while the next one's
//! local date-time in the session zone is strictly smaller. Rows around the Europe/Berlin DST
//! fallback of 2026-10-25 (01:00 UTC, local 03:00 -> 02:00), batches of one row and up, groups
//! that spill; the distance is checked on every row the scan reads and no other.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use krishiv_exec::{
    AsOfChecks, AsOfDistance, AsOfMergeDirection, AsOfMergeSpec, ExecConfig, JoinSpec, JoinType,
    Predicate, Result, SortMergeJoin, SortMergeJoinNode,
};
use krishiv_memory::TreePool;
use proptest::prelude::*;

use super::util::*;

/// The fallback instant, seconds since the epoch (2026-10-25 01:00 UTC).
const FALLBACK: i64 = 1_792_890_000;

const ZONE: &str = "Europe/Berlin";

/// One row: key `k`, as-of value `t` (seconds), payload `w`.
#[derive(Clone, Debug)]
struct Row {
    k: i64,
    t: Option<i64>,
    w: i64,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Microsecond, Some(ZONE.into())),
            true,
        ),
        Field::new("w", DataType::Int64, false),
    ]))
}

fn data(rows: &[Row]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.k).collect::<Vec<_>>(),
            )),
            Arc::new(
                TimestampMicrosecondArray::from(
                    rows.iter()
                        .map(|r| r.t.map(|t| t * 1_000_000))
                        .collect::<Vec<_>>(),
                )
                .with_timezone(ZONE),
            ),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.w).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// Local seconds in Europe/Berlin around the 2026 fallback: CEST before it, CET after.
fn local(utc: i64) -> i64 {
    utc + if utc < FALLBACK { 7200 } else { 3600 }
}

/// `(left.w + right.w) % 3 != 0`.
#[derive(Debug)]
struct Residual;

impl Predicate for Residual {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let l = batch.column(2).as_primitive::<Int64Type>();
        let r = batch.column(5).as_primitive::<Int64Type>();
        Ok(l.iter()
            .zip(r.iter())
            .map(|(l, r)| Some((l.unwrap_or(0) + r.unwrap_or(0)) % 3 != 0))
            .collect())
    }
}

/// `right.w <> 11`: Spark's `ON r.rid <> 11` (D3).
#[derive(Debug)]
struct Not11;

impl Predicate for Not11 {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let r = batch.column(5).as_primitive::<Int64Type>();
        Ok(r.iter().map(|r| r.map(|r| r != 11)).collect())
    }
}

/// A distance check that raises on a pair whose right payload is [`POISON`].
#[derive(Debug)]
struct Poison;

const POISON: i64 = 997;

impl Predicate for Poison {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let r = batch.column(0).as_primitive::<Int64Type>();
        if r.iter().any(|w| w == Some(POISON)) {
            return Err(krishiv_common::error::InternalError {
                message: "poisoned distance".to_owned(),
            }
            .into());
        }
        Ok(BooleanArray::from(vec![true; batch.num_rows()]))
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    join_type: JoinType,
    exact: bool,
    residual: bool,
    /// The residual is [`Not11`] (when `residual` is not set).
    not11: bool,
}

impl Case {
    fn passes(&self, l: &Row, r: &Row) -> bool {
        let (Some(lt), Some(rt)) = (l.t, r.t) else {
            return false;
        };
        l.k == r.k
            && if self.exact { rt >= lt } else { rt > lt }
            && (!self.residual || (l.w + r.w) % 3 != 0)
            && (!self.not11 || r.w != 11)
    }

    /// Spark 4.3.0's forward scan: the passing rows by value (right values are distinct per
    /// key), the first kept while the next is strictly nearer in local time.
    fn oracle(&self, left: &[Row], right: &[Row]) -> Vec<String> {
        let mut out = Vec::new();
        for l in left {
            let mut passing: Vec<&Row> = right.iter().filter(|r| self.passes(l, r)).collect();
            passing.sort_by_key(|r| r.t);
            let mut best: Option<&Row> = None;
            for r in passing {
                match best {
                    None => best = Some(r),
                    Some(b) if local(r.t.unwrap_or(0)) < local(b.t.unwrap_or(0)) => best = Some(r),
                    Some(_) => break,
                }
            }
            match best {
                Some(r) => out.push(format!("{}|{}", l.w, r.w)),
                None if self.join_type == JoinType::LeftOuter => out.push(format!("{}|∅", l.w)),
                None => {}
            }
        }
        out.sort();
        out
    }

    fn join(
        &self,
        distance: Option<AsOfDistance>,
        scope: krishiv_memory::SpillScope,
    ) -> SortMergeJoin {
        let spec = JoinSpec {
            join_type: self.join_type,
            probe_schema: schema(),
            build_schema: schema(),
            probe_keys: vec![0],
            build_keys: vec![0],
            null_safe: vec![false],
            filter: if self.residual {
                Some(Arc::new(Residual) as Arc<dyn Predicate>)
            } else if self.not11 {
                Some(Arc::new(Not11) as Arc<dyn Predicate>)
            } else {
                None
            },
            single_match: false,
            spill: Some(scope),
        };
        let as_of = AsOfMergeSpec {
            left_column: 1,
            right_column: 1,
            direction: AsOfMergeDirection::Forward,
            allow_exact: self.exact,
            distance: None,
            distance_on_every_pair: false,
            sort: None,
            left_cast: None,
            right_cast: None,
            local_zone: Some(ZONE.to_owned()),
        };
        let checks = AsOfChecks {
            distance,
            ..AsOfChecks::default()
        };
        SortMergeJoin::try_new_with_checks(spec, Some(as_of), checks).unwrap()
    }
}

/// The left and right payloads of each output row.
fn pairs(out: &[krishiv_types::batch::Batch]) -> Vec<String> {
    let mut rows = Vec::new();
    for b in out {
        let l = b.data().column(2).as_primitive::<Int64Type>();
        let r = b.data().column(5).as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            rows.push(if r.is_valid(i) {
                format!("{}|{}", l.value(i), r.value(i))
            } else {
                format!("{}|∅", l.value(i))
            });
        }
    }
    rows.sort();
    rows
}

async fn run_case(
    case: Case,
    left: &[Row],
    right: &[Row],
    batch_rows: usize,
    group_bytes: usize,
    distance: Option<AsOfDistance>,
) -> Result<Vec<String>> {
    Ok(
        run_counted(case, left, right, batch_rows, group_bytes, distance)
            .await?
            .0,
    )
}

/// [`run_case`] with the join's `groups_spilled` count.
async fn run_counted(
    case: Case,
    left: &[Row],
    right: &[Row],
    batch_rows: usize,
    group_bytes: usize,
    distance: Option<AsOfDistance>,
) -> Result<(Vec<String>, u64)> {
    let limit = 64 << 20;
    let root: Arc<TreePool> = root(limit);
    let (_manager, scope) = spill();
    let config = ExecConfig {
        batch_size: 5,
        join_merge_buffer_bytes: group_bytes,
        ..ExecConfig::default()
    };
    let q = query(&root, 1, config);
    let plan: Arc<dyn krishiv_exec::ExecNode> = Arc::new(SortMergeJoinNode {
        join: Arc::new(case.join(distance, scope.clone())),
        probe: scan(&schema(), batches(&data(left), batch_rows)),
        build: scan(&schema(), batches(&data(right), batch_rows)),
    });
    let out = run(&runner_for(1, limit), plan, &q).await;
    assert_released(&root);
    assert_eq!(spill_files(&scope), 0, "spill files are deleted");
    let spilled = metric(&q, "SortMergeAsOfJoin", "groups_spilled");
    Ok((pairs(&out?), spilled))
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
                    not11: false,
                });
            }
        }
    }
    out
}

fn row(k: i64, t: Option<i64>, w: i64) -> Row {
    Row { k, t, w }
}

/// Spark 4.3.0's D1-D3 (`~/krishiv-data/tmp/opus1-s26`, a real run): the right rows at 00:30,
/// 01:10, 01:15, 01:25 and 02:00 UTC (local 02:30, 02:10, 02:15, 02:25, 03:00).
fn spark_rows() -> (Vec<Row>, Vec<Row>) {
    let left = vec![row(1, Some(FALLBACK - 3600), 1), row(1, Some(FALLBACK), 2)];
    let right = vec![
        row(1, Some(FALLBACK - 1800), 10),
        row(1, Some(FALLBACK + 600), 11),
        row(1, Some(FALLBACK + 1500), 12),
        row(1, Some(FALLBACK + 3600), 13),
        row(1, Some(FALLBACK + 900), 14),
    ];
    (left, right)
}

#[tokio::test]
async fn a_forward_match_descends_to_the_nearest_local_time_as_spark_4_3_0() {
    let (left, right) = spark_rows();
    for batch_rows in [1, 2, 5] {
        let inner = |exact| Case {
            join_type: JoinType::Inner,
            exact,
            residual: false,
            not11: false,
        };
        // D1 (`<=`) and D2 (`<`): both left rows take 11 (local 02:10).
        for exact in [true, false] {
            let got = run_case(inner(exact), &left, &right, batch_rows, 1 << 20, None)
                .await
                .unwrap();
            assert_eq!(
                got,
                ["1|11", "2|11"],
                "exact {exact}, batches of {batch_rows}"
            );
        }
    }
    // D3 (`ON r.rid <> 11`): through the residual both take 14 (local 02:15).
    for batch_rows in [1, 2, 5] {
        let case = Case {
            join_type: JoinType::LeftOuter,
            exact: true,
            residual: false,
            not11: true,
        };
        assert_eq!(case.oracle(&left, &right), ["1|14", "2|14"]);
        let got = run_case(case, &left, &right, batch_rows, 1 << 20, None)
            .await
            .unwrap();
        assert_eq!(got, ["1|14", "2|14"], "batches of {batch_rows}");
    }
}

#[tokio::test]
async fn the_descent_matches_the_oracle_on_edge_rows() {
    // Key 1: a run across the fallback; key 2: a NULL value and rows only after it; key 3: no
    // right row passes; key 4: left rows spanning batches, right rows every 10 minutes.
    let mut left = vec![
        row(1, Some(FALLBACK - 3600), 1),
        row(1, Some(FALLBACK - 600), 2),
        row(1, Some(FALLBACK + 1200), 3),
        row(2, None, 4),
        row(2, Some(FALLBACK), 5),
        row(3, Some(FALLBACK + 9000), 6),
    ];
    left.extend((0..15).map(|i| row(4, Some(FALLBACK - 4000 + i * 500), 20 + i)));
    let (_, mut right) = spark_rows();
    right.extend([
        row(2, None, 30),
        row(2, Some(FALLBACK + 60), 31),
        row(2, Some(FALLBACK - 60), 32),
        row(3, Some(FALLBACK), 33),
    ]);
    right.extend((0..30).map(|i| row(4, Some(FALLBACK - 5400 + i * 600 + 7), 100 + i)));
    for case in cases() {
        let want = case.oracle(&left, &right);
        for batch_rows in [1, 2, 3, 7, 64] {
            for group_bytes in [64, 1 << 20] {
                let (got, spilled) =
                    run_counted(case, &left, &right, batch_rows, group_bytes, None)
                        .await
                        .unwrap();
                assert_eq!(
                    got, want,
                    "{case:?}, batches of {batch_rows}, group {group_bytes}"
                );
                // Key 4's 30 right rows do not fit 64 bytes: the descent reads a spilled group.
                assert_eq!(
                    spilled > 0,
                    group_bytes == 64,
                    "{case:?}, batches of {batch_rows}, group {group_bytes}: {spilled} spilled"
                );
            }
        }
    }
}

/// The distance is evaluated on each row the scan reads: the descended row and the row that
/// ends the run raise; a row past the end does not.
#[tokio::test]
async fn the_distance_runs_on_every_row_the_descent_reads() {
    let poison = || AsOfDistance {
        check: Arc::new(Poison),
        left_columns: vec![],
        right_columns: vec![2],
        schema: Arc::new(Schema::new(vec![schema().field(2).clone()])),
    };
    let case = Case {
        join_type: JoinType::Inner,
        exact: true,
        residual: false,
        not11: false,
    };
    // Payload 0: the residual keeps every pair below.
    let left = vec![row(1, Some(FALLBACK - 3600), 0)];
    // Local 02:30, 02:10 (descended), 02:15 (ends the run), 02:25 (never read).
    let at = |poisoned: i64| {
        [(-1800, 10), (600, 11), (900, 14), (1500, 12)]
            .into_iter()
            .map(|(d, w)| {
                row(
                    1,
                    Some(FALLBACK + d),
                    if w == poisoned { POISON } else { w },
                )
            })
            .collect::<Vec<_>>()
    };
    for residual in [false, true] {
        let case = Case { residual, ..case };
        for (poisoned, raises) in [(10, true), (11, true), (14, true), (12, false)] {
            for batch_rows in [1, 4] {
                let got = run_case(
                    case,
                    &left,
                    &at(poisoned),
                    batch_rows,
                    1 << 20,
                    Some(poison()),
                )
                .await;
                let at =
                    format!("poisoned {poisoned}, residual {residual}, batches of {batch_rows}");
                match got {
                    Err(e) if raises => {
                        assert!(e.to_string().contains("poisoned distance"), "{at}: {e}");
                    }
                    Ok(rows) if !raises => assert_eq!(rows, ["0|11"], "{at}"),
                    other => panic!("{at}: {other:?}"),
                }
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn the_descent_matches_spark_4_3_0s_forward_scan(
        left in prop::collection::vec((1i64..4, prop::option::weighted(0.9, -40i64..40)), 0..30),
        right in prop::collection::btree_set((1i64..4, -40i64..40), 0..60),
        batch_rows in 1usize..6,
        spill_group in any::<bool>(),
        case in 0usize..8,
    ) {
        // Values every 2.5 minutes, 100 minutes either side of the fallback; right values are
        // distinct per key (the oracle's order is the sort's then).
        let at = |t: i64| FALLBACK + t * 150;
        let left: Vec<Row> = left
            .into_iter()
            .enumerate()
            .map(|(i, (k, t))| row(k, t.map(at), i64::try_from(i).unwrap()))
            .collect();
        let right: Vec<Row> = right
            .into_iter()
            .enumerate()
            .map(|(i, (k, t))| row(k, Some(at(t)), 1000 + i64::try_from(i).unwrap()))
            .collect();
        let case = cases()[case];
        let want = case.oracle(&left, &right);
        let group_bytes = if spill_group { 64 } else { 1 << 20 };
        let got = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(run_case(case, &left, &right, batch_rows, group_bytes, None))
            .unwrap();
        prop_assert_eq!(got, want, "{:?}", case);
    }
}
