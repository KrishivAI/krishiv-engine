// SPDX-License-Identifier: Apache-2.0
//! Output batches of wide rows end at a byte target, not only at
//! `batch_size` rows (`src/join/output_cap.rs`): a self-join over images made
//! batches of gigabytes that no reservation counted. The rows are the same.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, BinaryArray, BooleanArray, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_exec::{ExecConfig, JoinSpec, JoinType, Predicate, Result};

use super::util::*;

/// `(key, id, bytes of the blob)`.
type Row = (i64, i64, usize);
type Pair = (Option<i64>, Option<i64>);

const KIB: usize = 1 << 10;
const WIDE: usize = 128 * KIB;
/// A limit whose byte target is 4 MiB.
const LIMIT: usize = 256 * MIB;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("id", DataType::Int64, true),
        Field::new("blob", DataType::Binary, true),
    ]))
}

fn blob(id: i64, len: usize) -> Vec<u8> {
    vec![u8::try_from(id % 251).unwrap(); len]
}

fn data(rows: &[Row]) -> RecordBatch {
    let blobs: Vec<_> = rows.iter().map(|r| blob(r.1, r.2)).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(BinaryArray::from_iter_values(&blobs)),
        ],
    )
    .unwrap()
}

/// The ids' sum is even.
#[derive(Debug)]
struct EvenIds;

fn even(p: i64, b: i64) -> bool {
    (p + b) % 2 == 0
}

impl Predicate for EvenIds {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let ids = |c: usize| batch.column(c).as_primitive::<Int64Type>().values();
        Ok(ids(1)
            .iter()
            .zip(ids(4))
            .map(|(p, b)| Some(even(*p, *b)))
            .collect())
    }
}

struct Case<'a> {
    join_type: JoinType,
    filter: bool,
    layout: bool,
    limit: usize,
    probe: &'a [Row],
    build: &'a [Row],
}

impl Case<'_> {
    /// The pairs of ids the join returns, sorted.
    fn expected(&self) -> Vec<Pair> {
        let hit = |p: &Row, b: &Row| p.0 == b.0 && (!self.filter || even(p.1, b.1));
        let mut out = Vec::new();
        for p in self.probe {
            let hits = self.build.iter().filter(|b| hit(p, b));
            match self.join_type {
                JoinType::Inner | JoinType::LeftOuter | JoinType::RightOuter => {
                    out.extend(hits.map(|b| (Some(p.1), Some(b.1))));
                }
                _ => {}
            }
            if self.join_type == JoinType::LeftOuter && !self.build.iter().any(|b| hit(p, b)) {
                out.push((Some(p.1), None));
            }
        }
        for b in self.build {
            let matched = self.probe.iter().any(|p| hit(p, b));
            let keep = match self.join_type {
                JoinType::RightSemi => matched,
                JoinType::RightAnti | JoinType::RightOuter => !matched,
                _ => false,
            };
            if keep {
                out.push((None, Some(b.1)));
            }
        }
        out.sort_unstable();
        out
    }

    /// Runs the join, checks its rows and returns the most bytes one output
    /// batch holds, and whether the join spilled.
    async fn run(&self) -> (usize, bool) {
        let root = root(self.limit);
        let (_manager, scope) = spill();
        let config = ExecConfig {
            batch_size: 4096,
            join_row_layout: self.layout,
            join_radix_bits: 3,
            ..ExecConfig::default()
        };
        let q = query(&root, 1, config);
        let schema = schema();
        let spec = JoinSpec {
            join_type: self.join_type,
            probe_schema: Arc::clone(&schema),
            build_schema: Arc::clone(&schema),
            probe_keys: vec![0],
            build_keys: vec![0],
            null_safe: vec![false],
            filter: self.filter.then(|| Arc::new(EvenIds) as Arc<dyn Predicate>),
            single_match: false,
            spill: Some(scope.clone()),
        };
        let input = |rows: &[Row]| scan(&schema, batches(&data(rows), 64));
        let plan = join(spec, input(self.build), input(self.probe));
        let out = run(&runner_for(2, self.limit), plan, &q).await.unwrap();
        let spilled = metric(&q, "HashJoinBuild", "spilled_partitions") > 0;
        let build_only = matches!(self.join_type, JoinType::RightSemi | JoinType::RightAnti);
        let len = |id: i64, rows: &[Row]| rows.iter().find(|r| r.1 == id).unwrap().2;
        let (mut pairs, mut most) = (Vec::new(), 0);
        for b in &out {
            let b = b.data();
            let mut bytes = 0;
            let mut side = |at: usize, rows: &[Row]| -> Vec<Option<i64>> {
                let ids = b.column(at + 1).as_primitive::<Int64Type>();
                let blobs = b.column(at + 2).as_binary::<i32>();
                (0..b.num_rows())
                    .map(|i| {
                        assert_eq!(ids.is_null(i), blobs.is_null(i));
                        let id = ids.is_valid(i).then(|| ids.value(i))?;
                        assert!(blobs.value(i) == blob(id, len(id, rows)), "blob of {id}");
                        bytes += blobs.value(i).len();
                        Some(id)
                    })
                    .collect()
            };
            let (probe, build) = if build_only {
                (vec![None; b.num_rows()], side(0, self.build))
            } else {
                (side(0, self.probe), side(3, self.build))
            };
            pairs.extend(probe.into_iter().zip(build));
            most = most.max(bytes);
        }
        drop(out);
        pairs.sort_unstable();
        assert!(pairs == self.expected(), "{:?} rows", self.join_type);
        assert_released(&root);
        assert_eq!(spill_files(&scope), 0);
        (most, spilled)
    }
}

/// Rows `ids` with keys `id % keys`.
fn rows(ids: std::ops::Range<i64>, keys: i64, len: usize) -> Vec<Row> {
    ids.map(|i| (i % keys, i, len)).collect()
}

/// Runs a case in both layouts; no batch passes 4 MiB.
async fn check(join_type: JoinType, filter: bool, probe: &[Row], build: &[Row]) {
    for layout in [false, true] {
        let case = Case {
            join_type,
            filter,
            layout,
            limit: LIMIT,
            probe,
            build,
        };
        let (most, _) = case.run().await;
        assert!(
            most <= 4 * MIB,
            "{join_type:?} filter {filter} layout {layout}: a batch of {most} bytes"
        );
        // The target is used, not one row a batch.
        assert!(most >= MIB, "{join_type:?}: at most {most} bytes a batch");
    }
}

#[tokio::test]
async fn a_self_join_of_wide_rows_returns_small_batches() {
    let side = rows(0..24, 1, WIDE);
    for join_type in [JoinType::Inner, JoinType::LeftOuter, JoinType::RightOuter] {
        for filter in [false, true] {
            check(join_type, filter, &side, &side).await;
        }
    }
}

#[tokio::test]
async fn wide_rows_of_one_side_are_enough() {
    let (wide, narrow) = (rows(0..4, 1, WIDE), rows(0..200, 1, 3));
    check(JoinType::Inner, false, &wide, &narrow).await;
    check(JoinType::Inner, false, &narrow, &wide).await;
    // Unique build keys: the direct inner path, each probe row once.
    check(
        JoinType::Inner,
        false,
        &rows(0..400, 8, 3),
        &rows(0..8, 8, WIDE),
    )
    .await;
}

#[tokio::test]
async fn a_few_wide_rows_among_narrow_ones() {
    let mut side = rows(0..60, 1, 10);
    for i in [0, 17, 18, 59] {
        side[i].2 = 2 * MIB - 100;
    }
    check(JoinType::Inner, false, &side, &side).await;
}

#[tokio::test]
async fn build_rows_returned_by_their_marks_come_in_small_batches() {
    let build = rows(0..80, 10, WIDE);
    let some = rows(0..5, 10, 3);
    for join_type in [
        JoinType::RightSemi,
        JoinType::RightAnti,
        JoinType::RightOuter,
    ] {
        check(join_type, false, &some, &build).await;
    }
}

#[tokio::test]
async fn a_spilled_join_returns_small_batches() {
    let (probe, build) = (rows(0..256, 64, 3), rows(0..256, 64, WIDE));
    for join_type in [JoinType::Inner, JoinType::RightOuter] {
        for layout in [false, true] {
            let case = Case {
                join_type,
                filter: false,
                layout,
                limit: 24 * MIB,
                probe: &probe,
                build: &build,
            };
            let (most, spilled) = case.run().await;
            assert!(spilled, "{join_type:?} layout {layout}");
            assert!(most <= MIB, "{join_type:?} layout {layout}: {most} bytes");
        }
    }
}
