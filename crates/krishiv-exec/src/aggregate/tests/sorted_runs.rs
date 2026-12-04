// SPDX-License-Identifier: Apache-2.0
//! The sorted-runs path of the aggregate (design `P3-sortagg-morsel-runs.md`
//! §3, §4): a memory scan whose morsels stand for row groups, a cell filled
//! with their key ranges, and every answer checked against the plain hash
//! aggregate of the same rows.

use krishiv_io::key_bounds::key_bounds;
use krishiv_io::{ColumnPath, ColumnStatistics, FileStatistics, Precision, ScalarValue};

use super::*;
use crate::operators::{BoundsRefusal, MemoryScan, SortedBounds};

/// Rows per morsel (and per row group): two batches of `BATCH` rows.
const BATCH: usize = 4;
const MORSEL: usize = 2 * BATCH;

/// `ranges` as the cell a scan would fill.
fn cell(ranges: &[(i64, i64)]) -> Arc<SortedBounds> {
    let column = ColumnPath::new("k");
    let units: Vec<FileStatistics> = ranges
        .iter()
        .map(|&(min, max)| {
            let mut c = ColumnStatistics::new(column.clone());
            c.min = Precision::Exact(ScalarValue::Int64(min));
            c.max = Precision::Exact(ScalarValue::Int64(max));
            let mut unit = FileStatistics::with_rows(Precision::Exact(MORSEL as u64));
            unit.columns.push(c);
            unit
        })
        .collect();
    let cell = Arc::new(SortedBounds::new());
    cell.fill(key_bounds(&units, &column).map_err(BoundsRefusal::Key));
    cell
}

fn input_schema() -> SchemaRef {
    schema(vec![("k", DataType::Int64), ("v", DataType::Int64)])
}

/// The aggregate of `sum(v), count(v), min(v), max(v), avg(v)` by `k`.
fn sorted_spec(spill: Option<SpillScope>) -> AggregateSpec {
    let s = input_schema();
    let aggs = vec![
        agg(Sum, 1, &s),
        agg(Count, 1, &s),
        agg(Min, 1, &s),
        agg(Max, 1, &s),
        agg(Avg, 1, &s),
    ];
    AggregateSpec {
        spill,
        ..spec(&s, vec![0], aggs)
    }
}

/// A plan over `rows` (`(k, v)`, cut into batches of [`BATCH`] rows and
/// morsels of [`MORSEL`]), on the run path when `bounds` is given.
fn sorted_plan(
    rows: &[(Option<i64>, i64)],
    bounds: Option<Arc<SortedBounds>>,
    spill: Option<SpillScope>,
) -> (Arc<dyn ExecNode>, Arc<HashAggregate>) {
    plan_of(rows, bounds, sorted_spec(spill), |_| Weights::Const(1))
}

/// [`sorted_plan`] with `spec`, batch `i` carrying `weight(i)`.
fn plan_of(
    rows: &[(Option<i64>, i64)],
    bounds: Option<Arc<SortedBounds>>,
    spec: AggregateSpec,
    weight: impl Fn(usize) -> Weights,
) -> (Arc<dyn ExecNode>, Arc<HashAggregate>) {
    let s = input_schema();
    let batches = rows
        .chunks(BATCH)
        .enumerate()
        .map(|(i, c)| {
            let k = i64s(&c.iter().map(|r| r.0).collect::<Vec<_>>());
            let v = i64s(&c.iter().map(|r| Some(r.1)).collect::<Vec<_>>());
            let data = RecordBatch::try_new(Arc::clone(&s), vec![k, v]).unwrap();
            Batch::with_weights(data, weight(i)).unwrap()
        })
        .collect();
    let scan = Arc::new(Scan(Arc::new(MemoryScan::try_new(s, batches).unwrap())));
    let mut agg = HashAggregate::new(spec).unwrap();
    if let Some(cell) = bounds {
        agg = HashAggregate::with_sorted(agg, SortedRuns::new(cell, 0));
    }
    (AggregateNode::new(scan, Arc::clone(&agg)), agg)
}

/// Runs `plan` with `slots` drivers and morsels of [`MORSEL`] rows.
async fn run_sorted(
    plan: Arc<dyn ExecNode>,
    slots: usize,
    limit: usize,
) -> crate::Result<Vec<String>> {
    let runner = QueryRunner::new(TokioExecutor::deterministic(slots)?);
    let root = pool(limit);
    let config = ExecConfig {
        seed: Some(3),
        morsel_rows: MORSEL,
        batch_size: BATCH,
        ..ExecConfig::default()
    };
    let q = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", Some(limit)),
    );
    let mut stream = runner.execute(plan, Arc::clone(&q)).await?;
    let mut out = Vec::new();
    let mut err = None;
    while let Some(b) = stream.next().await {
        match b {
            Ok(b) => out.push(b),
            Err(e) => err = Some(e),
        }
    }
    drop(stream);
    q.finished().await;
    assert_eq!(root.reserved(), 0, "memory left after the query");
    let mut rows = rows(&out);
    rows.sort_unstable();
    err.map_or(Ok(rows), Err)
}

/// Runs `rows` on the run path over `ranges` and on the hash path; the
/// answers must be equal. Returns the run path's aggregate (counters).
async fn same_as_hash(rows: &[(Option<i64>, i64)], ranges: &[(i64, i64)]) -> Arc<HashAggregate> {
    let (hash, _) = sorted_plan(rows, None, None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    let mut last = None;
    for slots in [1, 3] {
        let (plan, agg) = sorted_plan(rows, Some(cell(ranges)), None);
        let got = run_sorted(plan, slots, 1 << 30).await.unwrap();
        assert_eq!(got, want, "{slots} drivers");
        last = Some(agg);
    }
    last.unwrap()
}

/// Rows `(k, k)` for each key, `n` times each, keys ascending.
fn repeated(keys: impl IntoIterator<Item = i64>, n: usize) -> Vec<(Option<i64>, i64)> {
    keys.into_iter()
        .flat_map(|k| std::iter::repeat_n((Some(k), k), n))
        .collect()
}

#[tokio::test]
async fn sorted_morsels_commit_their_interior_keys() {
    // Morsels [1, 1, 2, 2, 3, 3, 4, 4] [4, 4, 5, 5, 6, 6, 7, 7]: they
    // share 4, an endpoint (hash path); 1 and 7 are ends too.
    let rows = repeated(1..=7, 2)
        .into_iter()
        .flat_map(|r| if r.0 == Some(4) { vec![r, r] } else { vec![r] })
        .collect::<Vec<_>>();
    let agg = same_as_hash(&rows, &[(1, 4), (4, 7)]).await;
    // 2, 3, 5, 6.
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 4);
    assert_eq!(sink_metric(&agg, "sorted_fallback_morsels"), 0);
    assert!(!Sink::coalesce_input(&*agg));
}

#[tokio::test]
async fn runs_span_batches_and_nulls() {
    // Key 2 spans both batches of the first morsel, NULLs between.
    let rows = vec![
        (Some(1), 1),
        (Some(2), 2),
        (None, 5),
        (Some(2), 3),
        (None, 7),
        (Some(2), 4),
        (Some(2), 6),
        (Some(9), 9),
        (Some(10), 1),
        (Some(11), 2),
        (Some(12), 3),
        (Some(13), 4),
        (Some(14), 5),
        (Some(15), 6),
        (Some(16), 7),
        (Some(20), 8),
    ];
    let agg = same_as_hash(&rows, &[(1, 9), (10, 20)]).await;
    // 2 in the first; 11..=16 in the second.
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 7);
}

#[tokio::test]
async fn a_decrease_moves_pending_runs_to_hash() {
    // The first morsel's rows are out of order after its first batch: the
    // runs of 2 and 3 move to the hash table and the rest follows them.
    let rows = vec![
        (Some(1), 1),
        (Some(2), 2),
        (Some(2), 3),
        (Some(3), 4),
        (Some(2), 5),
        (Some(3), 6),
        (Some(5), 7),
        (Some(8), 8),
        (Some(10), 1),
        (Some(11), 2),
        (Some(12), 3),
        (Some(13), 4),
        (Some(14), 5),
        (Some(15), 6),
        (Some(16), 7),
        (Some(20), 8),
    ];
    let agg = same_as_hash(&rows, &[(1, 8), (10, 20)]).await;
    assert_eq!(sink_metric(&agg, "sorted_fallback_morsels"), 1);
    // 11..=16 of the second morsel.
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 6);
}

#[tokio::test]
async fn a_row_past_the_range_commits_mid_morsel() {
    // One morsel holds two row groups' keys ([1, 3] and [5, 8]): 2 commits
    // when 5 arrives, the rest at the morsel's end.
    let rows = vec![
        (Some(1), 1),
        (Some(2), 2),
        (Some(2), 3),
        (Some(3), 4),
        (Some(5), 5),
        (Some(6), 6),
        (Some(6), 7),
        (Some(8), 8),
    ];
    let agg = same_as_hash(&rows, &[(1, 3), (5, 8)]).await;
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 2);
}

#[tokio::test]
async fn statistics_that_lie_send_keys_to_hash() {
    // 40 is in no range: hash path, counted; the answer is still the hash
    // aggregate's (both paths see each key whole here).
    let rows = vec![
        (Some(1), 1),
        (Some(2), 2),
        (Some(3), 3),
        (Some(40), 4),
        (Some(40), 5),
        (Some(41), 6),
        (Some(42), 7),
        (Some(50), 8),
    ];
    let agg = same_as_hash(&rows, &[(1, 3), (41, 50)]).await;
    assert_eq!(sink_metric(&agg, "sorted_out_of_bounds"), 2);
}

#[tokio::test]
async fn keys_at_the_ends_of_i64() {
    let rows = vec![
        (Some(i64::MIN), 1),
        (Some(i64::MIN + 1), 2),
        (Some(i64::MIN + 1), 3),
        (Some(0), 4),
        (Some(1), 5),
        (Some(i64::MAX - 1), 6),
        (Some(i64::MAX - 1), 7),
        (Some(i64::MAX), 8),
    ];
    let agg = same_as_hash(&rows, &[(i64::MIN, 0), (1, i64::MAX)]).await;
    // MIN + 1 and MAX - 1; the rest are ends.
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 2);
}

#[tokio::test]
async fn an_ansi_overflow_raises_as_on_the_hash_path() {
    let rows = vec![
        (Some(1), 1),
        (Some(2), i64::MAX),
        (Some(2), 1),
        (Some(3), 1),
        (Some(4), 1),
        (Some(5), 1),
        (Some(6), 1),
        (Some(9), 1),
    ];
    let (hash, _) = sorted_plan(&rows, None, None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap_err();
    let (plan, _) = sorted_plan(&rows, Some(cell(&[(1, 9)])), None);
    let got = run_sorted(plan, 1, 1 << 30).await.unwrap_err();
    assert_eq!(got.error_class(), want.error_class(), "{got}");
}

#[tokio::test]
async fn a_failed_proof_keeps_the_hash_path_and_coalescing() {
    let refused = Arc::new(SortedBounds::new());
    refused.fill(Err(BoundsRefusal::FooterNotCached));
    let rows = repeated(1..=8, 2);
    let (plan, agg) = sorted_plan(&rows, Some(refused), None);
    let (hash, _) = sorted_plan(&rows, None, None);
    assert_eq!(
        run_sorted(plan, 2, 1 << 30).await.unwrap(),
        run_sorted(hash, 2, 1 << 30).await.unwrap()
    );
    assert!(Sink::coalesce_input(&*agg));
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 0);
    let text = Sink::extra_metrics(&*agg)
        .into_iter()
        .find(|(n, _)| n == "sorted_bounds")
        .map(|(_, v)| v);
    assert_eq!(
        text,
        Some(crate::metrics::Metric::Text("footer not cached".to_owned()))
    );
}

#[tokio::test]
async fn under_a_small_limit_runs_and_finished_rows_spill() {
    // Many groups and no output filter: the finished rows (one per group)
    // and the hash table both spill; the answer is the hash path's.
    let keys = 0..6_000_i64;
    let rows: Vec<_> = keys.flat_map(|k| [(Some(k), k), (Some(k), 1)]).collect();
    let ranges: Vec<(i64, i64)> = (0..6_000_i64)
        .step_by(MORSEL / 2)
        .map(|k| (k, k + i64::try_from(MORSEL / 2).unwrap() - 1))
        .collect();
    let (hash, _) = sorted_plan(&rows, None, None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    let (_dir, scope) = spill_dir();
    let (plan, agg) = sorted_plan(&rows, Some(cell(&ranges)), Some(scope));
    let got = run_sorted(plan, 2, 1 << 20).await.unwrap();
    assert_eq!(got, want);
    assert!(sink_metric(&agg, "sorted_runs_committed") > 0);
    assert!(sink_metric(&agg, "sorted_held_spills") > 0);
}

#[tokio::test]
async fn a_weighted_batch_counts_as_a_decrease() {
    // The second batch of the first morsel carries weights: the morsel's
    // pending runs and its remaining rows go to the hash table, scaled; the
    // second morsel is on the run path again.
    let rows = repeated(1..=8, 2);
    let s = input_schema();
    let spec = || {
        spec(
            &s,
            vec![0],
            vec![agg(Sum, 1, &s), agg(Count, 1, &s), agg(Avg, 1, &s)],
        )
    };
    let weight = |i: usize| {
        if i == 1 {
            Weights::Column(Int64Array::from(vec![2, 3, 1, 2]))
        } else {
            Weights::Const(1)
        }
    };
    let (hash, _) = plan_of(&rows, None, spec(), weight);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    for slots in [1, 3] {
        let (plan, agg) = plan_of(&rows, Some(cell(&[(1, 4), (5, 8)])), spec(), weight);
        assert_eq!(
            run_sorted(plan, slots, 1 << 30).await.unwrap(),
            want,
            "{slots} drivers"
        );
        assert_eq!(sink_metric(&agg, "sorted_fallback_morsels"), 1);
        // 6 and 7 of the second morsel (5 and 8 are its ends).
        assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 2);
    }
    // The weights reached the answer: key 3 is sum 3*2 + 3*3, count 5.
    assert!(want.iter().any(|r| r.starts_with("3|15|5|")), "{want:?}");
}
