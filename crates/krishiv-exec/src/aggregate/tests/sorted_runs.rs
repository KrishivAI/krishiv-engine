// SPDX-License-Identifier: Apache-2.0
//! The sorted-runs path of the aggregate (design `P3-sortagg-morsel-runs.md`
//! §3, §4): a memory scan whose morsels stand for row groups, a cell filled
//! with their key ranges, and every answer checked against the plain hash
//! aggregate of the same rows.

use krishiv_io::key_bounds::key_bounds;
use krishiv_io::{ColumnPath, ColumnStatistics, FileStatistics, Precision, ScalarValue};
use krishiv_memory::Spillable;

use super::*;
use crate::operators::{BoundsRefusal, MemoryScan, SortedBounds};
use crate::{LocalState, Operator, OperatorOutput};
use AggregateFunction::{CollectList, CollectSet, First, Last, Mode};
use arrow_array::BooleanArray;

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
    plan_cut(rows, BATCH, bounds, spec, weight, None)
}

/// [`plan_of`] with batches of `batch` rows and `op` between the scan and
/// the aggregate.
fn plan_cut(
    rows: &[(Option<i64>, i64)],
    batch: usize,
    bounds: Option<Arc<SortedBounds>>,
    spec: AggregateSpec,
    weight: impl Fn(usize) -> Weights,
    op: Option<Arc<dyn Operator>>,
) -> (Arc<dyn ExecNode>, Arc<HashAggregate>) {
    let s = input_schema();
    let batches = rows
        .chunks(batch)
        .enumerate()
        .map(|(i, c)| {
            let k = i64s(&c.iter().map(|r| r.0).collect::<Vec<_>>());
            let v = i64s(&c.iter().map(|r| Some(r.1)).collect::<Vec<_>>());
            let data = RecordBatch::try_new(Arc::clone(&s), vec![k, v]).unwrap();
            Batch::with_weights(data, weight(i)).unwrap()
        })
        .collect();
    plan_over(s, batches, bounds, spec, op)
}

/// The aggregate `spec` over `batches` (key column 0), on the run path
/// when `bounds` is given.
fn plan_over(
    s: SchemaRef,
    batches: Vec<Batch>,
    bounds: Option<Arc<SortedBounds>>,
    spec: AggregateSpec,
    op: Option<Arc<dyn Operator>>,
) -> (Arc<dyn ExecNode>, Arc<HashAggregate>) {
    let mut input: Arc<dyn ExecNode> =
        Arc::new(Scan(Arc::new(MemoryScan::try_new(s, batches).unwrap())));
    if let Some(op) = op {
        input = Arc::new(crate::testing::Pipe(input, op));
    }
    let mut agg = HashAggregate::new(spec).unwrap();
    if let Some(cell) = bounds {
        agg = HashAggregate::with_sorted(agg, SortedRuns::new(cell, 0));
    }
    (AggregateNode::new(input, Arc::clone(&agg)), agg)
}

/// Runs `plan` with `slots` drivers and morsels of [`MORSEL`] rows.
async fn run_sorted(
    plan: Arc<dyn ExecNode>,
    slots: usize,
    limit: usize,
) -> crate::Result<Vec<String>> {
    run_cut(plan, slots, limit, BATCH, MORSEL).await
}

/// [`run_sorted`] with batches of `batch` rows and morsels of `morsel`.
async fn run_cut(
    plan: Arc<dyn ExecNode>,
    slots: usize,
    limit: usize,
    batch: usize,
    morsel: usize,
) -> crate::Result<Vec<String>> {
    let runner = QueryRunner::new(TokioExecutor::deterministic(slots)?);
    let root = pool(limit);
    let config = ExecConfig {
        seed: Some(3),
        morsel_rows: morsel,
        batch_size: batch,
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
async fn a_layout_decrease_that_moves_pending_runs_counts_towards_leaving() {
    // One driver, the rows of `a_decrease_moves_pending_runs_to_hash`: the
    // first morsel's decrease moves the pending runs of 2 and 3 and commits
    // none. That is the layout, not chance (no weight, no spill), so the
    // driver leaves after it and the second morsel commits no run.
    let rows: Vec<_> = [1, 2, 2, 3, 2, 3, 5, 8, 10, 11, 12, 13, 14, 15, 16, 20]
        .into_iter()
        .zip(1..)
        .map(|(k, v)| (Some(k), v))
        .collect();
    let ranges = [(1, 8), (10, 20)];
    let (hash, _) = sorted_plan(&rows, None, None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    let (plan, agg) = sorted_plan(&rows, Some(cell(&ranges)), None);
    let got = run_sorted(plan, 1, 1 << 30).await.unwrap();
    assert_eq!(got, want);
    assert_eq!(sink_metric(&agg, "sorted_fallback_morsels"), 1);
    assert_eq!(sink_metric(&agg, "sorted_drivers_left"), 1);
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 0);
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

#[tokio::test]
async fn held_rows_spill_before_pending_runs() {
    // One row per key, 120,000 keys, row groups of 2,000 keys, no output
    // filter: the finished rows outgrow the limit. A refused commit spills
    // the held rows first (§4), so every interior key still commits and the
    // hash table never spills a run. Morsels of one row group: the two
    // drivers' spills meet, and one waits for the other's write of the held
    // rows instead of moving its pending runs. One morsel: the runs commit
    // inside a batch's walk, so a refused commit leaves it part-way.
    const KEYS: i64 = 120_000;
    const GROUP: usize = 2_000;
    let rows: Vec<_> = (0..KEYS).map(|k| (Some(k), k)).collect();
    let step = i64::try_from(GROUP).unwrap();
    let ranges: Vec<(i64, i64)> = (0..KEYS)
        .step_by(GROUP)
        .map(|k| (k, k + step - 1))
        .collect();
    let (hash, _) = plan_cut(
        &rows,
        500,
        None,
        sorted_spec(None),
        |_| Weights::Const(1),
        None,
    );
    let want = run_cut(hash, 1, 1 << 30, 500, GROUP).await.unwrap();
    let interior = u64::try_from(KEYS).unwrap() - 2 * u64::try_from(ranges.len()).unwrap();
    for (morsel, many) in [(GROUP, true), (rows.len(), false)] {
        let (_dir, scope) = spill_dir();
        let (plan, agg) = plan_cut(
            &rows,
            500,
            Some(cell(&ranges)),
            sorted_spec(Some(scope)),
            |_| Weights::Const(1),
            None,
        );
        let got = run_cut(plan, 2, 4 << 20, 500, morsel).await.unwrap();
        assert_eq!(got, want, "morsel {morsel}");
        assert_eq!(
            sink_metric(&agg, "sorted_runs_committed"),
            interior,
            "morsel {morsel}"
        );
        assert!(
            sink_metric(&agg, "sorted_held_spills") > 0,
            "morsel {morsel}"
        );
        assert_eq!(sink_metric(&agg, "spill_runs"), 0, "morsel {morsel}");
        if many {
            assert!(agg.sorted_waited() > 0);
        } else {
            assert!(agg.sorted_resumed() > 0);
        }
    }
}

/// `sum(v) % 500 == 0` over the sum column (output column 1 of
/// [`sorted_spec`]): few groups pass.
fn few_pass() -> OutputFilter {
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "sum",
        DataType::Int64,
        true,
    )]));
    let predicate = crate::operators::FnPredicate(|b: &RecordBatch| {
        Ok(b.column(0)
            .as_primitive::<arrow_array::types::Int64Type>()
            .iter()
            .map(|v| v.map(|v| v % 500 == 0))
            .collect::<BooleanArray>())
    });
    OutputFilter::new(Arc::new(predicate), vec![1], schema)
}

#[tokio::test]
async fn a_drivers_run_table_is_offered_to_its_spill() {
    // An output filter keeps one group in 500, so nothing much is held;
    // two drivers under a limit where the hash path spills. A driver's
    // memory sits in its run table while its hash table holds only the
    // row groups' end keys: its self-spill must be offered the run table
    // (moved to the hash table and written), or a hash apply's refusal
    // fails the query where the hash path finishes. Failed at 192 KiB and
    // 256 KiB before the run table was published as spillable.
    const KEYS: i64 = 120_000;
    const GROUP: usize = 2_000;
    let rows: Vec<_> = (0..KEYS).map(|k| (Some(k), k)).collect();
    let step = i64::try_from(GROUP).unwrap();
    let ranges: Vec<(i64, i64)> = (0..KEYS)
        .step_by(GROUP)
        .map(|k| (k, k + step - 1))
        .collect();
    let filtered = |bounds, spill| {
        let s = input_schema();
        let batches = rows
            .chunks(500)
            .map(|c| {
                let k = i64s(&c.iter().map(|r| r.0).collect::<Vec<_>>());
                let v = i64s(&c.iter().map(|r| Some(r.1)).collect::<Vec<_>>());
                Batch::new(RecordBatch::try_new(Arc::clone(&s), vec![k, v]).unwrap())
            })
            .collect();
        let input: Arc<dyn ExecNode> =
            Arc::new(Scan(Arc::new(MemoryScan::try_new(s, batches).unwrap())));
        let mut agg = HashAggregate::new(sorted_spec(spill)).unwrap();
        agg = HashAggregate::with_output_filter(agg, few_pass());
        if let Some(cell) = bounds {
            agg = HashAggregate::with_sorted(agg, SortedRuns::new(cell, 0));
        }
        (AggregateNode::new(input, Arc::clone(&agg)), agg)
    };
    let (hash, _) = filtered(None, None);
    let want = run_cut(hash, 1, 1 << 30, 500, GROUP).await.unwrap();
    assert_eq!(want.len(), 240, "{want:?}");
    // One and a half and two spill headrooms (192 KiB and 256 KiB when a
    // headroom was 128 KiB).
    for limit in [3 * HEADROOM_FOR_TESTS / 2, 2 * HEADROOM_FOR_TESTS] {
        let (_dir, scope) = spill_dir();
        let (plan, agg) = filtered(Some(cell(&ranges)), Some(scope));
        let got = run_cut(plan, 2, limit, 500, GROUP).await.unwrap();
        assert_eq!(got, want, "limit {limit}");
        assert!(sink_metric(&agg, "spill_runs") > 0, "limit {limit}");
    }
}

#[tokio::test]
async fn a_driver_whose_morsels_fall_back_with_no_run_leaves_the_run_path() {
    // Each row group's keys descend (a range layout not sorted inside):
    // every morsel falls back. One driver leaves the run path after its
    // first morsel, so its later ones never fall back (and may be
    // coalesced); the answer is the hash path's.
    let rows: Vec<_> = (0..6)
        .flat_map(|g| (0..8).rev().map(move |i| (Some(8 * g + i), i)))
        .collect();
    let ranges: Vec<(i64, i64)> = (0..6).map(|g| (8 * g, 8 * g + 7)).collect();
    let (hash, _) = sorted_plan(&rows, None, None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    let (plan, agg) = sorted_plan(&rows, Some(cell(&ranges)), None);
    let got = run_sorted(plan, 1, 1 << 30).await.unwrap();
    assert_eq!(got, want);
    assert_eq!(sink_metric(&agg, "sorted_fallback_morsels"), 1);
    assert_eq!(sink_metric(&agg, "sorted_drivers_left"), 1);
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 0);
    // Three drivers: each leaves after its first morsel, whatever morsels
    // the scheduler gives it. So a driver falls back at most once (at most
    // 3 fallbacks; a driver that never left would fall back on each of its
    // morsels), a driver given a second morsel leaves (6 morsels over at
    // most 3 drivers: at least one), and only a driver that fell back
    // leaves.
    let agg = same_as_hash(&rows, &ranges).await;
    let left = sink_metric(&agg, "sorted_drivers_left");
    let fallbacks = sink_metric(&agg, "sorted_fallback_morsels");
    assert!(fallbacks <= 3, "{fallbacks} fallbacks");
    assert!(
        (1..=fallbacks).contains(&left),
        "{left} left, {fallbacks} fallbacks"
    );
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 0);
}

/// Each driver's own transitions, with the morsels handed out by the test
/// rather than a scheduler: every morsel falls back, so a driver falls back
/// on its first morsel only, leaves at its second, and one given a single
/// morsel never leaves. The totals of the scheduled test above cannot tell
/// a driver that never left from one that had one morsel; this can.
#[tokio::test]
async fn each_driver_given_morsels_by_hand_leaves_at_its_second() {
    let s = input_schema();
    let ranges: Vec<(i64, i64)> = (0..6).map(|g| (8 * g, 8 * g + 7)).collect();
    // Descending keys: no row group is sorted inside.
    let batch = |g: i64| {
        let k: Vec<_> = (8 * g..8 * g + 8).rev().map(Some).collect();
        Batch::new(RecordBatch::try_new(Arc::clone(&s), vec![i64s(&k), i64s(&k)]).unwrap())
    };
    let assignments: [&[&[i64]]; 3] = [
        &[&[0, 3, 4, 5], &[1, 2]],
        &[&[0], &[1], &[2, 3, 4, 5]],
        &[&[0, 1], &[2, 3], &[4, 5]],
    ];
    for drivers in assignments {
        let root = byte_pool(1 << 30);
        let q = QueryContext::new(
            QueryId(14),
            WorkloadClass::Batch,
            ExecConfig::default(),
            root.child("q", Some(1 << 30)),
        );
        let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
        let ctx = TaskContext::new(q, executor, SpillOwner::new(), OperatorId(0), "agg");
        let agg = HashAggregate::with_sorted(
            HashAggregate::new(sorted_spec(None)).unwrap(),
            SortedRuns::new(cell(&ranges), 0),
        );
        let g = Sink::global_state(&*agg, &ctx).unwrap();
        let mut locals: Vec<_> = drivers
            .iter()
            .map(|_| Sink::local_state(&*agg, &ctx, &g).unwrap())
            .collect();
        // Round robin over the drivers, each taking its next morsel.
        let longest = drivers.iter().map(|d| d.len()).max().unwrap();
        for turn in 0..longest {
            for (morsels, l) in drivers.iter().zip(&mut locals) {
                if let Some(&m) = morsels.get(turn) {
                    Sink::position(&*agg, l, &g, u64::try_from(m).unwrap());
                    agg.sink(batch(m), l, &g).unwrap();
                }
            }
        }
        for (morsels, l) in drivers.iter().zip(&locals) {
            assert_eq!(
                Sink::coalesce_input_now(&*agg, l),
                morsels.len() >= 2,
                "{drivers:?}: driver given {morsels:?}"
            );
        }
        let leavers = drivers.iter().filter(|d| d.len() >= 2).count();
        assert_eq!(
            sink_metric(&agg, "sorted_drivers_left"),
            u64::try_from(leavers).unwrap(),
            "{drivers:?}"
        );
        for l in locals {
            agg.combine(l, &g).unwrap();
        }
        agg.finalize(&g, &ctx).await.unwrap();
        // One fallback per driver: its first morsel, whatever came after.
        assert_eq!(
            sink_metric(&agg, "sorted_fallback_morsels"),
            u64::try_from(drivers.len()).unwrap(),
            "{drivers:?}"
        );
        assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 0);
        drop(g);
        assert_eq!(root.reserved(), 0, "{drivers:?}");
    }
}

/// The two answers the driver reads to join a sink's input again
/// (`Sink::may_coalesce_later`, `Sink::coalesce_input_now`): a driver on
/// the run path refuses joined batches until the batch that leaves it, and
/// a driver with no run table (a non-final aggregate over a proved scan)
/// takes them from the start.
#[tokio::test]
async fn a_driver_asks_for_joined_batches_once_it_left_the_run_path() {
    let s = input_schema();
    let bounds = || cell(&[(0, 7), (8, 15), (16, 23)]);
    let root = byte_pool(1 << 30);
    let q = QueryContext::new(
        QueryId(13),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", Some(1 << 30)),
    );
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let ctx = TaskContext::new(q, executor, SpillOwner::new(), OperatorId(0), "agg");
    // Descending keys: no row group is sorted inside, every morsel falls back.
    let batch = |keys: std::ops::Range<i64>| {
        let k: Vec<_> = keys.rev().map(Some).collect();
        Batch::new(RecordBatch::try_new(Arc::clone(&s), vec![i64s(&k), i64s(&k)]).unwrap())
    };
    let agg = HashAggregate::with_sorted(
        HashAggregate::new(sorted_spec(None)).unwrap(),
        SortedRuns::new(bounds(), 0),
    );
    let g = Sink::global_state(&*agg, &ctx).unwrap();
    let mut l = Sink::local_state(&*agg, &ctx, &g).unwrap();
    assert!(
        !Sink::coalesce_input(&*agg),
        "the run path needs morsel batches"
    );
    assert!(Sink::may_coalesce_later(&*agg));
    assert!(!Sink::coalesce_input_now(&*agg, &l), "on the run path");
    // A driver reports the first position before any batch.
    Sink::position(&*agg, &mut l, &g, 0);
    agg.sink(batch(0..8), &mut l, &g).unwrap();
    assert!(!Sink::coalesce_input_now(&*agg, &l), "morsel 0 not ended");
    // Morsel 1's first batch ends morsel 0 with no run: the driver leaves.
    Sink::position(&*agg, &mut l, &g, 1);
    agg.sink(batch(8..16), &mut l, &g).unwrap();
    assert!(Sink::coalesce_input_now(&*agg, &l), "left the run path");
    assert_eq!(sink_metric(&agg, "sorted_drivers_left"), 1);
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 0);
    agg.combine(l, &g).unwrap();
    agg.finalize(&g, &ctx).await.unwrap();

    // A non-final aggregate over the same proved scan keeps no run table.
    let partial = HashAggregate::with_sorted(
        HashAggregate::new(AggregateSpec {
            output: AggregateOutput::Partial,
            ..sorted_spec(None)
        })
        .unwrap(),
        SortedRuns::new(bounds(), 0),
    );
    let g = Sink::global_state(&*partial, &ctx).unwrap();
    let l = Sink::local_state(&*partial, &ctx, &g).unwrap();
    assert!(Sink::may_coalesce_later(&*partial));
    assert!(Sink::coalesce_input_now(&*partial, &l), "no run table");
    partial.combine(l, &g).unwrap();
    partial.finalize(&g, &ctx).await.unwrap();
}

#[tokio::test]
async fn a_driver_that_committed_a_run_keeps_the_run_path() {
    // Three row groups are sorted (their interior keys commit), one
    // descends last: the driver's first morsel commits, so it keeps the
    // run path and the descending one falls back.
    let rows: Vec<_> = (0..24)
        .map(|i| (Some(i), i))
        .chain((0..8).rev().map(|i| (Some(24 + i), i)))
        .collect();
    let ranges: Vec<(i64, i64)> = (0..4).map(|g| (8 * g, 8 * g + 7)).collect();
    let (hash, _) = sorted_plan(&rows, None, None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    let (plan, agg) = sorted_plan(&rows, Some(cell(&ranges)), None);
    let got = run_sorted(plan, 1, 1 << 30).await.unwrap();
    assert_eq!(got, want);
    // 1..=6, 9..=14, 17..=22.
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 18);
    assert_eq!(sink_metric(&agg, "sorted_fallback_morsels"), 1);
    assert_eq!(sink_metric(&agg, "sorted_drivers_left"), 0);
}

#[tokio::test]
async fn a_one_key_row_group_takes_the_hash_path() {
    // Each row group holds one key (min == max), as a table sorted on a
    // low-cardinality column: every key is an endpoint, nothing commits.
    let rows = repeated(1..=4, MORSEL);
    let agg = same_as_hash(&rows, &[(1, 1), (2, 2), (3, 3), (4, 4)]).await;
    assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 0);
    assert_eq!(sink_metric(&agg, "sorted_out_of_bounds"), 0);
}

#[tokio::test]
async fn a_fused_aggregates_exchange_counts_the_committed_groups() {
    // A fused aggregate's exchange report counts every group once: those
    // its runs committed (reported at the commit) and those left in the
    // hash table (reported at the combine). One driver, so no group is in
    // two drivers' reports.
    let rows = repeated(1..=40, 2);
    let ranges: Vec<(i64, i64)> = (1..=40).step_by(4).map(|k| (k, k + 3)).collect();
    let fused = |bounds| {
        let s = input_schema();
        let batches = rows
            .chunks(BATCH)
            .map(|c| {
                let k = i64s(&c.iter().map(|r| r.0).collect::<Vec<_>>());
                let v = i64s(&c.iter().map(|r| Some(r.1)).collect::<Vec<_>>());
                Batch::new(RecordBatch::try_new(Arc::clone(&s), vec![k, v]).unwrap())
            })
            .collect();
        let input: Arc<dyn ExecNode> =
            Arc::new(Scan(Arc::new(MemoryScan::try_new(s, batches).unwrap())));
        let mut agg = HashAggregate::fused(sorted_spec(None)).unwrap();
        if let Some(cell) = bounds {
            agg = HashAggregate::with_sorted(agg, SortedRuns::new(cell, 0));
        }
        (AggregateNode::new(input, Arc::clone(&agg)), agg)
    };
    let (hash, hash_agg) = fused(None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    let (plan, agg) = fused(Some(cell(&ranges)));
    let got = run_sorted(plan, 1, 1 << 30).await.unwrap();
    assert_eq!(got, want);
    assert!(sink_metric(&agg, "sorted_runs_committed") > 0);
    let (hash_stats, stats) = (
        hash_agg.exchange_stats().unwrap(),
        agg.exchange_stats().unwrap(),
    );
    assert_eq!(hash_stats.rows(), 40);
    assert_eq!(stats.rows(), 40);
    assert_eq!(stats.map_tasks(), hash_stats.map_tasks());
}

/// Keeps the rows whose key (column 0) `keep` accepts; `empty` passes a
/// batch left with no rows on as an empty batch.
#[derive(Debug)]
struct KeyFilter {
    keep: fn(i64) -> bool,
    empty: bool,
}

impl Operator for KeyFilter {
    fn schema(&self) -> SchemaRef {
        input_schema()
    }

    fn local_state(&self, _ctx: &TaskContext) -> crate::Result<LocalState> {
        Ok(Box::new(()))
    }

    fn execute(&self, input: &Batch, _local: &mut LocalState) -> crate::Result<OperatorOutput> {
        let k = input.data().column(0).as_primitive::<Int64Type>();
        let mask: BooleanArray = k.iter().map(|v| Some(v.is_some_and(self.keep))).collect();
        let out = input.filter(&mask)?;
        let pass = self.empty || out.num_rows() > 0;
        Ok(OperatorOutput::NeedMoreInput(pass.then_some(out)))
    }
}

#[tokio::test]
async fn a_morsel_the_filter_empties_between_morsels_with_runs() {
    // Three row groups; the filter removes the middle one's rows whole
    // (as no batch, then as empty batches): the runs of the first commit
    // at the third's first batch, and the third's at the input's end.
    let rows: Vec<_> = repeated(1..=4, 2)
        .into_iter()
        .chain(repeated(11..=14, 2))
        .chain(repeated(21..=24, 2))
        .collect();
    let ranges = [(1, 4), (11, 14), (21, 24)];
    let keep: fn(i64) -> bool = |k| !(11..=14).contains(&k);
    for empty in [false, true] {
        let op = || -> Option<Arc<dyn Operator>> { Some(Arc::new(KeyFilter { keep, empty })) };
        let (hash, _) = plan_cut(
            &rows,
            BATCH,
            None,
            sorted_spec(None),
            |_| Weights::Const(1),
            op(),
        );
        let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
        assert_eq!(want.len(), 8);
        for slots in [1, 3] {
            let (plan, agg) = plan_cut(
                &rows,
                BATCH,
                Some(cell(&ranges)),
                sorted_spec(None),
                |_| Weights::Const(1),
                op(),
            );
            assert_eq!(
                run_sorted(plan, slots, 1 << 30).await.unwrap(),
                want,
                "{slots} drivers, empty {empty}"
            );
            // 2, 3, 22, 23.
            assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 4);
        }
    }
}

#[tokio::test]
async fn every_kind_survives_a_rebuild_and_a_move() {
    // `collect_list`, `collect_set`, `first`, `last`, `mode` over `v` and
    // a string `min` over `s`. First morsel, row groups [1, 3] and [5, 8]:
    // 6 arrives in the first batch and commits 2, so the run of 6 is
    // rebuilt (state, merge) and then grows in the second batch. Second
    // morsel, [10, 20]: 12 after 13 is a decrease, so the runs of 11..13
    // move to the hash table as states and their later raw rows follow.
    let s = schema(vec![
        ("k", DataType::Int64),
        ("v", DataType::Int64),
        ("s", DataType::Utf8),
    ]);
    let keys = [
        [2, 2, 6, 6],
        [6, 6, 7, 7],
        [11, 12, 12, 13],
        [12, 11, 13, 13],
    ];
    let vals = [[5, 4, 9, 7], [9, 1, 3, 3], [8, 2, 6, 7], [2, 3, 7, 1]];
    let batches = || -> Vec<Batch> {
        keys.iter()
            .zip(&vals)
            .map(|(k, v)| {
                let text: Vec<String> = v.iter().map(|x| format!("s{x:02}")).collect();
                let cols: Vec<ArrayRef> = vec![
                    Arc::new(Int64Array::from(k.to_vec())),
                    Arc::new(Int64Array::from(v.to_vec())),
                    Arc::new(arrow_array::StringArray::from(text)),
                ];
                Batch::new(RecordBatch::try_new(Arc::clone(&s), cols).unwrap())
            })
            .collect()
    };
    let spec = || {
        spec(
            &s,
            vec![0],
            vec![
                agg(CollectList, 1, &s),
                agg(CollectSet, 1, &s),
                agg(
                    First {
                        ignore_nulls: false,
                    },
                    1,
                    &s,
                ),
                agg(
                    Last {
                        ignore_nulls: false,
                    },
                    1,
                    &s,
                ),
                agg(Mode, 1, &s),
                agg(Min, 2, &s),
            ],
        )
    };
    let (hash, _) = plan_over(Arc::clone(&s), batches(), None, spec(), None);
    let want = run_sorted(hash, 1, 1 << 30).await.unwrap();
    for slots in [1, 3] {
        let bounds = cell(&[(1, 3), (5, 8), (10, 20)]);
        let (plan, agg) = plan_over(Arc::clone(&s), batches(), Some(bounds), spec(), None);
        assert_eq!(
            run_sorted(plan, slots, 1 << 30).await.unwrap(),
            want,
            "{slots} drivers"
        );
        // 2, 6, 7; 11..13 fell back.
        assert_eq!(sink_metric(&agg, "sorted_runs_committed"), 3);
        assert_eq!(sink_metric(&agg, "sorted_fallback_morsels"), 1);
    }
    // The order-sensitive results saw every row: 6 is [9, 7, 9, 1].
    assert!(want.iter().any(|r| r.starts_with("6|")), "{want:?}");
}

/// A spill between morsels, with every run committed and none pending,
/// reports only the bytes the pool gets back: the run table's spare
/// capacity it drops, not its whole reservation (which it once counted as
/// freed with nothing moved).
#[tokio::test]
async fn a_spill_with_no_pending_run_reports_what_it_frees() {
    const KEYS: i64 = 1_000;
    let s = input_schema();
    let (_m, scope) = spill_dir();
    let agg = HashAggregate::with_sorted(
        HashAggregate::new(AggregateSpec {
            spill: Some(scope),
            // Weighted rows: no `min` / `max`.
            ..spec(
                &s,
                vec![0],
                vec![agg(Sum, 1, &s), agg(Count, 1, &s), agg(Avg, 1, &s)],
            )
        })
        .unwrap(),
        SortedRuns::new(cell(&[(0, KEYS - 1), (KEYS, 2 * KEYS - 1)]), 0),
    );
    let root = byte_pool(1 << 30);
    let q = QueryContext::new(
        QueryId(11),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", Some(1 << 30)),
    );
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let ctx = TaskContext::new(q, executor, SpillOwner::new(), OperatorId(0), "agg");
    let g = Sink::global_state(&*agg, &ctx).unwrap();
    let mut l = Sink::local_state(&*agg, &ctx, &g).unwrap();
    let keys: Vec<_> = (0..KEYS).map(Some).collect();
    let first = RecordBatch::try_new(Arc::clone(&s), vec![i64s(&keys), i64s(&keys)]).unwrap();
    agg.sink(Batch::new(first), &mut l, &g).unwrap();
    // The morsel ends; the next batch commits its runs, and its weights
    // send its one row to the hash table, so no run is pending.
    Sink::position(&*agg, &mut l, &g, 1);
    let one = i64s(&[Some(KEYS)]);
    let second = RecordBatch::try_new(Arc::clone(&s), vec![Arc::clone(&one), one]).unwrap();
    let weighted = Batch::with_weights(second, Weights::Column(Int64Array::from(vec![2]))).unwrap();
    agg.sink(weighted, &mut l, &g).unwrap();
    // Every key but the row group's two ends (on the hash path).
    assert_eq!(
        sink_metric(&agg, "sorted_runs_committed"),
        u64::try_from(KEYS).unwrap() - 2
    );
    let before = root.reserved();
    // A target past the held rows, so the spill goes on to the runs.
    let freed = agg.spill(&mut l, 1 << 40, &ctx).await.unwrap();
    assert!(freed > 0, "the run table's spare capacity is given back");
    // A pool counting single bytes: exactly what it got back is reported
    // (before, the run table's 15,968 reserved bytes were reported with
    // none returned), and nothing stays reserved: the held rows and the
    // table are on disk and `trim` gave back the run table's spare bytes.
    let dropped = before - root.reserved();
    assert_eq!(freed, dropped);
    assert_eq!(root.reserved(), 0);
    agg.combine(l, &g).unwrap();
    agg.finalize(&g, &ctx).await.unwrap();
}

/// A spill that finds an empty table and nothing combined still clears
/// the spillable bytes its run table published: once `trim` gave them back
/// the signal no longer offers them to the next arbitration round.
#[tokio::test]
async fn a_spill_of_runs_alone_clears_its_signal() {
    let s = input_schema();
    let (_m, scope) = spill_dir();
    let agg = HashAggregate::with_sorted(
        HashAggregate::new(AggregateSpec {
            spill: Some(scope),
            ..spec(&s, vec![0], vec![agg(Sum, 1, &s), agg(Count, 1, &s)])
        })
        .unwrap(),
        SortedRuns::new(cell(&[(0, 999), (1_000, 1_999), (2_000, 2_999)]), 0),
    );
    let root = byte_pool(1 << 30);
    let q = QueryContext::new(
        QueryId(12),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", Some(1 << 30)),
    );
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let ctx = TaskContext::new(q, executor, SpillOwner::new(), OperatorId(0), "agg");
    let g = Sink::global_state(&*agg, &ctx).unwrap();
    let mut l = Sink::local_state(&*agg, &ctx, &g).unwrap();
    let batch = |keys: std::ops::Range<i64>| {
        let k: Vec<_> = keys.map(Some).collect();
        Batch::new(RecordBatch::try_new(Arc::clone(&s), vec![i64s(&k), i64s(&k)]).unwrap())
    };
    let empty = || batch(0..0);
    // Morsel 0, then an empty batch of morsel 1 commits its runs; its two
    // ends are in the table, which the first spill writes.
    agg.sink(batch(0..1_000), &mut l, &g).unwrap();
    Sink::position(&*agg, &mut l, &g, 1);
    agg.sink(empty(), &mut l, &g).unwrap();
    agg.spill(&mut l, 1 << 40, &ctx).await.unwrap();
    // Morsel 1's interior keys only (no end: nothing on the hash path),
    // committed by morsel 2's empty batch: the table stays empty and the
    // run table's spare capacity is offered.
    agg.sink(batch(1_001..1_999), &mut l, &g).unwrap();
    Sink::position(&*agg, &mut l, &g, 2);
    agg.sink(empty(), &mut l, &g).unwrap();
    let signal = ctx.consumer().signal();
    assert!(
        signal.spillable_bytes() > 0,
        "the spare capacity is offered"
    );
    let freed = agg.spill(&mut l, 1 << 40, &ctx).await.unwrap();
    assert!(freed > 0, "the spare capacity is given back");
    assert_eq!(
        signal.spillable_bytes(),
        0,
        "nothing left to free is still offered"
    );
    agg.combine(l, &g).unwrap();
    agg.finalize(&g, &ctx).await.unwrap();
}

/// [`pool`] with a quantum of one byte, so a reservation's drop is seen
/// exactly at the root.
fn byte_pool(limit: usize) -> Arc<TreePool> {
    TreePool::with_clock(
        &MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            spill_wait_timeout: Duration::from_secs(5),
            abort_release_timeout: Duration::from_secs(30),
            spill_scratch_reserve: krishiv_memory::DEFAULT_SPILL_SCRATCH_RESERVE,
            resident_guard: true,
        },
        Arc::new(TokioClock),
    )
}

/// A `count_min_sketch` stays on the hash path, which reserves the copies of
/// its counters; a plain aggregate beside the same bounds does not.
#[tokio::test]
async fn a_count_min_sketch_never_runs_sorted() {
    let rows = repeated(1..=4, 2);
    let s = input_schema();
    let f = AggregateFunction::CountMinSketch {
        depth: 2,
        width: 64,
        seed: 1,
    };
    let sketch = AggregateExpr::new(f, 1, DataType::Int64, "sketch".to_owned());
    let run = |bounds| {
        let sp = spec(&s, vec![0], vec![agg(Sum, 1, &s), sketch.clone()]);
        plan_of(&rows, bounds, sp, |_| Weights::Const(1))
    };
    let (plan, sorted) = run(Some(cell(&[(1, 4)])));
    assert!(Sink::coalesce_input(&*sorted), "on the run path");
    let got = run_sorted(plan, 1, 1 << 30).await.unwrap();
    assert_eq!(got.len(), 4);
    assert_eq!(got, run_sorted(run(None).0, 1, 1 << 30).await.unwrap());
}
