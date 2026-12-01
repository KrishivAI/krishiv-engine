// SPDX-License-Identifier: Apache-2.0
//! The output filter (`aggregate/output_filter.rs`): a `HAVING` over the
//! values evaluated before the keys are decoded keeps exactly the groups
//! the filter keeps, in memory and after a spill, in both table layouts.
//! The top-N bound tested at the same place (`OutputBound`) keeps the
//! groups not strictly worse than the bound, and those with a null value;
//! with a tail (C5b) the row layout also drops ties whose tail is after it.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::{Field, Schema};

use super::super::output_filter::{OutputBound, OutputFilter};
use super::*;
use crate::operators::FnPredicate;
use crate::operators::TopBound;

/// `sum(x) > 340_000` over the sum column alone (NULL sums fail).
fn having() -> OutputFilter {
    let schema = Arc::new(Schema::new(vec![Field::new("sum", DataType::Int64, true)]));
    let predicate = FnPredicate(|b: &RecordBatch| {
        Ok(b.column(0)
            .as_primitive::<Int64Type>()
            .iter()
            .map(|v| v.map(|v| v > 340_000))
            .collect::<BooleanArray>())
    });
    OutputFilter::new(Arc::new(predicate), vec![2], schema)
}

fn filtered(input: Arc<dyn ExecNode>, sp: AggregateSpec) -> Arc<dyn ExecNode> {
    let agg = HashAggregate::with_output_filter(HashAggregate::new(sp).unwrap(), having());
    AggregateNode::new(input, agg)
}

/// The rows of `all` (`k|count|sum`) whose sum passes.
fn passing(all: &[String]) -> Vec<String> {
    all.iter()
        .filter(|r| {
            r.split('|')
                .nth(2)
                .and_then(|s| s.parse::<i64>().ok())
                .is_some_and(|s| s > 340_000)
        })
        .cloned()
        .collect()
}

#[tokio::test]
async fn an_output_filter_keeps_exactly_the_passing_groups() {
    let (s, b) = grouped_input(20_000, 500);
    let aggs = || vec![AggregateExpr::count_star("c"), agg(&Sum, 1, &s)];
    let mut all = rows(
        &exec(
            node(scan(&s, b.clone()), spec(&s, vec![0], aggs())),
            Opts::default(),
        )
        .await
        .unwrap()
        .0,
    );
    all.sort();
    let want = passing(&all);
    assert!(!want.is_empty() && want.len() < all.len(), "{}", want.len());
    let mut got = rows(
        &exec(
            filtered(scan(&s, b.clone()), spec(&s, vec![0], aggs())),
            Opts::default(),
        )
        .await
        .unwrap()
        .0,
    );
    got.sort();
    assert_eq!(got, want);
    // Spilled: the disk phase's output passes through the filter too.
    let (_m, scope) = spill_dir();
    let mut sp = spec(&s, vec![0], aggs());
    sp.spill = Some(scope);
    let o = Opts {
        limit: 256 << 10,
        ..Opts::default()
    };
    let (out, m) = exec(filtered(scan(&s, b), sp), o).await.unwrap();
    assert!(extra(&m, "HashAggregate", "spill_runs") > 0);
    let mut got = rows(&out);
    got.sort();
    assert_eq!(got, want);
}

/// The aggregate's rows under a bound of `at` on the sum (output column 2),
/// with the `HAVING` of [`having`] too when `with_having`.
async fn bounded(descending: bool, at: Option<i64>, with_having: bool) -> Vec<String> {
    let (s, b) = grouped_input(20_000, 500);
    let sp = spec(
        &s,
        vec![0],
        vec![AggregateExpr::count_star("c"), agg(&Sum, 1, &s)],
    );
    let bound = Arc::new(TopBound::new(descending));
    if let Some(at) = at {
        bound.offer(at);
    }
    let mut agg = HashAggregate::with_output_bound(
        HashAggregate::new(sp).unwrap(),
        OutputBound::new(2, bound),
    );
    if with_having {
        agg = HashAggregate::with_output_filter(agg, having());
    }
    let node = AggregateNode::new(scan(&s, b), agg);
    let mut got = rows(&exec(node, Opts::default()).await.unwrap().0);
    got.sort();
    got
}

fn sum_of(row: &str) -> Option<i64> {
    row.split('|').nth(2).and_then(|s| s.parse().ok())
}

#[tokio::test]
async fn an_output_bound_keeps_the_groups_not_worse_than_it_and_ties() {
    let all = bounded(true, None, false).await;
    assert_eq!(all.len(), 500);
    // A bound equal to one group's sum: that group ties and stays.
    let at = sum_of(&all[250]).unwrap();
    let want = |keep: &dyn Fn(i64) -> bool| -> Vec<String> {
        all.iter()
            .filter(|r| sum_of(r).is_none_or(keep))
            .cloned()
            .collect()
    };
    let down = bounded(true, Some(at), false).await;
    assert_eq!(down, want(&|v| v >= at));
    assert!(down.len() < all.len() && down.iter().any(|r| sum_of(r) == Some(at)));
    let up = bounded(false, Some(at), false).await;
    assert_eq!(up, want(&|v| v <= at));
    assert!(up.len() < all.len() && up.iter().any(|r| sum_of(r) == Some(at)));
    // With a HAVING too, a group has to pass both.
    let mut passing_sums: Vec<i64> = passing(&all).iter().filter_map(|r| sum_of(r)).collect();
    passing_sums.sort_unstable();
    let mid = passing_sums[passing_sums.len() / 2];
    let both = bounded(false, Some(mid), true).await;
    assert_eq!(both, passing(&want(&|v| v <= mid)));
    assert!(!both.is_empty() && both.len() < passing_sums.len());
    // A bound no group reaches leaves no row; batches without rows are fine.
    assert!(bounded(true, Some(i64::MAX), false).await.is_empty());
}

#[tokio::test]
async fn an_output_bound_passes_groups_with_a_null_value() {
    // Every `x` of key 0 is NULL (multiples of 7 with 7 keys), so its sum is.
    let (s, b) = grouped_input(7_000, 7);
    let sp = spec(
        &s,
        vec![0],
        vec![AggregateExpr::count_star("c"), agg(&Sum, 1, &s)],
    );
    let bound = Arc::new(TopBound::new(true));
    bound.offer(i64::MAX);
    let agg = HashAggregate::with_output_bound(
        HashAggregate::new(sp).unwrap(),
        OutputBound::new(2, bound),
    );
    let got = rows(
        &exec(AggregateNode::new(scan(&s, b), agg), Opts::default())
            .await
            .unwrap()
            .0,
    );
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(got[0].starts_with("0|1000|"), "{got:?}");
    assert_eq!(sum_of(&got[0]), None);
}

#[tokio::test]
async fn an_output_bound_on_a_column_that_is_not_an_integer_value_is_an_error() {
    let (s, b) = grouped_input(1_000, 10);
    let sp = spec(&s, vec![0], vec![AggregateExpr::count_star("c")]);
    // Column 0 is the key, not a value.
    let agg = HashAggregate::with_output_bound(
        HashAggregate::new(sp).unwrap(),
        OutputBound::new(0, Arc::new(TopBound::new(true))),
    );
    let e = exec(AggregateNode::new(scan(&s, b), agg), Opts::default())
        .await
        .unwrap_err();
    assert!(e.to_string().contains("top-N bound column 0"), "{e}");
}

/// The keys of the aggregate's rows (count of each of 500 keys: 40) under a
/// bound of count 40 with the tail key `k`, ascending or `descending`,
/// in the row layout (`rows`) or the columnar table.
async fn tied(k: i64, descending: bool, rows_layout: bool) -> Vec<i64> {
    let (s, b) = grouped_input(20_000, 500);
    let sp = spec(&s, vec![0], vec![AggregateExpr::count_star("c")]);
    let bound = Arc::new(TopBound::with_tail(true, vec![descending]));
    bound.offer_with_tail(40, &[k]);
    let agg = HashAggregate::with_output_bound(
        HashAggregate::new(sp).unwrap(),
        OutputBound::with_tail(1, vec![0], bound),
    );
    let node = AggregateNode::new(scan(&s, b), agg);
    let out = exec_with(node, Opts::default(), rows_layout)
        .await
        .unwrap()
        .0;
    let mut keys: Vec<i64> = rows(&out)
        .iter()
        .map(|r| r.split('|').next().unwrap().parse().unwrap())
        .collect();
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn an_output_bound_with_a_tail_drops_ties_after_it_in_the_row_layout() {
    assert_eq!(tied(123, false, true).await, (0..=123).collect::<Vec<_>>());
    assert_eq!(tied(123, true, true).await, (123..500).collect::<Vec<_>>());
    // The columnar table stores its keys encoded: its ties all pass.
    assert_eq!(tied(123, false, false).await, (0..500).collect::<Vec<_>>());
}
