// SPDX-License-Identifier: Apache-2.0
//! Replays the plain GROUP BY runs of Spark 4.2.0, batch by batch.

use arrow_array::{BooleanArray, Float64Array, Int64Array};

use super::*;
use crate::state_layout::RestoreFrom;

const GOLDEN: &str =
    include_str!("../../../../../tests/fixtures/spark-4.2.0/stream-aggregation/aggregation.json");

/// The runs of `count(*) AS c, sum(v) AS s` by `k` or over all rows.
const PLAIN: [&str; 8] = [
    "global_complete",
    "global_update",
    "null_key_plain_complete",
    "null_key_plain_update",
    "plain_complete",
    "plain_update",
    "state_format_v1_plain_update",
    "state_format_v2_plain_update",
];

/// Cases of other parts: session windows, an aggregate above another, and what the planner or the start of a query
/// decides. `restart_tumbling_10s_to_20s` is replayed by its name.
const NOT_HERE: [&str; 12] = [
    "expansion_",
    "multi_agg_",
    "null_time_session_",
    "plain_append_refused",
    "restart_plain_count_to_count_distinct",
    "restart_session_",
    "restart_tumbling_add_",
    "restart_tumbling_count_",
    "restart_tumbling_to_",
    "session_",
    "state_format_",
    "tumbling_append_nowm_refused",
];

/// Functions that are not this operator's: DISTINCT is refused by the planner, the forms are an expand, a filter
/// or a projection around the aggregate, and the engine has no sketch or histogram function here.
const FUNCTIONS_NOT_HERE: [&str; 15] = [
    "avg_distinct",
    "count_distinct",
    "count_distinct_filter_where",
    "count_distinct_two_cols",
    "count_min_sketch",
    "first_value_order_by_within_group",
    "form_cube",
    "form_group_by_expr",
    "form_grouping_sets",
    "form_having",
    "form_rollup",
    "histogram_numeric",
    "hll_sketch_agg",
    "listagg_distinct",
    "sum_distinct",
];

pub(super) fn goldens() -> Map<String, Value> {
    match serde_json::from_str(GOLDEN).expect("the goldens") {
        Value::Object(cases) => cases,
        _ => panic!("the goldens are an object"),
    }
}

pub(super) fn list<'a>(value: &'a Value, name: &str) -> &'a Vec<Value> {
    value[name].as_array().unwrap_or_else(|| panic!("{name}"))
}

/// Checks the operator's columns against Spark's: their order, names, types and nullability.
fn check_schema(name: &str, case: &Value, run: &Run) {
    let found: Vec<Value> = run
        .op
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let data_type = DataType::from_arrow_field(field).expect("a type");
            json!([field.name(), data_type.simple_string(), field.is_nullable()])
        })
        .collect();
    assert_eq!(&found, list(case, "schema"), "{name}: the result columns");
}

fn input(step: &Value) -> RecordBatch {
    let found: Vec<Row<'_>> = list(step, "input")
        .iter()
        .map(|row| {
            let v = row["v"].as_i64().map(|v| i32::try_from(v).expect("an int"));
            (row["k"].as_str(), v)
        })
        .collect();
    rows(&found)
}

pub(super) fn mode(case: &Value) -> StreamAggregateOutput {
    match case["mode"].as_str() {
        Some("update") => Update,
        Some("complete") => Complete,
        Some("append") => Append,
        other => panic!("mode {other:?}"),
    }
}

async fn replay(name: &str, case: &Value, checkpoint_every: u64) {
    let keyed = !name.starts_with("global");
    let mut run = Run::new(spec(&Arc::new(MemoryBackend::new()), keyed, mode(case))).await;
    check_schema(name, case, &run);
    let mut replayed = 0;
    for step in list(case, "steps") {
        if step["input"].is_null() {
            continue;
        }
        let batches = list(step, "batches");
        assert!(
            batches.len() <= 1,
            "{name}: a plain aggregate has no extra batch"
        );
        let Some(batch) = batches.first() else {
            continue;
        };
        run.begin().await;
        // A source hands on no batch without rows.
        if !list(step, "input").is_empty() {
            run.push(input(step)).await;
        }
        let checkpoint = run.epoch.is_multiple_of(checkpoint_every);
        let out = run
            .barrier(if checkpoint {
                BarrierKind::Checkpoint
            } else {
                BarrierKind::EpochOnly
            })
            .await;
        let at = format!("{name}, batch {}", batch["batchId"]);
        assert_eq!(
            json_rows(&out.batches),
            normal(list(batch, "rows").clone()),
            "{at}"
        );
        let state = &batch["progress"]["stateOperators"][0];
        assert_eq!(state["numRowsTotal"], run.entries().await, "{at}");
        assert_eq!(state["numRowsUpdated"], out.updated, "{at}");
        assert_eq!(state["numRowsRemoved"], 0, "{at}");
        if let Some(snapshots) = out.snapshots {
            run = run.restart(snapshots).await;
        }
        replayed += 1;
    }
    assert!(replayed > 0, "{name}");
}

async fn replay_all(checkpoint_every: u64) {
    let cases = goldens();
    for name in PLAIN {
        replay(name, &cases[name], checkpoint_every).await;
    }
}

#[tokio::test]
async fn sparks_plain_runs_with_a_restart_after_every_batch() {
    replay_all(1).await;
}

#[tokio::test]
async fn sparks_plain_runs_with_a_restart_after_every_second_batch() {
    replay_all(2).await;
}

#[tokio::test]
async fn sparks_plain_runs_with_a_restart_after_every_third_batch() {
    replay_all(3).await;
}

#[tokio::test]
async fn sparks_plain_runs_without_a_restart() {
    replay_all(1_000).await;
}

#[test]
fn every_golden_is_replayed_or_skipped_by_name() {
    let mut functions = 0;
    for name in goldens().keys() {
        if let Some(function) = name.strip_prefix("agg_fn_") {
            let function = function
                .strip_suffix("_update")
                .or_else(|| function.strip_suffix("_complete"))
                .unwrap_or(function);
            if !FUNCTIONS_NOT_HERE.contains(&function) && !function.starts_with("sum_long_") {
                assert!(function_case(function).is_some(), "{name}");
                functions += 1;
            }
            continue;
        }
        assert!(
            name == "_meta"
                || name == "restart_plain_update_to_complete"
                || name == "restart_tumbling_10s_to_20s"
                || PLAIN.contains(&name.as_str())
                || windows::WINDOWED.iter().any(|case| case.0 == name)
                || NOT_HERE.iter().any(|prefix| name.starts_with(prefix)),
            "{name}"
        );
    }
    assert_eq!(functions, 35);
}

/// The state does not depend on the output mode, so a query may restart with another one.
#[tokio::test]
async fn a_query_restarts_from_update_to_complete() {
    let cases = goldens();
    let case = &cases["restart_plain_update_to_complete"];
    // `RESTART_ROWS` of the generator, before and after the restart.
    let input = [
        (Some("a"), Some(5)),
        (Some("b"), Some(7)),
        (Some("a"), None),
    ];
    let backend = Arc::new(MemoryBackend::new());
    let counts = |output| {
        let count = vec![AggregateExpr::count_star("c")];
        spec_of(&backend, schema(), &[0], count, output)
    };
    let mut run = Run::new(counts(Update)).await;
    run.begin().await;
    run.push(rows(&input)).await;
    let snapshots = run.barrier(BarrierKind::Checkpoint).await.snapshots;
    let mut run = Run::new(StreamAggregateSpec {
        restore: RestoreFrom::for_tests(&snapshots.expect("snapshots")),
        ..counts(Complete)
    })
    .await;
    run.epoch = 1;
    assert_eq!(
        run.epoch(&input, BarrierKind::Checkpoint).await,
        normal(list(&case["restart_batches"][0], "rows").clone())
    );
}

/// The columns the functions read: `k, t, v, g`, then `v` and `t` as doubles, `v > 1`, `v > 5` and the double key.
fn function_input(range: Range<usize>) -> RecordBatch {
    let v = [Some(5), Some(7), Some(1), None];
    let t = [1_i64, 2, 3, 4];
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("k", Arc::new(StringArray::from(vec!["a", "a", "b", "a"]))),
        ("t", Arc::new(Int64Array::from(t.to_vec()))),
        ("v", Arc::new(Int32Array::from(v.to_vec()))),
        ("g", Arc::new(StringArray::from(vec!["x", "y", "x", "x"]))),
        (
            "vd",
            Arc::new(v.iter().map(|v| v.map(f64::from)).collect::<Float64Array>()),
        ),
        ("td", Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0]))),
        (
            "gt1",
            Arc::new(v.iter().map(|v| v.map(|v| v > 1)).collect::<BooleanArray>()),
        ),
        (
            "gt5",
            Arc::new(v.iter().map(|v| v.map(|v| v > 5)).collect::<BooleanArray>()),
        ),
        (
            "d",
            Arc::new(Float64Array::from(vec![-0.0, 0.0, f64::NAN, f64::NAN])),
        ),
    ];
    let columns = columns.into_iter().map(|(name, c)| (name, c, true));
    let batch = RecordBatch::try_from_iter_with_nullable(columns).expect("a batch");
    batch.slice(range.start, range.len())
}

/// The key column and the aggregate of a function case.
fn function_case(name: &str) -> Option<(usize, Option<AggregateExpr>)> {
    use AggregateFunction as F;
    let v = |f| AggregateExpr::new(f, 2, ArrowType::Int32, "r");
    let vd = |f| AggregateExpr::new(f, 4, ArrowType::Float64, "r");
    let by = |f| AggregateExpr::by(f, (2, 1), (ArrowType::Int32, ArrowType::Int64), "r");
    let median = F::Percentile {
        percentages: vec![0.5],
        array: false,
        reverse: false,
    };
    let expr = match name {
        "count_star" => AggregateExpr::count_star("r"),
        "count_col" => v(F::Count),
        "sum" => v(F::Sum),
        "try_sum" => v(F::TrySum),
        "avg" => vd(F::Avg),
        "min" => v(F::Min),
        "max" => v(F::Max),
        "first" => v(F::First {
            ignore_nulls: false,
        }),
        "first_ignore_nulls" => v(F::First { ignore_nulls: true }),
        "last" => v(F::Last {
            ignore_nulls: false,
        }),
        "any_value" => v(F::AnyValue {
            ignore_nulls: false,
        }),
        "stddev" => vd(F::StddevSamp),
        "var_pop" => vd(F::VarPop),
        "bit_and" => v(F::BitAnd),
        "bool_and" => AggregateExpr::new(F::Min, 6, ArrowType::Boolean, "r"),
        "collect_list" => v(F::CollectList),
        "collect_set" => v(F::CollectSet),
        "max_by" => by(F::MaxBy),
        "min_by" => by(F::MinBy),
        "mode" => v(F::Mode),
        "median" | "percentile" => vd(median),
        "percentile_approx" => v(F::PercentileApprox {
            percentages: vec![0.5],
            array: false,
            accuracy: 10_000,
        }),
        "approx_count_distinct" => v(F::ApproxCountDistinct { p: 9 }),
        "string_agg" => AggregateExpr::listagg(
            F::ListAgg {
                delimiter: b",".to_vec(),
                orders: Vec::new(),
            },
            3,
            // The planner types string arguments as views, whatever the input column holds.
            ArrowType::Utf8View,
            Vec::new(),
            Vec::new(),
            "r",
        ),
        "corr" => AggregateExpr {
            args: vec![4, 5],
            ..AggregateExpr::new(F::Corr, 4, ArrowType::Float64, "r")
        },
        "sum_filter_where" => AggregateExpr {
            mask: Some(7),
            ..v(F::Sum)
        },
        "form_select_distinct" => return Some((0, None)),
        "form_group_by_float_key_nan_negzero" => {
            return Some((8, Some(AggregateExpr::count_star("c"))));
        }
        _ => return None,
    };
    Some((0, Some(expr)))
}

/// Every function over one batch as Spark ran it, and over a checkpoint and a restart between any two rows: the
/// state of a function goes through the store and merges to the same value.
#[tokio::test]
async fn sparks_functions_over_one_batch_and_over_a_restart() {
    for (name, case) in goldens() {
        let Some(function) = name.strip_prefix("agg_fn_") else {
            continue;
        };
        let function = function
            .strip_suffix("_update")
            .or_else(|| function.strip_suffix("_complete"));
        let Some((key, expr)) = function.and_then(function_case) else {
            continue;
        };
        assert_eq!(case["outcome"], "ran", "{name}");
        let expected = normal(list(&case, "rows").clone());
        for cut in 0..4 {
            let backend = Arc::new(MemoryBackend::new());
            let exprs = expr.iter().cloned().collect();
            let schema = function_input(0..4).schema();
            // The whole result, so that the groups of the first part are in the last output.
            let output = if cut == 0 { mode(&case) } else { Complete };
            let mut run = Run::new(spec_of(&backend, schema, &[key], exprs, output)).await;
            check_schema(&name, &case, &run);
            if cut > 0 {
                run.begin().await;
                run.push(function_input(0..cut)).await;
                let snapshots = run.barrier(BarrierKind::Checkpoint).await.snapshots;
                run = run.restart(snapshots.expect("snapshots")).await;
            }
            run.begin().await;
            run.push(function_input(cut..4)).await;
            let found = json_rows(&run.barrier(BarrierKind::EpochOnly).await.batches);
            assert_eq!(found, expected, "{name}, cut at {cut}");
        }
    }
}

/// A long sum over its range wraps without ANSI mode and is Spark's error with it.
#[tokio::test]
async fn sparks_long_sum_over_its_range() {
    let cases = goldens();
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "a", "b", "a"]));
    let values: ArrayRef = Arc::new(Int64Array::from(vec![i64::MAX; 4]));
    let input = RecordBatch::try_from_iter_with_nullable([("k", keys, true), ("v", values, true)])
        .expect("a batch");
    for (ansi, name) in [(false, "off"), (true, "on")] {
        let case = &cases[&format!("agg_fn_sum_long_overflow_update_ansi_{name}")];
        let sum = AggregateExpr::new(AggregateFunction::Sum, 1, ArrowType::Int64, "r");
        let backend = Arc::new(MemoryBackend::new());
        let mut spec = spec_of(&backend, input.schema(), &[0], vec![sum], Update);
        spec.aggregate.ansi = ansi;
        let mut run = Run::new(spec).await;
        run.begin().await;
        if ansi {
            let Err(error) = run.try_push(input.clone()).await else {
                panic!("{name}: no error");
            };
            assert_eq!(case["errors"][0]["error_class"], error.error_class().name());
        } else {
            check_schema(name, case, &run);
            run.push(input.clone()).await;
            let found = json_rows(&run.barrier(BarrierKind::EpochOnly).await.batches);
            assert_eq!(found, normal(list(case, "rows").clone()));
        }
    }
}
