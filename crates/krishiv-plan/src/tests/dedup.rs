// SPDX-License-Identifier: Apache-2.0
//! Deduplication over a stream against a real Spark run (`tests/spark-golden/streaming/dedup/spark-4.2.0.json`):
//! which queries start in which output mode, and with which error the others are refused.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_types::{DataType, MapType, StructField, StructType};
use serde_json::Value;

use super::dsl::{c, count_star, f, s as text};
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, OutputMode, ResolutionConf, StreamingRules,
    TableColumn, check_batch, check_streaming,
};
use crate::event_time::watermark_delay_ms;
use crate::plan::ColumnNamesOp;
use crate::{AttrId, BoundColumn, Expr, LogicalPlan, Plan, PlanNode, ReadSource, StreamScan};

fn schema() -> Vec<(&'static str, DataType)> {
    vec![
        ("k", DataType::String),
        ("t", DataType::Timestamp),
        ("v", DataType::String),
    ]
}

fn stream_of(columns: Vec<(&str, DataType)>) -> LogicalPlan {
    LogicalPlan::new(PlanNode::StreamScan(StreamScan {
        source: ReadSource::files("rate", Vec::new(), BTreeMap::new()),
        output: (70..)
            .zip(columns)
            .map(|(id, (name, data_type))| BoundColumn {
                id: AttrId(id),
                name: name.to_owned(),
                data_type,
                nullable: true,
            })
            .collect(),
    }))
}

fn names(input: LogicalPlan, op: ColumnNamesOp) -> LogicalPlan {
    LogicalPlan::new(PlanNode::ColumnNames {
        input: Arc::new(input),
        op,
    })
}

fn owned(subset: &[&str]) -> Vec<String> {
    subset.iter().map(|&n| n.to_owned()).collect()
}

/// `input.dropDuplicates(subset)`.
fn dedup(input: LogicalPlan, subset: &[&str]) -> LogicalPlan {
    let subset = owned(subset);
    names(input, ColumnNamesOp::Deduplicate { subset })
}

/// `input.dropDuplicates()` and `input.distinct()`.
fn dedup_all(input: LogicalPlan) -> LogicalPlan {
    names(input, ColumnNamesOp::DeduplicateAll)
}

/// `input.dropDuplicatesWithinWatermark(subset)`; `None` is the call without a list.
fn within(input: LogicalPlan, subset: Option<&[&str]>) -> LogicalPlan {
    let subset = subset.map(owned);
    names(input, ColumnNamesOp::DeduplicateWithinWatermark { subset })
}

fn mark(input: LogicalPlan, delay: &str) -> LogicalPlan {
    LogicalPlan::new(PlanNode::EventTimeWatermark {
        input: Arc::new(input),
        column: Arc::new(c("t")),
        delay_ms: watermark_delay_ms(delay).unwrap(),
    })
}

fn window() -> Expr {
    f("window", vec![c("t"), text("10 seconds")])
}

/// `input.select("k", "v", window(t, "10 seconds").alias("w"))`, the projection the recorded query's
/// `withColumn("w", ..).drop("t")` is: `window` inside `withColumn` is not supported yet.
fn windowed(input: LogicalPlan) -> LogicalPlan {
    input.project(vec![c("k"), c("v"), window().alias("w")])
}

/// `input.groupBy(keys).count()`.
fn count_by(input: LogicalPlan, keys: Vec<Expr>) -> LogicalPlan {
    let mut out = keys.clone();
    out.push(count_star().alias("count"));
    input.aggregate(keys, out)
}

/// The query of a golden shape over `s`, the stream or the batch table.
fn shape(name: &str, s: LogicalPlan) -> LogicalPlan {
    let ten = |s| mark(s, "10 seconds");
    match name {
        "dd_key" => dedup(s, &["k"]),
        "dd_key_wm" => dedup(ten(s), &["k"]),
        "dd_key_time_wm" => dedup(ten(s), &["k", "t"]),
        "dd_time_wm" => dedup(ten(s), &["t"]),
        "dd_all" => dedup_all(s),
        "dd_all_wm" | "distinct_wm" => dedup_all(ten(s)),
        "dd_window_wm" => dedup(windowed(ten(s)), &["k", "w"]),
        "dd_upper_case" => dedup(s, &["K"]),
        "dd_twice_named" => dedup(s, &["k", "k"]),
        "dd_empty_list" => dedup(s, &[]),
        "dd_missing" => dedup(s, &["nope"]),
        "ww_key_wm" => within(ten(s), Some(&["k"])),
        "ww_all_wm" => within(ten(s), None),
        "ww_key_time_wm" => within(ten(s), Some(&["k", "t"])),
        "ww_empty_list_wm" => within(ten(s), Some(&[])),
        "ww_missing_wm" => within(ten(s), Some(&["nope"])),
        "ww_no_wm" => within(s, Some(&["k"])),
        "ww_zero_delay" => within(mark(s, "0 seconds"), Some(&["k"])),
        "ww_window_wm" => within(windowed(ten(s)), Some(&["k"])),
        "dd_then_count" => count_by(dedup(ten(s), &["k", "t"]), vec![window()]),
        "ww_then_count" => count_by(within(ten(s), Some(&["k"])), vec![window()]),
        "count_then_dd" => dedup(count_by(ten(s), vec![window(), c("k")]), &["window"]),
        "dd_then_dd" => dedup(dedup(ten(s), &["k", "t"]), &["t"]),
        other => panic!("the golden shape {other} is not built here"),
    }
}

fn analyze(plan: LogicalPlan) -> Result<Arc<LogicalPlan>, KrishivError> {
    let columns = schema().into_iter().map(|(name, data_type)| TableColumn {
        name: name.to_owned(),
        data_type,
        nullable: true,
        char_varchar: None,
    });
    let catalog =
        MemoryCatalog::new("spark_catalog").with_table(&["default"], "b", columns.collect(), None);
    let ctx = context(catalog, ResolutionConf::default());
    let analyzed =
        block_on(DefaultAnalyzer.analyze(&Plan::try_new(plan)?, &ctx)).map_err(|e| e.error)?;
    Ok(Arc::clone(analyzed.plan.root()))
}

fn start(plan: LogicalPlan, mode: OutputMode, rules: StreamingRules) -> Result<(), KrishivError> {
    check_streaming(&*analyze(plan)?, mode, rules).map_err(|e| e.error)
}

/// Whether `got` is the outcome a golden observed.
fn fits(got: &Result<(), KrishivError>, want: &Value) -> bool {
    match (got, want["kind"].as_str().unwrap()) {
        (Ok(()), "started" | "rows") => true,
        (Err(e), "error") => {
            let text = e.to_string();
            let holds = |v: &Value| v.as_str().is_some_and(|v| text.contains(v));
            // Spark's `_LEGACY_ERROR_TEMP_3102` has no name of its own here: its text is compared.
            let named = want["sqlstate"].is_null()
                || (want["condition"] == e.error_class().name()
                    && want["sqlstate"].as_str() == e.sql_state());
            named && want["parameters"].as_object().unwrap().values().all(holds)
        }
        _ => false,
    }
}

#[test]
fn the_support_matrix_is_sparks() {
    let golden: Value = serde_json::from_str(include_str!(
        "../../../../tests/spark-golden/streaming/dedup/spark-4.2.0.json"
    ))
    .unwrap();
    let mut wrong = Vec::new();
    let mut check = |name: &str, mode: &str, got: Result<(), KrishivError>, want: &Value| {
        if !fits(&got, want) {
            wrong.push(format!("{name} {mode}\n  want {want}\n  got  {got:?}"));
        }
    };
    let cases = golden["support_matrix"].as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let (name, mode) = (
            case["shape"].as_str().unwrap(),
            case["mode"].as_str().unwrap(),
        );
        let got = start(
            shape(name, stream_of(schema())),
            OutputMode::parse(mode).unwrap(),
            StreamingRules::default(),
        );
        check(name, mode, got, &case["observed"]);
    }
    for case in golden["batch_input"].as_array().unwrap() {
        let name = case["shape"].as_str().unwrap();
        let got = analyze(shape(name, LogicalPlan::table(["b"])))
            .and_then(|p| check_batch(&p).map_err(|e| e.error));
        check(name, "batch", got, &case["observed"]);
    }
    assert!(
        wrong.is_empty(),
        "{} cases\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The keys of the deduplication at the top of `plan`, by column name, and whether it is the watermark form.
fn top(plan: &LogicalPlan) -> (Vec<String>, bool) {
    let PlanNode::StreamDeduplicate {
        input,
        keys,
        within_watermark,
    } = &plan.node
    else {
        panic!("not a stream deduplication:\n{plan}");
    };
    let output = input.resolved_output().unwrap();
    assert_eq!(plan.resolved_output().unwrap(), output);
    let names = keys.iter().map(ToString::to_string).collect();
    (names, *within_watermark)
}

#[test]
fn a_stream_keeps_its_deduplication_and_a_table_does_not() {
    let s = || mark(stream_of(schema()), "10 seconds");
    let keys = |p| top(&analyze(p).unwrap());
    let (once, plain) = keys(dedup(s(), &["K"]));
    assert_eq!((once.len(), plain), (1, false));
    // A column named twice, in any case, is one key.
    assert_eq!(keys(dedup(s(), &["k", "K"])).0, once);
    assert_eq!(keys(dedup_all(s())).0.len(), 3);
    assert_eq!(keys(within(s(), None)).0.len(), 3);
    assert_eq!(keys(within(s(), Some(&["k"]))), (once, true));

    for batch in [
        dedup(LogicalPlan::table(["b"]), &["k"]),
        dedup_all(LogicalPlan::table(["b"])),
    ] {
        let plan = analyze(batch).unwrap();
        assert!(!plan.to_string().contains("StreamDeduplicate"), "{plan}");
    }
}

#[test]
fn an_analyzed_deduplication_analyzes_to_itself() {
    let s = || mark(stream_of(schema()), "10 seconds");
    for plan in [dedup(s(), &["k"]), dedup_all(s()), within(s(), None)] {
        let once = analyze(plan).unwrap();
        assert_eq!(once, analyze(LogicalPlan::clone(&once)).unwrap());
    }
}

/// Recorded from Spark 4.2.0: the refusal names the call, and `distinct()` is `dropDuplicates()`.
#[test]
fn the_avro_state_format_is_refused_by_the_name_of_the_call() {
    let avro = StreamingRules {
        avro_state: true,
        ..StreamingRules::default()
    };
    let s = || mark(stream_of(schema()), "10 seconds");
    for (plan, operator) in [
        (dedup(s(), &["k"]), "operator=dropDuplicates used"),
        (dedup_all(s()), "operator=dropDuplicates used"),
        (
            within(s(), None),
            "operator=dropDuplicatesWithinWatermark used",
        ),
    ] {
        let e = start(plan, OutputMode::Append, avro).unwrap_err();
        assert!(e.to_string().contains(operator), "{e}");
    }
}

/// Recorded from Spark 4.2.0: only the form without a watermark is a set operation.
#[test]
fn a_map_is_no_key_but_within_a_watermark() {
    let map = DataType::Map(MapType::new(DataType::String, DataType::Long, true).into());
    let s = || {
        let columns = vec![("t", DataType::Timestamp), ("m", map.clone())];
        mark(stream_of(columns), "10 seconds")
    };
    for refused in [dedup_all(s()), dedup(s(), &["m"])] {
        let e = analyze(refused).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
            "{e}"
        );
    }
    analyze(dedup(s(), &["t"])).unwrap();
    analyze(within(s(), None)).unwrap();
}

/// A struct that holds the event time is an ordinary key.
#[test]
fn a_struct_is_a_key() {
    let at = StructType::new([StructField::new("at", DataType::Timestamp, true)]);
    let s = stream_of(vec![
        ("t", DataType::Timestamp),
        ("s", DataType::Struct(at)),
    ]);
    let plan = analyze(dedup(mark(s, "10 seconds"), &["s"])).unwrap();
    assert_eq!(top(&plan).0.len(), 1);
}
