// SPDX-License-Identifier: Apache-2.0
//! `withWatermark` against real Spark runs (`tests/spark-golden/streaming/watermark/columns-*.json`): which columns
//! carry the watermark after each operator, which calls are refused, and which aggregates can append.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_types::{DataType, StructField, StructType};
use serde_json::Value;

use super::dsl::{c, count_star, eq, f, int, s as text};
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, OutputMode, ResolutionConf, StreamingRules,
    TableColumn, check_streaming,
};
use crate::event_time::{EventTimes, watermark_delay_ms};
use crate::plan::ColumnNamesOp;
use crate::{
    AttrId, BoundColumn, Expr, JoinCondition, JoinKind, LogicalPlan, Plan, PlanNode, ReadSource,
    StreamScan,
};

/// The columns of the goldens' stream and table.
fn schema() -> Vec<(&'static str, DataType)> {
    vec![
        ("k", DataType::String),
        ("ts", DataType::Timestamp),
        ("other", DataType::Timestamp),
        ("ntz", DataType::TimestampNtz),
        ("day", DataType::Date),
        ("n", DataType::Long),
        (
            "s",
            DataType::Struct(StructType::new([StructField::new(
                "ts",
                DataType::Timestamp,
                true,
            )])),
        ),
    ]
}

/// The goldens' stream, `s`.
fn stream() -> LogicalPlan {
    LogicalPlan::new(PlanNode::StreamScan(StreamScan {
        source: ReadSource::files("rate", Vec::new(), BTreeMap::new()),
        output: (70..)
            .zip(schema())
            .map(|(id, (name, data_type))| BoundColumn {
                id: AttrId(id),
                name: name.to_owned(),
                data_type,
                nullable: true,
            })
            .collect(),
    }))
}

/// The goldens' batch table, `b`.
fn batch() -> LogicalPlan {
    LogicalPlan::table(["t"])
}

type Built = Result<LogicalPlan, KrishivError>;

/// `input.withWatermark(column, delay)`, as an API builds it.
fn mark(input: LogicalPlan, column: &str, delay: &str) -> Built {
    Ok(LogicalPlan::new(PlanNode::EventTimeWatermark {
        input: Arc::new(input),
        column: Arc::new(c(column)),
        delay_ms: watermark_delay_ms(delay)?,
    }))
}

fn wm() -> LogicalPlan {
    mark(stream(), "ts", "10 seconds").unwrap()
}

fn names(input: LogicalPlan, op: ColumnNamesOp) -> LogicalPlan {
    LogicalPlan::new(PlanNode::ColumnNames {
        input: Arc::new(input),
        op,
    })
}

fn with_column(input: LogicalPlan, name: &str, e: Expr) -> LogicalPlan {
    LogicalPlan::new(PlanNode::WithColumns {
        input: Arc::new(input),
        columns: vec![(name.to_owned(), Arc::new(e))],
    })
}

fn union(left: LogicalPlan, right: LogicalPlan, by_name: bool) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Union {
        inputs: vec![Arc::new(left), Arc::new(right)],
        by_name,
        allow_missing_columns: false,
    })
}

fn distinct(input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Distinct {
        input: Arc::new(input),
    })
}

/// `groupBy(keys).count()`.
fn count_by(input: LogicalPlan, keys: Vec<Expr>) -> LogicalPlan {
    let mut out = keys.clone();
    out.push(count_star().alias("count"));
    input.aggregate(keys, out)
}

fn window(of: Expr, size: &str) -> Expr {
    f("window", vec![of, text(size)])
}

fn using_ts(left: LogicalPlan, right: LogicalPlan, kind: JoinKind) -> LogicalPlan {
    let ts = |p: LogicalPlan| p.project(vec![c("ts")]);
    ts(left).join(ts(right), kind, JoinCondition::Using(vec!["ts".to_owned()]))
}

fn on_k(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
    let on = JoinCondition::On(Arc::new(eq(c("a.k"), c("b.k"))));
    left.alias("a").join(right.alias("b"), JoinKind::Inner, on)
}

/// `select(items)` over the marked stream with a generator in the list, lowered as the front ends do.
fn exploded(items: Vec<Expr>) -> LogicalPlan {
    let items = items.into_iter().map(Arc::new).collect();
    LogicalPlan::new(crate::select_with_generators(
        Arc::new(wm()),
        items,
        true,
        crate::Origin::default,
    ))
}

/// The plan of a golden case; `None` for one listed in [`NOT_HERE`].
#[expect(clippy::too_many_lines, reason = "one arm per golden case")]
fn case(name: &str) -> Option<Built> {
    let select = |e: Expr| Ok(wm().project(vec![e]));
    let delay = |d: &str| mark(stream(), "ts", d);
    let column = |name: &str| mark(stream(), name, "10 seconds");
    let five = || window(c("ts"), "5 seconds");
    let ts = |p: LogicalPlan| p.project(vec![c("ts")]);
    Some(match name {
        "plain" => Ok(wm()),
        "drop_duplicates_other" => {
            let subset = vec!["k".to_owned()];
            Ok(names(wm(), ColumnNamesOp::Deduplicate { subset }))
        }
        "name_in_other_case" => column("TS"),
        "select" => Ok(wm().project(vec![c("ts"), c("k")])),
        "select_alias" => select(c("ts").alias("t2")),
        "select_twice" => Ok(wm().project(vec![c("ts"), c("ts").alias("t2")])),
        "select_cast_same_type" => select(c("ts").cast(DataType::Timestamp).alias("t2")),
        "select_cast_string" => select(c("ts").cast(DataType::String).alias("t2")),
        "select_coalesce" => select(f("coalesce", vec![c("ts"), c("other")]).alias("t2")),
        "select_in_struct" => select(f("struct", vec![c("ts")]).alias("st")),
        "with_column_renamed" => Ok(names(
            wm(),
            ColumnNamesOp::Rename(vec![("ts".to_owned(), "t2".to_owned())]),
        )),
        "with_column_other" => Ok(with_column(wm(), "x", int(1))),
        "with_column_replaces" => Ok(with_column(wm(), "ts", c("other"))),
        "to_df" => Ok(names(
            wm().project(vec![c("k"), c("ts")]),
            ColumnNamesOp::ToDf(vec!["a".to_owned(), "b".to_owned()]),
        )),
        "alias_df" => Ok(wm().alias("q").project(vec![c("q.ts")])),
        "drop" => Ok(names(
            wm(),
            ColumnNamesOp::Drop {
                names: vec!["ts".to_owned()],
                columns: Vec::new(),
            },
        )),
        "filter" => Ok(wm().filter(eq(c("k"), text("a")))),
        "window" => select(five()),
        "window_alias" => select(five().alias("w")),
        "window_fields" => Ok(wm()
            .project(vec![five().alias("w")])
            .project(vec![c("w.start"), c("w.end")])),
        "window_sliding" => select(f(
            "window",
            vec![c("ts"), text("10 seconds"), text("5 seconds")],
        )),
        "window_of_unmarked" => select(window(c("other"), "5 seconds")),
        "window_of_expression" => select(window(
            f("coalesce", vec![c("ts"), c("other")]),
            "5 seconds",
        )),
        "window_group" => Ok(count_by(wm(), vec![five(), c("k")])),
        "window_group_alias" => Ok(count_by(wm(), vec![five().alias("w")])),
        "ts_group" => Ok(count_by(wm(), vec![c("ts")])),
        "ts_group_alias" => Ok(count_by(wm(), vec![c("ts").alias("t2")])),
        "max_ts" | "first_ts" => {
            let of = if name == "max_ts" { "max" } else { "first" };
            Ok(wm().aggregate(vec![c("k")], vec![c("k"), f(of, vec![c("ts")]).alias("m")]))
        }
        "session_window_group" => Ok(count_by(
            wm(),
            vec![
                f("session_window", vec![c("ts"), text("5 seconds")]),
                c("k"),
            ],
        )),
        "window_time" => {
            Ok(count_by(wm(), vec![five()]).project(vec![f("window_time", vec![c("window")])]))
        }
        "window_of_window" => Ok(count_by(
            count_by(wm(), vec![five()]),
            vec![window(c("window"), "10 seconds")],
        )),
        "above_aggregate" => mark(count_by(wm(), vec![five()]), "window", "2 seconds"),
        "window_column" => mark(stream().project(vec![five()]), "window", "1 second"),
        "same_column_again" => mark(wm(), "ts", "5 seconds"),
        "second_column_replaces" => mark(wm(), "other", "5 seconds"),
        "below_a_millisecond" => delay("1999 microseconds"),
        "one_month" => delay("1 month"),
        "distinct" => Ok(distinct(ts(wm()))),
        "union_both" => Ok(union(ts(wm()), ts(wm()), false)),
        "union_first_only" => Ok(union(ts(wm()), ts(stream()), false)),
        "union_second_only" => Ok(union(ts(stream()), ts(wm()), false)),
        "union_two_delays" => Ok(union(ts(wm()), ts(delay("5 seconds").ok()?), false)),
        "union_by_name" => Ok(union(
            wm().project(vec![c("k"), c("ts")]),
            wm().project(vec![c("ts"), c("k")]),
            true,
        )),
        "union_second_other_column" => Ok(union(
            wm().project(vec![c("ts"), c("other")]),
            wm().project(vec![c("other"), c("ts")]),
            false,
        )),
        "join_both" => {
            let right = mark(stream(), "other", "3 seconds").ok()?;
            Ok(on_k(wm(), right).project(vec![
                c("a.ts"),
                c("a.other").alias("ao"),
                c("b.ts").alias("bt"),
                c("b.other").alias("bo"),
            ]))
        }
        "join_batch" => Ok(wm()
            .join(
                batch().project(vec![c("k"), c("other").alias("bo")]),
                JoinKind::Inner,
                JoinCondition::Using(vec!["k".to_owned()]),
            )
            .project(vec![c("ts"), c("bo")])),
        "join_using_ts" => Ok(using_ts(wm(), wm(), JoinKind::Inner)),
        "join_using_ts_right_marked" => Ok(using_ts(stream(), wm(), JoinKind::Inner)),
        "full_join_using_ts" => Ok(using_ts(wm(), wm(), JoinKind::FullOuter)),
        "self_join" => Ok(on_k(wm(), wm()).project(vec![c("a.ts"), c("b.ts").alias("bt")])),
        "explode" => Ok(exploded(vec![
            c("ts"),
            f("explode", vec![f("array", vec![c("n")])]).alias("x"),
        ])),
        "explode_of_ts" => Ok(exploded(vec![
            f("explode", vec![f("array", vec![c("ts")])]).alias("x"),
        ])),
        "limit" => Ok(wm().limit(int(3))),
        "batch" => mark(batch(), "ts", "10 seconds"),
        "batch_string" => mark(batch(), "k", "10 seconds"),
        "batch_unknown_column" => mark(batch(), "nope", "10 seconds"),
        "batch_bad_delay" => mark(batch(), "ts", "abc"),
        "batch_negative_delay" => mark(batch(), "ts", "-1 seconds"),
        "bad_delay_and_unknown_column" => mark(stream(), "nope", "abc"),
        "negative_delay_and_unknown_column" => mark(stream(), "nope", "-1 seconds"),
        "minus_one_microsecond" => delay("-1 microsecond"),
        "number_delay" => delay("10"),
        "error_below" => mark(stream().project(vec![c("nope")]), "ts", "1 second"),
        "nested_field" => column("s.ts"),
        "unknown_column" => column("nope"),
        "bigint" => column("n"),
        "date" => column("day"),
        "ntz" => column("ntz"),
        "struct" => column("s"),
        _ => return None,
    })
}

/// The golden cases this test does not build, each with its reason.
const NOT_HERE: &[(&str, &str)] = &[
    (
        "ambiguous",
        "needs two columns of one name; `an_ambiguous_event_time_is_refused`",
    ),
    (
        "backquoted",
        "the quotes are read by the API, before the plan",
    ),
    ("empty_delay", "PySpark's client refuses it"),
    ("fillna", "covered by `filter`: every other column passes"),
    ("month_day_time", "`a_delay_is_read_as_spark_reads_it`"),
    (
        "negative_month_positive_sum",
        "`a_delay_is_read_as_spark_reads_it`",
    ),
    (
        "select_field_of_struct",
        "known difference, see `crate::event_time`",
    ),
    (
        "select_plus_interval",
        "like `select_coalesce`: any expression drops the mark",
    ),
    ("temp_view", "`a_common_table_expression_keeps_the_mark`"),
];

fn analyze(plan: LogicalPlan) -> Result<Arc<LogicalPlan>, KrishivError> {
    let columns = schema().into_iter().map(|(name, data_type)| TableColumn {
        name: name.to_owned(),
        data_type,
        nullable: true,
        char_varchar: None,
    });
    let catalog =
        MemoryCatalog::new("spark_catalog").with_table(&["default"], "t", columns.collect(), None);
    let ctx = context(catalog, ResolutionConf::default());
    let analyzed =
        block_on(DefaultAnalyzer.analyze(&Plan::try_new(plan)?, &ctx)).map_err(|e| e.error)?;
    Ok(Arc::clone(analyzed.plan.root()))
}

/// The output columns of `plan` with their delays, in the goldens' form.
fn marked(plan: &LogicalPlan) -> Value {
    let times = EventTimes::of(plan);
    let out = plan.resolved_output().unwrap();
    let columns = out
        .iter()
        .map(|c| serde_json::json!([c.name, times.delay_ms(plan, c.id)]));
    Value::Array(columns.collect())
}

fn goldens() -> Vec<Value> {
    [
        include_str!("../../../../tests/spark-golden/streaming/watermark/columns-4.2.0.json"),
        include_str!("../../../../tests/spark-golden/streaming/watermark/columns-4.3.0.json"),
    ]
    .iter()
    .map(|t| serde_json::from_str(t).unwrap())
    .collect()
}

#[test]
fn the_marked_columns_and_the_refusals_are_sparks() {
    let mut wrong = Vec::new();
    for golden in goldens() {
        for (name, want) in golden["cases"].as_object().unwrap() {
            let Some(built) = case(name) else {
                assert!(
                    NOT_HERE.iter().any(|(n, _)| n == name),
                    "the golden case {name} is neither built nor listed"
                );
                continue;
            };
            let got = built.and_then(analyze);
            let fits = match (&got, want["kind"].as_str().unwrap()) {
                (Ok(plan), "ok") => marked(plan) == want["columns"],
                (Err(e), "error") => {
                    // Spark's refusal without a class has the text alone.
                    want["condition"].as_str().is_none_or(|c| {
                        e.error_class().name() == c && e.sql_state() == want["sqlstate"].as_str()
                    }) && (want["condition"].is_string()
                        || e.to_string().contains(want["message"].as_str().unwrap()))
                        && want["parameters"].as_object().is_none_or(|all| {
                            all.values()
                                .all(|v| e.to_string().contains(v.as_str().unwrap()))
                        })
                }
                _ => false,
            };
            if !fits {
                let got =
                    got.map_or_else(|e| format!("error {e}"), |p| format!("{}\n{p}", marked(&p)));
                wrong.push(format!("{name}\n  want {want}\n  got  {got}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} cases\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The goldens compare these by name; here they are the error types an API caller matches on.
#[test]
fn an_event_time_is_a_top_level_timestamp() {
    let refused = |column: &str| {
        let e = mark(stream(), column, "1 second").and_then(analyze);
        e.unwrap_err().error_class()
    };
    assert_eq!(refused("s.ts"), ErrorClass::EventTimeMustBeTopLevelColumn);
    for column in ["n", "day", "ntz", "s", "k"] {
        assert_eq!(
            refused(column),
            ErrorClass::EventTimeIsNotOnTimestampType,
            "{column}"
        );
    }
}

#[test]
fn a_delay_is_read_as_spark_reads_it() {
    let ms = |d: &str| watermark_delay_ms(d).unwrap();
    assert_eq!(ms("10 seconds"), 10_000);
    assert_eq!(ms("INTERVAL 1 MINUTE"), 60_000);
    assert_eq!(ms("999 microseconds"), 0);
    // A month counts 31 days, and only the total must not be negative.
    assert_eq!(ms("1 month"), 31 * 86_400_000);
    assert_eq!(ms("1 month -30 days"), 86_400_000);
    // Both from the Spark runs.
    assert_eq!(ms("1 month 2 days 3 seconds"), 2_851_203_000);
    assert_eq!(ms("-1 month 40 days"), 777_600_000);
    assert!(watermark_delay_ms("1 month -32 days").is_err());
    assert!(watermark_delay_ms("200000000 years").is_err());
}

#[test]
fn an_ambiguous_event_time_is_refused() {
    let two = stream().project(vec![c("ts"), c("other").alias("ts")]);
    let e = mark(two, "ts", "1 second").and_then(analyze).unwrap_err();
    assert_eq!(e.error_class().name(), "AMBIGUOUS_REFERENCE");
}

/// The golden cases `nested_field`, `bigint` and `struct`, by their classes.
#[test]
fn an_event_time_is_a_top_level_timestamp() {
    for (column, class) in [
        ("s.ts", "EVENT_TIME_MUST_BE_TOP_LEVEL_COLUMN"),
        ("n", "EVENT_TIME_IS_NOT_ON_TIMESTAMP_TYPE"),
        ("s", "EVENT_TIME_IS_NOT_ON_TIMESTAMP_TYPE"),
    ] {
        let e = mark(stream(), column, "1 second")
            .and_then(analyze)
            .unwrap_err();
        assert_eq!(e.error_class().name(), class, "{column}");
    }
}

/// The golden case `temp_view`: a named definition's columns keep the mark where the name is read.
#[test]
fn a_common_table_expression_keeps_the_mark() {
    let with = LogicalPlan::new(PlanNode::WithCte {
        input: Arc::new(
            LogicalPlan::table(["v"]).project(vec![c("ts").alias("t"), c("ts").alias("u")]),
        ),
        ctes: vec![crate::Cte {
            name: "v".to_owned(),
            plan: Arc::new(wm()),
        }],
    });
    let got = marked(&analyze(with).unwrap());
    for golden in goldens() {
        assert_eq!(got, golden["cases"]["temp_view"]["columns"]);
    }
}

#[test]
fn a_second_analysis_changes_nothing() {
    let once = analyze(count_by(wm(), vec![window(c("ts"), "5 seconds")])).unwrap();
    let twice = analyze((*once).clone()).unwrap();
    assert_eq!(once, twice);
    assert!(
        once.to_string()
            .contains("EventTimeWatermark ts#71, delay 10000 ms"),
        "{once}"
    );
}

/// Whether `plan` starts in append mode.
fn appends(plan: LogicalPlan) -> bool {
    let root = analyze(plan).unwrap();
    match check_streaming(&root, OutputMode::Append, StreamingRules::default()) {
        Ok(()) => true,
        Err(e) => {
            assert!(e.to_string().contains("without watermark"), "{e}");
            false
        }
    }
}

#[test]
fn an_aggregate_appends_when_a_key_carries_the_watermark() {
    let five = || window(c("ts"), "5 seconds");
    let session = || f("session_window", vec![c("ts"), text("5 seconds")]);
    assert!(appends(count_by(wm(), vec![five()])));
    assert!(appends(count_by(wm(), vec![c("k"), five()])));
    assert!(appends(count_by(wm(), vec![c("ts")])));
    assert!(appends(count_by(wm(), vec![session(), c("k")])));
    assert!(appends(distinct(wm().project(vec![c("ts")]))));
    // Chained: only the topmost aggregate is asked, and its window comes from the lower one's.
    assert!(appends(count_by(
        count_by(wm(), vec![five()]),
        vec![window(c("window"), "10 seconds")]
    )));

    assert!(!appends(count_by(wm(), vec![c("k")])));
    assert!(!appends(count_by(
        wm(),
        vec![window(c("other"), "5 seconds")]
    )));
    assert!(!appends(count_by(stream(), vec![five()])));
    assert!(!appends(distinct(wm().project(vec![c("k")]))));
}
