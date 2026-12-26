// SPDX-License-Identifier: Apache-2.0
//! The output-mode check against Spark 4.2.0's `output_mode_matrix` golden and the rules it does not cover.

use krishiv_common::error::ErrorClass;
use serde_json::Value;

use super::{JoinKind, OutputMode, ShapeNode, check_streaming};

const MODES: [OutputMode; 3] = [OutputMode::Append, OutputMode::Update, OutputMode::Complete];

fn stream() -> ShapeNode {
    ShapeNode::Source { streaming: true }
}

fn batch() -> ShapeNode {
    ShapeNode::Source { streaming: false }
}

fn pass(c: ShapeNode) -> ShapeNode {
    ShapeNode::Pass(Box::new(c))
}

fn agg(child: ShapeNode, grouping_has_watermark: bool) -> ShapeNode {
    ShapeNode::Aggregate {
        child: Box::new(child),
        grouping_has_watermark,
        session_window: false,
        distinct_aggregate: false,
        grouping_sets: false,
    }
}

fn distinct(child: ShapeNode, child_has_watermark: bool) -> ShapeNode {
    ShapeNode::Distinct {
        child: Box::new(child),
        child_has_watermark,
    }
}

fn join(left: ShapeNode, right: ShapeNode, kind: JoinKind, watermark_bound: bool) -> ShapeNode {
    ShapeNode::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind,
        watermark_bound,
    }
}

/// The plan Spark analyzes for each shape of `tests/scripts/gen_streaming_watermark_goldens.py`.
fn golden_shape(name: &str) -> ShapeNode {
    match name {
        // withWatermark(ts).groupBy(window(ts)).count(): the window key carries the watermark.
        "window_count_wm" => agg(pass(stream()), true),
        "select_wm" => pass(pass(stream())),
        "group_k_no_wm" => agg(stream(), false),
        "select" => pass(stream()),
        "dedup_no_wm" => ShapeNode::Deduplicate {
            child: Box::new(stream()),
            keys_have_event_time: false,
        },
        "dedup_wm" => ShapeNode::Deduplicate {
            child: Box::new(pass(stream())),
            keys_have_event_time: true,
        },
        "sort_after_agg" => ShapeNode::Sort(Box::new(agg(stream(), false))),
        "sort_no_agg" => ShapeNode::Sort(Box::new(stream())),
        "limit" => ShapeNode::Limit(Box::new(stream())),
        "join_no_wm" => join(stream(), pass(stream()), JoinKind::Inner, false),
        // A window over window_time(window) of the first window: the key still carries the watermark.
        "chained_windows_wm" => agg(agg(pass(stream()), true), true),
        "union_window_count_wm" => {
            agg(ShapeNode::Union(vec![pass(stream()), pass(stream())]), true)
        }
        // withWatermark(ts).select(ts, k).distinct(): an input column carries the watermark.
        "distinct_wm" => distinct(pass(stream()), true),
        "distinct_no_wm" => distinct(stream(), false),
        "count_distinct" => ShapeNode::Aggregate {
            child: Box::new(stream()),
            grouping_has_watermark: false,
            session_window: false,
            distinct_aggregate: true,
            grouping_sets: false,
        },
        other => panic!("no plan for golden shape {other}"),
    }
}

fn mode_of(name: &str) -> OutputMode {
    match name {
        "append" => OutputMode::Append,
        "update" => OutputMode::Update,
        "complete" => OutputMode::Complete,
        other => panic!("unknown mode {other}"),
    }
}

/// Every cell of Spark's matrix: started, or refused with the same condition, SQLSTATE and parameters.
#[test]
fn every_golden_shape_and_mode_matches_spark() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/spark-golden/streaming/watermark/spark-4.2.0.json"
    );
    let golden: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let cases = golden["output_mode_matrix"].as_array().unwrap();
    assert_eq!(cases.len(), 45);
    for case in cases {
        let shape = case["shape"].as_str().unwrap();
        let mode = case["mode"].as_str().unwrap();
        let observed = &case["observed"];
        let got = check_streaming(&golden_shape(shape), mode_of(mode), true);
        match observed["kind"].as_str().unwrap() {
            "started" => assert!(got.is_ok(), "{shape}/{mode}: {got:?}"),
            "error" => {
                let e = got.expect_err(&format!("{shape}/{mode} must be refused"));
                assert_eq!(
                    e.error_class().name(),
                    observed["condition"].as_str().unwrap(),
                    "{shape}/{mode}"
                );
                assert_eq!(
                    e.sql_state(),
                    observed["sqlstate"].as_str(),
                    "{shape}/{mode}"
                );
                let params = observed["parameters"].as_object().unwrap();
                assert_eq!(e.message_parameters().len(), params.len(), "{shape}/{mode}");
                for (k, v) in e.message_parameters() {
                    assert_eq!(Some(v.as_str()), params[*k].as_str(), "{shape}/{mode} {k}");
                }
            }
            other => panic!("unknown observed kind {other}"),
        }
    }
}

fn refusal(plan: &ShapeNode, mode: OutputMode) -> String {
    let e = check_streaming(plan, mode, true).expect_err("must be refused");
    e.message_parameters()
        .iter()
        .map(|(_, v)| v.as_str())
        .collect::<Vec<_>>()
        .join("|")
}

#[test]
fn a_query_without_a_streaming_source_is_refused() {
    assert_eq!(
        refusal(&agg(batch(), true), OutputMode::Complete),
        "Queries without streaming sources cannot be executed with writeStream.start()"
    );
}

#[test]
fn update_refuses_a_session_window_aggregate() {
    let plan = ShapeNode::Aggregate {
        child: Box::new(stream()),
        grouping_has_watermark: true,
        session_window: true,
        distinct_aggregate: false,
        grouping_sets: false,
    };
    assert_eq!(
        refusal(&plan, OutputMode::Update),
        "update|session window streaming aggregations"
    );
    assert!(check_streaming(&plan, OutputMode::Append, true).is_ok());
}

#[test]
fn append_reads_only_the_first_aggregate_and_distinct_needs_a_watermarked_input_column() {
    // The outer aggregate decides; the inner one has no watermark key.
    assert!(check_streaming(&agg(agg(stream(), false), true), OutputMode::Append, false).is_ok());
    let distinct = distinct(pass(stream()), false);
    assert_eq!(
        refusal(&distinct, OutputMode::Append),
        "append|streaming aggregations without watermark"
    );
    assert!(check_streaming(&distinct, OutputMode::Complete, true).is_ok());
    // A watermarked input column is a watermark key (Spark: `Aggregate(c.output, c.output, c)`).
    let watermarked = self::distinct(pass(stream()), true);
    assert!(check_streaming(&watermarked, OutputMode::Append, true).is_ok());
}

#[test]
fn grouping_sets_are_refused() {
    let plan = ShapeNode::Aggregate {
        child: Box::new(stream()),
        grouping_has_watermark: false,
        session_window: false,
        distinct_aggregate: false,
        grouping_sets: true,
    };
    assert_eq!(
        refusal(&plan, OutputMode::Complete),
        "Grouping Sets is not supported on streaming DataFrames/Datasets"
    );
}

#[test]
fn set_operations_and_row_selection_follow_spark() {
    let cases = [
        (
            ShapeNode::Union(vec![stream(), batch()]),
            "Union between streaming and batch DataFrames/Datasets is not supported",
        ),
        (
            ShapeNode::Except(Box::new(stream()), Box::new(stream())),
            "Except on a streaming DataFrame/Dataset on the right is not supported",
        ),
        (
            ShapeNode::Intersect(Box::new(stream()), Box::new(batch())),
            "Intersect of streaming DataFrames/Datasets is not supported",
        ),
        (
            ShapeNode::Offset(Box::new(stream())),
            "Offset is not supported on streaming DataFrames/Datasets",
        ),
        (
            ShapeNode::Sample(Box::new(stream())),
            "Sampling is not supported on streaming DataFrames/Datasets",
        ),
        (
            ShapeNode::DeduplicateWithinWatermark {
                child: Box::new(stream()),
                child_has_watermark: false,
            },
            "dropDuplicatesWithinWatermark is not supported on streaming DataFrames/DataSets \
             without watermark",
        ),
    ];
    for (plan, msg) in cases {
        assert_eq!(refusal(&plan, OutputMode::Append), msg, "{plan:?}");
    }
    // A stream EXCEPT a batch, a sorted batch side and a within-watermark dedup with a watermark are fine.
    let fine = [
        ShapeNode::Except(Box::new(stream()), Box::new(batch())),
        join(
            stream(),
            ShapeNode::Sort(Box::new(batch())),
            JoinKind::Inner,
            false,
        ),
        ShapeNode::DeduplicateWithinWatermark {
            child: Box::new(stream()),
            child_has_watermark: true,
        },
        ShapeNode::Limit(Box::new(stream())),
    ];
    for plan in fine {
        assert!(
            check_streaming(&plan, OutputMode::Append, true).is_ok(),
            "{plan:?}"
        );
    }
}

#[test]
fn stream_stream_outer_joins_run_only_in_append_and_need_a_watermark_bound() {
    for kind in [
        JoinKind::LeftOuter,
        JoinKind::RightOuter,
        JoinKind::FullOuter,
    ] {
        assert_eq!(
            refusal(&join(stream(), stream(), kind, true), OutputMode::Update),
            format!(
                "{kind} join between two streaming DataFrames/Datasets is not supported in Update \
                 output mode, only in Append output mode"
            )
        );
        assert!(
            check_streaming(
                &join(stream(), stream(), kind, true),
                OutputMode::Append,
                true
            )
            .is_ok()
        );
        assert_eq!(
            refusal(&join(stream(), stream(), kind, false), OutputMode::Append),
            format!(
                "Stream-stream {kind} join between two streaming DataFrame/Datasets is not supported \
                 without a watermark in the join keys, or a watermark on the nullable side and an \
                 appropriate range condition"
            )
        );
    }
    assert_eq!(
        refusal(
            &join(stream(), stream(), JoinKind::LeftSemi, false),
            OutputMode::Append
        ),
        "Stream-stream LeftSemi join between two streaming DataFrame/Datasets is not supported \
         without a watermark in the join keys, or a watermark on the nullable side and an \
         appropriate range condition"
    );
    let semi = agg(join(stream(), stream(), JoinKind::Cross, false), true);
    assert_eq!(
        refusal(&semi, OutputMode::Complete),
        "Cross join between two streaming DataFrames/Datasets is not supported in Complete output \
         mode, only in Append and Update output modes"
    );
}

#[test]
fn stream_static_joins_follow_spark() {
    let refused = [
        (
            join(stream(), batch(), JoinKind::FullOuter, true),
            "FullOuter joins with streaming DataFrames/Datasets on the left and a static \
             DataFrame/Dataset on the right is not supported",
        ),
        (
            join(batch(), stream(), JoinKind::FullOuter, true),
            "FullOuter joins with streaming DataFrames/Datasets on the right and a static \
             DataFrame/Dataset on the left is not supported",
        ),
        (
            join(stream(), stream(), JoinKind::LeftAnti, true),
            "LeftAnti joins with a streaming DataFrame/Dataset on the right are not supported",
        ),
        (
            join(batch(), stream(), JoinKind::LeftOuter, true),
            "LeftOuter join with a streaming DataFrame/Dataset on the right and a static \
             DataFrame/Dataset on the left is not supported",
        ),
        (
            join(stream(), batch(), JoinKind::RightOuter, true),
            "RightOuter join with a streaming DataFrame/Dataset on the left and a static \
             DataFrame/DataSet on the right not supported",
        ),
    ];
    for (plan, msg) in refused {
        assert_eq!(refusal(&plan, OutputMode::Append), msg, "{plan:?}");
    }
    let fine = [
        join(stream(), batch(), JoinKind::LeftOuter, false),
        join(batch(), stream(), JoinKind::RightOuter, false),
        join(stream(), batch(), JoinKind::LeftAnti, false),
        join(stream(), batch(), JoinKind::LeftSemi, false),
        join(
            stream(),
            join(batch(), batch(), JoinKind::FullOuter, false),
            JoinKind::Inner,
            false,
        ),
    ];
    for plan in fine {
        for mode in [OutputMode::Append, OutputMode::Update] {
            assert!(
                check_streaming(&plan, mode, true).is_ok(),
                "{plan:?} {mode}"
            );
        }
    }
}

#[test]
fn the_global_watermark_check_can_be_disabled_and_covers_every_stateful_operator() {
    let chained = golden_shape("chained_windows_wm");
    assert!(check_streaming(&chained, OutputMode::Update, false).is_ok());
    // Spark 4.2.0 `UnsupportedOperationChecker.scala:128-136`.
    let refused = "Detected pattern of possible 'correctness' issue due to global watermark. \
        The query contains stateful operation which can emit rows older than the current watermark plus allowed \
        late record delay, which are \"late rows\" in downstream stateful operations and these rows can be \
        discarded. Please refer the programming guide doc for more details. If you understand the possible risk \
        of correctness issue and still need to run the query, you can disable this check by setting the config \
        `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false.";
    // A stateful operator above an aggregate that runs in Update mode.
    let above = [
        join(agg(stream(), true), stream(), JoinKind::Inner, true),
        ShapeNode::Deduplicate {
            child: Box::new(distinct(stream(), false)),
            keys_have_event_time: true,
        },
        ShapeNode::DeduplicateWithinWatermark {
            child: Box::new(agg(stream(), true)),
            child_has_watermark: true,
        },
    ];
    for plan in above {
        assert_eq!(refusal(&plan, OutputMode::Update), refused, "{plan:?}");
    }
    // A dedup without an event-time key is not stateful in event time.
    let dedup = ShapeNode::Deduplicate {
        child: Box::new(agg(stream(), true)),
        keys_have_event_time: false,
    };
    assert!(check_streaming(&dedup, OutputMode::Update, true).is_ok());
}

#[test]
fn modes_print_as_spark_objects() {
    let names: Vec<String> = MODES.iter().map(ToString::to_string).collect();
    assert_eq!(names, ["Append", "Update", "Complete"]);
    let kinds = [JoinKind::Inner, JoinKind::LeftAnti, JoinKind::RightOuter];
    let names: Vec<String> = kinds.iter().map(ToString::to_string).collect();
    assert_eq!(names, ["Inner", "LeftAnti", "RightOuter"]);
}

#[test]
fn refusals_carry_spark_error_classes() {
    let mode = check_streaming(&agg(stream(), false), OutputMode::Append, true)
        .expect_err("append refuses an aggregate without a watermark");
    assert_eq!(
        mode.error_class(),
        ErrorClass::StreamingOutputModeUnsupportedOperation
    );
    assert_eq!(
        mode.error_class().name(),
        "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION"
    );
    assert_eq!(mode.sql_state(), Some("42KDE"));

    let op = check_streaming(&agg(batch(), true), OutputMode::Complete, true)
        .expect_err("a query without a streaming source is refused");
    assert_eq!(op.error_class(), ErrorClass::LegacyErrorTemp3102);
    assert_eq!(op.error_class().name(), "_LEGACY_ERROR_TEMP_3102");
}
