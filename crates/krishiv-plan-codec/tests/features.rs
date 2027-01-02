// SPDX-License-Identifier: Apache-2.0
//! The feature header (ADR 0040): what the encoder declares, how a reader
//! checks it before reading a node, and how corrupt headers are refused.
#![expect(clippy::unwrap_used, reason = "test code")]

#[path = "common/inventory.rs"]
mod inventory;
#[path = "common/secrets.rs"]
mod secrets;

use krishiv_exec::physical::PhysNode;
use krishiv_plan_codec::features::{Construct, feature_of};
use krishiv_plan_codec::proto as pb;
use krishiv_plan_codec::{
    CodecError, EPOCH, Feature, FeatureKind, Limits, PlanFeatures, ReaderFeatures, decode,
    decode_with, encode, features_of, plan_features, to_message,
};
use prost::Message as _;

use inventory::{cases, plan_of, plan_of_env};

fn message(name: &str) -> pb::PhysicalPlan {
    let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
    to_message(&plan).unwrap()
}

fn corrupt(m: &pb::PhysicalPlan, expected: &str) {
    let err = decode(&m.encode_to_vec()).unwrap_err();
    assert_eq!(err, CodecError::Corrupt(expected.to_owned()));
}

#[test]
fn an_unknown_binary_output_style_is_corrupt() {
    for style in ["hex", "HEX_DISCRETE", "nonsense", ""] {
        let mut m = message("binary_output_style");
        m.env.as_mut().unwrap().binary_output_style = Some(style.to_owned());
        corrupt(&m, "an unknown binary output style");
    }
    let mut m = message("binary_output_style");
    m.env.as_mut().unwrap().binary_output_style = Some("BASE64".to_owned());
    let plan = decode(&m.encode_to_vec()).unwrap();
    assert_eq!(plan.env().binary_output_style.as_deref(), Some("BASE64"));
}

#[test]
fn spark_version_lines_match_the_kernels() {
    // Every kernel line but 4.2 (what an absent field means) decodes; 4.2 is never sent.
    for v in krishiv_kernels::SparkVersion::ALL {
        let mut m = message("spark_version");
        m.env.as_mut().unwrap().spark_version = Some(v.line().to_owned());
        if v == krishiv_kernels::SparkVersion::V4_2 {
            corrupt(&m, "an unknown Spark version");
        } else {
            let plan = decode(&m.encode_to_vec()).unwrap();
            assert_eq!(plan.env().spark_version.as_deref(), Some(v.line()));
        }
    }
}

#[test]
fn an_unknown_spark_version_is_corrupt() {
    for line in ["4.2", "3.5", "4.3.0", ""] {
        let mut m = message("spark_version");
        m.env.as_mut().unwrap().spark_version = Some(line.to_owned());
        corrupt(&m, "an unknown Spark version");
    }
    let bytes = message("spark_version").encode_to_vec();
    let plan = decode(&bytes).unwrap();
    assert_eq!(plan.env().spark_version.as_deref(), Some("4.3"));
    // A reader without the feature would run the plan as Spark 4.2: it refuses it.
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["spark_version".to_owned()]
        }
    );
}

#[test]
fn an_encoder_refuses_a_spark_version_its_reader_calls_corrupt() {
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "spark_version")
        .unwrap();
    for line in ["4.2", "3.5", "4.3.0", ""] {
        let mut env = plan.env().clone();
        env.spark_version = Some(std::sync::Arc::from(line));
        let bad = plan_of_env(krishiv_exec::physical::PhysNode::OneRow, env);
        assert_eq!(
            encode(&bad).unwrap_err(),
            CodecError::Unsupported(format!(
                "the Spark version {line:?} in the expression environment"
            )),
            "{line:?}"
        );
    }
}

#[test]
fn the_header_lists_exactly_the_features_in_use() {
    let m = message("window_ranking");
    assert_eq!(m.features, ["window"]);
    assert_eq!(m.epoch, EPOCH);
    assert_eq!(message("limit_offset").features, ["limit_offset"]);
    assert!(message("limit").features.is_empty());
    assert_eq!(
        message("captured_eval_mode").features,
        ["captured_eval_mode"]
    );
    // A lambda over arrays needs both features.
    assert_eq!(
        message("lambda_functions").features,
        ["lambda_functions", "nested_types"]
    );
    assert_eq!(
        message("window_frames").features,
        ["window", "window_frame_offsets"]
    );
    assert_eq!(
        message("window_offset_values").features,
        ["window", "window_frame_offsets", "window_offset_functions"]
    );
    assert_eq!(
        message("window_counter_diff").features,
        ["window", "window_counter_diff"]
    );
    assert_eq!(
        message("window_range_values").features,
        ["window", "window_range_bounds"]
    );
    assert_eq!(
        message("window_range_months").features,
        ["window", "window_range_month_bounds"]
    );
    assert_eq!(
        message("window_range_day_time").features,
        ["window", "window_range_day_time_bounds"]
    );
    assert_eq!(
        message("aggregate_mode_regr_bit_listagg").features,
        ["mode_regr_bit_listagg_aggs"]
    );
    assert_eq!(
        message("aggregate_mode_built").features,
        ["mode_built_values", "nested_types"]
    );
    // An offset of zero is the baseline `Limit`.
    let zero = plan_of(PhysNode::Limit {
        input: Box::new(PhysNode::OneRow),
        offset: 0,
        limit: 1,
    });
    assert!(plan_features(&zero).is_empty());
    assert_eq!(message("aggregate_filter").features, ["aggregate_filter"]);
    assert_eq!(message("fused_probe").features, ["fused_probe"]);
    assert_eq!(message("join_filter_bound").features, ["join_filter_bound"]);
    assert_eq!(message("spark_dpp_filter").features, ["spark_dpp_filter"]);
    assert_eq!(
        message("variant_scan_request").features,
        ["variant_scan_request"]
    );
    assert_eq!(message("session_zone_name").features, ["session_zone_name"]);
    assert_eq!(
        message("legacy_charset_switches").features,
        ["legacy_charset_switches"]
    );
    assert_eq!(
        message("legacy_time_parser").features,
        ["legacy_time_parser"]
    );
    assert_eq!(
        message("binary_output_style").features,
        ["binary_output_style"]
    );
    assert_eq!(message("spark_version").features, ["spark_version"]);
    assert_eq!(message("stream_exchange").features, ["stream_exchange"]);
    assert_eq!(message("stream_join_time").features, ["stream_join_v1"]);
    assert_eq!(message("stream_dedup_within").features, ["stream_dedup_v1"]);
    assert_eq!(
        message("stream_aggregate_time").features,
        ["stream_aggregate_time_v1"]
    );
    assert_eq!(message("stream_limit").features, ["stream_limit_v1"]);
    assert_eq!(
        message("stream_watermark").features,
        ["stream_watermark_v1"]
    );
    assert_eq!(message("stream_topn_append").features, ["stream_topn_v1"]);
    for name in ["stream_window_changes", "stream_window_append"] {
        assert_eq!(
            message(name).features,
            ["stream_window_v1", "window"],
            "{name}"
        );
    }
    assert_eq!(
        message("stream_exchange_global").features,
        ["stream_exchange"]
    );
    // The scheme is not on the wire: a reader that knows version 1 only must refuse the plan.
    assert_eq!(
        message("stream_exchange_nested_key").features,
        ["key_group_hash_v2", "nested_types", "stream_exchange"]
    );
    assert_eq!(
        message("stream_exchange_source").features,
        ["stream_exchange"]
    );
    assert_eq!(message("second_offsets").features, ["second_offsets"]);
    // Dropping the seconds is what a reader without the feature does, so it lists none.
    assert!(message("no_second_offsets").features.is_empty());
    assert_eq!(
        message("exception_time_parser").features,
        ["exception_time_parser"]
    );
    assert_eq!(
        message("legacy_time_parser_files").features,
        ["legacy_time_parser", "legacy_time_parser_files"]
    );
    // The flag without a `from_json`/`from_csv`/`from_xml` call changes nothing.
    assert!(message("exception_time_parser_unused").features.is_empty());
    assert_eq!(
        message("exception_time_parser_unused")
            .env
            .unwrap()
            .exception_time_parser,
        Some(true)
    );
    assert_eq!(message("aggregate_moments").features, ["moment_aggregates"]);
    assert_eq!(
        message("nested_loop_split").features,
        ["exchange_source", "join_full_outer", "nested_loop_split"]
    );
    assert_eq!(
        message("unmatched_build").features,
        ["join_build_preserved", "nested_loop_split"]
    );
    assert_eq!(message("aggregate_product").features, ["product_aggregate"]);
    // The exchange's schema alone names the collation.
    assert_eq!(
        message("collated_exchange_source").features,
        ["collated_strings", "exchange_source"]
    );
    assert_eq!(
        message("options_map_literal").features,
        ["options_map_literals"]
    );
    // The literal's own type is nested, so a reader needs both.
    assert_eq!(
        message("nested_literals").features,
        ["nested_literals", "nested_types"]
    );
    // The declared schema is one struct type, so a reader needs both.
    assert_eq!(
        message("file_source_schema").features,
        ["file_source_schema", "nested_types"]
    );
    assert_eq!(
        message("aggregate_any_value").features,
        ["any_value_by_aggregates"]
    );
    assert_eq!(
        message("aggregate_max_min_by").features,
        ["any_value_by_aggregates", "nested_types"]
    );
    assert_eq!(
        message("aggregate_moments_legacy_statistical").features,
        ["legacy_statistical_aggregate", "moment_aggregates"]
    );
    // Every registered feature occurs in some inventory case.
    let mut all = cases();
    all.extend(secrets::secret_cases());
    for f in Feature::ALL {
        assert!(
            all.iter().any(|(_, p)| plan_features(p).contains(f)),
            "{f}: no inventory case uses it"
        );
    }
}

#[test]
fn a_feature_in_a_subquery_plan_counts() {
    let (_, window) = cases()
        .into_iter()
        .find(|(n, _)| n == "window_ranking")
        .unwrap();
    let plan = plan_of(PhysNode::Filter {
        input: Box::new(PhysNode::OneRow),
        layout: Vec::new(),
        predicate: inventory::predicate(),
        subqueries: vec![krishiv_exec::physical::SubqueryPlan {
            plan: window.root().clone(),
            ..inventory::subquery()
        }],
    });
    assert_eq!(
        plan_features(&plan).into_iter().collect::<Vec<_>>(),
        [Feature::Window]
    );
    assert_eq!(decode(&encode(&plan).unwrap()).unwrap(), plan);
}

/// `legacy_statistical_aggregate` fires only for a plan that sets the flag
/// around a moment aggregate. The flag alone changes nothing a worker
/// computes, so such plans list no feature: a reader without it keeps
/// reading them, and the flag itself still round-trips.
#[test]
fn legacy_statistical_aggregate_needs_a_moment_aggregate() {
    use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput};
    use krishiv_exec::physical::{AggregatePlan, SubqueryPlan};
    use krishiv_exec::window::{
        FrameUnits, WindowFrame, WindowFunction, WindowFunctionPlan, WindowPlan,
    };

    let moment = || {
        AggregateExpr::new(
            AggregateFunction::StddevSamp,
            0,
            arrow_schema::DataType::Float64,
            "s",
        )
    };
    let aggregate_node = || PhysNode::Aggregate {
        input: Box::new(inventory::scan()),
        aggregate: AggregatePlan {
            unsorted_map_keys_from: None,
            group_by: Vec::new(),
            aggregates: vec![moment()],
            distinct: vec![false],
            output: AggregateOutput::Final,
            unique_keys: false,
            sorted_key: None,
        },
    };
    let legacy = || {
        let mut env = inventory::env();
        env.legacy_statistical_aggregate = true;
        env
    };

    // The flag alone lists no feature.
    let (_, flag_only) = cases()
        .into_iter()
        .find(|(n, _)| n == "one_row_legacy_statistical_aggregate")
        .unwrap();
    assert!(plan_features(&flag_only).is_empty());
    assert!(to_message(&flag_only).unwrap().features.is_empty());
    // A reader without the feature still reads such a plan, flag included.
    let bytes = encode(&flag_only).unwrap();
    let without = ReaderFeatures::only([]);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &without).unwrap(),
        flag_only
    );
    // A moment aggregate without the flag lists only its own feature.
    assert_eq!(
        plan_features(&plan_of(aggregate_node()))
            .into_iter()
            .collect::<Vec<_>>(),
        [Feature::MomentAggregates]
    );
    // Both together list the feature: in an aggregate node, ...
    let with_both = plan_of_env(aggregate_node(), legacy());
    assert_eq!(
        plan_features(&with_both).into_iter().collect::<Vec<_>>(),
        [
            Feature::LegacyStatisticalAggregate,
            Feature::MomentAggregates
        ]
    );
    // A reader with the moments but without the flag refuses it naming
    // the flag: it would give NULL where the plan asks for NaN.
    let bytes = encode(&with_both).unwrap();
    let moments_only = ReaderFeatures::only([Feature::MomentAggregates]);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &moments_only).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["legacy_statistical_aggregate".to_owned()]
        }
    );
    assert_eq!(decode(&bytes).unwrap(), with_both);
    // ... in a window function, ...
    let window = plan_of_env(
        PhysNode::Window {
            input: Box::new(inventory::scan()),
            window: WindowPlan {
                partition_by: Vec::new(),
                order_by: Vec::new(),
                functions: vec![WindowFunctionPlan {
                    function: WindowFunction::Aggregate(moment()),
                    frame: WindowFrame::whole(FrameUnits::Rows),
                    filter: None,
                    name: "w".to_owned(),
                }],
            },
        },
        legacy(),
    );
    assert_eq!(
        plan_features(&window).into_iter().collect::<Vec<_>>(),
        [
            Feature::LegacyStatisticalAggregate,
            Feature::MomentAggregates,
            Feature::Window
        ]
    );
    // ... and in a subquery plan ...
    let subquery = plan_of_env(
        PhysNode::Filter {
            input: Box::new(PhysNode::OneRow),
            layout: Vec::new(),
            predicate: inventory::predicate(),
            subqueries: vec![SubqueryPlan {
                plan: aggregate_node(),
                ..inventory::subquery()
            }],
        },
        legacy(),
    );
    assert_eq!(
        plan_features(&subquery).into_iter().collect::<Vec<_>>(),
        [
            Feature::LegacyStatisticalAggregate,
            Feature::MomentAggregates
        ]
    );
    // ... but never for another aggregate under the flag.
    let plain = plan_of_env(
        PhysNode::Aggregate {
            input: Box::new(inventory::scan()),
            aggregate: AggregatePlan {
                unsorted_map_keys_from: None,
                group_by: Vec::new(),
                aggregates: vec![AggregateExpr::new(
                    AggregateFunction::Sum,
                    0,
                    arrow_schema::DataType::Float64,
                    "s",
                )],
                distinct: vec![false],
                output: AggregateOutput::Final,
                unique_keys: false,
                sorted_key: None,
            },
        },
        legacy(),
    );
    assert!(plan_features(&plain).is_empty());
}

#[test]
fn constructs_map_to_one_feature_or_the_baseline() {
    let (_, window) = cases()
        .into_iter()
        .find(|(n, _)| n == "window_ranking")
        .unwrap();
    assert_eq!(
        feature_of(Construct::Node(window.root())),
        Some(Feature::Window)
    );
    assert_eq!(
        feature_of(Construct::Lambda),
        Some(Feature::LambdaFunctions)
    );
    assert_eq!(Feature::LambdaFunctions.kind(), FeatureKind::Semantic);
    assert_eq!(
        feature_of(Construct::EvalMode),
        Some(Feature::CapturedEvalMode)
    );
    assert_eq!(Feature::CapturedEvalMode.kind(), FeatureKind::Semantic);
    assert_eq!(feature_of(Construct::Node(&PhysNode::OneRow)), None);
    let null_of = krishiv_exec::physical::ProjectItemPlan::NullOf {
        index: 0,
        name: "x".to_owned(),
    };
    assert_eq!(feature_of(Construct::Item(&null_of)), Some(Feature::Expand));
    assert_eq!(
        feature_of(Construct::Join(krishiv_exec::JoinType::LeftSemi)),
        None
    );
    assert_eq!(
        feature_of(Construct::Join(krishiv_exec::JoinType::Existence)),
        Some(Feature::ExistenceJoin)
    );
    // The single-match flag is a property of the hash join node: a plain
    // left outer join is the baseline, a single-match one needs the
    // feature. `distinct_build` needs none: a reader that ignores it builds
    // every row and returns the same result.
    let join = |single_match, distinct_build, join_type| {
        let (_, plan) = cases()
            .into_iter()
            .find(|(n, _)| n == "hash_join_single_match")
            .unwrap();
        match plan.root() {
            PhysNode::HashJoin(join) => feature_of(Construct::Node(&PhysNode::HashJoin(
                krishiv_exec::physical::HashJoinPlan {
                    single_match,
                    distinct_build,
                    join_type,
                    ..join.clone()
                },
            ))),
            _ => None,
        }
    };
    let (outer, semi) = (
        krishiv_exec::JoinType::LeftOuter,
        krishiv_exec::JoinType::LeftSemi,
    );
    assert_eq!(join(false, false, outer), None);
    assert_eq!(join(true, false, outer), Some(Feature::JoinSingleMatch));
    assert_eq!(join(false, true, semi), None);
    assert_eq!(Feature::ExistenceJoin.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::JoinSingleMatch.kind(), FeatureKind::Semantic);
    assert_eq!(
        feature_of(Construct::Partitioning(
            &krishiv_exec::physical::Partitioning::Single
        )),
        None
    );
    for (scheme, feature) in [
        (krishiv_exec::physical::HashScheme::Unpinned, None),
        (
            krishiv_exec::physical::HashScheme::KeyGroupV1,
            Some(Feature::KeyGroupHash),
        ),
        (
            krishiv_exec::physical::HashScheme::KeyGroupV2,
            Some(Feature::KeyGroupHashV2),
        ),
    ] {
        assert_eq!(
            feature_of(Construct::Partitioning(
                &krishiv_exec::physical::Partitioning::Hash {
                    keys: vec![0],
                    scheme
                }
            )),
            feature
        );
    }
    assert_eq!(
        feature_of(Construct::Window(
            &krishiv_exec::window::WindowFunction::RowNumber
        )),
        Some(Feature::Window)
    );
    assert_eq!(
        feature_of(Construct::Aggregate(
            &krishiv_exec::aggregate::AggregateExpr::new(
                krishiv_exec::aggregate::AggregateFunction::Sum,
                0,
                arrow_schema::DataType::Int64,
                "s",
            )
        )),
        None
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::Sum
        )),
        None
    );
    assert_eq!(
        feature_of(Construct::Aggregate(
            &krishiv_exec::aggregate::AggregateExpr {
                mask: Some(1),
                ..krishiv_exec::aggregate::AggregateExpr::new(
                    krishiv_exec::aggregate::AggregateFunction::Sum,
                    0,
                    arrow_schema::DataType::Int64,
                    "s",
                )
            }
        )),
        Some(Feature::AggregateFilter)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::CollectSet
        )),
        Some(Feature::CollectAggregates)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::VectorAvg
        )),
        Some(Feature::CollectAggregates)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::RegrR2
        )),
        Some(Feature::ModeRegrBitListaggAggs)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::ModeBuilt {
                value: krishiv_exec::aggregate::BuiltValue::Literal,
            }
        )),
        Some(Feature::ModeBuiltValues)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::ListAgg {
                delimiter: Vec::new(),
                orders: Vec::new(),
            }
        )),
        Some(Feature::ModeRegrBitListaggAggs)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::ApproxCountDistinct { p: 14 }
        )),
        Some(Feature::PercentileAggregates)
    );
    for f in [
        krishiv_exec::aggregate::AggregateFunction::BitmapConstructAgg,
        krishiv_exec::aggregate::AggregateFunction::BitmapOrAgg,
        krishiv_exec::aggregate::AggregateFunction::BitmapAndAgg,
    ] {
        assert_eq!(
            feature_of(Construct::AggregateFunction(&f)),
            Some(Feature::BitmapAggregates)
        );
    }
    for f in [
        krishiv_exec::aggregate::AggregateFunction::HllSketchAgg { lg_k: 12 },
        krishiv_exec::aggregate::AggregateFunction::HllUnionAgg {
            allow_different: false,
        },
    ] {
        assert_eq!(
            feature_of(Construct::AggregateFunction(&f)),
            Some(Feature::HllSketchAggregates)
        );
    }
    for f in [
        krishiv_exec::aggregate::AggregateFunction::KllSketchAgg {
            ty: krishiv_exec::aggregate::KllType::Bigint,
            k: 200,
        },
        krishiv_exec::aggregate::AggregateFunction::KllMergeAgg {
            ty: krishiv_exec::aggregate::KllType::Double,
            k: None,
        },
    ] {
        assert_eq!(
            feature_of(Construct::AggregateFunction(&f)),
            Some(Feature::KllSketchAggregates)
        );
    }
    for f in [
        krishiv_exec::aggregate::AggregateFunction::TupleSketchAgg {
            integer: false,
            lg_nom: 12,
            mode: krishiv_exec::aggregate::TupleMode::Sum,
        },
        krishiv_exec::aggregate::AggregateFunction::TupleUnionAgg {
            integer: true,
            lg_nom: 12,
            mode: krishiv_exec::aggregate::TupleMode::Min,
        },
        krishiv_exec::aggregate::AggregateFunction::TupleIntersectionAgg {
            integer: false,
            mode: krishiv_exec::aggregate::TupleMode::Max,
        },
    ] {
        assert_eq!(
            feature_of(Construct::AggregateFunction(&f)),
            Some(Feature::TupleSketchAggregates)
        );
    }
    for f in [
        krishiv_exec::aggregate::AggregateFunction::ThetaSketchAgg { lg_nom: 12 },
        krishiv_exec::aggregate::AggregateFunction::ThetaUnionAgg { lg_nom: 12 },
        krishiv_exec::aggregate::AggregateFunction::ThetaIntersectionAgg,
    ] {
        assert_eq!(
            feature_of(Construct::AggregateFunction(&f)),
            Some(Feature::ThetaSketchAggregates)
        );
    }
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::CountMinSketch {
                depth: 3,
                width: 4,
                seed: 1,
            }
        )),
        Some(Feature::CountMinSketchAggregate)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::CovarPop
        )),
        Some(Feature::MomentAggregates)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::AnyValue { ignore_nulls: true }
        )),
        Some(Feature::AnyValueByAggregates)
    );
    assert_eq!(
        feature_of(Construct::AggregateFunction(
            &krishiv_exec::aggregate::AggregateFunction::First { ignore_nulls: true }
        )),
        None
    );
    // A frame needs a feature only for an offset bound: the `Window`
    // node's format carries the others, `CURRENT ROW` at both ends included.
    use krishiv_exec::window::{FrameBound, FrameUnits, WindowFrame};
    let frame = |lower, upper| WindowFrame {
        units: FrameUnits::Rows,
        lower,
        upper,
    };
    for (lower, upper) in [
        (
            FrameBound::UnboundedPreceding,
            FrameBound::UnboundedFollowing,
        ),
        (FrameBound::CurrentRow, FrameBound::CurrentRow),
        (FrameBound::CurrentRow, FrameBound::UnboundedFollowing),
    ] {
        assert_eq!(feature_of(Construct::Frame(&frame(lower, upper))), None);
    }
    for (lower, upper) in [
        (FrameBound::Offset(-1), FrameBound::CurrentRow),
        (FrameBound::UnboundedPreceding, FrameBound::Offset(2)),
    ] {
        assert_eq!(
            feature_of(Construct::Frame(&frame(lower, upper))),
            Some(Feature::WindowFrameOffsets)
        );
    }
    assert_eq!(
        feature_of(Construct::Window(
            &krishiv_exec::window::WindowFunction::NthValue {
                input: 0,
                n: 1,
                ignore_nulls: false,
                data_type: arrow_schema::DataType::Int64,
            }
        )),
        Some(Feature::WindowOffsetFunctions)
    );
    assert_eq!(
        feature_of(Construct::Window(
            &krishiv_exec::window::WindowFunction::CounterDiff {
                counter: 0,
                start_time: None,
                data_type: arrow_schema::DataType::Int64,
            }
        )),
        Some(Feature::WindowCounterDiff)
    );
    for bound in [
        FrameBound::RangeInt(3),
        FrameBound::RangeFloat(1.0_f64.to_bits()),
    ] {
        assert_eq!(
            feature_of(Construct::Frame(&frame(
                FrameBound::UnboundedPreceding,
                bound
            ))),
            Some(Feature::WindowRangeBounds)
        );
    }
    assert_eq!(
        feature_of(Construct::Frame(&frame(
            FrameBound::RangeMonths(-1),
            FrameBound::CurrentRow
        ))),
        Some(Feature::WindowRangeMonthBounds)
    );
    assert_eq!(
        feature_of(Construct::Frame(&frame(
            FrameBound::RangeDayTime(-1),
            FrameBound::CurrentRow
        ))),
        Some(Feature::WindowRangeDayTimeBounds)
    );
    assert_eq!(
        Feature::WindowRangeDayTimeBounds.kind(),
        FeatureKind::Semantic
    );
    assert_eq!(Feature::WindowRangeBounds.kind(), FeatureKind::Semantic);
    assert_eq!(
        Feature::WindowRangeMonthBounds.kind(),
        FeatureKind::Semantic
    );
    assert_eq!(Feature::Window.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::WindowFrameOffsets.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::WindowOffsetFunctions.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::WindowCounterDiff.kind(), FeatureKind::Semantic);
    // A plain write plan is the `write_plan` feature; a layout (partition
    // columns) is the `partitioned_writes` feature.
    use krishiv_exec::physical::WritePlan;
    let base = inventory::write_plan();
    let node_of = |write: WritePlan| PhysNode::WriteFiles {
        input: Box::new(PhysNode::OneRow),
        write: Some(write),
    };
    assert_eq!(
        feature_of(Construct::Node(&node_of(base.clone()))),
        Some(Feature::WritePlan)
    );
    let write = WritePlan {
        partition_by: vec![0],
        column_types: std::collections::BTreeMap::new(),
        bucket: None,
        ..base
    };
    let node = node_of(write);
    assert_eq!(
        feature_of(Construct::Node(&node)),
        Some(Feature::PartitionedWrites),
        "{node:?}"
    );
    assert_eq!(Feature::PartitionedWrites.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::PartitionedWrites.to_string(), "partitioned_writes");
    assert_eq!(Feature::from_id("no_such_feature"), None);
}

#[test]
fn an_unknown_feature_is_named_before_any_node_is_read() {
    let mut m = message("scan");
    m.features = vec!["zeta_future".to_owned()];
    // A node the reader would refuse: the feature check comes first.
    m.nodes[0].kind = None;
    let err = decode(&m.encode_to_vec()).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["zeta_future".to_owned()]
        }
    );
    assert_eq!(
        err.to_string(),
        "the plan uses features [zeta_future] that this reader does not implement"
    );
}

#[test]
fn a_reader_without_a_feature_refuses_the_plan_naming_it() {
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "window_ranking")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::LimitOffset]);
    assert!(!reader.contains(Feature::Window));
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["window".to_owned()]
        }
    );
    assert_eq!(ReaderFeatures::default(), ReaderFeatures::all());
    // A reader without `exception_time_parser` would read NULL where the query must fail.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "exception_time_parser")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["exception_time_parser".to_owned()]
        }
    );
    // A 0.3.0 reader knows `legacy_time_parser` but would read a LEGACY JSON scan as CORRECTED.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "legacy_time_parser_files")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(
        &bytes,
        &Limits::default(),
        &ReaderFeatures::only([Feature::LegacyTimeParser]),
    )
    .unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["legacy_time_parser_files".to_owned()]
        }
    );
    // A reader without `second_offsets` would drop an offset's seconds.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "second_offsets")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["second_offsets".to_owned()]
        }
    );
    // A reader without `stream_exchange` refuses a stream plan's exchange
    // and its source (batch instantiation would refuse them anyway), and one
    // without `stream_join_v1` a stream join, and without `stream_dedup_v1` a stream deduplication; the same for a
    // stream limit, a stream top-N and a stream window, whose functions also need `window`.
    for (name, features) in [
        ("stream_exchange", &["stream_exchange"][..]),
        ("stream_exchange_source", &["stream_exchange"][..]),
        ("stream_join_window", &["stream_join_v1"][..]),
        ("stream_dedup_window", &["stream_dedup_v1"][..]),
        ("stream_aggregate_time", &["stream_aggregate_time_v1"][..]),
        ("stream_limit", &["stream_limit_v1"][..]),
        ("stream_watermark", &["stream_watermark_v1"][..]),
        ("stream_topn_changes", &["stream_topn_v1"][..]),
        ("stream_window_changes", &["stream_window_v1", "window"][..]),
    ] {
        let bytes = encode(&cases().into_iter().find(|(n, _)| n == name).unwrap().1).unwrap();
        let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
        assert_eq!(
            err,
            CodecError::UnsupportedFeatures {
                missing: features.iter().map(|f| (*f).to_owned()).collect()
            },
            "{name}"
        );
    }
    // A reader without `partial_aggregate` refuses states computed below a
    // join.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "partial_aggregate")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["partial_aggregate".to_owned()]
        }
    );
    // A reader without `fused_probe` refuses a probe that selects its rows
    // (it would join every row of the batch).
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "fused_probe")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["fused_probe".to_owned()]
        }
    );
    // A reader without `join_filter_bound` refuses a join that collects a
    // bound from a build column (it would collect the key's values).
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "join_filter_bound")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["join_filter_bound".to_owned()]
        }
    );
    // A reader without `spark_dpp_filter` refuses a scan with a marked
    // filter (it would read the partitions the filter prunes).
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "spark_dpp_filter")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["spark_dpp_filter".to_owned()]
        }
    );
    // A reader without `pinned_schema` refuses a read and a write of a
    // version under another schema (it would use the version's own).
    for (name, missing) in [
        ("pinned_schema", vec!["pinned_schema".to_owned()]),
        (
            "pinned_schema_write",
            vec!["pinned_schema".to_owned(), "table_write".to_owned()],
        ),
        // A reader that dropped the branch would commit to main.
        (
            "table_write_branch",
            vec!["table_write".to_owned(), "table_write_branch".to_owned()],
        ),
    ] {
        let bytes = encode(&cases().into_iter().find(|(n, _)| n == name).unwrap().1).unwrap();
        let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
        assert_eq!(err, CodecError::UnsupportedFeatures { missing }, "{name}");
    }
    // A reader without `variant_scan_request` refuses a scan with pushed
    // variant extractions (it would return the variant, not the struct).
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "variant_scan_request")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["variant_scan_request".to_owned()]
        }
    );
    // A reader without `shared_subplan` refuses a plan with shared plans.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "shared_subplan")
            .unwrap()
            .1,
    )
    .unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["shared_subplan".to_owned()]
        }
    );
    // A reader without `late_fetch` refuses the node and a row id alone.
    let late_fetch = cases()
        .into_iter()
        .find(|(n, _)| n == "late_fetch")
        .unwrap()
        .1;
    let top = late_fetch.root().children()[0];
    let row_id = plan_of(top.children()[0].clone());
    for plan in [late_fetch.clone(), row_id] {
        let err = decode_with(
            &encode(&plan).unwrap(),
            &Limits::default(),
            &ReaderFeatures::only([]),
        )
        .unwrap_err();
        assert_eq!(
            err,
            CodecError::UnsupportedFeatures {
                missing: vec!["late_fetch".to_owned()]
            }
        );
    }
    // A reader without `lambda_functions` refuses the lambda plan naming
    // the feature, even though it knows `nested_types`.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "lambda_functions")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::NestedTypes]);
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["lambda_functions".to_owned()]
        }
    );
    // A reader without `collect_aggregates` refuses the collect plan
    // naming the feature.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "aggregate_collects")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::NestedTypes]);
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["collect_aggregates".to_owned()]
        }
    );
    // A reader without `mode_regr_bit_listagg_aggs` refuses the plan of
    // the new aggregates naming it.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "aggregate_mode_regr_bit_listagg")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::NestedTypes]);
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["mode_regr_bit_listagg_aggs".to_owned()]
        }
    );
}

#[test]
fn a_reader_without_the_filter_feature_refuses_a_masked_aggregate() {
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "aggregate_filter")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::Window]);
    assert!(!reader.contains(Feature::AggregateFilter));
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["aggregate_filter".to_owned()]
        }
    );
}

#[test]
fn a_reader_without_write_column_types_refuses_the_plan_naming_it() {
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "write_files_column_types")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::WritePlan, Feature::IntervalTypes]);
    assert!(!reader.contains(Feature::WriteColumnTypes));
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &reader).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["write_column_types".to_owned()]
        }
    );
    assert_eq!(Feature::WriteColumnTypes.kind(), FeatureKind::Semantic);
}

/// A sort-merge join with an as-of match is `as_of_join`, not `sort_merge_join`: a reader that
/// knows only the plain join would return every matching pair, so it must refuse the plan.
#[test]
fn a_reader_without_as_of_join_refuses_an_as_of_merge() {
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "as_of_join")
        .unwrap();
    assert!(plan_features(&plan).contains(&Feature::AsOfJoin));
    let bytes = encode(&plan).unwrap();
    let reader = ReaderFeatures::only([Feature::SortMergeJoin]);
    assert!(!reader.contains(Feature::AsOfJoin));
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &reader).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["as_of_join".to_owned()]
        }
    );
    assert_eq!(Feature::AsOfJoin.kind(), FeatureKind::Semantic);
}

/// The map-order boundary of a `DISTINCT` aggregate's phases is `distinct_map_order`: a
/// reader without it would sort the argument's maps, so it refuses the plan.
#[test]
fn a_reader_without_distinct_map_order_refuses_the_boundary() {
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "distinct_map_order")
        .unwrap();
    let used = plan_features(&plan);
    assert!(used.contains(&Feature::DistinctMapOrder), "{used:?}");
    let bytes = encode(&plan).unwrap();
    assert_eq!(decode(&bytes).unwrap(), plan);
    let known: Vec<Feature> = used
        .iter()
        .copied()
        .filter(|f| *f != Feature::DistinctMapOrder)
        .collect();
    let reader = ReaderFeatures::only(known);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &reader).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["distinct_map_order".to_owned()]
        }
    );
    assert_eq!(Feature::DistinctMapOrder.kind(), FeatureKind::Semantic);
}

/// An as-of join whose inputs sort by their operands as written (`AsOfMergeSpec::sort`) needs
/// `as_of_join_sort_operands`: a reader without it would sort by the compared values and could
/// pick another row (design unit 0). A plain as-of join does not list it.
#[test]
fn a_reader_without_sort_operands_refuses_an_as_of_join_that_sorts_by_them() {
    let case = |name: &str| {
        cases()
            .into_iter()
            .find(|(n, _)| n == name)
            .unwrap_or_else(|| panic!("{name}"))
            .1
    };
    assert!(!plan_features(&case("as_of_join")).contains(&Feature::AsOfJoinSortOperands));
    let plan = case("as_of_join_sort_operands");
    let used = plan_features(&plan);
    assert!(used.contains(&Feature::AsOfJoinSortOperands), "{used:?}");
    let bytes = encode(&plan).unwrap();
    assert_eq!(decode(&bytes).unwrap(), plan);
    let known: Vec<Feature> = used
        .iter()
        .copied()
        .filter(|f| *f != Feature::AsOfJoinSortOperands)
        .chain([Feature::SortMergeJoin])
        .collect();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &ReaderFeatures::only(known)).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["as_of_join_sort_operands".to_owned()]
        }
    );
    assert_eq!(Feature::AsOfJoinSortOperands.kind(), FeatureKind::Semantic);
}

/// A forward as-of join that descends through local times (`AsOfMergeSpec::local_zone`) needs
/// `as_of_join_local_descent`: a reader without it would take the first passing row. A plain
/// as-of join does not list it.
#[test]
fn a_reader_without_local_descent_refuses_an_as_of_join_that_descends() {
    let case = |name: &str| {
        cases()
            .into_iter()
            .find(|(n, _)| n == name)
            .unwrap_or_else(|| panic!("{name}"))
            .1
    };
    assert!(!plan_features(&case("as_of_join")).contains(&Feature::AsOfJoinLocalDescent));
    let plan = case("as_of_join_local_descent");
    let used = plan_features(&plan);
    assert!(used.contains(&Feature::AsOfJoinLocalDescent), "{used:?}");
    let bytes = encode(&plan).unwrap();
    assert_eq!(decode(&bytes).unwrap(), plan);
    let known: Vec<Feature> = used
        .iter()
        .copied()
        .filter(|f| *f != Feature::AsOfJoinLocalDescent)
        .chain([Feature::SortMergeJoin])
        .collect();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &ReaderFeatures::only(known)).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["as_of_join_local_descent".to_owned()]
        }
    );
    assert_eq!(Feature::AsOfJoinLocalDescent.kind(), FeatureKind::Semantic);
}

/// A Connect as-of join that checks its matches' local times (`AsOfMergeSpec::local_zone` with
/// `distance_on_every_pair`) needs `as_of_join_local_check`, not the SQL form's descent: a reader
/// without it would return the nearest instant where Spark's `min_by` takes another row.
#[test]
fn a_reader_without_local_check_refuses_a_connect_as_of_join_that_checks() {
    let plan = cases()
        .into_iter()
        .find(|(n, _)| n == "as_of_join_local_check")
        .expect("case")
        .1;
    let used = plan_features(&plan);
    assert!(used.contains(&Feature::AsOfJoinLocalCheck), "{used:?}");
    assert!(!used.contains(&Feature::AsOfJoinLocalDescent), "{used:?}");
    let bytes = encode(&plan).unwrap();
    assert_eq!(decode(&bytes).unwrap(), plan);
    let known: Vec<Feature> = used
        .iter()
        .copied()
        .filter(|f| *f != Feature::AsOfJoinLocalCheck)
        .chain([Feature::SortMergeJoin, Feature::AsOfJoinLocalDescent])
        .collect();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &ReaderFeatures::only(known)).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["as_of_join_local_check".to_owned()]
        }
    );
    assert_eq!(Feature::AsOfJoinLocalCheck.kind(), FeatureKind::Semantic);
}

/// The features an as-of join's distance expression uses are named in the header: a distance
/// pinned to an ANSI mode (a SQL function body's) needs `captured_eval_mode` beside
/// `as_of_join`, a reader without it refuses the plan, and it round-trips (review of #990).
#[test]
fn an_as_of_distance_names_the_features_its_expression_uses() {
    let PhysNode::Project { items, .. } = inventory::captured_eval_mode() else {
        panic!("captured_eval_mode is a projection")
    };
    let krishiv_exec::physical::ProjectItemPlan::Expr { expr: pinned, .. } = &items[0] else {
        panic!("its item is an expression")
    };
    let (_, base) = cases()
        .into_iter()
        .find(|(n, _)| n == "as_of_join")
        .unwrap();
    let mut root = base.root().clone();
    let PhysNode::SortMergeJoin(j) = &mut root else {
        panic!("as_of_join is a sort-merge join")
    };
    let as_of = j.as_of.as_mut().unwrap();
    let mut distance = as_of.distance.clone().unwrap();
    distance.conjuncts = vec![std::sync::Arc::clone(pinned)];
    as_of.distance = Some(distance);
    let plan = plan_of(root);
    let used = plan_features(&plan);
    assert!(used.contains(&Feature::AsOfJoin), "{used:?}");
    assert!(used.contains(&Feature::CapturedEvalMode), "{used:?}");
    let bytes = encode(&plan).unwrap();
    assert_eq!(decode(&bytes).unwrap(), plan);
    let mut known: Vec<Feature> = used
        .iter()
        .copied()
        .filter(|f| *f != Feature::CapturedEvalMode)
        .collect();
    known.push(Feature::SortMergeJoin);
    let reader = ReaderFeatures::only(known);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &reader).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["captured_eval_mode".to_owned()]
        }
    );
}

/// The header lists each feature of a write, and the Spark types it names
/// even when its input holds none of them.
#[test]
fn a_partitioned_write_with_column_types_lists_every_feature() {
    let write = krishiv_exec::physical::WritePlan {
        partition_by: vec![0],
        column_types: std::collections::BTreeMap::from([(
            0,
            krishiv_types::DataType::YearMonthInterval {
                start: krishiv_types::YearMonthField::Year,
                end: krishiv_types::YearMonthField::Month,
            },
        )]),
        ..inventory::write_plan()
    };
    let features = plan_features(&plan_of(PhysNode::WriteFiles {
        input: Box::new(PhysNode::OneRow),
        write: Some(write),
    }));
    for feature in [
        Feature::IntervalTypes,
        Feature::PartitionedWrites,
        Feature::WriteColumnTypes,
    ] {
        assert!(features.contains(&feature), "{feature}: {features:?}");
    }
}

#[test]
fn a_reader_without_partitioned_writes_refuses_the_plan_naming_it() {
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "write_files_partitioned")
            .unwrap()
            .1,
    )
    .unwrap();
    // The unpartitioned write needs no such feature.
    let plain = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "write_files_with_plan")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::WritePlan]);
    assert!(!reader.contains(Feature::PartitionedWrites));
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["partitioned_writes".to_owned()]
        }
    );
    assert_eq!(
        decode_with(&plain, &Limits::default(), &reader).unwrap(),
        decode(&plain).unwrap()
    );
    // A reader without `percentile_aggregates` refuses the percentile plan
    // naming the feature.
    let bytes = encode(
        &cases()
            .into_iter()
            .find(|(n, _)| n == "aggregate_percentiles")
            .unwrap()
            .1,
    )
    .unwrap();
    let reader = ReaderFeatures::only([Feature::NestedTypes]);
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["percentile_aggregates".to_owned()]
        }
    );
    // Likewise the moment and the `any_value`/`max_by`/`min_by` plans.
    for (case, feature) in [
        ("aggregate_histogram_numeric", "histogram_numeric"),
        ("aggregate_bitmaps", "bitmap_aggregates"),
        ("aggregate_hll_sketches", "hll_sketch_aggregates"),
        ("aggregate_theta_sketches", "theta_sketch_aggregates"),
        ("aggregate_kll_sketches", "kll_sketch_aggregates"),
        ("aggregate_approx_top_k", "approx_top_k_aggregates"),
        ("aggregate_tuple_sketches", "tuple_sketch_aggregates"),
        ("aggregate_count_min_sketch", "count_min_sketch_aggregate"),
        ("aggregate_moments", "moment_aggregates"),
        ("aggregate_product", "product_aggregate"),
        ("aggregate_any_value", "any_value_by_aggregates"),
        ("aggregate_max_min_by", "any_value_by_aggregates"),
    ] {
        let bytes = encode(&cases().into_iter().find(|(n, _)| n == case).unwrap().1).unwrap();
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &reader).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec![feature.to_owned()]
            },
            "{case}"
        );
    }
}

#[test]
fn an_unknown_epoch_is_refused() {
    let mut m = message("scan");
    m.epoch = EPOCH + 1;
    let err = decode(&m.encode_to_vec()).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedEpoch {
            epoch: EPOCH + 1,
            supported: EPOCH
        }
    );
    assert_eq!(
        err.to_string(),
        "the plan is of epoch 2, this reader implements epoch 1"
    );
}

#[test]
fn malformed_headers_are_corrupt() {
    for bad in ["", "Window", "1window", "win-dow", &"x".repeat(65)] {
        let mut m = message("window_ranking");
        m.features = vec![bad.to_owned()];
        corrupt(&m, "a malformed feature id");
    }
    let mut m = message("window_ranking");
    m.features = (0..257).map(|i| format!("f{i:04}")).collect();
    corrupt(&m, "more feature ids than any plan uses");
    let mut m = message("window_ranking");
    m.features = vec!["window".to_owned(), "window".to_owned()];
    corrupt(&m, "feature ids that are not sorted or repeat");
    let mut m = message("window_ranking");
    m.features = vec!["window".to_owned(), "limit_offset".to_owned()];
    corrupt(&m, "feature ids that are not sorted or repeat");
    // The legacy reader version must follow from the features.
    let mut m = message("window_ranking");
    m.min_reader_version = 2;
    corrupt(&m, "a reader version that does not match the features");
    let mut m = message("scan");
    m.format_version = 0;
    corrupt(&m, "no format version");
}

#[test]
fn features_of_reads_the_header_only() {
    let mut m = message("window_ranking");
    let header = features_of(&m.encode_to_vec()).unwrap();
    assert_eq!(
        header,
        PlanFeatures {
            epoch: EPOCH,
            features: vec!["window".to_owned()]
        }
    );
    assert_eq!(
        header.missing(&ReaderFeatures::only([])),
        ["window".to_owned()]
    );
    assert!(header.missing(&ReaderFeatures::all()).is_empty());
    // The tables are not decoded: a broken node does not matter.
    m.nodes[0].kind = None;
    assert_eq!(features_of(&m.encode_to_vec()).unwrap(), header);
    // An unknown id is reported, not refused.
    m.features = vec!["zeta_future".to_owned()];
    let header = features_of(&m.encode_to_vec()).unwrap();
    assert_eq!(header.features, ["zeta_future"]);
    assert_eq!(
        header.missing(&ReaderFeatures::all()),
        ["zeta_future".to_owned()]
    );
}

#[test]
fn features_of_a_legacy_plan_follow_from_its_content() {
    let mut m = message("limit_offset");
    m.epoch = 0;
    m.features.clear();
    let header = features_of(&m.encode_to_vec()).unwrap();
    assert_eq!(header.features, ["limit_offset"]);
    assert_eq!(header.epoch, EPOCH);
}

#[test]
fn features_of_refuses_what_it_cannot_interpret() {
    let mut m = message("scan");
    m.epoch = 9;
    assert!(matches!(
        features_of(&m.encode_to_vec()).unwrap_err(),
        CodecError::UnsupportedEpoch { epoch: 9, .. }
    ));
    assert_eq!(
        features_of(&[0xff, 0xff, 0xff, 0xff]).unwrap_err(),
        CodecError::Corrupt("malformed protobuf".to_owned())
    );
    let mut m = message("scan");
    m.features = vec!["b".to_owned(), "a".to_owned()];
    assert_eq!(
        features_of(&m.encode_to_vec()).unwrap_err(),
        CodecError::Corrupt("feature ids that are not sorted or repeat".to_owned())
    );
}

#[test]
fn only_udaf_plans_need_rust_udaf_and_a_reader_without_it_refuses() {
    for (name, plan) in cases() {
        assert_eq!(
            plan_features(&plan).contains(&Feature::RustUdaf),
            name == "rust_udaf",
            "{name}"
        );
    }
    let plan = cases()
        .into_iter()
        .find(|(n, _)| n == "rust_udaf")
        .map(|(_, p)| p)
        .unwrap();
    let bytes = encode(&plan).unwrap();
    let others: Vec<Feature> = plan_features(&plan)
        .into_iter()
        .filter(|f| *f != Feature::RustUdaf)
        .collect();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &ReaderFeatures::only(others)).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["rust_udaf".to_owned()]
        }
    );
    assert_eq!(decode(&bytes).unwrap(), plan);
}

#[test]
fn a_udaf_argument_type_counts_toward_the_header() {
    use inventory::udaf_call_typed;
    use krishiv_types::DataType;
    // The Arrow column of the call cannot say `TIME(3)`; its Spark type can.
    let plain = plan_of(udaf_call_typed(vec![DataType::Integer]));
    assert!(!plan_features(&plain).contains(&Feature::TimeType));
    let timed = plan_of(udaf_call_typed(vec![DataType::Time { precision: 3 }]));
    let features = plan_features(&timed);
    assert!(features.contains(&Feature::TimeType) && features.contains(&Feature::RustUdaf));
    // A reader without `time_type` refuses it, naming the feature.
    let bytes = encode(&timed).unwrap();
    let others: Vec<Feature> = features
        .into_iter()
        .filter(|f| *f != Feature::TimeType)
        .collect();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &ReaderFeatures::only(others)).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["time_type".to_owned()]
        }
    );
    assert_eq!(decode(&bytes).unwrap(), timed);
}

#[test]
fn only_udf_plans_need_rust_udf_and_every_expression_position_counts() {
    // Negative: no inventory case but `rust_udf` uses it, and the
    // `expressions` case (a registry call) does not.
    for (name, plan) in cases() {
        if name == "rust_udf" {
            assert!(plan_features(&plan).contains(&Feature::RustUdf), "{name}");
        } else {
            assert!(
                !plan_features(&plan).contains(&Feature::RustUdf),
                "{name} must not need rust_udf"
            );
        }
    }
    // The UDF expression of the inventory case, reused in every position
    // holding an expression.
    let udf_expr = match inventory::udf_call() {
        PhysNode::Project { items, .. } => match &items[..] {
            [krishiv_exec::physical::ProjectItemPlan::Expr { expr, .. }] => {
                std::sync::Arc::clone(expr)
            }
            _ => panic!("inventory udf_call holds one expression"),
        },
        _ => panic!("inventory udf_call is a project"),
    };
    let builtin_expr = inventory::predicate();
    // A UDF in a filter predicate needs the feature; a built-in does not.
    for (predicate, wants) in [(&udf_expr, true), (&builtin_expr, false)] {
        let plan = plan_of(PhysNode::Filter {
            input: Box::new(PhysNode::OneRow),
            layout: Vec::new(),
            predicate: std::sync::Arc::clone(predicate),
            subqueries: Vec::new(),
        });
        assert_eq!(plan_features(&plan).contains(&Feature::RustUdf), wants);
    }
    // A UDF in a scan's pushed filter needs the feature; a built-in does not.
    for (predicate, wants) in [(&udf_expr, true), (&builtin_expr, false)] {
        let mut scan = inventory::table_scan();
        scan.filter = Some(krishiv_exec::physical::ScanFilter {
            layout: vec![krishiv_plan::AttrId(1)],
            predicate: std::sync::Arc::clone(predicate),
            exact: true,
        });
        let plan = plan_of(PhysNode::Scan(scan));
        assert_eq!(plan_features(&plan).contains(&Feature::RustUdf), wants);
    }
    // A UDF in a join residual needs the feature; a built-in does not.
    for (conjunct, wants) in [(&udf_expr, true), (&builtin_expr, false)] {
        let residual = krishiv_exec::physical::Residual {
            layout: vec![krishiv_plan::AttrId(1)],
            conjuncts: vec![std::sync::Arc::clone(conjunct)],
        };
        let plan = plan_of(PhysNode::HashJoin(krishiv_exec::physical::HashJoinPlan {
            probe: Box::new(PhysNode::OneRow),
            build: Box::new(PhysNode::OneRow),
            join_type: krishiv_exec::JoinType::Inner,
            probe_keys: Vec::new(),
            build_keys: Vec::new(),
            null_safe: Vec::new(),
            residual: Some(residual),
            single_match: false,
            distinct_build: false,
            runtime_filters: Vec::new(),
            distribution: krishiv_exec::physical::JoinDistribution::Broadcast,
            select: None,
        }));
        assert_eq!(plan_features(&plan).contains(&Feature::RustUdf), wants);
    }
}

#[test]
fn nested_types_need_their_feature() {
    let m = message("nested_types");
    assert_eq!(m.features, ["nested_types"]);
    let bytes = m.encode_to_vec();
    // A reader without the feature refuses the plan before reading a node,
    // naming it; one with it reads the plan back.
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::NestedTypes),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["nested_types".to_owned()]
        }
    );
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "nested_types")
        .unwrap();
    assert_eq!(decode(&bytes).unwrap(), plan);
    assert_eq!(Feature::NestedTypes.kind(), FeatureKind::Semantic);
    // The header cannot hide it.
    let mut hidden = m;
    hidden.features.clear();
    hidden.min_reader_version = 2;
    corrupt(
        &hidden,
        "the feature header does not match the plan's constructs",
    );
}

#[test]
fn a_user_defined_type_needs_its_feature() {
    use krishiv_types::{DataType, UdtType};
    // The storage type (an array) is a construct of its own: the UDT's `nested_types` comes with it.
    let plan = message("udt_scan");
    assert!(
        plan.features.contains(&"udt_type".to_owned()),
        "{:?}",
        plan.features
    );
    assert!(
        plan.features.contains(&"nested_types".to_owned()),
        "{:?}",
        plan.features
    );
    let udt = DataType::Udt(std::sync::Arc::new(UdtType::jvm(
        DataType::Integer,
        "pkg.PointUDT".to_owned(),
        None,
    )));
    assert_eq!(feature_of(Construct::Type(&udt)), Some(Feature::UdtType));
    assert_eq!(Feature::UdtType.kind(), FeatureKind::Semantic);
}

#[test]
fn the_variant_type_needs_its_feature() {
    use krishiv_types::DataType;
    assert_eq!(message("variant_scan").features, ["variant_type"]);
    assert_eq!(
        feature_of(Construct::Type(&DataType::Variant)),
        Some(Feature::VariantType)
    );
    assert_eq!(Feature::VariantType.kind(), FeatureKind::Semantic);
    assert_eq!(
        message("generate_variant_explode").features,
        ["generate", "variant_explode", "variant_type"]
    );
    assert_eq!(
        feature_of(Construct::Generator(
            krishiv_plan::GeneratorKind::VariantExplode
        )),
        Some(Feature::VariantExplode)
    );
    assert_eq!(
        feature_of(Construct::Generator(krishiv_plan::GeneratorKind::Explode)),
        None
    );
    // A variant carried only in an Arrow schema (an exchange's columns).
    let carrier = DataType::Variant.to_arrow();
    assert_eq!(
        feature_of(Construct::ArrowType(&carrier)),
        Some(Feature::VariantType)
    );
    let bytes = message("variant_scan").encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::VariantType),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["variant_type".to_owned()]
        }
    );
}

/// A plan whose result columns include a variant encodes with
/// `variant_type` alone and decodes to the same schema: the encoder's own
/// nested-types check reads the variant's struct carrier as one value, as
/// [`feature_of`] does. This is the end-to-end `encode` case the review of
/// #555 asked for (its M1): the nightly `serialize-through` failure was a
/// plan like this one. A variant inside an array is still nested.
#[test]
fn a_variant_result_column_is_not_a_nested_type() {
    use std::sync::Arc;

    use arrow_schema::{Field, Schema};
    use krishiv_exec::physical::PhysicalPlan;
    use krishiv_types::DataType;
    let (_, scan) = cases()
        .into_iter()
        .find(|(n, _)| n == "variant_scan")
        .unwrap();
    let with_result = |t: arrow_schema::DataType| {
        PhysicalPlan::new(
            scan.root().clone(),
            Arc::new(Schema::new(vec![Field::new("v", t, true)])),
            scan.explain().clone(),
            scan.env().clone(),
        )
    };
    let plan = with_result(DataType::Variant.to_arrow());
    let m = to_message(&plan).unwrap();
    assert_eq!(m.features, ["variant_type"]);
    let back = decode(&m.encode_to_vec()).unwrap();
    assert_eq!(back.schema(), plan.schema());
    let list = arrow_schema::DataType::List(Arc::new(Field::new(
        "element",
        DataType::Variant.to_arrow(),
        true,
    )));
    let features = to_message(&with_result(list)).unwrap().features;
    assert!(
        features.contains(&"nested_types".to_owned()),
        "{features:?}"
    );
    assert!(
        features.contains(&"variant_type".to_owned()),
        "{features:?}"
    );
}

#[test]
fn nanosecond_time_needs_its_feature() {
    use krishiv_types::DataType;
    // TIME(7..9) needs `time_precision_nanos`; a reader from before it (which knows `time_type`, p <= 6)
    // refuses the plan by feature, not as a corrupt type.
    let m = message("time_nanos");
    assert!(
        m.features.contains(&"time_precision_nanos".to_owned()),
        "{:?}",
        m.features
    );
    for p in 0..=6 {
        assert_eq!(
            feature_of(Construct::Type(&DataType::Time { precision: p })),
            Some(Feature::TimeType)
        );
    }
    for p in 7..=9 {
        assert_eq!(
            feature_of(Construct::Type(&DataType::Time { precision: p })),
            Some(Feature::TimePrecisionNanos)
        );
    }
    assert_eq!(Feature::TimePrecisionNanos.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::TimePrecisionNanos.legacy_level(), 6);
    use krishiv_types::arrow::SPARK_TYPE_METADATA_KEY;
    let tagged = |tag: &str| {
        arrow_schema::Field::new(
            "t",
            arrow_schema::DataType::Time64(arrow_schema::TimeUnit::Nanosecond),
            true,
        )
        .with_metadata(std::collections::HashMap::from([(
            SPARK_TYPE_METADATA_KEY.to_owned(),
            tag.to_owned(),
        )]))
    };
    for tag in ["time(9)", "array<time(7)>", "struct<a:int,b:time(8)>"] {
        assert_eq!(
            feature_of(Construct::ArrowFieldTime(&tagged(tag))),
            Some(Feature::TimePrecisionNanos),
            "{tag}"
        );
    }
    for tag in ["time(6)", "time(0)", "string", "not a type"] {
        assert_eq!(
            feature_of(Construct::ArrowFieldTime(&tagged(tag))),
            None,
            "{tag}"
        );
    }
    // A user-defined type's field is tagged with the JSON form, which names its SQL type.
    let udt_over = |precision| {
        DataType::Udt(std::sync::Arc::new(krishiv_types::UdtType::jvm(
            DataType::Time { precision },
            "pkg.ClockUDT".to_owned(),
            None,
        )))
    };
    for (t, expected) in [
        (udt_over(9), Some(Feature::TimePrecisionNanos)),
        (
            DataType::Array(krishiv_types::ArrayType::new(udt_over(7), true).into()),
            Some(Feature::TimePrecisionNanos),
        ),
        (udt_over(6), None),
    ] {
        // An array of a UDT tags its element field, which the walk visits on its own.
        let field = match t.to_arrow_field("t", true).data_type() {
            arrow_schema::DataType::List(element) => element.as_ref().clone(),
            _ => t.to_arrow_field("t", true),
        };
        assert!(
            field
                .metadata()
                .get(SPARK_TYPE_METADATA_KEY)
                .is_some_and(|tag| tag.starts_with('{')),
            "{field:?}"
        );
        assert_eq!(
            feature_of(Construct::ArrowFieldTime(&field)),
            expected,
            "{t:?}"
        );
    }
    let bytes = m.encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::TimePrecisionNanos),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["time_precision_nanos".to_owned()]
        }
    );
}

#[test]
fn nanosecond_timestamps_need_their_feature() {
    use krishiv_types::DataType;
    // TIMESTAMP_LTZ(7..9) / TIMESTAMP_NTZ(7..9) need `timestamp_nanos_types`; an older reader
    // refuses the plan by feature, not as a corrupt type.
    let m = message("timestamp_nanos");
    assert!(
        m.features.contains(&"timestamp_nanos_types".to_owned()),
        "{:?}",
        m.features
    );
    for p in 7..=9 {
        for t in [
            DataType::TimestampNanos { precision: p },
            DataType::TimestampNtzNanos { precision: p },
        ] {
            assert_eq!(
                feature_of(Construct::Type(&t)),
                Some(Feature::TimestampNanosTypes),
                "{t:?}"
            );
        }
    }
    for t in [DataType::Timestamp, DataType::TimestampNtz] {
        assert_eq!(feature_of(Construct::Type(&t)), None, "{t:?}");
    }
    for tz in [None, Some("UTC".into())] {
        assert_eq!(
            feature_of(Construct::ArrowType(&arrow_schema::DataType::Timestamp(
                arrow_schema::TimeUnit::Nanosecond,
                tz.clone(),
            ))),
            Some(Feature::TimestampNanosTypes)
        );
        assert_eq!(
            feature_of(Construct::ArrowType(&arrow_schema::DataType::Timestamp(
                arrow_schema::TimeUnit::Microsecond,
                tz,
            ))),
            None
        );
    }
    assert_eq!(Feature::TimestampNanosTypes.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::TimestampNanosTypes.legacy_level(), 6);
    let bytes = m.encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::TimestampNanosTypes),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["timestamp_nanos_types".to_owned()]
        }
    );
}

#[test]
fn time_and_spatial_types_need_their_features() {
    use krishiv_types::{DataType, Srid};
    assert_eq!(message("time_project").features, ["time_type"]);
    assert_eq!(message("geo_scan").features, ["geo_types"]);
    assert_eq!(message("geo_join_residual").features, ["geo_types"]);
    let geography = DataType::Geography { srid: Srid::Any };
    assert_eq!(
        feature_of(Construct::Type(&geography)),
        Some(Feature::GeoTypes)
    );
    assert_eq!(
        feature_of(Construct::Type(&DataType::Time { precision: 6 })),
        Some(Feature::TimeType)
    );
    assert_eq!(feature_of(Construct::Type(&DataType::TimestampNtz)), None);
    for f in [Feature::TimeType, Feature::GeoTypes] {
        assert_eq!(f.kind(), FeatureKind::Semantic);
        assert_eq!(f.legacy_level(), 6);
    }
    // A reader without the feature refuses the plan before reading a node.
    let bytes = message("time_project").encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::TimeType),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["time_type".to_owned()]
        }
    );
    // A header that hides the type is corrupt.
    let mut m = message("geo_scan");
    m.features.clear();
    m.min_reader_version = 2;
    corrupt(
        &m,
        "the feature header does not match the plan's constructs",
    );
}

#[test]
fn a_malformed_nested_type_is_corrupt() {
    let m = message("nested_types");
    let nested = pb::data_type::Kind::Nested as i32;
    let with_type = |edit: &dyn Fn(&mut pb::DataType)| {
        let mut m = m.clone();
        let mut done = false;
        for e in &mut m.exprs {
            if let Some(pb::expr::Kind::Cast(c)) = &mut e.kind
                && let Some(t) = c.to.as_mut().filter(|t| t.kind == nested)
            {
                edit(t);
                done = true;
            }
        }
        assert!(done, "no nested cast in the case");
        m
    };
    for json in ["", "not json", r#""integer""#, &"[".repeat(10_000)] {
        corrupt(
            &with_type(&|t| t.json = json.to_owned()),
            "an invalid nested type",
        );
    }
    // Only the canonical form (the encoder's) decodes.
    corrupt(
        &with_type(&|t| t.json = t.json.replace(':', ": ")),
        "an invalid nested type",
    );
    let deep = format!(
        "{}\"integer\"{}",
        r#"{"type":"array","elementType":"#.repeat(40),
        r#","containsNull":true}"#.repeat(40)
    );
    corrupt(
        &with_type(&|t| t.json = deep.clone()),
        "an invalid nested type",
    );
    corrupt(
        &with_type(&|t| {
            t.kind = pb::data_type::Kind::Integer as i32;
        }),
        "a JSON form on a type that is not nested",
    );
}

#[test]
fn a_type_too_deep_for_readers_does_not_encode() {
    use krishiv_types::{ArrayType, DataType};
    let mut t = DataType::Integer;
    for _ in 0..=DataType::MAX_NESTING_DEPTH {
        t = ArrayType::new(t, true).into();
    }
    let plan = plan_of(PhysNode::Project {
        input: Box::new(PhysNode::OneRow),
        layout: Vec::new(),
        items: vec![krishiv_exec::physical::ProjectItemPlan::Expr {
            name: "x".to_owned(),
            expr: inventory::lit(krishiv_plan::Literal::Null(Some(t))),
        }],
        nullable: None,
        subqueries: Vec::new(),
    });
    assert!(matches!(encode(&plan), Err(CodecError::Unsupported(_))));
}

/// An Arrow type holding an array, a map or a struct.
fn arrow_list() -> arrow_schema::DataType {
    use arrow_schema::{DataType as A, Field};
    A::List(std::sync::Arc::new(Field::new("item", A::Int32, true)))
}

#[test]
fn a_nested_type_only_in_an_arrow_field_needs_the_feature() {
    use arrow_schema::{DataType as A, Field, Fields};
    use krishiv_exec::physical::{AggregatePlan, SubqueryPlan};
    let aggregate = {
        let mut a = inventory::aggregate_exprs().remove(1);
        a.arg_type = arrow_list();
        a
    };
    let struct_type = A::Struct(Fields::from(vec![Field::new("a", A::Int32, true)]));
    let with_schema = |t: A| {
        let plan = plan_of(PhysNode::OneRow);
        krishiv_exec::physical::PhysicalPlan::new(
            plan.root().clone(),
            std::sync::Arc::new(arrow_schema::Schema::new(vec![Field::new("c", t, true)])),
            plan.explain().clone(),
            plan.env().clone(),
        )
    };
    let plans = [
        // A subquery's value type.
        plan_of(PhysNode::Filter {
            input: Box::new(PhysNode::OneRow),
            layout: Vec::new(),
            predicate: inventory::predicate(),
            subqueries: vec![SubqueryPlan {
                data_type: arrow_list(),
                ..inventory::subquery()
            }],
        }),
        // An aggregate's argument type.
        plan_of(PhysNode::Aggregate {
            input: Box::new(PhysNode::OneRow),
            aggregate: AggregatePlan {
                unsorted_map_keys_from: None,
                group_by: Vec::new(),
                distinct: vec![false],
                aggregates: vec![aggregate],
                output: krishiv_exec::aggregate::AggregateOutput::Partial,
                unique_keys: false,
                sorted_key: None,
            },
        }),
        // The plan's output schema.
        with_schema(struct_type),
    ];
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::NestedTypes),
    );
    for plan in plans {
        assert!(plan_features(&plan).contains(&Feature::NestedTypes));
        let bytes = encode(&plan).unwrap();
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["nested_types".to_owned()]
            }
        );
        assert_eq!(decode(&bytes).unwrap(), plan);
    }
}

/// A hash exchange naming a routing function this reader does not know is
/// corrupt: it is never routed by some other function.
#[test]
fn an_unknown_hash_scheme_is_corrupt() {
    let mut m = message("exchange_hash_key_group");
    let mut hashed = 0;
    for n in &mut m.nodes {
        if let Some(pb::node::Kind::Exchange(e)) = &mut n.kind
            && let Some(pb::partitioning::Kind::Hash(h)) =
                e.partitioning.as_mut().and_then(|p| p.kind.as_mut())
        {
            h.scheme = 99;
            hashed += 1;
        }
    }
    assert_eq!(hashed, 1);
    corrupt(&m, "an unknown hash scheme");
}

/// Version 2 of the routing hash is a feature of its own: a reader that knows version 1 only would
/// send the rows of one nested key to another task, so it refuses both kinds of exchange by name.
#[test]
fn a_reader_without_key_group_hash_v2_refuses_a_nested_routing_key() {
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::KeyGroupHashV2),
    );
    for name in ["exchange_hash_key_group_v2", "stream_exchange_nested_key"] {
        let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
        let bytes = encode(&plan).unwrap();
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["key_group_hash_v2".to_owned()]
            },
            "{name}"
        );
        assert_eq!(decode(&bytes).unwrap(), plan, "{name}");
    }
    // Version 1 plans stay readable by it.
    for name in ["exchange_hash_key_group", "stream_exchange"] {
        let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
        let bytes = encode(&plan).unwrap();
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap(),
            plan,
            "{name}"
        );
    }
    assert_eq!(Feature::KeyGroupHashV2.kind(), FeatureKind::Semantic);
}

/// A `Subquery` expression's `IN` values are entered when scanning for UDF
/// calls, so a UDF hiding there still needs the feature.
#[test]
fn subquery_in_values_with_a_udf_need_rust_udf() {
    use krishiv_plan::{Expr, ExprNode, SubqueryKind};
    let udf_expr = match inventory::udf_call() {
        krishiv_exec::physical::PhysNode::Project { items, .. } => match &items[..] {
            [krishiv_exec::physical::ProjectItemPlan::Expr { expr, .. }] => {
                std::sync::Arc::clone(expr)
            }
            _ => panic!("inventory udf_call holds one expression"),
        },
        _ => panic!("inventory udf_call is a project"),
    };
    let subquery = std::sync::Arc::new(Expr::new(ExprNode::Subquery {
        kind: SubqueryKind::In(vec![std::sync::Arc::clone(&udf_expr)]),
        plan: std::sync::Arc::new(krishiv_plan::LogicalPlan::new(
            krishiv_plan::PlanNode::OneRowRelation,
        )),
    }));
    let plan = plan_of(krishiv_exec::physical::PhysNode::Filter {
        input: Box::new(krishiv_exec::physical::PhysNode::OneRow),
        layout: Vec::new(),
        predicate: subquery,
        subqueries: Vec::new(),
    });
    assert!(plan_features(&plan).contains(&Feature::RustUdf));
}

#[test]
fn type_parameters_are_checked_on_decode() {
    use pb::data_type::Kind;
    // `geo_scan`'s first output column is `geometry(any)`.
    let edit = |f: &dyn Fn(&mut pb::DataType)| {
        let mut m = message("geo_scan");
        let Some(pb::node::Kind::Scan(scan)) = m.nodes[0].kind.as_mut() else {
            panic!("not a scan");
        };
        f(scan.output[0].data_type.as_mut().unwrap());
        m
    };
    let srid = |kind: Kind, srid: i32| {
        edit(&move |t: &mut pb::DataType| {
            t.kind = kind as i32;
            t.srid = srid;
        })
    };
    assert!(decode(&srid(Kind::Geometry, 3857).encode_to_vec()).is_ok());
    corrupt(&srid(Kind::Geometry, 9999), "an invalid geometry type");
    corrupt(&srid(Kind::Geography, 3857), "an invalid geography type");
    let time = |precision: u32, scale: u32| {
        let mut m = edit(&move |t: &mut pb::DataType| {
            t.kind = Kind::Time as i32;
            t.srid = 0;
            t.precision = precision;
            t.scale = scale;
        });
        // TIME(7..9) lists `time_precision_nanos`, which implies `time_type`.
        let time_feature = if precision > 6 {
            "time_precision_nanos"
        } else {
            "time_type"
        };
        m.features = vec!["geo_types".to_owned(), time_feature.to_owned()];
        m
    };
    // TIME takes a precision up to 9 (Spark 4.3); 7 decodes, with its feature listed.
    let decoded = decode(&time(7, 0).encode_to_vec()).unwrap();
    let mut stack = vec![decoded.root()];
    let mut scanned = None;
    while let Some(n) = stack.pop() {
        if let PhysNode::Scan(s) = n {
            scanned = Some(s.scan.output[0].data_type.clone());
        }
        stack.extend(n.children());
    }
    assert_eq!(
        scanned,
        Some(krishiv_types::DataType::Time { precision: 7 })
    );
    let mut hidden = time(7, 0);
    hidden.features = vec!["geo_types".to_owned(), "time_type".to_owned()];
    corrupt(
        &hidden,
        "the feature header does not match the plan's constructs",
    );
    corrupt(&time(10, 0), "an invalid time type");
    corrupt(&time(3, 1), "a type parameter on a type that has none");
    let srid_on_int = edit(&|t: &mut pb::DataType| {
        t.kind = Kind::Integer as i32;
        t.srid = 4326;
    });
    corrupt(&srid_on_int, "a type parameter on a type that has none");
}

#[test]
fn interval_types_and_literals_need_their_feature() {
    use krishiv_plan::{Expr, ExprNode, Literal, YearMonthField};
    use krishiv_types::DataType;
    assert_eq!(message("interval_literals").features, ["interval_types"]);
    // A bare literal is baseline: older plans hold them with no feature.
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "interval_literals")
        .unwrap();
    let mut root = plan.root().clone();
    let PhysNode::Project { items, layout, .. } = &mut root else {
        panic!("not a project");
    };
    items.truncate(1);
    layout.truncate(1);
    assert!(to_message(&plan_of(root)).unwrap().features.is_empty());
    assert_eq!(message("interval_scan").features, ["interval_types"]);
    assert!(
        message("interval_array_aggregate")
            .features
            .contains(&"interval_types".to_owned())
    );
    assert_eq!(
        message("interval_nested").features,
        ["interval_types", "nested_types"]
    );
    for t in [
        DataType::DEFAULT_YEAR_MONTH_INTERVAL,
        DataType::DEFAULT_DAY_TIME_INTERVAL,
        DataType::CalendarInterval,
    ] {
        assert_eq!(
            feature_of(Construct::Type(&t)),
            Some(Feature::IntervalTypes)
        );
        let arrow = t.to_arrow();
        // A calendar interval rides the struct carrier, its own feature.
        let want = if t == DataType::CalendarInterval {
            Feature::CalendarStruct
        } else {
            Feature::IntervalTypes
        };
        assert_eq!(feature_of(Construct::ArrowType(&arrow)), Some(want));
    }
    // The bare literal predates the feature (`base/expressions` holds one);
    // as an argument it needs it, since nothing else then names the type.
    let literal = std::sync::Arc::new(Expr::new(ExprNode::Literal(Literal::YearMonthInterval {
        months: 1,
        start: YearMonthField::Month,
        end: YearMonthField::Month,
    })));
    assert_eq!(feature_of(Construct::Expr(&literal)), None);
    let cast = Expr::new(ExprNode::Cast {
        expr: std::sync::Arc::clone(&literal),
        to: DataType::String,
        mode: krishiv_plan::CastMode::Ansi,
    });
    assert_eq!(
        feature_of(Construct::Expr(&cast)),
        Some(Feature::IntervalTypes)
    );
    assert_eq!(Feature::IntervalTypes.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::IntervalTypes.legacy_level(), 6);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::IntervalTypes),
    );
    for case in ["interval_literals", "interval_scan", "interval_nested"] {
        let bytes = message(case).encode_to_vec();
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["interval_types".to_owned()]
            },
            "{case}"
        );
        assert!(decode(&bytes).is_ok(), "{case}");
    }
}

/// The analyzer's internal functions travel by name, and an older reader
/// refuses them through the interval feature.
#[test]
fn internal_interval_functions_travel_by_name_under_their_feature() {
    use krishiv_plan::{Builtin, FunctionId};
    for b in [
        Builtin::DateAddInterval,
        Builtin::MultiplyInterval,
        Builtin::DivideInterval,
        Builtin::CalendarAdd,
        Builtin::CalendarSubtract,
        Builtin::CalendarNegate,
    ] {
        assert!(Builtin::ALL.contains(&b), "{b:?}");
        assert!(b.is_analyzer_internal(), "{b:?}");
        assert_eq!(Builtin::from_name(b.name()), Some(b));
        let id = FunctionId::Builtin(b);
        assert_eq!(
            feature_of(Construct::Function(&id)),
            Some(Feature::IntervalTypes),
            "{b:?}"
        );
    }
}

/// An interval type's fields are external input: a missing field, fields
/// that do not increase and fields on another type are corrupt.
#[test]
fn a_decoded_interval_type_is_checked() {
    use pb::data_type::Kind;
    let edit = |change: &dyn Fn(&mut pb::DataType)| {
        let mut m = message("interval_scan");
        let Some(pb::node::Kind::Scan(scan)) = m.nodes[0].kind.as_mut() else {
            panic!("not a scan");
        };
        change(scan.output[0].data_type.as_mut().unwrap());
        m
    };
    let ym = |start: pb::YearMonthField, end: pb::YearMonthField| {
        edit(&move |t: &mut pb::DataType| {
            t.kind = Kind::YearMonthInterval as i32;
            t.ym_start = start as i32;
            t.ym_end = end as i32;
        })
    };
    assert!(
        decode(&ym(pb::YearMonthField::Year, pb::YearMonthField::Month).encode_to_vec()).is_ok()
    );
    corrupt(
        &ym(pb::YearMonthField::Month, pb::YearMonthField::Year),
        "an invalid interval type",
    );
    let dt = edit(&|t: &mut pb::DataType| {
        t.kind = Kind::DayTimeInterval as i32;
        t.ym_start = 0;
        t.ym_end = 0;
        t.dt_start = pb::DayTimeField::Second as i32;
        t.dt_end = pb::DayTimeField::Hour as i32;
    });
    corrupt(&dt, "an invalid interval type");
    let on_calendar = edit(&|t: &mut pb::DataType| {
        t.kind = Kind::CalendarInterval as i32;
        t.dt_start = pb::DayTimeField::Hour as i32;
    });
    corrupt(&on_calendar, "a type parameter on a type that has none");
    let on_int = edit(&|t: &mut pb::DataType| {
        t.kind = Kind::Integer as i32;
        t.ym_start = pb::YearMonthField::Month as i32;
    });
    corrupt(&on_int, "a type parameter on a type that has none");
    let missing = edit(&|t: &mut pb::DataType| {
        t.kind = Kind::YearMonthInterval as i32;
        t.ym_start = 0;
        t.ym_end = pb::YearMonthField::Month as i32;
    });
    corrupt(&missing, "an unknown interval field");
}

/// A literal's fields are external input too, for both field families.
#[test]
fn a_decoded_interval_literal_is_checked() {
    let edit = |change: &dyn Fn(&mut pb::literal::Kind)| {
        let mut m = message("interval_literals");
        for e in &mut m.exprs {
            if let Some(pb::expr::Kind::Literal(pb::Literal { kind: Some(k) })) = &mut e.kind {
                change(k);
            }
        }
        m
    };
    let year_month = edit(&|k: &mut pb::literal::Kind| {
        if let pb::literal::Kind::YearMonth(v) = k {
            v.start = pb::YearMonthField::Month as i32;
            v.end = pb::YearMonthField::Year as i32;
        }
    });
    corrupt(&year_month, "an invalid interval literal");
    let day_time = edit(&|k: &mut pb::literal::Kind| {
        if let pb::literal::Kind::DayTime(v) = k {
            v.start = pb::DayTimeField::Second as i32;
            v.end = pb::DayTimeField::Hour as i32;
        }
    });
    corrupt(&day_time, "an invalid interval literal");
}

/// A time inside an array is a time plan: the header names `time_type`
/// (beside `nested_types`), so a reader without it refuses the plan as
/// unsupported rather than misreading the nested type as corrupt.
#[test]
fn a_time_inside_a_nested_type_needs_time_type() {
    use krishiv_plan::{Expr, ExprNode, Literal};
    use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};
    let time = DataType::Time { precision: 3 };
    for nested in [
        DataType::Array(ArrayType::new(time.clone(), true).into()),
        DataType::Map(MapType::new(DataType::String, time.clone(), true).into()),
        DataType::Struct(StructType::new([StructField::new("t", time, true)])),
    ] {
        let plan = plan_of(PhysNode::Project {
            input: Box::new(PhysNode::OneRow),
            layout: Vec::new(),
            items: vec![krishiv_exec::physical::ProjectItemPlan::Expr {
                name: "x".to_owned(),
                expr: std::sync::Arc::new(Expr::new(ExprNode::Literal(Literal::Null(Some(
                    nested.clone(),
                ))))),
            }],
            nullable: None,
            subqueries: Vec::new(),
        });
        let features = plan_features(&plan);
        assert!(features.contains(&Feature::TimeType), "{nested:?}");
        let bytes = encode(&plan).unwrap();
        let older = ReaderFeatures::only(
            Feature::ALL
                .iter()
                .copied()
                .filter(|f| *f != Feature::TimeType),
        );
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["time_type".to_owned()]
            },
            "{nested:?}"
        );
        assert_eq!(decode(&bytes).unwrap(), plan);
    }
}

/// A `Range` node of a decoded plan is external input: a zero step (which
/// would divide by zero counting rows) and a zero slice count are corrupt.
#[test]
fn range_nodes_with_a_zero_step_or_zero_slices_are_corrupt() {
    let edit = |f: &dyn Fn(&mut pb::RangeNode)| {
        let mut m = message("range");
        for node in &mut m.nodes {
            if let Some(pb::node::Kind::Range(r)) = node.kind.as_mut() {
                f(r);
            }
        }
        m
    };
    assert!(decode(&edit(&|_| {}).encode_to_vec()).is_ok());
    corrupt(&edit(&|r| r.step = 0), "a range with step 0");
    corrupt(&edit(&|r| r.num_slices = Some(0)), "a range with 0 slices");
}

/// `partial_aggregate` is a partial aggregate below a join, on either side
/// and through other nodes; one above any join stays the older, plain form.
#[test]
fn a_partial_aggregate_is_a_feature_only_below_a_join() {
    use inventory::{join_plan, partial_aggregate};
    use krishiv_exec::JoinType;
    use krishiv_exec::physical::HashJoinPlan;
    use krishiv_plan_codec::features::plan_features;

    let has = |root: PhysNode| plan_features(&plan_of(root)).contains(&Feature::PartialAggregate);
    assert!(!has(partial_aggregate()));
    assert!(!has(PhysNode::HashJoin(join_plan(JoinType::Inner))));
    assert!(has(PhysNode::HashJoin(HashJoinPlan {
        probe: Box::new(partial_aggregate()),
        ..join_plan(JoinType::Inner)
    })));
    assert!(has(PhysNode::HashJoin(HashJoinPlan {
        build: Box::new(PhysNode::Limit {
            input: Box::new(partial_aggregate()),
            offset: 0,
            limit: 1,
        }),
        ..join_plan(JoinType::Inner)
    })));
    // A two-phase aggregate under a join counts too, as released readers
    // expect of the header.
    let mut two_phase = partial_aggregate();
    let PhysNode::Aggregate { input, aggregate } = &mut two_phase else {
        panic!("the inventory's partial aggregate is an aggregate");
    };
    **input = partial_aggregate();
    aggregate.output = krishiv_exec::aggregate::AggregateOutput::Final;
    assert!(has(PhysNode::HashJoin(HashJoinPlan {
        probe: Box::new(two_phase),
        ..join_plan(JoinType::Inner)
    })));
    // In a shared plan too: every tree of the plan counts.
    let shared = plan_of(PhysNode::OneRow)
        .with_shared(vec![krishiv_exec::physical::SharedPlan {
            id: krishiv_exec::physical::SharedId(0),
            plan: PhysNode::HashJoin(HashJoinPlan {
                probe: Box::new(partial_aggregate()),
                ..join_plan(JoinType::Inner)
            }),
            explain: krishiv_exec::planner::ExplainNode::leaf("HashJoin", ""),
            deterministic: true,
            ordered: false,
        }])
        .unwrap();
    assert!(plan_features(&shared).contains(&Feature::PartialAggregate));
}

/// The header covers what a shared plan holds, and a listed plan with no
/// reader still needs the feature.
#[test]
fn a_shared_plans_constructs_are_in_the_header() {
    use krishiv_exec::physical::{SharedId, SharedPlan};
    use krishiv_exec::planner::ExplainNode;
    use krishiv_plan_codec::features::plan_features;

    let (_, windowed) = cases()
        .into_iter()
        .find(|(n, _)| n == "window_ranking")
        .unwrap();
    let plan = plan_of(PhysNode::OneRow)
        .with_shared(vec![SharedPlan {
            id: SharedId(0),
            plan: windowed.root().clone(),
            explain: ExplainNode::leaf("Window", ""),
            deterministic: true,
            ordered: false,
        }])
        .unwrap();
    let features = plan_features(&plan);
    assert!(features.contains(&Feature::Window), "{features:?}");
    assert!(features.contains(&Feature::SharedSubplan), "{features:?}");
    assert_eq!(decode(&encode(&plan).unwrap()).unwrap(), plan);
}

/// A collated string needs `collated_strings` wherever the plan names it:
/// a Spark type, a nested type's JSON, or the tag of an Arrow field at any
/// depth (the carrier, `Utf8View`, alone says `string`).
#[test]
fn collated_strings_need_their_feature_wherever_they_appear() {
    use krishiv_types::arrow::SPARK_TYPE_METADATA_KEY;
    use krishiv_types::{Collation, DataType};
    assert_eq!(message("collated_scan").features, ["collated_strings"]);
    assert_eq!(
        message("collated_nested").features,
        ["collated_strings", "nested_types"]
    );
    assert_eq!(
        message("collated_output").features,
        ["collated_strings", "nested_types"]
    );
    let lcase = inventory::collated("UTF8_LCASE");
    assert_eq!(
        feature_of(Construct::Type(&lcase)),
        Some(Feature::CollatedStrings)
    );
    assert_eq!(feature_of(Construct::Type(&DataType::String)), None);
    let tagged = |tag: &str| {
        arrow_schema::Field::new("s", arrow_schema::DataType::Utf8View, true).with_metadata(
            std::collections::HashMap::from([(SPARK_TYPE_METADATA_KEY.to_owned(), tag.to_owned())]),
        )
    };
    let field = lcase.to_arrow_field("s", true);
    assert_eq!(field, tagged("string collate UTF8_LCASE"));
    assert_eq!(
        feature_of(Construct::ArrowField(&field)),
        Some(Feature::CollatedStrings)
    );
    for plain in [
        DataType::String.to_arrow_field("s", true),
        tagged("string"),
        tagged("not a type"),
    ] {
        assert_eq!(feature_of(Construct::ArrowField(&plain)), None, "{plain:?}");
    }
    assert_eq!(Feature::CollatedStrings.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::CollatedStrings.legacy_level(), 6);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::CollatedStrings),
    );
    for case in ["collated_scan", "collated_nested", "collated_output"] {
        let bytes = message(case).encode_to_vec();
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["collated_strings".to_owned()]
            },
            "{case}"
        );
        let (_, plan) = cases().into_iter().find(|(n, _)| n == case).unwrap();
        assert_eq!(decode(&bytes).unwrap(), plan, "{case}");
    }
    // A header that hides the type is corrupt.
    let mut m = message("collated_scan");
    m.features.clear();
    m.min_reader_version = 2;
    corrupt(
        &m,
        "the feature header does not match the plan's constructs",
    );
    // The INDETERMINATE collation has a feature of its own.
    let indeterminate = DataType::CollatedString(Collation::INDETERMINATE);
    assert_eq!(
        feature_of(Construct::Type(&indeterminate)),
        Some(Feature::IndeterminateCollation)
    );
}

/// The INDETERMINATE collation of a mixed expression's type (`string collate
/// null`, Spark's result type of `elt` or `rpad` over strings of conflicting
/// collations) travels by its name `null`, alone or inside a nested type, under
/// `indeterminate_collation`: a reader without it refuses the plan naming it.
#[test]
fn the_indeterminate_collation_needs_its_feature() {
    use krishiv_exec::physical::ProjectItemPlan;
    use krishiv_plan::Literal;
    use krishiv_types::{Collation, DataType, MapType, StructField, StructType};
    let null = DataType::CollatedString(Collation::INDETERMINATE);
    assert_eq!(
        message("collated_indeterminate_scan").features,
        ["indeterminate_collation"]
    );
    assert_eq!(
        Feature::IndeterminateCollation.kind(),
        FeatureKind::Semantic
    );
    assert_eq!(Feature::IndeterminateCollation.legacy_level(), 6);
    // Nested: a map of them (`str_to_map`) and a struct field's `__COLLATIONS`.
    let nested: Vec<DataType> = vec![
        MapType::new(null.clone(), null.clone(), true).into(),
        StructType::new(vec![StructField::new("s", null, true)]).into(),
    ];
    let mut plans = vec![(
        "collated_indeterminate_scan".to_owned(),
        cases()
            .into_iter()
            .find(|(n, _)| n == "collated_indeterminate_scan")
            .unwrap()
            .1,
    )];
    for t in nested {
        let plan = plan_of(PhysNode::Project {
            input: Box::new(PhysNode::Scan(inventory::file_scan())),
            layout: Vec::new(),
            items: vec![ProjectItemPlan::Expr {
                name: "m".to_owned(),
                expr: inventory::lit(Literal::Null(Some(t.clone()))),
            }],
            nullable: None,
            subqueries: Vec::new(),
        });
        assert_eq!(
            to_message(&plan).unwrap().features,
            ["indeterminate_collation", "nested_types"],
            "{t}"
        );
        plans.push((t.to_string(), plan));
    }
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::IndeterminateCollation),
    );
    for (name, plan) in plans {
        let bytes = encode(&plan).unwrap();
        assert_eq!(decode(&bytes).unwrap(), plan, "{name}");
        assert_eq!(encode(&decode(&bytes).unwrap()).unwrap(), bytes, "{name}");
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["indeterminate_collation".to_owned()]
            },
            "{name}"
        );
    }
    // A header that hides it is corrupt.
    let mut m = message("collated_indeterminate_scan");
    m.features.clear();
    m.min_reader_version = 2;
    corrupt(
        &m,
        "the feature header does not match the plan's constructs",
    );
}

/// An Arrow field tagged with the INDETERMINATE collation (an exchange schema or an aggregate's element
/// field) names `indeterminate_collation`, alone or inside a nested type: the tag is not parseable DDL.
#[test]
fn an_indeterminate_arrow_field_tag_needs_its_feature() {
    use arrow_schema::{DataType as Arrow, Field};
    use krishiv_types::arrow::SPARK_TYPE_METADATA_KEY;
    use krishiv_types::{Collation, DataType};
    for tag in ["string collate null", "array<string collate null>"] {
        let field = Field::new("s", Arrow::Utf8View, true).with_metadata(
            std::collections::HashMap::from([(SPARK_TYPE_METADATA_KEY.to_owned(), tag.to_owned())]),
        );
        assert_eq!(
            feature_of(Construct::ArrowField(&field)),
            Some(Feature::IndeterminateCollation),
            "{tag}"
        );
    }
    // A user-defined type over a struct is tagged with the JSON form, where the INDETERMINATE
    // collation is `spark.null` in the struct field's `__COLLATIONS`, not `collate null`.
    let udt = DataType::Udt(std::sync::Arc::new(krishiv_types::UdtType::jvm(
        DataType::Struct(krishiv_types::StructType::new(vec![
            krishiv_types::StructField::new(
                "s",
                DataType::CollatedString(Collation::INDETERMINATE),
                true,
            ),
        ])),
        "pkg.PairUDT".to_owned(),
        None,
    )));
    let tag = udt.json();
    assert!(
        tag.contains("spark.null") && !tag.contains("collate null"),
        "{tag}"
    );
    let field = Field::new("u", Arrow::Utf8View, true).with_metadata(
        std::collections::HashMap::from([(SPARK_TYPE_METADATA_KEY.to_owned(), tag)]),
    );
    assert_eq!(
        feature_of(Construct::ArrowField(&field)),
        Some(Feature::IndeterminateCollation)
    );
}

/// `max` and `min` of a collated string (`MaxByKeyFirst`, `MinByKeyFirst`)
/// have their own aggregate functions on the wire, under `collated_min_max`.
#[test]
fn collated_min_max_needs_its_feature() {
    use krishiv_exec::aggregate::AggregateFunction;
    assert_eq!(
        message("collated_min_max").features,
        ["collated_min_max", "nested_types"]
    );
    for f in [
        AggregateFunction::MaxByKeyFirst,
        AggregateFunction::MinByKeyFirst,
    ] {
        assert_eq!(
            feature_of(Construct::AggregateFunction(&f)),
            Some(Feature::CollatedMinMax)
        );
    }
    assert_eq!(Feature::CollatedMinMax.kind(), FeatureKind::Semantic);
    assert_eq!(Feature::CollatedMinMax.legacy_level(), 6);
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "collated_min_max")
        .unwrap();
    let bytes = encode(&plan).unwrap();
    assert_eq!(decode(&bytes).unwrap(), plan);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::CollatedMinMax),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["collated_min_max".to_owned()]
        }
    );
    // Like `max_by`, they take no `ignore_nulls`.
    let mut m = message("collated_min_max");
    let last = m.nodes.len() - 1;
    let Some(pb::node::Kind::Aggregate(a)) = m.nodes[last].kind.as_mut() else {
        panic!("not an aggregate")
    };
    a.aggregates[0].ignore_nulls = true;
    corrupt(&m, "`ignore_nulls` on a function without it");
}

#[test]
fn a_decoded_collation_is_checked() {
    use pb::data_type::Kind;
    // `collated_scan`'s first output column is `string collate UTF8_LCASE`.
    let edit = |change: &dyn Fn(&mut pb::DataType)| {
        let mut m = message("collated_scan");
        let Some(pb::node::Kind::Scan(scan)) = m.nodes[0].kind.as_mut() else {
            panic!("not a scan");
        };
        change(scan.output[0].data_type.as_mut().unwrap());
        m
    };
    let named =
        |name: &'static str| edit(&move |t: &mut pb::DataType| t.collation = name.to_owned());
    assert_eq!(
        message("collated_scan").nodes[0].kind,
        named("UTF8_LCASE").nodes[0].kind
    );
    assert!(decode(&named("UNICODE_CI").encode_to_vec()).is_ok());
    // Only the canonical name the encoder writes: the bytes re-encode the
    // same.
    for name in [
        "utf8_lcase",
        "SYSTEM.BUILTIN.UTF8_LCASE",
        "UNICODE_CS",
        "UTF8_BINARY",
        "",
        "NOPE",
    ] {
        corrupt(&named(name), "an invalid collation");
    }
    // `null` is the INDETERMINATE collation, which needs its own feature.
    corrupt(
        &named("null"),
        "the feature header does not match the plan's constructs",
    );
    let on_string = edit(&|t: &mut pb::DataType| t.kind = Kind::String as i32);
    corrupt(
        &on_string,
        "a collation on a type that is not a collated string",
    );
}

/// A plan calling a Python UDF lists `python_udf` (a semantic feature: no
/// plan without the node computes the same rows), and a reader without it
/// refuses the plan naming the feature.
#[test]
fn a_python_udf_needs_its_feature() {
    assert_eq!(message("python_udf").features, ["python_udf"]);
    assert_eq!(Feature::PythonUdf.kind(), FeatureKind::Semantic);
    let bytes = message("python_udf").encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::PythonUdf),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["python_udf".to_owned()]
        }
    );
}

/// A plan calling a WebAssembly UDF lists `wasm_udf` beside `python_udf` (the
/// node that evaluates the call); a reader without it refuses the plan naming
/// the feature, and a digest that is not 32 bytes is corrupt.
#[test]
fn a_wasm_udf_needs_its_feature() {
    assert_eq!(message("wasm_udf").features, ["python_udf", "wasm_udf"]);
    assert_eq!(Feature::WasmUdf.kind(), FeatureKind::Semantic);
    let bytes = message("wasm_udf").encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::WasmUdf),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["wasm_udf".to_owned()]
        }
    );
    let mut m = message("wasm_udf");
    let mut cut = 0;
    for e in &mut m.exprs {
        if let Some(pb::expr::Kind::Function(f)) = &mut e.kind
            && let Some(pb::function::Id::WasmUdf(u)) = &mut f.id
        {
            u.digest.truncate(31);
            cut += 1;
        }
    }
    assert!(cut > 0, "no WebAssembly UDF in the case");
    corrupt(&m, "a WebAssembly UDF digest that is not 32 bytes");
}

/// A Python UDF call with arguments passed by name also lists
/// `python_udf_named_args`: a reader without it refuses the plan, which it
/// would run with the arguments in the wrong places.
#[test]
fn named_arguments_of_a_python_udf_need_their_feature() {
    let message = message("python_udf_named_args");
    assert_eq!(message.features, ["python_udf", "python_udf_named_args"]);
    assert_eq!(Feature::PythonUdfNamedArgs.kind(), FeatureKind::Semantic);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::PythonUdfNamedArgs),
    );
    assert_eq!(
        decode_with(&message.encode_to_vec(), &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["python_udf_named_args".to_owned()]
        }
    );
}

/// A plan observing metrics lists `observe`; a reader without it refuses
/// the plan naming the feature.
#[test]
fn an_observation_needs_its_feature() {
    assert_eq!(message("observe").features, ["observe"]);
    assert_eq!(Feature::Observe.kind(), FeatureKind::Semantic);
    let bytes = message("observe").encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::Observe),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["observe".to_owned()]
        }
    );
}

/// A vector carrier (design P3-T075) needs its own feature, and a reader without it refuses the plan naming it.
#[test]
fn a_vector_carrier_needs_its_feature() {
    use std::sync::Arc;
    let vector = arrow_schema::DataType::FixedSizeList(
        Arc::new(arrow_schema::Field::new(
            "item",
            arrow_schema::DataType::Float32,
            true,
        )),
        768,
    );
    assert_eq!(
        feature_of(Construct::ArrowType(&vector)),
        Some(Feature::FixedSizeListCarrier)
    );
    assert_eq!(
        message("vector_carrier_aggregate").features,
        ["fixed_size_list_carrier"]
    );
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "vector_carrier_aggregate")
        .unwrap();
    let bytes = encode(&plan).unwrap();
    let reader = ReaderFeatures::only([Feature::NestedTypes]);
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["fixed_size_list_carrier".to_owned()]
        }
    );
}

/// The Python UDF relation nodes, the Python UDTF generator and every eval
/// type past the scalar ones list `python_udf_relations` (semantic: no plan
/// without them computes the same rows); a reader without it refuses each
/// plan naming it, and a scalar-only plan does not list it.
#[test]
fn the_python_udf_relation_kinds_need_their_feature() {
    assert_eq!(Feature::PythonUdfRelations.kind(), FeatureKind::Semantic);
    // The declared `ARRAY<STRING>` result is a nested type.
    for name in ["python_map", "python_group_map", "python_cogroup_map"] {
        assert_eq!(
            message(name).features,
            ["nested_types", "python_udf_relations"],
            "{name}"
        );
    }
    assert_eq!(
        message("python_udtf_generate").features,
        ["generate", "python_udf", "python_udf_relations"]
    );
    for name in ["python_aggregate", "python_eval_types"] {
        assert_eq!(
            message(name).features,
            ["python_udf", "python_udf_relations"],
            "{name}"
        );
    }
    assert_eq!(message("python_udf").features, ["python_udf"]);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::PythonUdfRelations),
    );
    for name in [
        "python_map",
        "python_group_map",
        "python_cogroup_map",
        "python_aggregate",
        "python_udtf_generate",
        "python_eval_types",
    ] {
        let bytes = message(name).encode_to_vec();
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["python_udf_relations".to_owned()]
            },
            "{name}"
        );
    }
}

/// A Python window aggregate lists `python_udf_windows` (semantic: an older
/// reader would run the node as a grouped aggregate, one row per partition),
/// and a reader without it refuses the plan; the grouped form does not list
/// it.
#[test]
fn a_python_window_aggregate_needs_its_feature() {
    assert_eq!(Feature::PythonUdfWindows.kind(), FeatureKind::Semantic);
    assert_eq!(
        message("python_window").features,
        ["python_udf", "python_udf_relations", "python_udf_windows"]
    );
    assert!(
        !message("python_aggregate")
            .features
            .contains(&"python_udf_windows".to_owned())
    );
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::PythonUdfWindows),
    );
    let bytes = message("python_window").encode_to_vec();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["python_udf_windows".to_owned()]
        }
    );
}

/// A `TABLESAMPLE` plan lists `sample` (a semantic feature: no plan without
/// the node keeps the same rows), and a reader without it refuses the plan
/// naming the feature.
#[test]
fn a_sample_needs_its_feature() {
    assert_eq!(message("sample").features, ["sample"]);
    assert_eq!(Feature::Sample.kind(), FeatureKind::Semantic);
    let bytes = message("sample").encode_to_vec();
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::Sample),
    );
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["sample".to_owned()]
        }
    );
}

/// A `Dataset.tail` plan lists `tail` (a semantic feature: no other node keeps
/// the last rows), and a reader without it refuses the plan naming it.
#[test]
fn a_tail_needs_its_feature() {
    assert_eq!(message("tail").features, ["tail"]);
    assert_eq!(Feature::Tail.kind(), FeatureKind::Semantic);
    let bytes = message("tail").encode_to_vec();
    let older = ReaderFeatures::only(Feature::ALL.iter().copied().filter(|f| *f != Feature::Tail));
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["tail".to_owned()]
        }
    );
}

// ---- a streaming query's source (stream_source) --------------------------

/// A streaming source lists `stream_source` (semantic: a batch scan of the same source reads other rows), and a
/// reader without it refuses the plan naming it.
#[test]
fn a_streaming_source_needs_stream_source() {
    assert_eq!(Feature::StreamSource.kind(), FeatureKind::Semantic);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::StreamSource),
    );
    for name in ["stream_source_format", "stream_source_table"] {
        let m = message(name);
        assert!(
            m.features.iter().any(|f| f == "stream_source"),
            "{name}: {:?}",
            m.features
        );
        assert_eq!(
            decode_with(&m.encode_to_vec(), &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["stream_source".to_owned()]
            },
            "{name}"
        );
    }
}

// ---- incremental stream nodes (ivm_v1) ------------------------------------

const IVM_CASES: [&str; 6] = [
    "ivm_delta_scan",
    "ivm_delta_scan_whole_table",
    "ivm_delta_join",
    "ivm_inc_aggregate",
    "ivm_recompute_groups",
    "ivm_distinct",
];

/// Every stream node lists `ivm_v1` (semantic: a batch plan cannot stand in for a change feed or a stateful
/// operator), and a reader without it refuses the plan naming it.
#[test]
fn the_stream_nodes_need_ivm_v1() {
    assert_eq!(Feature::IvmV1.kind(), FeatureKind::Semantic);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::IvmV1),
    );
    for name in IVM_CASES {
        let m = message(name);
        assert!(
            m.features.iter().any(|f| f == "ivm_v1"),
            "{name}: {:?}",
            m.features
        );
        assert_eq!(
            decode_with(&m.encode_to_vec(), &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["ivm_v1".to_owned()]
            },
            "{name}"
        );
    }
}

/// The node of `name`'s plan (the root under the inventory's wrapping, if any) in wire form.
fn ivm_node(m: &mut pb::PhysicalPlan) -> &mut pb::node::Kind {
    m.nodes
        .iter_mut()
        .rev()
        .filter_map(|n| n.kind.as_mut())
        .find(|k| {
            matches!(
                k,
                pb::node::Kind::StreamDeltaScan(_)
                    | pb::node::Kind::StreamDeltaJoin(_)
                    | pb::node::Kind::StreamMatchJoin(_)
                    | pb::node::Kind::StreamAsOfJoin(_)
                    | pb::node::Kind::StreamDeltaLoop(_)
                    | pb::node::Kind::StreamSymmetricJoin(_)
                    | pb::node::Kind::StreamDedup(_)
                    | pb::node::Kind::StreamLimit(_)
                    | pb::node::Kind::StreamWatermark(_)
                    | pb::node::Kind::StreamTopN(_)
                    | pb::node::Kind::StreamWindow(_)
                    | pb::node::Kind::StreamIncAggregate(_)
                    | pb::node::Kind::StreamDistinct(_)
                    | pb::node::Kind::StreamRecomputeGroups(_)
            )
        })
        .unwrap()
}

fn corrupted(name: &str, change: impl FnOnce(&mut pb::node::Kind)) -> CodecError {
    let mut m = message(name);
    change(ivm_node(&mut m));
    decode(&m.encode_to_vec()).unwrap_err()
}

/// A decoder refuses malformed stream nodes written by hand (the encoder writes none of them):
/// operator id 0, a delta join of one input or of key lists that differ in length, a change feed without a scan,
/// a stream aggregate with a batch-only setting (partial output, unique keys, a sorted-runs key).
#[test]
fn malformed_stream_nodes_are_refused() {
    use pb::node::Kind;
    // The exact message, so the guard that fired is pinned.
    let corrupt = |e: CodecError, expected: &str| {
        assert_eq!(e, CodecError::Corrupt(expected.to_owned()));
    };
    corrupt(
        corrupted("ivm_distinct", |k| {
            if let Kind::StreamDistinct(d) = k {
                d.operator_id = 0;
            }
        }),
        "a stream operator with id 0",
    );
    corrupt(
        corrupted("ivm_inc_aggregate", |k| {
            if let Kind::StreamIncAggregate(a) = k {
                a.operator_id = 0;
            }
        }),
        "a stream operator with id 0",
    );
    corrupt(
        corrupted("ivm_recompute_groups", |k| {
            if let Kind::StreamRecomputeGroups(a) = k {
                a.aggregate = None;
            }
        }),
        "a stream aggregate's aggregate is missing",
    );
    corrupt(
        corrupted("ivm_delta_join", |k| {
            if let Kind::StreamDeltaJoin(j) = k {
                j.operator_id = 0;
            }
        }),
        "a stream operator with id 0",
    );
    corrupt(
        corrupted("ivm_delta_join", |k| {
            if let Kind::StreamDeltaJoin(j) = k {
                j.inputs.truncate(1);
            }
        }),
        "a delta join of fewer than two inputs",
    );
    corrupt(
        corrupted("ivm_delta_join", |k| {
            if let Kind::StreamDeltaJoin(j) = k {
                j.inputs[1].keys.pop();
            }
        }),
        "a delta join whose key lists differ in length",
    );
    corrupt(
        corrupted("ivm_match_join", |k| {
            if let Kind::StreamMatchJoin(j) = k {
                j.operator_id = 0;
            }
        }),
        "a stream operator with id 0",
    );
    corrupt(
        corrupted("ivm_match_join", |k| {
            if let Kind::StreamMatchJoin(j) = k {
                j.inputs.truncate(1);
            }
        }),
        "a match join of other than two inputs",
    );
    corrupt(
        corrupted("ivm_match_join", |k| {
            if let Kind::StreamMatchJoin(j) = k {
                j.inputs[1].keys.pop();
            }
        }),
        "a match join whose key lists differ in length",
    );
    corrupt(
        corrupted("ivm_match_join", |k| {
            if let Kind::StreamMatchJoin(j) = k {
                j.join_type = pb::JoinType::Inner as i32;
            }
        }),
        "a match join of a type that keeps no match count",
    );
    corrupt(
        corrupted("ivm_delta_scan", |k| {
            if let Kind::StreamDeltaScan(s) = k {
                s.scan = None;
            }
        }),
        "a change feed's scan is missing",
    );
    // The columns 0 and 2 are the grouping keys.
    let no_key = "a stream aggregate whose event time is no grouping key";
    corrupt(
        corrupted("stream_aggregate_time", |k| {
            if let Kind::StreamIncAggregate(a) = k {
                a.time.as_mut().unwrap().column = 1;
            }
        }),
        no_key,
    );
    let mut plan = inventory::stream_aggregate(krishiv_exec::physical::OperatorId(2));
    plan.time = Some(krishiv_exec::physical::StreamDedupTime {
        column: 1,
        window: false,
    });
    assert_eq!(
        encode(&plan_of(PhysNode::StreamIncAggregate(plan))).unwrap_err(),
        CodecError::Unsupported(no_key.to_owned())
    );
    for case in ["ivm_inc_aggregate", "ivm_recompute_groups"] {
        let setting = |change: fn(&mut pb::AggregateNode), what: &str| {
            corrupt(
                corrupted(case, |k| {
                    if let Kind::StreamIncAggregate(a) | Kind::StreamRecomputeGroups(a) = k {
                        change(a.aggregate.as_mut().unwrap());
                    }
                }),
                what,
            );
        };
        setting(
            |a| a.output = pb::AggregateOutput::Partial as i32,
            "a stream aggregate with partial output",
        );
        setting(
            |a| a.unique_keys = true,
            "a stream aggregate with unique keys",
        );
        // The fixture groups by two keys, so a sorted-runs key alone is refused by the batch aggregate's
        // own guard first; with its one key, by the stream guard.
        setting(
            |a| a.sorted_key = Some(0),
            "a sorted-runs key that is not the aggregate's one key",
        );
        setting(
            |a| {
                a.group_by.truncate(1);
                a.sorted_key = Some(a.group_by[0]);
            },
            "a stream aggregate with a sorted-runs key",
        );
    }
}

/// A change to one setting of a stream aggregate's batch aggregate.
type SettingChange = fn(&mut krishiv_exec::physical::AggregatePlan);

/// An encoder refuses a stream aggregate with a batch-only setting, as the decoder does.
#[test]
fn a_stream_aggregate_has_no_batch_only_setting() {
    use krishiv_exec::aggregate::AggregateOutput;
    for case in ["ivm_inc_aggregate", "ivm_recompute_groups"] {
        let plan = decode(&message(case).encode_to_vec()).unwrap();
        let changes: [(SettingChange, &str); 3] = [
            (
                |a| a.output = AggregateOutput::Partial,
                "a stream aggregate with partial output",
            ),
            (
                |a| a.unique_keys = true,
                "a stream aggregate with unique keys",
            ),
            (
                |a| a.sorted_key = Some(0),
                "a stream aggregate with a sorted-runs key",
            ),
        ];
        for (change, what) in changes {
            let mut root = plan.root().clone();
            match &mut root {
                PhysNode::StreamIncAggregate(a) | PhysNode::StreamRecomputeGroups(a) => {
                    change(&mut a.aggregate);
                }
                other => panic!("{case}: {other:?}"),
            }
            assert_eq!(
                encode(&plan_of(root)).unwrap_err(),
                CodecError::Unsupported(what.to_owned()),
                "{case}"
            );
        }
    }
}

/// An equal start and end is an empty feed, not a corrupt one.
#[test]
fn a_change_feed_may_be_empty() {
    let mut m = message("ivm_delta_scan");
    if let pb::node::Kind::StreamDeltaScan(s) = ivm_node(&mut m) {
        s.from_version = s.to_version;
    }
    let plan = decode(&m.encode_to_vec()).unwrap();
    assert!(matches!(
        plan.root(),
        PhysNode::StreamDeltaScan(s) if s.from == s.to
    ));
}

/// Versions are not ordered on the wire: an Iceberg snapshot id is not ordered, so a feed from a later snapshot
/// with a smaller id round-trips (the change reader, not the codec, knows the source's version order).
#[test]
fn a_change_feed_keeps_unordered_versions() {
    let mut m = message("ivm_delta_scan");
    if let pb::node::Kind::StreamDeltaScan(s) = ivm_node(&mut m) {
        s.from_version = Some(8_924_773_182_163_421_000);
        s.to_version = Some(3_051_729_675_574_597_004);
    }
    let bytes = m.encode_to_vec();
    let plan = decode(&bytes).unwrap();
    assert!(matches!(
        plan.root(),
        PhysNode::StreamDeltaScan(s)
            if s.from.map(|v| v.0) == Some(8_924_773_182_163_421_000)
                && s.to.map(|v| v.0) == Some(3_051_729_675_574_597_004)
    ));
    assert_eq!(encode(&plan).unwrap(), bytes);
}

/// The encoder refuses the stream nodes its decoder calls corrupt: operator id 0, a delta join of fewer than two
/// inputs or of key lists of another length than `null_safe`.
#[test]
fn malformed_stream_nodes_are_refused_at_encode() {
    let refused = |j: krishiv_exec::physical::StreamDeltaJoinPlan, expected: &str| {
        let e = encode(&plan_of(PhysNode::StreamDeltaJoin(j))).unwrap_err();
        assert_eq!(e, CodecError::Unsupported(expected.to_owned()));
    };
    let mut one = inventory::delta_join();
    one.inputs.truncate(1);
    refused(one, "a delta join of fewer than two inputs");
    let mut short = inventory::delta_join();
    short.inputs[1].keys.pop();
    refused(short, "a delta join whose key lists differ in length");
    let mut zero = inventory::delta_join();
    zero.operator_id = krishiv_exec::physical::OperatorId(0);
    refused(zero, "a stream operator with id 0 (the serving-index slot)");
    encode(&plan_of(PhysNode::StreamDeltaJoin(inventory::delta_join()))).unwrap();
    // A join without an equality has no key, and that is not malformed.
    let mut keyless = inventory::delta_join();
    keyless.inputs.iter_mut().for_each(|i| i.keys.clear());
    keyless.null_safe.clear();
    let plan = plan_of(PhysNode::StreamDeltaJoin(keyless));
    assert_eq!(decode(&encode(&plan).unwrap()).unwrap(), plan);
}

/// An as-of join survives the codec under `ivm_asof_join_v1`, with a key or without one, in both directions; the encoder
/// refuses what the decoder calls corrupt.
#[test]
fn as_of_joins_of_change_streams_survive_the_codec_or_are_refused() {
    use pb::node::Kind;
    let corrupt = |e: CodecError, expected: &str| {
        assert_eq!(e, CodecError::Corrupt(expected.to_owned()));
    };
    assert_eq!(Feature::IvmAsofJoinV1.kind(), FeatureKind::Semantic);
    let mut keyless = inventory::as_of_join();
    for side in &mut keyless.inputs {
        side.keys.clear();
    }
    (keyless.ties, keyless.residual) = (Vec::new(), None);
    (keyless.forward, keyless.allow_exact, keyless.left_outer) = (true, false, false);
    for join in [inventory::as_of_join(), keyless] {
        let plan = plan_of(PhysNode::StreamAsOfJoin(join));
        assert_eq!(decode(&encode(&plan).unwrap()).unwrap(), plan);
    }

    let refused = |change: fn(&mut krishiv_exec::physical::StreamAsOfJoinPlan), expected: &str| {
        let mut join = inventory::as_of_join();
        change(&mut join);
        let e = encode(&plan_of(PhysNode::StreamAsOfJoin(join))).unwrap_err();
        assert!(e.to_string().contains(expected), "{e}");
    };
    refused(
        |j| j.inputs.truncate(1),
        "a stream as-of join of other than two inputs",
    );
    refused(
        |j| j.inputs[1].keys.truncate(1),
        "a stream as-of join whose key lists differ in length",
    );
    corrupt(
        corrupted("ivm_as_of_join", |k| {
            if let Kind::StreamAsOfJoin(j) = k {
                j.inputs[1].keys.pop();
            }
        }),
        "a stream as-of join whose key lists differ in length",
    );
    corrupt(
        corrupted("ivm_as_of_join", |k| {
            if let Kind::StreamAsOfJoin(j) = k {
                j.operator_id = 0;
            }
        }),
        "a stream operator with id 0",
    );
}

/// A recursive CTE of change streams survives the codec under `ivm_loop_v1`; the encoder refuses what the decoder
/// calls corrupt.
#[test]
fn recursions_over_change_streams_survive_the_codec_or_are_refused() {
    use krishiv_exec::physical::StreamDeltaLoopPlan;
    use pb::node::Kind;
    let corrupt = |e: CodecError, expected: &str| {
        assert_eq!(e, CodecError::Corrupt(expected.to_owned()));
    };
    assert_eq!(Feature::IvmLoopV1.kind(), FeatureKind::Semantic);
    let plan = plan_of(PhysNode::StreamDeltaLoop(inventory::delta_loop()));
    assert_eq!(decode(&encode(&plan).unwrap()).unwrap(), plan);

    let refused = |change: fn(&mut StreamDeltaLoopPlan), expected: &str| {
        let mut recursion = inventory::delta_loop();
        change(&mut recursion);
        let e = encode(&plan_of(PhysNode::StreamDeltaLoop(recursion))).unwrap_err();
        assert!(e.to_string().contains(expected), "{e}");
    };
    refused(
        |l| l.inputs.clear(),
        "a stream delta loop without an anchor",
    );
    refused(
        |l| l.nullable.truncate(1),
        "a stream delta loop whose column lists differ in length",
    );
    refused(
        |l| l.limits.pushed_limit = Some(1),
        "a stream delta loop with a limit on its rows",
    );
    let changed = |change: fn(&mut pb::StreamDeltaLoopNode), expected: &str| {
        corrupt(
            corrupted("ivm_delta_loop", |k| {
                if let Kind::StreamDeltaLoop(l) = k {
                    change(l);
                }
            }),
            expected,
        );
    };
    changed(
        |l| {
            l.nullable.pop();
        },
        "a stream delta loop whose column lists differ in length",
    );
    changed(
        |l| l.limits = None,
        "a stream delta loop's limits is missing",
    );
    changed(|l| l.operator_id = 0, "a stream operator with id 0");
}

/// A match join of every join type that keeps match counts survives the codec under `ivm_match_join_v1`; the encoder
/// refuses what the decoder calls corrupt.
#[test]
fn match_joins_survive_the_codec_or_are_refused() {
    use krishiv_exec::JoinType;
    assert_eq!(Feature::IvmMatchJoinV1.kind(), FeatureKind::Semantic);
    for t in [
        JoinType::LeftOuter,
        JoinType::RightOuter,
        JoinType::FullOuter,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::Existence,
    ] {
        let plan = plan_of(PhysNode::StreamMatchJoin(inventory::match_join(t)));
        let bytes = encode(&plan).unwrap();
        assert_eq!(encode(&decode(&bytes).unwrap()).unwrap(), bytes, "{t:?}");
    }
    let refused = |j: krishiv_exec::physical::StreamMatchJoinPlan, expected: &str| {
        let e = encode(&plan_of(PhysNode::StreamMatchJoin(j))).unwrap_err();
        assert_eq!(e, CodecError::Unsupported(expected.to_owned()));
    };
    for t in [
        JoinType::Inner,
        JoinType::NullAwareAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
    ] {
        refused(
            inventory::match_join(t),
            "a match join of a type that keeps no match count",
        );
    }
    let mut one = inventory::match_join(JoinType::LeftOuter);
    one.inputs.truncate(1);
    refused(one, "a match join of other than two inputs");
    let mut short = inventory::match_join(JoinType::LeftOuter);
    short.inputs[1].keys.pop();
    refused(short, "a match join whose key lists differ in length");
}

/// Every join type a stream join has survives the codec.
#[test]
fn stream_join_types_round_trip() {
    use krishiv_exec::physical::StreamJoinType;
    for join_type in [
        StreamJoinType::Inner,
        StreamJoinType::LeftOuter,
        StreamJoinType::RightOuter,
        StreamJoinType::FullOuter,
        StreamJoinType::LeftSemi,
    ] {
        let plan = plan_of(PhysNode::StreamSymmetricJoin(Box::new(
            inventory::stream_join_unbounded(join_type),
        )));
        assert_eq!(decode(&encode(&plan).unwrap()).unwrap(), plan);
    }
}

/// A stream join no operator can run is refused both ways, by the same rule: no key, a bound that names a key it does
/// not have, a bound by an event time a side lacks. The wire can also leave parts out, which the plan cannot.
#[test]
fn malformed_stream_joins_are_refused() {
    use krishiv_exec::physical::{StreamJoinBound, StreamSymmetricJoinPlan};
    use pb::stream_symmetric_join_node::Bound;
    type Wire = pb::StreamSymmetricJoinNode;
    let wire = |name: &str, change: fn(&mut Wire), expected: &str| {
        let e = corrupted(name, |k| match k {
            pb::node::Kind::StreamSymmetricJoin(j) => change(j),
            other => panic!("not a stream join: {other:?}"),
        });
        assert_eq!(e, CodecError::Corrupt(expected.to_owned()));
    };
    let plan = |mut j: StreamSymmetricJoinPlan,
                change: fn(&mut StreamSymmetricJoinPlan),
                expected: &str| {
        change(&mut j);
        let e = encode(&plan_of(PhysNode::StreamSymmetricJoin(Box::new(j)))).unwrap_err();
        assert_eq!(e, CodecError::Unsupported(expected.to_owned()));
    };

    let no_key = "a stream join without a key";
    wire("stream_join_time", |j| j.keys.clear(), no_key);
    wire("stream_join_window", |j| j.keys.clear(), no_key);
    plan(inventory::stream_join(), |j| j.keys.clear(), no_key);

    let missing_key = "a stream join bounded by a key it does not have";
    wire(
        "stream_join_window",
        |j| j.bound = Some(Bound::Key(2)),
        missing_key,
    );
    plan(
        inventory::stream_join_window(),
        |j| j.bound = StreamJoinBound::Key(2),
        missing_key,
    );

    let no_time = "a stream join bounded by an event time a side does not have";
    wire(
        "stream_join_time",
        |j| j.left.as_mut().unwrap().time = None,
        no_time,
    );
    wire(
        "stream_join_window",
        |j| j.right.as_mut().unwrap().time = None,
        no_time,
    );
    plan(inventory::stream_join(), |j| j.right.time = None, no_time);
    plan(
        inventory::stream_join_window(),
        |j| j.left.time = None,
        no_time,
    );

    wire(
        "stream_join_time",
        |j| j.operator_id = 0,
        "a stream operator with id 0",
    );
    wire(
        "stream_join_time",
        |j| j.join_type = 0,
        "an unknown stream join type",
    );
    wire(
        "stream_join_time",
        |j| j.join_type = 99,
        "an unknown stream join type",
    );
    wire(
        "stream_join_time",
        |j| j.keys[0].left = None,
        "a stream join key without a column",
    );
    wire(
        "stream_join_time",
        |j| {
            if let Some(Bound::Time(t)) = &mut j.bound {
                t.right = None;
            }
        },
        "a stream join's time bound without a side",
    );
}

/// A stream deduplication no operator can run is refused both ways, by the same rule: no key, or within the watermark
/// without an event time or with a negative delay.
#[test]
fn malformed_stream_dedups_are_refused() {
    use krishiv_exec::physical::{StreamDedupKind, StreamDedupPlan};
    type Wire = pb::StreamDedupNode;
    let wire = |name: &str, change: fn(&mut Wire), expected: &str| {
        let e = corrupted(name, |k| match k {
            pb::node::Kind::StreamDedup(d) => change(d),
            other => panic!("not a stream deduplication: {other:?}"),
        });
        assert_eq!(e, CodecError::Corrupt(expected.to_owned()));
    };
    let plan = |change: fn(&mut StreamDedupPlan), expected: &str| {
        let mut d = inventory::stream_dedup_within();
        change(&mut d);
        let e = encode(&plan_of(PhysNode::StreamDedup(d))).unwrap_err();
        assert_eq!(e, CodecError::Unsupported(expected.to_owned()));
    };

    let no_key = "a stream deduplication without a key";
    wire("stream_dedup_window", |d| d.keys.clear(), no_key);
    wire("stream_dedup_within", |d| d.keys.clear(), no_key);
    plan(|d| d.keys.clear(), no_key);

    let no_time = "a deduplication within the watermark without an event time";
    wire("stream_dedup_within", |d| d.time = None, no_time);
    plan(|d| d.time = None, no_time);

    let negative = "a deduplication within the watermark with a negative delay";
    wire(
        "stream_dedup_within",
        |d| d.within_watermark_us = Some(-1),
        negative,
    );
    plan(
        |d| d.kind = StreamDedupKind::WithinWatermark { delay_us: -1 },
        negative,
    );

    wire(
        "stream_dedup_window",
        |d| d.operator_id = 0,
        "a stream operator with id 0",
    );
}

/// A stream top-N no operator can run is refused both ways, by the same rule, and a stream limit needs an operator id.
#[test]
fn malformed_stream_limits_and_top_ns_are_refused() {
    use krishiv_exec::physical::{StreamTopNOutput, StreamTopNPlan};
    type Wire = pb::StreamTopNNode;
    let wire = |name: &str, change: fn(&mut Wire), expected: &str| {
        let e = corrupted(name, |k| match k {
            pb::node::Kind::StreamTopN(t) => change(t),
            other => panic!("not a stream top-N: {other:?}"),
        });
        assert_eq!(e, CodecError::Corrupt(expected.to_owned()));
    };
    let plan = |change: fn(&mut StreamTopNPlan), expected: &str| {
        let mut t = inventory::stream_topn();
        change(&mut t);
        let e = encode(&plan_of(PhysNode::StreamTopN(t))).unwrap_err();
        assert_eq!(e, CodecError::Unsupported(expected.to_owned()));
    };

    let no_rows = "a stream top-N of no rows";
    wire("stream_topn_global", |t| t.limit = 0, no_rows);
    plan(|t| t.limit = 0, no_rows);

    let no_order = "a stream top-N without an order";
    wire("stream_topn_global", |t| t.order_by.clear(), no_order);
    plan(|t| t.order_by.clear(), no_order);

    let unbounded = "a stream top-N over input that takes rows back, without an event time";
    wire("stream_topn_global", |t| t.retracts = true, unbounded);
    plan(
        |t| {
            t.time = None;
            t.output = StreamTopNOutput::Complete;
        },
        unbounded,
    );

    let never_closes = "a stream top-N in append mode without an event time";
    wire("stream_topn_append", |t| t.time = None, never_closes);
    plan(
        |t| {
            t.retracts = false;
            t.time = None;
            t.output = StreamTopNOutput::Append;
        },
        never_closes,
    );

    let outside = "a stream top-N whose event time is not a partition column";
    wire("stream_topn_append", |t| t.partition_by.clear(), outside);
    plan(|t| t.partition_by.truncate(1), outside);

    let no_id = "a stream operator with id 0";
    wire("stream_topn_append", |t| t.operator_id = 0, no_id);
    let e = corrupted("stream_limit", |k| match k {
        pb::node::Kind::StreamLimit(l) => l.operator_id = 0,
        other => panic!("not a stream limit: {other:?}"),
    });
    assert_eq!(e, CodecError::Corrupt(no_id.to_owned()));

    let negative = "a watermark with a negative delay";
    let e = corrupted("stream_watermark", |k| match k {
        pb::node::Kind::StreamWatermark(w) => w.delay_us = -1,
        other => panic!("not a stream watermark: {other:?}"),
    });
    assert_eq!(e, CodecError::Corrupt(negative.to_owned()));
    let mut w = inventory::stream_watermark();
    w.delay_us = -1;
    assert_eq!(
        encode(&inventory::plan_of(PhysNode::StreamWatermark(w))).unwrap_err(),
        CodecError::Unsupported(negative.to_owned())
    );

    for (change, expected) in [
        (
            (|t| t.output = 0) as fn(&mut Wire),
            "an unknown stream top-N output",
        ),
        (|t| t.output = 99, "an unknown stream top-N output"),
        (|t| t.function = 0, "an unknown rank-like function"),
    ] {
        let e = corrupted("stream_topn_append", |k| match k {
            pb::node::Kind::StreamTopN(t) => change(t),
            other => panic!("not a stream top-N: {other:?}"),
        });
        assert_eq!(e, CodecError::Corrupt(expected.to_owned()));
    }
}

#[test]
fn malformed_stream_windows_are_refused() {
    use krishiv_exec::physical::StreamWindowPlan;
    type Wire = pb::StreamWindowNode;
    type OnWire = fn(&mut Wire);
    type InPlan = fn(&mut StreamWindowPlan);
    let wire = |change: OnWire| {
        corrupted("stream_window_changes", |k| match k {
            pb::node::Kind::StreamWindow(w) => change(w),
            other => panic!("not a stream window: {other:?}"),
        })
    };
    let plan = |change: InPlan| {
        let mut w = inventory::stream_window();
        change(&mut w);
        encode(&plan_of(PhysNode::StreamWindow(w))).unwrap_err()
    };
    let cases: [(OnWire, InPlan, &str); 3] = [
        (
            |w| w.functions.clear(),
            |w| w.functions.clear(),
            "a stream window without a function",
        ),
        (
            |w| (w.time, w.retracts) = (None, false),
            |w| (w.time, w.retracts) = (None, false),
            "a stream window without an event time",
        ),
        (
            |w| w.partition_by.clear(),
            |w| w.partition_by.clear(),
            "a stream window whose event time is not a partition column",
        ),
    ];
    for (on_wire, in_plan, expected) in cases {
        assert_eq!(wire(on_wire), CodecError::Corrupt(expected.to_owned()));
        assert_eq!(plan(in_plan), CodecError::Unsupported(expected.to_owned()));
    }
    assert_eq!(
        wire(|w| w.operator_id = 0),
        CodecError::Corrupt("a stream operator with id 0".to_owned())
    );
    for change in [(|w| w.output = 0) as OnWire, |w| w.output = 99] {
        assert_eq!(
            wire(change),
            CodecError::Corrupt("an unknown stream window output".to_owned())
        );
    }
}

/// The windows and top-Ns of a view's refresh have no event time and send changes.
#[test]
fn a_refresh_has_windows_and_top_ns_without_an_event_time() {
    let mut window = inventory::stream_window();
    (window.time, window.retracts) = (None, true);
    let mut topn = inventory::stream_topn();
    (topn.time, topn.retracts) = (None, true);
    for node in [PhysNode::StreamWindow(window), PhysNode::StreamTopN(topn)] {
        let plan = plan_of(node);
        let read = decode(&encode(&plan).unwrap()).unwrap();
        assert_eq!(read.root(), plan.root());
    }
}

/// A row-id scan never reaches a change feed: encoding refuses it, and so does decoding one written by hand.
#[test]
fn a_change_feed_never_scans_by_row_id() {
    let mut scan = inventory::table_scan();
    scan.row_id = true;
    let plan = plan_of(PhysNode::StreamDeltaScan(Box::new(
        krishiv_exec::physical::StreamDeltaScanPlan {
            scan,
            from: None,
            to: None,
        },
    )));
    assert_eq!(
        encode(&plan).unwrap_err(),
        CodecError::Unsupported("a row-id scan in a change feed".to_owned())
    );
    let mut m = message("ivm_delta_scan");
    if let pb::node::Kind::StreamDeltaScan(s) = ivm_node(&mut m) {
        s.scan.as_mut().unwrap().row_id = true;
    }
    assert_eq!(
        decode(&m.encode_to_vec()).unwrap_err(),
        CodecError::Corrupt("a row-id scan in a change feed".to_owned())
    );
}

// ---- nested literals (nested_literals) ------------------------------------

#[test]
fn nested_literals_need_their_feature_and_their_type_feature() {
    let m = message("nested_literals");
    assert_eq!(m.features, ["nested_literals", "nested_types"]);
    assert_eq!(Feature::NestedLiterals.kind(), FeatureKind::Semantic);
    let bytes = m.encode_to_vec();
    // A reader that has the nested types but not the literals refuses the
    // plan naming the literals; the reverse names the types.
    let without_literals = ReaderFeatures::only([Feature::NestedTypes]);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &without_literals).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["nested_literals".to_owned()]
        }
    );
    let without_types = ReaderFeatures::only([Feature::NestedLiterals]);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &without_types).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["nested_types".to_owned()]
        }
    );
    let both = ReaderFeatures::only([Feature::NestedLiterals, Feature::NestedTypes]);
    let plan = decode_with(&bytes, &Limits::default(), &both).unwrap();
    assert_eq!(encode(&plan).unwrap(), bytes);
}

#[test]
fn a_nested_literal_is_classified_as_an_expression_and_by_its_type() {
    use krishiv_plan::{Expr, Literal};
    use krishiv_types::{ArrayType, DataType};
    let l = Literal::array(ArrayType::new(DataType::Integer, true), Vec::new()).unwrap();
    assert_eq!(
        feature_of(Construct::Expr(&Expr::from(l))),
        Some(Feature::NestedLiterals)
    );
    assert_eq!(
        feature_of(Construct::NestedLiteralType),
        Some(Feature::NestedTypes)
    );
}

/// Every literal of the plan's expression table, mutably.
fn literals_mut(m: &mut pb::PhysicalPlan) -> Vec<&mut pb::Literal> {
    m.exprs
        .iter_mut()
        .filter_map(|e| match &mut e.kind {
            Some(pb::expr::Kind::Literal(l)) => Some(l),
            _ => None,
        })
        .collect()
}

#[test]
fn a_nested_literal_that_does_not_fit_its_type_is_corrupt() {
    use pb::literal::Kind;
    let int_type = pb::DataType {
        kind: pb::data_type::Kind::Integer as i32,
        ..pb::DataType::default()
    };
    // The array type replaced by a scalar one.
    let mut m = message("nested_literals");
    for l in literals_mut(&mut m) {
        if let Some(Kind::Array(a)) = &mut l.kind {
            a.data_type = Some(int_type.clone());
        }
    }
    corrupt(&m, "an array literal whose type is not an array");
    // An element of another type.
    let mut m = message("nested_literals");
    for l in literals_mut(&mut m) {
        if let Some(Kind::Array(a)) = &mut l.kind {
            for e in &mut a.elements {
                e.kind = Some(Kind::String("x".to_owned()));
            }
        }
    }
    corrupt(&m, "an array literal that does not fit its type");
    // A struct with a missing value.
    let mut m = message("nested_literals");
    for l in literals_mut(&mut m) {
        if let Some(Kind::Struct(s)) = &mut l.kind {
            s.fields.pop();
        }
    }
    corrupt(&m, "a struct literal that does not fit its type");
    // No type at all.
    let mut m = message("nested_literals");
    for l in literals_mut(&mut m) {
        if let Some(Kind::KeyValueMap(v)) = &mut l.kind {
            v.data_type = None;
        }
    }
    let err = decode(&m.encode_to_vec()).unwrap_err();
    assert!(matches!(err, CodecError::Corrupt(_)), "{err:?}");
}

// ---- declared file schema (file_source_schema) -----------------------------

#[test]
fn a_declared_file_schema_needs_its_feature_and_the_type_feature() {
    let m = message("file_source_schema");
    assert_eq!(Feature::FileSourceSchema.kind(), FeatureKind::Semantic);
    let bytes = m.encode_to_vec();
    let without_schema = ReaderFeatures::only([Feature::NestedTypes]);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &without_schema).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["file_source_schema".to_owned()]
        }
    );
    let without_types = ReaderFeatures::only([Feature::FileSourceSchema]);
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &without_types).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["nested_types".to_owned()]
        }
    );
    let both = ReaderFeatures::only([Feature::FileSourceSchema, Feature::NestedTypes]);
    let plan = decode_with(&bytes, &Limits::default(), &both).unwrap();
    assert_eq!(encode(&plan).unwrap(), bytes);
    assert_eq!(
        feature_of(Construct::FileSourceSchema),
        Some(Feature::FileSourceSchema)
    );
}

/// A read that infers writes no schema field and lists no feature for it.
#[test]
fn a_read_without_a_declared_schema_has_no_field_and_no_feature() {
    let m = message("interval_array_aggregate");
    assert!(!m.features.iter().any(|f| f == "file_source_schema"));
    let sources: Vec<_> = m
        .nodes
        .iter()
        .filter_map(|n| match &n.kind {
            Some(pb::node::Kind::Scan(s)) => s.source.as_ref(),
            _ => None,
        })
        .collect();
    assert!(!sources.is_empty());
    for s in sources {
        if let Some(pb::read_source::Kind::Files(f)) = &s.kind {
            assert!(f.schema.is_none());
        }
    }
}

#[test]
fn a_declared_file_schema_that_is_not_a_struct_is_corrupt() {
    let mut m = message("file_source_schema");
    let mut seen = false;
    for node in &mut m.nodes {
        if let Some(pb::node::Kind::Scan(s)) = &mut node.kind
            && let Some(pb::ReadSource {
                kind: Some(pb::read_source::Kind::Files(f)),
            }) = &mut s.source
        {
            f.schema = Some(pb::DataType {
                kind: pb::data_type::Kind::Integer as i32,
                ..pb::DataType::default()
            });
            seen = true;
        }
    }
    assert!(seen);
    corrupt(&m, "a declared file schema that is not a struct");
}

// ---- local relation scans (local_relation_source) --------------------------

fn local_source_mut(m: &mut pb::PhysicalPlan, f: impl Fn(&mut pb::LocalSource)) -> bool {
    let mut seen = false;
    for node in &mut m.nodes {
        if let Some(pb::node::Kind::Scan(s)) = &mut node.kind
            && let Some(pb::ReadSource {
                kind: Some(pb::read_source::Kind::Local(l)),
            }) = &mut s.source
        {
            f(l);
            seen = true;
        }
    }
    seen
}

#[test]
fn a_local_relation_scan_needs_its_feature() {
    let m = message("local_relation_source");
    assert_eq!(Feature::LocalRelationSource.kind(), FeatureKind::Semantic);
    assert_eq!(m.features, ["local_relation_source"]);
    let bytes = m.encode_to_vec();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["local_relation_source".to_owned()]
        }
    );
    let reader = ReaderFeatures::only([Feature::LocalRelationSource]);
    let plan = decode_with(&bytes, &Limits::default(), &reader).unwrap();
    assert_eq!(encode(&plan).unwrap(), bytes);
    assert_eq!(
        feature_of(Construct::LocalRelationSource),
        Some(Feature::LocalRelationSource)
    );
}

/// The plan carries the hash and counts, never rows, and decodes without a lease.
#[test]
fn a_decoded_local_relation_holds_the_hash_and_counts_and_no_lease() {
    let bytes = message("local_relation_source").encode_to_vec();
    let plan = decode(&bytes).unwrap();
    let mut found = false;
    let mut stack = vec![plan.root()];
    while let Some(n) = stack.pop() {
        if let PhysNode::Scan(s) = n
            && let krishiv_plan::ReadSource::Local(l) = &s.scan.source
        {
            assert_eq!(l.relation().hash.as_bytes(), &[0x5a; 32]);
            assert_eq!((l.batches(), l.rows(), l.bytes()), (2, 1_000, 4_096));
            assert!(l.lease().is_none());
            assert_eq!(l.schema().fields().len(), 2);
            found = true;
        }
        stack.extend(n.children());
    }
    assert!(found);
}

#[test]
fn a_local_relation_hash_of_the_wrong_length_is_corrupt() {
    let mut m = message("local_relation_source");
    assert!(local_source_mut(&mut m, |l| l.hash.truncate(5)));
    corrupt(&m, "a local relation hash that is not 32 bytes");
}

#[test]
fn a_local_relation_with_a_nested_column_lists_the_type_feature_too() {
    use arrow_schema::{DataType as A, Field, Schema};
    let mut scan = inventory::file_scan();
    scan.scan.source = krishiv_plan::ReadSource::Local(krishiv_plan::LocalRelation::from_decoded(
        std::sync::Arc::new(Schema::new(vec![Field::new(
            "xs",
            A::List(std::sync::Arc::new(Field::new("item", A::Int32, true))),
            true,
        )])),
        [1; 32],
        1,
        1,
        1,
    ));
    let m = to_message(&plan_of(PhysNode::Scan(scan))).unwrap();
    assert_eq!(m.features, ["local_relation_source", "nested_types"]);
    let only_local = ReaderFeatures::only([Feature::LocalRelationSource]);
    assert_eq!(
        decode_with(&m.encode_to_vec(), &Limits::default(), &only_local).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["nested_types".to_owned()]
        }
    );
}

#[test]
fn a_reader_without_table_write_refuses_a_table_write_naming_it() {
    for name in [
        "table_write",
        "table_write_by_filter",
        "table_write_row_level",
    ] {
        let plan = cases().into_iter().find(|(n, _)| n == name).unwrap().1;
        let bytes = encode(&plan).unwrap();
        assert_eq!(decode(&bytes).unwrap(), plan, "{name}");
        let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
        let CodecError::UnsupportedFeatures { missing } = err else {
            panic!("{name}: {err:?}");
        };
        assert!(
            missing.contains(&"table_write".to_owned()),
            "{name}: {missing:?}"
        );
    }
}

#[test]
fn a_table_write_to_a_declared_schema_source_lists_the_schema_features() {
    use krishiv_types::{DataType, StructField, StructType};
    let mut root = cases()
        .into_iter()
        .find(|(n, _)| n == "table_write")
        .unwrap()
        .1
        .root()
        .clone();
    let PhysNode::TableWrite { table, .. } = &mut root else {
        panic!("not a table write");
    };
    let schema = StructType::new([StructField::new("a", DataType::Integer, true)]);
    table.source = krishiv_plan::ReadSource::files(
        "csv".to_owned(),
        vec![krishiv_common::secret::OptionValue::from_user(
            "path",
            "file:/tmp/t",
        )],
        Default::default(),
    )
    .with_schema(schema);
    let bytes = encode(&plan_of(root)).unwrap();
    // The written source carries the schema, so a reader without the feature must refuse
    // the plan, not infer the columns again.
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    let CodecError::UnsupportedFeatures { missing } = err else {
        panic!("{err:?}");
    };
    assert!(
        missing.contains(&"file_source_schema".to_owned()),
        "{missing:?}"
    );
    assert!(decode(&bytes).is_ok());
}

/// A write's pinned base and read context need `table_write_base` (semantic: without them a
/// worker would commit against the head with no conflict check); an unpinned write lists none.
#[test]
fn a_pinned_table_write_needs_its_feature() {
    assert_eq!(Feature::TableWriteBase.kind(), FeatureKind::Semantic);
    assert_eq!(
        feature_of(Construct::TableWriteBase),
        Some(Feature::TableWriteBase)
    );
    for name in ["table_write_base_iceberg", "table_write_base_delta"] {
        let features = message(name).features;
        assert!(
            features.contains(&"table_write_base".to_owned()),
            "{name}: {features:?}"
        );
        let root = cases().into_iter().find(|(n, _)| n == name).unwrap().1;
        let bytes = encode(&root).unwrap();
        let err = decode_with(
            &bytes,
            &Limits::default(),
            &ReaderFeatures::only(
                Feature::ALL
                    .iter()
                    .copied()
                    .filter(|f| *f != Feature::TableWriteBase),
            ),
        )
        .unwrap_err();
        let CodecError::UnsupportedFeatures { missing } = err else {
            panic!("{err:?}");
        };
        assert_eq!(missing, vec!["table_write_base".to_owned()]);
        assert_eq!(decode(&bytes).unwrap(), root);
    }
    for name in [
        "table_write",
        "table_write_by_filter",
        "table_write_row_level",
    ] {
        let features = message(name).features;
        assert!(
            !features.contains(&"table_write_base".to_owned()),
            "{name}: {features:?}"
        );
    }
}

/// An append with a push stream's mark needs `ingest_mark` (semantic: a reader without it would
/// write the rows and lose the offset); an append without one lists none.
#[test]
fn an_append_with_an_ingest_mark_needs_its_feature() {
    assert_eq!(Feature::IngestMark.kind(), FeatureKind::Semantic);
    assert_eq!(feature_of(Construct::IngestMark), Some(Feature::IngestMark));
    let name = "table_write_ingest_mark";
    let features = message(name).features;
    assert!(features.contains(&"ingest_mark".to_owned()), "{features:?}");
    let root = cases().into_iter().find(|(n, _)| n == name).unwrap().1;
    let bytes = encode(&root).unwrap();
    let err = decode_with(
        &bytes,
        &Limits::default(),
        &ReaderFeatures::only(
            Feature::ALL
                .iter()
                .copied()
                .filter(|f| *f != Feature::IngestMark),
        ),
    )
    .unwrap_err();
    let CodecError::UnsupportedFeatures { missing } = err else {
        panic!("{err:?}");
    };
    assert_eq!(missing, vec!["ingest_mark".to_owned()]);
    assert_eq!(decode(&bytes).unwrap(), root);
    // The write reads its options whatever their case, so the feature is listed for any.
    let mut upper = root.root().clone();
    let PhysNode::TableWrite {
        request: krishiv_exec::physical::TableWriteRequest::Write(w),
        ..
    } = &mut upper
    else {
        panic!("{upper:?}");
    };
    w.options = w
        .options
        .iter()
        .map(|(k, v)| (k.to_ascii_uppercase(), v.clone()))
        .collect();
    let listed = krishiv_plan_codec::features::plan_features(&plan_of(upper));
    assert!(listed.contains(&Feature::IngestMark), "{listed:?}");
    let features = message("table_write").features;
    assert!(
        !features.contains(&"ingest_mark".to_owned()),
        "{features:?}"
    );
}

/// A rewrite's conflict filter needs `table_write_conflict`, an optimization: the same write without the
/// filter and its columns is the older plan byte for byte, and its commit takes every row as read.
#[test]
fn a_conflict_filter_needs_its_feature_and_can_be_left_out() {
    use krishiv_exec::physical::TableWriteRequest;
    assert_eq!(
        Feature::TableWriteConflict.kind(),
        FeatureKind::Optimization
    );
    assert_eq!(
        feature_of(Construct::TableWriteConflict),
        Some(Feature::TableWriteConflict)
    );
    let id = "table_write_conflict".to_owned();
    assert!(message("table_write_conflict").features.contains(&id));
    assert!(!message("table_write_row_level").features.contains(&id));
    let case = |name: &str| cases().into_iter().find(|(n, _)| *n == name).unwrap().1;
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::TableWriteConflict),
    );
    let root = case("table_write_conflict");
    let bytes = encode(&root).unwrap();
    let err = decode_with(&bytes, &Limits::default(), &older).unwrap_err();
    let CodecError::UnsupportedFeatures { missing } = err else {
        panic!("{err:?}");
    };
    assert_eq!(missing, vec![id]);
    assert_eq!(decode(&bytes).unwrap(), root);

    let conflict = |filtered: bool, columns: bool| {
        let mut node = root.root().clone();
        let PhysNode::TableWrite {
            request: TableWriteRequest::RowLevel(r),
            ..
        } = &mut node
        else {
            panic!("{node:?}");
        };
        // The fields themselves: `with_conflict_filter` never leaves one without the other.
        if !filtered {
            r.conflict_filter = None;
        }
        if !columns {
            r.conflict_columns.clear();
        }
        krishiv_exec::physical::PhysicalPlan::new(
            node,
            std::sync::Arc::clone(root.schema()),
            root.explain().clone(),
            root.env().clone(),
        )
        .with_warnings(root.warnings().to_vec())
    };
    for (filtered, columns) in [(true, false), (false, true)] {
        let err = encode(&conflict(filtered, columns)).unwrap_err();
        assert!(matches!(err, CodecError::Unsupported(_)), "{err:?}");
    }
    let root = conflict(false, false);
    let masked = encode(&root).unwrap();
    assert_eq!(masked, encode(&case("table_write_row_level")).unwrap());
    assert_eq!(
        decode_with(&masked, &Limits::default(), &older).unwrap(),
        root
    );
}

/// A metadata-only `DELETE` needs `table_delete_where` (semantic: a reader without it would run
/// the table's rewriter over no rows and delete nothing); a copy-on-write rewrite lists none.
#[test]
fn a_metadata_only_delete_needs_its_feature() {
    assert_eq!(Feature::TableDeleteWhere.kind(), FeatureKind::Semantic);
    assert_eq!(
        feature_of(Construct::TableDeleteWhere),
        Some(Feature::TableDeleteWhere)
    );
    let features = message("table_delete_where").features;
    assert!(
        features.contains(&"table_delete_where".to_owned()),
        "{features:?}"
    );
    let root = cases()
        .into_iter()
        .find(|(n, _)| n == "table_delete_where")
        .unwrap()
        .1;
    let bytes = encode(&root).unwrap();
    let err = decode_with(
        &bytes,
        &Limits::default(),
        &ReaderFeatures::only(
            Feature::ALL
                .iter()
                .copied()
                .filter(|f| *f != Feature::TableDeleteWhere),
        ),
    )
    .unwrap_err();
    let CodecError::UnsupportedFeatures { missing } = err else {
        panic!("{err:?}");
    };
    assert_eq!(missing, vec!["table_delete_where".to_owned()]);
    assert_eq!(decode(&bytes).unwrap(), root);
    let features = message("table_write_row_level").features;
    assert!(
        !features.contains(&"table_delete_where".to_owned()),
        "{features:?}"
    );
}

#[test]
fn a_table_write_never_carries_an_inline_secret() {
    use krishiv_exec::physical::TableWriteRequest;
    let mut root = cases()
        .into_iter()
        .find(|(n, _)| n == "table_write")
        .unwrap()
        .1
        .root()
        .clone();
    let PhysNode::TableWrite { request, .. } = &mut root else {
        panic!("not a table write");
    };
    let TableWriteRequest::Write(w) = request else {
        panic!("not a write");
    };
    w.options
        .insert("fs.s3a.secret.key".to_owned(), "abc".to_owned());
    let err = encode(&plan_of(root)).unwrap_err();
    assert!(matches!(err, CodecError::Unsupported(_)), "{err:?}");
    assert!(!err.to_string().contains("abc"), "{err}");
}

/// A Python table function lists `python_udtf` (semantic: no other node runs a UDTF) beside the relation
/// kinds' eval types, and a reader without it refuses the plan naming it.
#[test]
fn a_python_udtf_needs_its_feature() {
    assert_eq!(Feature::PythonUdtf.kind(), FeatureKind::Semantic);
    let features = message("python_udtf").features;
    assert!(features.contains(&"python_udtf".to_owned()), "{features:?}");
    assert!(
        features.contains(&"python_udf_relations".to_owned()),
        "{features:?}"
    );
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::PythonUdtf),
    );
    let bytes = message("python_udtf").encode_to_vec();
    assert_eq!(
        decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
        CodecError::UnsupportedFeatures {
            missing: vec!["python_udtf".to_owned()]
        }
    );
}

/// A `PythonUdtfNode` whose `TABLE` argument is not one struct of named input columns at an argument's place
/// is corrupt (review R1-8).
#[test]
fn a_python_udtf_table_of_uneven_shape_is_corrupt() {
    fn udtf(m: &mut pb::PhysicalPlan) -> &mut pb::PythonUdtfNode {
        m.nodes
            .iter_mut()
            .find_map(|n| match &mut n.kind {
                Some(pb::node::Kind::PythonUdtf(u)) => Some(u),
                _ => None,
            })
            .unwrap()
    }
    let edits: [fn(&mut pb::PythonUdtfNode); 3] = [
        |u| {
            u.table.as_mut().unwrap().names.pop();
        },
        |u| u.table.as_mut().unwrap().position = 2,
        |u| u.table.as_mut().unwrap().partition_child_indexes = vec![2],
    ];
    for edit in edits {
        let mut m = message("python_udtf");
        edit(udtf(&mut m));
        corrupt(&m, "a Python UDTF TABLE argument of uneven shape");
    }
}

/// The decoder reads a UDT object as one depth level, so a UDT whose storage nests as deep as the cap does not
/// encode (it would not decode: "invalid user-defined type").
#[test]
fn a_udt_whose_storage_is_too_deep_for_the_decoder_does_not_encode() {
    use krishiv_types::{ArrayType, DataType, UdtType};
    let udt_over = |arrays: usize| {
        let mut storage = DataType::Integer;
        for _ in 0..arrays {
            storage = ArrayType::new(storage, true).into();
        }
        DataType::Udt(std::sync::Arc::new(UdtType::jvm(
            storage,
            "pkg.PointUDT".to_owned(),
            None,
        )))
    };
    let plan_with = |t: DataType| {
        plan_of(PhysNode::Project {
            input: Box::new(PhysNode::OneRow),
            layout: Vec::new(),
            items: vec![krishiv_exec::physical::ProjectItemPlan::Expr {
                name: "x".to_owned(),
                expr: inventory::lit(krishiv_plan::Literal::Null(Some(t))),
            }],
            nullable: None,
            subqueries: Vec::new(),
        })
    };
    let deepest = DataType::MAX_NESTING_DEPTH - 1;
    assert!(encode(&plan_with(udt_over(deepest))).is_ok());
    assert!(matches!(
        encode(&plan_with(udt_over(deepest + 1))),
        Err(CodecError::Unsupported(_))
    ));
}

#[test]
fn second_offsets_absent_from_older_bytes_keeps_their_meaning() {
    // This build writes the setting only where it matters: true for a `to_json` call under the
    // Spark 4 default, false under the 3.5 profile, nothing for a plan without the calls.
    let m = message("second_offsets");
    assert_eq!(m.env.as_ref().unwrap().second_offsets, Some(true));
    assert_eq!(
        message("no_second_offsets").env.unwrap().second_offsets,
        Some(false)
    );
    assert_eq!(message("scan").env.unwrap().second_offsets, None);
    // Bytes written before the field: the call dropped an offset's seconds, and still does.
    let mut older = m;
    older.env.as_mut().unwrap().second_offsets = None;
    older.features.clear();
    older.min_reader_version = message("scan").min_reader_version;
    let plan = decode(&older.encode_to_vec()).unwrap();
    assert!(plan.env().no_second_offsets);
    // A plan without the calls decodes to the current default, so it round-trips.
    let plan = decode(&message("scan").encode_to_vec()).unwrap();
    assert!(!plan.env().no_second_offsets);
}

/// A merged partial aggregate and its per-row finalisation need
/// `finalize_state`, an optimization (the rollup chain has an equivalent
/// plan without it); a reader without it refuses the plan.
#[test]
fn a_finalized_merged_partial_needs_finalize_state() {
    assert_eq!(message("finalize_state").features, ["finalize_state"]);
    assert_eq!(
        feature_of(Construct::FinalizeState),
        Some(Feature::FinalizeState)
    );
    assert_eq!(Feature::FinalizeState.kind(), FeatureKind::Optimization);
    let bytes = encode(&plan_of(inventory::finalize_state())).unwrap();
    let err = decode_with(&bytes, &Limits::default(), &ReaderFeatures::only([])).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["finalize_state".to_owned()]
        }
    );
    let back = decode(&bytes).unwrap();
    assert_eq!(back, plan_of(inventory::finalize_state()));
}

/// A `FinalizeState` anywhere but a whole projection item (here a filter's
/// predicate, and nested inside a projection item) is a corrupt plan.
#[test]
fn a_misplaced_finalize_state_is_refused() {
    use krishiv_exec::physical::ProjectItemPlan;
    use krishiv_plan::{Expr, ExprNode};

    let PhysNode::Project {
        input,
        layout,
        mut items,
        nullable,
        subqueries,
    } = inventory::finalize_state()
    else {
        panic!("not a projection");
    };
    let ProjectItemPlan::Expr { expr, .. } = items[1].clone() else {
        panic!("not an expression item");
    };
    let filter = PhysNode::Filter {
        input: input.clone(),
        layout: layout.clone(),
        predicate: std::sync::Arc::clone(&expr),
        subqueries: Vec::new(),
    };
    let err = decode(&encode(&plan_of(filter)).unwrap()).unwrap_err();
    assert_eq!(
        err,
        CodecError::Corrupt("a finalized aggregate state outside a projection item".to_owned())
    );
    items[1] = ProjectItemPlan::Expr {
        name: "nested".to_owned(),
        expr: std::sync::Arc::new(Expr::new(ExprNode::Cast {
            expr: std::sync::Arc::new(Expr::new(ExprNode::clone(&expr.node))),
            to: krishiv_types::DataType::Long,
            mode: krishiv_plan::CastMode::Legacy,
        })),
    };
    let nested = PhysNode::Project {
        input,
        layout,
        items,
        nullable,
        subqueries,
    };
    let err = decode(&encode(&plan_of(nested)).unwrap()).unwrap_err();
    assert_eq!(
        err,
        CodecError::Corrupt("a finalized aggregate state outside a projection item".to_owned())
    );
}

/// Under `timeParserPolicy = EXCEPTION` a scan of JSON or CSV files, or of a catalog table, fails
/// where a reader without `exception_time_parser` would read NULL, so it lists the feature; a
/// Parquet scan reads no datetime text and lists none, nor does any scan without the flag.
#[test]
fn text_scans_under_exception_list_the_feature() {
    use krishiv_exec::physical::ScanNode;
    use krishiv_plan::ReadSource;
    let env = || krishiv_exec::physical::ExprEnv {
        exception_time_parser: true,
        ..inventory::env()
    };
    let files = |format: &str| -> ScanNode {
        let mut scan = inventory::file_scan();
        scan.scan.source = ReadSource::files(format.to_owned(), Vec::new(), Default::default());
        scan
    };
    let lists = |scan: ScanNode, env| {
        plan_features(&plan_of_env(PhysNode::Scan(scan), env))
            .contains(&Feature::ExceptionTimeParser)
    };
    assert!(lists(files("json"), env()));
    assert!(lists(files("CSV"), env()));
    assert!(lists(inventory::table_scan(), env()));
    assert!(!lists(files("parquet"), env()));
    assert!(!lists(files("json"), inventory::env()));
}

/// Under `timeParserPolicy = LEGACY` a scan of JSON or CSV files or of a catalog table, and a
/// write of JSON or CSV files or into a table, take the policy as an option a reader without
/// `legacy_time_parser_files` (0.3.0) ignores, so they list the feature; Parquet reads and writes
/// list none, nor does any of them without the flag.
#[test]
fn text_scans_and_writes_under_legacy_list_the_feature() {
    use krishiv_plan::ReadSource;
    let legacy = || krishiv_exec::physical::ExprEnv {
        legacy_time_parser: true,
        ..inventory::env()
    };
    let files = |format: &str| -> PhysNode {
        let mut scan = inventory::file_scan();
        scan.scan.source = ReadSource::files(format.to_owned(), Vec::new(), Default::default());
        PhysNode::Scan(scan)
    };
    let write = |format: &str| -> PhysNode {
        let mut w = inventory::write_plan();
        w.format = format.to_owned();
        PhysNode::WriteFiles {
            input: Box::new(PhysNode::OneRow),
            write: Some(w),
        }
    };
    let table_write = || -> PhysNode {
        let (_, plan) = cases()
            .into_iter()
            .find(|(n, _)| n == "table_write")
            .unwrap();
        let mut root = plan.roots().next().unwrap().clone();
        if let PhysNode::TableWrite { input, .. } = &mut root {
            **input = PhysNode::OneRow;
        }
        root
    };
    let lists = |node: PhysNode, env| {
        plan_features(&plan_of_env(node, env)).contains(&Feature::LegacyTimeParserFiles)
    };
    assert!(lists(files("json"), legacy()));
    assert!(lists(files("CSV"), legacy()));
    assert!(lists(PhysNode::Scan(inventory::table_scan()), legacy()));
    assert!(lists(write("json"), legacy()));
    assert!(lists(write("Csv"), legacy()));
    assert!(lists(table_write(), legacy()));
    assert!(!lists(files("parquet"), legacy()));
    assert!(!lists(write("parquet"), legacy()));
    assert!(!lists(PhysNode::OneRow, legacy()));
    assert!(!lists(files("json"), inventory::env()));
    assert!(!lists(write("csv"), inventory::env()));
}

/// A connector read without a version (a stream source registered on the runtime) is local only: encoding it
/// fails with `KRISHIV_CONNECTOR_UNAVAILABLE`, naming the connector and no option.
#[test]
fn a_connector_read_is_refused_at_encode() {
    let mut root = cases()
        .into_iter()
        .find(|(n, _)| n == "table_write")
        .unwrap()
        .1
        .root()
        .clone();
    let PhysNode::TableWrite { table, .. } = &mut root else {
        panic!("not a table write");
    };
    let mut options = std::collections::BTreeMap::new();
    options.insert(
        "token".to_owned(),
        krishiv_common::secret::OptionValue::from_user("token", "canary-value"),
    );
    table.source = krishiv_plan::ReadSource::connector("range", options);
    let err = encode(&plan_of(root)).unwrap_err();
    assert_eq!(
        err,
        CodecError::ConnectorUnavailable {
            connector: "range".to_owned()
        }
    );
    assert!(!err.to_string().contains("canary-value"));
    let e = err.krishiv_error().unwrap();
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::KrishivConnectorUnavailable
    );
    assert!(
        CodecError::Corrupt("x".to_owned())
            .krishiv_error()
            .is_none()
    );
}

/// A JDBC scan is refused at encode, so its password never travels in a plan (design 0.3.3 §2).
#[test]
fn a_jdbc_scan_is_refused_at_encode() {
    let mut root = cases()
        .into_iter()
        .find(|(n, _)| n == "table_write")
        .unwrap()
        .1
        .root()
        .clone();
    let PhysNode::TableWrite { table, .. } = &mut root else {
        panic!("not a table write");
    };
    let mut options = std::collections::BTreeMap::new();
    options.insert(
        "password".to_owned(),
        krishiv_common::secret::OptionValue::from_user("password", "canary-value"),
    );
    table.source = krishiv_plan::ReadSource::files("JDBC", Vec::new(), options);
    let err = encode(&plan_of(root)).unwrap_err();
    assert_eq!(
        err,
        CodecError::ConnectorUnavailable {
            connector: "jdbc".to_owned()
        }
    );
    assert!(!err.to_string().contains("canary-value"));
}

/// The scan of a change feed is encoded whole, so a pushed variant extraction or a Spark DPP mark on it lists
/// its feature, and a reader without the feature refuses the plan (it would return the variant column itself,
/// or read the partitions the filter prunes).
#[test]
fn a_change_feed_scan_lists_the_variant_dpp_and_pin_features() {
    let base = cases()
        .into_iter()
        .find(|(n, _)| n == "ivm_delta_scan")
        .unwrap()
        .1;
    let PhysNode::StreamDeltaScan(plan) = base.root().clone() else {
        panic!("not a change feed");
    };
    let mut variant = plan.clone();
    variant.scan.scan.variant_requests = vec![krishiv_io::VariantRequest {
        column: krishiv_io::ColumnPath::new("v"),
        fields: Vec::new(),
    }];
    let mut dpp = plan.clone();
    dpp.scan.runtime_filters[0].spark_dpp = true;
    let mut pinned = plan;
    pinned.scan.scan.version = Some(inventory::pinned_schema());
    for (feature, kind, scan) in [
        ("variant_scan_request", Feature::VariantScanRequest, variant),
        ("spark_dpp_filter", Feature::SparkDppFilter, dpp),
        ("pinned_schema", Feature::PinnedSchema, pinned),
    ] {
        let bytes = encode(&plan_of(PhysNode::StreamDeltaScan(scan))).unwrap();
        let m = pb::PhysicalPlan::decode(bytes.as_slice()).unwrap();
        assert!(
            m.features.iter().any(|f| f == feature),
            "{feature}: {:?}",
            m.features
        );
        let older = ReaderFeatures::only(Feature::ALL.iter().copied().filter(|f| *f != kind));
        assert_eq!(
            decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec![feature.to_owned()]
            },
        );
    }
}

#[test]
fn an_unknown_binary_output_style_is_refused_at_encode() {
    for style in ["hex", "HEX_DISCRETE", "nonsense", ""] {
        let plan = plan_of_env(inventory::scan(), {
            let mut env = inventory::env();
            env.binary_output_style = Some(std::sync::Arc::from(style));
            env
        });
        assert!(
            matches!(to_message(&plan), Err(CodecError::Unsupported(_))),
            "{style:?}"
        );
    }
}

// ---- the stream lookup join (lookup_join_v1) -------------------------------

const LOOKUP_CASES: [&str; 3] = [
    "lookup_join_ordered_cached",
    "lookup_join_left_unordered",
    "lookup_join_uncached",
];

/// Every lookup join lists `lookup_join_v1` (semantic: no batch plan stands in for calls to an external source),
/// and a reader without it refuses the plan naming it.
#[test]
fn the_lookup_join_needs_lookup_join_v1() {
    assert_eq!(Feature::LookupJoinV1.kind(), FeatureKind::Semantic);
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::LookupJoinV1),
    );
    for name in LOOKUP_CASES {
        let m = message(name);
        assert_eq!(m.features, ["lookup_join_v1"], "{name}");
        assert_eq!(
            decode_with(&m.encode_to_vec(), &Limits::default(), &older).unwrap_err(),
            CodecError::UnsupportedFeatures {
                missing: vec!["lookup_join_v1".to_owned()]
            },
            "{name}"
        );
    }
}

/// The lookup join node of `name`'s plan in wire form.
fn lookup_node(m: &mut pb::PhysicalPlan) -> &mut pb::StreamLookupJoinNode {
    m.nodes
        .iter_mut()
        .rev()
        .find_map(|n| match n.kind.as_mut() {
            Some(pb::node::Kind::StreamLookupJoin(j)) => Some(j),
            _ => None,
        })
        .unwrap()
}

/// A change to a lookup join's wire form.
type WireChange = fn(&mut pb::StreamLookupJoinNode);

/// A change to a planned lookup join.
type PlanChange = fn(&mut krishiv_exec::physical::StreamLookupJoinPlan);

/// A decoder refuses malformed lookup joins written by hand: no key column, a capacity of 0, no attempt, an
/// unknown join type or output mode, a source schema that is not one.
#[test]
fn malformed_lookup_joins_are_refused() {
    let cases: [(&str, WireChange); 7] = [
        ("a lookup join with no key column", |j| j.left_keys.clear()),
        ("a lookup join with a capacity of 0", |j| j.capacity = 0),
        ("a lookup join with no attempt", |j| j.max_attempts = 0),
        ("an unknown lookup join type", |j| j.join_type = 0),
        ("an unknown lookup join type", |j| j.join_type = 99),
        ("an unknown lookup output mode", |j| j.output_mode = 0),
        ("an unknown lookup output mode", |j| j.output_mode = 99),
    ];
    for (expected, change) in cases {
        let mut m = message("lookup_join_ordered_cached");
        change(lookup_node(&mut m));
        assert_eq!(
            decode(&m.encode_to_vec()).unwrap_err(),
            CodecError::Corrupt(expected.to_owned()),
        );
    }
    let mut m = message("lookup_join_uncached");
    lookup_node(&mut m).source_schema = vec![1, 2, 3];
    assert!(matches!(
        decode(&m.encode_to_vec()),
        Err(CodecError::Corrupt(_))
    ));
}

/// The encoder refuses the lookup joins the decoder would refuse, so no plan it writes fails to read back.
#[test]
fn the_encoder_refuses_an_invalid_lookup_join() {
    let base = inventory::nodes()
        .into_iter()
        .find(|(n, _)| *n == "lookup_join_uncached")
        .unwrap()
        .1;
    let PhysNode::StreamLookupJoin(base) = base else {
        unreachable!("the case is a lookup join")
    };
    let invalid: [(&str, PlanChange); 3] = [
        ("no key column", |j| j.left_keys.clear()),
        ("a capacity of 0", |j| j.capacity = 0),
        ("no attempt", |j| j.max_attempts = 0),
    ];
    for (problem, change) in invalid {
        let mut j = base.clone();
        change(&mut j);
        assert_eq!(
            encode(&plan_of(PhysNode::StreamLookupJoin(j))).unwrap_err(),
            CodecError::Unsupported(format!("a lookup join with {problem}")),
        );
    }
}

/// A lookup join must say which relation it reads and which columns the source has.
#[test]
fn the_encoder_refuses_a_lookup_join_without_its_source() {
    let base = inventory::nodes()
        .into_iter()
        .find(|(n, _)| *n == "lookup_join_uncached")
        .unwrap()
        .1;
    let PhysNode::StreamLookupJoin(mut base) = base else {
        unreachable!("the case is a lookup join")
    };
    base.relation.clear();
    assert_eq!(
        encode(&plan_of(PhysNode::StreamLookupJoin(base))).unwrap_err(),
        CodecError::Unsupported("a lookup join without a relation or a source column".to_owned()),
    );
}
