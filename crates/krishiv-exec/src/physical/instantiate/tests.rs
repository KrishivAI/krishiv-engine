// SPDX-License-Identifier: Apache-2.0
//! Unit tests of instantiation.

use std::sync::Arc;

use arrow_schema::SchemaRef;

use super::Unbuilt;
use crate::pipeline::{ExecNode as _, PipelineBuilder};

/// The pipelines `root` instantiates to, one `(preserve_order)` per pipeline.
fn driver_orders(root: crate::physical::PhysNode) -> Vec<bool> {
    use arrow_schema::{DataType, Field, Schema};

    let plan = crate::physical::PhysicalPlan::new(
        root,
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        crate::planner::ExplainNode::leaf("Range", ""),
        crate::physical::ExprEnv {
            ansi: true,
            legacy_statistical_aggregate: false,
            zone: Some(0),
            zone_name: None,
            query_start_micros: 0,
            user: Arc::from("u"),
            map_key_dedup_last_win: false,
            legacy_java_charsets: false,
            legacy_coding_error_action: false,
            legacy_time_parser: false,
            exception_time_parser: false,
            no_second_offsets: false,
            binary_output_style: None,
            spark_version: None,
        },
    );
    let worker = super::WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
    let node = super::instantiate(&plan, &worker).unwrap();
    let mut b = PipelineBuilder::new(Arc::new(crate::testing::Count::default()));
    node.build_pipelines(&mut b).unwrap();
    let (pipelines, _) = b.finish().unwrap();
    pipelines.iter().map(|p| p.preserve_order).collect()
}

fn range(num_slices: u32) -> crate::physical::PhysNode {
    crate::physical::PhysNode::Range(crate::physical::RangeNode {
        start: 0,
        end: 64,
        step: 1,
        num_slices: Some(num_slices),
        output: krishiv_plan::AttrId(0),
    })
}

/// A multi-slice range streamed to the result runs on one driver, so its
/// batches reach the result in slice order whatever the scheduling.
#[test]
fn a_range_streamed_to_the_result_keeps_one_driver() {
    assert_eq!(driver_orders(range(8)), [true]);
    let limited = crate::physical::PhysNode::Limit {
        input: Box::new(range(8)),
        offset: 0,
        limit: 5,
    };
    assert_eq!(driver_orders(limited), [true]);
}

/// An exchange's planned columns must be its built input's, on one
/// worker too (the fragmenter hands the planned ones to its readers).
#[test]
fn an_exchange_planned_with_other_columns_fails_to_instantiate() {
    use arrow_schema::{DataType, Field, Schema};

    use crate::physical::{ExchangeId, ExchangePlan, Partitioning, PhysNode, PhysicalPlan};

    let id = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let plan = |schema| {
        let root = PhysNode::Exchange(ExchangePlan {
            id: ExchangeId(0),
            input: Box::new(range(1)),
            partitioning: Partitioning::Single,
            filters: Vec::new(),
            schema,
        });
        PhysicalPlan::new(
            root,
            Arc::clone(&id),
            crate::planner::ExplainNode::leaf("Range", ""),
            crate::physical::ExprEnv {
                ansi: true,
                legacy_statistical_aggregate: false,
                zone: Some(0),
                zone_name: None,
                query_start_micros: 0,
                user: Arc::from("u"),
                map_key_dedup_last_win: false,
                legacy_java_charsets: false,
                legacy_coding_error_action: false,
                legacy_time_parser: false,
                exception_time_parser: false,
                no_second_offsets: false,
                binary_output_style: None,
                spark_version: None,
            },
        )
    };
    let worker = super::WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
    let built = super::exchange_schemas(&plan(None), &worker).unwrap();
    let fine = plan(Some(SchemaRef::clone(&built[&ExchangeId(0)])));
    assert!(super::instantiate(&fine, &worker).is_ok());
    assert_eq!(super::planned_exchange_schemas(&fine), Some(built));
    assert_eq!(super::planned_exchange_schemas(&plan(None)), None);
    let other = Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8, true)]));
    let Err(e) = super::instantiate(&plan(Some(other)), &worker) else {
        panic!("a wrong planned schema instantiated");
    };
    assert!(e.to_string().contains("exchange 0 planned"), "{e}");
}

#[test]
fn a_validation_input_never_runs() {
    let mut b = PipelineBuilder::new(Arc::new(crate::testing::Count::default()));
    let e = Arc::new(Unbuilt).build_pipelines(&mut b).unwrap_err();
    assert!(e.to_string().contains("validation-only"), "{e}");
}

/// `rows`, under the phases [`super::distinct_phases`] plans for `single`,
/// around a hash exchange.
fn written(single: &super::AggregatePlan) -> (crate::physical::PhysNode, super::AggregatePlan) {
    written_keeping(single, false)
}

/// [`written`] with the phases' map-order policy `keep_map_order`.
fn written_keeping(
    single: &super::AggregatePlan,
    keep_map_order: bool,
) -> (crate::physical::PhysNode, super::AggregatePlan) {
    use crate::physical::{ExchangeId, ExchangePlan, Partitioning, PhysNode, RangeNode};

    let [first, merge, last] = super::distinct_phases(single, keep_map_order).unwrap();
    let rows = PhysNode::Range(RangeNode {
        start: 0,
        end: 10,
        step: 1,
        num_slices: None,
        output: krishiv_plan::AttrId(0),
    });
    let first = PhysNode::Aggregate {
        input: Box::new(rows),
        aggregate: first,
    };
    let moved = PhysNode::Exchange(ExchangePlan {
        id: ExchangeId(0),
        input: Box::new(first),
        partitioning: Partitioning::Single,
        filters: Vec::new(),
        schema: None,
    });
    let merge = PhysNode::Aggregate {
        input: Box::new(moved),
        aggregate: merge,
    };
    (merge, last)
}

/// `count(DISTINCT c1), sum(c2), max(c1) GROUP BY c0`.
fn single() -> super::AggregatePlan {
    use crate::aggregate::{AggregateExpr, AggregateFunction as F, AggregateOutput};
    use arrow_schema::DataType;

    super::AggregatePlan {
        unsorted_map_keys_from: None,
        group_by: vec![0],
        aggregates: vec![
            AggregateExpr::new(F::Count, 1, DataType::Int64, "c"),
            AggregateExpr::new(F::Sum, 2, DataType::Int64, "s"),
            AggregateExpr::new(F::Max, 1, DataType::Int64, "m"),
        ],
        distinct: vec![true, false, false],
        output: AggregateOutput::Final,
        unique_keys: false,
        sorted_key: None,
    }
}

#[test]
fn written_distinct_phases_fuse_back_into_their_aggregation() {
    let single = single();
    let (merge, last) = written(&single);
    let (partial, below, fused, keep) = super::fused_distinct(&last, &merge).unwrap();
    assert!(!keep);
    assert_eq!(fused, single);
    assert!(matches!(below, crate::physical::PhysNode::Range(_)));
    assert!(matches!(
        partial,
        crate::physical::PhysNode::Aggregate { .. }
    ));
    let [first, merged, final_] = super::distinct_phases(&single, false).unwrap();
    // Keys, the distinct argument, then the other aggregates' states.
    assert_eq!(first.group_by, [0, 1]);
    assert_eq!(first.aggregates.len(), 2);
    assert_eq!(merged.group_by, [0, 1]);
    assert_eq!(final_.group_by, [0]);
    assert_eq!(final_.aggregates[0].args, [1]);
}

/// The fusion reports the written phases' map-order policy, so the fused plan
/// groups the distinct arguments as they do.
#[test]
fn fused_distinct_reports_the_written_map_order_policy() {
    let single = single();
    for keep in [false, true] {
        let (merge, last) = written_keeping(&single, keep);
        let (_, _, fused, kept) = super::fused_distinct(&last, &merge).unwrap();
        assert_eq!(fused, single);
        assert_eq!(kept, keep);
    }
}

/// A partial phase keeping map entry order under a final phase that sorts
/// (the only final phase [`super::final_of`] writes) is run as written: fused,
/// the partial's grouping would keep two groups the final merges into one.
#[test]
fn a_partial_keeping_map_order_does_not_fuse_with_its_final() {
    use crate::aggregate::{AggregateExpr, AggregateFunction as F, AggregateOutput};
    use crate::physical::{ExchangeId, ExchangePlan, Partitioning, PhysNode, RangeNode};
    use arrow_schema::DataType;

    let exchange = |unsorted: Option<usize>| {
        let partial = super::AggregatePlan {
            unsorted_map_keys_from: unsorted,
            sorted_key: None,
            group_by: vec![0],
            aggregates: vec![AggregateExpr::new(F::Count, 0, DataType::Int64, "c")],
            distinct: vec![false],
            output: AggregateOutput::Partial,
            unique_keys: false,
        };
        let last = super::final_of(&partial).unwrap();
        let rows = PhysNode::Range(RangeNode {
            start: 0,
            end: 10,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        });
        let moved = PhysNode::Exchange(ExchangePlan {
            id: ExchangeId(0),
            input: Box::new(PhysNode::Aggregate {
                input: Box::new(rows),
                aggregate: partial,
            }),
            partitioning: Partitioning::Single,
            filters: Vec::new(),
            schema: None,
        });
        (moved, last)
    };
    let (moved, last) = exchange(None);
    assert!(super::fused_aggregate(&last, &moved).is_some());
    let (moved, last) = exchange(Some(0));
    assert_eq!(last.unsorted_map_keys_from, Some(0));
    assert!(super::fused_aggregate(&last, &moved).is_none());
}

/// Any change to one phase is a plan instantiation runs as written.
#[test]
fn a_near_miss_of_the_distinct_phases_does_not_fuse() {
    let single = single();
    let (merge, mut last) = written(&single);
    last.aggregates.swap(1, 2);
    assert!(super::fused_distinct(&last, &merge).is_none());
    let (mut merge, last) = written(&single);
    if let crate::physical::PhysNode::Aggregate { aggregate, .. } = &mut merge {
        aggregate.group_by = vec![0];
    }
    assert!(super::fused_distinct(&last, &merge).is_none());
    // Distinct aggregates over different arguments, or one with a
    // filter, have no phases.
    let mut two = single.clone();
    two.distinct = vec![true, false, true];
    two.aggregates[2].args = vec![2];
    assert!(super::distinct_phases(&two, false).is_none());
    let mut masked = single;
    masked.aggregates[0].mask = Some(3);
    assert!(super::distinct_phases(&masked, false).is_none());
}

/// `sum(c1), max(c2) GROUP BY c0` as a partial phase.
fn partial() -> super::AggregatePlan {
    use crate::aggregate::{AggregateExpr, AggregateFunction as F, AggregateOutput};
    use arrow_schema::DataType;

    super::AggregatePlan {
        group_by: vec![0],
        aggregates: vec![
            AggregateExpr::new(F::Sum, 1, DataType::Int64, "s"),
            AggregateExpr::new(F::Max, 2, DataType::Int64, "m"),
        ],
        distinct: vec![false, false],
        output: AggregateOutput::Partial,
        unique_keys: false,
        unsorted_map_keys_from: None,
        sorted_key: None,
    }
}

/// `merge <- Exchange(Single) <- partial <- Range`.
fn merged_chain(
    partial: super::AggregatePlan,
    merge: super::AggregatePlan,
) -> (crate::physical::PhysNode, super::AggregatePlan) {
    use crate::physical::{ExchangeId, ExchangePlan, Partitioning, PhysNode, RangeNode};

    let rows = PhysNode::Range(RangeNode {
        start: 0,
        end: 10,
        step: 1,
        num_slices: None,
        output: krishiv_plan::AttrId(0),
    });
    let moved = PhysNode::Exchange(ExchangePlan {
        id: ExchangeId(0),
        input: Box::new(PhysNode::Aggregate {
            input: Box::new(rows),
            aggregate: partial,
        }),
        partitioning: Partitioning::Single,
        filters: Vec::new(),
        schema: None,
    });
    (moved, merge)
}

/// A merged partial's merge phase fuses with its partial phase into one
/// aggregation that keeps emitting states, with one row per key.
#[test]
fn a_merged_partial_chain_fuses_into_one_partial_aggregation() {
    let p = partial();
    let merge = super::merge_of(&p).unwrap();
    assert!(merge.unique_keys);
    assert_eq!(merge.output, crate::aggregate::AggregateOutput::Partial);
    let (input, merge) = merged_chain(p.clone(), merge);
    let (_, below, fused) = super::fused_partial_merge(&merge, &input).unwrap();
    assert!(matches!(below, crate::physical::PhysNode::Range(_)));
    assert_eq!(
        fused,
        super::AggregatePlan {
            unique_keys: true,
            ..p
        }
    );
}

/// The distinct merge phase (no `unique_keys`), a merge that is not the
/// partial's own, and a partial that already promises unique keys do not
/// fuse as a merged partial.
#[test]
fn only_a_merged_partials_own_merge_phase_fuses() {
    let single = single();
    let (merge, _) = written(&single);
    let crate::physical::PhysNode::Aggregate {
        input,
        aggregate: distinct_merge,
    } = &merge
    else {
        panic!("not an aggregate: {merge:?}");
    };
    assert!(super::fused_partial_merge(distinct_merge, input).is_none());
    let p = partial();
    let mut other = super::merge_of(&p).unwrap();
    other.aggregates.swap(0, 1);
    let (input, other) = merged_chain(p.clone(), other);
    assert!(super::fused_partial_merge(&other, &input).is_none());
    let unique = super::AggregatePlan {
        unique_keys: true,
        ..p.clone()
    };
    let (input, merge) = merged_chain(unique, super::merge_of(&p).unwrap());
    assert!(super::fused_partial_merge(&merge, &input).is_none());
}

/// A plan promising one row per key that would not run as one hash
/// aggregate breaker (a `DISTINCT` aggregation) is refused.
#[test]
fn unique_keys_only_run_as_one_hash_aggregate() {
    let mut s = single();
    super::check_unique_keys(&s).unwrap();
    s.unique_keys = true;
    let e = super::check_unique_keys(&s).unwrap_err();
    assert!(e.to_string().contains("one row per key"), "{e}");
    super::check_unique_keys(&super::AggregatePlan {
        unique_keys: true,
        ..partial()
    })
    .unwrap();
}

/// The incremental (stream) nodes walk their inputs as children, and batch instantiation refuses each of them with
/// an internal error (they run only under the incremental refresh, never as batch tasks).
#[test]
fn stream_nodes_walk_their_inputs_and_never_instantiate_as_batch() {
    use crate::physical::{
        DeltaJoinInput, LookupJoinType, LookupOutputMode, LoopLimits, OperatorId, PhysNode,
        StreamAggregatePlan, StreamAsOfJoinPlan, StreamDedupKey, StreamDedupKind, StreamDedupPlan,
        StreamDeltaJoinPlan, StreamDeltaLoopPlan, StreamDeltaScanPlan, StreamDistinctPlan,
        StreamJoinBound, StreamJoinColumn, StreamJoinKey, StreamJoinRange, StreamJoinSide,
        StreamJoinType, StreamLimitPlan, StreamLookupJoinPlan, StreamMatchJoinPlan,
        StreamSourcePlan, StreamSymmetricJoinPlan, StreamTopNOutput, StreamTopNPlan,
        StreamWindowOutput, StreamWindowPlan,
    };
    use krishiv_common::error::ErrorClass;
    use krishiv_plan::{ReadSource, Scan};

    // Each feed has its own scan id, so a walk that returned the inputs out of order fails.
    let feed = |id: u64| {
        PhysNode::StreamDeltaScan(Box::new(StreamDeltaScanPlan {
            scan: crate::physical::ScanNode {
                decided: None,
                id: crate::physical::ScanId(id),
                scan: Scan {
                    source: ReadSource::Table {
                        name: vec!["t".to_owned()],
                        options: std::collections::BTreeMap::new(),
                        time_travel: None,
                    },
                    output: Vec::new(),
                    version: None,
                    variant_requests: Vec::new(),
                    identity: None,
                },
                projection: Vec::new(),
                filter: None,
                runtime_filters: Vec::new(),
                row_stage: crate::operators::RowStageSettings::default(),
                row_id: false,
            },
            from: None,
            to: None,
        }))
    };
    let aggregate = || StreamAggregatePlan {
        input: Box::new(feed(0)),
        operator_id: OperatorId(1),
        aggregate: single(),
        time: None,
    };
    let side = |i| StreamJoinSide {
        input: Box::new(feed(i)),
        time: None,
        predicate: None,
    };
    let column = StreamJoinColumn {
        column: 0,
        field: None,
    };
    let unbounded = StreamJoinRange {
        lower: None,
        upper: None,
    };
    let join = StreamSymmetricJoinPlan {
        operator_id: OperatorId(1),
        join_type: StreamJoinType::Inner,
        left: side(0),
        right: side(1),
        keys: vec![StreamJoinKey {
            left: column,
            right: column,
            data_type: krishiv_types::DataType::Long,
            null_safe: false,
        }],
        bound: StreamJoinBound::Time {
            left: unbounded,
            right: unbounded,
        },
        residual: None,
    };
    let cases = [
        (feed(0), vec![]),
        (
            PhysNode::StreamDeltaJoin(StreamDeltaJoinPlan {
                operator_id: OperatorId(1),
                inputs: (0..3)
                    .map(|i| DeltaJoinInput {
                        input: feed(i),
                        keys: vec![0],
                        projection: vec![0],
                    })
                    .collect(),
                null_safe: vec![false],
                residual: None,
            }),
            vec![0, 1, 2],
        ),
        (
            PhysNode::StreamMatchJoin(StreamMatchJoinPlan {
                operator_id: OperatorId(1),
                inputs: (0..2)
                    .map(|i| DeltaJoinInput {
                        input: feed(i),
                        keys: vec![0],
                        projection: vec![0],
                    })
                    .collect(),
                join_type: crate::join::JoinType::FullOuter,
                null_safe: vec![false],
                residual: None,
            }),
            vec![0, 1],
        ),
        (
            PhysNode::StreamAsOfJoin(StreamAsOfJoinPlan {
                operator_id: OperatorId(1),
                inputs: (0..2)
                    .map(|i| DeltaJoinInput {
                        input: feed(i),
                        keys: vec![0],
                        projection: vec![0],
                    })
                    .collect(),
                left_value: 0,
                right_value: 0,
                ties: vec![0],
                forward: false,
                allow_exact: true,
                left_outer: false,
                residual: None,
            }),
            vec![0, 1],
        ),
        (
            PhysNode::StreamDeltaLoop(StreamDeltaLoopPlan {
                operator_id: OperatorId(1),
                inputs: vec![feed(0)],
                term: Box::new(feed(1)),
                layout: vec![krishiv_plan::AttrId(1)],
                nullable: vec![false],
                limits: LoopLimits {
                    level: 1,
                    rows: 1,
                    pushed_limit: None,
                },
            }),
            vec![0, 1],
        ),
        (PhysNode::StreamSymmetricJoin(Box::new(join)), vec![0, 1]),
        (
            PhysNode::StreamLimit(StreamLimitPlan {
                operator_id: OperatorId(1),
                input: Box::new(feed(0)),
                limit: 3,
            }),
            vec![0],
        ),
        (
            PhysNode::StreamTopN(StreamTopNPlan {
                operator_id: OperatorId(1),
                input: Box::new(feed(0)),
                partition_by: Vec::new(),
                order_by: vec![crate::SortKey::asc(0)],
                function: crate::window::RankLike::RowNumber,
                limit: 3,
                retracts: false,
                time: None,
                output: StreamTopNOutput::Complete,
            }),
            vec![0],
        ),
        (
            PhysNode::StreamWindow(StreamWindowPlan {
                operator_id: OperatorId(1),
                input: Box::new(feed(0)),
                partition_by: Vec::new(),
                order_by: vec![crate::SortKey::asc(0)],
                functions: Vec::new(),
                retracts: false,
                time: None,
                output: StreamWindowOutput::Changelog,
            }),
            vec![0],
        ),
        (
            PhysNode::StreamDedup(StreamDedupPlan {
                operator_id: OperatorId(1),
                input: Box::new(feed(0)),
                keys: vec![StreamDedupKey {
                    column: 0,
                    field: None,
                    data_type: krishiv_types::DataType::Long,
                }],
                time: None,
                kind: StreamDedupKind::Keys,
            }),
            vec![0],
        ),
        (
            PhysNode::StreamWatermark(crate::physical::StreamWatermarkPlan {
                id: krishiv_types::stream::WatermarkId(0),
                input: Box::new(feed(0)),
                column: 0,
                delay_us: 1,
            }),
            vec![0],
        ),
        (PhysNode::StreamIncAggregate(aggregate()), vec![0]),
        (PhysNode::StreamRecomputeGroups(aggregate()), vec![0]),
        (
            PhysNode::StreamDistinct(StreamDistinctPlan {
                input: Box::new(feed(0)),
                operator_id: OperatorId(1),
                keys: vec![0],
                args: Vec::new(),
            }),
            vec![0],
        ),
        (
            PhysNode::StreamLookupJoin(Box::new(StreamLookupJoinPlan {
                input: Box::new(feed(4)),
                relation: "r".to_owned(),
                join_type: LookupJoinType::LeftOuter,
                output_mode: LookupOutputMode::Ordered,
                left_keys: vec![0],
                capacity: 1,
                timeout_ms: 1,
                max_attempts: 1,
                retry_delay_ms: 0,
                retry_on_miss: false,
                cache: None,
                source_schema: Arc::new(arrow_schema::Schema::empty()),
            })),
            vec![4],
        ),
        (
            PhysNode::StreamSource(StreamSourcePlan {
                source: ReadSource::Table {
                    name: vec!["t".to_owned()],
                    options: std::collections::BTreeMap::new(),
                    time_travel: None,
                },
                output: Vec::new(),
            }),
            Vec::new(),
        ),
    ];
    let worker = super::WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
    let scan_ids = |children: Vec<&PhysNode>| -> Vec<u64> {
        children
            .into_iter()
            .map(|c| match c {
                PhysNode::StreamDeltaScan(s) => s.scan.id.0,
                other => panic!("not a change feed: {other:?}"),
            })
            .collect()
    };
    for (mut node, inputs) in cases {
        assert_eq!(scan_ids(node.children()), inputs, "{node:?}");
        let walked_mut = scan_ids(node.children_mut().into_iter().map(|c| &*c).collect());
        assert_eq!(walked_mut, inputs, "{node:?}");
        let plan = crate::physical::PhysicalPlan::new(
            node,
            Arc::new(arrow_schema::Schema::empty()),
            crate::planner::ExplainNode::leaf("Stream", ""),
            crate::physical::ExprEnv {
                ansi: true,
                legacy_statistical_aggregate: false,
                zone: Some(0),
                zone_name: None,
                query_start_micros: 0,
                user: Arc::from("u"),
                map_key_dedup_last_win: false,
                legacy_java_charsets: false,
                legacy_coding_error_action: false,
                legacy_time_parser: false,
                exception_time_parser: false,
                no_second_offsets: false,
                binary_output_style: None,
                spark_version: None,
            },
        );
        let e = super::instantiate(&plan, &worker).err().unwrap();
        assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
        assert!(e.to_string().contains("batch instantiation"), "{e}");
    }
}

/// Stream exchanges are krishiv-stream's to lower: a batch plan holding
/// one, or its source, fails with an internal error naming the edge (S0
/// §1.4, one physical plan type).
#[test]
fn batch_instantiation_refuses_a_stream_exchange() {
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_types::stream::EdgeId;

    use crate::physical::{PhysNode, PhysicalPlan, StreamExchangePlan};

    let id = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let worker = super::WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
    for root in [
        PhysNode::StreamExchange(StreamExchangePlan {
            edge: EdgeId(5),
            input: Box::new(range(1)),
            keys: vec![0],
            schema: Arc::clone(&id),
        }),
        PhysNode::StreamExchangeSource {
            edge: EdgeId(5),
            keys: Vec::new(),
            schema: Arc::clone(&id),
        },
    ] {
        let plan = PhysicalPlan::new(
            root,
            Arc::clone(&id),
            crate::planner::ExplainNode::leaf("StreamExchange", ""),
            crate::physical::ExprEnv {
                ansi: true,
                legacy_statistical_aggregate: false,
                zone: Some(0),
                zone_name: None,
                query_start_micros: 0,
                user: Arc::from("u"),
                map_key_dedup_last_win: false,
                legacy_java_charsets: false,
                legacy_coding_error_action: false,
                legacy_time_parser: false,
                exception_time_parser: false,
                no_second_offsets: false,
                binary_output_style: None,
                spark_version: None,
            },
        );
        let Err(e) = super::instantiate(&plan, &worker) else {
            panic!("a stream exchange instantiated as batch");
        };
        assert!(e.to_string().contains("stream exchange (edge 5)"), "{e}");
    }
}

/// A scan whose source cannot read variant extractions (an in-memory
/// table) is refused at instantiation instead of returning the variant
/// where the plan expects the extracted struct (design 0.4-VS1 §3).
#[test]
fn a_scan_that_cannot_read_variant_extractions_is_refused() {
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_plan::{ReadSource, Scan};

    use crate::physical::{PhysNode, ScanId, ScanNode};

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let tables = crate::planner::MemoryTables::new().with_table(
        &["t"],
        Arc::new(crate::planner::MemoryTable::new(
            Arc::clone(&schema),
            Vec::new(),
        )),
    );
    let scan = |variant_requests| {
        PhysNode::Scan(ScanNode {
            decided: None,
            id: ScanId(0),
            scan: Scan {
                source: ReadSource::Table {
                    name: vec!["t".to_owned()],
                    options: std::collections::BTreeMap::new(),
                    time_travel: None,
                },
                output: Vec::new(),
                version: None,
                variant_requests,
                identity: None,
            },
            projection: vec![krishiv_io::ColumnPath::new("id")],
            filter: None,
            runtime_filters: Vec::new(),
            row_stage: crate::operators::RowStageSettings::default(),
            row_id: false,
        })
    };
    let plan = |root| {
        crate::physical::PhysicalPlan::new(
            root,
            Arc::clone(&schema),
            crate::planner::ExplainNode::leaf("Scan", ""),
            crate::physical::ExprEnv {
                ansi: true,
                legacy_statistical_aggregate: false,
                zone: Some(0),
                zone_name: None,
                query_start_micros: 0,
                user: Arc::from("u"),
                map_key_dedup_last_win: false,
                legacy_java_charsets: false,
                legacy_coding_error_action: false,
                legacy_time_parser: false,
                exception_time_parser: false,
                no_second_offsets: false,
                binary_output_style: None,
                spark_version: None,
            },
        )
    };
    let worker = super::WorkerContext::new(Arc::new(tables));
    if let Err(e) = super::instantiate(&plan(scan(Vec::new())), &worker) {
        panic!("{e}");
    }
    let request = krishiv_io::VariantRequest {
        column: krishiv_io::ColumnPath(vec!["v".to_owned()]),
        fields: Vec::new(),
    };
    let e = super::instantiate(&plan(scan(vec![request])), &worker)
        .err()
        .unwrap();
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::InternalError
    );
    assert!(e.to_string().contains("variant extractions"), "{e}");
}
