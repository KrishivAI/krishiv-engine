// SPDX-License-Identifier: Apache-2.0
//! Tests of the order rules of operators.

use std::sync::Arc;

use arrow_schema::DataType;
use krishiv_functions::registry::builtins;
use krishiv_plan::{
    AttrId, ExprNode, FunctionId, FunctionKind, Literal, ResolvedExpr, ResolvedFunction,
};

use super::*;
use crate::aggregate::AggregateOutput;
use crate::join::JoinType;
use crate::operators::SortKey;
use crate::physical::{
    DeltaJoinInput, HashScheme, LookupJoinType, LookupOutputMode, LoopLimits, MarksId,
    NestedLoopPlan, OperatorId, StreamAsOfJoinPlan, StreamDeltaLoopPlan, StreamLookupJoinPlan,
    StreamMatchJoinPlan, WindowPlan,
};

fn input() -> Box<PhysNode> {
    Box::new(PhysNode::OneRow)
}

fn aggregate(group_by: Vec<usize>, function: AggregateFunction, arg: DataType) -> PhysNode {
    PhysNode::Aggregate {
        input: input(),
        aggregate: AggregatePlan {
            group_by,
            aggregates: vec![AggregateExpr::new(function, 1, arg, "a")],
            distinct: vec![false],
            output: AggregateOutput::Final,
            unsorted_map_keys_from: None,
            unique_keys: false,
            sorted_key: None,
        },
    }
}

fn window(function: WindowFunction, frame: WindowFrame) -> PhysNode {
    PhysNode::Window {
        input: input(),
        window: WindowPlan {
            partition_by: vec![0],
            order_by: vec![SortKey::asc(1)],
            functions: vec![WindowFunctionPlan {
                function,
                frame,
                filter: None,
                name: "w".to_owned(),
            }],
        },
    }
}

/// `rand()`: a call that is not deterministic.
fn rand() -> Arc<Expr> {
    let call = ResolvedFunction {
        id: FunctionId::Registry {
            name: "rand".to_owned(),
            id: 0,
        },
        kind: FunctionKind::Scalar,
        args: Vec::new(),
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: SparkType::Double,
        nullable: false,
        deterministic: false,
    };
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(call))))
}

fn filter(predicate: Arc<Expr>) -> PhysNode {
    PhysNode::Filter {
        input: input(),
        layout: Vec::new(),
        predicate,
        subqueries: Vec::new(),
    }
}

#[test]
fn an_exchange_holds_when_a_row_alone_picks_its_partition() {
    let hash = Partitioning::Hash {
        keys: vec![0],
        scheme: HashScheme::Unpinned,
    };
    assert!(hash.order_insensitive());
    assert!(Partitioning::Single.order_insensitive());
    assert!(Partitioning::Broadcast.order_insensitive());
    assert!(!Partitioning::RoundRobin.order_insensitive());
    let range = Partitioning::Range {
        keys: vec![SortKey::asc(0)],
    };
    assert!(!range.order_insensitive());
}

#[test]
fn a_filter_is_as_good_as_its_predicate() {
    let yes = Arc::new(Expr::new(ExprNode::Literal(Literal::Boolean(true))));
    assert!(filter(yes).order_insensitive(true, None));
    assert!(!filter(rand()).order_insensitive(true, None));
}

#[test]
fn a_sort_holds_and_a_row_limit_does_not() {
    let keys = vec![SortKey::asc(0)];
    let sort = PhysNode::Sort {
        input: input(),
        keys: keys.clone(),
    };
    let top = PhysNode::TopN {
        input: input(),
        keys,
        limit: 1,
        bound: None,
    };
    let limit = PhysNode::Limit {
        input: input(),
        offset: 0,
        limit: 1,
    };
    assert!(sort.order_insensitive(true, None));
    assert!(!top.order_insensitive(true, None));
    assert!(!limit.order_insensitive(true, None));
}

#[test]
fn grouping_keys_must_be_identical_when_equal() {
    let count = |key: DataType| {
        let schema = Schema::new(vec![Field::new("k", key, true)]);
        aggregate(vec![0], AggregateFunction::Count, DataType::Int64)
            .order_insensitive(true, Some(&schema))
    };
    assert!(count(DataType::Int64));
    assert!(count(DataType::Utf8));
    // 0.0 and -0.0 are one group, and the group shows the one that came first.
    assert!(!count(DataType::Float64));
    // Without a schema, or with a key outside it, the types are not known.
    let by_key = aggregate(vec![0], AggregateFunction::Count, DataType::Int64);
    assert!(!by_key.order_insensitive(true, None));
    assert!(!by_key.order_insensitive(true, Some(&Schema::empty())));
    let global = aggregate(vec![], AggregateFunction::Count, DataType::Int64);
    assert!(global.order_insensitive(true, None));
}

#[test]
fn an_integer_sum_holds_unless_an_addition_can_overflow() {
    let sum = |t, ansi| aggregate(vec![], AggregateFunction::Sum, t).order_insensitive(ansi, None);
    assert!(sum(DataType::Int32, false));
    assert!(!sum(DataType::Int32, true));
    assert!(!sum(DataType::Float64, false));
}

#[test]
fn a_window_holds_when_tied_rows_get_one_value() {
    let range = WindowFrame::running(FrameUnits::Range);
    let rows = WindowFrame::running(FrameUnits::Rows);
    let whole = WindowFrame {
        upper: FrameBound::UnboundedFollowing,
        ..WindowFrame::running(FrameUnits::Rows)
    };
    let count = || {
        let count = AggregateExpr::new(AggregateFunction::Count, 1, DataType::Int64, "a");
        WindowFunction::Aggregate(count)
    };
    for (node, holds) in [
        (window(WindowFunction::Rank, rows), true),
        (window(WindowFunction::RowNumber, rows), false),
        (window(count(), range), true),
        (window(count(), rows), false),
        (window(count(), whole), true),
    ] {
        assert_eq!(node.order_insensitive(true, None), holds, "{node:?}");
    }
}

#[test]
fn a_group_limit_holds_when_ties_stay_together() {
    for (function, holds) in [
        (RankLike::Rank, true),
        (RankLike::DenseRank, true),
        (RankLike::RowNumber, false),
    ] {
        let node = PhysNode::WindowGroupLimit {
            input: input(),
            limit: GroupLimitPlan {
                partition_by: vec![0],
                order_by: vec![SortKey::asc(1)],
                function,
                limit: 1,
            },
        };
        assert_eq!(node.order_insensitive(true, None), holds, "{function:?}");
    }
}

#[test]
fn an_aggregate_has_the_rule_of_its_registry_function() {
    use AggregateFunction as F;
    let cases = [
        ("count", F::Count),
        ("sum", F::Sum),
        ("try_sum", F::TrySum),
        ("min", F::Min),
        ("max", F::Max),
        ("avg", F::Avg),
        ("try_avg", F::TryAvg),
        ("bit_and", F::BitAnd),
        ("bit_or", F::BitOr),
        ("bit_xor", F::BitXor),
        ("regr_count", F::RegrCount),
        ("bitmap_construct_agg", F::BitmapConstructAgg),
        ("bitmap_or_agg", F::BitmapOrAgg),
        ("bitmap_and_agg", F::BitmapAndAgg),
        ("stddev_samp", F::StddevSamp),
        ("stddev_pop", F::StddevPop),
        ("var_samp", F::VarSamp),
        ("var_pop", F::VarPop),
        ("skewness", F::Skewness),
        ("kurtosis", F::Kurtosis),
        ("corr", F::Corr),
        ("covar_samp", F::CovarSamp),
        ("covar_pop", F::CovarPop),
        ("vector_sum", F::VectorSum),
        ("vector_avg", F::VectorAvg),
        ("regr_avgx", F::RegrAvgx),
        ("regr_avgy", F::RegrAvgy),
        ("regr_sxx", F::RegrSxx),
        ("regr_syy", F::RegrSyy),
        ("regr_sxy", F::RegrSxy),
        ("regr_slope", F::RegrSlope),
        ("regr_intercept", F::RegrIntercept),
        ("regr_r2", F::RegrR2),
        (
            "any_value",
            F::AnyValue {
                ignore_nulls: false,
            },
        ),
        ("max_by", F::MaxBy),
        ("min_by", F::MinBy),
        ("collect_list", F::CollectList),
        ("collect_set", F::CollectSet),
        ("mode", F::Mode),
        ("theta_intersection_agg", F::ThetaIntersectionAgg),
    ];
    let registry = builtins();
    let defs = registry.functions();
    for (name, function) in cases {
        let def = defs.iter().find(|d| d.name == name);
        assert_eq!(def.map(|d| d.order), Some(function.order_rule()), "{name}");
    }
}

#[test]
fn a_split_nested_loop_join_needs_its_build_rows_in_order() {
    let join = |marks| {
        PhysNode::NestedLoopJoin(NestedLoopPlan {
            probe: input(),
            build: input(),
            join_type: JoinType::LeftOuter,
            residual: None,
            marks,
            probe_schema: None,
        })
    };
    assert!(join(None).order_insensitive(true, None));
    assert!(!join(Some(MarksId(0))).order_insensitive(true, None));
}

#[test]
fn a_stream_join_that_reads_state_or_an_outside_source_does_not_hold() {
    let side = || DeltaJoinInput {
        input: PhysNode::OneRow,
        keys: vec![0],
        projection: vec![0],
    };
    for join_type in [
        JoinType::LeftOuter,
        JoinType::RightOuter,
        JoinType::FullOuter,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::Existence,
    ] {
        let join = PhysNode::StreamMatchJoin(StreamMatchJoinPlan {
            operator_id: OperatorId(1),
            inputs: vec![side(), side()],
            join_type,
            null_safe: vec![false],
            residual: None,
        });
        assert!(!join.order_insensitive(true, None), "{join_type:?}");
    }
    let join = PhysNode::StreamAsOfJoin(StreamAsOfJoinPlan {
        operator_id: OperatorId(1),
        inputs: vec![side(), side()],
        left_value: 0,
        right_value: 0,
        ties: vec![0],
        forward: false,
        allow_exact: true,
        left_outer: false,
        residual: None,
    });
    assert!(!join.order_insensitive(true, None));
    let recursion = PhysNode::StreamDeltaLoop(StreamDeltaLoopPlan {
        operator_id: OperatorId(1),
        inputs: vec![side().input],
        term: Box::new(PhysNode::LoopRef {
            id: 0,
            layout: vec![AttrId(1)],
        }),
        layout: vec![AttrId(1)],
        nullable: vec![false],
        limits: LoopLimits {
            level: 1,
            rows: 1,
            pushed_limit: None,
        },
    });
    assert!(!recursion.order_insensitive(true, None));
    // Not even with ordered output and no cache: the source itself may answer differently.
    for output_mode in [LookupOutputMode::Ordered, LookupOutputMode::Unordered] {
        let join = PhysNode::StreamLookupJoin(Box::new(StreamLookupJoinPlan {
            input: input(),
            relation: "r".to_owned(),
            join_type: LookupJoinType::Inner,
            output_mode,
            left_keys: vec![0],
            capacity: 1,
            timeout_ms: 1,
            max_attempts: 1,
            retry_delay_ms: 0,
            retry_on_miss: false,
            cache: None,
            source_schema: Arc::new(Schema::empty()),
        }));
        assert!(!join.order_insensitive(true, None), "{output_mode:?}");
    }
}
