// SPDX-License-Identifier: Apache-2.0
//! IVM plan shape checks, pre-order walk and operator ids, and the `EXPLAIN INCREMENTAL` tree text.

use std::sync::Arc;

use crate::ivm::reason::RecomputeCause;
use crate::ivm::{IvmOp, IvmPlan, SERVE_INDEX_ID};
use crate::{Builtin, Expr, JoinCondition, JoinKind, LogicalPlan, TableVersion};

fn col(name: &str) -> Expr {
    Expr::column([name])
}

fn table(name: &str) -> LogicalPlan {
    LogicalPlan::table([name])
}

/// A scan node (the builders make an unresolved `Read`; `DeltaScan` maintains a `Scan`).
fn scan(name: &str) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::new(crate::PlanNode::Scan(crate::Scan {
        source: crate::ReadSource::Table {
            name: vec![name.to_owned()],
            options: std::collections::BTreeMap::new(),
            time_travel: None,
        },
        output: Vec::new(),
        version: None,
        variant_requests: Vec::new(),
    })))
}

fn delta_scan(name: &str, from: Option<i64>, to: i64) -> IvmPlan {
    IvmPlan::try_new(
        IvmOp::DeltaScan {
            from: from.map(TableVersion),
            to: Some(TableVersion(to)),
        },
        scan(name),
        Vec::new(),
    )
    .expect("delta scan")
}

fn arrange(input: IvmPlan, key: &str) -> IvmPlan {
    let of = Arc::clone(input.of());
    IvmPlan::try_new(
        IvmOp::Arrange {
            keys: vec![Arc::new(col(key))],
        },
        of,
        vec![input],
    )
    .expect("arrange")
}

/// `SELECT k, count(*) FROM (r JOIN s ON r.k = s.k) WHERE r.v > 1 GROUP BY k` as ΔQ.
fn join_aggregate() -> IvmPlan {
    let join = Arc::new(table("r").join(
        table("s"),
        JoinKind::Inner,
        JoinCondition::On(Arc::new(Expr::builtin(
            Builtin::Eq,
            vec![col("k"), col("k2")],
        ))),
    ));
    let filter = Arc::new((*join).clone().filter(Expr::builtin(
        Builtin::Gt,
        vec![col("v"), Expr::from(crate::Literal::Integer(1))],
    )));
    let agg = Arc::new((*filter).clone().aggregate(vec![col("k")], vec![col("k")]));
    let dj = IvmPlan::try_new(
        IvmOp::DeltaJoin,
        join,
        vec![
            arrange(delta_scan("r", Some(3), 5), "k"),
            arrange(delta_scan("s", None, 7), "k2"),
        ],
    )
    .expect("delta join");
    let lin = IvmPlan::try_new(IvmOp::Linear, filter, vec![dj]).expect("linear");
    IvmPlan::try_new(IvmOp::IncAggregate, agg, vec![lin]).expect("aggregate")
}

#[test]
fn walk_is_pre_order_and_ids_are_positions_from_one() {
    let plan = join_aggregate();
    let names: Vec<_> = plan
        .operator_ids()
        .expect("ids")
        .into_iter()
        .map(|(id, node)| format!("{id}:{}", node.op().name()))
        .collect();
    assert_eq!(
        names,
        [
            "1:IncAggregate",
            "2:Linear",
            "3:DeltaJoin",
            "4:Arrange",
            "5:DeltaScan",
            "6:Arrange",
            "7:DeltaScan"
        ]
    );
    assert_eq!(stateful_ids(&plan), [1, 4, 6]);
}

fn stateful_ids(plan: &IvmPlan) -> Vec<u32> {
    plan.operator_ids()
        .expect("ids")
        .into_iter()
        .filter(|(_, n)| n.op().is_stateful())
        .map(|(id, _)| id)
        .collect()
}

/// Design §2.1: the serving index takes the reserved id, so adding it (M5) renumbers no operator of ΔQ.
#[test]
fn a_serve_index_root_renumbers_nothing() {
    let plan = join_aggregate();
    let of = Arc::clone(plan.of());
    let served =
        IvmPlan::try_new(IvmOp::ServeIndex { pk: vec![0] }, of, vec![plan.clone()]).expect("serve");
    let mut with = stateful_ids(&served);
    assert_eq!(with.remove(0), SERVE_INDEX_ID);
    assert_eq!(with, stateful_ids(&plan));
}

/// A constant relation is a leaf of ΔQ: `SELECT a FROM t UNION ALL VALUES (1)`.
#[test]
fn constant_relations_are_leaves() {
    for of in [
        LogicalPlan::new(crate::PlanNode::OneRowRelation),
        LogicalPlan::new(crate::PlanNode::Range {
            start: 0,
            end: 3,
            step: 1,
            num_slices: None,
            output: crate::BoundColumn {
                id: crate::AttrId(1),
                name: "id".to_owned(),
                data_type: krishiv_types::DataType::Long,
                nullable: false,
            },
        }),
    ] {
        let of = Arc::new(of);
        let constant =
            IvmPlan::try_new(IvmOp::Constant, Arc::clone(&of), Vec::new()).expect("constant");
        assert!(!constant.op().is_stateful());
        let union = Arc::new(LogicalPlan::new(crate::PlanNode::Union {
            inputs: vec![scan("t"), of],
            by_name: false,
            allow_missing_columns: false,
        }));
        let plan = IvmPlan::try_new(
            IvmOp::Linear,
            union,
            vec![delta_scan("t", Some(1), 2), constant],
        )
        .expect("union");
        assert!(plan.to_string().contains("+- Constant #3: "), "{plan}");
    }
}

#[test]
fn explain_incremental_tree_text() {
    insta::assert_snapshot!(join_aggregate().to_string());
}

#[test]
fn recompute_and_serve_index_print_their_arguments() {
    let agg = Arc::new(table("t").aggregate(vec![col("g")], vec![col("g")]));
    let rg = IvmPlan::try_new(
        IvmOp::RecomputeGroups(RecomputeCause::FloatAggregate),
        Arc::clone(&agg),
        vec![delta_scan("t", Some(1), 2)],
    )
    .expect("recompute");
    let serve = IvmPlan::try_new(IvmOp::ServeIndex { pk: vec![0] }, agg, vec![rg]).expect("serve");
    let text = serve.to_string();
    assert!(text.starts_with("ServeIndex #0 pk=[0]: "), "{text}");
    assert!(
        text.contains("+- RecomputeGroups #1 (float_aggregate): "),
        "{text}"
    );
    assert!(text.contains("   +- DeltaScan #2 (1, 2]: "), "{text}");
}

#[test]
fn shapes_the_operators_do_not_take_are_internal_errors() {
    let agg = Arc::new(table("t").aggregate(vec![col("g")], vec![col("g")]));
    let filter = Arc::new(table("t").filter(col("p")));
    let cases: Vec<(IvmOp, Arc<LogicalPlan>, Vec<IvmPlan>)> = vec![
        // DeltaScan over a non-scan, and with an input.
        (
            IvmOp::DeltaScan {
                from: None,
                to: None,
            },
            Arc::clone(&filter),
            Vec::new(),
        ),
        (
            IvmOp::DeltaScan {
                from: None,
                to: None,
            },
            scan("t"),
            vec![delta_scan("t", None, 1)],
        ),
        // Linear with a different input count than the node's children.
        (IvmOp::Linear, Arc::clone(&filter), Vec::new()),
        (
            IvmOp::Linear,
            Arc::clone(&filter),
            vec![delta_scan("t", None, 1), delta_scan("u", None, 1)],
        ),
        (IvmOp::Linear, scan("t"), Vec::new()),
        // DeltaJoin over a non-join, with one input, with an input that is not arranged.
        (
            IvmOp::DeltaJoin,
            Arc::clone(&filter),
            vec![
                arrange(delta_scan("r", None, 1), "k"),
                arrange(delta_scan("s", None, 1), "k"),
            ],
        ),
        (
            IvmOp::DeltaJoin,
            Arc::new(table("r").join(table("s"), JoinKind::Inner, JoinCondition::None)),
            vec![arrange(delta_scan("r", None, 1), "k")],
        ),
        (
            IvmOp::DeltaJoin,
            Arc::new(table("r").join(table("s"), JoinKind::Inner, JoinCondition::None)),
            vec![
                arrange(delta_scan("r", None, 1), "k"),
                delta_scan("s", None, 1),
            ],
        ),
        // Aggregate operators over a non-aggregate, and with two inputs.
        (
            IvmOp::IncAggregate,
            Arc::clone(&filter),
            vec![delta_scan("t", None, 1)],
        ),
        (
            IvmOp::RecomputeGroups(RecomputeCause::OrderDependentAggregate),
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1), delta_scan("t", None, 1)],
        ),
        // A window or grouped-map cause over an aggregate.
        (
            IvmOp::RecomputeGroups(RecomputeCause::WindowPartition),
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1)],
        ),
        (
            IvmOp::RecomputeGroups(RecomputeCause::GroupedMap),
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1)],
        ),
        // A top-N keeps a sort, an as-of state an as-of join.
        (
            IvmOp::TopN {
                offset: 0,
                limit: Some(3),
            },
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1)],
        ),
        (
            IvmOp::DeltaAsOf,
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1), delta_scan("u", None, 2)],
        ),
        (
            IvmOp::DeltaThetaJoin,
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1), delta_scan("u", None, 2)],
        ),
        (
            IvmOp::DeltaLoop,
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1), delta_scan("u", None, 2)],
        ),
        (IvmOp::LoopDelta, Arc::clone(&agg), Vec::new()),
        // Unary operators with no input.
        (IvmOp::IncDistinct, Arc::clone(&agg), Vec::new()),
        (
            IvmOp::Arrange { keys: Vec::new() },
            Arc::clone(&agg),
            Vec::new(),
        ),
        (
            IvmOp::ServeIndex { pk: vec![0] },
            Arc::clone(&agg),
            Vec::new(),
        ),
        // Linear over a node design §2 does not call linear.
        (
            IvmOp::Linear,
            Arc::clone(&agg),
            vec![delta_scan("t", None, 1)],
        ),
        // DeltaJoin over an outer join.
        (
            IvmOp::DeltaJoin,
            Arc::new(table("r").join(table("s"), JoinKind::LeftOuter, JoinCondition::None)),
            vec![
                arrange(delta_scan("r", None, 1), "k"),
                arrange(delta_scan("s", None, 1), "k"),
            ],
        ),
        // DeltaMatchJoin over an inner join, with one input, with an input that is not arranged.
        (
            IvmOp::DeltaMatchJoin,
            Arc::new(table("r").join(table("s"), JoinKind::Inner, JoinCondition::None)),
            vec![
                arrange(delta_scan("r", None, 1), "k"),
                arrange(delta_scan("s", None, 1), "k"),
            ],
        ),
        (
            IvmOp::DeltaMatchJoin,
            Arc::new(table("r").join(table("s"), JoinKind::LeftSemi, JoinCondition::None)),
            vec![arrange(delta_scan("r", None, 1), "k")],
        ),
        (
            IvmOp::DeltaMatchJoin,
            Arc::new(table("r").join(table("s"), JoinKind::LeftAnti, JoinCondition::None)),
            vec![
                arrange(delta_scan("r", None, 1), "k"),
                delta_scan("s", None, 1),
            ],
        ),
        // Constant over a scan, and with an input.
        (IvmOp::Constant, scan("t"), Vec::new()),
        (
            IvmOp::Constant,
            Arc::new(LogicalPlan::new(crate::PlanNode::OneRowRelation)),
            vec![delta_scan("t", None, 1)],
        ),
        // ServeIndex below another node.
        (
            IvmOp::IncDistinct,
            Arc::clone(&agg),
            vec![
                IvmPlan::try_new(
                    IvmOp::ServeIndex { pk: vec![0] },
                    Arc::clone(&agg),
                    vec![delta_scan("t", None, 1)],
                )
                .expect("serve"),
            ],
        ),
    ];
    for (op, of, inputs) in cases {
        let name = op.name();
        let err = IvmPlan::try_new(op, of, inputs).expect_err(name);
        assert!(err.to_string().contains("IVM plan shape"), "{name}: {err}");
    }
}

/// `DeltaScan` reads two versions of a table; a stream has none, so it is never one's input.
#[test]
fn a_delta_scan_over_a_stream_is_refused() {
    let stream = Arc::new(LogicalPlan::new(crate::PlanNode::StreamScan(
        crate::StreamScan {
            source: crate::ReadSource::table(
                vec!["t".to_owned()],
                std::collections::BTreeMap::new(),
            ),
            output: Vec::new(),
        },
    )));
    let op = IvmOp::DeltaScan {
        from: None,
        to: Some(TableVersion(1)),
    };
    assert!(IvmPlan::try_new(op, stream, Vec::new()).is_err());
}
