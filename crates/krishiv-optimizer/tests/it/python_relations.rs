// SPDX-License-Identifier: Apache-2.0
//! The Python UDF relation nodes are opaque to the optimizer (design P3-T085
//! §3.1, ADR 0022 §5): no filter moves through them and their inputs keep
//! every column (the UDF sees them all).

use std::sync::Arc;

use krishiv_optimizer::ivm::{IvmOptions, Rewrite, incrementalize};
use krishiv_optimizer::optimize;
use krishiv_plan::ivm::IvmOp;
use krishiv_plan::ivm::reason::RecomputeCause;
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, LogicalPlan,
    Plan, PlanNode, PythonEvalType, PythonUdfRef, ResolvedExpr, ResolvedFunction,
};
use krishiv_types::DataType;

use super::support::{ctx, resolve};
use crate::ivm_classify::class_of;

fn udf(eval_type: PythonEvalType) -> PythonUdfRef {
    PythonUdfRef {
        name: "f".to_owned(),
        version: 1,
        eval_type,
        thread_safe: true,
        deterministic: true,
    }
}

fn column(c: &BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        c.clone(),
    ))))
}

/// `c > 1` over a `BIGINT` column.
fn above_one(c: &BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(Builtin::Gt),
            kind: FunctionKind::Scalar,
            args: vec![column(c), Arc::new(Expr::from(Literal::Long(1)))],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Boolean,
            nullable: true,
            deterministic: true,
        },
    ))))
}

/// The scan below `p` (through any single-input nodes).
fn scan_width(p: &LogicalPlan) -> usize {
    let mut found = 0;
    p.for_each_child(&mut |c| found = found.max(scan_width(c)));
    match &p.node {
        PlanNode::Scan(s) => s.output.len(),
        _ => found,
    }
}

/// The relation nodes over `input` (columns `cols`), each declaring one
/// `BIGINT` column `x` with id 1000.
fn relations(input: &Arc<LogicalPlan>, cols: &[BoundColumn]) -> Vec<LogicalPlan> {
    let x = vec![BoundColumn {
        id: AttrId(1000),
        name: "x".to_owned(),
        data_type: DataType::Long,
        nullable: true,
    }];
    vec![
        LogicalPlan::new(PlanNode::MapPartitions {
            input: Arc::clone(input),
            udf: udf(PythonEvalType::MapArrowIter),
            output: x.clone(),
            barrier: false,
        }),
        LogicalPlan::new(PlanNode::GroupMap {
            input: Arc::clone(input),
            keys: vec![column(&cols[0])],
            udf: udf(PythonEvalType::GroupedMapPandas),
            output: x.clone(),
        }),
        LogicalPlan::new(PlanNode::CoGroupMap {
            left: Arc::clone(input),
            right: Arc::clone(input),
            left_keys: vec![column(&cols[0])],
            right_keys: vec![column(&cols[0])],
            udf: udf(PythonEvalType::CogroupedMapArrow),
            output: x,
        }),
    ]
}

#[test]
fn a_filter_stays_above_a_python_relation_whose_input_keeps_every_column() {
    let base = resolve("SELECT * FROM nation", &ctx());
    let input = Arc::clone(base.root());
    let cols = input.resolved_output().unwrap();
    let width = cols.len();
    assert!(width > 2, "nation has several columns");
    let x = BoundColumn {
        id: AttrId(1000),
        name: "x".to_owned(),
        data_type: DataType::Long,
        nullable: true,
    };
    for node in relations(&input, &cols) {
        let kind = node
            .to_string()
            .split_whitespace()
            .next()
            .unwrap()
            .to_owned();
        let plan = Plan::try_new(LogicalPlan::new(PlanNode::Filter {
            input: Arc::new(node),
            predicate: above_one(&x),
        }))
        .unwrap();
        let out = optimize(&plan).unwrap();
        let root = out.root();
        let PlanNode::Filter { input, .. } = &root.node else {
            panic!("{kind}: the filter moved:\n{root}");
        };
        assert!(
            input.to_string().starts_with(&kind),
            "{kind}: not directly above it:\n{root}"
        );
        assert_eq!(
            scan_width(root),
            width,
            "{kind}: an input column was pruned:\n{root}"
        );
    }
}

/// The `CteRef`s left in `p`.
fn cte_refs(p: &LogicalPlan) -> usize {
    let mut n = usize::from(matches!(p.node, PlanNode::CteRef(_)));
    p.for_each_child(&mut |c| n += cte_refs(c));
    n
}

/// `WITH c AS (<a map of nation over a UDF deterministic or not>) SELECT *
/// FROM c UNION ALL SELECT * FROM c`, optimized.
fn twice_referenced_map(deterministic: bool) -> Arc<LogicalPlan> {
    let base = resolve("SELECT * FROM nation", &ctx());
    let x = |id: u64| BoundColumn {
        id: AttrId(id),
        name: "x".to_owned(),
        data_type: DataType::Long,
        nullable: true,
    };
    let def = Arc::new(LogicalPlan::new(PlanNode::MapPartitions {
        input: Arc::clone(base.root()),
        udf: PythonUdfRef {
            deterministic,
            ..udf(PythonEvalType::MapArrowIter)
        },
        output: vec![x(1000)],
        barrier: false,
    }));
    let reference = |id: u64| {
        Arc::new(LogicalPlan::new(PlanNode::CteRef(krishiv_plan::CteRef {
            name: "c".to_owned(),
            source: vec![AttrId(1000)],
            output: vec![x(id)],
        })))
    };
    let plan = Plan::try_new(LogicalPlan::new(PlanNode::WithCte {
        input: Arc::new(LogicalPlan::new(PlanNode::Union {
            inputs: vec![reference(2000), reference(3000)],
            by_name: false,
            allow_missing_columns: false,
        })),
        ctes: vec![krishiv_plan::Cte {
            name: "c".to_owned(),
            plan: Arc::clone(&def),
        }],
    }))
    .unwrap();
    assert_eq!(
        krishiv_optimizer::plan_is_deterministic(&def),
        deterministic
    );
    Arc::clone(optimize(&plan).unwrap().root())
}

/// A map over a nondeterministic UDF (Spark's `MapInPandas` allows one,
/// `CheckAnalysis` at v4.2.0) makes its CTE nondeterministic: referenced
/// twice, it is computed once and shared, not inlined per reference
/// (Spark's `InlineCTE.shouldInline`, `cteDef.deterministic`, which sees
/// the node's `PythonUDF`). A deterministic one is inlined.
#[test]
fn a_cte_over_a_nondeterministic_python_map_is_shared_not_inlined() {
    let shared = twice_referenced_map(false);
    assert_eq!(cte_refs(&shared), 2, "{shared}");
    let inlined = twice_referenced_map(true);
    assert_eq!(cte_refs(&inlined), 0, "{inlined}");
}

/// What a materialized view over each relation node refreshes as: a grouped map calls its function
/// again for the touched groups; the two others read all their input again.
#[test]
fn a_view_over_a_grouped_map_refreshes_the_touched_groups() {
    let base = resolve("SELECT * FROM nation", &ctx());
    let cols = base.root().resolved_output().unwrap();
    let classes: Vec<String> = relations(base.root(), &cols)
        .into_iter()
        .map(|node| class_of(&Plan::try_new(node).unwrap(), "a Python relation"))
        .collect();
    assert_eq!(
        classes,
        [
            "full: non_incremental_operator(python_udtf)",
            "incremental [recompute_touched_groups(grouped_map)]",
            "full: non_incremental_operator(python_udtf)",
        ]
    );
}

/// `SELECT * FROM <base>` grouped by its column `key` through a function deterministic or not.
fn grouped_map(base: &Plan, key: usize, deterministic: bool) -> Plan {
    let cols = base.root().resolved_output().unwrap();
    Plan::try_new(LogicalPlan::new(PlanNode::GroupMap {
        input: Arc::clone(base.root()),
        keys: vec![column(&cols[key])],
        udf: PythonUdfRef {
            deterministic,
            ..udf(PythonEvalType::GroupedMapPandas)
        },
        output: vec![BoundColumn {
            id: AttrId(1000),
            name: "x".to_owned(),
            data_type: DataType::Long,
            nullable: true,
        }],
    }))
    .unwrap()
}

/// ΔQ of a grouped map is one touched-groups node over its input's change. Its output has no key: the
/// function may return any rows.
#[test]
fn the_delta_of_a_grouped_map_recomputes_its_groups() {
    let plan = grouped_map(&resolve("SELECT * FROM nation", &ctx()), 0, true);
    let Rewrite::Incremental(inc) = incrementalize(&plan, &IvmOptions::default()).unwrap() else {
        panic!("a grouped map refreshes incrementally");
    };
    assert_eq!(
        inc.delta().op(),
        &IvmOp::RecomputeGroups(RecomputeCause::GroupedMap)
    );
    assert_eq!(inc.annotations().len(), 1);
    assert_eq!(inc.output_key(), None);
}

/// An array has a routing hash, so it may be the key.
#[test]
fn a_grouped_map_over_an_array_key_recomputes_its_groups() {
    let arrays = crate::as_of::resolve("SELECT a, array(a, a) AS arr FROM t");
    assert_eq!(
        class_of(&grouped_map(&arrays, 1, true), "a grouped map"),
        "incremental [recompute_touched_groups(grouped_map)]"
    );
}

/// Owner rule for functions in views: one that is not deterministic refreshes in full. So does a
/// grouped map whose key has no routing hash.
#[test]
fn a_grouped_map_refreshes_in_full_without_a_deterministic_function_or_a_routable_key() {
    let nation = resolve("SELECT * FROM nation", &ctx());
    let variants = crate::as_of::resolve("SELECT a, parse_json('1') AS var FROM t");
    for (plan, class) in [
        (
            grouped_map(&nation, 0, false),
            "full: non_incremental_operator(python_udtf)",
        ),
        (
            grouped_map(&variants, 1, true),
            "full: non_incremental_operator(unroutable_key_type)",
        ),
    ] {
        assert_eq!(class_of(&plan, "a grouped map"), class);
        let rewrite = incrementalize(&plan, &IvmOptions::default()).unwrap();
        assert!(matches!(rewrite, Rewrite::Full(_)), "{class}");
    }
}
