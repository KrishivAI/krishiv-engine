// SPDX-License-Identifier: Apache-2.0
//! Merged partial aggregates and `FinalizeState` (design F-C2b commit 3): an
//! aggregate rewritten by hand into a merged `PartialAggregate` under a
//! `Project` finalising each call's states returns the aggregate's rows,
//! fused or written out, and the placement rules refuse a `FinalizeState`
//! anywhere but a whole projection item.

use std::convert::Infallible;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, Expr, ExprNode, Grouping, LogicalPlan, Plan, PlanNode, ResolvedExpr, ResolvedFunction,
    partial_state_columns,
};
use proptest::prelude::*;

use super::partial_aggregate::{Row, physical, runtime, sorted, tables};
use super::run;
use super::tpch::Order;

fn resolved(r: ResolvedExpr) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(r)))
}

fn call_of(e: &Expr) -> Option<&ResolvedFunction> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => call_of(expr),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Some(f),
        _ => None,
    }
}

fn raw_type(f: &ResolvedFunction) -> krishiv_types::DataType {
    match f.args.first().map(|a| &a.node) {
        Some(ExprNode::Resolved(ResolvedExpr::Column(c))) => c.data_type.clone(),
        Some(ExprNode::Cast { to, .. }) => to.clone(),
        _ => krishiv_types::DataType::Long,
    }
}

/// `e` with its call replaced by `with`.
fn replaced(e: &Arc<Expr>, with: Arc<Expr>) -> Arc<Expr> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => resolved(ResolvedExpr::Alias {
            expr: replaced(expr, with),
            output: output.clone(),
        }),
        _ => with,
    }
}

/// How a finalisation stands in the output: as the item, or inside one.
#[derive(Clone, Copy)]
enum Shape {
    Whole,
    /// `CAST(finalize(..) AS <its type>)`: a nested finalisation.
    Nested,
}

/// `plan` with each grouped aggregate as a merged partial aggregate and a
/// projection finalising its states.
fn finalized(plan: &Plan, shape: Shape) -> Plan {
    let mut next = 1_u64 << 40;
    let top = Arc::clone(plan.root())
        .transform_down(&mut |p: Arc<LogicalPlan>| {
            let PlanNode::Aggregate {
                input,
                grouping: Grouping::GroupBy(keys),
                aggregates,
                unsorted_map_keys_from: _,
            } = &p.node
            else {
                return Ok::<_, Infallible>(p);
            };
            let mut calls = Vec::new();
            let mut states = Vec::new();
            let mut outputs = Vec::new();
            for e in aggregates {
                let Some(f) = call_of(e) else {
                    outputs.push(Arc::clone(e));
                    continue;
                };
                let raw = raw_type(f);
                let columns = partial_state_columns(f, &raw, AttrId(next)).unwrap();
                next += columns.len() as u64;
                let mut function = f.clone();
                function.args = Vec::new();
                let fin = resolved(ResolvedExpr::FinalizeState {
                    function: Box::new(function),
                    columns: columns
                        .iter()
                        .map(|c| resolved(ResolvedExpr::Column(c.clone())))
                        .collect(),
                    raw_type: raw,
                });
                let item = match shape {
                    Shape::Whole => fin,
                    Shape::Nested => Arc::new(Expr::new(ExprNode::Cast {
                        expr: fin,
                        to: f.data_type.clone(),
                        mode: krishiv_plan::CastMode::Legacy,
                    })),
                };
                outputs.push(replaced(e, item));
                calls.push(resolved(ResolvedExpr::Function(f.clone())));
                states.extend(columns);
            }
            let partial = Arc::new(LogicalPlan::new(PlanNode::PartialAggregate {
                input: Arc::clone(input),
                keys: keys.clone(),
                aggregates: calls,
                states,
                merged: true,
            }));
            Ok(Arc::new(LogicalPlan::new(PlanNode::Project {
                input: partial,
                exprs: outputs,
            })))
        })
        .unwrap();
    Plan::try_new(LogicalPlan::clone(&top)).unwrap()
}

const QUERY: &str = "SELECT f.k, count(f.i), count(*), sum(f.i), avg(f.i), sum(f.d), avg(f.d), \
                     min(f.i), max(f.d), min(f.s), max(f.s) FROM f GROUP BY f.k";

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]
    /// Fused (one breaker) and written out (partial, exchange, merge), the
    /// merged partial and its finalisation return the aggregate's rows.
    #[test]
    fn a_finalized_merged_partial_equals_the_aggregate(
        rows in prop::collection::vec(
            (
                0i64..12,
                prop::option::of(-1000i32..1000),
                prop::option::of(-100_000i128..100_000),
                prop::option::of(0u8..9),
            ),
            0..400,
        ),
    ) {
        let rows: Vec<Row> = rows;
        let rt = runtime();
        let dir = tempfile::tempdir().unwrap();
        let t = tables(dir.path(), &rows, &[], &rt);
        let plan = t.optimized(QUERY, Order::Defaults).unwrap();
        let want = sorted(&run(&physical(&t, &plan).unwrap()).unwrap());
        for shape in [Shape::Whole, Shape::Nested] {
            let fin = physical(&t, &finalized(&plan, shape)).unwrap();
            let text = fin.to_string();
            prop_assert!(text.contains("PartialMergeHashAggregate"), "{}", text);
            prop_assert!(text.contains("finalize("), "{}", text);
            prop_assert_eq!(sorted(&run(&fin).unwrap()), want.clone());
            let written = fin.with_worker(|w| w.with_fused_aggregates(false));
            prop_assert_eq!(sorted(&run(&written).unwrap()), want.clone());
        }
    }
}

/// A `FinalizeState` outside a projection item (here a filter's predicate)
/// is refused as an internal error (`INTERNAL_ERROR`), never evaluated without its reservation.
#[test]
fn a_finalize_state_in_a_filter_is_refused() {
    let rt = runtime();
    let dir = tempfile::tempdir().unwrap();
    let t = tables(dir.path(), &[(1, Some(1), Some(1), Some(1))], &[], &rt);
    let plan = t
        .optimized("SELECT f.k, sum(f.i) FROM f GROUP BY f.k", Order::Defaults)
        .unwrap();
    let fin = finalized(&plan, Shape::Whole);
    // The projection's finalisation as a filter over the partial aggregate.
    let root = Arc::clone(fin.root());
    let PlanNode::Project { input, exprs } = &root.node else {
        panic!("not a projection: {root:?}");
    };
    let fin_expr = exprs
        .iter()
        .find_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => Some(Arc::clone(expr)),
            _ => None,
        })
        .unwrap();
    let gt = ResolvedFunction {
        id: krishiv_plan::FunctionId::Builtin(krishiv_plan::Builtin::IsNotNull),
        kind: krishiv_plan::FunctionKind::Scalar,
        args: vec![fin_expr],
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: krishiv_types::DataType::Boolean,
        nullable: false,
        deterministic: true,
        ansi: None,
    };
    let filtered = Arc::new(LogicalPlan::new(PlanNode::Filter {
        input: Arc::clone(input),
        predicate: resolved(ResolvedExpr::Function(gt)),
    }));
    let plan = Plan::try_new(LogicalPlan::clone(&filtered)).unwrap();
    let err = physical(&t, &plan).map(|_| ()).unwrap_err();
    assert_eq!(err.error_class().name(), "INTERNAL_ERROR", "{err}");
}

/// A `FinalizeState` whose call the analyzer typed other than its final step
/// computes (here `sum(i)` typed `BOOLEAN`) is refused as an internal error
/// (`INTERNAL_ERROR`), as the final aggregate refuses it.
#[test]
fn a_finalize_state_of_the_wrong_type_is_refused() {
    let rt = runtime();
    let dir = tempfile::tempdir().unwrap();
    let t = tables(dir.path(), &[(1, Some(1), Some(1), Some(1))], &[], &rt);
    let plan = t
        .optimized("SELECT f.k, sum(f.i) FROM f GROUP BY f.k", Order::Defaults)
        .unwrap();
    let fin = finalized(&plan, Shape::Whole);
    let root = Arc::clone(fin.root());
    let PlanNode::Project { input, exprs } = &root.node else {
        panic!("not a projection: {root:?}");
    };
    let retyped: Vec<Arc<Expr>> = exprs
        .iter()
        .map(|e| {
            let ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) = &e.node else {
                return Arc::clone(e);
            };
            let ExprNode::Resolved(ResolvedExpr::FinalizeState {
                function,
                columns,
                raw_type,
            }) = &expr.node
            else {
                return Arc::clone(e);
            };
            let mut function = function.clone();
            function.data_type = krishiv_types::DataType::Boolean;
            replaced(
                e,
                resolved(ResolvedExpr::FinalizeState {
                    function,
                    columns: columns.clone(),
                    raw_type: raw_type.clone(),
                }),
            )
        })
        .collect();
    assert_ne!(&retyped, exprs, "no finalisation to retype");
    let project = LogicalPlan::new(PlanNode::Project {
        input: Arc::clone(input),
        exprs: retyped,
    });
    let plan = Plan::try_new(project).unwrap();
    let err = physical(&t, &plan).map(|_| ()).unwrap_err();
    assert_eq!(err.error_class().name(), "INTERNAL_ERROR", "{err}");
    assert!(
        err.to_string().contains("where the analyzer typed"),
        "{err}"
    );
}
