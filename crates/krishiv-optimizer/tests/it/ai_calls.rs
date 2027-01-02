// SPDX-License-Identifier: Apache-2.0
//! A model call costs money and may answer differently each time, so no rule
//! may copy one, merge two equal ones, or run one on rows the query dropped.
//! Every case is run with `upper` too, which shows the rule does fire there.

use std::sync::Arc;

use krishiv_optimizer::optimize;
use krishiv_plan::{AiCall, AiFunction, Expr, ExprNode, LogicalPlan, Plan, ResolvedExpr, ai_call};

use crate::support;

/// `sql` resolved, with every `upper(x)` turned into `ai_complete(x)`.
fn with_calls(sql: &str) -> Plan {
    let plan = support::resolve(sql, &support::ctx());
    let mut replaced = 0;
    let root = Arc::clone(plan.root())
        .transform_up(&mut |node: Arc<LogicalPlan>| {
            node.map_expressions(|e| {
                e.transform_up(&mut |e: Arc<Expr>| {
                    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
                        return Ok::<_, std::convert::Infallible>(e);
                    };
                    if f.id.name() != "upper" {
                        return Ok(e);
                    }
                    replaced += 1;
                    let call = AiCall::new(AiFunction::Complete, "m")
                        .over(f.args.clone(), f.data_type.clone());
                    Ok(Arc::new(Expr::new(ExprNode::Resolved(
                        ResolvedExpr::Function(call),
                    ))))
                })
            })
        })
        .unwrap();
    assert!(replaced > 0, "no stand-in in {sql}");
    Plan::try_new(root).unwrap()
}

/// How often the optimised plan of `sql` calls the model, and `upper` in the
/// same query without the replacement.
fn counts(sql: &str) -> (usize, usize, String) {
    let ai = optimize(&with_calls(sql)).unwrap().root().to_string();
    let plain = optimize(&support::resolve(sql, &support::ctx())).unwrap();
    let plain = plain.root().to_string().matches("upper(").count();
    (ai.matches("ai_complete").count(), plain, ai)
}

#[test]
fn two_equal_calls_stay_two() {
    let (ai, plain, text) =
        counts("SELECT concat(upper(b), 'x') AS p, concat(upper(b), 'y') AS q FROM t");
    assert_eq!((ai, plain), (2, 1), "{text}");
}

#[test]
fn a_call_read_twice_is_not_copied() {
    let (ai, plain, text) = counts(
        "SELECT concat(m, 'x') AS p, concat(m, 'y') AS q FROM (SELECT upper(b) AS m FROM t)",
    );
    assert_eq!((ai, plain), (1, 1), "{text}");
}

#[test]
fn a_filter_over_a_call_does_not_repeat_it() {
    let (ai, _, text) = counts("SELECT m FROM (SELECT upper(b) AS m FROM t) WHERE m = 'x'");
    assert_eq!(ai, 1, "{text}");
}

#[test]
fn a_filter_with_a_call_keeps_one() {
    let (ai, _, text) = counts("SELECT a FROM t WHERE upper(b) = 'x' AND a = 1");
    assert_eq!(ai, 1, "{text}");
}

#[test]
fn a_definition_with_a_call_is_not_inlined_per_reader() {
    let (ai, _, text) = counts(
        "WITH m AS (SELECT a, upper(b) AS r FROM t) \
         SELECT x.r, y.r FROM m x JOIN m y ON x.a = y.a",
    );
    assert!(text.contains("CteRef"), "{text}");
    // A reference prints its definition, so each reader shows the one call.
    assert_eq!(ai, text.matches("CteRef").count(), "{text}");
}

#[test]
fn an_unread_call_is_dropped() {
    let (ai, plain, text) = counts("SELECT a FROM (SELECT a, upper(b) AS m FROM t)");
    assert_eq!((ai, plain), (0, 0), "{text}");
}

#[test]
fn the_stand_in_is_a_call() {
    let mut found = 0;
    with_calls("SELECT upper(b) FROM t")
        .root()
        .for_each_expr(&mut |e| {
            fn walk(e: &Expr, found: &mut usize) {
                *found += usize::from(ai_call(e).is_some());
                e.for_each_child(&mut |c| walk(c, found));
            }
            walk(e, &mut found);
        });
    assert_eq!(found, 1);
}
