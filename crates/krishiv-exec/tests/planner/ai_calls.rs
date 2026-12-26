// SPDX-License-Identifier: Apache-2.0
//! AI function calls: how the planner takes them out of expressions, and what `EXPLAIN` shows.

use std::sync::Arc;

use krishiv_plan::{AiCall, AiFunction, Expr, ExprNode, LogicalPlan, Plan, ResolvedExpr};

use super::*;

/// `plan` with every `upper(x)` replaced by an AI call on `x`: no SQL function makes an AI call yet.
fn with_calls(plan: &Plan) -> Plan {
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
    assert!(replaced > 0, "no upper() in the plan");
    Plan::try_new(root).unwrap()
}

fn plan_ai(sql: &str) -> Result<Runnable, KrishivError> {
    let env = env();
    let plan = krishiv_optimizer::optimize(&with_calls(&env.analyze(sql))).unwrap();
    Ok(env.runnable(DefaultPlanner.plan(&plan, &env.cx())?))
}

/// The lines of the `EXPLAIN` tree, the root first.
fn explained(sql: &str) -> Vec<String> {
    let plan = plan_ai(sql).unwrap();
    plan.to_string().lines().map(str::to_owned).collect()
}

fn ai_lines(lines: &[String]) -> Vec<&String> {
    lines.iter().filter(|l| l.contains("AiEval")).collect()
}

/// The first line that holds `text`.
fn at(lines: &[String], text: &str) -> usize {
    let found = lines.iter().position(|l| l.contains(text));
    found.unwrap_or_else(|| panic!("no {text} in\n{}", lines.join("\n")))
}

#[track_caller]
fn refused(sql: &str, text: &str) {
    let Err(error) = plan_ai(sql) else {
        panic!("{sql} was planned")
    };
    assert!(error.to_string().contains(text), "{error}");
}

#[test]
fn a_projected_call_is_one_node_without_a_guard() {
    let lines = explained("SELECT a, upper(s) FROM t");
    let ai = ai_lines(&lines);
    assert_eq!(ai.len(), 1, "{lines:#?}");
    assert!(ai[0].contains(" AS aiCall0"), "{}", ai[0]);
    assert!(!ai[0].contains(" WHEN "), "{}", ai[0]);
}

#[test]
fn two_equal_calls_stay_two() {
    let lines = explained("SELECT upper(s) x, upper(s) y FROM t");
    let ai = ai_lines(&lines);
    assert_eq!(ai.len(), 1, "{lines:#?}");
    assert!(
        ai[0].contains("aiCall0") && ai[0].contains("aiCall1"),
        "{}",
        ai[0]
    );
}

#[test]
fn a_call_in_a_branch_carries_its_condition() {
    let guards = [
        "SELECT CASE WHEN b > 50 THEN upper(s) END FROM t",
        "SELECT if(b > 50, upper(s), s) FROM t",
        "SELECT b > 50 AND upper(s) = 'x' FROM t",
        "SELECT b > 50 OR upper(s) = 'x' FROM t",
        "SELECT coalesce(if(b > 50, s, NULL), upper(s)) FROM t",
    ]
    .map(|sql| {
        let lines = explained(sql);
        let ai = ai_lines(&lines);
        assert_eq!(ai.len(), 1, "{sql}\n{lines:#?}");
        let (_, guard) = ai[0]
            .split_once(" WHEN ")
            .unwrap_or_else(|| panic!("{sql}: no guard in {}", ai[0]));
        assert!(guard.contains("50"), "{sql}: {guard}");
        guard.to_owned()
    });
    // `ai_guard`'s own tests compare each guard with Spark's evaluation row by row. Here: the right one is in the plan.
    let [case, if_, and, or, coalesce] = guards;
    assert_eq!(case, if_);
    assert_ne!(or, case, "OR calls where the condition is not true");
    assert_ne!(or, and, "OR calls where the condition is not true");
    assert_ne!(
        coalesce, case,
        "coalesce calls where the first argument is NULL"
    );
}

#[test]
fn a_random_condition_is_computed_once_below_the_call() {
    let lines = explained("SELECT CASE WHEN rand() > 0.5 THEN upper(s) END AS r FROM t");
    let ai = at(&lines, "AiEval");
    assert!(lines[ai].contains(" WHEN "), "{}", lines[ai]);
    let random: Vec<_> = (0..lines.len())
        .filter(|i| lines[*i].contains("rand("))
        .collect();
    assert_eq!(random.len(), 1, "{lines:#?}");
    assert!(random[0] > ai, "{lines:#?}");
}

#[test]
fn a_nested_random_condition_is_computed_only_where_the_outer_one_is_true() {
    let lines = explained(
        "SELECT CASE WHEN rand() > 0.5 THEN CASE WHEN rand() > 0.2 THEN upper(s) END END AS r FROM t",
    );
    let ai = at(&lines, "AiEval");
    let random: Vec<_> = (0..lines.len())
        .filter(|i| lines[*i].contains("rand("))
        .collect();
    let [inner, outer] = random[..] else {
        panic!("two steps draw one value each\n{lines:#?}")
    };
    assert!(ai < inner && inner < outer, "{lines:#?}");
    assert!(
        lines[inner].contains("0.2") && lines[outer].contains("0.5"),
        "{lines:#?}"
    );
    let guarded = |i: usize| lines[i].contains("WHEN") || lines[i].contains("when(");
    assert!(guarded(inner), "{}", lines[inner]);
    assert!(!guarded(outer), "{}", lines[outer]);
}

#[test]
fn the_plain_part_of_a_filter_runs_before_the_call() {
    let lines = explained("SELECT a FROM t WHERE upper(s) = 'x' AND b > 50");
    let ai = at(&lines, "AiEval");
    assert_eq!(ai_lines(&lines).len(), 1, "{lines:#?}");
    let plain = lines.iter().rposition(|l| l.contains("50")).unwrap();
    assert!(plain > ai, "{lines:#?}");
}

#[test]
fn a_call_over_a_call_runs_in_a_second_step() {
    let lines = explained("SELECT upper(upper(s)) FROM t");
    assert_eq!(ai_lines(&lines).len(), 2, "{lines:#?}");
}

#[test]
fn sorts_and_aggregates_read_the_answer() {
    for (sql, above) in [
        ("SELECT a FROM t ORDER BY upper(s)", "Sort"),
        ("SELECT max(upper(s)) FROM t", "Aggregate"),
        (
            "SELECT upper(s), count(*) FROM t GROUP BY upper(s)",
            "Aggregate",
        ),
    ] {
        let lines = explained(sql);
        assert!(
            at(&lines, above) < at(&lines, "AiEval"),
            "{sql}\n{lines:#?}"
        );
    }
}

#[test]
fn an_outer_join_calls_on_one_side_below_the_join() {
    let lines =
        explained("SELECT l.a, r.b FROM t l LEFT JOIN t r ON l.b = r.b AND upper(r.s) = 'x'");
    assert_eq!(ai_lines(&lines).len(), 1, "{lines:#?}");
    assert!(at(&lines, "Join") < at(&lines, "AiEval"), "{lines:#?}");
}

#[test]
fn an_outer_join_refuses_a_call_over_both_sides() {
    refused(
        "SELECT l.a FROM t l LEFT JOIN t r ON l.b = r.b AND upper(concat(l.s, r.s)) = 'x'",
        "both sides of an outer, semi or anti join",
    );
}

#[test]
fn a_subquery_in_the_arguments_is_refused() {
    refused(
        "SELECT upper((SELECT max(s) FROM t)) FROM t",
        "a subquery in the arguments of an AI function",
    );
}
