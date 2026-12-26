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
    for sql in [
        "SELECT CASE WHEN b > 50 THEN upper(s) END FROM t",
        "SELECT if(b > 50, upper(s), s) FROM t",
        "SELECT b > 50 AND upper(s) = 'x' FROM t",
        "SELECT b > 50 OR upper(s) = 'x' FROM t",
        "SELECT coalesce(if(b > 50, s, NULL), upper(s)) FROM t",
    ] {
        let lines = explained(sql);
        let ai = ai_lines(&lines);
        assert_eq!(ai.len(), 1, "{sql}\n{lines:#?}");
        assert!(ai[0].contains(" WHEN "), "{sql}: {}", ai[0]);
    }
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

#[test]
fn explain_shows_how_many_rows_a_call_may_be_made_for() {
    for (sql, rows) in [
        ("SELECT a, upper(s) FROM t", 10),
        ("SELECT upper(s) FROM (SELECT s FROM t LIMIT 3)", 3),
    ] {
        let lines = explained(sql);
        let ai = ai_lines(&lines);
        assert!(
            ai[0].contains(&format!("up to about {rows} rows")),
            "{sql}: {lines:#?}"
        );
    }
}

#[test]
fn explain_shows_no_row_count_it_does_not_know() {
    let mut env = env();
    let (schema, batches) = table(10);
    env.tables = Arc::new(MemoryTables::new().with_table(
        &["spark_catalog", "default", "t"],
        Arc::new(Bare(MemoryTable::new(schema, batches))),
    ));
    let plan = with_calls(&env.analyze("SELECT upper(s) FROM t"));
    let plan = krishiv_optimizer::optimize(&plan).unwrap();
    let text = env
        .runnable(DefaultPlanner.plan(&plan, &env.cx()).unwrap())
        .to_string();
    assert!(text.contains("AiEval"), "{text}");
    assert!(!text.contains("up to about"), "{text}");
}
