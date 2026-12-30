// SPDX-License-Identifier: Apache-2.0
//! AI function calls: how the planner takes them out of expressions, and what `EXPLAIN` shows.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use krishiv_ai_sdk::{
    CallContext, Capabilities, CompleteBatch, Completion, EmbedBatch, Embedding, ModelProvider,
    ModelRef, Outcome, ProviderError, TokenBatch, TokenUsage,
};
use krishiv_exec::ai_eval::{AiLimits, AiRuntime, ResolvedModel};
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

/// The prompts that running `sql` sends to the model, in order.
fn sent(sql: &str) -> Vec<String> {
    let mut plan = plan_ai(sql).unwrap();
    let provider = Arc::new(Recording::default());
    plan.worker = plan.worker.with_ai(Arc::new(Models {
        provider: Arc::clone(&provider),
        permits: Arc::new(tokio::sync::Semaphore::new(4)),
    }));
    run(&plan).unwrap();
    let mut sent = provider.prompts.lock().unwrap().clone();
    sent.sort();
    sent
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
    // `b` is 0, 10, .. 90; `x` is `b` with a NULL at 60.
    let x = "nullif(b, 60)";
    let above: &[u8] = &[7, 8, 9];
    let not_true: &[u8] = &[0, 1, 2, 3, 4, 5, 6];
    for (sql, rows) in [
        (format!("CASE WHEN {x} > 50 THEN upper(s) END"), above),
        (format!("if({x} > 50, upper(s), s)"), above),
        // AND asks its right side unless the left is false, so for NULL too.
        (format!("{x} > 50 AND upper(s) = 'x'"), &[6, 7, 8, 9]),
        // OR asks its right side unless the left is true.
        (format!("{x} > 50 OR upper(s) = 'x'"), not_true),
        (
            format!("coalesce(if({x} > 50, s, NULL), upper(s))"),
            not_true,
        ),
    ] {
        let sql = format!("SELECT {sql} FROM t");
        let lines = explained(&sql);
        let ai = ai_lines(&lines);
        assert_eq!(ai.len(), 1, "{sql}\n{lines:#?}");
        assert!(ai[0].contains(" WHEN "), "{sql}: {}", ai[0]);
        let expected: Vec<String> = rows.iter().map(|row| format!("s{row}")).collect();
        assert_eq!(sent(&sql), expected, "{sql}");
    }
}

/// `coalesce` puts its first argument in the guard of the next one, whatever its type.
#[test]
fn a_random_first_argument_of_coalesce_keeps_its_type() {
    // `rand() > 2.0` is never true, so the first argument is NULL on every row.
    let first = "coalesce(if(rand() > 2.0, s, NULL), upper(s))";
    for (sql, rows) in [
        (first.to_owned(), 0..10),
        (format!("CASE WHEN b > 50 THEN {first} END"), 6..10),
    ] {
        let sql = format!("SELECT {sql} FROM t");
        let expected: Vec<String> = rows.map(|row| format!("s{row}")).collect();
        assert_eq!(sent(&sql), expected, "{sql}");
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

/// A model that answers a prompt with it in capitals, and keeps every prompt it
/// was sent.
#[derive(Debug, Default)]
struct Recording {
    prompts: Mutex<Vec<String>>,
}

#[async_trait]
impl ModelProvider for Recording {
    fn id(&self) -> &str {
        "recording"
    }

    fn capabilities(&self, _: &ModelRef) -> Capabilities {
        let mut capabilities = Capabilities::default();
        capabilities.complete = true;
        capabilities
    }

    async fn complete(
        &self,
        batch: CompleteBatch,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        self.prompts
            .lock()
            .unwrap()
            .extend(batch.prompts.iter().cloned());
        Ok(batch
            .prompts
            .iter()
            .map(|p| Ok(Completion::new(p.to_uppercase(), TokenUsage::default())))
            .collect())
    }

    async fn embed(
        &self,
        _: EmbedBatch,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        unreachable!("the query only completes")
    }

    async fn count_tokens(
        &self,
        _: TokenBatch,
        _: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        unreachable!("the query only completes")
    }
}

#[derive(Debug)]
struct Models {
    provider: Arc<Recording>,
    permits: Arc<tokio::sync::Semaphore>,
}

impl AiRuntime for Models {
    fn resolve(&self, model: &str) -> krishiv_exec::Result<ResolvedModel> {
        let provider = Arc::clone(&self.provider) as Arc<dyn ModelProvider>;
        Ok(ResolvedModel::new(ModelRef::new(model, model), provider))
    }

    fn limits(&self) -> AiLimits {
        AiLimits::default()
    }

    fn session_permits(&self) -> Arc<tokio::sync::Semaphore> {
        Arc::clone(&self.permits)
    }
}

#[test]
fn a_row_a_branch_skips_is_neither_cast_nor_sent() {
    // The cast fails on every `s`, so it must run only where `if` gives '1'.
    let cast = "CAST(if(b <= 50, s, '1') AS INT)";
    let all_rows = plan_ai(&format!("SELECT upper(s), {cast} FROM t")).unwrap();
    assert!(run(&all_rows).is_err(), "ANSI casts are on");

    let sql =
        format!("SELECT CASE WHEN b <= 50 THEN 'low' WHEN {cast} = 1 THEN upper(s) END FROM t");
    assert_eq!(sent(&sql), ["s6", "s7", "s8", "s9"]);
}
