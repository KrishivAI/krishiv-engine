// SPDX-License-Identifier: Apache-2.0
//! The physical plan of an incremental refresh: which operator each node of ΔQ becomes, over which columns.

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysNode, PhysicalPlan};
use krishiv_exec::planner::plan_incremental;
use krishiv_optimizer::Options;
use krishiv_optimizer::ivm::{IvmOptions, Rewrite, incrementalize};
use krishiv_plan::ivm::IvmPlan;

use super::{Env, env};

fn delta(env: &Env, sql: &str) -> IvmPlan {
    delta_with(env, sql, &IvmOptions::default())
}

fn delta_with(env: &Env, sql: &str, options: &IvmOptions) -> IvmPlan {
    let plan = env.analyze(sql);
    let plan = krishiv_optimizer::optimize_with_options(
        &plan,
        &krishiv_optimizer::NoStatistics,
        &Options::for_incremental(),
    )
    .unwrap();
    match incrementalize(&plan, options).unwrap() {
        Rewrite::Incremental(inc) => inc.delta().clone(),
        other => panic!("{sql}: {other:?}"),
    }
}

fn plan(env: &Env, sql: &str) -> Result<PhysicalPlan, KrishivError> {
    plan_incremental(&delta(env, sql), &env.cx())
}

fn planned(env: &Env, sql: &str) -> PhysicalPlan {
    plan(env, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// `node` and the nodes below it that keep state or read a source, top down, left to right. Constant rows do neither.
fn operators<'a>(node: &'a PhysNode, out: &mut Vec<&'a PhysNode>) {
    match node {
        PhysNode::Project { input, .. }
        | PhysNode::Filter { input, .. }
        | PhysNode::Generate { input, .. }
        | PhysNode::Expand { input, .. } => operators(input, out),
        PhysNode::Union { inputs } => inputs.iter().for_each(|i| operators(i, out)),
        PhysNode::StreamDeltaScan(_) => out.push(node),
        PhysNode::OneRow | PhysNode::Range(_) => {}
        PhysNode::StreamIncAggregate(p) | PhysNode::StreamRecomputeGroups(p) => {
            out.push(node);
            operators(&p.input, out);
        }
        PhysNode::StreamDistinct(p) => {
            out.push(node);
            operators(&p.input, out);
        }
        PhysNode::StreamWindow(p) => {
            out.push(node);
            operators(&p.input, out);
        }
        PhysNode::StreamTopN(p) => {
            out.push(node);
            operators(&p.input, out);
        }
        PhysNode::StreamDeltaJoin(p) => {
            out.push(node);
            p.inputs.iter().for_each(|i| operators(&i.input, out));
        }
        PhysNode::StreamMatchJoin(p) => {
            out.push(node);
            p.inputs.iter().for_each(|i| operators(&i.input, out));
        }
        PhysNode::StreamAsOfJoin(p) => {
            out.push(node);
            p.inputs.iter().for_each(|i| operators(&i.input, out));
        }
        // The term is run by the operator itself.
        PhysNode::StreamDeltaLoop(p) => {
            out.push(node);
            p.inputs.iter().for_each(|i| operators(i, out));
        }
        other => panic!("not in a change plan: {other:?}"),
    }
}

/// The names of [`operators`], with their operator ids.
fn shape(plan: &PhysicalPlan) -> Vec<String> {
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    nodes
        .into_iter()
        .map(|n| match n {
            PhysNode::StreamIncAggregate(p) => format!("inc-aggregate {}", p.operator_id.0),
            PhysNode::StreamRecomputeGroups(p) => format!("recompute {}", p.operator_id.0),
            PhysNode::StreamDistinct(p) => format!("distinct {}", p.operator_id.0),
            PhysNode::StreamDeltaJoin(p) => format!("delta-join {}", p.operator_id.0),
            PhysNode::StreamMatchJoin(p) => format!("match-join {}", p.operator_id.0),
            PhysNode::StreamAsOfJoin(p) => format!("as-of-join {}", p.operator_id.0),
            PhysNode::StreamDeltaLoop(p) => format!("delta-loop {}", p.operator_id.0),
            PhysNode::StreamWindow(p) => format!("window {}", p.operator_id.0),
            PhysNode::StreamTopN(p) => format!("top-n {}", p.operator_id.0),
            _ => "scan".to_owned(),
        })
        .collect()
}

fn columns(plan: &PhysicalPlan) -> Vec<String> {
    plan.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// The ids in [`shape`] are the ones the checkpoint root knows the operators by. A delta join keeps the state of its
/// arranged inputs under its own id.
fn assert_ids(env: &Env, sql: &str) {
    let delta = delta(env, sql);
    let known: Vec<u32> = delta
        .operator_ids()
        .unwrap()
        .into_iter()
        .filter(|(_, n)| match n.op().name() {
            "Arrange" => false,
            "DeltaJoin" => true,
            _ => n.op().is_stateful(),
        })
        .map(|(id, _)| id)
        .collect();
    let mut planned: Vec<u32> = shape(&planned(env, sql))
        .iter()
        .filter_map(|s| s.split(' ').nth(1)?.parse().ok())
        .collect();
    planned.sort_unstable();
    assert_eq!(planned, known, "{sql}");
}

#[test]
fn a_filter_and_a_projection_stay_over_the_change_scan() {
    let env = env();
    let plan = planned(&env, "SELECT b + 1 AS c, s FROM t WHERE a > 2");
    assert_eq!(shape(&plan), ["scan"]);
    assert_eq!(columns(&plan), ["c", "s"]);
}

#[test]
fn an_aggregate_is_one_phase_over_its_input() {
    let env = env();
    let sql = "SELECT a, count(*) AS n, sum(b) AS total FROM t GROUP BY a";
    let plan = planned(&env, sql);
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    let [
        PhysNode::StreamIncAggregate(p),
        PhysNode::StreamDeltaScan(_),
    ] = nodes[..]
    else {
        panic!("{plan}");
    };
    assert_eq!(p.aggregate.group_by.len(), 1);
    assert_eq!(p.aggregate.aggregates.len(), 2);
    assert_eq!(p.aggregate.sorted_key, None);
    assert_eq!(columns(&plan), ["a", "n", "total"]);
    assert!(plan.to_string().contains("StreamIncAggregate"), "{plan}");
    assert!(!plan.to_string().contains("HashAggregate"), "{plan}");
    assert_ids(&env, sql);
}

#[test]
fn a_minimum_recomputes_its_groups() {
    let env = env();
    let sql = "SELECT a, max(s) AS last FROM t GROUP BY a";
    let plan = planned(&env, sql);
    assert!(shape(&plan)[0].starts_with("recompute "), "{plan}");
    assert_ids(&env, sql);
}

#[test]
fn a_distinct_call_stays_in_its_aggregate() {
    let env = env();
    for (sql, operator, flags) in [
        (
            "SELECT a, count(DISTINCT b) AS d, count(*) AS n FROM t GROUP BY a",
            "inc-aggregate ",
            [true, false],
        ),
        (
            "SELECT count(DISTINCT b) AS d, max(s) AS last FROM t",
            "recompute ",
            [true, false],
        ),
    ] {
        let plan = planned(&env, sql);
        let mut nodes = Vec::new();
        operators(plan.root(), &mut nodes);
        let (PhysNode::StreamIncAggregate(p) | PhysNode::StreamRecomputeGroups(p)) = nodes[0]
        else {
            panic!("{plan}");
        };
        assert!(shape(&plan)[0].starts_with(operator), "{plan}");
        assert_eq!(p.aggregate.distinct, flags, "{sql}");
        assert_ids(&env, sql);
    }
}

#[test]
fn distinct_rows_and_keys_without_a_call_are_counted() {
    let env = env();
    for sql in [
        "SELECT DISTINCT a, s FROM t",
        "SELECT a + 1 AS x, a + 1 AS y, s FROM t GROUP BY a + 1, s",
    ] {
        let plan = planned(&env, sql);
        let mut nodes = Vec::new();
        operators(plan.root(), &mut nodes);
        let [PhysNode::StreamDistinct(p), PhysNode::StreamDeltaScan(_)] = nodes[..] else {
            panic!("{plan}");
        };
        assert_eq!((&p.keys[..], &p.args[..]), (&[0, 1][..], &[][..]), "{sql}");
        assert_ids(&env, sql);
    }
}

#[test]
fn joins_on_one_key_are_one_operator() {
    let env = env();
    let from = "FROM t x JOIN t y ON x.a = y.a JOIN t z ON y.a = z.a WHERE x.b < z.b";
    let sql = &format!("SELECT * {from}");
    let plan = planned(&env, sql);
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    let PhysNode::StreamDeltaJoin(p) = nodes[0] else {
        panic!("{plan}");
    };
    assert_eq!(p.inputs.len(), 3, "{plan}");
    assert_eq!(p.null_safe, [false]);
    let residual = p.residual.as_ref().map_or(0, |r| r.conjuncts.len());
    assert_eq!(residual, 1, "{plan}");
    assert_eq!(columns(&plan), ["a", "b", "s"].repeat(3));
    assert_ids(&env, sql);
    // The projection that drops an unread column stands between the joins, and the rewrite merges only a join
    // directly below another.
    let sql = &format!("SELECT x.b, y.s, z.b AS zb {from}");
    let plan = planned(&env, sql);
    let joins = shape(&plan)
        .iter()
        .filter(|s| s.starts_with("delta-join"))
        .count();
    assert_eq!(joins, 2, "{plan}");
    assert_eq!(columns(&plan), ["b", "s", "zb"]);
    assert_ids(&env, sql);
}

#[test]
fn a_null_safe_key_is_marked() {
    let env = env();
    let plan = planned(
        &env,
        "SELECT x.b, y.s FROM t x JOIN t y ON x.a <=> y.a AND x.b = y.b",
    );
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    let PhysNode::StreamDeltaJoin(p) = nodes[0] else {
        panic!("{plan}");
    };
    let mut safe = p.null_safe.clone();
    safe.sort_unstable();
    assert_eq!(safe, [false, true]);
}

#[test]
fn a_computed_key_is_not_an_output() {
    let env = env();
    let plan = planned(&env, "SELECT x.b, y.s FROM t x JOIN t y ON x.a + 1 = y.a");
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    let PhysNode::StreamDeltaJoin(p) = nodes[0] else {
        panic!("{plan}");
    };
    assert!(
        p.inputs
            .iter()
            .any(|i| i.keys.iter().any(|k| !i.projection.contains(k))),
        "{plan}"
    );
}

#[test]
fn an_outer_join_pads_the_other_side() {
    let env = env();
    let sql = "SELECT x.b, y.s FROM t x LEFT JOIN t y ON x.a = y.a AND x.b < y.b";
    let plan = planned(&env, sql);
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    let PhysNode::StreamMatchJoin(p) = nodes[0] else {
        panic!("{plan}");
    };
    assert_eq!(p.join_type, krishiv_exec::JoinType::LeftOuter);
    assert!(p.residual.is_some());
    // `b` and `s` are NOT NULL in the table.
    let nullable: Vec<bool> = plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.is_nullable())
        .collect();
    assert_eq!(nullable, [false, true]);
    assert_ids(&env, sql);
}

#[test]
fn a_semi_join_gives_the_left_side() {
    let env = env();
    let sql = "SELECT b FROM t x LEFT SEMI JOIN t y ON x.a = y.a";
    let plan = planned(&env, sql);
    assert!(shape(&plan)[0].starts_with("match-join "), "{plan}");
    assert_eq!(columns(&plan), ["b"]);
    assert_ids(&env, sql);
}

#[test]
fn an_aggregate_over_a_join_keeps_both_states() {
    let env = env();
    let sql = "SELECT y.s, count(*) AS n FROM t x JOIN t y ON x.a = y.a GROUP BY y.s";
    let names: Vec<String> = shape(&planned(&env, sql))
        .iter()
        .map(|s| s.split(' ').next().unwrap().to_owned())
        .collect();
    assert_eq!(names, ["inc-aggregate", "delta-join", "scan", "scan"]);
    assert_ids(&env, sql);
}

#[test]
fn a_union_is_planned_over_the_changes_of_its_inputs() {
    let env = env();
    let sql = "SELECT a FROM t UNION ALL SELECT a + 1 FROM t WHERE b > 2";
    let union = planned(&env, sql);
    assert_eq!(shape(&union), ["scan", "scan"]);
    assert_eq!(columns(&union), ["a"]);
    let sql = "SELECT k, count(*) AS n FROM (SELECT a AS k FROM t UNION ALL SELECT DISTINCT b FROM t) GROUP BY k";
    let names: Vec<String> = shape(&planned(&env, sql))
        .iter()
        .map(|s| s.split(' ').next().unwrap().to_owned())
        .collect();
    assert_eq!(names, ["inc-aggregate", "scan", "distinct", "scan"]);
    assert_ids(&env, sql);
}

#[test]
fn grouping_sets_and_generators_keep_no_state_of_their_own() {
    let env = env();
    for sql in [
        "SELECT a, b, count(*) AS n FROM t GROUP BY ROLLUP(a, b)",
        "SELECT x, count(*) AS n FROM (SELECT explode(array(a, b)) AS x FROM t) GROUP BY x",
    ] {
        let plan = planned(&env, sql);
        let shape = shape(&plan);
        assert_eq!(shape.len(), 2, "{sql}: {plan}");
        assert!(shape[0].starts_with("inc-aggregate"), "{sql}: {plan}");
        assert_ids(&env, sql);
    }
}

/// The view's own table serves a declared key: the refresh runs the same operators under the same ids.
#[test]
fn a_declared_key_changes_no_operator() {
    let env = env();
    let sql = "SELECT a, count(*) AS n, sum(b) AS total FROM t GROUP BY a";
    let keyed = delta_with(&env, sql, &IvmOptions::default().with_primary_key(vec![0]));
    assert_ne!(keyed, delta(&env, sql));
    let (keyed, plain) = (
        plan_incremental(&keyed, &env.cx()).unwrap(),
        planned(&env, sql),
    );
    assert_eq!(shape(&keyed), shape(&plain));
    assert_eq!(columns(&keyed), columns(&plain));
}

#[test]
fn a_window_sorts_its_partitions_itself() {
    let env = env();
    let sql = "SELECT a, b, sum(b) OVER (PARTITION BY a ORDER BY b) AS s FROM t";
    let plan = planned(&env, sql);
    assert_eq!(columns(&plan), ["a", "b", "s"]);
    assert_ids(&env, sql);
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    let PhysNode::StreamWindow(window) = nodes[0] else {
        panic!("{plan}");
    };
    assert_eq!(nodes.len(), 2, "{plan}");
    assert_eq!((window.partition_by.len(), window.order_by.len()), (1, 1));
    assert!(window.retracts && window.time.is_none());
    assert_eq!(window.fault(), None);
    let text = plan.to_string();
    assert!(
        text.contains("StreamWindow") && !text.contains("Sort"),
        "{text}"
    );
}

/// The first rows are a top-N; a range that starts later, or never ends, numbers the whole input.
#[test]
fn a_limit_keeps_the_first_rows_or_numbers_them_all() {
    let env = env();
    for (range, operator) in [
        ("LIMIT 3", "top-n"),
        ("LIMIT 3 OFFSET 2", "window"),
        ("OFFSET 2", "window"),
    ] {
        let sql = format!("SELECT a, b FROM t ORDER BY b DESC, a {range}");
        let plan = planned(&env, &sql);
        let shape = shape(&plan);
        assert_eq!(shape.len(), 2, "{sql}: {plan}");
        assert!(shape[0].starts_with(operator), "{sql}: {plan}");
        assert_eq!(columns(&plan), ["a", "b"], "{sql}");
        assert_ids(&env, &sql);
    }
}

/// A cross join, a join on an inequality and a comparison with a scalar subquery: one delta join of two inputs
/// without a key. An `ON` condition is left to it whole; a comparison in `WHERE` stays a filter above it.
#[test]
fn a_join_without_an_equality_has_no_key() {
    let env = env();
    for (sql, conjuncts) in [
        ("SELECT x.b, y.s FROM t x CROSS JOIN t y", 0),
        ("SELECT x.b, y.s FROM t x JOIN t y ON x.b < y.b", 1),
        ("SELECT b FROM t WHERE b > (SELECT avg(b) FROM t)", 0),
    ] {
        let plan = planned(&env, sql);
        let mut nodes = Vec::new();
        operators(plan.root(), &mut nodes);
        let PhysNode::StreamDeltaJoin(p) = nodes[0] else {
            panic!("{sql}: {plan}");
        };
        assert_eq!(p.inputs.len(), 2, "{sql}: {plan}");
        assert!(p.null_safe.is_empty(), "{sql}: {plan}");
        assert!(p.inputs.iter().all(|i| i.keys.is_empty()), "{sql}: {plan}");
        let residual = p.residual.as_ref().map_or(0, |r| r.conjuncts.len());
        assert_eq!(residual, conjuncts, "{sql}: {plan}");
        assert_ids(&env, sql);
    }
}

/// Its `=` conjuncts are its keys and the rest is left to it; the value and the ties are no output.
#[test]
fn an_as_of_join_keeps_its_value_and_its_ties() {
    let env = env();
    let on = "ON x.a = y.a AND x.b < y.b";
    for (sql, forward, allow_exact, left_outer, keys, residual) in [
        (
            format!("ASOF JOIN t y MATCH_CONDITION (x.b >= y.b) {on}"),
            false,
            true,
            false,
            1,
            1,
        ),
        (
            "LEFT ASOF JOIN t y MATCH_CONDITION (x.b > y.b) ON x.a = y.a".to_owned(),
            false,
            false,
            true,
            1,
            0,
        ),
        (
            "ASOF JOIN t y MATCH_CONDITION (x.s <= y.s) ON x.a <=> y.a".to_owned(),
            true,
            true,
            false,
            0,
            1,
        ),
        (
            "ASOF JOIN t y MATCH_CONDITION (x.b >= y.b)".to_owned(),
            false,
            true,
            false,
            0,
            0,
        ),
    ] {
        let sql = &format!("SELECT * FROM t x {sql}");
        let plan = planned(&env, sql);
        let mut nodes = Vec::new();
        operators(plan.root(), &mut nodes);
        let PhysNode::StreamAsOfJoin(p) = nodes[0] else {
            panic!("{sql}: {plan}");
        };
        let how = (p.forward, p.allow_exact, p.left_outer);
        assert_eq!(how, (forward, allow_exact, left_outer), "{sql}");
        assert!(
            p.inputs.iter().all(|i| i.keys.len() == keys),
            "{sql}: {plan}"
        );
        let conjuncts = p.residual.as_ref().map_or(0, |r| r.conjuncts.len());
        assert_eq!(conjuncts, residual, "{sql}: {plan}");
        assert!(!p.ties.is_empty(), "{sql}");
        assert_eq!(columns(&plan), ["a", "b", "s"].repeat(2), "{sql}");
        let padded = plan
            .schema()
            .fields()
            .iter()
            .skip(3)
            .all(|f| f.is_nullable());
        assert_eq!(padded, left_outer, "{sql}");
        assert_ids(&env, sql);
    }
}

/// Its rows are in the plan, so nothing else has to be read for it.
#[test]
fn a_constant_relation_is_a_leaf() {
    let env = env();
    for (sql, one_row, ranges) in [
        ("SELECT b FROM t UNION ALL SELECT CAST(1 AS BIGINT)", 1, 0),
        (
            "SELECT t.b, c.x FROM t CROSS JOIN (VALUES (1), (2)) c(x)",
            1,
            0,
        ),
        ("SELECT t.b, r.id FROM t CROSS JOIN range(0, 10, 3) r", 0, 1),
    ] {
        let text = format!("{:?}", planned(&env, sql).root());
        assert_eq!(text.matches("OneRow").count(), one_row, "{sql}: {text}");
        assert_eq!(text.matches("Range(").count(), ranges, "{sql}: {text}");
        assert_ids(&env, sql);
    }
}

/// What the term reads besides the loop is an input of the operator, so it is read once and not at every level.
#[test]
fn a_recursion_runs_its_term_over_its_inputs() {
    let env = env();
    let sql = "WITH RECURSIVE r (k, n) AS (SELECT a, 0 FROM t \
               UNION ALL SELECT y.a, n + 1 FROM r JOIN t y ON r.k = y.a WHERE y.b > 1 AND n < 3) \
               SELECT k, n FROM r";
    let loops: Vec<u32> = (delta(&env, sql).operator_ids().unwrap().into_iter())
        .filter(|(_, n)| n.op().name() == "DeltaLoop")
        .map(|(id, _)| id)
        .collect();
    let [id] = loops[..] else {
        panic!("{loops:?}");
    };
    let plan = planned(&env, sql);
    assert_eq!(
        shape(&plan),
        [format!("delta-loop {id}"), "scan".into(), "scan".into()]
    );
    assert_eq!(columns(&plan), ["k", "n"]);
    let mut nodes = Vec::new();
    operators(plan.root(), &mut nodes);
    let PhysNode::StreamDeltaLoop(p) = nodes[0] else {
        panic!("{plan}");
    };
    assert_eq!(p.inputs.len(), 2);
    assert_eq!(p.layout.len(), 2);
    assert_eq!(p.limits.pushed_limit, None);
    let term = format!("{:?}", p.term);
    assert!(term.contains("StreamDeltaJoin"), "{term}");
    assert!(!term.contains("StreamDeltaScan"), "{term}");
    for id in [0, 1] {
        let leaf = format!("LoopRef {{ id: {id},");
        assert_eq!(term.matches(&leaf).count(), 1, "{term}");
    }
}
