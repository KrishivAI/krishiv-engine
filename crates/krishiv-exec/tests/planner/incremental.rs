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

/// `node` and the nodes below it that keep state or read a source, top down, left to right.
fn operators<'a>(node: &'a PhysNode, out: &mut Vec<&'a PhysNode>) {
    match node {
        PhysNode::Project { input, .. } | PhysNode::Filter { input, .. } => operators(input, out),
        PhysNode::StreamDeltaScan(_) => out.push(node),
        PhysNode::StreamIncAggregate(p) | PhysNode::StreamRecomputeGroups(p) => {
            out.push(node);
            operators(&p.input, out);
        }
        PhysNode::StreamDistinct(p) => {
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
fn a_union_is_refused_not_planned() {
    let env = env();
    let e = plan(&env, "SELECT a FROM t UNION ALL SELECT a FROM t").unwrap_err();
    assert!(e.to_string().contains("UNION"), "{e}");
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
