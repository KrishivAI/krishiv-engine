// SPDX-License-Identifier: Apache-2.0
//! The join of a stream with a table is one operator: the stream probes, the table is the build and every task has all
//! of it.

use std::convert::Infallible;
use std::sync::Arc;

use krishiv_exec::JoinType;
use krishiv_exec::physical::{PhysNode, ProjectItemPlan, StreamStaticJoinPlan};
use krishiv_exec::planner::{DefaultPlanner, PhysicalPlanner as _};
use krishiv_plan::analyzer::testing::block_on;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer};
use krishiv_plan::{LogicalPlan, Plan, PlanNode, ReadSource};

use super::env;
use super::stream_watermark::{lowered, stream};

const STREAM: &str = "(SELECT a AS sa, b AS sb FROM t) AS s";
const TABLE: &str = "(SELECT a AS ta, b AS tb FROM t) AS d";

/// The plan of `sql`, whose subquery with the alias `s` reads a stream and whose other reads are of a table.
fn planned(sql: &str) -> Result<PhysNode, String> {
    let env = env();
    let mut next = 9_000;
    let root = Arc::clone(lowered(sql).root())
        .transform_up(&mut |p: Arc<LogicalPlan>| {
            if !matches!(&p.node, PlanNode::SubqueryAlias { alias, .. } if alias == "s") {
                return Ok::<_, Infallible>(p);
            }
            p.transform_up(&mut |p: Arc<LogicalPlan>| {
                Ok(match &p.node {
                    PlanNode::Read(ReadSource::Table { .. }) => stream(&env, &mut next),
                    _ => p,
                })
            })
        })
        .unwrap();
    let plan = block_on(DefaultAnalyzer.analyze(&Plan::try_new(root).unwrap(), &env.ctx))
        .unwrap()
        .plan;
    let plan = krishiv_optimizer::optimize_stream(&plan).unwrap();
    let plan = (DefaultPlanner.plan(&plan, &env.cx())).map_err(|e| e.to_string())?;
    Ok(plan.root().clone())
}

/// Whether a source of a stream is under `node`.
fn streams(node: &PhysNode) -> bool {
    matches!(node, PhysNode::StreamSource(_)) || node.children().into_iter().any(streams)
}

/// The one join of the plan of `sql`. Its probe side reads the stream and its build side does not.
fn join(sql: &str) -> StreamStaticJoinPlan {
    let root = planned(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let (mut joins, mut pending) = (Vec::new(), vec![&root]);
    while let Some(node) = pending.pop() {
        match node {
            PhysNode::StreamStaticJoin(join) => {
                joins.push(join.as_ref().clone());
                // The build side is a batch plan, which can have joins of its own.
                pending.push(&join.join.probe);
                continue;
            }
            PhysNode::HashJoin(_) | PhysNode::SortMergeJoin(_) | PhysNode::NestedLoopJoin(_) => {
                panic!("a batch join over a stream: {sql}")
            }
            _ => {}
        }
        pending.extend(node.children());
    }
    assert_eq!(joins.len(), 1, "{sql}: {root:?}");
    let join = joins.remove(0);
    assert_eq!(join.fault(), None, "{sql}");
    assert!(streams(&join.join.probe), "{sql}");
    assert!(!streams(&join.join.build), "{sql}");
    join
}

#[test]
fn the_stream_probes_whatever_side_it_is_written_on() {
    for (sql, join_type) in [
        (format!("{STREAM} JOIN {TABLE}"), JoinType::Inner),
        (format!("{TABLE} JOIN {STREAM}"), JoinType::Inner),
        (format!("{STREAM} LEFT JOIN {TABLE}"), JoinType::LeftOuter),
        (format!("{TABLE} RIGHT JOIN {STREAM}"), JoinType::LeftOuter),
    ] {
        let plan = join(&format!("SELECT * FROM {sql} ON sa = ta AND sb < tb")).join;
        assert_eq!(plan.join_type, join_type, "{sql}");
        assert_eq!((plan.probe_keys.len(), plan.build_keys.len()), (1, 1));
        assert_eq!(plan.null_safe, [false]);
        assert_eq!(plan.residual.map(|r| r.conjuncts.len()), Some(1), "{sql}");
        assert!(!plan.single_match);
    }
}

#[test]
fn a_semi_an_anti_and_an_existence_join_read_the_table() {
    for (how, join_type) in [
        ("LEFT SEMI", JoinType::LeftSemi),
        ("LEFT ANTI", JoinType::LeftAnti),
    ] {
        let plan = join(&format!(
            "SELECT * FROM {STREAM} {how} JOIN {TABLE} ON sa <=> ta"
        ));
        assert_eq!(plan.join.join_type, join_type);
        assert_eq!(plan.join.null_safe, [true]);
    }
    for (condition, join_type) in [
        ("sa IN (SELECT ta FROM d)", JoinType::LeftSemi),
        ("sa NOT IN (SELECT ta FROM d)", JoinType::NullAwareAnti),
        ("sb > 50 OR sa IN (SELECT ta FROM d)", JoinType::Existence),
    ] {
        let sql =
            format!("WITH d AS (SELECT a AS ta FROM t) SELECT * FROM {STREAM} WHERE {condition}");
        assert_eq!(join(&sql).join.join_type, join_type, "{condition}");
    }
}

/// Without an equality every static row is a candidate: one key that is equal on both sides, and the condition.
#[test]
fn a_join_without_an_equality_has_a_constant_key() {
    let plan = join(&format!("SELECT * FROM {STREAM} CROSS JOIN {TABLE}")).join;
    assert_eq!((plan.join_type, plan.residual), (JoinType::Inner, None));
    assert_eq!((plan.probe_keys.len(), plan.build_keys.len()), (1, 1));
    let plan = join(&format!(
        "SELECT * FROM {STREAM} LEFT JOIN {TABLE} ON sb < tb"
    ))
    .join;
    assert_eq!(plan.join_type, JoinType::LeftOuter);
    assert_eq!(plan.residual.map(|r| r.conjuncts.len()), Some(1));
}

/// What a batch plan does to the static side is the batch planner's: here an aggregate of the table.
#[test]
fn the_static_side_is_a_batch_plan() {
    let plan = join(&format!(
        "SELECT * FROM {STREAM} JOIN (SELECT a AS ta, sum(b) AS total FROM t GROUP BY a) AS d ON sa = ta"
    ));
    let mut pending = vec![plan.join.build.as_ref()];
    let mut aggregates = 0;
    while let Some(node) = pending.pop() {
        aggregates += usize::from(matches!(node, PhysNode::Aggregate { .. }));
        assert!(!matches!(node, PhysNode::StreamIncAggregate(_)));
        pending.extend(node.children());
    }
    assert!(aggregates > 0);
}

/// Spark refuses these before they are planned; planned all the same they must not return wrong rows.
#[test]
fn a_join_that_returns_static_rows_without_a_match_is_refused() {
    for sql in [
        format!("{STREAM} RIGHT JOIN {TABLE}"),
        format!("{TABLE} LEFT JOIN {STREAM}"),
        format!("{STREAM} FULL JOIN {TABLE}"),
        format!("{TABLE} LEFT SEMI JOIN {STREAM}"),
        format!("{TABLE} LEFT ANTI JOIN {STREAM}"),
    ] {
        let refused = planned(&format!("SELECT * FROM {sql} ON sa = ta")).unwrap_err();
        assert!(
            refused.contains("join of a stream and a table"),
            "{sql}: {refused}"
        );
    }
}

/// A static side that is planned again may put the sides of its own join the other way round: the columns stay in the
/// order of the query.
#[test]
fn the_static_columns_keep_the_order_of_the_query() {
    let mut reordered = 0;
    for how in ["JOIN", "LEFT JOIN", "RIGHT JOIN"] {
        let table = format!(
            "(SELECT /*+ BROADCAST(x) */ * FROM (SELECT a AS ta, b AS tb FROM t) AS x \
             {how} (SELECT a AS ua, b AS ub FROM t) AS y ON ta = ua) AS d"
        );
        let plan = join(&format!("SELECT * FROM {STREAM} JOIN {table} ON sa = ta"));
        // Without a projection the join has the query's order already.
        let PhysNode::Project { layout, items, .. } = plan.join.build.as_ref() else {
            continue;
        };
        let ids: Vec<_> = (items.iter())
            .map(|i| match i {
                ProjectItemPlan::Column { index, .. } => layout[*index],
                other => panic!("{how}: {other:?}"),
            })
            .collect();
        assert_eq!(ids.len(), 4, "{how}");
        // The analyzer numbers the columns in the order they are written.
        assert!(ids.is_sorted(), "{how}: {ids:?}");
        reordered += usize::from(!layout.is_sorted());
    }
    assert!(reordered > 0, "the hint puts the sides the other way round");
}
