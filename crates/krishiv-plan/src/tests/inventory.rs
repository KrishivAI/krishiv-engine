// SPDX-License-Identifier: Apache-2.0
//! Checks the node inventory in the crate rustdoc: the TPC-H column against
//! the hand-built TPC-H plans, the DataFrame-slice column against plans
//! built as each slice operation builds them, and the rows against every
//! node kind.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_types::DataType;

use super::dsl::{c, int};
use super::tpch::QUERIES;
use crate::{
    Builtin, ColumnRef, Expr, ExprNode, Grouping, JoinCondition, JoinKind, LogicalPlan, PlanId,
    PlanNode, ReadSource, ResolvedExpr, SortOrder, SqlArgs, Star,
};

/// The node kinds a plan uses, named as in the inventory. No wildcard arm:
/// a new node does not compile until it is named here.
pub(super) fn kinds(plan: &LogicalPlan, out: &mut BTreeSet<&'static str>) {
    kinds_of_node(plan, out);
    plan.for_each_expr(&mut |e| expr_kinds(e, out));
    plan.for_each_child(&mut |c| kinds(c, out));
}

/// The kind of `plan`'s own node.
fn kinds_of_node(plan: &LogicalPlan, out: &mut BTreeSet<&'static str>) {
    out.insert(match &plan.node {
        PlanNode::Read(_) => "PlanNode::Read",
        PlanNode::Sql { .. } => "PlanNode::Sql",
        PlanNode::OneRowRelation => "PlanNode::OneRowRelation",
        PlanNode::Scan(_) => "PlanNode::Scan",
        PlanNode::StreamScan(_) => "PlanNode::StreamScan",
        PlanNode::Project { .. } => "PlanNode::Project",
        PlanNode::WithColumns { .. } => "PlanNode::WithColumns",
        PlanNode::Filter { .. } => "PlanNode::Filter",
        PlanNode::Aggregate { .. } => "PlanNode::Aggregate",
        PlanNode::PartialAggregate { .. } => "PlanNode::PartialAggregate",
        PlanNode::Join { .. } => "PlanNode::Join",
        PlanNode::AsOfJoin { .. } => "PlanNode::AsOfJoin",
        PlanNode::Sort { .. } => "PlanNode::Sort",
        PlanNode::Limit { .. } => "PlanNode::Limit",
        PlanNode::Offset { .. } => "PlanNode::Offset",
        PlanNode::Tail { .. } => "PlanNode::Tail",
        PlanNode::SubqueryAlias { .. } => "PlanNode::SubqueryAlias",
        PlanNode::WithCte { .. } => "PlanNode::WithCte",
        PlanNode::CteRef(_) => "PlanNode::CteRef",
        PlanNode::Shift { .. } => "PlanNode::Shift",
        PlanNode::Hint { .. } => "PlanNode::Hint",
        PlanNode::PipeOperator { .. } => "PlanNode::PipeOperator",
        PlanNode::ColumnNames { .. } => "PlanNode::ColumnNames",
        PlanNode::Repartition { .. } => "PlanNode::Repartition",
        PlanNode::CollectMetrics { .. } => "PlanNode::CollectMetrics",
        PlanNode::EventTimeWatermark { .. } => "PlanNode::EventTimeWatermark",
        PlanNode::StreamDeduplicate { .. } => "PlanNode::StreamDeduplicate",
        PlanNode::MetricViewRead { .. } => "PlanNode::MetricViewRead",
        PlanNode::JoinHint { .. } => "PlanNode::JoinHint",
        PlanNode::SecurityBarrier { .. } => "PlanNode::SecurityBarrier",
        PlanNode::Union { .. } => "PlanNode::Union",
        PlanNode::Distinct { .. } => "PlanNode::Distinct",
        PlanNode::SetOp { .. } => "PlanNode::SetOp",
        PlanNode::Zip { .. } => "PlanNode::Zip",
        PlanNode::ReplicateRows { .. } => "PlanNode::ReplicateRows",
        PlanNode::Sample { .. } => "PlanNode::Sample",
        PlanNode::Expand { .. } => "PlanNode::Expand",
        PlanNode::Generate { .. } => "PlanNode::Generate",
        PlanNode::Pivot { .. } => "PlanNode::Pivot",
        PlanNode::Unpivot { .. } => "PlanNode::Unpivot",
        PlanNode::InlineTable { .. } => "PlanNode::InlineTable",
        PlanNode::Window { .. } => "PlanNode::Window",
        PlanNode::TableFunction { .. } => "PlanNode::TableFunction",
        PlanNode::Range { .. } => "PlanNode::Range",
        PlanNode::UnionLoop { .. } => "PlanNode::UnionLoop",
        PlanNode::UnionLoopRef { .. } => "PlanNode::UnionLoopRef",
        PlanNode::MapPartitions { .. } => "PlanNode::MapPartitions",
        PlanNode::GroupMap { .. } => "PlanNode::GroupMap",
        PlanNode::CoGroupMap { .. } => "PlanNode::CoGroupMap",
        PlanNode::StatefulMap(_) => "PlanNode::StatefulMap",
        PlanNode::PythonTableFunction { .. } => "PlanNode::PythonTableFunction",
    });
}

fn expr_kinds(expr: &Expr, out: &mut BTreeSet<&'static str>) {
    out.insert(expr_kind(expr));
    if let ExprNode::Subquery { plan, .. } = &expr.node {
        kinds(plan, out);
    }
    expr.for_each_child(&mut |c| expr_kinds(c, out));
}

/// The kind of `expr`'s own node.
fn expr_kind(expr: &Expr) -> &'static str {
    match &expr.node {
        ExprNode::Column(_) => "ExprNode::Column",
        ExprNode::Literal(_) => "ExprNode::Literal",
        ExprNode::TypedLiteral { .. } => "ExprNode::TypedLiteral",
        ExprNode::Star(_) => "ExprNode::Star",
        ExprNode::Function(_) => "ExprNode::Function",
        ExprNode::Field { .. } => "ExprNode::Field",
        ExprNode::UpdateFields { .. } => "ExprNode::UpdateFields",
        ExprNode::Cast { .. } => "ExprNode::Cast",
        ExprNode::Collate { .. } => "ExprNode::Collate",
        ExprNode::StoredField { .. } => "ExprNode::StoredField",
        ExprNode::WithMetadata { .. } => "ExprNode::WithMetadata",
        ExprNode::Alias { .. } => "ExprNode::Alias",
        ExprNode::MultiAlias { .. } => "ExprNode::MultiAlias",
        ExprNode::Pipe { .. } => "ExprNode::Pipe",
        ExprNode::Subquery { .. } => "ExprNode::Subquery",
        ExprNode::Window(_) => "ExprNode::Window",
        ExprNode::Lambda { .. } => "ExprNode::Lambda",
        ExprNode::Resolved(ResolvedExpr::Column(_)) => "ResolvedExpr::Column",
        ExprNode::Resolved(ResolvedExpr::OuterColumn(_)) => "ResolvedExpr::OuterColumn",
        ExprNode::Resolved(ResolvedExpr::LambdaVar(_)) => "ResolvedExpr::LambdaVar",
        ExprNode::Resolved(ResolvedExpr::Function(_)) => "ResolvedExpr::Function",
        ExprNode::Resolved(ResolvedExpr::Alias { .. }) => "ResolvedExpr::Alias",
        ExprNode::Resolved(ResolvedExpr::Field { .. }) => "ResolvedExpr::Field",
        ExprNode::Resolved(ResolvedExpr::StateInput { .. }) => "ResolvedExpr::StateInput",
        ExprNode::Resolved(ResolvedExpr::FinalizeState { .. }) => "ResolvedExpr::FinalizeState",
        ExprNode::Resolved(ResolvedExpr::EvalMode { .. }) => "ResolvedExpr::EvalMode",
    }
}

/// The inventory rows: node, TPC-H cell, DataFrame-slice cell.
fn rows() -> Vec<(&'static str, &'static str, &'static str)> {
    include_str!("../lib.rs")
        .lines()
        .filter_map(|l| l.strip_prefix("//! | `"))
        .map(|row| {
            let cells: Vec<&str> = row.split(" | ").collect();
            (
                cells[0].trim_end_matches('`'),
                cells[2],
                cells[3].trim_end_matches(" |"),
            )
        })
        .collect()
}

/// Renders query numbers as the inventory writes them.
fn render_queries(qs: &BTreeSet<usize>) -> String {
    if qs.is_empty() {
        return "-".to_owned();
    }
    if qs.len() == QUERIES.len() {
        return "all".to_owned();
    }
    let mut runs: Vec<(usize, usize)> = Vec::new();
    for &q in qs {
        match runs.last_mut() {
            Some((_, end)) if *end + 1 == q => *end = q,
            _ => runs.push((q, q)),
        }
    }
    runs.iter()
        .map(|&(a, b)| match b - a {
            0 => format!("Q{a}"),
            1 => format!("Q{a}, Q{b}"),
            _ => format!("Q{a}-Q{b}"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[test]
fn tpch_column_matches_the_tpch_plans() {
    let mut used: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
    for (i, q) in QUERIES.iter().enumerate() {
        let mut set = BTreeSet::new();
        kinds(&q(), &mut set);
        for k in set {
            used.entry(k).or_default().insert(i + 1);
        }
    }
    for (node, tpch, _) in rows() {
        let expected = render_queries(used.get(node).unwrap_or(&BTreeSet::new()));
        assert_eq!(tpch, expected, "TPC-H column of `{node}`");
    }
}

fn df(id: i64) -> LogicalPlan {
    LogicalPlan::table(["t"]).with_origin(crate::Origin::plan(PlanId(id)))
}

/// Each DataFrame-slice operation, as the API builds it.
fn slice_ops() -> Vec<(&'static str, LogicalPlan)> {
    let star = Expr::new(ExprNode::Star(Star {
        regex: None,
        replace: Vec::new(),
        position: None,
        qualifier: Vec::new(),
        except: Vec::new(),
        plan_id: None,
    }));
    let df_col = Expr::new(ExprNode::Column(ColumnRef {
        name: vec!["a".to_owned()],
        plan_id: Some(PlanId(1)),
        by_identifier: false,
        metadata: false,
    }));
    let parquet = LogicalPlan::new(PlanNode::Read(ReadSource::Files {
        time_travel: None,
        format: "parquet".to_owned(),
        paths: vec![krishiv_common::secret::OptionValue::from_user(
            "path", "/data",
        )],
        options: BTreeMap::new(),
        schema: None,
    }));
    let sql = LogicalPlan::new(PlanNode::Sql {
        query: "SELECT 1".to_owned(),
        args: SqlArgs::None,
    });
    let with_column = LogicalPlan::new(PlanNode::WithColumns {
        input: Arc::new(df(1)),
        columns: vec![("b".to_owned(), Arc::new(c("a")))],
    });
    let sum = Expr::builtin(Builtin::Add, vec![c("a"), int(1)]);
    let grouped = |grouping| {
        LogicalPlan::new(PlanNode::Aggregate {
            input: Arc::new(df(1)),
            grouping,
            aggregates: vec![Arc::new(c("a"))],
            unsorted_map_keys_from: None,
        })
    };
    vec![
        ("read.table", df(1)),
        ("read.parquet", parquet),
        ("sql", sql),
        ("select", df(1).project(vec![c("a")])),
        ("withColumn", with_column),
        ("filter", df(1).filter(c("a"))),
        ("where", df(1).filter(c("a"))),
        ("groupBy.agg", df(1).aggregate(vec![c("a")], vec![c("a")])),
        (
            "rollup.agg",
            grouped(Grouping::Rollup(vec![Arc::new(c("a"))])),
        ),
        ("cube.agg", grouped(Grouping::Cube(vec![Arc::new(c("a"))]))),
        (
            "join",
            df(1).join(df(2), JoinKind::Inner, JoinCondition::None),
        ),
        ("orderBy", df(1).sort(vec![SortOrder::asc(c("a"))])),
        ("sort", df(1).sort(vec![SortOrder::asc(c("a"))])),
        ("limit", df(1).limit(int(1))),
        ("offset", df(1).offset(int(1))),
        (
            "zip",
            LogicalPlan::new(PlanNode::Zip {
                left: Arc::new(df(1)),
                right: Arc::new(df(2)),
            }),
        ),
        ("df.alias", df(1).alias("x")),
        ("col", df(1).project(vec![c("a")])),
        ("df[\"a\"]", df(1).project(vec![df_col])),
        ("lit", df(1).project(vec![int(1)])),
        ("select(\"*\")", df(1).project(vec![star])),
        ("operators", df(1).project(vec![sum])),
        (
            "functions",
            df(1).project(vec![Expr::function("upper", vec![c("a")])]),
        ),
        ("cast", df(1).project(vec![c("a").cast(DataType::Long)])),
        ("col.alias", df(1).project(vec![c("a").alias("b")])),
        (
            "observe",
            LogicalPlan::new(PlanNode::CollectMetrics {
                input: Arc::new(df(1)),
                name: "m".to_owned(),
                metrics: vec![Arc::new(Expr::function("count", vec![c("a")]))],
            }),
        ),
        (
            "withWatermark",
            LogicalPlan::new(PlanNode::EventTimeWatermark {
                input: Arc::new(df(1)),
                column: Arc::new(c("a")),
                delay_ms: 10_000,
            }),
        ),
        (
            "dropDuplicates",
            LogicalPlan::new(PlanNode::StreamDeduplicate {
                input: Arc::new(df(1)),
                keys: vec![Arc::new(c("a"))],
                within_watermark: false,
            }),
        ),
        (
            "dropDuplicatesWithinWatermark",
            LogicalPlan::new(PlanNode::StreamDeduplicate {
                input: Arc::new(df(1)),
                keys: vec![Arc::new(c("a"))],
                within_watermark: true,
            }),
        ),
        (
            "readStream",
            LogicalPlan::new(PlanNode::StreamScan(crate::StreamScan {
                source: crate::ReadSource::files("rate", Vec::new(), BTreeMap::new()),
                output: Vec::new(),
            })),
        ),
    ]
}

#[test]
fn dataframe_column_matches_the_slice_operations() {
    let ops: BTreeMap<&str, LogicalPlan> = slice_ops().into_iter().collect();
    let mut listed = BTreeSet::new();
    for (node, _, slice) in rows() {
        for op in slice.split(", ").filter(|s| *s != "-") {
            let op = op.trim_matches('`');
            let plan = ops.get(op).unwrap_or_else(|| panic!("no plan for `{op}`"));
            let mut used = BTreeSet::new();
            kinds(plan, &mut used);
            assert!(used.contains(node), "`{op}` does not build `{node}`");
            listed.insert(op);
        }
    }
    let built: BTreeSet<&str> = ops.keys().copied().collect();
    assert_eq!(listed, built, "every slice operation is listed");
}

#[test]
fn rows_cover_every_node_kind_once() {
    let mut seen = BTreeSet::new();
    for (node, _, _) in rows() {
        assert!(seen.insert(node), "`{node}` listed twice");
    }
    let generated = generated_kinds();
    assert_eq!(seen, generated, "inventory rows = node kinds");
}

/// The node kinds the generator produces over many inputs; the inventory
/// test requires them to be every inventory row.
fn generated_kinds() -> BTreeSet<&'static str> {
    let mut out = BTreeSet::new();
    for seed in 0..4000_u32 {
        let bytes: Vec<u8> = (0..400_u32)
            .map(|j| u8::try_from((seed * 7919 + j * 104_729 + j * j) % 251).unwrap())
            .collect();
        kinds(super::props::build(&bytes, false).root(), &mut out);
    }
    out
}

/// Every plan node kind starts its canonical encoding with its own tag, so
/// two kinds never share an encoding prefix (PartialAggregate and
/// Generate, PipeOperator and UnionLoop once did).
#[test]
fn plan_tags_are_unique() {
    fn tags(plan: &LogicalPlan, out: &mut BTreeMap<&'static str, u8>) {
        let mut kind = BTreeSet::new();
        kinds_of_node(plan, &mut kind);
        for k in kind {
            let tag = crate::encode::plan_tag(&plan.node);
            assert_eq!(*out.entry(k).or_insert(tag), tag, "{k} has one tag");
        }
        plan.for_each_child(&mut |c| tags(c, out));
    }
    let mut out = BTreeMap::new();
    for seed in 0..4000_u32 {
        let bytes: Vec<u8> = (0..400_u32)
            .map(|j| u8::try_from((seed * 7919 + j * 104_729 + j * j) % 251).unwrap())
            .collect();
        tags(super::props::build(&bytes, false).root(), &mut out);
    }
    let plan_kinds = generated_kinds()
        .into_iter()
        .filter(|k| k.starts_with("PlanNode::"))
        .count();
    assert_eq!(out.len(), plan_kinds, "every plan node kind is generated");
    let mut by_tag: BTreeMap<u8, &str> = BTreeMap::new();
    for (kind, tag) in out {
        if let Some(other) = by_tag.insert(tag, kind) {
            panic!("{kind} and {other} share the tag {tag}");
        }
    }
}

/// Every expression node kind starts its canonical encoding with its own
/// tag (`Lambda` and the resolved `Field` once shared one).
#[test]
fn expr_tags_are_unique() {
    fn in_expr(e: &Expr, out: &mut BTreeMap<&'static str, u8>) {
        let (k, tag) = (expr_kind(e), crate::encode::expr_tag(&e.node));
        assert_eq!(*out.entry(k).or_insert(tag), tag, "{k} has one tag");
        if let ExprNode::Subquery { plan, .. } = &e.node {
            in_plan(plan, out);
        }
        e.for_each_child(&mut |c| in_expr(c, out));
    }
    fn in_plan(plan: &LogicalPlan, out: &mut BTreeMap<&'static str, u8>) {
        plan.for_each_expr(&mut |e| in_expr(e, out));
        plan.for_each_child(&mut |c| in_plan(c, out));
    }
    let mut out = BTreeMap::new();
    for seed in 0..4000_u32 {
        let bytes: Vec<u8> = (0..400_u32)
            .map(|j| u8::try_from((seed * 7919 + j * 104_729 + j * j) % 251).unwrap())
            .collect();
        in_plan(super::props::build(&bytes, false).root(), &mut out);
    }
    let expr_kinds = generated_kinds()
        .into_iter()
        .filter(|k| !k.starts_with("PlanNode::"))
        .count();
    assert_eq!(out.len(), expr_kinds, "every expression kind is generated");
    let mut by_tag: BTreeMap<u8, &str> = BTreeMap::new();
    for (kind, tag) in out {
        if let Some(other) = by_tag.insert(tag, kind) {
            panic!("{kind} and {other} share the tag {tag}");
        }
    }
}
