// SPDX-License-Identifier: Apache-2.0
//! Expression compilation for instantiation ([`Values`], [`compile_all`]) and the builders of the
//! stateless operators a plan node becomes: filter, project, expand, replicate, generate, group
//! limit, sort, top-N, a scan's pushed filter, the nested-loop join and the one-row source.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_memory::SpillScope;
use krishiv_plan::{AttrId, Expr};

use super::super::{NestedLoopPlan, ProjectItemPlan, Residual};
use crate::error::{Result, internal};
use crate::join::{NestedLoopJoin, NestedLoopSpec};
use crate::operator::{Operator, Source};
use crate::operators::{
    Expand, Filter, Generate, NullOf, Predicate, Project, ProjectItem, PushedFilter, ReplicateRows,
    ScanPushdowns, Sort, SortKey, TopN,
};
use crate::planner::eval::{self, Compiled, EvalEnv, Input, PhysExpr};
use crate::window::{GroupLimitPlan, WindowGroupLimit};

/// What expressions are compiled with: the expression environment and the
/// values of the subqueries they read, by [`SubqueryId::attr`](crate::physical::SubqueryId::attr).
pub(crate) struct Values<'a> {
    pub(crate) env: &'a EvalEnv,
    pub(crate) subqueries: &'a [(AttrId, Arc<dyn PhysExpr>)],
}

/// `exprs` compiled over an input of `schema` whose columns are the
/// attributes `layout`.
pub(crate) fn compile_all(
    exprs: &[&Expr],
    layout: &[AttrId],
    schema: &SchemaRef,
    v: &Values<'_>,
) -> Result<Vec<Arc<dyn PhysExpr>>> {
    let input = Input {
        layout,
        schema,
        env: v.env,
        subqueries: v.subqueries,
    };
    exprs.iter().map(|e| eval::compile(e, input)).collect()
}

pub(super) fn compile_one(
    e: &Expr,
    layout: &[AttrId],
    schema: &SchemaRef,
    v: &Values<'_>,
) -> Result<Arc<dyn PhysExpr>> {
    compile_all(&[e], layout, schema, v)?
        .pop()
        .ok_or_else(|| internal("an expression compiled to nothing".to_owned()))
}

pub(crate) fn filter_op(
    schema: &SchemaRef,
    layout: &[AttrId],
    predicate: &Expr,
    v: &Values<'_>,
) -> Result<Arc<dyn Operator>> {
    let e = compile_one(predicate, layout, schema, v)?;
    Ok(Filter::new(Arc::clone(schema), Arc::new(Compiled(e))))
}

pub(crate) fn project_op(
    schema: &SchemaRef,
    layout: &[AttrId],
    items: &[ProjectItemPlan],
    nullable: Option<&[bool]>,
    v: &Values<'_>,
) -> Result<Arc<Project>> {
    let items = items
        .iter()
        .map(|item| {
            Ok(match item {
                ProjectItemPlan::Column { index, name } => ProjectItem::Column {
                    index: *index,
                    name: name.clone(),
                },
                ProjectItemPlan::Expr { name, expr } => ProjectItem::expr(
                    name.clone(),
                    Arc::new(Compiled(compile_one(expr, layout, schema, v)?)),
                ),
                ProjectItemPlan::NullOf { index, name } => {
                    ProjectItem::expr(name.clone(), Arc::new(NullOf::new(schema, *index)?))
                }
            })
        })
        .collect::<Result<Vec<_>>>()?;
    match nullable {
        Some(nullable) => Project::try_new_nullable(schema, items, nullable),
        None => Project::try_new(schema, items),
    }
}

pub(crate) fn expand_op(
    schema: &SchemaRef,
    layout: &[AttrId],
    projections: &[Vec<ProjectItemPlan>],
    nullable: &[bool],
    v: &Values<'_>,
) -> Result<Arc<dyn Operator>> {
    let projects = projections
        .iter()
        .map(|items| project_op(schema, layout, items, Some(nullable), v))
        .collect::<Result<Vec<_>>>()?;
    Ok(Expand::try_new(projects)?)
}

pub(crate) fn replicate_op(
    schema: &SchemaRef,
    layout: &[AttrId],
    count: &Expr,
    v: &Values<'_>,
) -> Result<Arc<dyn Operator>> {
    let e = compile_one(count, layout, schema, v)?;
    Ok(ReplicateRows::new(
        Arc::clone(schema),
        Arc::new(Compiled(e)),
    ))
}

/// The generator `kind` over `arg`, on batches of `schema`.
pub(crate) fn generate_op(
    schema: &SchemaRef,
    layout: &[AttrId],
    kind: krishiv_plan::GeneratorKind,
    outer: bool,
    arg: &Expr,
    v: &Values<'_>,
) -> Result<Arc<dyn Operator>> {
    let e = compile_one(arg, layout, schema, v)?;
    // The argument is a column of the input, read but not carried.
    let skip = krishiv_plan::generator_arg(arg).and_then(|id| layout.iter().position(|a| *a == id));
    Ok(Generate::try_new(
        schema,
        kind,
        outer,
        Arc::new(Compiled(e)),
        skip,
    )?)
}

/// The exact window group limit `plan` over batches of `schema`.
pub(crate) fn group_limit_op(
    schema: &SchemaRef,
    plan: &GroupLimitPlan,
) -> Result<Arc<WindowGroupLimit>> {
    Ok(Arc::new(WindowGroupLimit::new(
        Arc::clone(schema),
        plan.clone(),
    )?))
}

pub(crate) fn sort_op(
    schema: &SchemaRef,
    keys: &[SortKey],
    spill: Option<SpillScope>,
) -> Result<Arc<Sort>> {
    Ok(Arc::new(Sort::new(Arc::clone(schema), keys, spill)?))
}

pub(crate) fn top_n_op(schema: &SchemaRef, keys: &[SortKey], limit: u64) -> Result<Arc<TopN>> {
    Ok(Arc::new(top_n(schema, keys, limit)?))
}

pub(super) fn top_n(schema: &SchemaRef, keys: &[SortKey], limit: u64) -> Result<TopN> {
    let limit =
        usize::try_from(limit).map_err(|_| internal("top-N limit out of range".to_owned()))?;
    TopN::new(Arc::clone(schema), keys, 0, limit)
}

/// The filter pushed into a scan of `scan` over its table schema `table`.
pub(crate) fn scan_filter(
    table: &SchemaRef,
    layout: &[AttrId],
    predicate: &Expr,
    scan: &krishiv_plan::Scan,
    env: &EvalEnv,
) -> Result<PushedFilter> {
    let v = Values {
        env,
        subqueries: &[],
    };
    Ok(PushedFilter {
        predicate: Arc::new(Compiled(compile_one(predicate, layout, table, &v)?)),
        expr: crate::planner::pushdown::translate(predicate, &scan.output),
        rows: crate::planner::pushdown::row_level(predicate, &scan.output, env.ansi),
        partitions: crate::planner::pushdown::never_raising(predicate, &scan.output, env.ansi),
    })
}

/// The conjunction of a join's residual conjuncts over probe then build
/// columns.
pub(super) fn residual(
    probe: &SchemaRef,
    build: &SchemaRef,
    r: Option<&Residual>,
    env: &EvalEnv,
) -> Result<Option<Arc<dyn Predicate>>> {
    let Some(r) = r else {
        return Ok(None);
    };
    let both = crate::planner::concat_schemas(probe, build);
    let conjuncts: Vec<&Expr> = r.conjuncts.iter().map(AsRef::as_ref).collect();
    let v = Values {
        env,
        subqueries: &[],
    };
    let mut exprs = compile_all(&conjuncts, &r.layout, &both, &v)?;
    let mut all = exprs
        .pop()
        .ok_or_else(|| internal("a residual without conjuncts".to_owned()))?;
    while let Some(e) = exprs.pop() {
        all = eval::and(e, all);
    }
    Ok(Some(Arc::new(Compiled(all)) as Arc<dyn Predicate>))
}

pub(crate) fn nested_loop_join(
    probe: &SchemaRef,
    build: &SchemaRef,
    j: &NestedLoopPlan,
    env: &EvalEnv,
    spill: Option<SpillScope>,
) -> Result<NestedLoopJoin> {
    NestedLoopJoin::try_new(NestedLoopSpec {
        join_type: j.join_type,
        probe_schema: Arc::clone(probe),
        build_schema: Arc::clone(build),
        filter: residual(probe, build, j.residual.as_ref(), env)?,
        spill,
    })
}

/// The source of one row without columns.
pub(crate) fn one_row() -> Result<Arc<dyn Source>> {
    let schema = Arc::new(arrow_schema::Schema::empty());
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(1));
    let batch =
        arrow_array::RecordBatch::try_new_with_options(Arc::clone(&schema), Vec::new(), &options)
            .map_err(|e| internal(e.to_string()))?;
    let scan = crate::operators::MemoryScan::try_new(
        schema,
        vec![krishiv_types::batch::Batch::new(batch)],
    )?;
    crate::operators::ScanPushdown::build(&scan, ScanPushdowns::default())
}
