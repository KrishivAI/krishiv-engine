// SPDX-License-Identifier: Apache-2.0
//! The operator of a `Project` node: a plain [`Project`](crate::operators::Project), or a
//! [`FinalizeProject`](crate::aggregate::FinalizeProject) when an item
//! finalises a merged partial aggregate's states (design F-C2b).

use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_plan::{AttrId, Expr, ExprNode, ResolvedExpr, ResolvedFunction};

use super::{Values, compile_all, compile_one, project_op};
use crate::error::Result;
use crate::operator::Operator;
use crate::operators::{BadRows, NullOf, ProjectItem};
use crate::physical::ProjectItemPlan;
use crate::planner::eval::Compiled;

/// The operator of a [`PhysNode::Project`](crate::physical::PhysNode::Project): a [`Project`](crate::operators::Project), or a
/// [`FinalizeProject`](crate::aggregate::FinalizeProject) when an item is a
/// [`ResolvedExpr::FinalizeState`] (the only place one may stand; anywhere
/// else, a nested one included, the compiler refuses it). With `bad`, a
/// `Project` skips the rows an item fails on; a `FinalizeProject` never does.
pub(crate) fn project_node_op(
    schema: &SchemaRef,
    layout: &[AttrId],
    items: &[ProjectItemPlan],
    nullable: Option<&[bool]>,
    bad: Option<BadRows>,
    v: &Values<'_>,
) -> Result<Arc<dyn Operator>> {
    if !items.iter().any(|i| finalize_state(i).is_some()) {
        let op = project_op(schema, layout, items, nullable, v)?;
        return Ok(match bad {
            Some(bad) => op.skipping(bad),
            None => op,
        });
    }
    use crate::aggregate::{FinalizeCall, FinalizeItem, FinalizeProject};
    let items = items
        .iter()
        .map(|item| {
            if let Some((name, function, columns, raw_type)) = finalize_state(item) {
                let states = compile_all(
                    &columns.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
                    layout,
                    schema,
                    v,
                )?;
                let fields: Vec<Field> = states
                    .iter()
                    .enumerate()
                    .map(|(i, e)| Field::new(format!("s{i}"), e.data_type().clone(), true))
                    .collect();
                let expr = crate::planner::finalize_expr(
                    function,
                    columns,
                    raw_type,
                    &Schema::new(fields),
                )?;
                let states = states
                    .into_iter()
                    .map(|e| Arc::new(Compiled(e)) as Arc<dyn crate::operators::ScalarExpr>)
                    .collect();
                return Ok(FinalizeItem::Finalize(Box::new(FinalizeCall::try_new(
                    name,
                    states,
                    expr,
                    v.env.ansi,
                    crate::aggregate::MomentRules::of(v.env),
                    function.nullable,
                )?)));
            }
            Ok(FinalizeItem::Plain(match item {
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
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(FinalizeProject::try_new(schema, items, nullable)? as Arc<dyn Operator>)
}

/// The parts of a project item that is a [`ResolvedExpr::FinalizeState`]:
/// its name, the call, the state columns and the raw argument type.
pub(super) fn finalize_state(
    item: &ProjectItemPlan,
) -> Option<(
    &str,
    &ResolvedFunction,
    &[Arc<Expr>],
    &krishiv_types::DataType,
)> {
    let ProjectItemPlan::Expr { name, expr } = item else {
        return None;
    };
    match &expr.node {
        ExprNode::Resolved(ResolvedExpr::FinalizeState {
            function,
            columns,
            raw_type,
        }) => Some((name, function, columns, raw_type)),
        _ => None,
    }
}
