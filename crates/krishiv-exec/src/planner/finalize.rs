// SPDX-License-Identifier: Apache-2.0
//! Projections holding [`ResolvedExpr::FinalizeState`] (design F-C2b (b)).
//!
//! A `FinalizeState` is evaluated only as a whole item of a physical
//! `Project` ([`project_node_op`](crate::physical::project_node_op), the
//! operator with the reservation its states need). A logical `Project`
//! holding one is planned as two: a projection passing every input column
//! and adding one column per distinct finalisation, then the projection
//! itself over those columns. So a `FinalizeState` nested in an output
//! expression (`sum(x) + 1` over a rollup) is still a whole item, and the
//! common-subexpression and move passes of the upper projection never see
//! one.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{BoundColumn, Expr, ExprNode, ResolvedExpr, identity_string};

use super::build::{Planned, Planner, list};
use super::explain::ExplainNode;
use crate::error::Result;
use crate::physical::{PhysNode, ProjectItemPlan, Values, project_node_op};

impl Planner<'_> {
    /// `input` with a column for each distinct `FinalizeState` of `exprs`
    /// (equal by [`identity_string`], which names the state columns), and
    /// `exprs` reading those columns.
    pub(super) fn finalize_states(
        &mut self,
        input: Planned,
        exprs: &[Arc<Expr>],
    ) -> Result<(Planned, Vec<Arc<Expr>>)> {
        let mut found: Vec<(Arc<Expr>, BoundColumn)> = Vec::new();
        let mut by_text: HashMap<String, BoundColumn> = HashMap::new();
        let mut rewritten = Vec::with_capacity(exprs.len());
        for e in exprs {
            rewritten.push(Arc::clone(e).transform_down(&mut |x: Arc<Expr>| {
                let ExprNode::Resolved(ResolvedExpr::FinalizeState { function, .. }) = &x.node
                else {
                    return Ok::<_, KrishivError>(x);
                };
                let text = identity_string(&x);
                let column = match by_text.get(&text) {
                    Some(c) => c.clone(),
                    None => {
                        let c = BoundColumn {
                            id: self.fresh_id(),
                            name: x.to_string(),
                            data_type: function.data_type.clone(),
                            nullable: function.nullable,
                        };
                        by_text.insert(text, c.clone());
                        found.push((Arc::clone(&x), c.clone()));
                        c
                    }
                };
                Ok(Arc::new(Expr::new(ExprNode::Resolved(
                    ResolvedExpr::Column(column),
                ))))
            })?);
        }
        let width = input.schema.fields().len();
        let mut items: Vec<ProjectItemPlan> = (0..width)
            .map(|index| ProjectItemPlan::Column { index, name: None })
            .collect();
        let mut layout = input.layout.clone();
        for (e, c) in &found {
            items.push(ProjectItemPlan::Expr {
                name: c.name.clone(),
                expr: Arc::clone(e),
            });
            layout.push(c.id);
        }
        // Validated with the builder the worker uses.
        let op = project_node_op(
            &input.schema,
            &input.layout,
            &items,
            None,
            None,
            &Values {
                env: &self.env,
                subqueries: &[],
            },
        )?;
        let finalized: Vec<Arc<Expr>> = found.iter().map(|(e, _)| Arc::clone(e)).collect();
        let planned = Planned {
            ordering: input.ordering.clone(),
            schema: op.schema(),
            layout,
            explain: ExplainNode::new("Project", list(&finalized), vec![input.explain]),
            sites: input.sites,
            placement: input.placement,
            node: PhysNode::Project {
                input: Box::new(input.node),
                layout: input.layout,
                items,
                nullable: None,
                subqueries: Vec::new(),
            },
        };
        Ok((planned, rewritten))
    }
}
