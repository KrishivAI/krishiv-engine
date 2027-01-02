// SPDX-License-Identifier: Apache-2.0
//! The stateless operators of a streaming plan (0.4 DS-2 design §2): the
//! filters, projections and generators above its source, as operators a streaming task
//! keeps for the whole run.
//!
//! A batch plan compiles its expressions once, with the query's start as
//! `current_timestamp()`. A streaming query's clock is the epoch's batch
//! time (S0 §2.1), so an [`EpochOperator`] compiles its expressions again
//! each time a task opens an epoch, with the time its [`TaskContext`]
//! carries ([`TaskContext::with_epoch_time`]).

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_plan::{AttrId, Expr, GeneratorKind, is_deterministic};
use krishiv_types::batch::Batch;

use super::compile::{Values, filter_op, generate_op, project_op};
use super::expand::expand_op;
use super::finalize::finalize_state;
use super::{EvalEnv, WorkerContext};
use crate::aggregate::{MomentRules, UdafEnv};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::operator::{LocalState, Operator, OperatorOutput};
use crate::operators::local_mut;
use crate::physical::{ExprEnv, PhysNode, PhysicalPlan, ProjectItemPlan, SubqueryPlan};

/// The operators of a streaming plan above its source.
pub struct StreamOperators<'a> {
    /// The node they read: the first one that is no filter, projection or
    /// generator.
    pub input: &'a PhysNode,
    /// The operators, the one that reads `input` first. Empty when the
    /// plan is its source alone.
    pub operators: Vec<Arc<dyn Operator>>,
}

impl fmt::Debug for StreamOperators<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.operators.iter().map(|o| o.name()).collect();
        f.debug_struct("StreamOperators")
            .field("input", self.input)
            .field("operators", &names)
            .finish()
    }
}

/// What the aggregates of `plan` read of its session: the moment rules and the
/// environment of its user-defined aggregates, as a batch aggregate gets them.
#[must_use]
pub fn stream_aggregate_rules(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
) -> (MomentRules, Option<UdafEnv>) {
    let mut env = EvalEnv::from_plan(plan.env());
    env.udfs.clone_from(&worker.udfs);
    (
        MomentRules::of(&env),
        UdafEnv::of(env.udfs.as_ref(), env.zone),
    )
}

/// The filters, projections and generators of `plan`, from its root down to the first
/// other node. `input_schema` answers that node's columns, and refuses it
/// when it is not a source a stream can read.
///
/// # Errors
/// `UNSUPPORTED_FEATURE` for a subquery, an aggregate state, a Python UDTF or
/// a nondeterministic expression, whatever `input_schema` returns, and the
/// errors of compiling the expressions.
pub fn stream_operators<'a>(
    plan: &'a PhysicalPlan,
    worker: &WorkerContext,
    input_schema: impl FnOnce(&'a PhysNode) -> Result<SchemaRef>,
) -> Result<StreamOperators<'a>> {
    stream_operators_over(plan.root(), plan.env(), worker, input_schema)
}

/// [`stream_operators`] of the part of a plan that ends with `node`: one fragment of a query cut at its
/// exchanges. `env` is the plan's.
///
/// # Errors
/// Those of [`stream_operators`].
pub fn stream_operators_over<'a>(
    node: &'a PhysNode,
    env: &ExprEnv,
    worker: &WorkerContext,
    input_schema: impl FnOnce(&'a PhysNode) -> Result<SchemaRef>,
) -> Result<StreamOperators<'a>> {
    operators_over(node, false, env, worker, input_schema)
}

/// [`stream_operators_over`] for a plan over changes, whose chain may also have expansions: each
/// gives a change's rows its weight.
///
/// # Errors
/// Those of [`stream_operators`].
pub fn change_operators_over<'a>(
    node: &'a PhysNode,
    env: &ExprEnv,
    worker: &WorkerContext,
    input_schema: impl FnOnce(&'a PhysNode) -> Result<SchemaRef>,
) -> Result<StreamOperators<'a>> {
    operators_over(node, true, env, worker, input_schema)
}

/// The chain that ends with `node`; `changes` takes expansions into it.
fn operators_over<'a>(
    mut node: &'a PhysNode,
    changes: bool,
    env: &ExprEnv,
    worker: &WorkerContext,
    input_schema: impl FnOnce(&'a PhysNode) -> Result<SchemaRef>,
) -> Result<StreamOperators<'a>> {
    let mut steps = Vec::new();
    loop {
        node = match node {
            PhysNode::Filter {
                input,
                layout,
                predicate,
                subqueries,
            } => {
                check("Filter", subqueries, std::iter::once(predicate.as_ref()))?;
                steps.push(Step::Filter {
                    layout: layout.clone(),
                    predicate: Arc::clone(predicate),
                });
                input
            }
            PhysNode::Project {
                input,
                layout,
                items,
                nullable,
                subqueries,
            } => {
                check_items("Project", subqueries, items)?;
                steps.push(Step::Project {
                    layout: layout.clone(),
                    items: items.clone(),
                    nullable: nullable.clone(),
                });
                input
            }
            PhysNode::Generate {
                input,
                layout,
                kind,
                outer,
                arg,
                subqueries,
            } => {
                if *kind == GeneratorKind::PythonUdtf {
                    return Err(unsupported("a Python UDTF in a streaming query"));
                }
                check("Generate", subqueries, std::iter::once(arg.as_ref()))?;
                steps.push(Step::Generate {
                    layout: layout.clone(),
                    kind: *kind,
                    outer: *outer,
                    arg: Arc::clone(arg),
                });
                input
            }
            PhysNode::Expand {
                input,
                layout,
                projections,
                nullable,
                subqueries,
            } if changes => {
                for items in projections {
                    check_items("Expand", subqueries, items)?;
                }
                steps.push(Step::Expand {
                    layout: layout.clone(),
                    projections: projections.clone(),
                    nullable: nullable.clone(),
                });
                input
            }
            _ => break,
        };
    }
    let mut schema = input_schema(node)?;
    let mut env = EvalEnv::from_plan(env);
    env.udfs.clone_from(&worker.udfs);
    let mut operators: Vec<Arc<dyn Operator>> = Vec::with_capacity(steps.len());
    for step in steps.into_iter().rev() {
        let op = EpochOperator::new(step, schema, env.clone())?;
        schema = op.schema();
        operators.push(Arc::new(op));
    }
    Ok(StreamOperators {
        input: node,
        operators,
    })
}

/// [`check`] of the projection `items`.
fn check_items(node: &str, subqueries: &[SubqueryPlan], items: &[ProjectItemPlan]) -> Result<()> {
    if items.iter().any(|i| finalize_state(i).is_some()) {
        return Err(unsupported("an aggregate in a streaming query"));
    }
    let exprs = items.iter().filter_map(|i| match i {
        ProjectItemPlan::Expr { expr, .. } => Some(expr.as_ref()),
        ProjectItemPlan::Column { .. } | ProjectItemPlan::NullOf { .. } => None,
    });
    check(node, subqueries, exprs)
}

/// Refuses what a stateless streaming operator cannot evaluate.
fn check<'e>(
    node: &str,
    subqueries: &[SubqueryPlan],
    mut exprs: impl Iterator<Item = &'e Expr>,
) -> Result<()> {
    if !subqueries.is_empty() {
        return Err(unsupported(&format!(
            "a subquery in a streaming query's {node}"
        )));
    }
    // A replayed epoch must give the rows it gave before.
    if exprs.any(|e| !is_deterministic(e)) {
        return Err(unsupported(&format!(
            "a nondeterministic expression in a streaming query's {node}"
        )));
    }
    Ok(())
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// One stateless operator as plan data.
enum Step {
    Filter {
        layout: Vec<AttrId>,
        predicate: Arc<Expr>,
    },
    Project {
        layout: Vec<AttrId>,
        items: Vec<ProjectItemPlan>,
        nullable: Option<Vec<bool>>,
    },
    Generate {
        layout: Vec<AttrId>,
        kind: GeneratorKind,
        outer: bool,
        arg: Arc<Expr>,
    },
    Expand {
        layout: Vec<AttrId>,
        projections: Vec<Vec<ProjectItemPlan>>,
        nullable: Vec<bool>,
    },
}

impl Step {
    fn compile(&self, input: &SchemaRef, env: &EvalEnv) -> Result<Arc<dyn Operator>> {
        let v = Values {
            env,
            subqueries: &[],
        };
        let run = || match self {
            Self::Filter { layout, predicate } => {
                filter_op(input, layout, predicate, &v).map(|f| f as Arc<dyn Operator>)
            }
            Self::Project {
                layout,
                items,
                nullable,
            } => project_op(input, layout, items, nullable.as_deref(), &v)
                .map(|p| p as Arc<dyn Operator>),
            Self::Generate {
                layout,
                kind,
                outer,
                arg,
            } => generate_op(input, layout, *kind, *outer, arg, &v).map(|g| g as Arc<dyn Operator>),
            Self::Expand {
                layout,
                projections,
                nullable,
            } => expand_op(input, layout, projections, nullable, &v),
        };
        // Compiling recurses once per expression level, as planning does.
        krishiv_common::stack::on_big_stack(run)
            .ok_or_else(|| internal("cannot start an instantiation thread".to_owned()))?
    }
}

/// A stateless operator whose expressions are compiled per epoch.
struct EpochOperator {
    step: Step,
    input: SchemaRef,
    env: EvalEnv,
    /// The output schema, which no clock changes.
    schema: SchemaRef,
}

/// One epoch's compiled operator and its own state.
struct Compiled {
    op: Arc<dyn Operator>,
    local: LocalState,
}

impl EpochOperator {
    fn new(step: Step, input: SchemaRef, env: EvalEnv) -> Result<Self> {
        let schema = step.compile(&input, &env)?.schema();
        Ok(Self {
            step,
            input,
            env,
            schema,
        })
    }
}

impl Operator for EpochOperator {
    fn name(&self) -> &'static str {
        match self.step {
            Step::Filter { .. } => "Filter",
            Step::Project { .. } => "Project",
            Step::Generate { .. } => "Generate",
            Step::Expand { .. } => "Expand",
        }
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn keeps_partitioning(&self) -> bool {
        !matches!(self.step, Step::Expand { .. })
    }

    fn stream_safe(&self) -> bool {
        true
    }

    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
        let micros = ctx.epoch_time().ok_or_else(|| {
            internal("a streaming operator opened without an epoch time".to_owned())
        })?;
        let mut env = self.env.clone();
        env.set_query_start_micros(micros);
        let op = self.step.compile(&self.input, &env)?;
        let local = op.local_state(ctx)?;
        Ok(Box::new(Compiled { op, local }))
    }

    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let Compiled { op, local } = local_mut::<Compiled>(local, self.name())?;
        op.execute(input, local)
    }

    fn finish(&self, local: &mut LocalState) -> Result<Option<Batch>> {
        let Compiled { op, local } = local_mut::<Compiled>(local, self.name())?;
        op.finish(local)
    }
}

#[cfg(test)]
mod tests;
