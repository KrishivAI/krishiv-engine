// SPDX-License-Identifier: Apache-2.0
//! From the plan node of an incremental operator to the operator a task runs.
//!
//! [`ivm_operator`] builds one node over the schemas of its inputs; the operator's own
//! [`schema`](StreamStateOp::schema) is the input of the node above it. The leaves of an incremental plan are
//! built by [`delta_scan`](crate::delta_scan::delta_scan), and exchanges are the caller's: this module does
//! not cut a plan into fragments.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_exec::Result;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::{
    DeltaJoinInput, ExprEnv, OperatorId, PhysNode, WorkerContext, delta_join_residual,
    match_join_residual,
};
use krishiv_state::StateBackend;

use crate::aggregate::incremental::StreamIncAggregate;
use crate::aggregate::incremental::lower::{inc_aggregate_spec, inc_aggregate_state_names};
use crate::aggregate::lower::StreamAggregateEval;
use crate::delta_join::StreamDeltaJoin;
use crate::delta_join::lower::{delta_join_spec, delta_join_state_names};
use crate::distinct::StreamDistinct;
use crate::distinct::lower::{distinct_spec, distinct_state_names};
use crate::ivm_state::internal;
use crate::join::lower::JoinState;
use crate::match_join::StreamMatchJoin;
use crate::match_join::lower::{match_join_spec, match_join_state_names};
use crate::operator::StreamStateOp;
use crate::recompute::StreamRecomputeGroups;
use crate::recompute::lower::{recompute_spec, recompute_state_names};
use crate::state_layout::{OperatorLayout, RestoreFrom};

#[cfg(test)]
pub(crate) mod tests;

/// What the incremental operators of one task share.
#[derive(Debug, Clone)]
pub struct IvmEnv<'a> {
    /// How expressions are evaluated: a join's residual condition.
    pub expr: &'a ExprEnv,
    /// The worker the expressions are built on.
    pub worker: &'a WorkerContext,
    /// What a retraction of a row the state does not hold does.
    pub late: LateRetraction,
    /// How aggregates are evaluated.
    pub eval: StreamAggregateEval,
    /// Where state is kept.
    pub backend: Arc<dyn StateBackend>,
    /// The snapshots each operator starts from; an operator that is not here starts empty.
    pub restore: BTreeMap<OperatorId, RestoreFrom>,
    /// The slots of every operator's states ([`ivm_state_names`]).
    pub layouts: BTreeMap<OperatorId, OperatorLayout>,
}

impl IvmEnv<'_> {
    fn restore(&self, operator: OperatorId) -> Option<RestoreFrom> {
        self.restore.get(&operator).cloned()
    }

    fn layout(&self, operator: OperatorId) -> OperatorLayout {
        self.layouts.get(&operator).cloned().unwrap_or_default()
    }

    fn join_state(&self, operator: OperatorId) -> JoinState {
        JoinState {
            backend: Arc::clone(&self.backend),
            layout: self.layout(operator),
            restore: self.restore(operator),
            // No caller of these operators gives them a spill directory.
            spill: None,
        }
    }
}

/// The operator of `node`, whose inputs have the schemas `inputs`, in order.
///
/// # Errors
/// `INTERNAL_ERROR` when `node` is not a stateful incremental operator, when it does not have as many inputs as
/// `inputs`, or when the plan does not fit them; the operator's own errors otherwise.
pub fn ivm_operator(
    node: &PhysNode,
    inputs: Vec<SchemaRef>,
    env: &IvmEnv<'_>,
) -> Result<Arc<dyn StreamStateOp>> {
    let backend = Arc::clone(&env.backend);
    Ok(match node {
        PhysNode::StreamDeltaJoin(plan) => {
            let schema = joined_schema(&plan.inputs, &inputs)?;
            let residual = delta_join_residual(plan, &schema, env.expr, env.worker)?;
            let state = env.join_state(plan.operator_id);
            let spec = delta_join_spec(plan, inputs, residual, schema, env.late, state)?;
            Arc::new(StreamDeltaJoin::new(spec)?)
        }
        PhysNode::StreamMatchJoin(plan) => {
            let schema = joined_schema(&plan.inputs, &inputs)?;
            let residual = match_join_residual(plan, &schema, env.expr, env.worker)?;
            let state = env.join_state(plan.operator_id);
            let spec = match_join_spec(plan, inputs, residual, schema, env.late, state)?;
            Arc::new(StreamMatchJoin::new(spec)?)
        }
        PhysNode::StreamRecomputeGroups(plan) => {
            let input = only_input(inputs)?;
            let layout = env.layout(plan.operator_id);
            let restore = env.restore(plan.operator_id);
            let spec = recompute_spec(
                plan,
                input,
                env.late,
                env.eval.clone(),
                backend,
                layout,
                restore,
            )?;
            Arc::new(StreamRecomputeGroups::new(spec)?)
        }
        PhysNode::StreamIncAggregate(plan) => {
            let input = only_input(inputs)?;
            let layout = env.layout(plan.operator_id);
            let restore = env.restore(plan.operator_id);
            let spec = inc_aggregate_spec(
                plan,
                input,
                env.late,
                env.eval.clone(),
                backend,
                layout,
                restore,
            )?;
            Arc::new(StreamIncAggregate::new(spec)?)
        }
        PhysNode::StreamDistinct(plan) => {
            let input = only_input(inputs)?;
            let layout = env.layout(plan.operator_id);
            let restore = env.restore(plan.operator_id);
            let spec = distinct_spec(plan, input, env.late, backend, layout, restore)?;
            Arc::new(StreamDistinct::new(spec)?)
        }
        _ => {
            return Err(internal(
                "the plan node is not a stateful incremental operator",
            ));
        }
    })
}

/// The names of the states of the operator that runs `node` over inputs of the schemas `inputs`.
///
/// # Errors
/// As [`ivm_operator`].
pub fn ivm_state_names(node: &PhysNode, inputs: &[SchemaRef]) -> Result<Vec<String>> {
    let input = || only_input(inputs.to_vec());
    match node {
        PhysNode::StreamDeltaJoin(plan) => delta_join_state_names(plan, inputs),
        PhysNode::StreamMatchJoin(plan) => match_join_state_names(plan, inputs),
        PhysNode::StreamRecomputeGroups(plan) => {
            Ok(recompute_state_names(plan, &*input()?)?.into())
        }
        PhysNode::StreamIncAggregate(plan) => inc_aggregate_state_names(plan, &*input()?),
        PhysNode::StreamDistinct(plan) => Ok(distinct_state_names(plan, &*input()?)?.into()),
        _ => Err(internal(
            "the plan node is not a stateful incremental operator",
        )),
    }
}

fn only_input(inputs: Vec<SchemaRef>) -> Result<SchemaRef> {
    <[SchemaRef; 1]>::try_from(inputs)
        .map(|[input]| input)
        .map_err(|inputs| {
            internal(format!(
                "an incremental operator of one input has {}",
                inputs.len()
            ))
        })
}

/// The columns a join keeps of each input, in input order.
fn joined_schema(sides: &[DeltaJoinInput], inputs: &[SchemaRef]) -> Result<SchemaRef> {
    if sides.len() != inputs.len() {
        return Err(internal(format!(
            "an incremental join of {} inputs has the schemas of {}",
            sides.len(),
            inputs.len()
        )));
    }
    let mut fields = Vec::new();
    for (side, schema) in sides.iter().zip(inputs) {
        for &column in &side.projection {
            let field = schema.fields().get(column).ok_or_else(|| {
                internal("an incremental join projects a column its input does not have")
            })?;
            fields.push(Arc::clone(field));
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}
