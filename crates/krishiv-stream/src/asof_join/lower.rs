// SPDX-License-Identifier: Apache-2.0
//! From a stream as-of join's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::ivm::ordered::AsOfOptions;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::{DeltaJoinInput, StreamAsOfJoinPlan};
use krishiv_exec::{Predicate, Result};
use krishiv_state::StateOperatorId;

use super::{StreamAsOfJoin, StreamAsOfJoinSpec, column_type};
use crate::delta_join::{DeltaJoinSide, StreamDeltaJoinSpec};
use crate::ivm_state::internal;
use crate::join::lower::JoinState;

/// The spec of `plan` over `inputs`, the schemas of its two inputs. `residual` is `plan`'s, made over `schema`: both
/// inputs' projected columns, left first.
///
/// # Errors
/// An internal error when `inputs` or `residual` do not fit `plan`.
pub fn as_of_join_spec(
    plan: &StreamAsOfJoinPlan,
    inputs: Vec<SchemaRef>,
    residual: Option<Arc<dyn Predicate>>,
    schema: SchemaRef,
    late: LateRetraction,
    state: JoinState,
) -> Result<StreamAsOfJoinSpec> {
    if inputs.len() != plan.inputs.len() {
        let (planned, given) = (plan.inputs.len(), inputs.len());
        return Err(internal(format!(
            "a stream as-of join of {planned} inputs got {given} schemas"
        )));
    }
    if plan.residual.is_some() != residual.is_some() {
        return Err(internal(
            "a stream as-of join's residual does not fit its plan",
        ));
    }
    let side = |(schema, input): (SchemaRef, &DeltaJoinInput)| DeltaJoinSide {
        schema,
        keys: input.keys.clone(),
        projection: input.projection.clone(),
    };
    let keys = plan.inputs.first().map_or(0, |input| input.keys.len());
    Ok(StreamAsOfJoinSpec {
        join: StreamDeltaJoinSpec {
            operator: StateOperatorId(plan.operator_id.0),
            inputs: inputs.into_iter().zip(&plan.inputs).map(side).collect(),
            null_safe: vec![false; keys],
            residual,
            schema,
            late,
            backend: state.backend,
            layout: state.layout,
            restore: state.restore,
        },
        left_value: plan.left_value,
        right_value: plan.right_value,
        ties: plan.ties.clone(),
        forward: plan.forward,
        allow_exact: plan.allow_exact,
        left_outer: plan.left_outer,
    })
}

/// The names of the states of `plan` over inputs of the schemas `inputs`.
///
/// # Errors
/// An internal error when `inputs` do not fit `plan`; the errors of [`StreamAsOfJoin::state_names`].
pub fn as_of_join_state_names(
    plan: &StreamAsOfJoinPlan,
    inputs: &[SchemaRef],
) -> Result<Vec<String>> {
    let ([left, right], [side, _]) = (inputs, plan.inputs.as_slice()) else {
        return Err(internal("a stream as-of join has two inputs"));
    };
    let types = |schema: &SchemaRef, columns: &[usize]| {
        let types = columns.iter().map(|&column| column_type(schema, column));
        types.collect::<Result<Vec<_>>>()
    };
    StreamAsOfJoin::state_names(
        StateOperatorId(plan.operator_id.0),
        &types(left, &side.keys)?,
        &column_type(left, plan.left_value)?,
        &types(right, &plan.ties)?,
        AsOfOptions {
            forward: plan.forward,
            allow_exact: plan.allow_exact,
            left_outer: plan.left_outer,
            conditional: plan.residual.is_some(),
        },
    )
}
