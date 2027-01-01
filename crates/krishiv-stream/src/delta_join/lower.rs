// SPDX-License-Identifier: Apache-2.0
//! From a stream delta join's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::ivm::arrangement::JoinKey;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::{DeltaJoinInput, StreamDeltaJoinPlan};
use krishiv_exec::{Predicate, Result};
use krishiv_state::StateOperatorId;
use krishiv_types::DataType;

use super::{DeltaJoinSide, StreamDeltaJoin, StreamDeltaJoinSpec, internal};
use crate::join::lower::JoinState;

/// The spec of the operator that runs `plan`, whose inputs have the schemas `inputs` and whose output has `schema`.
///
/// `residual` is the plan's residual as a predicate (`krishiv_exec::physical::delta_join_residual`). The state is in
/// `backend` and starts from the checkpoint `restore` (`None` for new state).
///
/// # Errors
/// An internal error when `inputs` has another length than the plan's inputs, or when only one of the plan's residual
/// and `residual` is there.
pub fn delta_join_spec(
    plan: &StreamDeltaJoinPlan,
    inputs: Vec<SchemaRef>,
    residual: Option<Arc<dyn Predicate>>,
    schema: SchemaRef,
    late: LateRetraction,
    state: JoinState,
) -> Result<StreamDeltaJoinSpec> {
    if plan.inputs.len() != inputs.len() {
        return Err(internal(
            "a stream delta join needs a schema for each of its inputs",
        ));
    }
    if plan.residual.is_some() != residual.is_some() {
        return Err(internal(
            "a stream delta join's residual and its predicate do not match",
        ));
    }
    let inputs = plan
        .inputs
        .iter()
        .zip(inputs)
        .map(|(input, schema)| DeltaJoinSide {
            schema,
            keys: input.keys.clone(),
            projection: input.projection.clone(),
        })
        .collect();
    Ok(StreamDeltaJoinSpec {
        operator: StateOperatorId(plan.operator_id.0),
        inputs,
        null_safe: plan.null_safe.clone(),
        residual,
        schema,
        late,
        backend: state.backend,
        layout: state.layout,
        restore: state.restore,
    })
}

/// The names of the states of `plan` over inputs of the schemas `inputs`.
///
/// # Errors
/// An internal error for a key column its input does not have; the errors of [`StreamDeltaJoin::state_names`].
pub fn delta_join_state_names(
    plan: &StreamDeltaJoinPlan,
    inputs: &[SchemaRef],
) -> Result<Vec<String>> {
    let keys = join_keys(&plan.inputs, inputs, &plan.null_safe)?;
    StreamDeltaJoin::state_names(StateOperatorId(plan.operator_id.0), inputs.len(), &keys)
}

/// The key of a join, from its first input: the key columns of every input have the same types.
pub(crate) fn join_keys(
    sides: &[DeltaJoinInput],
    inputs: &[SchemaRef],
    null_safe: &[bool],
) -> Result<Vec<JoinKey>> {
    let (Some(side), Some(schema)) = (sides.first(), inputs.first()) else {
        return Err(internal("an incremental join has no input"));
    };
    side.keys
        .iter()
        .zip(null_safe)
        .map(|(&column, &null_safe)| {
            let field = schema.fields().get(column).ok_or_else(|| {
                internal(format!(
                    "input 0 of an incremental join has no key column {column}"
                ))
            })?;
            Ok(JoinKey {
                data_type: DataType::from_arrow_field(field)?,
                null_safe,
            })
        })
        .collect()
}
