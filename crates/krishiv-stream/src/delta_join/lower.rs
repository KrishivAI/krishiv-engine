// SPDX-License-Identifier: Apache-2.0
//! From a stream delta join's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::StreamDeltaJoinPlan;
use krishiv_exec::{Predicate, Result};
use krishiv_state::{StateBackend, StateOperatorId, StateSnapshot};

use super::{DeltaJoinSide, StreamDeltaJoinSpec, internal};

/// The spec of the operator that runs `plan`, whose inputs have the schemas `inputs` and whose output has `schema`.
///
/// `residual` is the plan's residual as a predicate (`krishiv_exec::physical::delta_join_residual`). The state is in
/// `backend` and starts from the snapshots `restore` (empty for new state).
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
    backend: Arc<dyn StateBackend>,
    restore: Vec<StateSnapshot>,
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
        backend,
        restore,
    })
}
