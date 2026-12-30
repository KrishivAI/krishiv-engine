// SPDX-License-Identifier: Apache-2.0
//! From a stream match join's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::StreamMatchJoinPlan;
use krishiv_exec::{Predicate, Result};
use krishiv_state::{StateBackend, StateOperatorId, StateSnapshot};

use super::StreamMatchJoinSpec;
use crate::delta_join::{DeltaJoinSide, StreamDeltaJoinSpec};
use crate::ivm_state::internal;

/// The spec of `plan` over `inputs`, the schemas of its two inputs. `residual` is `plan`'s, made over `schema`: both
/// inputs' projected columns, left first.
///
/// # Errors
/// An internal error when `inputs` or `residual` do not fit `plan`.
pub fn match_join_spec(
    plan: &StreamMatchJoinPlan,
    inputs: Vec<SchemaRef>,
    residual: Option<Arc<dyn Predicate>>,
    schema: SchemaRef,
    late: LateRetraction,
    backend: Arc<dyn StateBackend>,
    restore: Vec<StateSnapshot>,
) -> Result<StreamMatchJoinSpec> {
    if inputs.len() != plan.inputs.len() {
        let (planned, given) = (plan.inputs.len(), inputs.len());
        return Err(internal(format!(
            "a stream match join of {planned} inputs got {given} schemas"
        )));
    }
    if plan.residual.is_some() != residual.is_some() {
        return Err(internal(
            "a stream match join's residual does not fit its plan",
        ));
    }
    let side =
        |(schema, input): (SchemaRef, &krishiv_exec::physical::DeltaJoinInput)| DeltaJoinSide {
            schema,
            keys: input.keys.clone(),
            projection: input.projection.clone(),
        };
    let join = StreamDeltaJoinSpec {
        operator: StateOperatorId(plan.operator_id.0),
        inputs: inputs.into_iter().zip(&plan.inputs).map(side).collect(),
        null_safe: plan.null_safe.clone(),
        residual,
        schema,
        late,
        backend,
        restore,
    };
    Ok(StreamMatchJoinSpec {
        join,
        join_type: plan.join_type,
    })
}
