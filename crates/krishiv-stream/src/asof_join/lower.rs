// SPDX-License-Identifier: Apache-2.0
//! From a stream as-of join's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::{DeltaJoinInput, StreamAsOfJoinPlan};
use krishiv_exec::{Predicate, Result};
use krishiv_state::{StateBackend, StateOperatorId, StateSnapshot};

use super::StreamAsOfJoinSpec;
use crate::delta_join::{DeltaJoinSide, StreamDeltaJoinSpec};
use crate::ivm_state::internal;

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
    backend: Arc<dyn StateBackend>,
    restore: Vec<StateSnapshot>,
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
            backend,
            restore,
        },
        left_value: plan.left_value,
        right_value: plan.right_value,
        ties: plan.ties.clone(),
        forward: plan.forward,
        allow_exact: plan.allow_exact,
        left_outer: plan.left_outer,
    })
}
