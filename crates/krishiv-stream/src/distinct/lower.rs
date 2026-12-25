// SPDX-License-Identifier: Apache-2.0
//! From a stream distinct's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::Result;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::StreamDistinctPlan;
use krishiv_state::{StateBackend, StateOperatorId, StateSnapshot};

use super::{StreamDistinctSpec, internal};

/// The spec of the operator that runs `plan`, whose input has the schema `schema`. Its state is in `backend` and
/// starts from the snapshots `restore` (empty for new state).
///
/// # Errors
/// An internal error for a distinct aggregate's arguments, or keys that are not every column in order.
pub fn distinct_spec(
    plan: &StreamDistinctPlan,
    schema: SchemaRef,
    late: LateRetraction,
    backend: Arc<dyn StateBackend>,
    restore: Vec<StateSnapshot>,
) -> Result<StreamDistinctSpec> {
    if !plan.args.is_empty() {
        return Err(internal(
            "a stream distinct over a distinct aggregate's arguments is not supported yet",
        ));
    }
    if !plan.keys.iter().copied().eq(0..schema.fields().len()) {
        return Err(internal(
            "a stream distinct keys every column of its input, in order",
        ));
    }
    Ok(StreamDistinctSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        late,
        backend,
        restore,
    })
}
