// SPDX-License-Identifier: Apache-2.0
//! From a stream limit's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::physical::StreamLimitPlan;
use krishiv_state::{StateBackend, StateOperatorId};

use super::StreamLimitSpec;
use crate::state_layout::{OperatorLayout, RestoreFrom};

/// The spec of the operator that runs `plan`, whose input has the schema `schema`. Its state is in `backend` at
/// `layout` and starts from the checkpoint `restore` (`None` for new state).
#[must_use]
pub fn limit_spec(
    plan: &StreamLimitPlan,
    schema: SchemaRef,
    backend: Arc<dyn StateBackend>,
    layout: OperatorLayout,
    restore: Option<RestoreFrom>,
) -> StreamLimitSpec {
    StreamLimitSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        limit: plan.limit,
        backend,
        layout,
        restore,
    }
}

#[cfg(test)]
mod tests;
