// SPDX-License-Identifier: Apache-2.0
//! From a stream top-N's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_exec::Result;
use krishiv_exec::physical::{StreamTopNOutput, StreamTopNPlan};
use krishiv_state::{StateBackend, StateOperatorId};

use super::{StreamTopN, StreamTopNSpec, TopNOutput, internal};
use crate::dedup::{DedupKeyPart, DedupTime};
use crate::state_layout::{OperatorLayout, RestoreFrom};

fn partition_of(plan: &StreamTopNPlan) -> Vec<DedupKeyPart> {
    let keys = plan.partition_by.iter().map(|key| DedupKeyPart {
        ordinal: key.column,
        field: key.field,
        data_type: key.data_type.clone(),
    });
    keys.collect()
}

/// The name of the state that the operator of `plan` keeps, for its [`OperatorLayout`].
///
/// # Errors
/// Those of [`StreamTopN::state_name`].
pub fn topn_state_name(plan: &StreamTopNPlan, schema: &Schema) -> Result<String> {
    StreamTopN::state_name(&partition_of(plan), &plan.order_by, schema)
}

/// The spec of the operator that runs `plan`, whose input has the schema `schema`. Its state is in `backend` at
/// `layout` and starts from the checkpoint `restore` (`None` for new state).
///
/// # Errors
/// An internal error for a plan that is no top-N an operator can run ([`StreamTopNPlan::fault`]).
pub fn topn_spec(
    plan: &StreamTopNPlan,
    schema: SchemaRef,
    backend: Arc<dyn StateBackend>,
    layout: OperatorLayout,
    restore: Option<RestoreFrom>,
) -> Result<StreamTopNSpec> {
    if let Some(fault) = plan.fault() {
        return Err(internal(fault));
    }
    Ok(StreamTopNSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        partition_by: partition_of(plan),
        order_by: plan.order_by.clone(),
        function: plan.function,
        limit: plan.limit,
        retracts: plan.retracts,
        time: plan.time.map(|time| DedupTime {
            ordinal: time.column,
            window: time.window,
        }),
        output: match plan.output {
            StreamTopNOutput::Changelog => TopNOutput::Changelog,
            StreamTopNOutput::Complete => TopNOutput::Complete,
            StreamTopNOutput::Append => TopNOutput::Append,
        },
        backend,
        layout,
        restore,
    })
}

#[cfg(test)]
mod tests;
