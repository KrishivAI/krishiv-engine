// SPDX-License-Identifier: Apache-2.0
//! From a stream top-N's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::Result;
use krishiv_exec::physical::{StreamTopNOutput, StreamTopNPlan};
use krishiv_state::{StateBackend, StateOperatorId, StateSnapshot};

use super::{StreamTopNSpec, TopNOutput, internal};
use crate::dedup::{DedupKeyPart, DedupTime};

/// The spec of the operator that runs `plan`, whose input has the schema `schema`. Its state is in `backend` and starts
/// from the snapshots `restore` (empty for new state).
///
/// # Errors
/// An internal error for a plan that is no top-N an operator can run ([`StreamTopNPlan::fault`]).
pub fn topn_spec(
    plan: &StreamTopNPlan,
    schema: SchemaRef,
    backend: Arc<dyn StateBackend>,
    restore: Vec<StateSnapshot>,
) -> Result<StreamTopNSpec> {
    if let Some(fault) = plan.fault() {
        return Err(internal(fault));
    }
    let partition_by = plan.partition_by.iter().map(|key| DedupKeyPart {
        ordinal: key.column,
        field: key.field,
        data_type: key.data_type.clone(),
    });
    Ok(StreamTopNSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        partition_by: partition_by.collect(),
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
        restore,
    })
}

#[cfg(test)]
mod tests;
