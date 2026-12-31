// SPDX-License-Identifier: Apache-2.0
//! From a stream deduplication's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::Result;
use krishiv_exec::physical::{StreamDedupKind, StreamDedupPlan};
use krishiv_state::{StateBackend, StateOperatorId, StateSnapshot};

use super::{DedupKeyPart, DedupKind, DedupTime, StreamDedupSpec, internal};

/// The spec of the operator that runs `plan`, whose input has the schema `schema`. Its state is in `backend` and starts
/// from the snapshots `restore` (empty for new state).
///
/// # Errors
/// An internal error for a plan that is no deduplication ([`StreamDedupPlan::fault`]).
pub fn dedup_spec(
    plan: &StreamDedupPlan,
    schema: SchemaRef,
    backend: Arc<dyn StateBackend>,
    restore: Vec<StateSnapshot>,
) -> Result<StreamDedupSpec> {
    if let Some(fault) = plan.fault() {
        return Err(internal(fault));
    }
    let keys = plan.keys.iter().map(|key| DedupKeyPart {
        ordinal: key.column,
        field: key.field,
        data_type: key.data_type.clone(),
    });
    Ok(StreamDedupSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        keys: keys.collect(),
        time: plan.time.map(|time| DedupTime {
            ordinal: time.column,
            window: time.window,
        }),
        kind: plan.kind.into(),
        backend,
        restore,
    })
}

impl From<StreamDedupKind> for DedupKind {
    fn from(kind: StreamDedupKind) -> Self {
        match kind {
            StreamDedupKind::Keys => Self::Keys,
            StreamDedupKind::WithinWatermark { delay_us } => Self::WithinWatermark { delay_us },
        }
    }
}

#[cfg(test)]
mod tests;
