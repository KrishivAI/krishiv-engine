// SPDX-License-Identifier: Apache-2.0
//! From a stream deduplication's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::Result;
use krishiv_exec::physical::{StreamDedupKind, StreamDedupPlan};
use krishiv_state::{StateBackend, StateOperatorId};

use super::{DedupKeyPart, DedupKind, DedupTime, StreamDedup, StreamDedupSpec, internal};
use crate::state_layout::{OperatorLayout, RestoreFrom};
use crate::ttl::TtlStart;

fn kind_of(plan: &StreamDedupPlan) -> DedupKind {
    match plan.kind {
        StreamDedupKind::Keys => DedupKind::Keys,
        StreamDedupKind::WithinWatermark { delay_us } => DedupKind::WithinWatermark { delay_us },
    }
}

/// The names of the states that the operator of `plan` keeps, for its [`OperatorLayout`].
///
/// # Errors
/// Those of [`StreamDedup::state_names`].
pub fn dedup_state_names(plan: &StreamDedupPlan) -> Result<Vec<String>> {
    let keys: Vec<_> = plan.keys.iter().map(|key| key.data_type.clone()).collect();
    StreamDedup::state_names(&keys, kind_of(plan))
}

/// The spec of the operator that runs `plan`, whose input has the schema `schema`. Its state is in `backend` at
/// `layout` and starts from the checkpoint `restore` (`None` for new state).
///
/// # Errors
/// An internal error for a plan that is no deduplication ([`StreamDedupPlan::fault`]).
pub fn dedup_spec(
    plan: &StreamDedupPlan,
    schema: SchemaRef,
    backend: Arc<dyn StateBackend>,
    layout: OperatorLayout,
    restore: Option<RestoreFrom>,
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
        kind: kind_of(plan),
        backend,
        layout,
        restore,
        ttl: TtlStart::default(),
    })
}

#[cfg(test)]
mod tests;
