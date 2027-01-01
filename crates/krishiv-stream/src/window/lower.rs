// SPDX-License-Identifier: Apache-2.0
//! From a stream window's plan node to the operator's spec.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_exec::Result;
use krishiv_exec::aggregate::MomentRules;
use krishiv_exec::physical::{StreamWindowOutput, StreamWindowPlan};
use krishiv_kernels::datetime::ZoneRef;
use krishiv_memory::SpillScope;
use krishiv_state::{StateBackend, StateOperatorId};

use super::{StreamWindow, StreamWindowSpec, WindowOutput, internal};
use crate::dedup::{DedupKeyPart, DedupTime};
use crate::state_layout::{OperatorLayout, RestoreFrom};

/// What a window takes from the query it runs in.
#[derive(Debug, Clone)]
pub struct WindowSession {
    /// The query's `spark.sql.ansi.enabled`.
    pub ansi: bool,
    /// The query's time zone.
    pub zone: ZoneRef,
    /// The query's rules for the moment aggregates.
    pub moments: MomentRules,
    /// Where a partition that does not fit in memory goes while it is computed.
    pub spill: Option<SpillScope>,
}

fn partition_of(plan: &StreamWindowPlan) -> Vec<DedupKeyPart> {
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
/// Those of [`StreamWindow::state_name`].
pub fn window_state_name(plan: &StreamWindowPlan, schema: &Schema) -> Result<String> {
    StreamWindow::state_name(&partition_of(plan), &plan.order_by, schema)
}

/// The spec of the operator that runs `plan`, whose input has the schema `schema`, in a query with the settings
/// `session`. Its state is in `backend` at `layout` and starts from the checkpoint `restore` (`None` for new state).
///
/// # Errors
/// An internal error for a plan that is no window an operator can run ([`StreamWindowPlan::fault`]).
pub fn window_spec(
    plan: &StreamWindowPlan,
    schema: SchemaRef,
    session: WindowSession,
    backend: Arc<dyn StateBackend>,
    layout: OperatorLayout,
    restore: Option<RestoreFrom>,
) -> Result<StreamWindowSpec> {
    if let Some(fault) = plan.fault() {
        return Err(internal(fault));
    }
    Ok(StreamWindowSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        partition_by: partition_of(plan),
        order_by: plan.order_by.clone(),
        functions: plan.functions.clone(),
        ansi: session.ansi,
        zone: session.zone,
        moments: session.moments,
        spill: session.spill,
        retracts: plan.retracts,
        time: plan.time.map(|time| DedupTime {
            ordinal: time.column,
            window: time.window,
        }),
        output: match plan.output {
            StreamWindowOutput::Changelog => WindowOutput::Changelog,
            StreamWindowOutput::Append => WindowOutput::Append,
        },
        backend,
        layout,
        restore,
    })
}
