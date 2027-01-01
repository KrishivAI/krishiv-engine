// SPDX-License-Identifier: Apache-2.0
//! From a stream distinct's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_exec::Result;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::StreamDistinctPlan;
use krishiv_state::{StateBackend, StateOperatorId};
use krishiv_types::DataType;

use super::{StreamDistinct, StreamDistinctSpec, internal};
use crate::state_layout::{OperatorLayout, RestoreFrom};

/// The spec of the operator that runs `plan`, whose input has the schema `schema`: a row is the plan's keys, then its
/// distinct arguments, routed by the keys. The state is in `backend` and
/// starts from the checkpoint `restore` (`None` for new state).
///
/// # Errors
/// An internal error for a plan with no arguments whose keys are not every column in order, or a column the input
/// does not have.
pub fn distinct_spec(
    plan: &StreamDistinctPlan,
    schema: SchemaRef,
    late: LateRetraction,
    backend: Arc<dyn StateBackend>,
    layout: OperatorLayout,
    restore: Option<RestoreFrom>,
) -> Result<StreamDistinctSpec> {
    if plan.args.is_empty() && !plan.keys.iter().copied().eq(0..schema.fields().len()) {
        return Err(internal(
            "a stream distinct with no arguments keys every column of its input, in order",
        ));
    }
    let columns = [plan.keys.as_slice(), &plan.args].concat();
    if let Some(column) = columns.iter().find(|&&c| c >= schema.fields().len()) {
        return Err(internal(format!(
            "a stream distinct reads column {column}, which its input does not have"
        )));
    }
    Ok(StreamDistinctSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        columns,
        group_columns: plan.keys.len(),
        late,
        backend,
        layout,
        restore,
    })
}

/// The names of the states of `plan` over `schema`.
///
/// # Errors
/// An internal error for a column the input does not have; the errors of [`StreamDistinct::state_names`].
pub fn distinct_state_names(plan: &StreamDistinctPlan, schema: &Schema) -> Result<[String; 2]> {
    let types = [plan.keys.as_slice(), &plan.args]
        .concat()
        .into_iter()
        .map(|column| {
            let field = schema.fields().get(column).ok_or_else(|| {
                internal(format!(
                    "a stream distinct reads column {column}, which its input does not have"
                ))
            })?;
            DataType::from_arrow_field(field)
        })
        .collect::<Result<Vec<_>>>()?;
    StreamDistinct::state_names(StateOperatorId(plan.operator_id.0), &types)
}
