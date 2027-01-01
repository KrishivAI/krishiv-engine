// SPDX-License-Identifier: Apache-2.0
//! From the checkpoint a refresh starts with to its plan: the names of its sources, what the start compares, and the
//! plan lowered over the state that was found.
//!
//! A stream may start an operator that is new in its plan with no state. A refresh that reads only changes may not:
//! the operator never sees the rows before them, and the view would be wrong with no error. So here an operator starts
//! empty only when no version of its tables was read before.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    ErrorClass, KrishivError, StreamingStatefulOperatorNotMatchInStateMetadata,
};
use krishiv_common::names::quote_parts;
use krishiv_exec::Result;
use krishiv_exec::physical::{
    OperatorId, PhysNode, PhysicalPlan, StreamDeltaScanPlan, WorkerContext,
};
use krishiv_plan::ReadSource;
use krishiv_state::{MemoryBackend, StateBackend, StateOperatorId};
use krishiv_types::stream::QueryId;

use super::lower::{ChangeBinding, LoweredRefresh, RefreshState, lower_refresh, unsupported};
use super::state::with_state_ids;
use crate::aggregate::lower::StreamAggregateEval;
use crate::ivm_state::internal;
use crate::plan_check::{Matching, OnDefinitionChange, OperatorDescriptor};
use crate::recovery::{AssignedState, FallBackFacts, SourceFacts, StateAssignment, StatePlan};
use crate::source_ids::PlanSources;

#[cfg(test)]
mod tests;

/// The names of the plan's change scans, left to right: what a checkpoint knows their offsets by.
///
/// The next plan may read the tables in another order. Scans of one table are numbered: all of them are at one
/// version, so it does not matter which is which.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a scan of something that is not a table.
pub fn source_names(plan: &PhysicalPlan) -> Result<PlanSources> {
    fn visit<'p>(node: &'p PhysNode, scans: &mut Vec<&'p StreamDeltaScanPlan>) {
        if let PhysNode::StreamDeltaScan(scan) = node {
            scans.push(scan);
        }
        for child in node.children() {
            visit(child, scans);
        }
    }
    let mut scans = Vec::new();
    visit(plan.root(), &mut scans);
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let names = scans.into_iter().map(|scan| {
        let ReadSource::Table { name, .. } = &scan.scan.scan.source else {
            return Err(unsupported(
                "an incremental refresh from a source that is not a table",
            ));
        };
        let name = quote_parts(name);
        let nth = seen.entry(name.clone()).or_default();
        *nth += 1;
        Ok(match *nth {
            1 => name,
            nth => format!("{name}#{nth}"),
        })
    });
    Ok(PlanSources::Named(names.collect::<Result<_>>()?))
}

/// What a start of the refresh compares with its checkpoint. A stored operator without a partner in the plan, or whose
/// definition changed, is refused ([`state_does_not_fit`]).
#[must_use]
pub fn state_plan(
    query: QueryId,
    refresh: &LoweredRefresh,
    partitions: u32,
    sources: Vec<SourceFacts>,
) -> StatePlan {
    StatePlan {
        query,
        operators: (refresh.operators().iter())
            .map(|(_, operator)| operator.clone())
            .collect(),
        matching: Matching::Lineage,
        schema_check: true,
        // `Matching::Lineage` refuses a changed definition whatever this says.
        on_definition_change: OnDefinitionChange::Error,
        partitions,
        fall_back: FallBackFacts::default(),
        sources,
    }
}

/// Lowers `plan` over the state `assignment` gives its operators; `bind` as for [`lower_refresh`]. `restored` says
/// whether the start found a checkpoint, whose offsets the sources then go on from.
///
/// # Errors
/// Those of [`lower_refresh`]; one that [`state_does_not_fit`] when an operator lacks state for rows this refresh does
/// not read; `INTERNAL_ERROR` when `assignment` is not of this plan.
pub fn lower_assigned(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    eval: StreamAggregateEval,
    assignment: &StateAssignment,
    restored: bool,
    mut bind: impl FnMut(&StreamDeltaScanPlan) -> Result<ChangeBinding>,
) -> Result<LoweredRefresh> {
    let ids: Vec<StateOperatorId> = assignment.operators.iter().map(|op| op.id).collect();
    let plan = with_state_ids(plan, &ids)?;
    let backend: Arc<dyn StateBackend> = match &assignment.backend {
        Some(backend) => Arc::clone(backend),
        None if ids.is_empty() => Arc::new(MemoryBackend::new()),
        None => {
            return Err(internal(
                "a refresh with state was started without a place for it",
            ));
        }
    };
    let state = RefreshState {
        backend,
        restore: (assignment.operators.iter())
            .filter_map(|op| Some((OperatorId(op.id.0), op.restore.clone()?)))
            .collect(),
        layouts: (assignment.operators.iter())
            .map(|op| (OperatorId(op.id.0), op.layout.clone()))
            .collect(),
        eval,
    };
    // Whether rows were read before this refresh, which only the state still has.
    let mut read_before = restored;
    let lowered = lower_refresh(&plan, worker, &state, |scan| {
        let binding = bind(scan)?;
        read_before |= binding.range.from.is_some();
        Ok(binding)
    })?;
    let own = lowered.operators().iter().map(|(_, operator)| operator);
    if !own.eq(assignment.operators.iter().map(|op| &op.descriptor)) {
        return Err(internal("a refresh was given the state of another plan"));
    }
    if read_before {
        check_complete(&assignment.operators, assignment.partitions)?;
    }
    Ok(lowered)
}

/// Every operator with state has a snapshot for each partition, and the checkpoint knows all its states.
fn check_complete(operators: &[AssignedState], partitions: u32) -> Result<()> {
    for op in operators {
        let found = op.restore.as_ref().map_or(0, |from| from.snapshots.len());
        let missing = if u32::try_from(found) == Ok(partitions) {
            op.new_states.first()
        } else {
            op.descriptor.states.keys().next()
        };
        if let Some(name) = missing {
            return Err(missing_state(operators, op, name));
        }
    }
    Ok(())
}

/// The error of a refresh that reads changes over a checkpoint without any epoch.
pub(super) fn lost_checkpoint(operators: &[AssignedState]) -> KrishivError {
    does_not_pair(
        operators,
        "the refresh reads only the changes of its tables, and the checkpoint that says what the view already holds \
         is gone"
            .to_owned(),
    )
}

fn missing_state(operators: &[AssignedState], of: &AssignedState, name: &str) -> KrishivError {
    let why = format!(
        "the refresh reads only the changes of its tables, and the checkpoint does not have state `{name}` of the `{}` \
         operator for the rows before them",
        of.descriptor.kind.spark_name()
    );
    does_not_pair(operators, why)
}

/// The error of the plan check for operators that do not pair, whose parameters are Spark's.
fn does_not_pair(operators: &[AssignedState], why: String) -> KrishivError {
    let render = |operators: &mut dyn Iterator<Item = (usize, &OperatorDescriptor)>| {
        operators
            .map(|(at, op)| {
                let name = op.kind.spark_name();
                format!("(OperatorId: {at} -> OperatorName: {name})")
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let all = || operators.iter().enumerate();
    let mut stored = all()
        .filter(|(_, op)| (op.restore.as_ref()).is_some_and(|from| !from.snapshots.is_empty()))
        .map(|(at, op)| (at, &op.descriptor));
    let mut plan = all().map(|(at, op)| (at, &op.descriptor));
    KrishivError::from(StreamingStatefulOperatorNotMatchInStateMetadata {
        ops_in_metadata_seq: render(&mut stored),
        ops_in_cur_batch_seq: render(&mut plan),
    })
    .with_cause(internal(why))
}

/// Whether `error` says that the checkpoint's state is not that of the plan: a full refresh, which starts with none,
/// can still be done.
#[must_use]
pub fn state_does_not_fit(error: &KrishivError) -> bool {
    matches!(
        error.error_class(),
        ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata
            | ErrorClass::StateStoreKeySchemaNotCompatible
            | ErrorClass::StateStoreValueSchemaNotCompatible
    )
}
