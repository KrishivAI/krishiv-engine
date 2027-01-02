// SPDX-License-Identifier: Apache-2.0
//! Starts the continuous runs again that the end of a server cut off.
//!
//! The newest run of a pipeline says what is owed: a continuous one that no one stopped and that ended only because its
//! server went away. Its successor is then the newest, so asking twice starts nothing twice. A run with a writer is left
//! to the orchestrator that started it: only that one can give the next writer token.

use krishiv_common::error::{ErrorClass, KrishivError};

use super::record::{PipelineDeployment, StoredKind};
use super::run_record::{RunRecord, Selections};
use super::store::PipelineCatalog;
use super::{PipelineKey, RunRequest, RunStatus, lifecycle, run};
use crate::Session;

/// Starts them for the pipelines the caller owns or manages, and returns the ids of the new runs. One that cannot be
/// queued is logged and does not keep the others from starting.
pub(super) async fn resume_continuous(session: &Session) -> Result<Vec<String>, KrishivError> {
    lifecycle::writable(session)?;
    let caller = lifecycle::caller(session)?;
    let owed = session.state.runtime.catalog_store.pipelines(|catalog| {
        let owed = catalog.rows().filter_map(|(id, row)| {
            let request = owed(catalog, id)?;
            Some((id.to_owned(), row.owner == caller, request))
        });
        owed.collect::<Vec<_>>()
    });
    if owed.is_empty() {
        return Ok(Vec::new());
    }
    let manages = lifecycle::manages(session).await;
    let mut started = Vec::new();
    for (pipeline, owned, request) in owed {
        if !owned && !manages {
            continue;
        }
        match run::start(session, request).await {
            Ok(run_id) => started.push(run_id),
            Err(error) => {
                let class = error.error_class();
                let class = class.name();
                tracing::warn!(
                    "the continuous run of pipeline {pipeline} is not started again: {class}"
                );
            }
        }
    }
    Ok(started)
}

/// The run that goes on where the newest run of the pipeline was cut off; `None` when it was not.
fn owed(catalog: &PipelineCatalog, pipeline_id: &str) -> Option<RunRequest> {
    let run = catalog.runs_of(pipeline_id).last()?;
    let error = run.error.as_ref()?;
    let cut_off = run.status == RunStatus::Failed
        && error.class == ErrorClass::KrishivPipelineRunAbandoned.name();
    let resumable = run.continuous && run.writer.is_none() && cut_off;
    if !resumable || !catalog.still_wanted(run) || catalog.row(pipeline_id)?.admits_run().is_err() {
        return None;
    }
    let deployment = catalog.deployment(pipeline_id, run.version)?;
    let selections = left(run, deployment);
    let mut request = RunRequest::new(PipelineKey::Id(pipeline_id.to_owned()), run.trigger);
    request.refresh_selection = selections.refresh.into_iter().collect();
    request.full_refresh_selection = selections.full_refresh.into_iter().collect();
    request.continuous = true;
    Some(request)
}

/// The run's selections without the full refreshes it finished: those members go on from their checkpoints.
fn left(run: &RunRecord, deployment: &PipelineDeployment) -> Selections {
    let asked = &run.selections;
    let full = if asked.full_refresh_all {
        let members = deployment.members.iter();
        members
            .filter(|member| member.kind != StoredKind::TemporaryView)
            .map(|member| member.ident.clone())
            .collect()
    } else {
        asked.full_refresh.clone()
    };
    let (done, full_refresh) = full.into_iter().partition(|name| {
        let mut ends = run.members.iter();
        ends.any(|end| end.member == *name && end.status == RunStatus::Succeeded)
    });
    let mut refresh = asked.refresh.clone();
    refresh.extend::<std::collections::BTreeSet<_>>(done);
    Selections {
        refresh,
        full_refresh,
        full_refresh_all: false,
    }
}
