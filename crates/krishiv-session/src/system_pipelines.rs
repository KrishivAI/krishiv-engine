// SPDX-License-Identifier: Apache-2.0
//! `system.pipelines` and `system.pipeline_runs` (design 0.4-M4 §7). A principal sees the pipelines
//! they own, or all of them with `MANAGE` on the cluster, as `Pipelines::list` does. No row holds
//! stored source or option values, and an error keeps its class and SQLSTATE, never its message.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, TimestampMicrosecondArray};

use crate::pipelines::{
    LifecycleState, OwnerIdentity, RunStatus, RunTrigger, StoredRun as RunRecord, VisiblePipeline,
    quoted,
};
use crate::system::{Kind, Sources, long, member_runs_column, text, text_list_column};

/// The pipelines the query's principal sees. A view's query run as its definer sees none.
fn visible(sources: &Sources) -> Vec<VisiblePipeline> {
    let Some(source) = &sources.information else {
        return Vec::new();
    };
    let Some(caller) = OwnerIdentity::of(&source.principal) else {
        return Vec::new();
    };
    // The rows are another server's now, and may have changed there.
    if source.store.check_pipelines().is_err() {
        return Vec::new();
    }
    let all = sources.monitor.manages();
    source
        .store
        .pipelines(|catalog| crate::pipelines::visible_pipelines(catalog, &caller, all))
}

/// Milliseconds since the Unix epoch as a UTC timestamp column.
fn time(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(
        TimestampMicrosecondArray::from_iter(values.map(|ms| ms.map(|ms| ms.saturating_mul(1000))))
            .with_timezone("UTC"),
    )
}

fn flag(values: impl Iterator<Item = bool>) -> ArrayRef {
    Arc::new(BooleanArray::from_iter(values.map(Some)))
}

fn number(value: u64) -> Option<i64> {
    Some(i64::try_from(value).unwrap_or(i64::MAX))
}

fn status(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Queued => "queued",
        RunStatus::Running => "running",
        RunStatus::Succeeded => "succeeded",
        RunStatus::Failed => "failed",
        RunStatus::Cancelled => "cancelled",
    }
}

fn trigger(trigger: RunTrigger) -> &'static str {
    match trigger {
        RunTrigger::Schedule => "schedule",
        RunTrigger::Manual => "manual",
        RunTrigger::Sdp => "sdp",
        RunTrigger::Admin => "admin",
    }
}

/// The rows of `system.pipelines`.
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    let rows = visible(sources);
    let all = || rows.iter();
    let last = |r: &VisiblePipeline| r.runs.last().cloned();
    let last_runs: Vec<Option<RunRecord>> = all().map(last).collect();
    let stale: Vec<Vec<String>> = all()
        .map(|r| r.status.stale_members.iter().map(quoted).collect())
        .collect();
    vec![
        text(all().map(|r| Some(r.status.pipeline_id.as_str()))),
        text(all().map(|r| Some(r.status.name.as_str()))),
        text(all().map(|r| r.status.storage.as_deref())),
        text(all().map(|r| Some(r.status.owner.as_str()))),
        text(all().map(|r| Some(LifecycleState::as_str(r.status.state)))),
        flag(all().map(|r| r.status.awaiting_owner)),
        long(all().map(|r| number(r.status.version))),
        text(all().map(|r| Some(r.status.graph_fingerprint.as_str()))),
        long(all().map(|r| number(r.status.members as u64))),
        text_list_column(&stale),
        time(all().map(|r| Some(r.created_at))),
        time(all().map(|r| Some(r.status.updated_at))),
        text(
            last_runs
                .iter()
                .map(|r| r.as_ref().map(|r| r.run_id.as_str())),
        ),
        text(
            last_runs
                .iter()
                .map(|r| r.as_ref().map(|r| status(r.status))),
        ),
        time(
            last_runs
                .iter()
                .map(|r| r.as_ref().and_then(|r| r.ended_at)),
        ),
        long(all().map(|r| r.status.last_epoch.and_then(number))),
    ]
}

/// The rows of `system.pipeline_runs`, each pipeline's oldest first.
pub(crate) fn run_columns(sources: &Sources) -> Vec<ArrayRef> {
    let pipelines = visible(sources);
    let rows: Vec<(&VisiblePipeline, &RunRecord)> = pipelines
        .iter()
        .flat_map(|p| p.runs.iter().map(move |run| (p, run)))
        .collect();
    let runs = || rows.iter().map(|(_, run)| *run);
    let names =
        |pick: fn(&RunRecord) -> &std::collections::BTreeSet<crate::pipelines::DatasetName>| {
            runs()
                .map(|r| pick(r).iter().map(quoted).collect::<Vec<_>>())
                .collect::<Vec<_>>()
        };
    let refresh = names(|r| &r.selections.refresh);
    let full_refresh = names(|r| &r.selections.full_refresh);
    let members: Vec<_> = runs().map(|r| r.members.as_slice()).collect();
    vec![
        text(runs().map(|r| Some(r.run_id.as_str()))),
        text(runs().map(|r| Some(r.pipeline_id.as_str()))),
        text(rows.iter().map(|(p, _)| Some(p.status.name.as_str()))),
        long(runs().map(|r| number(r.version))),
        text(runs().map(|r| Some(trigger(r.trigger)))),
        text(runs().map(|r| Some(r.triggered_by.name.as_str()))),
        text(runs().map(|r| Some(r.run_as.name.as_str()))),
        text_list_column(&refresh),
        text_list_column(&full_refresh),
        flag(runs().map(|r| r.selections.full_refresh_all)),
        text(runs().map(|r| Some(status(r.status)))),
        time(runs().map(|r| Some(r.started_at))),
        time(runs().map(|r| r.ended_at)),
        text(runs().map(|r| r.error.as_ref().map(|e| e.class.as_str()))),
        text(runs().map(|r| r.error.as_ref().and_then(|e| e.sqlstate.as_deref()))),
        long(runs().map(|r| r.epoch.and_then(number))),
        member_runs_column(&members, status),
    ]
}

pub(crate) fn layout() -> Vec<(&'static str, Kind, bool)> {
    use Kind::{Flag, Long, Text, TextList, Time};
    vec![
        ("pipeline_id", Text, false),
        ("name", Text, false),
        ("storage", Text, true),
        ("owner", Text, false),
        ("state", Text, false),
        ("awaiting_owner", Flag, false),
        ("deployment_version", Long, false),
        ("graph_fingerprint", Text, false),
        ("member_count", Long, false),
        ("stale_members", TextList, false),
        ("created_at", Time, false),
        ("updated_at", Time, false),
        ("last_run_id", Text, true),
        ("last_run_status", Text, true),
        ("last_run_ended_at", Time, true),
        ("last_epoch", Long, true),
    ]
}

pub(crate) fn run_layout() -> Vec<(&'static str, Kind, bool)> {
    use Kind::{Flag, Long, MemberRuns, Text, TextList, Time};
    vec![
        ("run_id", Text, false),
        ("pipeline_id", Text, false),
        ("pipeline_name", Text, false),
        ("deployment_version", Long, false),
        ("trigger", Text, false),
        ("triggered_by", Text, false),
        ("run_as", Text, false),
        ("refresh_selection", TextList, false),
        ("full_refresh_selection", TextList, false),
        ("full_refresh_all", Flag, false),
        ("status", Text, false),
        ("started_at", Time, false),
        ("ended_at", Time, true),
        ("error_class", Text, true),
        ("sqlstate", Text, true),
        ("epoch", Long, true),
        ("members", MemberRuns, false),
    ]
}
