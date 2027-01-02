// SPDX-License-Identifier: Apache-2.0
//! [`MvRefresher`]: the only way a materialized view is refreshed, whatever asked for it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::TableVersion;
use krishiv_plan::ivm::reason::{RefreshReason, RefreshReasons};

use crate::mv::choose::asked;
use crate::mv::data_time::now_us;
use crate::mv::refresh::{HISTORY_KEEP, Refreshed, internal, quoted, recorded_error, unsupported};
use crate::mv::store::{MvEntry, MvName, RefreshOutcome, RefreshRecord, RefreshTrigger, StoredMv};
use crate::session::Session;

/// The text a skipped refresh has in the history in place of refresh reasons.
const NO_SOURCE_CHANGE: &str = "no_source_change";

/// How a refresh was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefreshMode {
    /// `REFRESH`: the cheapest way that gives the view's rows.
    Auto,
    /// `REFRESH ... FULL`: a recompute.
    Full,
}

/// One refresh to run.
#[derive(Debug)]
pub(crate) struct RefreshRequest {
    pub(crate) trigger: RefreshTrigger,
    pub(crate) mode: RefreshMode,
    /// The version to read each source at that is a view of the same pipeline run, by table root.
    pub(crate) upstream: BTreeMap<String, TableVersion>,
}

impl RefreshRequest {
    /// A refresh of one view on its own.
    pub(crate) fn new(trigger: RefreshTrigger, mode: RefreshMode) -> Self {
        Self {
            trigger,
            mode,
            upstream: BTreeMap::new(),
        }
    }
}

/// How a refresh got the view's rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ran {
    /// From the changes of its sources.
    Incremental,
    /// By recomputing the view, for these reasons, the primary one first.
    Full(Vec<RefreshReason>),
    /// It did not: nothing had changed.
    Nothing,
}

/// A refresh that did not fail. One that failed is an error, and `Failed` in the view's history.
#[derive(Debug)]
pub(crate) struct RefreshResult {
    /// Names this refresh in the log.
    pub(crate) refresh_id: String,
    pub(crate) outcome: RefreshOutcome,
    pub(crate) ran: Ran,
    /// The version of the view's table that holds the result; `None` when none is recorded.
    pub(crate) table_version: Option<TableVersion>,
}

/// Refreshes views as the principal of its session, which must own them.
#[derive(Clone)]
pub(crate) struct MvRefresher {
    session: Session,
}

impl MvRefresher {
    pub(crate) fn new(session: Session) -> Self {
        Self { session }
    }

    /// Refreshes the view `mv`, after the refreshes already running on it, and records it in the view's
    /// history.
    ///
    /// # Errors
    /// `KRISHIV_MV_NOT_INCREMENTALIZABLE` and `KRISHIV_MV_INCREMENTAL_REFRESH_FAILED` for an `INCREMENTAL
    /// ALWAYS` view that would need a recompute nobody asked for, and the errors of the view's query and of
    /// the write.
    pub(crate) async fn refresh(
        &self,
        mv: &MvName,
        request: RefreshRequest,
    ) -> Result<RefreshResult, KrishivError> {
        if !request.upstream.is_empty() {
            return Err(unsupported(
                "a refresh that reads its sources at the versions of a pipeline run",
            ));
        }
        let session = &self.session;
        let lock = session.runtime().mvs.lock_of(mv);
        let _held = lock.lock().await;
        // What an abandoned refresh still writes belongs to the state this one starts from.
        drop(session.runtime().mvs.writing_of(mv).await);
        let stored = (session.runtime().mvs.store)
            .get(mv)?
            // The caller found the owner's view: one of another owner took its name since.
            .filter(|s| session.owns(&s.entry))
            .ok_or_else(|| internal("the materialized view was removed during its refresh"))?;
        self.run(mv, stored, request).await
    }

    /// The scheduled refresh of the view `entry`, chosen when its newest refresh had started at `newest`.
    /// `None`, doing nothing, when that no longer holds once the refreshes running on the view have ended: it
    /// was refreshed since, or dropped, and maybe another view has its name.
    ///
    /// # Errors
    /// As [`Self::refresh`].
    pub(crate) async fn refresh_due(
        &self,
        entry: &MvEntry,
        newest: Option<i64>,
    ) -> Result<Option<RefreshResult>, KrishivError> {
        let (session, mv) = (&self.session, &entry.name);
        let mvs = &session.runtime().mvs;
        let lock = mvs.lock_of(mv);
        let _held = lock.lock().await;
        drop(mvs.writing_of(mv).await);
        let Some(stored) = (mvs.store.get(mv)?).filter(|s| s.entry.id == entry.id) else {
            return Ok(None);
        };
        if mvs.store.history(mv)?.last().map(|r| r.started_us) != newest {
            return Ok(None);
        }
        let request = RefreshRequest::new(RefreshTrigger::Schedule, RefreshMode::Auto);
        self.run(mv, stored, request).await.map(Some)
    }

    /// Runs the refresh of `stored`, whose lock the caller holds.
    async fn run(
        &self,
        mv: &MvName,
        stored: StoredMv,
        request: RefreshRequest,
    ) -> Result<RefreshResult, KrishivError> {
        // The query means what it did at `CREATE`, whoever refreshes the view.
        let settings = &stored.entry.definition.settings;
        let session = &if settings.is_empty() {
            self.session.clone()
        } else {
            self.session.with_meaning_settings(settings)?
        };
        let store = Arc::clone(&session.runtime().mvs.store);
        let id = stored.entry.id.clone();
        let data_time_before_us = stored.entry.state.data_time_us;
        let recorded_version = stored.entry.state.table_version;
        let started_us = now_us();
        let start = Instant::now();
        let mut reasons = RefreshReasons::new(asked(&stored.entry, request.mode));
        let mut plan_error = None;
        let mut cost = None;
        let refreshed = session
            .refresh_once(
                stored,
                request.mode,
                &mut reasons,
                &mut plan_error,
                &mut cost,
            )
            .await;
        // Without the reason, the refresh ended with this error: the outcome names it.
        let recomputed = (reasons.as_slice()).contains(&RefreshReason::IncrementalPlanFailed);
        let plan_error = plan_error.filter(|_| recomputed);
        let (outcome, source_versions, data_time_after_us) = match &refreshed {
            Ok(Refreshed::Committed {
                table_version,
                rows,
                source_versions,
                rows_are_a_sum: _,
                data_time_us,
            }) => (
                RefreshOutcome::Committed {
                    table_version: *table_version,
                    rows: *rows,
                },
                source_versions.clone(),
                *data_time_us,
            ),
            Ok(Refreshed::Skipped {
                source_versions,
                data_time_us,
            }) => (
                RefreshOutcome::Skipped,
                source_versions.clone(),
                *data_time_us,
            ),
            Err(e) => {
                let (class, message) = recorded_error(mv, "refresh", e);
                let failed = RefreshOutcome::Failed { class, message };
                (failed, BTreeMap::new(), data_time_before_us)
            }
        };
        let skipped = outcome == RefreshOutcome::Skipped;
        let record = RefreshRecord {
            started_us,
            duration_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            trigger: request.trigger,
            reasons: if skipped {
                vec![NO_SOURCE_CHANGE.to_owned()]
            } else {
                reasons.as_slice().iter().map(ToString::to_string).collect()
            },
            source_versions,
            outcome: outcome.clone(),
            data_time_before_us,
            data_time_after_us,
            plan_error,
            cost,
            rows_are_a_sum: matches!(
                &refreshed,
                Ok(Refreshed::Committed {
                    rows_are_a_sum: true,
                    ..
                })
            ),
        };
        let recorded = store.record(mv, &id, record, HISTORY_KEEP);
        // The refresh's own error is the one to report.
        refreshed?;
        recorded?;
        if skipped {
            // The refresh succeeded and is recorded: a store that fails the check does not undo it.
            if let Err(e) = session.check_drift_when_due(mv, now_us()).await {
                tracing::warn!(
                    target: "krishiv::mv",
                    view = %quoted(mv),
                    error = %e,
                    "the drift check of a materialized view was not recorded"
                );
            }
        }
        let table_version = match &outcome {
            RefreshOutcome::Committed { table_version, .. } => Some(*table_version),
            _ => recorded_version,
        };
        let result = RefreshResult {
            refresh_id: crate::session::job_uuid(),
            ran: if skipped {
                Ran::Nothing
            } else if reasons.is_empty() {
                Ran::Incremental
            } else {
                Ran::Full(reasons.as_slice().to_vec())
            },
            outcome,
            table_version: table_version
                .and_then(|v| u64::try_from(v).ok())
                .map(|version| TableVersion::Delta { version }),
        };
        tracing::debug!(
            target: "krishiv::mv",
            view = %quoted(mv),
            refresh_id = %result.refresh_id,
            outcome = ?result.outcome,
            ran = ?result.ran,
            table_version = ?result.table_version,
            "a materialized view was refreshed"
        );
        Ok(result)
    }
}
