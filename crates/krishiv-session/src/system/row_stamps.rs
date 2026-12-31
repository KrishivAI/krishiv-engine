// SPDX-License-Identifier: Apache-2.0
//! What a statement stamps on its history row after it starts: tags and trace.

use std::sync::Arc;

use super::QueryLog;
use crate::table_commands::column_mapping::WriteLineage;

/// What the request behind a statement gives its history row when the row is made: the `submitted`
/// event goes out with the row, so neither can be stamped afterwards.
#[derive(Clone, Default)]
pub(crate) struct Asked<'a> {
    /// The caller's operation id, the row's id when there is one.
    pub(crate) operation: Option<&'a crate::QueryId>,
    /// The platform tags the statement is booked under.
    pub(crate) platform_tags: Option<&'a crate::auth::PlatformTags>,
    /// The client's trace the statement belongs to.
    pub(crate) trace: Option<crate::trace_context::RemoteParent>,
}

impl QueryLog {
    /// The tags row `id` carries now: the snapshot taken when the statement started (the
    /// session's tags then, and the request tags), which later `set_tag` calls do not change.
    pub(crate) fn row_tags(&self, id: &str) -> Option<Vec<(String, String)>> {
        let mut tags = None;
        self.history.update(&self.session_id, id, |row| {
            tags = Some(row.tags.clone());
        });
        tags
    }

    /// The `planning_ns` of row `id` (MODES-2), for the profile of its query; `None` when the row is gone or
    /// was never planned.
    pub(crate) fn row_planning_ns(&self, id: &str) -> Option<u64> {
        let mut ns = None;
        self.history.update(&self.session_id, id, |row| {
            ns = row.planning_ns.and_then(|p| u64::try_from(p).ok());
        });
        ns
    }

    /// The resource group row `id` ran in and the nanoseconds it queued there; `(None, None)` when
    /// no group admitted it.
    pub(crate) fn row_queue(&self, id: &str) -> (Option<String>, Option<u64>) {
        let mut out = (None, None);
        self.history.update(&self.session_id, id, |row| {
            if row.resource_group.is_some() {
                out = (
                    row.resource_group.clone(),
                    row.queued_ns.and_then(|n| u64::try_from(n).ok()),
                );
            }
        });
        out
    }
    /// Sets the column lineage of row `id`, once its write succeeded (LN-E2).
    pub(crate) fn set_column_lineage(&self, id: &str, lineage: Arc<WriteLineage>) {
        self.history.update(&self.session_id, id, |row| {
            row.column_lineage = Some(lineage);
        });
    }

    /// Adds the statement's request tags, as `(tag, "")` pairs, to the tags of row `id`.
    pub(crate) fn add_request_tags(&self, id: &str, tags: &[Arc<str>]) {
        if tags.is_empty() {
            return;
        }
        self.history.update(&self.session_id, id, |row| {
            crate::action::merge_request_tags(&mut row.tags, tags);
        });
    }
}
