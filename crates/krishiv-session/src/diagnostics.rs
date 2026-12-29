// SPDX-License-Identifier: Apache-2.0
//! What a query's diagnostic bundle reads from the runtime, with no statement value in it (OB6).

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::profile::QueryProfile;

use crate::admin_view::QueryInfo;
use crate::runtime::EngineRuntime;

impl QueryInfo {
    /// The statement text with every literal replaced by `?` and comments dropped, whatever the
    /// session's text policy keeps.
    #[must_use]
    pub fn masked_text(&self) -> Option<String> {
        self.text.as_deref().map(krishiv_sql::mask_literals)
    }
}

impl EngineRuntime {
    /// This query's stored profile (`krishiv.history.path`) with the argument text of every plan
    /// node replaced by `?`, also for a store written with `krishiv.history.literals=keep`.
    ///
    /// `None` when the runtime keeps no history, the query has not ended, or the newest profile
    /// stored under its id belongs to another run, session or principal. Reads files, so an async
    /// caller runs it off its executor.
    ///
    /// # Errors
    /// The store cannot be read, or holds a document that cannot be parsed.
    pub fn masked_profile(&self, query: &QueryInfo) -> Result<Option<String>, KrishivError> {
        let Some(ended_ms) = query.ended_ms else {
            return Ok(None);
        };
        let Some(stored) = self.stored_profile(&query.id)? else {
            return Ok(None);
        };
        // The profile is stamped before the run's row is ended, so a later stamp is a later run
        // that reused the operation id.
        if stored.finished_at_ms < query.submitted_ms
            || stored.finished_at_ms > ended_ms
            || stored.principal != query.principal
        {
            return Ok(None);
        }
        masked(&stored.profile, &query.session_id)
    }
}

/// `document` without statement text, or `None` when another session wrote it.
fn masked(document: &str, session_id: &str) -> Result<Option<String>, KrishivError> {
    let mut profile = QueryProfile::from_json(document).map_err(|e| {
        KrishivError::from(InternalError {
            message: format!("stored profile: {e}"),
        })
    })?;
    let wrote = profile
        .trace
        .as_ref()
        .and_then(|t| t.get("session_id"))
        .and_then(serde_json::Value::as_str);
    if wrote != Some(session_id) {
        return Ok(None);
    }
    crate::profile_history::blank_details(&mut profile.plan);
    // The planning stages print plans, literals and all.
    profile.planning = None;
    Ok(Some(profile.to_json()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::executor::block_on;

    use super::*;
    use crate::Session;

    #[test]
    fn a_kept_literal_does_not_leave_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let runtime = EngineRuntime::builder()
            .config("krishiv.history.path", path)
            .config("krishiv.history.literals", "keep")
            .build()
            .unwrap();
        let session = Session::builder()
            .runtime(Arc::clone(&runtime))
            .build()
            .unwrap();
        let df = block_on(session.sql("SELECT 'sup3r-s3cret' AS c WHERE 1 = 1")).unwrap();
        block_on(df.collect()).unwrap();
        runtime.profile_history.as_ref().unwrap().flush();
        let query = runtime.query_infos().pop().unwrap();
        assert_eq!(
            query.masked_text().as_deref(),
            Some("SELECT ? AS c WHERE ? = ?")
        );
        let profile = runtime.masked_profile(&query).unwrap().unwrap();
        assert!(!profile.contains("sup3r"), "{profile}");
        let profile = QueryProfile::from_json(&profile).unwrap();
        assert!(profile.planning.is_none());
        let mut nodes = vec![&profile.plan];
        while let Some(node) = nodes.pop() {
            assert_eq!(node.detail, "?", "{}", node.name);
            nodes.extend(&node.children);
        }
    }
}
