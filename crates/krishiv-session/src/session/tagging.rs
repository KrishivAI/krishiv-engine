// SPDX-License-Identifier: Apache-2.0
//! Session methods that name the tags and owner of a statement started now, for cancel by tag.

use super::*;

impl Session {
    /// What a history row of a statement started now is made with.
    pub(crate) fn asked(&self) -> crate::system::Asked<'_> {
        crate::system::Asked {
            operation: self.operation_id(),
            platform_tags: Some(&self.platform_tags),
        }
    }

    /// The tags a query started now carries: the session's, then the statement's request tags as
    /// `(tag, "")` pairs (a key appears once; design P3-T064 §4.3).
    pub(crate) fn effective_tags(&self) -> Vec<(String, String)> {
        let mut tags = self.state.queries.tags_now();
        crate::action::merge_request_tags(&mut tags, &self.request_tags);
        tags
    }

    /// [`Self::tagging`] with the tags row `log_id` was recorded with, so a `set_tag` while the
    /// query waited for admission does not change what cancel by tag sees.
    pub(crate) fn tagging_of_row(&self, log_id: &str) -> crate::action::Tagging {
        let mut tagging = self.tagging();
        if let Some(tags) = self.state.queries.row_tags(log_id) {
            tagging.tags = tags.into();
        }
        tagging
    }

    /// The trace a statement started now belongs to: its request's
    /// ([`crate::QueryOptions::inbound_trace`]) when it has one, else the session's.
    pub(crate) fn trace_now(&self) -> Option<crate::trace_context::RemoteParent> {
        match &self.inbound_trace {
            Some(t) => t.as_deref().cloned(),
            None => self.state.queries.trace(),
        }
    }

    /// Stamps the history row `id` with what this statement adds to it: its request tags and, when
    /// it has its own trace, the trace id.
    pub(crate) fn stamp_row(&self, id: &str) {
        self.state.queries.add_request_tags(id, &self.request_tags);
        if self.inbound_trace.is_some() {
            self.state
                .queries
                .set_row_trace(id, self.trace_now().map(|t| t.trace_id));
        }
    }

    /// The principal and tags of a statement started now, for cancel by tag.
    pub(crate) fn tagging(&self) -> crate::action::Tagging {
        crate::action::Tagging {
            owner: Arc::from(crate::sessions::owner_key(&self.state.principal).as_str()),
            tags: self.effective_tags().into(),
            request_tags: Arc::clone(&self.request_tags),
        }
    }
}
