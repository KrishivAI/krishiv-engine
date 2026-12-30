// SPDX-License-Identifier: Apache-2.0
//! `Session::streams()`: the streaming queries of one session.

use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::KrishivError;

use super::{SessionStreams, StreamingQuery, within};

/// The streaming queries of one session.
#[derive(Clone)]
pub struct StreamingQueryManager {
    streams: Arc<SessionStreams>,
}

impl std::fmt::Debug for StreamingQueryManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamingQueryManager")
            .field("active", &self.active())
            .finish()
    }
}

impl StreamingQueryManager {
    pub(crate) fn new(streams: Arc<SessionStreams>) -> Self {
        Self { streams }
    }

    /// The active queries of this session.
    #[must_use]
    pub fn active(&self) -> Vec<StreamingQuery> {
        self.streams
            .active()
            .into_iter()
            .map(StreamingQuery)
            .collect()
    }

    /// The active query of this session with this id.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<StreamingQuery> {
        self.active()
            .into_iter()
            .find(|q| q.id().eq_ignore_ascii_case(id))
    }

    /// Waits until a query of this session has ended since the session began or since the last
    /// [`Self::reset_terminated`]. Returns at once when one has.
    ///
    /// # Errors
    /// `STREAM_FAILED` when an error ended a query.
    pub async fn await_any_termination(&self) -> Result<(), KrishivError> {
        let mut rx = self.streams.terminated.subscribe();
        // The sender lives in `self.streams`, so the wait itself does not fail.
        let last = rx
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|last| (*last).clone());
        last.flatten().map_or(Ok(()), Err)
    }

    /// [`Self::await_any_termination`] for at most `timeout`, which may be zero. Returns whether a
    /// query has ended.
    ///
    /// # Errors
    /// As [`Self::await_any_termination`].
    pub async fn await_any_termination_timeout(
        &self,
        timeout: Duration,
    ) -> Result<bool, KrishivError> {
        match within(timeout, self.await_any_termination()).await? {
            Some(ended) => ended.map(|()| true),
            None => Ok(false),
        }
    }

    /// Forgets the queries that have ended, so [`Self::await_any_termination`] waits for the next
    /// one.
    pub fn reset_terminated(&self) {
        self.streams.terminated.send_replace(None);
    }
}
