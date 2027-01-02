// SPDX-License-Identifier: Apache-2.0
//! The [`ModelProvider`] trait and what every call carries.

use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::{CompleteBatch, Completion, EmbedBatch, Embedding, Outcome, ProviderError, TokenBatch};

/// A model as the session configuration declares it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct ModelRef {
    /// The name used in SQL.
    pub name: String,
    /// The provider's own name for the model.
    pub model: String,
    /// The version, when it is pinned.
    pub version: Option<String>,
    /// The dimension of its embeddings, when it is declared.
    pub dimension: Option<usize>,
}

impl ModelRef {
    /// The model `model` of a provider, called `name` in SQL, with no version and no dimension.
    #[must_use]
    pub fn new(name: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            model: model.into(),
            version: None,
            dimension: None,
        }
    }
}

/// What a provider can do with a model. The default is nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each operation is supported or not, independently of the others"
)]
pub struct Capabilities {
    /// [`ModelProvider::complete`] works.
    pub complete: bool,
    /// [`ModelProvider::embed`] works.
    pub embed: bool,
    /// [`ModelProvider::count_tokens`] works.
    pub count_tokens: bool,
    /// The provider itself holds an answer to a JSON schema.
    pub json_schema: bool,
    /// The most rows of one batch; `None` for no limit.
    pub max_rows: Option<usize>,
}

/// What a call carries besides its rows. To cancel a call, drop its future.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CallContext {
    /// The query that makes the call.
    pub query_id: String,
    /// When the caller stops waiting.
    pub deadline: Option<Instant>,
    /// The most bytes a provider may read of one response.
    pub max_response_bytes: usize,
}

impl CallContext {
    /// The context of a call without a deadline.
    #[must_use]
    pub fn new(query_id: impl Into<String>, max_response_bytes: usize) -> Self {
        Self {
            query_id: query_id.into(),
            deadline: None,
            max_response_bytes,
        }
    }

    /// The same context with a deadline.
    #[must_use]
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// The time left at `now`: zero after the deadline, `None` without one.
    #[must_use]
    pub fn remaining(&self, now: Instant) -> Option<Duration> {
        self.deadline.map(|d| d.saturating_duration_since(now))
    }
}

/// A service that runs models.
///
/// Every method returns its answers in the order of the rows, one per row. A method sends each request once and
/// does not retry: the caller counts requests against the query's budget. One exception: a request the service refused
/// for its credential never reached the model, so a provider that can get a new credential may send it once more,
/// inside the same deadline. A method stops at the context's deadline and size limit, and dropping its future ends the
/// request.
#[async_trait]
pub trait ModelProvider: Send + Sync {
    /// The provider's name in the configuration, such as `local`.
    fn id(&self) -> &str;

    /// What the provider can do with `model`. It sends no request.
    fn capabilities(&self, model: &ModelRef) -> Capabilities;

    /// Completes each prompt.
    ///
    /// # Errors
    /// When the whole batch failed. A failure of one row is that row's [`Outcome`].
    async fn complete(
        &self,
        batch: CompleteBatch,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError>;

    /// Embeds each text.
    ///
    /// # Errors
    /// As [`ModelProvider::complete`].
    async fn embed(
        &self,
        batch: EmbedBatch,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError>;

    /// Counts the tokens of each text.
    ///
    /// # Errors
    /// When any text cannot be counted.
    async fn count_tokens(
        &self,
        batch: TokenBatch,
        cx: &CallContext,
    ) -> Result<Vec<u32>, ProviderError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_time_left_stops_at_zero() {
        let now = Instant::now();
        let cx = CallContext::new("q", 10);
        assert_eq!(cx.remaining(now), None);
        let cx = cx.with_deadline(now + Duration::from_secs(5));
        assert_eq!(cx.remaining(now), Some(Duration::from_secs(5)));
        assert_eq!(
            cx.remaining(now + Duration::from_secs(9)),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn a_provider_can_be_shared_as_an_object() {
        fn shared<T: Send + Sync + ?Sized>() {}
        shared::<std::sync::Arc<dyn ModelProvider>>();
    }
}
