// SPDX-License-Identifier: Apache-2.0
//! The provider `gateway`: models reached through the platform's AI gateway, as the person who opened the session.
//!
//! The session holds a grant. The first call of a query exchanges it for a gateway token, which serves the whole
//! query, is renewed before it expires and is kept in memory only. A session without a grant is refused.
//!
//! The parts that need a network are behind two traits: [`TokenExchange`] asks the platform for a token and
//! [`GatewayTransport`] sends requests to the gateway. The grant is given to the exchange only; the transport and
//! everything after it see the token. [`HttpTransport`] is the transport over HTTP.

mod errors;
mod host;
mod http;
mod token;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use async_trait::async_trait;
use krishiv_ai_sdk::{
    CallContext, Capabilities, CompleteBatch, Completion, EmbedBatch, Embedding, ModelProvider,
    ModelRef, Outcome, ProviderError, ProviderErrorKind, TokenBatch, check_rows,
};

pub use errors::response_error;
pub use host::GatewayHost;
pub use http::HttpTransport;
use token::QueryTokens;
pub use token::{
    ExchangeError, ExchangeRequest, GatewayToken, Grant, GrantSource, MAX_TOKEN_LIFETIME, NoGrant,
    TokenExchange,
};

/// Sends requests to the gateway. It sends each request once, only to the gateway's own address, with the token as
/// the bearer and the query's id in [`QUERY_ID_HEADER`].
///
/// A failure is what [`response_error`] makes of the gateway's answer. Of a batch, a failure that concerns one row
/// is that row's outcome, as in [`ModelProvider`].
#[async_trait]
pub trait GatewayTransport: Send + Sync {
    /// What the gateway can do with `model`.
    fn capabilities(&self, model: &ModelRef) -> Capabilities;

    /// One answer for each prompt.
    async fn complete(
        &self,
        batch: &CompleteBatch,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError>;

    /// One vector for each text.
    async fn embed(
        &self,
        batch: &EmbedBatch,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError>;

    /// The number of tokens of each text.
    async fn count_tokens(
        &self,
        batch: &TokenBatch,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<u32>, ProviderError>;
}

/// The header that names the query of a request, so that the gateway's records can be joined to the engine's.
pub const QUERY_ID_HEADER: &str = "x-krishiv-query-id";

/// The provider `gateway` of one session.
pub struct GatewayProvider {
    tokens: QueryTokens,
    transport: Arc<dyn GatewayTransport>,
}

impl std::fmt::Debug for GatewayProvider {
    /// Prints neither tokens nor grants.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayProvider").finish_non_exhaustive()
    }
}

impl GatewayProvider {
    /// A provider that calls models with the grant of `grants`. It asks for nothing until the first call.
    #[must_use]
    pub fn new(
        grants: Arc<dyn GrantSource>,
        exchange: Arc<dyn TokenExchange>,
        transport: Arc<dyn GatewayTransport>,
    ) -> Self {
        Self {
            tokens: QueryTokens::new(grants, exchange),
            transport,
        }
    }

    /// Sends `batch`. When the gateway refuses the token, of the whole request or of some rows, one new token is
    /// asked for and what was refused is sent once more; every other row keeps its first outcome.
    async fn rows<B: Batch>(
        &self,
        batch: B,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<B::Answer>>, ProviderError> {
        let transport = self.transport.as_ref();
        let token = self.tokens.get(cx).await?;
        let mut outcomes = match batch.send(transport, &token, cx).await {
            Err(e) if token_refused(&e) => {
                let token = self.tokens.replace(cx, &token).await?;
                let answers = batch.send(transport, &token, cx).await?;
                return check_rows(batch.len(), answers);
            }
            answers => check_rows(batch.len(), answers?)?,
        };
        let refused: Vec<usize> = (0..)
            .zip(&outcomes)
            .filter(|(_, o)| o.as_ref().is_err_and(token_refused))
            .map(|(row, _)| row)
            .collect();
        if refused.is_empty() {
            return Ok(outcomes);
        }
        // The other rows have answers, which are paid for: a failure from here on belongs to the refused rows.
        let again = async {
            let token = self.tokens.replace(cx, &token).await?;
            let rows = batch.only(&refused);
            check_rows(refused.len(), rows.send(transport, &token, cx).await?)
        };
        let again = match again.await {
            Ok(answers) => answers,
            Err(e) => refused.iter().map(|_| Err(e.clone())).collect(),
        };
        for (row, answer) in refused.into_iter().zip(again) {
            if let Some(slot) = outcomes.get_mut(row) {
                *slot = answer;
            }
        }
        Ok(outcomes)
    }
}

fn token_refused(e: &ProviderError) -> bool {
    e.kind() == ProviderErrorKind::Authentication
}

#[async_trait]
impl ModelProvider for GatewayProvider {
    fn id(&self) -> &str {
        crate::GATEWAY
    }

    fn capabilities(&self, model: &ModelRef) -> Capabilities {
        self.transport.capabilities(model)
    }

    async fn complete(
        &self,
        batch: CompleteBatch,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        self.rows(batch, cx).await
    }

    async fn embed(
        &self,
        batch: EmbedBatch,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        self.rows(batch, cx).await
    }

    async fn count_tokens(
        &self,
        batch: TokenBatch,
        cx: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        let token = self.tokens.get(cx).await?;
        let counts = match self.transport.count_tokens(&batch, &token, cx).await {
            Err(e) if token_refused(&e) => {
                let token = self.tokens.replace(cx, &token).await?;
                self.transport.count_tokens(&batch, &token, cx).await?
            }
            counts => counts?,
        };
        check_rows(batch.texts.len(), counts)
    }
}

/// A request whose rows have outcomes of their own, so that some of them can be sent again.
#[async_trait]
trait Batch: Send + Sync {
    type Answer: Send;

    fn len(&self) -> usize;

    /// The same request for `rows` only, in that order.
    fn only(&self, rows: &[usize]) -> Self;

    async fn send(
        &self,
        transport: &dyn GatewayTransport,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Self::Answer>>, ProviderError>;
}

fn pick(texts: &[String], rows: &[usize]) -> Vec<String> {
    rows.iter()
        .filter_map(|&row| texts.get(row).cloned())
        .collect()
}

#[async_trait]
impl Batch for CompleteBatch {
    type Answer = Completion;

    fn len(&self) -> usize {
        self.prompts.len()
    }

    fn only(&self, rows: &[usize]) -> Self {
        Self::new(
            self.model.clone(),
            pick(&self.prompts, rows),
            self.params.clone(),
        )
    }

    async fn send(
        &self,
        transport: &dyn GatewayTransport,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        transport.complete(self, token, cx).await
    }
}

#[async_trait]
impl Batch for EmbedBatch {
    type Answer = Embedding;

    fn len(&self) -> usize {
        self.texts.len()
    }

    fn only(&self, rows: &[usize]) -> Self {
        Self::new(self.model.clone(), pick(&self.texts, rows))
    }

    async fn send(
        &self,
        transport: &dyn GatewayTransport,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        transport.embed(self, token, cx).await
    }
}
