// SPDX-License-Identifier: Apache-2.0

//! What the AI operator needs from the session: which provider answers for a
//! model, the limits on requests, and the log of answers already paid for.

use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use krishiv_ai_sdk::{Completion, Embedding, ModelProvider, ModelRef};
use krishiv_common::token_price::TokenPrice;
use krishiv_plan::AiFunction;
use tokio::sync::Semaphore;

use super::usage::QueryUsage;
use crate::error::Result;

/// The limits on the requests of AI function calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct AiLimits {
    /// The most inputs of one embedding or token-count request. A completion
    /// always sends one prompt per request.
    pub max_inputs: usize,
    /// The most requests one task has in flight.
    pub per_task: usize,
    /// How often a request that failed for a passing reason is sent again.
    pub max_retries: u32,
    /// The most bytes the provider may read of one response. A request in
    /// flight reserves this much memory.
    pub max_response_bytes: usize,
    /// The most bytes of a group's text one request of an aggregate call
    /// carries. A longer group is answered in parts, whose answers are merged.
    pub max_agg_input_bytes: usize,
}

impl Default for AiLimits {
    fn default() -> Self {
        Self {
            max_inputs: 64,
            per_task: 8,
            max_retries: 4,
            max_response_bytes: 4 << 20,
            max_agg_input_bytes: 100_000,
        }
    }
}

/// A model name of a call, looked up in the session's declarations.
#[derive(Clone)]
#[non_exhaustive]
pub struct ResolvedModel {
    /// The model as the provider knows it.
    pub model: ModelRef,
    /// The provider that serves it.
    pub provider: Arc<dyn ModelProvider>,
    /// What the model's tokens cost, when it was declared with a price.
    pub price: Option<TokenPrice>,
}

impl ResolvedModel {
    /// The model `model`, served by `provider`.
    #[must_use]
    pub fn new(model: ModelRef, provider: Arc<dyn ModelProvider>) -> Self {
        Self {
            model,
            provider,
            price: None,
        }
    }

    /// The model with the price of its tokens.
    #[must_use]
    pub fn with_price(mut self, price: Option<TokenPrice>) -> Self {
        self.price = price;
        self
    }
}

impl fmt::Debug for ResolvedModel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedModel")
            .field("model", &self.model)
            .field("provider", &self.provider.id())
            .finish()
    }
}

/// The session's side of the AI functions of one query.
pub trait AiRuntime: Send + Sync + fmt::Debug {
    /// The model declared as `name`.
    ///
    /// # Errors
    ///
    /// When no such model is declared, or its provider is not available.
    fn resolve(&self, name: &str) -> Result<ResolvedModel>;

    /// The limits on requests.
    fn limits(&self) -> AiLimits;

    /// One permit per request the session may have in flight. Every query of
    /// the session gets the same semaphore.
    fn session_permits(&self) -> Arc<Semaphore>;

    /// When the query must be done. No request is sent, waited for or sent
    /// again past it.
    fn deadline(&self) -> Option<Instant> {
        None
    }

    /// The log of answers, when the query keeps one.
    fn call_log(&self) -> Option<Arc<dyn CallLog>> {
        None
    }

    /// Where the query counts its requests, with the limits on them. Every
    /// call returns the same one.
    fn usage(&self) -> Option<Arc<QueryUsage>> {
        None
    }
}

/// The answers a query already paid for.
///
/// Both methods are called on an I/O thread and must not block.
pub trait CallLog: Send + Sync + fmt::Debug {
    /// The answer logged under `key`.
    fn get(&self, key: &CallKey) -> Option<Answer>;

    /// Logs `answer` under `key`. Called as soon as the answer arrives, before
    /// anything that can fail or be cancelled.
    fn put(&self, key: &CallKey, answer: &Answer);
}

/// Everything that decides an answer: two calls with equal keys are the same
/// question. It holds the input text, so a log must hash it before it writes
/// the key anywhere.
#[derive(Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct CallKey {
    /// The provider's id.
    pub provider: Arc<str>,
    /// The model id at the provider.
    pub model: Arc<str>,
    /// The declared version of the model.
    pub version: Option<Arc<str>>,
    /// The declared dimension of the model's embeddings.
    pub dimension: Option<usize>,
    /// The function, the same for a call and its `try_` form.
    pub function: AiFunction,
    /// The template version, response format and options of the call.
    pub identity: Arc<str>,
    /// The rendered input.
    pub input: Arc<str>,
}

impl fmt::Debug for CallKey {
    /// Leaves the input out: it is user data.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallKey")
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("function", &self.function)
            .finish_non_exhaustive()
    }
}

/// The answer for one input.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Answer {
    /// Of a completion.
    Text(Completion),
    /// Of an embedding.
    Embedding(Embedding),
    /// Of a token count.
    Tokens(u32),
}

impl Answer {
    /// The bytes the answer holds.
    pub(super) fn bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                Answer::Text(c) => c.text.len(),
                Answer::Embedding(e) => e.values.len() * size_of::<f32>(),
                Answer::Tokens(_) => 0,
            }
    }
}
