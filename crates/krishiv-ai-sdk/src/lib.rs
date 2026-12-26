// SPDX-License-Identifier: Apache-2.0
//! The interface between the engine's AI functions and a model provider.
//!
//! A provider implements [`ModelProvider`]. It gets a batch of rows, sends each request once, and returns one
//! [`Outcome`] per row, or a [`ProviderError`] when the whole batch failed. The caller owns retries, budgets
//! and concurrency, and checks the answers with [`check_rows`] and [`check_embeddings`].

#![forbid(unsafe_code)]

mod answer;
mod error;
mod provider;
mod request;

pub use answer::{Completion, Embedding, Outcome, TokenUsage, check_embeddings, check_rows};
pub use error::{MAX_MESSAGE_CHARS, ProviderError, ProviderErrorKind};
pub use provider::{CallContext, Capabilities, ModelProvider, ModelRef};
pub use request::{CompleteBatch, CompleteParams, EmbedBatch, FileKind, InputFile, TokenBatch};
