// SPDX-License-Identifier: Apache-2.0
//! Model declarations and providers for the engine's AI functions.
//!
//! [`AiDeclarations`] reads the `krishiv.ai.*` settings that name models and providers. [`Providers`] holds the
//! [`ModelProvider`](krishiv_ai_sdk::ModelProvider)s of a session and finds the one that serves a model.

#![forbid(unsafe_code)]

mod config;
mod registry;

pub use config::{
    AiDeclarations, DEFAULT_MODEL_KEY, LOCAL, MODELS_PREFIX, ModelDecl, OPENAI_COMPATIBLE,
    PROVIDER_PREFIX, ProviderDecl, is_declaration_key, is_server_only_key,
};
pub use registry::{Providers, Resolved};
