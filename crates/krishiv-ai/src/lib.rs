// SPDX-License-Identifier: Apache-2.0
//! Model declarations and providers for the engine's AI functions.
//!
//! [`AiDeclarations`] reads the `krishiv.ai.*` settings that name models and providers. [`Providers`] holds the
//! [`ModelProvider`](krishiv_ai_sdk::ModelProvider)s of a session and finds the one that serves a model.
//! [`gateway`] is the provider that calls models through the platform's AI gateway as the person who opened the
//! session.
//! The `testing` feature adds a fake model server on a loopback port, for tests that must not use the network.

#![forbid(unsafe_code)]

mod config;
pub mod gateway;
mod registry;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub use config::{
    AiDeclarations, DEFAULT_MODEL_KEY, GATEWAY, LOCAL, MODELS_PREFIX, ModelDecl, OPENAI_COMPATIBLE,
    PROVIDER_PREFIX, ProviderDecl, check_setting, is_declaration_key, is_server_only_key,
};
pub use registry::{Providers, Resolved};
