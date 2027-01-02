// SPDX-License-Identifier: Apache-2.0
//! [`Providers`]: the providers of a session, by id.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use krishiv_ai_sdk::{ModelProvider, ModelRef, ProviderError, ProviderErrorKind};
use krishiv_common::token_price::TokenPrice;

use crate::{AiDeclarations, ModelDecl};

/// A model and the provider that serves it.
#[derive(Clone)]
#[non_exhaustive]
pub struct Resolved {
    /// The model.
    pub model: ModelRef,
    /// Its provider.
    pub provider: Arc<dyn ModelProvider>,
    /// What its tokens cost, when declared.
    pub price: Option<TokenPrice>,
}

impl fmt::Debug for Resolved {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Resolved")
            .field("model", &self.model)
            .field("provider", &self.provider.id())
            .field("price", &self.price)
            .finish()
    }
}

/// The providers of a session, by [`ModelProvider::id`].
#[derive(Clone, Default)]
pub struct Providers(BTreeMap<String, Arc<dyn ModelProvider>>);

impl Providers {
    /// No providers.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `provider` and returns the one it replaces.
    pub fn insert(&mut self, provider: Arc<dyn ModelProvider>) -> Option<Arc<dyn ModelProvider>> {
        self.0.insert(provider.id().to_owned(), provider)
    }

    /// The provider `id`.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<&Arc<dyn ModelProvider>> {
        self.0.get(id)
    }

    /// The model `name` of `declared`, or its default model without a name, with its provider.
    ///
    /// # Errors
    /// [`ProviderErrorKind::InvalidRequest`] for a model that is not declared, or no name and no default;
    /// [`ProviderErrorKind::Unsupported`] when this session has no provider for it.
    pub fn resolve(
        &self,
        declared: &AiDeclarations,
        name: Option<&str>,
    ) -> Result<Resolved, ProviderError> {
        let ModelDecl {
            model,
            provider,
            price,
        } = match name {
            Some(name) => declared.model(name).ok_or_else(|| {
                refuse(
                    ProviderErrorKind::InvalidRequest,
                    &format!("the model {name} is not declared"),
                )
            })?,
            None => declared.default_model().ok_or_else(|| {
                refuse(
                    ProviderErrorKind::InvalidRequest,
                    "the call names no model and krishiv.ai.model.default is not set",
                )
            })?,
        };
        let provider = self.get(provider).ok_or_else(|| {
            refuse(
                ProviderErrorKind::Unsupported,
                &format!("this session has no provider {provider}"),
            )
        })?;
        Ok(Resolved {
            model: model.clone(),
            provider: Arc::clone(provider),
            price: *price,
        })
    }
}

impl fmt::Debug for Providers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

fn refuse(kind: ProviderErrorKind, text: &str) -> ProviderError {
    ProviderError::new(kind, text, &[])
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use krishiv_ai_sdk::{
        CallContext, Capabilities, CompleteBatch, Completion, EmbedBatch, Embedding, Outcome,
        TokenBatch,
    };

    use super::*;

    /// A provider without any operation: the registry calls none.
    struct Idle(&'static str);

    #[async_trait]
    impl ModelProvider for Idle {
        fn id(&self) -> &str {
            self.0
        }

        fn capabilities(&self, _: &ModelRef) -> Capabilities {
            Capabilities::default()
        }

        async fn complete(
            &self,
            _: CompleteBatch,
            _: &CallContext,
        ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
            Err(refuse(ProviderErrorKind::Unsupported, "idle"))
        }

        async fn embed(
            &self,
            _: EmbedBatch,
            _: &CallContext,
        ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
            Err(refuse(ProviderErrorKind::Unsupported, "idle"))
        }

        async fn count_tokens(
            &self,
            _: TokenBatch,
            _: &CallContext,
        ) -> Result<Vec<u32>, ProviderError> {
            Err(refuse(ProviderErrorKind::Unsupported, "idle"))
        }
    }

    fn declared(default: bool) -> AiDeclarations {
        let mut settings = vec![
            ("krishiv.ai.provider.local.url", "http://localhost:1"),
            ("krishiv.ai.models.m.model", "vendor/m"),
        ];
        if default {
            settings.push(("krishiv.ai.model.default", "m"));
        }
        AiDeclarations::parse(settings).unwrap()
    }

    #[test]
    fn a_model_is_found_by_name_or_as_the_default() {
        let mut providers = Providers::new();
        assert!(providers.insert(Arc::new(Idle("local"))).is_none());
        for name in [Some("m"), None] {
            let found = providers.resolve(&declared(true), name).unwrap();
            assert_eq!(found.model.model, "vendor/m");
            assert_eq!(found.provider.id(), "local");
        }
        assert!(providers.insert(Arc::new(Idle("local"))).is_some());
        assert_eq!(format!("{providers:?}"), r#"{"local"}"#);
    }

    #[test]
    fn a_model_without_a_declaration_or_provider_is_refused() {
        let kind = |providers: &Providers, default, name| {
            providers
                .resolve(&declared(default), name)
                .unwrap_err()
                .kind()
        };
        let mut providers = Providers::new();
        assert_eq!(
            kind(&providers, true, Some("m")),
            ProviderErrorKind::Unsupported
        );
        providers.insert(Arc::new(Idle("local")));
        assert_eq!(
            kind(&providers, true, Some("M")),
            ProviderErrorKind::InvalidRequest
        );
        assert_eq!(
            kind(&providers, false, None),
            ProviderErrorKind::InvalidRequest
        );
    }
}
