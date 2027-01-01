// SPDX-License-Identifier: Apache-2.0
//! Tests of the provider `gateway` of a session, with a platform and a gateway that answer from memory.

use std::time::{Duration, Instant};

use async_trait::async_trait;
use krishiv_ai::GATEWAY;
use krishiv_ai::gateway::{ExchangeError, ExchangeRequest, GatewayToken};
use krishiv_ai_sdk::{
    CallContext, Capabilities, CompleteBatch, Completion, EmbedBatch, Embedding, ModelProvider,
    ModelRef, Outcome, ProviderError, ProviderErrorKind, TokenBatch,
};
use krishiv_common::error::ErrorClass;

use super::*;
use crate::{EngineRuntime, Session};

/// Notes the session of every grant it gets a token for, and counts one token for each text.
#[derive(Default)]
struct Platform(Mutex<Vec<String>>);

#[async_trait]
impl TokenExchange for Platform {
    async fn exchange(&self, request: &ExchangeRequest) -> Result<GatewayToken, ExchangeError> {
        lock(&self.0).push(request.grant.session_id().to_owned());
        GatewayToken::new("token".into(), Instant::now(), Duration::from_secs(60))
            .ok_or(ExchangeError::InvalidAnswer)
    }
}

fn unused() -> ProviderError {
    ProviderError::new(ProviderErrorKind::Unsupported, "not used here", &[])
}

#[async_trait]
impl GatewayTransport for Platform {
    fn capabilities(&self, _: &ModelRef) -> Capabilities {
        Capabilities::default()
    }

    async fn complete(
        &self,
        _: &CompleteBatch,
        _: &GatewayToken,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        Err(unused())
    }

    async fn embed(
        &self,
        _: &EmbedBatch,
        _: &GatewayToken,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        Err(unused())
    }

    async fn count_tokens(
        &self,
        batch: &TokenBatch,
        _: &GatewayToken,
        _: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        Ok(vec![1; batch.texts.len()])
    }
}

const SETTINGS: [(&str, &str); 3] = [
    (
        "krishiv.ai.provider.gateway.url",
        "https://gateway.example/v1",
    ),
    ("krishiv.ai.models.m.provider", GATEWAY),
    ("krishiv.ai.models.m.model", "small"),
];

fn runtime(platform: Option<&Arc<Platform>>) -> Arc<EngineRuntime> {
    let mut builder = EngineRuntime::builder();
    for (key, value) in SETTINGS {
        builder = builder.config(key, value);
    }
    if let Some(p) = platform {
        builder = builder.ai_gateway(AiGateway::new(p.clone(), p.clone()));
    }
    builder.build().unwrap()
}

fn session(runtime: &Arc<EngineRuntime>) -> Session {
    Session::builder()
        .runtime(Arc::clone(runtime))
        .build()
        .unwrap()
}

/// The provider that a query of `session` gets for the model `m`.
fn provider(session: &Session) -> Result<Arc<dyn ModelProvider>, KrishivError> {
    provider_with(session, &[])
}

/// The same with `changed` set after [`SETTINGS`].
fn provider_with(
    session: &Session,
    changed: &[(&str, &str)],
) -> Result<Arc<dyn ModelProvider>, KrishivError> {
    use krishiv_exec::ai_eval::AiRuntime;
    let mut config = krishiv_common::config::Config::default();
    for (key, value) in SETTINGS.iter().chain(changed).copied() {
        config.set(key, value).unwrap();
    }
    let query = session.state.ai.query(Arc::new(config), None, None);
    query.resolve("m").map(|model| model.provider)
}

async fn call(session: &Session) -> Result<Vec<u32>, ProviderErrorKind> {
    count_with(provider(session).unwrap()).await
}

async fn count_with(provider: Arc<dyn ModelProvider>) -> Result<Vec<u32>, ProviderErrorKind> {
    let batch = TokenBatch::new(ModelRef::new("m", "small"), vec!["a".into()]);
    provider
        .count_tokens(batch, &CallContext::new("q-1", 1 << 20))
        .await
        .map_err(|e| e.kind())
}

fn grant(session_id: &str) -> Grant {
    Grant::new("grant-0123456789abcdefghij".into(), session_id).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn every_session_calls_with_its_own_grant_only() {
    let platform = Arc::new(Platform::default());
    let runtime = runtime(Some(&platform));
    let (first, second) = (session(&runtime), session(&runtime));
    first.state.ai.grant.set(Ok(grant("first")));

    assert_eq!(call(&first).await, Ok(vec![1]));
    assert_eq!(
        call(&second).await,
        Err(ProviderErrorKind::InvalidRequest),
        "it was not opened with a platform login"
    );
    second.state.ai.grant.set(Ok(grant("second")));
    assert_eq!(call(&second).await, Ok(vec![1]));
    assert_eq!(*lock(&platform.0), ["first", "second"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_made_from_another_has_the_provider_but_not_the_grant() {
    let platform = Arc::new(Platform::default());
    let parent = session(&runtime(Some(&platform)));
    parent.state.ai.grant.set(Ok(grant("parent")));
    let child = parent.new_session();
    assert_eq!(call(&child).await, Err(ProviderErrorKind::InvalidRequest));
    assert!(lock(&platform.0).is_empty());
}

/// The grant and the token of a session go only where the server was told to send them when it started.
#[tokio::test(flavor = "multi_thread")]
async fn other_addresses_in_the_settings_of_a_query_change_nothing() {
    let platform = Arc::new(Platform::default());
    let session = session(&runtime(Some(&platform)));
    session.state.ai.grant.set(Ok(grant("first")));
    let elsewhere = [
        ("krishiv.ai.provider.gateway.url", "https://127.0.0.1:1/v1"),
        (
            "krishiv.ai.provider.gateway.exchange_url",
            "https://127.0.0.1:1",
        ),
    ];
    let provider = provider_with(&session, &elsewhere).unwrap();
    assert_eq!(count_with(provider).await, Ok(vec![1]));
    assert_eq!(*lock(&platform.0), ["first"]);
}

#[test]
fn a_declaration_alone_gives_no_provider() {
    let error = provider(&session(&runtime(None))).err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivAiFunctionCallFailed);
    assert!(error.to_string().contains(GATEWAY), "{error}");
}

#[test]
fn a_python_process_refuses_the_gateway_and_nothing_else() {
    let settings = |all: &[(&str, &str)]| -> Vec<(String, String)> {
        all.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let error = check_python_process_ai(&settings(&SETTINGS)).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivInvalidConfigValue);
    assert!(error.to_string().contains("Python process"), "{error}");
    let local = [("krishiv.ai.provider.local.url", "http://localhost:1/v1")];
    check_python_process_ai(&settings(&local)).unwrap();
    check_python_process_ai(&[]).unwrap();
}
