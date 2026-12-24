// SPDX-License-Identifier: Apache-2.0
//! Tests of the session's AI state and of the runtime a query gets from it.

use krishiv_ai_sdk::{
    CallContext, Capabilities, CompleteBatch, Completion, EmbedBatch, Embedding, ModelRef, Outcome,
    ProviderErrorKind, TokenBatch,
};
use krishiv_common::error::ErrorClass;

use super::*;

/// A provider that is only looked up, never called.
struct Idle(&'static str);

fn idle() -> ProviderError {
    ProviderError::new(ProviderErrorKind::Unsupported, "idle", &[])
}

#[async_trait::async_trait]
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
        Err(idle())
    }

    async fn embed(
        &self,
        _: EmbedBatch,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        Err(idle())
    }

    async fn count_tokens(
        &self,
        _: TokenBatch,
        _: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        Err(idle())
    }
}

const MODEL: &[(&str, &str)] = &[
    ("krishiv.ai.provider.local.url", "http://localhost:1/v1"),
    ("krishiv.ai.models.m.provider", "local"),
    ("krishiv.ai.models.m.model", "small"),
];

fn config(settings: &[&[(&str, &str)]]) -> Arc<Config> {
    let mut config = Config::default();
    for (key, value) in settings.iter().copied().flatten() {
        config.set(key, value).unwrap();
    }
    Arc::new(config)
}

fn session() -> SessionAi {
    let session = SessionAi::default();
    session.insert_provider(Arc::new(Idle("local")));
    session
}

#[test]
fn a_declared_model_resolves_by_name_and_as_the_default() {
    let session = session();
    let query = session.query(config(&[MODEL, &[("krishiv.ai.model.default", "m")]]), None);
    assert!(query.resolve("m").is_ok());
    assert!(query.resolve("").is_ok());
}

#[test]
fn an_unknown_model_names_the_model_in_its_error() {
    let session = session();
    let query = session.query(config(&[MODEL]), None);
    for (model, shown) in [("other", "other"), ("", "(default)")] {
        let error = query.resolve(model).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivAiFunctionCallFailed);
        assert!(error.to_string().contains(shown), "{error}");
    }
}

#[test]
fn a_provider_added_later_is_seen_by_the_next_query_only() {
    let session = SessionAi::default();
    let settings = config(&[MODEL]);
    let before = session.query(Arc::clone(&settings), None);
    session.insert_provider(Arc::new(Idle("local")));
    assert!(before.resolve("m").is_err());
    assert!(session.query(settings, None).resolve("m").is_ok());
}

#[test]
fn a_bad_declaration_fails_only_the_ai_call() {
    let session = session();
    let query = session.query(
        config(&[&[("krishiv.ai.models.m.provider", "local")]]),
        None,
    );
    assert!(query.resolve("m").is_err());
}

#[test]
fn limits_come_from_the_settings_of_the_query() {
    let session = session();
    let query = session.query(
        config(&[&[
            ("krishiv.ai.batch.maxInputs", "3"),
            ("krishiv.ai.maxInFlightPerTask", "2"),
            ("krishiv.ai.maxRetries", "0"),
        ]]),
        None,
    );
    let limits = query.limits();
    assert_eq!(
        (limits.max_inputs, limits.per_task, limits.max_retries),
        (3, 2, 0)
    );
    let limits = session.query(config(&[]), None).limits();
    assert_eq!(
        (limits.max_inputs, limits.per_task, limits.max_retries),
        (64, 8, 4)
    );
}

#[test]
fn queries_of_a_session_share_the_permits() {
    let session = session();
    let first = session.query(config(&[]), None).session_permits();
    let second = session.query(config(&[]), None).session_permits();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(first.available_permits(), 64);
}

#[test]
fn the_deadline_follows_the_time_limit() {
    let session = session();
    assert_eq!(session.query(config(&[]), None).deadline(), None);
    assert_eq!(
        session.query(config(&[]), Some(Duration::MAX)).deadline(),
        None
    );
    let start = Instant::now();
    let deadline = session
        .query(config(&[]), Some(Duration::from_secs(60)))
        .deadline()
        .unwrap();
    assert!(deadline >= start + Duration::from_secs(60));
}

#[test]
fn the_cache_setting_chooses_the_log() {
    let session = session();
    let log = |cache: &str| {
        session
            .query(config(&[&[("krishiv.ai.cache", cache)]]), None)
            .log
    };
    assert!(Arc::ptr_eq(&log("session"), &log("session")));
    assert!(!Arc::ptr_eq(&log("query"), &log("query")));
    assert!(!Arc::ptr_eq(&log("query"), &log("session")));
}

#[test]
fn another_provider_address_starts_a_new_log_and_another_model_does_not() {
    let session = session();
    let here: &[(&str, &str)] = &[("krishiv.ai.provider.local.url", "http://localhost:1/v1")];
    let there: &[(&str, &str)] = &[("krishiv.ai.provider.local.url", "http://localhost:2/v1")];
    let first = session.query(config(&[here]), None).log;
    assert!(Arc::ptr_eq(
        &first,
        &session.query(config(&[here, MODEL]), None).log
    ));
    assert!(!Arc::ptr_eq(
        &first,
        &session.query(config(&[there]), None).log
    ));
}

#[test]
fn debug_shows_no_setting() {
    let session = session();
    let query = session.query(
        config(&[&[("krishiv.ai.provider.local.credential", "env:MY_KEY")]]),
        None,
    );
    let shown = format!("{session:?} {query:?}");
    assert!(
        !shown.contains("MY_KEY") && !shown.contains("credential"),
        "{shown}"
    );
}
