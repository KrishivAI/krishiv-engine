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
    let query = session.query(
        config(&[MODEL, &[("krishiv.ai.model.default", "m")]]),
        None,
        None,
    );
    assert!(query.resolve("m").is_ok());
    assert!(query.resolve("").is_ok());
}

#[test]
fn an_unknown_model_names_the_model_in_its_error() {
    let session = session();
    let query = session.query(config(&[MODEL]), None, None);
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
    let before = session.query(Arc::clone(&settings), None, None);
    let added: Arc<dyn ModelProvider> = Arc::new(Idle("local"));
    session.insert_provider(Arc::clone(&added));
    assert!(!Arc::ptr_eq(&provider(&before), &added));
    let after = session.query(settings, None, None);
    assert!(Arc::ptr_eq(&provider(&after), &added));
}

/// The provider that answers for the model `m`.
fn provider(query: &QueryAi) -> Arc<dyn ModelProvider> {
    query.resolve("m").unwrap().provider
}

#[test]
fn a_declared_provider_needs_no_other_step() {
    for id in [LOCAL, OPENAI_COMPATIBLE] {
        let url = format!("krishiv.ai.provider.{id}.url");
        let settings = config(&[&[
            (url.as_str(), "http://localhost:1/v1"),
            ("krishiv.ai.models.m.provider", id),
            ("krishiv.ai.models.m.model", "small"),
        ]]);
        let query = SessionAi::default().query(settings, None, None);
        assert_eq!(provider(&query).id(), id);
    }
}

#[test]
fn a_provider_is_kept_until_its_declaration_changes() {
    let session = SessionAi::default();
    let first = session.query(config(&[MODEL]), None, None);
    let kept = provider(&first);
    let same = session.query(config(&[MODEL]), None, None);
    assert!(Arc::ptr_eq(&provider(&same), &kept));
    let moved = config(&[
        MODEL,
        &[("krishiv.ai.provider.local.url", "http://localhost:2/v1")],
    ]);
    let next = session.query(moved, None, None);
    assert!(!Arc::ptr_eq(&provider(&next), &kept));
    // A query that already runs stays with the server its settings name.
    assert!(Arc::ptr_eq(&provider(&first), &kept));
}

#[test]
fn a_bad_declaration_fails_only_the_ai_call() {
    let session = session();
    let query = session.query(
        config(&[&[("krishiv.ai.models.m.provider", "local")]]),
        None,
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
        None,
    );
    let limits = query.limits();
    assert_eq!(
        (limits.max_inputs, limits.per_task, limits.max_retries),
        (3, 2, 0)
    );
    let limits = session.query(config(&[]), None, None).limits();
    assert_eq!(
        (limits.max_inputs, limits.per_task, limits.max_retries),
        (64, 8, 4)
    );
}

#[test]
fn queries_of_a_session_share_the_permits() {
    let session = session();
    let first = session.query(config(&[]), None, None).session_permits();
    let second = session.query(config(&[]), None, None).session_permits();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(first.available_permits(), 64);
}

#[test]
fn the_deadline_follows_the_time_limit() {
    let session = session();
    assert_eq!(session.query(config(&[]), None, None).deadline(), None);
    assert_eq!(
        session
            .query(config(&[]), Some(Duration::MAX), None)
            .deadline(),
        None
    );
    let start = Instant::now();
    let deadline = session
        .query(config(&[]), Some(Duration::from_secs(60)), None)
        .deadline()
        .unwrap();
    assert!(deadline >= start + Duration::from_secs(60));
}

#[test]
fn the_cache_setting_chooses_the_log() {
    let session = session();
    let log = |cache: &str| {
        session
            .query(config(&[&[("krishiv.ai.cache", cache)]]), None, None)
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
    let first = session.query(config(&[here]), None, None).log;
    assert!(Arc::ptr_eq(
        &first,
        &session.query(config(&[here, MODEL]), None, None).log
    ));
    assert!(!Arc::ptr_eq(
        &first,
        &session.query(config(&[there]), None, None).log
    ));
}

#[test]
fn a_provider_key_in_another_case_starts_a_new_log_too() {
    let session = session();
    let here: &[(&str, &str)] = &[("KRISHIV.AI.Provider.local.url", "http://localhost:1/v1")];
    let there: &[(&str, &str)] = &[("KRISHIV.AI.Provider.local.url", "http://localhost:2/v1")];
    let first = session.query(config(&[here]), None, None).log;
    assert!(!Arc::ptr_eq(
        &first,
        &session.query(config(&[there]), None, None).log
    ));
}

#[test]
fn debug_shows_no_setting() {
    let session = session();
    let query = session.query(
        config(&[&[("krishiv.ai.provider.local.credential", "env:MY_KEY")]]),
        None,
        None,
    );
    let shown = format!("{session:?} {query:?}");
    assert!(
        !shown.contains("MY_KEY") && !shown.contains("credential"),
        "{shown}"
    );
}
