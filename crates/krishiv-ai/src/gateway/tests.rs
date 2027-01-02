// SPDX-License-Identifier: Apache-2.0
//! The provider against a platform and a gateway that are in memory: which calls ask for a token, which are sent
//! again, and what is never sent twice.

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use krishiv_ai_sdk::{CompleteParams, TokenUsage};

use super::*;

const GRANT: &str = "grant-secret-0123456789";

/// The platform, the grant and the gateway. Tokens are `token-1`, `token-2`, ...
struct World {
    grant: Result<(), NoGrant>,
    /// The answers to the exchanges, in order; after the last, a token.
    refusals: Mutex<Vec<ExchangeError>>,
    asked: Mutex<Vec<(String, Duration)>>,
    lifetime: Duration,
    /// Tokens the gateway refuses.
    revoked: Mutex<Vec<&'static str>>,
    /// Refuse the row that has this text, instead of the request.
    revoked_row: Option<&'static str>,
    /// An error of the second request.
    second: Option<ProviderError>,
    /// The token and the texts of each request.
    sent: Mutex<Vec<(String, Vec<String>)>>,
    exchanging: AtomicUsize,
}

impl Default for World {
    fn default() -> Self {
        Self {
            grant: Ok(()),
            refusals: Mutex::default(),
            asked: Mutex::default(),
            lifetime: MAX_TOKEN_LIFETIME,
            revoked: Mutex::default(),
            revoked_row: None,
            second: None,
            sent: Mutex::default(),
            exchanging: AtomicUsize::new(0),
        }
    }
}

impl World {
    fn provider(self) -> (Arc<Self>, GatewayProvider) {
        let world = Arc::new(self);
        let provider = GatewayProvider::new(
            Arc::<Self>::clone(&world),
            Arc::<Self>::clone(&world),
            Arc::<Self>::clone(&world),
        );
        (world, provider)
    }

    fn exchanges(&self) -> usize {
        self.asked.lock().unwrap().len()
    }

    fn sent(&self) -> Vec<(String, Vec<String>)> {
        self.sent.lock().unwrap().clone()
    }

    fn answer<T>(
        &self,
        texts: &[String],
        token: &GatewayToken,
        make: impl Fn(&str) -> T,
    ) -> Result<Vec<Outcome<T>>, ProviderError> {
        let mut sent = lock(&self.sent);
        sent.push((token.expose().to_owned(), texts.to_vec()));
        if let (2, Some(e)) = (sent.len(), &self.second) {
            return Err(e.clone());
        }
        let revoked = lock(&self.revoked).contains(&token.expose());
        if revoked && self.revoked_row.is_none() {
            return Err(unauthenticated());
        }
        Ok(texts
            .iter()
            .map(|text| {
                if revoked && self.revoked_row == Some(text.as_str()) {
                    Err(unauthenticated())
                } else {
                    Ok(make(text))
                }
            })
            .collect())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap()
}

fn unauthenticated() -> ProviderError {
    ProviderError::new(ProviderErrorKind::Authentication, "token refused", &[])
}

impl GrantSource for World {
    fn grant(&self) -> Result<Grant, NoGrant> {
        self.grant
            .map(|()| Grant::new(GRANT.into(), "s-1").unwrap())
    }
}

#[async_trait]
impl TokenExchange for World {
    async fn exchange(&self, request: &ExchangeRequest) -> Result<GatewayToken, ExchangeError> {
        assert_eq!(request.grant.expose_id(), GRANT);
        assert_eq!(self.exchanging.fetch_add(1, SeqCst), 0, "two at once");
        let asked = Instant::now();
        tokio::task::yield_now().await;
        self.exchanging.fetch_sub(1, SeqCst);
        let n = {
            let mut all = self.asked.lock().unwrap();
            all.push((request.query_id.clone(), request.lifetime));
            all.len()
        };
        let mut refusals = self.refusals.lock().unwrap();
        if !refusals.is_empty() {
            return Err(refusals.remove(0));
        }
        GatewayToken::new(format!("token-{n}"), asked, self.lifetime)
            .ok_or(ExchangeError::InvalidAnswer)
    }
}

#[async_trait]
impl GatewayTransport for World {
    fn capabilities(&self, _: &ModelRef) -> Capabilities {
        Capabilities::default()
    }

    async fn complete(
        &self,
        batch: &CompleteBatch,
        token: &GatewayToken,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        self.answer(&batch.prompts, token, |t| {
            Completion::new(format!("{t}!"), TokenUsage::default())
        })
    }

    async fn embed(
        &self,
        batch: &EmbedBatch,
        token: &GatewayToken,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        self.answer(&batch.texts, token, |_| {
            Embedding::new(vec![1.0], TokenUsage::default())
        })
    }

    async fn count_tokens(
        &self,
        batch: &TokenBatch,
        token: &GatewayToken,
        _: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        self.answer(&batch.texts, token, |_| 1)?
            .into_iter()
            .collect()
    }
}

fn prompts(texts: &[&str]) -> CompleteBatch {
    CompleteBatch::new(
        ModelRef::new("m", "main.ai.m"),
        texts.iter().map(|&t| t.to_owned()).collect(),
        CompleteParams::default(),
    )
}

fn query(id: &str) -> CallContext {
    CallContext::new(id, 1024)
}

fn texts(answers: Vec<Outcome<Completion>>) -> Vec<Result<String, ProviderErrorKind>> {
    answers
        .into_iter()
        .map(|a| a.map(|c| c.text).map_err(|e| e.kind()))
        .collect()
}

#[tokio::test]
async fn the_calls_of_a_query_share_one_exchange_and_another_query_has_its_own() {
    let (world, provider) = World::default().provider();
    let (a, b) = (query("a"), query("b"));
    let (x, y, z) = tokio::join!(
        provider.complete(prompts(&["1"]), &a),
        provider.complete(prompts(&["2"]), &a),
        provider.count_tokens(
            TokenBatch::new(ModelRef::new("m", "main.ai.m"), vec!["3".into()]),
            &a
        ),
    );
    assert_eq!(texts(x.unwrap()), [Ok("1!".to_owned())]);
    y.unwrap();
    assert_eq!(z.unwrap(), [1]);
    assert_eq!(world.exchanges(), 1);
    provider.complete(prompts(&["4"]), &b).await.unwrap();
    let asked = world.asked.lock().unwrap().clone();
    assert_eq!(
        asked,
        [
            ("a".to_owned(), MAX_TOKEN_LIFETIME),
            ("b".to_owned(), MAX_TOKEN_LIFETIME)
        ]
    );
}

#[tokio::test]
async fn a_token_is_asked_for_the_time_the_query_has_left() {
    let (world, provider) = World::default().provider();
    let now = Instant::now();
    let cx = query("a").with_deadline(now + Duration::from_secs(40));
    provider.complete(prompts(&["1"]), &cx).await.unwrap();
    let (_, lifetime) = world.asked.lock().unwrap()[0].clone();
    assert!((30..=40).contains(&lifetime.as_secs()), "{lifetime:?}");

    let over = query("b").with_deadline(now);
    let e = provider.complete(prompts(&["1"]), &over).await.unwrap_err();
    assert_eq!(e.kind(), ProviderErrorKind::Timeout);
    assert_eq!((world.exchanges(), world.sent().len()), (1, 1));
}

#[tokio::test]
async fn a_refused_token_is_replaced_once_and_the_call_repeated() {
    let world = World::default();
    *world.revoked.lock().unwrap() = vec!["token-1"];
    let (world, provider) = world.provider();
    let answers = provider.complete(prompts(&["1"]), &query("a")).await;
    assert_eq!(texts(answers.unwrap()), [Ok("1!".to_owned())]);
    let tokens: Vec<_> = world.sent().into_iter().map(|(token, _)| token).collect();
    assert_eq!(tokens, ["token-1", "token-2"]);

    // Refused again: the call fails, and is not worth a retry.
    *world.revoked.lock().unwrap() = vec!["token-2", "token-3"];
    let e = provider
        .count_tokens(
            TokenBatch::new(ModelRef::new("m", "main.ai.m"), vec!["1".into()]),
            &query("a"),
        )
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ProviderErrorKind::Authentication);
    assert_eq!((world.exchanges(), world.sent().len()), (3, 4));
}

#[tokio::test]
async fn only_the_refused_rows_are_sent_again() {
    let world = World {
        revoked_row: Some("2"),
        ..World::default()
    };
    *world.revoked.lock().unwrap() = vec!["token-1"];
    let (world, provider) = world.provider();
    let answers = provider
        .complete(prompts(&["1", "2", "3"]), &query("a"))
        .await
        .unwrap();
    assert_eq!(texts(answers), ["1!", "2!", "3!"].map(|t| Ok(t.to_owned())));
    assert_eq!(
        world.sent()[1],
        ("token-2".to_owned(), vec!["2".to_owned()])
    );
}

#[tokio::test]
async fn answers_that_were_paid_for_survive_a_failed_repeat() {
    let world = World {
        revoked_row: Some("2"),
        second: Some(ProviderError::new(
            ProviderErrorKind::Unavailable,
            "gone",
            &[],
        )),
        ..World::default()
    };
    *world.revoked.lock().unwrap() = vec!["token-1"];
    let (_, provider) = world.provider();
    let answers = provider
        .embed(
            EmbedBatch::new(
                ModelRef::new("m", "main.ai.m"),
                vec!["1".into(), "2".into()],
            ),
            &query("a"),
        )
        .await
        .unwrap();
    assert!(answers[0].is_ok());
    let e = answers[1].as_ref().unwrap_err();
    assert_eq!(e.kind(), ProviderErrorKind::Unavailable);
}

#[tokio::test]
async fn a_session_without_a_grant_is_refused_and_a_platform_that_is_away_is_not() {
    for (none, kind, text) in [
        (
            NoGrant::NeverOpened,
            ProviderErrorKind::InvalidRequest,
            "AI functions through the gateway need a session opened with a platform login",
        ),
        (
            NoGrant::Away,
            ProviderErrorKind::Unavailable,
            "AI functions need the platform, which cannot be reached; retry shortly",
        ),
    ] {
        let (world, provider) = World {
            grant: Err(none),
            ..World::default()
        }
        .provider();
        let e = provider
            .complete(prompts(&["1"]), &query("a"))
            .await
            .unwrap_err();
        assert_eq!((e.kind(), e.message()), (kind, text));
        assert_eq!((world.exchanges(), world.sent().len()), (0, 0));
    }
}

#[tokio::test]
async fn a_refusal_is_remembered_for_the_query_and_an_outage_is_not() {
    let world = World::default();
    *world.refusals.lock().unwrap() = vec![ExchangeError::Refused, ExchangeError::Away];
    let (world, provider) = world.provider();
    for _ in 0..3 {
        let e = provider
            .complete(prompts(&["1"]), &query("a"))
            .await
            .unwrap_err();
        assert_eq!(e.kind(), ProviderErrorKind::Authentication);
    }
    assert_eq!(world.exchanges(), 1);

    let e = provider
        .complete(prompts(&["1"]), &query("b"))
        .await
        .unwrap_err();
    assert!(e.is_retryable(), "{e}");
    provider
        .complete(prompts(&["1"]), &query("b"))
        .await
        .unwrap();
    assert_eq!(world.exchanges(), 3);
}

#[tokio::test]
async fn queries_that_are_over_are_forgotten() {
    let (_, provider) = World {
        lifetime: Duration::from_millis(400),
        ..World::default()
    }
    .provider();
    for id in ["a", "b"] {
        provider
            .complete(prompts(&["1"]), &query(id))
            .await
            .unwrap();
    }
    std::thread::sleep(Duration::from_millis(450));
    provider
        .complete(prompts(&["1"]), &query("c"))
        .await
        .unwrap();
    assert_eq!(provider.tokens.known(), 1);
}
