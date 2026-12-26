// SPDX-License-Identifier: Apache-2.0
//! The grant of a session, the gateway tokens exchanged for it, and the token of each running query.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use krishiv_ai_sdk::{CallContext, ProviderError, ProviderErrorKind};
use krishiv_common::secret::{REDACTED, SecretString};

/// The longest life a gateway token is asked for. The platform gives no longer one either.
pub const MAX_TOKEN_LIFETIME: Duration = Duration::from_secs(15 * 60);

/// A token is renewed this long before it expires, or after three quarters of its life if that is later.
const RENEW_BEFORE: Duration = Duration::from_secs(60);

/// How long a refusal is remembered, so that a refused query does not ask again for every batch.
const REFUSED_FOR: Duration = Duration::from_secs(60);

/// The longest token that is accepted: more does not fit in a request's headers.
const MAX_TOKEN_BYTES: usize = 16 * 1024;

const AWAY: &str = "AI functions need the platform, which cannot be reached; retry shortly";
const NEVER_OPENED: &str =
    "AI functions through the gateway need a session opened with a platform login";

/// The proof that a person opened a session, which only the platform can read. It is a secret, and it never leaves
/// the process that holds the session except to the platform.
#[derive(Clone)]
pub struct Grant {
    id: SecretString,
    session_id: String,
}

impl Grant {
    /// The grant `id` of the session `session_id`. `None` when `id` is not 22 to 256 visible ASCII characters.
    #[must_use]
    pub fn new(id: String, session_id: impl Into<String>) -> Option<Self> {
        let id = SecretString::new(id);
        let text = id.expose_secret();
        let good = (22..=256).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_graphic());
        good.then(|| Self {
            id,
            session_id: session_id.into(),
        })
    }

    /// The id itself, for the body of a request to the platform.
    #[must_use]
    pub fn expose_id(&self) -> &str {
        self.id.expose_secret()
    }

    /// The session the grant was given for.
    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
}

impl fmt::Debug for Grant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Grant")
            .field("id", &REDACTED)
            .field("session_id", &self.session_id)
            .finish()
    }
}

/// Why a session has no grant now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoGrant {
    /// It had one, and the platform could not be reached to renew it.
    Away,
    /// It was not opened with a platform login, so it will never have one.
    NeverOpened,
}

/// The grant of one session, which its owner keeps renewed.
pub trait GrantSource: Send + Sync {
    /// The grant as it is now.
    ///
    /// # Errors
    /// Why there is none.
    fn grant(&self) -> Result<Grant, NoGrant>;
}

/// A credential for the gateway, for one person, one workspace and one query.
#[derive(Clone)]
pub struct GatewayToken {
    text: Arc<SecretString>,
    expires: Instant,
    /// When to replace it, if the query is still running then.
    renew: Instant,
}

impl GatewayToken {
    /// The token `text`, which lives for `lifetime` from `asked`: the moment before the request for it was sent, so
    /// that it is never thought to live longer than it does. `None` when `text` cannot be a token, or when
    /// `lifetime` is zero.
    #[must_use]
    pub fn new(text: String, asked: Instant, lifetime: Duration) -> Option<Self> {
        let text = SecretString::new(text);
        let shown = text.expose_secret();
        let good = (1..=MAX_TOKEN_BYTES).contains(&shown.len())
            && shown.bytes().all(|b| b.is_ascii_graphic());
        if !good || lifetime.is_zero() {
            return None;
        }
        // The platform gives no longer one; a longer answer is a mistake and is not relied on.
        let lifetime = lifetime.min(MAX_TOKEN_LIFETIME);
        let margin = RENEW_BEFORE.min(lifetime / 4);
        Some(Self {
            text: Arc::new(text),
            expires: asked.checked_add(lifetime)?,
            renew: asked.checked_add(lifetime.checked_sub(margin)?)?,
        })
    }

    /// The token itself, for the `authorization` header of a request to the gateway.
    #[must_use]
    pub fn expose(&self) -> &str {
        self.text.expose_secret()
    }

    /// Whether a call that must end by `deadline` can use it. A deadline that has passed is served
    /// by none: the call must fail with it, not be sent.
    fn serves(&self, now: Instant, deadline: Option<Instant>) -> bool {
        if deadline.is_some_and(|end| end <= now) {
            return false;
        }
        now < self.renew || (now < self.expires && deadline.is_some_and(|end| end <= self.expires))
    }

    fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.text, &other.text)
    }
}

impl fmt::Debug for GatewayToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayToken")
            .field("text", &REDACTED)
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

/// One request for a gateway token.
#[derive(Clone, Debug)]
pub struct ExchangeRequest {
    /// The grant of the session.
    pub grant: Grant,
    /// The query the token is for.
    pub query_id: String,
    /// How long the token has to live: the query's remaining time, in whole seconds, at most
    /// [`MAX_TOKEN_LIFETIME`]. The exchange itself must not take longer either.
    pub lifetime: Duration,
}

/// Why there is no token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ExchangeError {
    /// The platform does not give this person a token: their membership or their right to run queries is gone, or
    /// the grant is no longer known.
    #[error(
        "the platform refused this session: its user may no longer run queries in this workspace"
    )]
    Refused,
    /// The platform did not accept this server's own credential. That is replaced from time to time, so a later
    /// try can succeed.
    #[error("the platform did not accept this server's credential; retry shortly")]
    ServerRefused,
    /// The platform could not be reached, or it failed.
    #[error("{AWAY}")]
    Away,
    /// The answer was not a token.
    #[error("the platform's answer to the request for a gateway token could not be read")]
    InvalidAnswer,
}

impl From<ExchangeError> for ProviderError {
    fn from(e: ExchangeError) -> Self {
        let kind = match e {
            ExchangeError::Refused => ProviderErrorKind::Authentication,
            ExchangeError::ServerRefused | ExchangeError::Away => ProviderErrorKind::Unavailable,
            ExchangeError::InvalidAnswer => ProviderErrorKind::InvalidResponse,
        };
        Self::new(kind, &e.to_string(), &[])
    }
}

/// Asks the platform for gateway tokens.
#[async_trait]
pub trait TokenExchange: Send + Sync {
    /// One token for `request`. It asks once.
    async fn exchange(&self, request: &ExchangeRequest) -> Result<GatewayToken, ExchangeError>;
}

/// What is known about the token of one query.
#[derive(Default)]
enum Slot {
    #[default]
    Empty,
    Token(GatewayToken),
    Refused(ProviderError, Instant),
}

impl Slot {
    fn is_over(&self, now: Instant) -> bool {
        match self {
            Self::Empty => true,
            Self::Token(token) => token.expires <= now,
            Self::Refused(_, until) => *until <= now,
        }
    }
}

type Shared = Arc<tokio::sync::Mutex<Slot>>;

/// The tokens of a session's running queries. The calls of one query share its token, and wait for one exchange.
pub(super) struct QueryTokens {
    grants: Arc<dyn GrantSource>,
    exchange: Arc<dyn TokenExchange>,
    queries: Mutex<HashMap<String, Shared>>,
}

impl QueryTokens {
    pub(super) fn new(grants: Arc<dyn GrantSource>, exchange: Arc<dyn TokenExchange>) -> Self {
        Self {
            grants,
            exchange,
            queries: Mutex::default(),
        }
    }

    /// The token for a call of `cx`'s query.
    pub(super) async fn get(&self, cx: &CallContext) -> Result<GatewayToken, ProviderError> {
        self.token(cx, None).await
    }

    /// Another token than `refused`, which the gateway did not accept. When another call has replaced it already,
    /// that newer token is the answer.
    pub(super) async fn replace(
        &self,
        cx: &CallContext,
        refused: &GatewayToken,
    ) -> Result<GatewayToken, ProviderError> {
        self.token(cx, Some(refused)).await
    }

    async fn token(
        &self,
        cx: &CallContext,
        refused: Option<&GatewayToken>,
    ) -> Result<GatewayToken, ProviderError> {
        let shared = self.slot(&cx.query_id);
        let mut slot = shared.lock().await;
        // Read after the wait for the lock, which can be as long as an exchange.
        let now = Instant::now();
        match &*slot {
            Slot::Token(token)
                if token.serves(now, cx.deadline) && !refused.is_some_and(|r| r.is(token)) =>
            {
                return Ok(token.clone());
            }
            Slot::Refused(e, until) if now < *until => return Err(e.clone()),
            _ => {}
        }
        let answer = self.ask(cx, now).await;
        match &answer {
            Ok(token) => *slot = Slot::Token(token.clone()),
            Err(e) if e.is_retryable() => {}
            Err(e) => {
                if let Some(until) = Instant::now().checked_add(REFUSED_FOR) {
                    *slot = Slot::Refused(e.clone(), until);
                }
            }
        }
        answer
    }

    async fn ask(&self, cx: &CallContext, now: Instant) -> Result<GatewayToken, ProviderError> {
        let lifetime = lifetime(cx.remaining(now)).ok_or_else(|| {
            ProviderError::new(
                ProviderErrorKind::Timeout,
                "the query's time ended before the AI gateway was called",
                &[],
            )
        })?;
        let grant = self.grants.grant().map_err(|none| match none {
            NoGrant::Away => ProviderError::new(ProviderErrorKind::Unavailable, AWAY, &[]),
            NoGrant::NeverOpened => {
                ProviderError::new(ProviderErrorKind::InvalidRequest, NEVER_OPENED, &[])
            }
        })?;
        let request = ExchangeRequest {
            grant,
            query_id: cx.query_id.clone(),
            lifetime,
        };
        let token = self.exchange.exchange(&request).await?;
        if token.expires <= Instant::now() {
            return Err(ExchangeError::InvalidAnswer.into());
        }
        Ok(token)
    }

    /// The slot of `query`. A new query is the moment to forget the ones that are over.
    fn slot(&self, query: &str) -> Shared {
        let mut queries = self.queries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = queries.get(query) {
            return Arc::clone(slot);
        }
        let now = Instant::now();
        // A slot that a call holds is in use, whatever is in it.
        queries.retain(|_, slot| {
            Arc::strong_count(slot) > 1 || slot.try_lock().is_ok_and(|s| !s.is_over(now))
        });
        let slot = Shared::default();
        queries.insert(query.to_owned(), Arc::clone(&slot));
        slot
    }

    #[cfg(test)]
    pub(super) fn known(&self) -> usize {
        self.queries.lock().unwrap().len()
    }
}

/// The life to ask for when the query has `remaining` time: whole seconds, rounded up. `None` when it has none.
fn lifetime(remaining: Option<Duration>) -> Option<Duration> {
    let Some(remaining) = remaining else {
        return Some(MAX_TOKEN_LIFETIME);
    };
    if remaining.is_zero() {
        return None;
    }
    let whole = Duration::from_secs(remaining.as_secs());
    let up = if whole < remaining {
        whole.saturating_add(Duration::from_secs(1))
    } else {
        whole
    };
    Some(up.min(MAX_TOKEN_LIFETIME))
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn a_token_is_asked_for_no_longer_than_the_query_needs() {
        assert_eq!(lifetime(None), Some(MAX_TOKEN_LIFETIME));
        assert_eq!(lifetime(Some(secs(7200))), Some(MAX_TOKEN_LIFETIME));
        assert_eq!(lifetime(Some(secs(30))), Some(secs(30)));
        assert_eq!(lifetime(Some(Duration::from_millis(1200))), Some(secs(2)));
        assert_eq!(lifetime(Some(Duration::from_nanos(1))), Some(secs(1)));
        assert_eq!(lifetime(Some(Duration::ZERO)), None);
    }

    #[test]
    fn a_token_is_renewed_before_it_expires_unless_the_query_ends_first() {
        let t = Instant::now();
        let token = GatewayToken::new("t".into(), t, secs(600)).unwrap();
        assert!(token.serves(t + secs(539), None));
        assert!(!token.serves(t + secs(540), None));
        assert!(token.serves(t + secs(540), Some(t + secs(600))));
        assert!(!token.serves(t + secs(540), Some(t + secs(601))));
        // No token serves a call whose time is over.
        assert!(token.serves(t + secs(10), Some(t + secs(11))));
        assert!(!token.serves(t + secs(10), Some(t + secs(10))));
        assert!(!token.serves(t + secs(600), Some(t + secs(600))));
        // A short one keeps three quarters of its life.
        let token = GatewayToken::new("t".into(), t, secs(8)).unwrap();
        assert!(token.serves(t + secs(5), None));
        assert!(!token.serves(t + secs(6), None));
        // A longer life than the platform gives is not believed.
        let token = GatewayToken::new("t".into(), t, secs(9000)).unwrap();
        assert!(!token.serves(t + MAX_TOKEN_LIFETIME, None));
    }

    #[test]
    fn what_cannot_be_a_token_or_a_grant_is_refused_and_no_secret_is_shown() {
        let t = Instant::now();
        for text in ["", "a b", "a\r\nx: y", "é"] {
            assert!(GatewayToken::new(text.into(), t, secs(9)).is_none());
        }
        assert!(GatewayToken::new("x".repeat(MAX_TOKEN_BYTES + 1), t, secs(9)).is_none());
        assert!(GatewayToken::new("x".into(), t, Duration::ZERO).is_none());
        for id in [
            "x".repeat(21),
            "x".repeat(257),
            format!("{} ", "x".repeat(30)),
        ] {
            assert!(Grant::new(id, "s").is_none());
        }
        let token = GatewayToken::new("token-secret".into(), t, secs(9)).unwrap();
        let request = ExchangeRequest {
            grant: Grant::new("grant-secret-0123456789".into(), "s-1").unwrap(),
            query_id: "q".into(),
            lifetime: secs(1),
        };
        let shown = format!("{token:?} {request:?}");
        assert!(
            !shown.contains("secret") && shown.contains("s-1"),
            "{shown}"
        );
    }
}
