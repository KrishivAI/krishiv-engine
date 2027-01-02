// SPDX-License-Identifier: Apache-2.0
//! Where a request's bearer token comes from (T067 §3.2, §3.4): one source per catalog, asked once per request, so
//! there is no per-caller client and no token outlives what its source allows. The server-identity forms are a
//! static token and the OAuth2 client-credentials grant; the delegated forms (exchange, forward) are the
//! `delegated` module's, the one source that reads the caller.
//!
//! A client-credentials token is fetched from the declared token endpoint only (never one a server's `/v1/config`
//! names), reused until a tenth of its lifetime (at most a minute) is left, and dropped when the catalog answers
//! 401, so the next request fetches a new one.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use krishiv_common::secret::SecretString;
use url::Url;

use super::delegated::{Delegated, RestCaller};
use super::oauth;
use crate::http::body::{form_body, parse_limited};
use crate::http::error::HttpError;
use crate::http::transport::{Request, Transport};

/// Where a [`RestAuth::Reread`] token comes from: called once per request. Its error is Krishiv's own text,
/// never a token.
#[derive(Clone)]
pub struct TokenSource(std::sync::Arc<dyn Fn() -> Result<SecretString, String> + Send + Sync>);

impl TokenSource {
    /// A source that calls `read` for every request.
    pub fn new(read: impl Fn() -> Result<SecretString, String> + Send + Sync + 'static) -> Self {
        Self(std::sync::Arc::new(read))
    }

    pub(crate) fn read(&self) -> Result<SecretString, String> {
        (self.0)()
    }
}

impl std::fmt::Debug for TokenSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TokenSource(..)")
    }
}

/// How a request is authenticated. Secrets are [`SecretString`]s from the declaration on.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum RestAuth {
    /// No `Authorization` header (a local test catalog).
    None,
    /// A static bearer token, sent as it is on every request (OneLake: an Entra ID token for
    /// `https://storage.azure.com/`).
    Token(SecretString),
    /// A bearer token read again for every request (`token = file:/path`), so a token the file's owner rotates is
    /// used from the next request on.
    Reread(TokenSource),
    /// The OAuth2 client-credentials grant: the client id and secret go in the form body, as the Java client sends
    /// them (`OAuth2Util.clientCredentialsRequest`), to `token_endpoint`; the token is reused until shortly before
    /// it expires, or until the catalog answers 401.
    ClientCredentials {
        /// The client id; `None` sends only the secret (the Java `credential` form without `id:`).
        client_id: Option<String>,
        /// The client secret.
        client_secret: SecretString,
        /// The token endpoint. `None` is the catalog's default (Iceberg REST: its own `v1/oauth/tokens`, deprecated
        /// in the spec; set `oauth2-server-uri` when the IdP is elsewhere).
        token_endpoint: Option<Url>,
        /// The scope; `None` is the catalog's default (Iceberg REST: `DEFAULT_SCOPE`, `catalog`).
        scope: Option<String>,
        /// Extra form fields the IdP needs (`audience`, `resource`).
        extra: Vec<(String, String)>,
    },
    /// The end user's identity (T067 §3.3): the caller's own token (`forward`) or an RFC 8693 exchange of it at
    /// `token_endpoint`, never the server's identity.
    Delegated {
        /// Send the caller's token unchanged (only when its audience names `audience`).
        forward: bool,
        /// The catalog's audience.
        audience: String,
        /// The token endpoint of the exchange (required unless `forward`).
        token_endpoint: Option<Url>,
        /// The `scope` of the exchange (and of the actor's client-credentials token).
        scope: Option<String>,
        /// The actor's client id and secret (`actorToken = client-credentials`); `None` sends no actor token.
        actor: Option<(String, SecretString)>,
        /// The client id and secret the exchange request itself logs in with; `None` logs in as no client.
        client: Option<(String, SecretString)>,
        /// The exchange limits.
        limits: super::delegated::DelegationLimits,
    },
    /// Every request is signed with AWS Signature Version 4, as AWS Glue's and S3 Tables' Iceberg REST endpoints
    /// ask. No bearer token is sent.
    #[cfg(feature = "iceberg-rest")]
    SigV4 {
        /// The signing region.
        region: String,
        /// The signing name, such as `glue` or `s3tables`.
        service: String,
        /// The access key id.
        access_key_id: String,
        /// The secret access key.
        secret_access_key: SecretString,
        /// The session token of temporary credentials.
        session_token: Option<SecretString>,
    },
}

#[derive(Debug)]
pub(crate) struct Cached {
    token: SecretString,
    /// When to stop using it; `None` when the endpoint gave no lifetime (used until a 401).
    refresh_at: Option<Instant>,
}

/// The token source of one catalog.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "one value per catalog, built once and never moved on a hot path"
)]
pub(crate) enum Tokens {
    None,
    Static(SecretString),
    /// Read again for every request (a rotated token file).
    Reread(TokenSource),
    ClientCredentials {
        client_id: Option<String>,
        client_secret: SecretString,
        endpoint: Url,
        scope: String,
        extra: Vec<(String, String)>,
        max_depth: usize,
        cached: Mutex<Option<Cached>>,
    },
    /// The end user's identity (T067 §3.3).
    Delegated(Box<Delegated>),
}

/// The longest a client-credentials token is reused, whatever lifetime the endpoint claims: an `expires_in` is
/// untrusted input, and a huge one must neither overflow an `Instant` nor keep a token past a day.
pub(crate) const MAX_TOKEN_LIFETIME: Duration = Duration::from_secs(24 * 3600);

/// When to stop using a token fetched at `fetched` that lives `expires_in` seconds: a tenth of its lifetime (at
/// most a minute) before it ends, the lifetime capped at [`MAX_TOKEN_LIFETIME`].
pub(crate) fn refresh_at(fetched: Instant, expires_in: u64) -> Instant {
    let lifetime = Duration::from_secs(expires_in).min(MAX_TOKEN_LIFETIME);
    // Past the clock's range: use the token for this request only.
    fetched
        .checked_add(lifetime.saturating_sub(refresh_margin(lifetime)))
        .unwrap_or(fetched)
}

fn refresh_margin(lifetime: Duration) -> Duration {
    (lifetime / 10).min(Duration::from_secs(60))
}

impl Tokens {
    /// The source for `auth`. `default_endpoint` gives the token endpoint of a client-credentials grant that names
    /// none (asked only then), `default_scope` its scope; `max_depth` bounds the nesting of a token response.
    pub(crate) fn new<E>(
        catalog: &str,
        auth: &RestAuth,
        default_endpoint: &dyn Fn() -> Result<Url, E>,
        default_scope: &str,
        max_depth: usize,
    ) -> Result<Self, E> {
        Ok(match auth {
            RestAuth::None => Self::None,
            // The transport signs the request itself.
            #[cfg(feature = "iceberg-rest")]
            RestAuth::SigV4 { .. } => Self::None,
            RestAuth::Token(t) => Self::Static(t.clone()),
            RestAuth::Reread(source) => Self::Reread(source.clone()),
            RestAuth::ClientCredentials {
                client_id,
                client_secret,
                token_endpoint,
                scope,
                extra,
            } => Self::ClientCredentials {
                client_id: client_id.clone(),
                client_secret: client_secret.clone(),
                endpoint: match token_endpoint {
                    Some(e) => e.clone(),
                    None => default_endpoint()?,
                },
                scope: scope.clone().unwrap_or_else(|| default_scope.to_owned()),
                extra: extra.clone(),
                max_depth,
                cached: Mutex::new(None),
            },
            RestAuth::Delegated {
                forward,
                audience,
                token_endpoint,
                scope,
                actor,
                client,
                limits,
            } => {
                let actor = match (actor, token_endpoint) {
                    (Some((client_id, client_secret)), Some(endpoint)) => Some(Self::new(
                        catalog,
                        &RestAuth::ClientCredentials {
                            client_id: Some(client_id.clone()),
                            client_secret: client_secret.clone(),
                            token_endpoint: Some(endpoint.clone()),
                            scope: scope.clone(),
                            extra: Vec::new(),
                        },
                        default_endpoint,
                        default_scope,
                        max_depth,
                    )?),
                    _ => None,
                };
                Self::Delegated(Box::new(Delegated::new(
                    catalog,
                    *forward,
                    audience.clone(),
                    token_endpoint.clone(),
                    scope.clone(),
                    actor,
                    client.clone(),
                    max_depth,
                    *limits,
                )))
            }
        })
    }

    /// The token for `caller`'s next request (only the delegated source reads the caller).
    pub(crate) fn token(
        &self,
        caller: &RestCaller,
        http: &Transport,
        deadline: Instant,
    ) -> Result<Option<SecretString>, HttpError> {
        match self {
            Self::None => Ok(None),
            Self::Delegated(d) => d.token(caller, http, deadline).map(Some),
            Self::Static(t) => Ok(Some(t.clone())),
            // An empty file (a rotation that truncates before it writes) is refused unsent, never sent as an
            // empty bearer.
            Self::Reread(source) => match source.read() {
                Ok(token) if token.expose_secret().trim().is_empty() => {
                    Err(HttpError::TokenFile("the token file is empty".to_owned()))
                }
                Ok(token) => Ok(Some(token)),
                Err(e) => Err(HttpError::TokenFile(e)),
            },
            Self::ClientCredentials {
                client_id,
                client_secret,
                endpoint,
                scope,
                extra,
                max_depth,
                cached,
            } => {
                let now = Instant::now();
                if let Some(c) = lock(cached).as_ref()
                    && c.refresh_at.is_none_or(|at| now < at)
                {
                    return Ok(Some(c.token.clone()));
                }
                let mut pairs: Vec<(&str, &str)> = vec![("grant_type", "client_credentials")];
                if let Some(id) = client_id {
                    pairs.push(("client_id", id));
                }
                pairs.push(("client_secret", client_secret.expose_secret()));
                pairs.push(("scope", scope));
                pairs.extend(extra.iter().map(|(k, v)| (k.as_str(), v.as_str())));
                let request = Request {
                    post: true,
                    put: false,
                    delete: false,
                    url: endpoint.clone(),
                    bearer: None,
                    form: Some(SecretString::new(form_body(&pairs))),
                    json: None,
                    headers: Vec::new(),
                    named_headers: Vec::new(),
                };
                let mut response = http.call(request, deadline)?;
                let result = if response.status == 200 {
                    parse_limited(&response.body, *max_depth).and_then(oauth::token_response)
                } else if matches!(response.status, 400 | 401 | 403) {
                    Err(HttpError::TokenRefused {
                        status: response.status,
                        error: oauth::oauth_error(&response.body),
                    })
                } else {
                    Err(HttpError::Status(response.status))
                };
                krishiv_common::secret::wipe_bytes(&mut response.body);
                let token = result?;
                let fetched = Instant::now();
                let refresh_at = token.expires_in.map(|s| refresh_at(fetched, s));
                *lock(cached) = Some(Cached {
                    token: token.access_token.clone(),
                    refresh_at,
                });
                Ok(Some(token.access_token))
            }
        }
    }

    /// Sets the deadline of a delegated catalog's actor-token fetch (no effect for other modes).
    pub(crate) fn set_actor_timeout(&mut self, timeout: Duration) {
        if let Self::Delegated(d) = self {
            d.set_actor_timeout(timeout);
        }
    }

    /// Sets the form of a delegated catalog's exchange requests (no effect for other modes).
    #[cfg(feature = "unity")]
    pub(crate) fn set_exchange_form(&mut self, form: super::delegated::ExchangeForm) {
        if let Self::Delegated(d) = self {
            d.set_form(form);
        }
    }

    /// Whether the catalog sees end users (no identity of its own at the catalog).
    #[cfg_attr(
        not(feature = "iceberg-rest"),
        expect(
            dead_code,
            reason = "the Iceberg REST client keys its config cache by it"
        )
    )]
    pub(crate) fn is_delegated(&self) -> bool {
        matches!(self, Self::Delegated(_))
    }

    /// Which of a user's tokens the catalog answers ([`Delegated::answers_for`]); `None` when it sees
    /// no token of the user.
    #[cfg_attr(
        not(any(feature = "session", feature = "unity-session")),
        expect(dead_code, reason = "only the declared catalogs cache per caller")
    )]
    pub(crate) fn answers_for(&self, caller: &super::delegated::RestCaller) -> Option<[u8; 16]> {
        match self {
            Self::Delegated(d) => d.answers_for(caller),
            _ => None,
        }
    }

    /// Whether a 401 is worth one retry with a new token.
    pub(crate) fn refreshable(&self) -> bool {
        match self {
            // The file may have been rotated between the read and the 401: the retry reads it again.
            Self::ClientCredentials { .. } | Self::Reread(_) => true,
            Self::Delegated(d) => d.refreshable(),
            Self::None | Self::Static(_) => false,
        }
    }

    /// Whether a retry after `refused` was answered 401 could send another token: for a token file, only when the
    /// file now holds a different one (a token that is simply wrong costs one request, not two); a file that cannot
    /// be read is retried, so its failure is the answer. Every other refreshable source fetches anew.
    #[cfg(feature = "iceberg-rest")]
    pub(crate) fn worth_retry(&self, refused: &SecretString) -> bool {
        match self {
            Self::Reread(source) => source
                .read()
                .ok()
                .is_none_or(|now| now.expose_secret() != refused.expose_secret()),
            _ => true,
        }
    }

    /// Drops the cached token if it is `refused`, the one the catalog just answered 401 to; a newer token another
    /// caller stored meanwhile stays.
    pub(crate) fn invalidate(&self, refused: &SecretString) {
        if let Self::Delegated(d) = self {
            d.invalidate(refused);
        }
        if let Self::ClientCredentials { cached, .. } = self {
            let mut slot = lock(cached);
            if slot.as_ref().is_some_and(|c| c.token == *refused) {
                *slot = None;
            }
        }
    }
}

fn lock(m: &Mutex<Option<Cached>>) -> std::sync::MutexGuard<'_, Option<Cached>> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_refresh_margin_is_a_tenth_up_to_a_minute() {
        assert_eq!(
            refresh_margin(Duration::from_secs(100)),
            Duration::from_secs(10)
        );
        assert_eq!(
            refresh_margin(Duration::from_secs(3600)),
            Duration::from_secs(60)
        );
        assert_eq!(refresh_margin(Duration::ZERO), Duration::ZERO);
    }

    #[test]
    fn a_huge_expires_in_is_capped_and_never_overflows() {
        let now = Instant::now();
        let day = now + MAX_TOKEN_LIFETIME - Duration::from_secs(60);
        assert_eq!(refresh_at(now, u64::MAX), day);
        assert_eq!(refresh_at(now, (i64::MAX as u64) + 1), day);
        assert_eq!(refresh_at(now, 100), now + Duration::from_secs(90));
    }

    #[test]
    fn invalidate_drops_only_the_refused_token() {
        let base = || Ok::<_, HttpError>(Url::parse("https://h/v1/oauth/tokens").unwrap());
        let t = Tokens::new(
            "rest",
            &RestAuth::ClientCredentials {
                client_id: None,
                client_secret: SecretString::new("s"),
                token_endpoint: None,
                scope: None,
                extra: Vec::new(),
            },
            &base,
            "catalog",
            64,
        )
        .unwrap();
        let Tokens::ClientCredentials { cached, .. } = &t else {
            panic!("client credentials")
        };
        *lock(cached) = Some(Cached {
            token: SecretString::new("new"),
            refresh_at: None,
        });
        t.invalidate(&SecretString::new("old"));
        assert!(lock(cached).is_some());
        t.invalidate(&SecretString::new("new"));
        assert!(lock(cached).is_none());
    }

    #[test]
    fn a_grant_without_endpoint_or_scope_takes_the_catalogs_defaults() {
        let asked = std::cell::Cell::new(0);
        let default = || {
            asked.set(asked.get() + 1);
            Ok::<_, HttpError>(Url::parse("https://h/iceberg/v1/oauth/tokens").unwrap())
        };
        let t = Tokens::new(
            "rest",
            &RestAuth::ClientCredentials {
                client_id: Some("id".into()),
                client_secret: SecretString::new("s"),
                token_endpoint: None,
                scope: None,
                extra: Vec::new(),
            },
            &default,
            "catalog",
            64,
        )
        .unwrap();
        assert_eq!(asked.get(), 1);
        let Tokens::ClientCredentials {
            endpoint, scope, ..
        } = t
        else {
            panic!("client credentials")
        };
        assert_eq!(endpoint.as_str(), "https://h/iceberg/v1/oauth/tokens");
        assert_eq!(scope, "catalog");
        // A static token never asks for the default endpoint.
        let none = || -> Result<Url, HttpError> { Err(HttpError::Timeout) };
        assert!(
            Tokens::new(
                "rest",
                &RestAuth::Token(SecretString::new("t")),
                &none,
                "x",
                64
            )
            .is_ok()
        );
    }
}
