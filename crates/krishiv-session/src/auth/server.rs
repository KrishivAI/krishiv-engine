// SPDX-License-Identifier: Apache-2.0
//! [`ServerAuth`], the one authenticator of a server (design §3.1).
//!
//! The chain, in a fixed order: a throttled peer is refused first; then a verified client
//! certificate names the principal (when client certificates are on; a bearer token sent with it
//! must name the same principal); then a bearer token shaped like a JWS goes to OIDC when OIDC is
//! configured (feature `oidc`), any other to the static tokens; no credential is
//! [`AuthFailure::Missing`]. An OIDC token whose key is not cached waits for one JWK set fetch
//! in [`Authenticator::authenticate`]; the synchronous [`ServerAuth::authenticate_at`] does not
//! wait and answers [`AuthFailure::Unavailable`] instead. A credential that verified is then checked against the
//! server's revocation list ([`ServerAuth::revoke`]): a revoked one is [`AuthFailure::Invalid`], like an unknown
//! one, and only the `krishiv::audit` record says why. Every failure writes one log
//! record (target `krishiv::auth`: surface, method, peer, failure; never the credential) and
//! counts once per `(surface, method)`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_common::principal::{Principal, PrincipalKind};

use super::config::{AuthConfig, RoleLists, SPARK_TOKEN_NAME};
use super::impersonation::{
    self, ActAs, ActAsHint, Channel, Decision, Denial, ImpersonationConfig,
};
#[cfg(feature = "oidc")]
use super::jose::{self, Identity};
use super::mtls::{ClientCertificates, MtlsConfig};
#[cfg(feature = "oidc")]
use super::oidc::{Oidc, Verified};
use super::platform_tag::PlatformTagRequest;
use super::principals::PrincipalTable;
use super::program::ProgramClass;
use super::revocations::{
    Presented, Revocations, Revoke, RevokeError, RevokedEntry, RevokedKind, unix_now,
};
#[cfg(feature = "oidc")]
use super::scope::ScopeGuard;
use super::throttle::FailureThrottle;
use super::tokens::StaticTokens;
use super::{AuthFailure, Authenticated, Authenticator, Credentials, Method, Surface};

/// The longest bearer token hashed (design §3.3's JWT cap); configured secrets share the cap.
const MAX_TOKEN_BYTES: usize = super::tokens::MAX_SECRET_BYTES;

/// One failure counter (`krishiv_auth_failed_total{surface, method}`, ADR 0046 §8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct FailureCount {
    /// The listener.
    pub surface: Surface,
    /// The method tried.
    pub method: Method,
    /// Failures so far.
    pub count: u64,
}

/// A bearer token that names the same principal as the certificate beside it.
#[derive(Debug, Default)]
struct Agreed {
    /// The app the token was made for.
    acting_app: Option<String>,
}

/// The authenticator a server builds once from its settings.
#[derive(Debug)]
pub struct ServerAuth {
    tokens: StaticTokens,
    mtls: MtlsConfig,
    roles: RoleLists,
    throttle: FailureThrottle,
    /// The OIDC verifier, when configured.
    #[cfg(feature = "oidc")]
    oidc: Option<Arc<Oidc>>,
    /// The roles of OIDC role-claim values.
    #[cfg(feature = "oidc")]
    oidc_roles: RoleLists,
    /// `krishiv.auth.oidc.scopeCheck`.
    #[cfg(feature = "oidc")]
    scope: ScopeGuard,
    /// Indexed by `surface * Method::ALL.len() + method`.
    failures: [AtomicU64; Surface::ALL.len() * Method::ALL.len()],
    /// The denials of this server's callers (its guards and sessions count into it).
    denied: std::sync::Arc<super::DeniedCounts>,
    /// The rights of named principals.
    principals: PrincipalTable,
    /// Trusted impersonation.
    impersonation: ImpersonationConfig,
    /// The verifier of signed act-as assertions, when `signedAssertion` is on: its own issuer,
    /// audience and JWK set cache, apart from OIDC's.
    #[cfg(feature = "oidc")]
    assertions: Option<Oidc>,
    /// `krishiv_auth_impersonation_total{decision}`: allowed, denied.
    impersonations: [AtomicU64; 2],
    /// The runtime's event bus, once the server hands it over: sign-ins and impersonation decisions
    /// as audit events (SN3).
    events: std::sync::OnceLock<std::sync::Arc<crate::events::EventBus>>,
    /// When each repeated audit event (a sign-in, an allowed impersonation) was last sent.
    pub(super) recent: std::sync::Mutex<RecentEvents>,
    /// The revoked tokens and principals, one list with the MCP endpoint's.
    revocations: Arc<Revocations>,
}

/// One `auth_succeeded` event per surface, method and principal, and one allowed `impersonation`
/// event per surface, service and end user, per this long: a client authenticates, and a gateway
/// acts for its user, on every request.
const SUCCESS_EVENT_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

/// The most keys remembered for [`SUCCESS_EVENT_EVERY`].
const SUCCESS_KEYS: usize = 65_536;

/// A full key map is swept of expired keys at most this often, so a flood of new keys does not
/// walk the whole map under the lock on every request.
const SWEEP_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// What a repeated audit event is limited by.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum RepeatKey {
    /// `auth_succeeded`: surface, method, principal.
    SignIn(Surface, Method, String),
    /// An allowed `impersonation`: surface, service, end user. A denied one is always sent.
    ActAs(Surface, String, String),
}

/// The repeated audit events sent within the last [`SUCCESS_EVENT_EVERY`].
#[derive(Debug, Default)]
pub(super) struct RecentEvents {
    pub(super) seen: std::collections::HashMap<RepeatKey, Instant>,
    swept: Option<Instant>,
}

impl RecentEvents {
    /// Whether the event of `key` is due at `now`, remembering it when it is.
    pub(super) fn due(&mut self, key: RepeatKey, now: Instant) -> bool {
        let due = self
            .seen
            .get(&key)
            .is_none_or(|at| now.saturating_duration_since(*at) >= SUCCESS_EVENT_EVERY);
        if due {
            if self.seen.len() >= SUCCESS_KEYS
                && self
                    .swept
                    .is_none_or(|at| now.saturating_duration_since(at) >= SWEEP_EVERY)
            {
                self.seen
                    .retain(|_, at| now.saturating_duration_since(*at) < SUCCESS_EVENT_EVERY);
                self.swept = Some(now);
            }
            // Still full of recent keys: send, remember nothing (bounded memory over dedup).
            if self.seen.len() < SUCCESS_KEYS {
                self.seen.insert(key, now);
            }
        }
        due
    }
}

/// The impersonation counters (`krishiv_auth_impersonation_total{decision}`, design P3-T061
/// §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct ImpersonationCount {
    /// Requests that acted for another principal.
    pub allowed: u64,
    /// Requests refused.
    pub denied: u64,
}

impl ServerAuth {
    /// Readiness check 2 of the admin API (design P3-T066 §5.2): `None` when OIDC is not
    /// configured, else `Err(reason)` while the JWK set was never fetched or is older than
    /// three refresh periods.
    #[must_use]
    pub fn jwks_ready(&self) -> Option<Result<(), String>> {
        #[cfg(feature = "oidc")]
        {
            self.oidc.as_deref().map(Oidc::jwks_ready)
        }
        #[cfg(not(feature = "oidc"))]
        {
            None
        }
    }

    /// Builds the authenticator: resolves and hashes every token, and starts the OIDC key
    /// fetch thread when OIDC is configured. Logs a warning when Spark's all-powerful
    /// `spark.connect.authenticate.token` is in use.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` from [`StaticTokens::build`], or when the OIDC thread
    /// cannot start.
    pub fn new(config: &AuthConfig) -> Result<Self, KrishivError> {
        #[cfg(feature = "oidc")]
        let oidc = if config.oidc.is_on() {
            Some(Oidc::start(&config.oidc)?)
        } else {
            None
        };
        #[cfg(feature = "oidc")]
        let assertions = if config.impersonation.signed_assertion {
            Some(Oidc::start(&config.impersonation.assertion)?)
        } else {
            None
        };
        Self::build(
            config,
            #[cfg(feature = "oidc")]
            oidc,
            #[cfg(feature = "oidc")]
            assertions,
        )
    }

    /// [`ServerAuth::new`] with an OIDC verifier over an in-memory key source.
    #[cfg(test)]
    #[cfg(feature = "oidc")]
    pub(crate) fn with_key_source(
        config: &AuthConfig,
        source: Box<dyn super::oidc::KeySource>,
    ) -> Result<Self, KrishivError> {
        let oidc = Oidc::with_source(&config.oidc, source)?;
        Self::build(config, Some(oidc), None)
    }

    /// [`ServerAuth::new`] without OIDC, with the signed-assertion verifier over an in-memory
    /// key source.
    #[cfg(test)]
    #[cfg(feature = "oidc")]
    pub(crate) fn with_assertion_source(
        config: &AuthConfig,
        source: Box<dyn super::oidc::KeySource>,
    ) -> Result<Self, KrishivError> {
        let assertions = Oidc::with_source(&config.impersonation.assertion, source)?;
        Self::build(config, None, Some(assertions))
    }

    /// The signed-assertion verifier (tests).
    #[cfg(test)]
    #[cfg(feature = "oidc")]
    pub(crate) fn assertions(&self) -> Option<&Oidc> {
        self.assertions.as_ref()
    }

    /// This chain with `tokens` in place of the configured ones (tests: tokens built at
    /// another time).
    #[cfg(test)]
    pub(crate) fn with_tokens(mut self, tokens: StaticTokens) -> Self {
        self.tokens = tokens;
        self
    }

    /// The failure throttle, which the MCP endpoint shares.
    #[cfg(feature = "oidc")]
    pub(crate) fn throttle(&self) -> &FailureThrottle {
        &self.throttle
    }

    /// The OIDC verifier, whose key set the MCP endpoint shares.
    #[cfg(feature = "oidc")]
    pub(crate) fn oidc(&self) -> Option<&Arc<Oidc>> {
        self.oidc.as_ref()
    }

    /// The revocation list, which the MCP endpoint shares.
    #[cfg(feature = "oidc")]
    pub(crate) fn revocation_list(&self) -> &Arc<Revocations> {
        &self.revocations
    }

    /// Revokes every token id and principal of `what`, or none of them, until `until` (Unix seconds).
    ///
    /// Without `until` a token's entry stays for the longest time a token can be valid, and a principal's has no
    /// end. A principal's entry refuses its OIDC tokens issued up to now, and every credential that carries no
    /// issue time (static tokens, client certificates, act-as for it) until the entry ends or is lifted. The caller
    /// checks that `until` is in the future.
    ///
    /// # Errors
    /// [`RevokeError::Name`] and [`RevokeError::Full`] when nothing was revoked; [`RevokeError::NotSaved`] when the
    /// revocation is active and could not be confirmed as saved, so do not rely on it after a restart.
    pub fn revoke(&self, what: &[Revoke<'_>], until: Option<u64>) -> Result<(), RevokeError> {
        self.revocations.revoke_all(what, until, unix_now())
    }

    /// Takes every token id and principal of `what` off the list; how many were on it. A static token that leaked
    /// must leave the configuration first: lifting its principal's entry accepts it again.
    ///
    /// # Errors
    /// [`RevokeError::NotLifted`] when the file cannot be written: the list is then unchanged.
    pub fn lift(&self, what: &[Revoke<'_>]) -> Result<usize, RevokeError> {
        self.revocations.lift(what, unix_now())
    }

    /// At most `limit` entries of the revocation list in the order of kind and name, from the first one after
    /// `after`.
    #[must_use]
    pub fn revocations(
        &self,
        after: Option<(RevokedKind, &str)>,
        limit: usize,
    ) -> Vec<RevokedEntry> {
        self.revocations.list(after, limit, unix_now())
    }

    fn build(
        config: &AuthConfig,
        #[cfg(feature = "oidc")] oidc: Option<Oidc>,
        #[cfg(feature = "oidc")] assertions: Option<Oidc>,
    ) -> Result<Self, KrishivError> {
        // A token's own expiry and its principal's are one rule: the earlier applies.
        let tokens = StaticTokens::build(&super::tokens::with_principal_expiry(
            &config.tokens,
            &config.principals,
        ))?;
        if config.tokens.iter().any(|t| t.name == SPARK_TOKEN_NAME) {
            tracing::warn!(
                target: "krishiv::auth",
                "spark.connect.authenticate.token is set: it is one shared token with the admin \
                 role; prefer krishiv.auth.tokens.<name> with one principal and role per token"
            );
        }
        let revocations = revocation_list_of(config);
        if let Some(path) = &config.revocation_file {
            revocations.open_file("krishiv.auth.revocation.file", path, unix_now())?;
        }
        Ok(Self {
            tokens,
            mtls: config.mtls.clone(),
            roles: config.roles.clone(),
            throttle: FailureThrottle::new(config.throttle),
            #[cfg(feature = "oidc")]
            oidc: oidc.map(Arc::new),
            #[cfg(feature = "oidc")]
            oidc_roles: config.oidc.roles.clone(),
            #[cfg(feature = "oidc")]
            scope: ScopeGuard::new(config.oidc.scope_check),
            failures: std::array::from_fn(|_| AtomicU64::new(0)),
            denied: std::sync::Arc::new(super::DeniedCounts::new()),
            principals: config.principals.clone(),
            impersonation: config.impersonation.clone(),
            #[cfg(feature = "oidc")]
            assertions,
            impersonations: [AtomicU64::new(0), AtomicU64::new(0)],
            events: std::sync::OnceLock::new(),
            recent: std::sync::Mutex::new(RecentEvents::default()),
            revocations: Arc::new(revocations),
        })
    }

    /// Sends this server's sign-in and impersonation audit events to `bus` (the runtime's,
    /// [`crate::EngineRuntime::events`]) from now on. Set once; a second call changes nothing and
    /// returns `false`.
    pub fn send_events_to(&self, bus: std::sync::Arc<crate::events::EventBus>) -> bool {
        // The guards' refusals counted into this server's denials go out on the same bus.
        self.denied.send_events_to(std::sync::Arc::clone(&bus));
        self.events.set(bus).is_ok()
    }

    /// Emits the audit event `kind` when a bus with a sink is set.
    fn audit_event(&self, kind: impl FnOnce() -> crate::events::AuditEventKind) {
        if let Some(bus) = self.events.get().filter(|b| b.is_active()) {
            bus.audit(kind());
        }
    }

    /// The `auth_succeeded` event of `verdict`, at most one per [`SUCCESS_EVENT_EVERY`] for a
    /// surface, method and principal; returns `verdict`.
    fn succeeded(
        &self,
        credentials: &Credentials<'_>,
        verdict: Result<Authenticated, AuthFailure>,
        now: Instant,
    ) -> Result<Authenticated, AuthFailure> {
        let Ok(caller) = &verdict else {
            return verdict;
        };
        if !self.events.get().is_some_and(|b| b.is_active()) {
            return verdict;
        }
        let key = RepeatKey::SignIn(
            credentials.surface,
            caller.method,
            caller.principal.name.clone(),
        );
        if self.repeat_due(key, now) {
            self.audit_event(|| crate::events::AuditEventKind::AuthSucceeded {
                surface: credentials.surface.as_str().to_owned(),
                method: caller.method.as_str().to_owned(),
                principal: caller.principal.name.clone(),
            });
        }
        verdict
    }

    /// Whether the repeated audit event of `key` goes out at `now` (a bus with a sink is set, and none
    /// went out for `key` within [`SUCCESS_EVENT_EVERY`]). With no sink nothing is remembered, so the first
    /// event after one arrives is not held back.
    fn repeat_due(&self, key: RepeatKey, now: Instant) -> bool {
        self.events.get().is_some_and(|b| b.is_active())
            && self
                .recent
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .due(key, now)
    }

    /// Whether any method is configured. A server with none runs with authentication off
    /// (loopback only; the listener enforces that).
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        #[cfg(feature = "oidc")]
        let oidc = self.oidc.is_some();
        #[cfg(not(feature = "oidc"))]
        let oidc = false;
        !self.tokens.is_empty() || self.mtls.is_on() || oidc
    }

    /// Authenticates `credentials` at `now` (the clock is a parameter for tests).
    ///
    /// # Errors
    /// The [`AuthFailure`], after its log record and counter.
    pub fn authenticate_at(
        &self,
        credentials: &Credentials<'_>,
        now: Instant,
    ) -> Result<Authenticated, AuthFailure> {
        if let Some(refused) = self.basic_off_flight(credentials) {
            return Err(refused);
        }
        let verdict = self.authenticate_credential(credentials, now);
        let verdict = self.basic_user_agrees(credentials, verdict, now);
        self.succeeded(credentials, verdict, now)
    }

    /// [`Self::authenticate_at`] before the `Basic` user name check.
    fn authenticate_credential(
        &self,
        credentials: &Credentials<'_>,
        now: Instant,
    ) -> Result<Authenticated, AuthFailure> {
        let ip = credentials.peer.ip();
        if self.throttle.is_blocked(ip, now) {
            return Err(self.fail(credentials, Method::Throttle, AuthFailure::Throttled));
        }
        if self.mtls.is_on() {
            if let Some(leaf) = credentials.peer_leaf {
                return self.authenticate_certificate(credentials, leaf, now);
            }
            if self.mtls.client_certificates == ClientCertificates::Required {
                // The handshake refuses a client without a certificate; a transport that did
                // not pass the leaf through must not fall back to a token.
                return Err(self.fail(credentials, Method::Mtls, AuthFailure::Missing));
            }
        }
        let token = match credentials.bearer {
            Some(token) => Some(token),
            None if credentials.malformed => None,
            None => return Err(self.fail(credentials, Method::None, AuthFailure::Missing)),
        };
        #[cfg(feature = "oidc")]
        if let Some(t) = token
            && self.oidc.is_some()
            && jose::looks_like_jws(t)
        {
            return self.finish_oidc(credentials, t, self.verify_oidc(t, now, false), now);
        }
        self.authenticate_static(credentials, token, now)
    }

    /// A bearer token (or a malformed `Authorization` header, `None`) against the static
    /// tokens.
    fn authenticate_static(
        &self,
        credentials: &Credentials<'_>,
        token: Option<&str>,
        now: Instant,
    ) -> Result<Authenticated, AuthFailure> {
        // A token longer than any credential this server issues is refused unhashed.
        let token = token.filter(|t| t.len() <= MAX_TOKEN_BYTES);
        match token.and_then(|t| self.tokens.lookup_at(t, std::time::SystemTime::now())) {
            // The right token past its date: not a guess, so the throttle does not count it.
            Some((_, _, true)) => Err(self.fail(credentials, Method::Token, AuthFailure::Expired)),
            Some((principal, role, false)) => {
                self.not_revoked(credentials, Method::Token, timeless(&principal.name))?;
                Ok(Authenticated::new(
                    principal.clone(),
                    Some(role),
                    Method::Token,
                ))
            }
            None => {
                self.record_failure(credentials, now);
                Err(self.fail(credentials, Method::Token, AuthFailure::Invalid))
            }
        }
    }

    /// A `Basic` credential anywhere but the Flight SQL surface: refused as malformed (a transport
    /// that decoded it there is wrong; P3-T101 note §3.1).
    fn basic_off_flight(&self, credentials: &Credentials<'_>) -> Option<AuthFailure> {
        (credentials.basic_user.is_some() && credentials.surface != Surface::FlightSql)
            .then(|| self.fail(credentials, Method::Basic, AuthFailure::Invalid))
    }

    /// With a `Basic` credential, the authenticated principal must have its user name (P3-T101
    /// note §3.1): a mismatch is a failed credential, counted toward the throttle; a match
    /// authenticated by `basic` (by `mtls` when a client certificate named the principal).
    fn basic_user_agrees(
        &self,
        credentials: &Credentials<'_>,
        verdict: Result<Authenticated, AuthFailure>,
        now: Instant,
    ) -> Result<Authenticated, AuthFailure> {
        let Some(user) = credentials.basic_user else {
            return verdict;
        };
        match verdict {
            Ok(mut caller) if caller.principal.name == user => {
                // A client certificate named the principal: it stays an `mtls` caller (its
                // session key does not change with the header it sends).
                if caller.method != Method::Mtls {
                    caller.method = Method::Basic;
                }
                Ok(caller)
            }
            Ok(_) => {
                self.record_failure(credentials, now);
                Err(self.fail(credentials, Method::Basic, AuthFailure::Invalid))
            }
            Err(failure) => Err(failure),
        }
    }

    /// Counts a failure toward the peer's throttle, logging when it starts a block.
    fn record_failure(&self, credentials: &Credentials<'_>, now: Instant) {
        let ip = credentials.peer.ip();
        if self.throttle.record_failure(ip, now) {
            tracing::warn!(
                target: "krishiv::auth",
                peer = %ip,
                "authentication failures from this address are throttled"
            );
        }
    }

    /// A client with a verified certificate: the configured rule names the principal. A bearer
    /// token sent as well must name the same principal (a confused gateway is refused). An OIDC
    /// token that cannot be checked now, or has expired, fails as such (retryable, or "expired"),
    /// not as a mismatch.
    fn authenticate_certificate(
        &self,
        credentials: &Credentials<'_>,
        leaf: &[u8],
        now: Instant,
    ) -> Result<Authenticated, AuthFailure> {
        let (named, program) = match self.mtls.program.classify(leaf) {
            ProgramClass::Unset => (self.mtls.principal_of(leaf), None),
            ProgramClass::Trusted(uri) => (Some((uri, PrincipalKind::Service)), None),
            ProgramClass::Confirmed(program) => (
                Some((program.name.clone(), PrincipalKind::Service)),
                Some(program),
            ),
            ProgramClass::Refused => (None, None),
        };
        let Some((name, kind)) = named else {
            self.record_failure(credentials, now);
            return Err(self.fail(credentials, Method::Mtls, AuthFailure::Invalid));
        };
        match self.bearer_agrees(credentials, &name, now) {
            Ok(Some(Agreed { acting_app })) => {
                self.not_revoked(credentials, Method::Mtls, timeless(&name))?;
                Ok(match program {
                    // The platform names this session's role, so the program itself has none.
                    Some(program) => {
                        let mut principal = Principal::new(name, kind);
                        principal.acting_app = acting_app;
                        Authenticated::new(principal, None, Method::Mtls).with_program(program)
                    }
                    None => {
                        let role = self.roles.role_of(&name);
                        let mut principal = Principal::new(name, kind);
                        principal.acting_app = acting_app;
                        Authenticated::new(principal, role, Method::Mtls)
                    }
                })
            }
            Ok(None) => {
                self.record_failure(credentials, now);
                Err(self.fail(credentials, Method::Mtls, AuthFailure::Invalid))
            }
            Err(failure) => Err(self.fail(credentials, Method::Oidc, failure)),
        }
    }

    /// Whether the bearer token sent next to a certificate names `name` (no token agrees):
    /// `None` when it does not. An OIDC token is checked with the cached keys only; one that
    /// cannot be checked now, has expired or is for another surface is that failure.
    fn bearer_agrees(
        &self,
        credentials: &Credentials<'_>,
        name: &str,
        #[cfg_attr(not(feature = "oidc"), expect(unused_variables, reason = "OIDC only"))]
        now: Instant,
    ) -> Result<Option<Agreed>, AuthFailure> {
        let agreed = |yes: bool| yes.then(Agreed::default);
        match (credentials.bearer, credentials.malformed) {
            (None, false) => Ok(agreed(true)),
            #[cfg(feature = "oidc")]
            (Some(t), _) if self.oidc.is_some() && jose::looks_like_jws(t) => {
                match self.verify_oidc(t, now, false) {
                    Ok(Some(id)) if id.act.is_some() || id.principal != name => Ok(None),
                    Ok(Some(id)) if self.is_revoked(credentials, Method::Oidc, presented(&id)) => {
                        Err(AuthFailure::Invalid)
                    }
                    Ok(Some(id)) if !self.scope_admits(credentials, t, &id, now) => {
                        Err(AuthFailure::Invalid)
                    }
                    Ok(Some(id)) => Ok(Some(Agreed {
                        acting_app: id.acting_app,
                    })),
                    Ok(None) => Err(AuthFailure::Unavailable),
                    Err(AuthFailure::Invalid) => Ok(None),
                    Err(f) => Err(f),
                }
            }
            (Some(t), _) if t.len() <= MAX_TOKEN_BYTES => Ok(agreed(
                self.tokens
                    .lookup_at(t, std::time::SystemTime::now())
                    .is_some_and(|(p, _, expired)| !expired && p.name == name),
            )),
            _ => Ok(None),
        }
    }

    /// Whether the revocation list refuses the verified credential `shown`; a refusal writes its audit record.
    fn is_revoked(
        &self,
        credentials: &Credentials<'_>,
        method: Method,
        shown: Presented<'_>,
    ) -> bool {
        let refused = self.revocations.refuses(shown, unix_now());
        if refused {
            let (listener, peer) = (credentials.surface.as_str(), credentials.peer);
            tracing::info!(
                target: "krishiv::audit",
                listener,
                caller = %shown.principal,
                method = method.as_str(),
                decision = "denied",
                reason_code = "revoked",
                jti = shown.token_id,
                remote_addr = %peer,
                "revoked credential"
            );
        }
        refused
    }

    /// Fails with [`AuthFailure::Invalid`] when [`Self::is_revoked`]. The credential is genuine, so its holder is
    /// not guessing and the peer's throttle does not count it: other clients behind the same address go on.
    fn not_revoked(
        &self,
        credentials: &Credentials<'_>,
        method: Method,
        shown: Presented<'_>,
    ) -> Result<(), AuthFailure> {
        if self.is_revoked(credentials, method, shown) {
            return Err(self.fail(credentials, method, AuthFailure::Invalid));
        }
        Ok(())
    }

    /// `decision`, or a denial when the end user it allows, or the signed assertion `assertion_id`, is revoked.
    ///
    /// The end user's entry refuses whatever the assertion's `iat` is: the caller, not the end user's own sign-in,
    /// vouches for it, so only the end of the entry or a lift lets it act again. The caller needs no check here: it
    /// signed in on this same request, where its own entry refuses it.
    fn unless_revoked(&self, decision: Decision, assertion_id: Option<&str>) -> Decision {
        let revoked = match &decision {
            Decision::Denied(_) => false,
            Decision::Allowed(end_user) => self.revocations.refuses(
                Presented {
                    token_id: assertion_id,
                    ..timeless(&end_user.principal.name)
                },
                unix_now(),
            ),
            Decision::Itself => assertion_id.is_some_and(|id| self.revocations.refuses_token(id)),
        };
        if revoked {
            Decision::Denied(Denial::Revoked)
        } else {
            decision
        }
    }

    /// The denial counters of this server's callers, shared with whatever counts into them
    /// (`krishiv_auth_denied_total`, ADR 0046 §8).
    #[must_use]
    pub fn denials(&self) -> std::sync::Arc<super::DeniedCounts> {
        std::sync::Arc::clone(&self.denied)
    }

    /// `krishiv_auth_failed_total{surface, method}` and `krishiv_auth_denied_total{surface,
    /// privilege}` (ADR 0046 §8), every series including the zeros, for the server's `/metrics`
    /// (merged into the engine's snapshot).
    #[must_use]
    pub fn metrics(&self) -> krishiv_exec::MetricsSnapshot {
        let mut out = krishiv_exec::MetricsSnapshot::default();
        for f in self.failure_counts() {
            out.counters.push(krishiv_exec::CounterSample {
                name: "krishiv.auth.failed",
                unit: "{request}",
                labels: vec![
                    ("surface".to_owned(), f.surface.as_str().to_owned()),
                    ("method".to_owned(), f.method.as_str().to_owned()),
                ],
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "a counter past 2^53 loses only its low bits"
                )]
                value: f.count as f64,
            });
        }
        for d in self.denied.counts() {
            out.counters.push(krishiv_exec::CounterSample {
                name: "krishiv.auth.denied",
                unit: "{request}",
                labels: vec![
                    ("surface".to_owned(), d.surface.as_str().to_owned()),
                    ("privilege".to_owned(), d.privilege.to_string()),
                ],
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "a counter past 2^53 loses only its low bits"
                )]
                value: d.count as f64,
            });
        }
        out
    }

    /// The failure counters, every `(surface, method)` pair in order.
    #[must_use]
    pub fn failure_counts(&self) -> Vec<FailureCount> {
        let mut out = Vec::with_capacity(self.failures.len());
        for surface in Surface::ALL {
            for method in Method::ALL {
                out.push(FailureCount {
                    surface,
                    method,
                    count: self.failures[index(surface, method)].load(Ordering::Relaxed),
                });
            }
        }
        out
    }

    /// `caller` (authenticated by this server, on `surface` from `peer`) asking to act as
    /// `act_as` (design P3-T061 §4.2): the end user's result, or the caller itself when
    /// `act_as` names only the caller. `tag` is the platform tag the request asked for
    /// (`x-krishiv-platform-tag`): it is part of the decision, and on the result when allowed.
    ///
    /// Every decision on someone else is one `krishiv::audit` record (caller, end user, a
    /// digest of the groups, tenant, decision, reason, the token's `jti`, peer; never a
    /// credential) and one count.
    ///
    /// # Errors
    /// `KRISHIV_AUTH_IMPERSONATION_DENIED` (42501) for every refusal; the reason is in the
    /// audit record only.
    pub fn impersonate(
        &self,
        caller: &Authenticated,
        surface: Surface,
        peer: std::net::SocketAddr,
        act_as: &ActAs,
        tag: &PlatformTagRequest,
    ) -> Result<Authenticated, KrishivError> {
        let decision = impersonation::decide(
            &self.principals,
            &self.impersonation,
            caller,
            Channel::Plain(peer),
            act_as,
            std::time::SystemTime::now(),
        );
        let decision = self.unless_revoked(decision, None);
        let asked = Asked {
            act_as: Some(act_as),
            assertion_id: None,
            tag_key: tag.audit_key(),
        };
        let decision = self.with_tag(caller, decision, tag);
        self.audit(caller, surface, peer, &asked, decision)
    }

    /// `decision` with the platform tag `tag` applied (ADR 0075 part C): a tag needs a request
    /// that acts for someone else and its key in the caller's `platformTags`. Part of the one
    /// decision, so a refused tag is one audit record and no end user.
    fn with_tag(
        &self,
        caller: &Authenticated,
        decision: Decision,
        tag: &PlatformTagRequest,
    ) -> Decision {
        let tags = match (tag, &decision) {
            (PlatformTagRequest::None, _) | (_, Decision::Denied(_)) => return decision,
            (_, Decision::Itself) => return Decision::Denied(Denial::NoImpersonation),
            (PlatformTagRequest::Malformed, Decision::Allowed(_)) => {
                return Decision::Denied(Denial::Malformed);
            }
            (PlatformTagRequest::Tag(tags), Decision::Allowed(_)) => tags,
        };
        let listed = self
            .principals
            .get(&caller.principal.name)
            .is_some_and(|rights| {
                tags.iter()
                    .all(|(key, _)| rights.platform_tags.iter().any(|k| k == key))
            });
        match decision {
            Decision::Allowed(end_user) if listed => {
                Decision::Allowed(end_user.with_platform_tags(tags.clone()))
            }
            _ => Decision::Denied(Denial::TagNotAllowed),
        }
    }

    /// Whether `caller` may call `CheckStatement` (ADR 0077): it acts for no one, is a service
    /// principal that holds `check-statement`, and its entry has not expired.
    ///
    /// # Errors
    /// The [`Denial`]; an audit record's reason, never the caller's answer.
    pub fn may_check_statement(&self, caller: &Authenticated) -> Result<(), Denial> {
        impersonation::holds(
            &self.principals,
            caller,
            super::principals::PrincipalPrivilege::CheckStatement,
            std::time::SystemTime::now(),
        )
    }

    /// `caller` (authenticated by this server, on `surface` from `peer`) presenting the signed
    /// act-as assertion `assertion` (`x-krishiv-act-as-token`, design P3-T061 §4.1, unit I3):
    /// the [`ActAs`] it names and the end user's result.
    ///
    /// The assertion must verify against `krishiv.auth.impersonation.assertion.*` (signature,
    /// `iss`, `aud`, dates, lifetime), carry `act.sub` equal to the caller's name and no `act`
    /// inside `act`; then the rules of [`ServerAuth::impersonate`] apply as for a trusted
    /// channel, from any peer. A key not cached yet waits for one JWK set fetch. The returned
    /// [`ActAs`] is what the transport pins for the session (rule 5): a later call may bring a
    /// fresh assertion, which must name the same end user, groups and tenant. `beside` is the
    /// plain act-as metadata the transport received with the assertion: a part that disagrees
    /// with it is refused (`MetadataMismatch`), audited once with the assertion's `jti`. `tag`
    /// is the platform tag of the request's header; the assertion's claim `space_id` wins, and a
    /// header that disagrees with it is refused the same way.
    ///
    /// # Errors
    /// `KRISHIV_AUTH_IMPERSONATION_DENIED` (42501) for every refusal, `signedAssertion` off
    /// included; the reason is in the audit record only.
    pub async fn impersonate_signed(
        &self,
        caller: &Authenticated,
        surface: Surface,
        peer: std::net::SocketAddr,
        assertion: &str,
        beside: &ActAsHint,
        tag: &PlatformTagRequest,
    ) -> Result<(ActAs, Authenticated), KrishivError> {
        // The caller's own standing first (review m3): a caller that may not impersonate never
        // makes the server verify an assertion or fetch its keys.
        let checked = match impersonation::may_impersonate(
            &self.principals,
            caller,
            std::time::SystemTime::now(),
        ) {
            Ok(()) => self.verify_assertion(caller, assertion).await,
            Err(denial) => Err(denial),
        };
        let Assertion {
            act_as,
            id: assertion_id,
            subject,
            tag: claimed,
        } = match checked {
            Ok(found) => found,
            Err(denial) => {
                return Err(self.refuse(caller, surface, peer, denial, tag));
            }
        };
        // One decision, one audit record (review M3): a disagreeing hint is that decision.
        let mismatch = claimed.is_some() && tag.is_some() && claimed != *tag;
        let tag = if claimed.is_some() { &claimed } else { tag };
        let decision = if mismatch || beside.disagrees_with(&act_as, &caller.principal) {
            Decision::Denied(Denial::MetadataMismatch)
        } else {
            impersonation::decide(
                &self.principals,
                &self.impersonation,
                caller,
                Channel::Signed,
                &act_as,
                std::time::SystemTime::now(),
            )
        };
        let decision = self.unless_revoked(decision, assertion_id.as_deref());
        let asked = Asked {
            act_as: Some(&act_as),
            assertion_id: assertion_id.as_deref(),
            tag_key: tag.audit_key(),
        };
        let decision = self.with_tag(caller, decision, tag);
        let end_user = self.audit(caller, surface, peer, &asked, decision)?;
        // The assertion is the end user's subject token for delegated catalogs (P3-T067 §3.3),
        // marked as an assertion so it is never forwarded. Kept only for someone else: acting
        // as oneself leaves the caller's own credential.
        let end_user = if end_user.principal.delegated_by.is_some() {
            end_user.with_credential(subject)
        } else {
            end_user
        };
        Ok((act_as, end_user))
    }

    /// Audits and counts a refusal the transport makes itself (act-as metadata it cannot read,
    /// or plain metadata that disagrees with the assertion beside it): one `krishiv::audit`
    /// record and one denied count, as [`ServerAuth::impersonate`]'s refusals.
    #[must_use]
    pub fn refuse_impersonation(
        &self,
        caller: &Authenticated,
        surface: Surface,
        peer: std::net::SocketAddr,
        denial: Denial,
        tag: &PlatformTagRequest,
    ) -> KrishivError {
        self.refuse(caller, surface, peer, denial, tag)
    }

    /// Audits and counts a refusal that came before any [`ActAs`] was known; the error.
    fn refuse(
        &self,
        caller: &Authenticated,
        surface: Surface,
        peer: std::net::SocketAddr,
        denial: Denial,
        tag: &PlatformTagRequest,
    ) -> KrishivError {
        let asked = Asked {
            tag_key: tag.audit_key(),
            ..Asked::default()
        };
        match self.audit(caller, surface, peer, &asked, Decision::Denied(denial)) {
            Err(e) => e,
            Ok(_) => denial.error(),
        }
    }

    /// What a signed assertion says for `caller`.
    #[cfg(feature = "oidc")]
    async fn verify_assertion(
        &self,
        caller: &Authenticated,
        assertion: &str,
    ) -> Result<Assertion, Denial> {
        let Some(verifier) = &self.assertions else {
            return Err(Denial::AssertionOff);
        };
        let verdict = match verifier.verify(assertion, Instant::now(), unix_now(), true) {
            // No cached key fits: wait for one fetch, then decide on what it brought.
            Verified::Refresh => {
                drop(verifier.refresh().await);
                verifier.verify(assertion, Instant::now(), unix_now(), false)
            }
            v => v,
        };
        let identity = match verdict {
            Verified::Ok(identity) => identity,
            Verified::Failed(AuthFailure::Unavailable) | Verified::Refresh => {
                return Err(Denial::AssertionUnavailable);
            }
            Verified::Failed(_) => return Err(Denial::BadAssertion),
        };
        let Some(actor) = identity.act else {
            return Err(Denial::BadAssertion);
        };
        if actor.chained {
            return Err(Denial::Chained);
        }
        if actor.subject.as_deref() != Some(caller.principal.name.as_str()) {
            return Err(Denial::ActorMismatch);
        }
        // A signed claim that is no tag is a bad assertion, not a missing tag.
        let tag = PlatformTagRequest::from_claim(identity.space_id.as_ref());
        if tag == PlatformTagRequest::Malformed {
            return Err(Denial::BadAssertion);
        }
        let subject = super::InboundCredential::from_exp(
            super::CredentialKind::SignedAssertion,
            assertion,
            identity.claims,
            identity.exp,
        );
        Ok(Assertion {
            act_as: ActAs::new(identity.principal)
                .with_groups(identity.groups)
                .with_acting_app(identity.acting_app),
            id: identity.token_id,
            subject: Some(subject),
            tag,
        })
    }

    /// Without the `oidc` feature no assertion can be verified.
    #[cfg(not(feature = "oidc"))]
    #[expect(
        clippy::unused_async,
        reason = "the same signature as with the `oidc` feature"
    )]
    async fn verify_assertion(
        &self,
        _caller: &Authenticated,
        _assertion: &str,
    ) -> Result<Assertion, Denial> {
        Err(Denial::AssertionOff)
    }

    /// Writes the audit record of `decision` and counts it; the end user, the caller itself
    /// ([`Decision::Itself`], neither recorded nor counted) or the refusal.
    fn audit(
        &self,
        caller: &Authenticated,
        surface: Surface,
        peer: std::net::SocketAddr,
        asked: &Asked<'_>,
        decision: Decision,
    ) -> Result<Authenticated, KrishivError> {
        let act_as = asked.act_as;
        let (outcome, reason) = match &decision {
            Decision::Itself => return Ok(caller.clone()),
            Decision::Allowed(_) => ("allowed", None),
            Decision::Denied(d) => ("denied", Some(d.as_str())),
        };
        // Named only when the end user may hold more than the caller itself.
        let role_cap = match (&decision, caller.role) {
            (Decision::Allowed(_), Some(own)) => self
                .principals
                .get(&caller.principal.name)
                .and_then(|rights| rights.role_cap_above(own)),
            _ => None,
        };
        self.impersonations[usize::from(reason.is_some())].fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            target: "krishiv::audit",
            listener = surface.as_str(),
            caller = %caller.principal.name,
            // Caller-supplied names are written only once they are known to be well formed
            // (review m2): no control characters, bounded length.
            end_user = act_as
                .filter(|a| a.is_well_formed())
                .map(|a| tracing::field::display(&a.user)),
            malformed = act_as.is_some_and(|a| !a.is_well_formed()),
            groups_hash = act_as.map(|a| impersonation::groups_hash(&a.groups)),
            // The app of the end user's token, or the caller's own when that is the refusal.
            acting_app = act_as
                .filter(|a| a.is_well_formed())
                .and_then(|a| a.acting_app.as_deref())
                .or(caller.principal.acting_app.as_deref()),
            tenant = caller.principal.tenant.as_deref(),
            decision = outcome,
            reason_code = reason,
            impersonation_role = role_cap.map(tracing::field::display),
            jti = caller.token_id.as_deref(),
            assertion_jti = asked.assertion_id,
            // The key only, never the tag's value.
            platform_tag_key = asked.tag_key,
            remote_addr = %peer,
            "impersonation"
        );
        // An allowed decision repeats on every request of a gateway acting for its user: one event a
        // minute per surface, service and end user, as `auth_succeeded`. Every denied one is sent.
        let send = match &decision {
            Decision::Allowed(end_user) => self.repeat_due(
                RepeatKey::ActAs(
                    surface,
                    caller.principal.name.clone(),
                    end_user.principal.name.clone(),
                ),
                Instant::now(),
            ),
            _ => true,
        };
        // A malformed name is never carried (as the record above).
        if send {
            self.audit_event(|| crate::events::AuditEventKind::Impersonation {
                service: caller.principal.name.clone(),
                principal: act_as
                    .filter(|a| a.is_well_formed())
                    .map(|a| a.user.clone())
                    .unwrap_or_default(),
                decision: outcome.to_owned(),
            });
        }
        match decision {
            Decision::Allowed(end_user) => Ok(end_user),
            Decision::Denied(d) => Err(d.error()),
            Decision::Itself => Ok(caller.clone()),
        }
    }

    /// The impersonation counters so far.
    #[must_use]
    pub fn impersonation_counts(&self) -> ImpersonationCount {
        ImpersonationCount {
            allowed: self.impersonations[0].load(Ordering::Relaxed),
            denied: self.impersonations[1].load(Ordering::Relaxed),
        }
    }

    /// Logs and counts `failure`, and returns it. A `Basic` credential's failures are counted
    /// under `basic` (a throttled peer's under `throttle`).
    fn fail(&self, c: &Credentials<'_>, method: Method, failure: AuthFailure) -> AuthFailure {
        let method = if c.basic_user.is_some() && method != Method::Throttle {
            Method::Basic
        } else {
            method
        };
        self.failures[index(c.surface, method)].fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            target: "krishiv::auth",
            surface = c.surface.as_str(),
            method = method.as_str(),
            peer = %c.peer,
            failure = failure.as_str(),
            "authentication failed"
        );
        self.audit_event(|| crate::events::AuditEventKind::AuthFailed {
            surface: c.surface.as_str().to_owned(),
            method: method.as_str().to_owned(),
            reason: failure.as_str().to_owned(),
        });
        failure
    }
}

impl Authenticator for ServerAuth {
    fn authenticate<'a>(
        &'a self,
        credentials: &'a Credentials<'a>,
    ) -> BoxFuture<'a, Result<Authenticated, AuthFailure>> {
        Box::pin(async move {
            #[cfg(feature = "oidc")]
            if let Some(refused) = self.basic_off_flight(credentials) {
                return Err(refused);
            }
            #[cfg(feature = "oidc")]
            if let Some(oidc) = &self.oidc
                && let Some(token) = self.waiting_oidc_token(credentials)
            {
                let now = Instant::now();
                if self.throttle.is_blocked(credentials.peer.ip(), now) {
                    return Err(self.fail(credentials, Method::Throttle, AuthFailure::Throttled));
                }
                let verdict = match self.verify_oidc(token, now, true) {
                    // No cached key fits: wait for one fetch, then decide on what it brought.
                    Ok(None) => {
                        drop(oidc.refresh().await);
                        self.verify_oidc(token, Instant::now(), false)
                    }
                    v => v,
                };
                let now = Instant::now();
                let verdict = self.finish_oidc(credentials, token, verdict, now);
                let verdict = self.basic_user_agrees(credentials, verdict, now);
                return self.succeeded(credentials, verdict, now);
            }
            self.authenticate_at(credentials, Instant::now())
        })
    }
}

#[cfg(feature = "oidc")]
impl ServerAuth {
    /// The OIDC verdict on `token`: `Ok(Some(identity))`, a failure, or `Ok(None)` when the
    /// caller may wait for a key fetch and should.
    fn verify_oidc(
        &self,
        token: &str,
        now: Instant,
        may_refresh: bool,
    ) -> Result<Option<Identity>, AuthFailure> {
        let Some(oidc) = &self.oidc else {
            return Err(AuthFailure::Invalid);
        };
        match oidc.verify(token, now, unix_now(), may_refresh) {
            Verified::Ok(identity) => Ok(Some(identity)),
            Verified::Failed(f) => Err(f),
            Verified::Refresh => Ok(None),
        }
    }

    /// Turns an OIDC verdict into the result: the role from the groups, the failure logged,
    /// counted and (unless the provider is unreachable) throttled.
    fn finish_oidc(
        &self,
        credentials: &Credentials<'_>,
        token: &str,
        verdict: Result<Option<Identity>, AuthFailure>,
        now: Instant,
    ) -> Result<Authenticated, AuthFailure> {
        match verdict {
            // A delegated token (RFC 8693 `act`) is refused as a login (review M4): acting for
            // someone goes through `impersonate_signed`, with its privilege, allowlist and audit.
            Ok(Some(identity)) if identity.act.is_some() => {
                tracing::debug!(target: "krishiv::auth", reason = "delegated token", "OIDC token refused");
                self.record_failure(credentials, now);
                Err(self.fail(credentials, Method::Oidc, AuthFailure::Invalid))
            }
            // The provider signed it, for another surface: not a guess, so it does not count
            // toward the peer's throttle (an app's front serves many people from one address).
            Ok(Some(identity)) if !self.scope_admits(credentials, token, &identity, now) => {
                Err(self.fail(credentials, Method::Oidc, AuthFailure::Invalid))
            }
            Ok(Some(identity)) => {
                self.not_revoked(credentials, Method::Oidc, presented(&identity))?;
                Ok(self.oidc_principal(identity, token))
            }
            // Only `authenticate` asks to wait; reaching here without waiting is a refusal.
            Ok(None) => Err(self.fail(credentials, Method::Oidc, AuthFailure::Unavailable)),
            Err(failure) => {
                // Only a token that is wrong counts toward the peer's throttle: an expired one
                // was signed by the provider (a client retrying it is not guessing), and an
                // unreachable provider is not the client's fault.
                if failure == AuthFailure::Invalid {
                    self.record_failure(credentials, now);
                }
                Err(self.fail(credentials, Method::Oidc, failure))
            }
        }
    }

    /// Whether `identity`'s token may be used on the surface of `credentials`.
    fn scope_admits(
        &self,
        credentials: &Credentials<'_>,
        token: &str,
        identity: &Identity,
        now: Instant,
    ) -> bool {
        self.scope.admits(
            credentials,
            token,
            &identity.principal,
            identity.token_id.as_deref(),
            identity.claims.scope.as_deref(),
            now,
        )
    }

    /// An OIDC principal: a user, with its groups; the role is the highest any role-claim value
    /// has in `krishiv.auth.oidc.roles.*` (the lists are disjoint, so this is "the first list,
    /// in order admin, operator, viewer, holding any of the values").
    fn oidc_principal(&self, identity: Identity, token: &str) -> Authenticated {
        let role = identity
            .groups
            .iter()
            .filter_map(|g| self.oidc_roles.role_of(g))
            .max();
        let mut principal = Principal::new(
            identity.principal,
            krishiv_common::principal::PrincipalKind::User,
        );
        principal.groups = identity.groups;
        principal.acting_app = identity.acting_app;
        // The token itself is kept for delegated catalogs (P3-T067 §3.3), secret-typed.
        let credential = super::InboundCredential::from_exp(
            super::CredentialKind::Oidc,
            token,
            identity.claims,
            identity.exp,
        );
        Authenticated::new(principal, role, Method::Oidc)
            .with_token_id(identity.token_id)
            .with_credential(Some(credential))
    }

    /// The bearer token of a request that goes to OIDC without a client certificate: the one
    /// path that may wait for a key fetch.
    fn waiting_oidc_token<'c>(&self, credentials: &Credentials<'c>) -> Option<&'c str> {
        let certificate_path = self.mtls.is_on()
            && (credentials.peer_leaf.is_some()
                || self.mtls.client_certificates == ClientCertificates::Required);
        if certificate_path {
            return None;
        }
        credentials.bearer.filter(|t| jose::looks_like_jws(t))
    }
}

/// What a signed assertion says.
struct Assertion {
    /// Whom the caller acts for.
    act_as: ActAs,
    /// Its `jti`.
    id: Option<String>,
    /// The end user's subject token for delegated catalogs.
    subject: Option<super::InboundCredential>,
    /// Its claim `space_id`; never malformed.
    tag: PlatformTagRequest,
}

/// What a request asked for, as far as its audit record names it.
#[derive(Default)]
struct Asked<'a> {
    act_as: Option<&'a ActAs>,
    assertion_id: Option<&'a str>,
    tag_key: Option<&'static str>,
}

/// The decisions without a platform tag, as most tests ask them.
#[cfg(test)]
impl ServerAuth {
    pub(super) fn impersonate_untagged(
        &self,
        caller: &Authenticated,
        surface: Surface,
        peer: std::net::SocketAddr,
        act_as: &ActAs,
    ) -> Result<Authenticated, KrishivError> {
        self.impersonate(caller, surface, peer, act_as, &PlatformTagRequest::None)
    }

    pub(super) async fn impersonate_signed_untagged(
        &self,
        caller: &Authenticated,
        surface: Surface,
        peer: std::net::SocketAddr,
        assertion: &str,
        beside: &ActAsHint,
    ) -> Result<(ActAs, Authenticated), KrishivError> {
        let none = PlatformTagRequest::None;
        self.impersonate_signed(caller, surface, peer, assertion, beside, &none)
            .await
    }
}

/// The counter slot of `(surface, method)`.
fn index(surface: Surface, method: Method) -> usize {
    let s = Surface::ALL.iter().position(|x| *x == surface).unwrap_or(0);
    let m = Method::ALL.iter().position(|x| *x == method).unwrap_or(0);
    s * Method::ALL.len() + m
}

/// An empty revocation list that keeps an entry for as long as any token this server accepts can be valid: the longest
/// lifetime and clock skew of the OIDC tokens, the signed assertions and the MCP endpoint's tokens.
fn revocation_list_of(config: &AuthConfig) -> Revocations {
    let (oidc, assertion) = (&config.oidc, &config.impersonation.assertion);
    let skew = oidc.clock_skew.max(assertion.clock_skew);
    let lifetime = oidc.max_lifetime.max(assertion.max_lifetime);
    // Part of a second counts as a whole one: an entry may stay longer, never shorter.
    let whole = |d: std::time::Duration| d.as_secs() + u64::from(d.subsec_nanos() > 0);
    let lifetime = whole(lifetime);
    #[cfg(feature = "oidc")]
    let lifetime = lifetime.max(super::mcp::MAX_LIFETIME_SECS);
    Revocations::new(whole(skew), lifetime)
}

/// A credential of `principal` that carries no issue time and no id.
pub(super) fn timeless(principal: &str) -> Presented<'_> {
    Presented {
        principal,
        token_id: None,
        issued_at: None,
    }
}

/// The verified OIDC token `identity`.
#[cfg(feature = "oidc")]
fn presented(identity: &Identity) -> Presented<'_> {
    Presented {
        principal: &identity.principal,
        token_id: identity.token_id.as_deref(),
        issued_at: identity.iat,
    }
}
