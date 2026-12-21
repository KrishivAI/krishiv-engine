// SPDX-License-Identifier: Apache-2.0
//! The platform's session-open check (MCP-E3 decision (a), SES-E1a; design
//! `design/0.3.3-MCP-E3-certificate-session-open.md` r-next §2-§3).
//!
//! A compute the platform runs asks `platformd` (`POST /internal/compute/v1/access:check`)
//! before it opens any new session, on Spark Connect, Flight SQL and the statement API alike.
//! [`SessionOpenCheck`] is the call itself (the HTTP client lives in `krishiv-server` and is
//! injected by `krishiv server`); [`SessionOpenGate`] holds the rules around it:
//!
//! - **Token case** (every session until PR 2 adds program certificates): an allowed answer is
//!   kept [`CACHE_TTL`] per `(subject name, tenant)` in a bounded cache ([`CACHE_CAPACITY`]
//!   entries, the soonest to expire evicted first); a denial is never kept. While `platformd` is
//!   away, a cached subject opens and an uncached one is refused.
//! - An allowed answer naming a principal other than the caller is a denial (the token's
//!   principal stands; the platform does not rename it).
//! - A denial is `KRISHIV_COMPUTE_RUN_REQUIRED` (42501); `platformd` away (any status but 200, a
//!   body that does not parse, a timeout) is `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` (08004).
//!   Neither says which check failed: the reason goes to the `krishiv::audit` record only.
//!
//! The gate holds no lock across the call.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{
    KrishivComputeAccessCheckUnavailable, KrishivComputeRunRequired, KrishivError,
};
use krishiv_session::auth::Authenticated;
use tokio::time::Instant;

/// How long an allowed token-case answer is kept.
pub const CACHE_TTL: Duration = Duration::from_secs(30);

/// The most subjects whose allowed answer is kept at once.
pub const CACHE_CAPACITY: usize = 10_000;

/// The only verb a session open asks for.
pub const VERB_RUN: &str = "RUN";

/// Which credential a check is for (the request's `kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckKind {
    /// A platform token, or any credential that is not a program certificate.
    Token,
    /// A program certificate (MCP-E3 PR 2; nothing sends it yet).
    Program,
}

impl CheckKind {
    /// The wire value: `token` or `program`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Token => "token",
            Self::Program => "program",
        }
    }
}

/// Whom a check asks about.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CheckSubject {
    /// The principal's name.
    pub name: String,
    /// Its tenant, if any.
    pub tenant: Option<String>,
}

/// A program certificate's identity (sent with [`CheckKind::Program`] only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgramIdentity {
    /// The program name from the certificate's URI SAN.
    pub name: String,
    /// The leaf certificate's SHA-256, lowercase hex.
    pub sha256: String,
}

/// One session-open check (r-next §2 request).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AccessCheckRequest {
    /// The credential's case.
    pub kind: CheckKind,
    /// This compute (`krishiv.compute.id`).
    pub compute_id: String,
    /// Always [`VERB_RUN`].
    pub verb: &'static str,
    /// The session being opened.
    pub session_id: String,
    /// Whom it is for.
    pub subject: CheckSubject,
    /// Program case: the actor the role named.
    pub actor: Option<String>,
    /// Program case: the token id the role named.
    pub jti: Option<String>,
    /// Program case: the certificate's identity.
    pub program: Option<ProgramIdentity>,
}

impl AccessCheckRequest {
    /// A token-case request.
    #[must_use]
    pub fn token(compute_id: &str, session_id: &str, subject: CheckSubject) -> Self {
        Self {
            kind: CheckKind::Token,
            compute_id: compute_id.to_owned(),
            verb: VERB_RUN,
            session_id: session_id.to_owned(),
            subject,
            actor: None,
            jti: None,
            program: None,
        }
    }
}

/// The principal an allowed answer names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnsweredPrincipal {
    /// Its name.
    pub name: String,
    /// Its tenant.
    pub tenant: Option<String>,
    /// Its groups.
    pub groups: Vec<String>,
    /// Its role on this compute.
    pub role: String,
}

/// The grant an allowed answer carries (kept for SES-E1b; not acted on yet).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    /// The grant's id.
    pub id: String,
    /// When it ends, as the platform wrote it.
    pub expires: String,
}

/// Why the platform said no. The engine logs it and tells the caller none of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DenyReason {
    /// The subject does not hold `RUN` on this compute.
    NoRun,
    /// The platform does not know the subject.
    UnknownSubject,
    /// The token was revoked or ended.
    TokenNotLive,
    /// The actor differs from the one the token was issued for.
    ActorMismatch,
    /// The program may not run here.
    ProgramNotAllowed,
    /// A refusal without a reason this build knows (fail closed: still a denial, never "away",
    /// so a kept allowed answer does not open over it; review of r-next, P3). Holds what the
    /// platform sent, for the audit record (see [`Self::unrecognized`]); `None`: nothing.
    Unrecognized(Option<String>),
}

/// The most characters of an unknown reason that are kept for the log.
const MAX_REASON_CHARS: usize = 64;

impl DenyReason {
    /// The reason for a wire value, `None` for an unknown one.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "no_run" => Self::NoRun,
            "unknown_subject" => Self::UnknownSubject,
            "token_not_live" => Self::TokenNotLive,
            "actor_mismatch" => Self::ActorMismatch,
            "program_not_allowed" => Self::ProgramNotAllowed,
            _ => return None,
        })
    }

    /// [`Self::Unrecognized`] for what the platform sent as its reason, cut to 64 characters.
    #[must_use]
    pub fn unrecognized(sent: Option<&str>) -> Self {
        Self::Unrecognized(sent.map(|s| s.chars().take(MAX_REASON_CHARS).collect()))
    }

    /// The wire value (`unrecognized` for a reason this build does not know).
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NoRun => "no_run",
            Self::UnknownSubject => "unknown_subject",
            Self::TokenNotLive => "token_not_live",
            Self::ActorMismatch => "actor_mismatch",
            Self::ProgramNotAllowed => "program_not_allowed",
            Self::Unrecognized(_) => "unrecognized",
        }
    }
}

/// The platform's answer to one check (r-next §2 answer).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessCheckAnswer {
    /// The session may open.
    Allowed {
        /// The principal, when the platform names one.
        principal: Option<AnsweredPrincipal>,
        /// The actor, when the platform names one.
        actor: Option<String>,
        /// The grant, when the platform issues one.
        grant: Option<Grant>,
    },
    /// The session may not open.
    Denied(DenyReason),
}

/// `platformd` did not answer usably: any status but 200, a body that does not parse, a timeout
/// or a transport failure. `detail` is for the log, never for the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlatformAway {
    /// What went wrong, for the log.
    pub detail: String,
}

impl PlatformAway {
    /// Away for `detail`.
    #[must_use]
    pub fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
        }
    }
}

/// The call to `platformd`: one attempt, its own timeout, no retry (the HTTP client in
/// `krishiv-server`, or a test's stub).
pub trait SessionOpenCheck: Send + Sync + fmt::Debug {
    /// Asks the platform about `request`.
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>>;
}

/// The allowed answers kept, per subject, until they expire.
#[derive(Debug, Default)]
struct AllowedCache {
    until: HashMap<CheckSubject, Instant>,
}

impl AllowedCache {
    fn fresh(&self, subject: &CheckSubject, now: Instant) -> bool {
        self.until.get(subject).is_some_and(|until| now < *until)
    }

    fn insert(&mut self, subject: CheckSubject, now: Instant, capacity: usize) {
        if capacity == 0 {
            return;
        }
        if !self.until.contains_key(&subject) && self.until.len() >= capacity {
            self.until.retain(|_, until| now < *until);
            while self.until.len() >= capacity {
                let Some(soonest) = self
                    .until
                    .iter()
                    .min_by_key(|(_, until)| **until)
                    .map(|(s, _)| s.clone())
                else {
                    break;
                };
                self.until.remove(&soonest);
            }
        }
        self.until.insert(subject, now + CACHE_TTL);
    }
}

/// The rules around [`SessionOpenCheck`]: when a new session may open (module docs).
#[derive(Debug)]
pub struct SessionOpenGate {
    check: Arc<dyn SessionOpenCheck>,
    compute_id: String,
    capacity: usize,
    cache: Mutex<AllowedCache>,
}

impl SessionOpenGate {
    /// A gate that asks `check` for compute `compute_id`.
    #[must_use]
    pub fn new(check: Arc<dyn SessionOpenCheck>, compute_id: impl Into<String>) -> Self {
        Self {
            check,
            compute_id: compute_id.into(),
            capacity: CACHE_CAPACITY,
            cache: Mutex::new(AllowedCache::default()),
        }
    }

    /// Keeps at most `capacity` allowed answers (default [`CACHE_CAPACITY`]; 0 keeps none).
    #[must_use]
    pub fn with_cache_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    /// The compute the gate checks for.
    #[must_use]
    pub fn compute_id(&self) -> &str {
        &self.compute_id
    }

    /// Whether `caller` may open the new session `session_id` (token case).
    ///
    /// # Errors
    /// `KRISHIV_COMPUTE_RUN_REQUIRED` when the platform denies it or names another principal,
    /// `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` when the platform is away and the caller has no
    /// allowed answer kept.
    pub async fn admit(
        &self,
        caller: &Authenticated,
        session_id: &str,
    ) -> Result<(), KrishivError> {
        let subject = CheckSubject {
            name: caller.principal.name.clone(),
            tenant: caller.principal.tenant.clone(),
        };
        if self.lock().fresh(&subject, Instant::now()) {
            return Ok(());
        }
        let request = AccessCheckRequest::token(&self.compute_id, session_id, subject.clone());
        match self.check.check(&request).await {
            Err(away) => {
                tracing::warn!(
                    target: "krishiv::audit",
                    event = "session_open_check",
                    outcome = "unavailable",
                    compute_id = %self.compute_id,
                    principal = %subject.name,
                    tenant = subject.tenant.as_deref().unwrap_or(""),
                    session_id,
                    detail = %away.detail,
                    "platform access check unavailable; session refused"
                );
                Err(self.unavailable())
            }
            Ok(AccessCheckAnswer::Denied(reason)) => {
                let sent = match &reason {
                    DenyReason::Unrecognized(sent) => sent.as_deref(),
                    _ => None,
                };
                self.deny(&subject, session_id, reason.as_str(), sent);
                Err(self.run_required())
            }
            Ok(AccessCheckAnswer::Allowed { principal, .. }) => {
                if let Some(p) = principal
                    && (p.name != subject.name || p.tenant != subject.tenant)
                {
                    self.deny(&subject, session_id, "principal_mismatch", None);
                    return Err(self.run_required());
                }
                let capacity = self.capacity;
                self.lock().insert(subject, Instant::now(), capacity);
                Ok(())
            }
        }
    }

    /// The audit record of a denial. `sent` is the platform's own word when this build does not
    /// know it; it is logged escaped.
    fn deny(&self, subject: &CheckSubject, session_id: &str, reason: &str, sent: Option<&str>) {
        tracing::info!(
            target: "krishiv::audit",
            event = "session_open_check",
            outcome = "denied",
            compute_id = %self.compute_id,
            principal = %subject.name,
            tenant = subject.tenant.as_deref().unwrap_or(""),
            session_id,
            reason,
            platform_reason = sent.map(tracing::field::debug),
            "platform access check denied the session"
        );
    }

    fn run_required(&self) -> KrishivError {
        KrishivComputeRunRequired {
            compute_id: self.compute_id.clone(),
        }
        .into()
    }

    fn unavailable(&self) -> KrishivError {
        KrishivComputeAccessCheckUnavailable {
            compute_id: self.compute_id.clone(),
        }
        .into()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, AllowedCache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
#[path = "session_open_tests.rs"]
mod tests;
