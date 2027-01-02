// SPDX-License-Identifier: Apache-2.0
//! The platform's session-open check (MCP-E3 decision (a), SES-E1a; design
//! `design/0.3.3-MCP-E3-certificate-session-open.md` r-next §2-§3).
//!
//! A compute the platform runs asks `platformd` (`POST /internal/compute/v1/access:check`)
//! before it opens any new session, on Spark Connect, Flight SQL and the statement API alike.
//! [`SessionOpenCheck`] is the call itself (the HTTP client lives in `krishiv-server` and is
//! injected by `krishiv server`); [`SessionOpenGate`] holds the rules around it:
//!
//! - **Token case** (every credential but a confirmed program's certificate): an allowed answer
//!   is kept [`CACHE_TTL`] per [`CheckSubject`] in a bounded cache ([`CACHE_CAPACITY`] entries,
//!   the soonest to expire evicted first); a denial is never kept. While `platformd` is away, a
//!   cached subject opens and an uncached one is refused. Concurrent opens of one subject share
//!   one call. An allowed answer naming a principal other than the caller is a denial (the
//!   token's principal stands; the platform does not rename it).
//! - **Program case** (`krishiv.auth.program.confirmedRoles`): the caller only *names* a person,
//!   an actor and a token; the answer is what makes them a session's identity (tenant, groups,
//!   role). Every open asks, nothing is kept and no call is shared. An answer without a
//!   principal, or with another name, another actor, a role but `user`, more than
//!   [`MAX_ANSWERED_GROUPS`] groups, or a tenant or group that is no usable name is a denial.
//! - At most [`MAX_CHECKS_IN_FLIGHT`] calls run at once; one more is answered as `platformd`
//!   away, never queued.
//! - A denial is `KRISHIV_COMPUTE_RUN_REQUIRED` (42501); `platformd` away (any status but 200, a
//!   body that does not parse, a timeout) is `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` (08004).
//!   Neither says which check failed: the reason goes to the `krishiv::audit` record only.
//!
//! With a [`GrantKeeper`] ([`SessionOpenGate::with_grant_keeper`]) every admitted session also keeps the platform's
//! grant (`session_grant.rs`): the check then names the session by an id of the server's own, and a session that opened
//! on a kept or shared answer asks for its grant itself. Without one, a grant in an answer is ignored.
//!
//! The gate holds no lock across the call.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::{BoxFuture, FutureExt, Shared, WeakShared};
use krishiv_common::error::{
    KrishivComputeAccessCheckUnavailable, KrishivComputeRunRequired, KrishivError,
};
use krishiv_common::principal::Principal;
use krishiv_session::auth::{Authenticated, Role, is_name};
use krishiv_session::session_grant::{GrantGuard, GrantKeeper, SessionGrant};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::session_grant::{Brought, Grants, Opening, fitting};

/// How long an allowed token-case answer is kept.
pub const CACHE_TTL: Duration = Duration::from_secs(30);

/// The most subjects whose allowed answer is kept at once.
pub const CACHE_CAPACITY: usize = 10_000;

/// The most calls to the platform that run at once.
pub const MAX_CHECKS_IN_FLIGHT: usize = 64;

/// The most groups a program-case answer may give a principal.
pub const MAX_ANSWERED_GROUPS: usize = 256;

/// The only role a program-case answer may give.
const ROLE_USER: &str = "user";

/// The only verb a session open asks for.
pub const VERB_RUN: &str = "RUN";

/// Which credential a check is for (the request's `kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckKind {
    /// A platform token, or any credential that is not a program certificate.
    Token,
    /// The certificate of a confirmed program, acting for a person it names.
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

/// Whom a check asks about. In the token case it is also the key an allowed answer is kept by.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CheckSubject {
    /// The principal's name.
    pub name: String,
    /// Its tenant, if any. The program case never names one: the answer does.
    pub tenant: Option<String>,
    /// Token case: how the connection authenticated (`Method::as_str`).
    pub method: Option<&'static str>,
    /// Token case: the service principal that acts for the subject, if any.
    pub delegated_by: Option<String>,
}

impl CheckSubject {
    /// The token-case subject `caller` is.
    fn of(caller: &Authenticated) -> Self {
        Self {
            name: caller.principal.name.clone(),
            tenant: caller.principal.tenant.clone(),
            method: Some(caller.method.as_str()),
            delegated_by: caller.principal.delegated_by.clone(),
        }
    }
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
    /// The app the caller acts for (DP-E1); absent for a session of the person's own.
    pub acting_app: Option<String>,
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
            acting_app: None,
            actor: None,
            jti: None,
            program: None,
        }
    }

    /// This request for a session of the app `app`.
    #[must_use]
    pub fn with_acting_app(mut self, app: Option<String>) -> Self {
        self.acting_app = app;
        self
    }

    /// The program-case request for the person, actor and token `caller` names; `None` unless a
    /// confirmed program named all of them.
    fn program(compute_id: &str, session_id: &str, caller: &Authenticated) -> Option<Self> {
        let program = caller.program.as_ref()?;
        Some(Self {
            kind: CheckKind::Program,
            compute_id: compute_id.to_owned(),
            verb: VERB_RUN,
            session_id: session_id.to_owned(),
            subject: CheckSubject {
                name: caller.principal.name.clone(),
                tenant: None,
                method: None,
                delegated_by: None,
            },
            acting_app: caller.principal.acting_app.clone(),
            actor: Some(caller.principal.actor.clone()?),
            jti: Some(caller.token_id.clone()?),
            program: Some(ProgramIdentity {
                name: program.name.clone(),
                sha256: program.sha256.clone(),
            }),
        })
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

/// The grant an allowed answer carries. Its `Debug` prints `<grant>`; two are equal only when they are the same one.
#[derive(Clone)]
pub struct Grant(Arc<SessionGrant>);

impl Grant {
    /// The grant of one answer.
    #[must_use]
    pub fn new(grant: SessionGrant) -> Self {
        Self(Arc::new(grant))
    }

    /// The credential itself.
    #[must_use]
    pub fn into_inner(self) -> Arc<SessionGrant> {
        self.0
    }
}

impl fmt::Debug for Grant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl PartialEq for Grant {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Grant {}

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
    /// The person was deactivated.
    Deactivated,
    /// The platform does not know the grant or the session (an answer to a renewal or a repeated check).
    UnknownGrant,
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
            "deactivated" => Self::Deactivated,
            "unknown_grant" => Self::UnknownGrant,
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
            Self::Deactivated => "deactivated",
            Self::UnknownGrant => "unknown_grant",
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
        /// The service principal that acts for the person, when the platform names one.
        delegated_by: Option<String>,
        /// The app the session is for, when the platform names one.
        acting_app: Option<String>,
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

/// What an answer is kept and shared under: the subject and the app it acts for. An answer for the
/// person never opens an app's session, nor the reverse.
type AnswerKey = (CheckSubject, Option<String>);

/// The allowed answers kept, per [`AnswerKey`], until they expire.
#[derive(Debug, Default)]
pub(super) struct AllowedCache {
    until: HashMap<AnswerKey, Instant>,
}

impl AllowedCache {
    fn fresh(&self, key: &AnswerKey, now: Instant) -> bool {
        self.until.get(key).is_some_and(|until| now < *until)
    }

    /// Drops every answer kept for `person`, however they authenticated.
    pub(super) fn forget_person(&mut self, person: &Principal) {
        self.until
            .retain(|(s, _), _| s.name != person.name || s.tenant != person.tenant);
    }

    fn insert(&mut self, key: AnswerKey, now: Instant, capacity: usize) {
        if capacity == 0 {
            return;
        }
        if !self.until.contains_key(&key) && self.until.len() >= capacity {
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
        self.until.insert(key, now + CACHE_TTL);
    }
}

type CheckOutcome = Result<AccessCheckAnswer, PlatformAway>;

/// A running call, which several can wait for.
pub(super) type CheckCall = Shared<BoxFuture<'static, CheckOutcome>>;

/// What an allowed answer says.
pub(super) struct AllowedAnswer {
    pub(super) principal: Option<AnsweredPrincipal>,
    pub(super) actor: Option<String>,
    pub(super) delegated_by: Option<String>,
    pub(super) acting_app: Option<String>,
    pub(super) grant: Option<Grant>,
}

impl AllowedAnswer {
    /// Whom the platform answered for, or why the answer admits no program that sent `request` as `name`.
    fn program(
        &self,
        request: &AccessCheckRequest,
        name: &str,
    ) -> Result<&AnsweredPrincipal, &'static str> {
        let answered = self.principal.as_ref().ok_or("principal_missing")?;
        if answered.name != name {
            return Err("principal_mismatch");
        }
        if self.actor != request.actor {
            return Err("actor_mismatch");
        }
        if self.acting_app != request.acting_app {
            return Err("app_mismatch");
        }
        if answered.role != ROLE_USER {
            return Err("role_not_allowed");
        }
        if answered.groups.len() > MAX_ANSWERED_GROUPS {
            return Err("too_many_groups");
        }
        // The names the program sent passed this check at the door; the answer's are held to it too.
        if !answered
            .tenant
            .iter()
            .chain(&answered.groups)
            .all(|n| is_name(n))
        {
            return Err("unusable_name");
        }
        Ok(answered)
    }

    /// Whether the answer would admit again the session of `principal` that `request` asks about: the rules of
    /// [`SessionOpenGate::admit`] in a gate that keeps grants.
    pub(super) fn admits(&self, request: &AccessCheckRequest, principal: &Principal) -> bool {
        match request.kind {
            CheckKind::Program => self.program(request, &principal.name).is_ok(),
            CheckKind::Token => self
                .principal
                .as_ref()
                .is_none_or(|p| p.name == principal.name),
        }
    }

    /// The answer's grant, when it is for whom `request` asked and the session is built for.
    pub(super) fn grant_for(
        &self,
        request: &AccessCheckRequest,
        principal: &Principal,
    ) -> Option<Arc<SessionGrant>> {
        fitting(
            self.grant.clone()?,
            self.principal.as_ref(),
            self.actor.as_deref(),
            self.delegated_by.as_deref(),
            self.acting_app.as_deref(),
            request,
            principal,
        )
    }
}

/// An open the gate admitted.
#[derive(Debug)]
pub struct Admitted {
    /// Whom to build the session for.
    pub identity: Authenticated,
    /// The owner of the session's grant, for [`krishiv_session::Session::attach_grant`] on the session that is built;
    /// dropped, it closes the grant. `None` for a gate without a [`GrantKeeper`].
    pub guard: Option<GrantGuard>,
}

/// The rules around [`SessionOpenCheck`]: when a new session may open (module docs).
#[derive(Debug)]
pub struct SessionOpenGate {
    check: Arc<dyn SessionOpenCheck>,
    compute_id: String,
    capacity: usize,
    cache: Arc<Mutex<AllowedCache>>,
    grants: Option<Arc<Grants>>,
    /// The token-case calls running now, which later opens of the same subject join. Weak: a call
    /// nobody waits for any more is dropped, and its slot with it; with a [`GrantKeeper`] the close report of an
    /// abandoned open still waits for it.
    running: Mutex<HashMap<AnswerKey, WeakShared<BoxFuture<'static, CheckOutcome>>>>,
    slots: Arc<Semaphore>,
}

impl SessionOpenGate {
    /// A gate that asks `check` for compute `compute_id`.
    #[must_use]
    pub fn new(check: Arc<dyn SessionOpenCheck>, compute_id: impl Into<String>) -> Self {
        Self {
            check,
            compute_id: compute_id.into(),
            capacity: CACHE_CAPACITY,
            cache: Arc::default(),
            grants: None,
            running: Mutex::default(),
            slots: Arc::new(Semaphore::new(MAX_CHECKS_IN_FLIGHT)),
        }
    }

    /// Keeps at most `capacity` allowed answers (default [`CACHE_CAPACITY`]; 0 keeps none).
    #[must_use]
    pub fn with_cache_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Keeps the platform's grant of every session the gate admits, through `keeper`.
    #[must_use]
    pub fn with_grant_keeper(mut self, keeper: Arc<dyn GrantKeeper>) -> Self {
        let (check, cache) = (Arc::clone(&self.check), Arc::clone(&self.cache));
        self.grants = Some(Arc::new(Grants::new(keeper, check, cache)));
        self
    }

    /// Reports the close of every session's grant, all together, and waits at most `limit` for it: the server stops.
    /// `false` when some reports were still running then. Nothing to do without a [`GrantKeeper`].
    pub async fn close_grants(&self, limit: Duration) -> bool {
        match &self.grants {
            Some(grants) => grants.shut_down(limit).await,
            None => true,
        }
    }

    /// The compute the gate checks for.
    #[must_use]
    pub fn compute_id(&self) -> &str {
        &self.compute_id
    }

    /// Asks whether `caller` may open the new session `session_id`, and answers whom to build
    /// it for: the caller itself in the token case, the identity the platform gave in the program
    /// case.
    ///
    /// # Errors
    /// `KRISHIV_COMPUTE_RUN_REQUIRED` when the platform denies it or its answer does not fit what
    /// was asked, `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` when the platform is away (or too
    /// many checks run) and the caller has no allowed answer kept.
    pub async fn admit(
        &self,
        caller: &Authenticated,
        session_id: &str,
    ) -> Result<Admitted, KrishivError> {
        let opening = self.opening(caller)?;
        if caller.program.is_some() {
            return self.admit_program(caller, session_id, opening).await;
        }
        let key: AnswerKey = (
            CheckSubject::of(caller),
            caller.principal.acting_app.clone(),
        );
        let asked_as = opening.as_ref().map_or(session_id, Opening::session);
        let request = AccessCheckRequest::token(&self.compute_id, asked_as, key.0.clone())
            .with_acting_app(key.1.clone());
        let admitted = |opening: Option<Opening>, request, brought| Admitted {
            identity: caller.clone(),
            guard: opening.map(|o| o.start(request, caller.principal.clone(), brought)),
        };
        if self.lock().fresh(&key, Instant::now()) {
            return Ok(admitted(opening, request, Brought::NotAsked));
        }
        let (outcome, opening) = self.ask_joined(&request, opening).await;
        let (answer, opening) = self.allowed(outcome, caller, session_id, opening)?;
        // A gate that keeps grants compares the name only (`ai-gateway.md` §4.0 point 3): the
        // identity stays the caller's own tenant and groups whatever the answer names.
        if let Some(p) = &answer.principal
            && (p.name != key.0.name || (self.grants.is_none() && p.tenant != key.0.tenant))
        {
            return Err(self.deny(caller, session_id, "principal_mismatch", None));
        }
        let capacity = self.capacity;
        self.lock().insert(key, Instant::now(), capacity);
        let brought = match &opening {
            Some((_, true)) => Brought::Answer(answer.grant_for(&request, &caller.principal)),
            _ => Brought::NotAsked,
        };
        Ok(admitted(opening.map(|(o, _)| o), request, brought))
    }

    /// The server's own session id for one admission; `None` without a [`GrantKeeper`].
    fn opening(&self, caller: &Authenticated) -> Result<Option<Opening>, KrishivError> {
        let Some(grants) = &self.grants else {
            return Ok(None);
        };
        match Opening::new(grants, &caller.principal) {
            Ok(opening) => Ok(Some(opening)),
            Err(e) => {
                tracing::error!(target: "krishiv::connect", error = %e, "no random source for a session id");
                Err(self.unavailable())
            }
        }
    }

    /// The program case: always asks, and builds the identity from the answer alone.
    async fn admit_program(
        &self,
        caller: &Authenticated,
        session_id: &str,
        opening: Option<Opening>,
    ) -> Result<Admitted, KrishivError> {
        let asked_as = opening.as_ref().map_or(session_id, Opening::session);
        let Some(request) = AccessCheckRequest::program(&self.compute_id, asked_as, caller) else {
            return Err(self.deny(caller, session_id, "incomplete_program_request", None));
        };
        let mut opening = opening;
        let outcome = match self.start(request.clone()) {
            Ok(call) => {
                let call = call.shared();
                if let Some(opening) = &mut opening {
                    opening.asking(&call);
                }
                call.await
            }
            Err(away) => Err(away),
        };
        let own = opening.map(|o| (o, true));
        let (answer, opening) = self.allowed(outcome, caller, session_id, own)?;
        let answered = answer
            .program(&request, &caller.principal.name)
            .map_err(|reason| self.deny(caller, session_id, reason, None))?
            .clone();
        let mut admitted = caller.clone();
        admitted.principal.tenant = answered.tenant;
        admitted.principal.groups = answered.groups;
        // `user` is the platform's role without any right to operate the compute: the least
        // engine role, never the program's own (ADR 0046 §5).
        admitted.role = Some(Role::Viewer);
        let guard = opening.map(|(opening, _)| {
            let brought = Brought::Answer(answer.grant_for(&request, &admitted.principal));
            opening.start(request, admitted.principal.clone(), brought)
        });
        Ok(Admitted {
            identity: admitted,
            guard,
        })
    }

    /// The call for `request`, holding one of the [`MAX_CHECKS_IN_FLIGHT`] slots until it ends or
    /// is dropped.
    fn start(
        &self,
        request: AccessCheckRequest,
    ) -> Result<BoxFuture<'static, CheckOutcome>, PlatformAway> {
        let slot = Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| PlatformAway::new("too many access checks in flight"))?;
        let check = Arc::clone(&self.check);
        Ok(async move {
            let outcome = check.check(&request).await;
            drop(slot);
            outcome
        }
        .boxed())
    }

    /// The token-case answer to `request`: from the call already running for its [`AnswerKey`], or a new one. The flag beside
    /// the opening is `true` when the answer, and so its grant, is this open's own.
    async fn ask_joined(
        &self,
        request: &AccessCheckRequest,
        mut opening: Option<Opening>,
    ) -> (CheckOutcome, Option<(Opening, bool)>) {
        let key: AnswerKey = (request.subject.clone(), request.acting_app.clone());
        let mut own = false;
        let call = {
            let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
            // A finished call is never joined: its answer is kept by the cache, or not at all.
            running.retain(|_, call| call.upgrade().is_some_and(|c| c.peek().is_none()));
            if let Some(call) = running.get(&key).and_then(WeakShared::upgrade) {
                Ok(call)
            } else {
                self.start(request.clone()).map(|call| {
                    own = true;
                    let call = call.shared();
                    if let Some(weak) = call.downgrade() {
                        running.insert(key.clone(), weak);
                    }
                    call
                })
            }
        };
        if own && let (Ok(call), Some(opening)) = (&call, &mut opening) {
            opening.asking(call);
        }
        let outcome = match call {
            Ok(call) => call.await,
            Err(away) => Err(away),
        };
        (outcome, opening.map(|o| (o, own)))
    }

    /// An allowed answer, with the opening it is for; anything else is recorded and refused.
    fn allowed(
        &self,
        outcome: CheckOutcome,
        caller: &Authenticated,
        session_id: &str,
        mut opening: Option<(Opening, bool)>,
    ) -> Result<(AllowedAnswer, Option<(Opening, bool)>), KrishivError> {
        match outcome {
            Ok(AccessCheckAnswer::Allowed {
                principal,
                actor,
                delegated_by,
                acting_app,
                grant,
            }) => {
                let answer = AllowedAnswer {
                    principal,
                    actor,
                    delegated_by,
                    acting_app,
                    grant,
                };
                Ok((answer, opening))
            }
            Ok(AccessCheckAnswer::Denied(reason)) => {
                if let Some((opening, _)) = &mut opening {
                    opening.denied();
                }
                let sent = match &reason {
                    DenyReason::Unrecognized(sent) => sent.as_deref(),
                    _ => None,
                };
                Err(self.deny(caller, session_id, reason.as_str(), sent))
            }
            Err(away) => {
                let principal = &caller.principal;
                tracing::warn!(
                    target: "krishiv::audit",
                    event = "session_open_check",
                    outcome = "unavailable",
                    compute_id = %self.compute_id,
                    principal = %principal.name,
                    tenant = principal.tenant.as_deref().unwrap_or(""),
                    delegated_by = principal.delegated_by.as_deref().unwrap_or(""),
                    actor = principal.actor.as_deref().unwrap_or(""),
                    acting_app = principal.acting_app.as_deref().unwrap_or(""),
                    session_id,
                    detail = %away.detail,
                    "platform access check unavailable; session refused"
                );
                Err(self.unavailable())
            }
        }
    }

    /// Records a denial and answers the caller's error. `sent` is the platform's own word when this build does not
    /// know it; it is logged escaped.
    pub(crate) fn deny(
        &self,
        caller: &Authenticated,
        session_id: &str,
        reason: &str,
        sent: Option<&str>,
    ) -> KrishivError {
        let principal = &caller.principal;
        tracing::info!(
            target: "krishiv::audit",
            event = "session_open_check",
            outcome = "denied",
            compute_id = %self.compute_id,
            principal = %principal.name,
            tenant = principal.tenant.as_deref().unwrap_or(""),
            delegated_by = principal.delegated_by.as_deref().unwrap_or(""),
            actor = principal.actor.as_deref().unwrap_or(""),
            acting_app = principal.acting_app.as_deref().unwrap_or(""),
            session_id,
            reason,
            platform_reason = sent.map(tracing::field::debug),
            "platform access check denied the session"
        );
        self.run_required()
    }

    /// Records and answers the refusal of a confirmed program on a surface that cannot build a session from the
    /// platform's answer (the UI's editor).
    #[must_use]
    pub fn refuse_program(&self, caller: &Authenticated, session_id: &str) -> KrishivError {
        self.deny(caller, session_id, "program_not_served_here", None)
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
