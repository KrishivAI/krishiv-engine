// SPDX-License-Identifier: Apache-2.0
//! Keeps the platform's grant of every session the open check admitted (SES-E1b;
//! `design/engine-for-platform-0.4.md` §4).
//!
//! [`super::SessionOpenGate`] makes one [`Opening`] per admission: the session id the platform knows the session
//! by (128 random bits, never the client's id) and the promise that whatever the platform issued for it is closed
//! again. An admitted session gets a [`GrantGuard`] and one task that renews the grant, or asks the open check again
//! while there is none ([`GrantSchedule`]), until the guard ends; then it reports the close.
//!
//! - A request in flight is never cancelled when the session ends: its answer is awaited, so that the close comes
//!   after it and covers the grant it brought. The clients behind [`GrantKeeper`] and [`SessionOpenCheck`] bound
//!   each call with their own timeout. The same holds for an open whose client went away while the platform was asked.
//! - A denial of the person ends the session and removes the person's kept answers, so that the next open asks.
//! - Records name the session, the principal and the outcome, never the grant.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use krishiv_common::principal::Principal;
use krishiv_session::session_grant::{
    Ask, GrantDenial, GrantError, GrantGuard, GrantKeeper, GrantRef, GrantSchedule, GrantSlot,
    Next, SessionGrant,
};
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;

use super::session_open::{
    AccessCheckAnswer, AccessCheckRequest, AllowedAnswer, AllowedCache, AnsweredPrincipal,
    CheckCall, CheckKind, DenyReason, Grant, SessionOpenCheck,
};

/// The most renewals and repeated open checks that run at once; the next one waits for a place.
const MAX_ASKS_IN_FLIGHT: usize = 32;

/// The most close reports that run at once.
const MAX_CLOSES_IN_FLIGHT: usize = 64;

/// What the tasks of one gate share.
#[derive(Debug)]
pub(super) struct Grants {
    keeper: Arc<dyn GrantKeeper>,
    check: Arc<dyn SessionOpenCheck>,
    cache: Arc<Mutex<AllowedCache>>,
    asks: Semaphore,
    closes: Semaphore,
    /// `true` once the server stops. Every task holds a receiver, so the sender also sees when the last one is done.
    stop: watch::Sender<bool>,
}

impl Grants {
    pub(super) fn new(
        keeper: Arc<dyn GrantKeeper>,
        check: Arc<dyn SessionOpenCheck>,
        cache: Arc<Mutex<AllowedCache>>,
    ) -> Self {
        Self {
            keeper,
            check,
            cache,
            asks: Semaphore::new(MAX_ASKS_IN_FLIGHT),
            closes: Semaphore::new(MAX_CLOSES_IN_FLIGHT),
            stop: watch::Sender::new(false),
        }
    }

    /// Closes every grant, all together, and waits at most `limit` for the reports. `false` when some were still
    /// running then.
    pub(super) async fn shut_down(&self, limit: Duration) -> bool {
        self.stop.send_replace(true);
        tokio::time::timeout(limit, self.stop.closed())
            .await
            .is_ok()
    }

    async fn close(&self, session: &str, grant: Option<&SessionGrant>, principal: &Principal) {
        let Ok(_place) = self.closes.acquire().await else {
            return;
        };
        let outcome = match self.keeper.close(session, grant).await {
            Ok(()) => "closed",
            // The platform holds nothing for the session: what a close is for.
            Err(GrantError::Denied(_)) => "already_closed",
            Err(GrantError::Away) => "close_not_reported",
        };
        record(session, principal, outcome);
    }
}

/// One admission: the id the platform knows the session by. Dropped without [`Self::start`], it reports the close,
/// because the platform may have issued a grant nobody here will hold.
#[derive(Debug)]
pub(super) struct Opening {
    grants: Arc<Grants>,
    session: String,
    principal: Principal,
    /// The call that asks the platform for this session, unless it was denied.
    asked: Option<CheckCall>,
}

/// What the open check brought.
#[derive(Debug)]
pub(super) enum Brought {
    /// The session opened on an answer to another open: it asks for its own grant at once.
    NotAsked,
    /// This open's own answer, with the grant to keep, if any.
    Answer(Option<Arc<SessionGrant>>),
}

impl Opening {
    /// A new server session id for `principal`.
    ///
    /// # Errors
    /// The operating system gave no random bytes.
    pub(super) fn new(
        grants: &Arc<Grants>,
        principal: &Principal,
    ) -> Result<Self, getrandom::Error> {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes)?;
        Ok(Self {
            grants: Arc::clone(grants),
            session: format!("{:032x}", u128::from_be_bytes(bytes)),
            principal: principal.clone(),
            asked: None,
        })
    }

    pub(super) fn session(&self) -> &str {
        &self.session
    }

    /// The platform is asked for this session with `call`.
    pub(super) fn asking(&mut self, call: &CheckCall) {
        self.asked = Some(call.clone());
    }

    /// The platform refused: it issued nothing.
    pub(super) fn denied(&mut self) {
        self.asked = None;
    }

    /// The session was admitted for `principal`: starts the task that keeps its grant. `request` is the open check to
    /// repeat while there is none.
    pub(super) fn start(
        mut self,
        request: AccessCheckRequest,
        principal: Principal,
        brought: Brought,
    ) -> GrantGuard {
        let issued = self.asked.take().is_some();
        let (grant, ask_now) = match brought {
            Brought::NotAsked => (None, true),
            Brought::Answer(grant) => (grant, false),
        };
        let guard = GrantGuard::new(grant.clone());
        let now = Instant::now().into_std();
        let mut schedule = GrantSchedule::new(
            request.kind == CheckKind::Program,
            grant.is_some(),
            now,
            jitter(),
        );
        if ask_now {
            schedule.ask_now(now);
        }
        let task = Task {
            slot: guard.slot(),
            stop: self.grants.stop.subscribe(),
            grants: Arc::clone(&self.grants),
            request,
            principal,
            schedule,
            last: grant,
            issued,
        };
        tokio::spawn(task.run());
        guard
    }
}

impl Drop for Opening {
    fn drop(&mut self) {
        let Some(call) = self.asked.take() else {
            return;
        };
        // Outside a runtime the server is gone, and the grant ends by itself.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let grants = Arc::clone(&self.grants);
        let session = std::mem::take(&mut self.session);
        let principal = self.principal.clone();
        let running = grants.stop.subscribe();
        runtime.spawn(async move {
            // Another open may share the call, and then it goes on: a close before its answer would miss the grant.
            let _answer = call.await;
            grants.close(&session, None, &principal).await;
            drop(running);
        });
    }
}

/// The task behind one guard.
struct Task {
    grants: Arc<Grants>,
    slot: Arc<GrantSlot>,
    stop: watch::Receiver<bool>,
    request: AccessCheckRequest,
    principal: Principal,
    schedule: GrantSchedule,
    /// The newest grant held, for the close report: the slot forgets it when the session ends.
    last: Option<Arc<SessionGrant>>,
    /// The platform may hold a grant for this session: one it answered with, or one whose answer was lost.
    issued: bool,
}

impl Task {
    async fn run(mut self) {
        while self.wait().await {
            let answer = self.ask().await;
            if !self.take(answer) {
                break;
            }
        }
        if self.issued {
            let session = &self.request.session_id;
            self.grants
                .close(session, self.last.as_deref(), &self.principal)
                .await;
        }
    }

    /// Waits until the schedule asks (`true`), or the session or the server ended.
    async fn wait(&mut self) -> bool {
        let next = Instant::from_std(self.schedule.next());
        tokio::select! {
            biased;
            () = self.slot.wait_ended() => false,
            // An error means the gate is gone, and with it the server.
            _ = self.stop.wait_for(|stop| *stop) => false,
            () = tokio::time::sleep_until(next) => true,
        }
    }

    async fn ask(&mut self) -> Result<Option<Arc<SessionGrant>>, GrantError> {
        let grants = Arc::clone(&self.grants);
        let _place = tokio::select! {
            biased;
            () = self.slot.wait_ended() => return Err(GrantError::Away),
            _ = self.stop.wait_for(|stop| *stop) => return Err(GrantError::Away),
            place = grants.asks.acquire() => place,
        };
        // Set before the request: an answer that never arrives may still have issued a grant.
        self.issued = true;
        match (self.schedule.ask(), &self.last) {
            (Ask::Renew, Some(grant)) => {
                let of = GrantRef {
                    session: &self.request.session_id,
                    grant,
                    principal: &self.principal,
                };
                let renewed = grants.keeper.renew(of).await?;
                Ok(Some(Arc::new(renewed)))
            }
            _ => match grants.check.check(&self.request).await {
                Ok(answer) => probed(answer, &self.request, &self.principal),
                Err(_) => Err(GrantError::Away),
            },
        }
    }

    /// Applies an answer; `false` when the session is over.
    fn take(&mut self, answer: Result<Option<Arc<SessionGrant>>, GrantError>) -> bool {
        let answer = match answer {
            Ok(Some(grant)) => {
                self.last = Some(Arc::clone(&grant));
                if !self.slot.store(grant) {
                    return false;
                }
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(e) => Err(e),
        };
        if self.slot.has_ended() {
            return false;
        }
        let now = Instant::now().into_std();
        match self.schedule.answered(answer, now, jitter()) {
            Next::GoOn => true,
            Next::ForgetGrant => {
                self.slot.forget();
                self.last = None;
                record(&self.request.session_id, &self.principal, "grant_lost");
                true
            }
            Next::End(reason) => {
                // Before the session ends, so that an open right after it asks the platform.
                self.grants
                    .cache
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .forget_person(&self.principal);
                record(&self.request.session_id, &self.principal, reason.as_str());
                self.slot.refuse();
                false
            }
        }
    }
}

/// The answer to a repeated open check: `Ok` when the person is still allowed. An allowed answer that would not admit
/// the session counts as none: it must not put off the end of a session nobody confirmed for a day.
fn probed(
    answer: AccessCheckAnswer,
    request: &AccessCheckRequest,
    principal: &Principal,
) -> Result<Option<Arc<SessionGrant>>, GrantError> {
    match answer {
        AccessCheckAnswer::Allowed {
            principal: answered,
            actor,
            delegated_by,
            acting_app,
            grant,
        } => {
            let answer = AllowedAnswer {
                principal: answered,
                actor,
                delegated_by,
                acting_app,
                grant,
            };
            if !answer.admits(request, principal) {
                record(&request.session_id, principal, "answer_does_not_fit");
                return Err(GrantError::Away);
            }
            Ok(answer.grant_for(request, principal))
        }
        AccessCheckAnswer::Denied(DenyReason::UnknownGrant) => {
            Err(GrantError::Denied(GrantDenial::Unknown))
        }
        AccessCheckAnswer::Denied(_) => Err(GrantError::Denied(GrantDenial::NotAllowed)),
    }
}

/// The tenant is not compared: the platform answers with its own.
fn is_person(answered: &AnsweredPrincipal, principal: &Principal) -> bool {
    answered.name == principal.name
}

/// `grant`, when the answer says it is for exactly whom `request` asked and the session was built for. A name that
/// was sent and is missing from the answer does not fit.
pub(super) fn fitting(
    grant: Grant,
    answered: Option<&AnsweredPrincipal>,
    actor: Option<&str>,
    delegated_by: Option<&str>,
    acting_app: Option<&str>,
    request: &AccessCheckRequest,
    principal: &Principal,
) -> Option<Arc<SessionGrant>> {
    let actor_fits = match request.kind {
        CheckKind::Program => actor == request.actor.as_deref(),
        // A token request sends no actor: the answer may leave it out, but not name another.
        CheckKind::Token => actor.is_none() || actor == principal.actor.as_deref(),
    };
    let delegator_fits = match request.kind {
        // The request names the program by its certificate: the answer may leave it out, but not name another.
        CheckKind::Program => {
            delegated_by.is_none() || delegated_by == principal.delegated_by.as_deref()
        }
        CheckKind::Token => delegated_by == request.subject.delegated_by.as_deref(),
    };
    // The request names the session's app, if any: the answer must name the same one.
    let app_fits = acting_app == request.acting_app.as_deref();
    let fits = answered.is_some_and(|p| is_person(p, principal))
        && delegator_fits
        && actor_fits
        && app_fits;
    if !fits {
        record(&request.session_id, principal, "grant_for_someone_else");
        return None;
    }
    Some(grant.into_inner())
}

/// A number in `0.0..=1.0` that spreads the sessions' requests; the middle when there is no random source.
fn jitter() -> f64 {
    let mut bytes = [0_u8; 4];
    if getrandom::fill(&mut bytes).is_err() {
        return 0.5;
    }
    f64::from(u32::from_ne_bytes(bytes)) / f64::from(u32::MAX)
}

fn record(session: &str, principal: &Principal, outcome: &'static str) {
    tracing::info!(
        target: "krishiv::audit",
        event = "session_grant",
        outcome,
        platform_session = session,
        principal = %principal.name,
        tenant = principal.tenant.as_deref().unwrap_or(""),
        delegated_by = principal.delegated_by.as_deref().unwrap_or(""),
        actor = principal.actor.as_deref().unwrap_or(""),
        acting_app = principal.acting_app.as_deref().unwrap_or(""),
        "platform grant of a session"
    );
}

#[cfg(test)]
#[path = "session_grant_tests.rs"]
mod tests;
