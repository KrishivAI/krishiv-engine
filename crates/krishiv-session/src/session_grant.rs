// SPDX-License-Identifier: Apache-2.0
//! The platform's grant for a session (SES-E1b; `design/engine-for-platform-0.4.md` §4).
//!
//! A platform that runs this compute answers the session-open check with a *grant*: a short-lived
//! credential the engine later exchanges for a token of the AI gateway, as the person who opened the
//! session. This module holds what belongs to the session:
//!
//! - [`SessionGrant`]: the credential. No `Display`, no comparison, no serialisation; `Debug` prints
//!   `<grant>`, and its memory is cleared on drop.
//! - [`GrantSchedule`]: when to renew or to ask the open check again, and what each answer does. Pure:
//!   the caller passes the time and the jitter.
//! - [`GrantGuard`]: the owner. Dropping it, or ending its session, ends the grant; the task that
//!   renews it waits on the [`GrantSlot`] behind it and reports the close to the platform.
//! - [`GrantKeeper`]: the platform's renew and close routes.
//!
//! The task itself is in `krishiv-connect-server`, with the gate that runs the open check. A session the
//! engine makes without that check (a clone, a child session, a streaming batch) has no guard.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::principal::Principal;
use krishiv_common::secret::SecretString;
use tokio::sync::Notify;

use crate::Session;

mod schedule;

pub use schedule::{Ask, EndReason, GrantSchedule, Next};

/// The shortest grant id the engine takes: 128 bits in base64 without padding.
pub const MIN_GRANT_ID: usize = 22;

/// The longest grant id the engine takes.
pub const MAX_GRANT_ID: usize = 256;

/// The longest lifetime the engine gives a grant; a longer one is cut to it.
pub const MAX_GRANT_LIFETIME: Duration = Duration::from_secs(15 * 60);

/// A grant: a credential, never written anywhere but into a request to the platform.
pub struct SessionGrant {
    id: SecretString,
    expires: Instant,
}

impl SessionGrant {
    /// The grant `id`, which lasts `lifetime_secs` from `asked_at`: the time **before** the request that
    /// brought it was sent, so the engine never holds it for longer than the platform does.
    ///
    /// `None` when it is malformed: a lifetime of zero, or an id that is not [`MIN_GRANT_ID`] to
    /// [`MAX_GRANT_ID`] visible ASCII characters.
    #[must_use]
    pub fn new(id: SecretString, lifetime_secs: u64, asked_at: Instant) -> Option<Self> {
        let bytes = id.expose_secret().as_bytes();
        if lifetime_secs == 0
            || !(MIN_GRANT_ID..=MAX_GRANT_ID).contains(&bytes.len())
            || !bytes.iter().all(u8::is_ascii_graphic)
        {
            return None;
        }
        let lifetime = Duration::from_secs(lifetime_secs).min(MAX_GRANT_LIFETIME);
        Some(Self {
            id,
            expires: asked_at + lifetime,
        })
    }

    /// The id, for the request that sends it to the platform.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        self.id.expose_secret()
    }

    /// Whether the grant can still be exchanged at `now`. An expired one may still be renewed
    /// ([`GrantSchedule`]).
    #[must_use]
    pub fn is_live(&self, now: Instant) -> bool {
        now < self.expires
    }
}

impl fmt::Debug for SessionGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<grant>")
    }
}

/// The grant a renewal is for.
#[derive(Debug, Clone, Copy)]
pub struct GrantRef<'a> {
    /// The id the **server** made for the session, never the client's.
    pub session: &'a str,
    /// The current grant.
    pub grant: &'a SessionGrant,
    /// Whom the session belongs to.
    pub principal: &'a Principal,
}

/// Why the platform ended a grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantDenial {
    /// The person may not use this compute any more: deactivated, no longer a member, or without `RUN`.
    /// The session ends too.
    NotAllowed,
    /// The platform does not know the grant, or it was closed. Says nothing about the person.
    Unknown,
}

/// A renewal or a repeated open check that brought no grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantError {
    /// The platform refused.
    Denied(GrantDenial),
    /// No usable answer: a timeout, a status but 200, or a body the engine cannot read or that names
    /// someone else.
    Away,
}

/// The platform's renew and close routes: one attempt each, with their own timeout.
pub trait GrantKeeper: Send + Sync + fmt::Debug {
    /// Asks for the lifetime of `of` to start again. The answer is the same grant, or a newer one of the session.
    fn renew<'a>(&'a self, of: GrantRef<'a>) -> BoxFuture<'a, Result<SessionGrant, GrantError>>;

    /// Reports that `session` ended, which ends **every** grant of that id: also one whose answer was
    /// lost, so `grant` is `None` when the engine holds none. May be repeated.
    fn close<'a>(
        &'a self,
        session: &'a str,
        grant: Option<&'a SessionGrant>,
    ) -> BoxFuture<'a, Result<(), GrantError>>;
}

/// Ends the session a guard was given to (cancels its queries, refuses its next statement).
type EndSession = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Slot {
    ended: bool,
    grant: Option<Arc<SessionGrant>>,
    /// Set once a session took the guard.
    end_session: Option<EndSession>,
    /// The platform refused the person: a session that takes the guard after this ends at once.
    refused: bool,
}

/// A session's current grant, shared by the session (through its [`GrantGuard`]) and the task that
/// renews it.
#[derive(Default)]
pub struct GrantSlot {
    slot: Mutex<Slot>,
    ended: Notify,
}

impl fmt::Debug for GrantSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let slot = self.lock();
        f.debug_struct("GrantSlot")
            .field("ended", &slot.ended)
            .field("grant", &slot.grant)
            .finish_non_exhaustive()
    }
}

impl GrantSlot {
    /// Stores `grant` as the current one. `false`, and nothing stored, when the session ended meanwhile:
    /// the caller then closes it. The flag is read under the lock that stores.
    #[must_use]
    pub fn store(&self, grant: Arc<SessionGrant>) -> bool {
        let mut slot = self.lock();
        if slot.ended {
            return false;
        }
        slot.grant = Some(grant);
        true
    }

    /// Forgets the current grant: the platform ended it.
    pub fn forget(&self) {
        self.lock().grant = None;
    }

    /// The grant held now, live or expired.
    #[must_use]
    pub fn current(&self) -> Option<Arc<SessionGrant>> {
        self.lock().grant.clone()
    }

    /// Whether the session ended or its guard was dropped.
    #[must_use]
    pub fn has_ended(&self) -> bool {
        self.lock().ended
    }

    /// Waits until the session ended or its guard was dropped. For the one task that renews the grant.
    pub async fn wait_ended(&self) {
        while !self.has_ended() {
            // `end` leaves a permit when nobody waits yet, so an end between the two is seen.
            self.ended.notified().await;
        }
    }

    /// Ends the grant and the session that holds it: the platform refused the person.
    pub fn refuse(&self) {
        let end_session = {
            let mut slot = self.lock();
            slot.refused = true;
            slot.end_session.take()
        };
        // Outside the lock: ending the session ends this slot.
        if let Some(end_session) = end_session {
            end_session();
        }
        self.end();
    }

    fn end(&self) {
        let forgotten = {
            let mut slot = self.lock();
            slot.ended = true;
            (slot.grant.take(), slot.end_session.take())
        };
        drop(forgotten);
        self.ended.notify_one();
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Owns a session's grant from the open check on. Dropping it ends the grant, so a session that loses a
/// create race, hits a cap or is never stored leaves none alive.
#[derive(Debug)]
pub struct GrantGuard {
    slot: Arc<GrantSlot>,
}

impl GrantGuard {
    /// A guard for a session that was just admitted, with the grant the platform gave it, if any.
    #[must_use]
    pub fn new(grant: Option<Arc<SessionGrant>>) -> Self {
        let slot = GrantSlot::default();
        slot.lock().grant = grant;
        Self {
            slot: Arc::new(slot),
        }
    }

    /// The slot, for the task that renews the grant.
    #[must_use]
    pub fn slot(&self) -> Arc<GrantSlot> {
        Arc::clone(&self.slot)
    }
}

impl Drop for GrantGuard {
    fn drop(&mut self) {
        self.slot.end();
    }
}

/// What a session can say about its grant.
#[derive(Debug, Clone)]
pub enum HeldGrant {
    /// The session was not opened through the platform's check, so it never has a grant.
    Never,
    /// It was, but holds no grant that can be exchanged now: the platform is away, or was when the session
    /// opened.
    NotNow,
    /// The grant to exchange.
    Live(Arc<SessionGrant>),
}

/// A session's place for its guard.
#[derive(Debug, Default)]
pub(crate) struct GrantHolder(Mutex<Holder>);

#[derive(Debug, Default)]
struct Holder {
    ended: bool,
    guard: Option<GrantGuard>,
}

impl GrantHolder {
    /// Takes `guard`; `end_session` runs when the platform refuses the person. A session that already
    /// ended drops the guard, which closes the grant.
    pub(crate) fn attach(&self, guard: GrantGuard, end_session: EndSession) {
        let mut holder = self.lock();
        if holder.ended {
            drop(holder);
            drop(guard);
            return;
        }
        let refused = {
            let mut slot = guard.slot.lock();
            if slot.refused {
                Some(end_session)
            } else {
                slot.end_session = Some(end_session);
                None
            }
        };
        let replaced = holder.guard.replace(guard);
        drop(holder);
        drop(replaced);
        if let Some(end_session) = refused {
            end_session();
        }
    }

    /// The session ended: its grant ends with it, and a guard that comes later is not kept.
    pub(crate) fn end(&self) {
        let guard = {
            let mut holder = self.lock();
            holder.ended = true;
            holder.guard.take()
        };
        drop(guard);
    }

    pub(crate) fn held(&self, now: Instant) -> HeldGrant {
        let holder = self.lock();
        match &holder.guard {
            None => HeldGrant::Never,
            Some(guard) => match guard.slot.current() {
                Some(grant) if grant.is_live(now) => HeldGrant::Live(grant),
                _ => HeldGrant::NotNow,
            },
        }
    }

    fn lock(&self) -> MutexGuard<'_, Holder> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Session {
    /// Gives this session the grant its open check brought. Ending the session, or dropping its last
    /// handle, ends the grant. When the platform later refuses the person, the session ends as an
    /// administrator would end it: its queries are cancelled and it takes no new statement.
    pub fn attach_grant(&self, guard: GrantGuard) {
        let state = Arc::downgrade(&self.state);
        let end_session = move || {
            if let Some(state) = state.upgrade() {
                let end = crate::sessions::End::Killed("access_ended");
                state
                    .runtime
                    .end_state(&state, crate::CancelReason::Admin, end);
            }
        };
        self.state.grant.attach(guard, Box::new(end_session));
    }

    /// The platform's grant this session holds now.
    #[must_use]
    pub fn held_grant(&self) -> HeldGrant {
        self.state.grant.held(Instant::now())
    }
}

#[cfg(test)]
mod tests;
