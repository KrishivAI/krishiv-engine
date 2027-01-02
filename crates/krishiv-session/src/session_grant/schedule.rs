// SPDX-License-Identifier: Apache-2.0
//! When a session's grant is renewed or its open check asked again, and what the answer does.

use std::time::{Duration, Instant};

use super::{GrantDenial, GrantError};

/// How long after an answer the grant is renewed (a grant lasts 10 minutes).
const RENEW_EVERY: Duration = Duration::from_secs(3 * 60);

/// How long after an unusable answer a renewal is tried again.
const RETRY_EVERY: Duration = Duration::from_secs(30);

/// How long after its last renewal a grant may still be renewed.
const RENEWABLE_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// How long a session opened with a program's certificate goes on without one successful check.
const CERTIFICATE_UNCHECKED_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// How often in a row a repeated open check may answer "unknown" before the session ends.
const MAX_UNKNOWN: u32 = 4;

/// Until when, and how often, a session that lost its grant asks again at first.
const PROBE_AT_FIRST: (Duration, Duration) =
    (Duration::from_secs(10 * 60), Duration::from_secs(30));

/// How often after that.
const PROBE_LATER: Duration = Duration::from_secs(5 * 60);

/// What to ask the platform next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ask {
    /// Renew the grant held.
    Renew,
    /// Ask the open check again, for the same server session id.
    Probe,
}

/// Why a session has to end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndReason {
    /// The person may not use this compute any more.
    NotAllowed,
    /// The platform keeps answering that it does not know the session, so the engine cannot tell whether the
    /// person is still allowed.
    Unknown,
    /// A certificate session without a successful check for 24 hours.
    Unchecked,
}

impl EndReason {
    /// The word in the audit record.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotAllowed => "not_allowed",
            Self::Unknown => "unknown_session",
            Self::Unchecked => "unchecked",
        }
    }
}

/// What an answer does to the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// It goes on, with the grant it holds now, if any.
    GoOn,
    /// It goes on, and the grant it held is gone.
    ForgetGrant,
    /// It ends.
    End(EndReason),
}

/// The grant's clock (module docs). `jitter` arguments are in `0.0..=1.0` and move a wait by up to a tenth
/// either way, so that sessions opened together do not ask together.
#[derive(Debug)]
pub struct GrantSchedule {
    certificate: bool,
    /// The last answer that allowed the person.
    checked: Instant,
    /// Since when the session holds no grant it may renew; `None` while it holds one.
    without: Option<Instant>,
    /// "Unknown" answers to the repeated open check since the last one that allowed the person.
    unknown: u32,
    next: Instant,
}

impl GrantSchedule {
    /// The schedule of a session admitted at `now`, with a grant or without. `certificate`: it was opened
    /// with a program's certificate, so no token of its own ever ends it.
    #[must_use]
    pub fn new(certificate: bool, has_grant: bool, now: Instant, jitter: f64) -> Self {
        let mut schedule = Self {
            certificate,
            checked: now,
            without: None,
            unknown: 0,
            next: now,
        };
        if has_grant {
            schedule.next = now + jittered(RENEW_EVERY, jitter);
        } else {
            schedule.probe_from(now, jitter);
        }
        schedule
    }

    /// Asks at `now` instead of after the first wait: the session opened on an answer kept from another open.
    pub fn ask_now(&mut self, now: Instant) {
        self.next = now;
    }

    /// When to ask next.
    #[must_use]
    pub fn next(&self) -> Instant {
        self.next
    }

    /// What to ask then.
    #[must_use]
    pub fn ask(&self) -> Ask {
        if self.without.is_none() {
            Ask::Renew
        } else {
            Ask::Probe
        }
    }

    /// Takes the answer to [`Self::ask`], which arrived at `now`: `Ok(true)` allowed with a grant, `Ok(false)`
    /// allowed without one.
    #[must_use]
    pub fn answered(
        &mut self,
        answer: Result<bool, GrantError>,
        now: Instant,
        jitter: f64,
    ) -> Next {
        match answer {
            Ok(with_grant) => {
                self.checked = now;
                self.unknown = 0;
                if with_grant {
                    self.without = None;
                    self.next = now + jittered(RENEW_EVERY, jitter);
                    return Next::GoOn;
                }
                self.lost_or_waiting(now, jitter)
            }
            Err(GrantError::Denied(GrantDenial::NotAllowed)) => Next::End(EndReason::NotAllowed),
            Err(GrantError::Denied(GrantDenial::Unknown)) => {
                if self.without.is_some() {
                    self.unknown += 1;
                    if self.unknown >= MAX_UNKNOWN {
                        return Next::End(EndReason::Unknown);
                    }
                    self.next = now + jittered(RETRY_EVERY, jitter);
                    return Next::GoOn;
                }
                self.lost_or_waiting(now, jitter)
            }
            Err(GrantError::Away) => {
                if self.certificate && now - self.checked >= CERTIFICATE_UNCHECKED_FOR {
                    return Next::End(EndReason::Unchecked);
                }
                // `checked` is the last renewal while a grant is held.
                if self.without.is_none() && now - self.checked < RENEWABLE_FOR {
                    self.next = now + jittered(RETRY_EVERY, jitter);
                    return Next::GoOn;
                }
                self.lost_or_waiting(now, jitter)
            }
        }
    }

    /// Goes on without a grant: starts asking the open check when one was held until now.
    fn lost_or_waiting(&mut self, now: Instant, jitter: f64) -> Next {
        if self.without.is_none() {
            self.probe_from(now, jitter);
            return Next::ForgetGrant;
        }
        self.wait_for_probe(now, jitter);
        Next::GoOn
    }

    fn probe_from(&mut self, now: Instant, jitter: f64) {
        self.without = Some(now);
        self.unknown = 0;
        self.wait_for_probe(now, jitter);
    }

    fn wait_for_probe(&mut self, now: Instant, jitter: f64) {
        let waited = now - self.without.unwrap_or(now);
        let (at_first, often) = PROBE_AT_FIRST;
        let every = if waited < at_first {
            often
        } else {
            PROBE_LATER
        };
        self.next = now + jittered(every, jitter);
        // A certificate session is not left unchecked for longer than it may be.
        if self.certificate {
            let last = self.checked + CERTIFICATE_UNCHECKED_FOR;
            if last > now {
                self.next = self.next.min(last);
            }
        }
    }
}

/// `wait`, moved by up to a tenth either way.
fn jittered(wait: Duration, jitter: f64) -> Duration {
    wait.mul_f64(0.9 + 0.2 * jitter.clamp(0.0, 1.0))
}
