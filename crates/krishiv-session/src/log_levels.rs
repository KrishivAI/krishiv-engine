// SPDX-License-Identifier: Apache-2.0
//! Log level of one session or tenant, raised while the server runs (OB8). The admin API writes
//! this table and the JSON log layer (`logging`) reads it. A raise ends by itself after at most
//! [`MAX_RAISE`].

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The longest a raise lasts.
pub const MAX_RAISE: Duration = Duration::from_secs(2 * 60 * 60);

/// Whose events a raise covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogScope {
    /// One session, by its `system.queries` id.
    Session(String),
    /// Every session of one tenant.
    Tenant(String),
}

/// The raises in force. One table per process: [`table`].
#[derive(Debug, Default)]
pub struct LogLevels {
    raised: Mutex<Vec<(LogScope, Instant)>>,
    count: AtomicUsize,
    /// Set once a layer that reads the table is installed.
    read: AtomicBool,
}

/// The process's table.
pub fn table() -> &'static LogLevels {
    static TABLE: std::sync::LazyLock<LogLevels> = std::sync::LazyLock::new(LogLevels::default);
    &TABLE
}

impl LogLevels {
    /// Raises `scope` to `DEBUG` until `now + lasts`, cut to [`MAX_RAISE`]; a zero `lasts`
    /// ends the raise. Returns how long it lasts.
    pub fn set(&self, scope: LogScope, lasts: Duration, now: Instant) -> Duration {
        let lasts = lasts.min(MAX_RAISE);
        let mut raised = self.raised.lock().unwrap_or_else(PoisonError::into_inner);
        raised.retain(|(s, until)| *s != scope && *until > now);
        if !lasts.is_zero() {
            raised.push((scope, now + lasts));
        }
        self.count.store(raised.len(), Ordering::Release);
        lasts
    }

    /// Whether any raise may be in force: the cheap check before [`Self::raised`].
    #[must_use]
    pub fn any(&self) -> bool {
        self.count.load(Ordering::Acquire) > 0
    }

    /// Whether an event of this session or tenant is under a raise at `now`.
    #[must_use]
    pub fn raised(&self, session_id: Option<&str>, tenant: Option<&str>, now: Instant) -> bool {
        let raised = self.raised.lock().unwrap_or_else(PoisonError::into_inner);
        raised.iter().any(|(scope, until)| {
            *until > now
                && match scope {
                    LogScope::Session(s) => session_id == Some(s),
                    LogScope::Tenant(t) => tenant == Some(t),
                }
        })
    }

    /// Records that this process writes the raised events somewhere.
    pub fn mark_read(&self) {
        self.read.store(true, Ordering::Release);
    }

    /// Whether a raise would write anything: the structured logs are installed.
    #[must_use]
    pub fn is_read(&self) -> bool {
        self.read.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_raise_covers_its_scope_until_it_ends_and_at_most_two_hours() {
        let t = LogLevels::default();
        let t0 = Instant::now();
        assert!(!t.any());
        let day = Duration::from_secs(86_400);
        assert_eq!(t.set(LogScope::Tenant("a".into()), day, t0), MAX_RAISE);
        assert!(t.raised(Some("s1"), Some("a"), t0));
        assert!(
            !t.raised(Some("a"), Some("b"), t0),
            "a tenant name is no session id"
        );
        assert!(!t.raised(Some("s1"), Some("a"), t0 + MAX_RAISE));
        t.set(LogScope::Session("s1".into()), Duration::from_secs(60), t0);
        t.set(LogScope::Tenant("a".into()), Duration::ZERO, t0);
        assert!(t.raised(Some("s1"), None, t0));
        assert!(!t.raised(Some("s2"), Some("a"), t0));
        t.set(LogScope::Session("s1".into()), Duration::ZERO, t0);
        assert!(!t.any());
    }
}
