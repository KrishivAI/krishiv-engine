// SPDX-License-Identifier: Apache-2.0
//! How many requests one principal may send to `/mcp`: at a time, and in a minute.
//!
//! The table holds only callers whose token passed, so a stranger cannot fill it. Several tokens of
//! one principal share the principal's limits; the per-token limit comes on top of them.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

const MINUTE: Duration = Duration::from_secs(60);

/// The request was over a limit; the caller may try again after this many seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OverLimit {
    pub(super) retry_after: u64,
}

/// The requests of the last minute, oldest first.
#[derive(Debug, Default)]
struct Window(VecDeque<Instant>);

impl Window {
    fn forget_old(&mut self, now: Instant) {
        while (self.0.front()).is_some_and(|at| now.saturating_duration_since(*at) >= MINUTE) {
            self.0.pop_front();
        }
    }

    /// Whether one more request fits under `limit`.
    fn check(&mut self, limit: u64, now: Instant) -> Result<(), OverLimit> {
        self.forget_old(now);
        if u64::try_from(self.0.len()).unwrap_or(u64::MAX) < limit {
            return Ok(());
        }
        let wait = self.0.front().map_or(MINUTE, |oldest| {
            MINUTE.saturating_sub(now.saturating_duration_since(*oldest))
        });
        Err(OverLimit {
            // Rounded up: a caller that waits exactly this long gets in.
            retry_after: wait.as_secs() + u64::from(wait.subsec_nanos() > 0),
        })
    }
}

#[derive(Debug, Default)]
struct Principal {
    running: u64,
    window: Window,
}

#[derive(Debug)]
struct Token {
    window: Window,
    /// The token's `exp`, in Unix seconds.
    expires_at: u64,
}

#[derive(Debug, Default)]
struct Table {
    principals: HashMap<String, Principal>,
    /// By principal and token id.
    tokens: HashMap<(String, String), Token>,
    /// When entries that no longer count were last dropped.
    swept: Option<Instant>,
}

impl Table {
    /// Drops expired tokens and principals with no request running or in the last minute. Runs at
    /// most once a minute, so a request does not walk the table each time.
    fn sweep(&mut self, now: Instant, unix_now: u64) {
        if (self.swept).is_some_and(|at| now.saturating_duration_since(at) < MINUTE) {
            return;
        }
        self.swept = Some(now);
        self.tokens.retain(|_, token| token.expires_at > unix_now);
        self.principals.retain(|_, principal| {
            principal.window.forget_old(now);
            principal.running > 0 || !principal.window.0.is_empty()
        });
    }
}

/// The request limits of `/mcp`.
#[derive(Debug)]
pub(super) struct Limiter {
    concurrent: u64,
    per_minute: u64,
    per_token: Option<u64>,
    table: Mutex<Table>,
}

/// One admitted request: it counts as running until this is dropped.
#[derive(Debug)]
pub(super) struct Running {
    limiter: Arc<Limiter>,
    principal: String,
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(principal) = self.limiter.table().principals.get_mut(&self.principal) {
            principal.running = principal.running.saturating_sub(1);
        }
    }
}

impl Limiter {
    pub(super) fn new(concurrent: u64, per_minute: u64, per_token: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            concurrent,
            per_minute,
            per_token,
            table: Mutex::default(),
        })
    }

    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Admits one request of `principal`, sent with the token `token_id` that ends at `expires_at`.
    /// A refused request counts against no limit.
    pub(super) fn admit(
        self: &Arc<Self>,
        principal: &str,
        token_id: &str,
        expires_at: u64,
        now: Instant,
        unix_now: u64,
    ) -> Result<Running, OverLimit> {
        let mut guard = self.table();
        let table = &mut *guard;
        table.sweep(now, unix_now);
        let entry = table.principals.entry(principal.to_owned()).or_default();
        if entry.running >= self.concurrent {
            return Err(OverLimit { retry_after: 1 });
        }
        entry.window.check(self.per_minute, now)?;
        if let Some(limit) = self.per_token {
            let key = (principal.to_owned(), token_id.to_owned());
            let token = table.tokens.entry(key).or_insert_with(|| Token {
                window: Window::default(),
                expires_at,
            });
            token.window.check(limit, now)?;
            token.window.0.push_back(now);
        }
        entry.window.0.push_back(now);
        entry.running += 1;
        Ok(Running {
            limiter: Arc::clone(self),
            principal: principal.to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXP: u64 = 1_900;
    const UNIX: u64 = 1_000;

    fn admit(
        limiter: &Arc<Limiter>,
        who: &str,
        jti: &str,
        at: Instant,
    ) -> Result<Running, OverLimit> {
        limiter.admit(who, jti, EXP, at, UNIX)
    }

    #[test]
    fn a_principal_has_a_number_of_running_requests_over_all_its_tokens() {
        let limiter = Limiter::new(2, 100, None);
        let now = Instant::now();
        let first = admit(&limiter, "ann", "t1", now).expect("first");
        let _second = admit(&limiter, "ann", "t2", now).expect("second");
        assert_eq!(
            admit(&limiter, "ann", "t3", now).unwrap_err(),
            OverLimit { retry_after: 1 }
        );
        let _other = admit(&limiter, "bob", "t4", now).expect("another principal");
        drop(first);
        let _third = admit(&limiter, "ann", "t3", now).expect("one has ended");
    }

    #[test]
    fn a_principal_has_a_number_of_requests_in_any_minute() {
        let limiter = Limiter::new(9, 2, None);
        let start = Instant::now();
        drop(admit(&limiter, "ann", "t1", start).expect("first"));
        drop(admit(&limiter, "ann", "t2", start + Duration::from_secs(30)).expect("second"));
        let over = admit(&limiter, "ann", "t3", start + Duration::from_millis(59_500));
        assert_eq!(over.unwrap_err(), OverLimit { retry_after: 1 });
        // The first request is a minute old; the refused one did not count.
        drop(admit(&limiter, "ann", "t3", start + MINUTE).expect("the window moved"));
        let over = admit(&limiter, "ann", "t3", start + MINUTE);
        assert_eq!(over.unwrap_err(), OverLimit { retry_after: 30 });
    }

    #[test]
    fn the_token_limit_comes_on_top_of_the_principals() {
        let limiter = Limiter::new(9, 3, Some(1));
        let now = Instant::now();
        drop(admit(&limiter, "ann", "t1", now).expect("t1"));
        admit(&limiter, "ann", "t1", now).expect_err("t1 again");
        drop(admit(&limiter, "ann", "t2", now).expect("t2"));
        drop(admit(&limiter, "ann", "t3", now).expect("t3"));
        admit(&limiter, "ann", "t4", now).expect_err("a new token buys no more requests");
    }

    #[test]
    fn entries_leave_when_they_no_longer_count() {
        let limiter = Limiter::new(9, 9, Some(9));
        let start = Instant::now();
        let running = admit(&limiter, "ann", "t1", start).expect("ann");
        drop(admit(&limiter, "bob", "t2", start).expect("bob"));
        let later = start + MINUTE;
        drop(
            limiter
                .admit("cat", "t3", EXP + 900, later, EXP)
                .expect("cat"),
        );
        {
            let table = limiter.table();
            assert!(table.principals.contains_key("ann"), "still running");
            assert!(!table.principals.contains_key("bob"));
            assert_eq!(table.tokens.len(), 1, "t1 and t2 have expired");
        }
        drop(running);
    }
}
