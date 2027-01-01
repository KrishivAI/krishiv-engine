// SPDX-License-Identifier: Apache-2.0
//! `CachedSecrets`, the secrets one query has resolved, and `SecretRefresh`, when it asks for
//! them again: a long streaming read sees a rotated value and loses a revoked one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::Principal;
use krishiv_common::error::{ErrorClass, KrishivError, KrishivInsufficientPermissions};
use krishiv_common::secret::SecretString;
use tokio::time::Instant;

use super::SecretResolver;
use crate::Result;

/// When a query asks for a secret it already has again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretRefresh {
    /// The oldest a value gets before the resolver is asked again (`krishiv.secrets.refreshInterval`).
    pub interval: Duration,
    /// How many refreshes in a row may fail with `KRISHIV_SECRET_UNAVAILABLE` while the old value
    /// is still used (`krishiv.secrets.maxStaleIntervals`); 0 keeps no old value.
    pub max_stale: u32,
}

/// `(principal, scope, key)`: a value resolved for one principal is never answered to another.
type CacheKey = (String, String, String);

#[derive(Debug, Clone)]
struct Entry {
    value: SecretString,
    /// When the resolver was last asked (it may have failed).
    checked: Instant,
    /// Refreshes in a row that failed.
    failures: u32,
}

/// What is known of one reference.
#[derive(Debug, Default)]
struct Slot {
    /// The value held, if any.
    entry: Option<Entry>,
    /// The number up to which answers are decided: that of the request that gave `entry`, or, once a
    /// refusal dropped it, one above every request begun until then.
    settled: u64,
}

#[derive(Debug, Default)]
struct State {
    /// Requests begun so far; each takes the next number.
    begun: u64,
    slots: HashMap<CacheKey, Slot>,
}

/// Secrets resolved once per query, or once per interval with a [`SecretRefresh`]: another request
/// for the same reference costs no provider round trip. The plaintext stays in [`SecretString`]s
/// (zeroed on drop) and dies with the query's context.
///
/// Requests for one reference may run side by side and end in any order, and the order they began in
/// does not say which one the provider served last. So a value never replaces one from a request that
/// began later, and a refusal (no `USAGE`, no such key) always counts: it drops the value held, and
/// every request begun before it arrived asks again.
#[derive(Debug)]
pub(super) struct CachedSecrets {
    inner: Arc<dyn SecretResolver>,
    refresh: Option<SecretRefresh>,
    state: Mutex<State>,
}

impl CachedSecrets {
    pub(super) fn new(inner: Arc<dyn SecretResolver>, refresh: Option<SecretRefresh>) -> Self {
        Self {
            inner,
            refresh,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_fresh(&self, entry: &Entry) -> bool {
        self.refresh
            .is_none_or(|r| entry.checked.elapsed() < r.interval)
    }

    /// Keeps the value request `request` got, and answers it. When a request that began later has
    /// decided, its value is the answer; `None` when the value was dropped, so the caller asks again.
    fn after_success(
        &self,
        at: &CacheKey,
        request: u64,
        checked: Instant,
        value: SecretString,
    ) -> Option<SecretString> {
        let mut state = self.state();
        let slot = state.slots.entry(at.clone()).or_default();
        if slot.settled > request {
            return slot.entry.as_ref().map(|e| e.value.clone());
        }
        slot.settled = request;
        slot.entry = Some(Entry {
            value: value.clone(),
            checked,
            failures: 0,
        });
        Some(value)
    }

    /// What the failure of request `request` leaves: the value held while the provider is only
    /// unavailable and `max_stale` allows it, else the error, with the value dropped. Any other error
    /// counts even when a request that began later succeeded (see [`CachedSecrets`]). `seen` is when
    /// the value held at the request's start was checked: requests that failed side by side count as
    /// one failure, since only the first finds it unchanged.
    fn after_failure(
        &self,
        at: &CacheKey,
        request: u64,
        seen: Option<Instant>,
        error: KrishivError,
    ) -> Result<SecretString> {
        let mut state = self.state();
        if error.error_class() != ErrorClass::KrishivSecretUnavailable {
            // A number of its own: every request begun so far is below it, the next one above.
            state.begun += 1;
            let settled = state.begun;
            let slot = state.slots.entry(at.clone()).or_default();
            slot.settled = settled;
            slot.entry = None;
            return Err(error);
        }
        // An unavailable provider said nothing about the value, so an older answer still counts.
        let slot = state.slots.entry(at.clone()).or_default();
        let Some(entry) = &mut slot.entry else {
            return Err(error);
        };
        if slot.settled > request || seen != Some(entry.checked) {
            return Ok(entry.value.clone());
        }
        let failures = entry.failures.saturating_add(1);
        if failures <= self.refresh.map_or(0, |r| r.max_stale) {
            entry.failures = failures;
            entry.checked = Instant::now();
            tracing::warn!(
                target: "krishiv::secrets",
                scope = %at.1,
                failures,
                "a secret could not be read again; the query keeps the value it has"
            );
            return Ok(entry.value.clone());
        }
        slot.settled = request;
        slot.entry = None;
        Err(error)
    }
}

impl SecretResolver for CachedSecrets {
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        scope: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, Result<SecretString>> {
        Box::pin(async move {
            // A context nobody told who it acts for resolves nothing: fail closed.
            if principal.is_unset() {
                return Err(KrishivInsufficientPermissions {
                    principal: "(none)".to_owned(),
                    privilege: "USAGE".to_owned(),
                    securable: format!("SECRET {scope}"),
                }
                .into());
            }
            let at = (principal.id(), scope.to_owned(), key.to_owned());
            loop {
                let (request, seen) = {
                    let mut state = self.state();
                    let held = state.slots.get(&at).and_then(|s| s.entry.as_ref());
                    if let Some(entry) = held
                        && self.is_fresh(entry)
                    {
                        return Ok(entry.value.clone());
                    }
                    let seen = held.map(|e| e.checked);
                    state.begun += 1;
                    (state.begun, seen)
                };
                // The age counts from before the request, so a slow provider adds nothing to it.
                let checked = Instant::now();
                match self.inner.resolve(principal, scope, key).await {
                    Ok(value) => {
                        if let Some(value) = self.after_success(&at, request, checked, value) {
                            return Ok(value);
                        }
                    }
                    Err(error) => return self.after_failure(&at, request, seen, error),
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
