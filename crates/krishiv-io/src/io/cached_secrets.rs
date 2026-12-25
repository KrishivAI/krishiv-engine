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

/// Secrets resolved once per query, or once per interval with a [`SecretRefresh`]: another request
/// for the same reference costs no provider round trip. The plaintext stays in [`SecretString`]s
/// (zeroed on drop) and dies with the query's context.
#[derive(Debug)]
pub(super) struct CachedSecrets {
    inner: Arc<dyn SecretResolver>,
    refresh: Option<SecretRefresh>,
    resolved: Mutex<HashMap<CacheKey, Entry>>,
}

impl CachedSecrets {
    pub(super) fn new(inner: Arc<dyn SecretResolver>, refresh: Option<SecretRefresh>) -> Self {
        Self {
            inner,
            refresh,
            resolved: Mutex::new(HashMap::new()),
        }
    }

    fn entries(&self) -> MutexGuard<'_, HashMap<CacheKey, Entry>> {
        self.resolved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_fresh(&self, entry: &Entry) -> bool {
        self.refresh
            .is_none_or(|r| entry.checked.elapsed() < r.interval)
    }

    /// What a failed refresh of `old` leaves: the old value while the provider is only unavailable
    /// and `max_stale` allows it, else the error, with the value dropped. Requests that failed side
    /// by side count as one failure: only the first finds the entry as it was read.
    fn after_failure(
        &self,
        at: &CacheKey,
        old: &Entry,
        error: KrishivError,
    ) -> Result<SecretString> {
        let mut entries = self.entries();
        if error.error_class() == ErrorClass::KrishivSecretUnavailable
            && let Some(entry) = entries.get_mut(at)
        {
            if entry.checked != old.checked {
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
        }
        entries.remove(at);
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
            let old = self.entries().get(&at).cloned();
            if let Some(entry) = &old
                && self.is_fresh(entry)
            {
                return Ok(entry.value.clone());
            }
            // The age counts from before the request, so a slow provider adds nothing to it.
            let checked = Instant::now();
            match (self.inner.resolve(principal, scope, key).await, old) {
                (Ok(value), _) => {
                    let entry = Entry {
                        value: value.clone(),
                        checked,
                        failures: 0,
                    };
                    self.entries().insert(at, entry);
                    Ok(value)
                }
                (Err(error), Some(old)) => self.after_failure(&at, &old, error),
                (Err(error), None) => Err(error),
            }
        })
    }
}

#[cfg(test)]
mod tests;
