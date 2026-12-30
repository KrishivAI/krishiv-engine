// SPDX-License-Identifier: Apache-2.0
//! The rights of a running query: checked again between epochs, at the first epoch after a grant
//! change this process sees and at least every `krishiv.stream.authorizationInterval`.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::config::{ConfigValue, STREAM_AUTHORIZATION_INTERVAL};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{AccessPolicy, PolicyVersion};

use crate::session::SessionState;

/// The check a start of the query makes, made again. It holds the policy, the principal and what the start read,
/// never the session: a query must not keep its session alive.
pub(super) type Recheck =
    Box<dyn Fn() -> BoxFuture<'static, Result<(), KrishivError>> + Send + Sync>;

/// When the last check began, and the policy it saw.
#[derive(Clone, Copy)]
struct Checked {
    at: Instant,
    version: PolicyVersion,
}

/// What the driver asks before each epoch.
pub(super) struct Rights {
    policy: Arc<dyn AccessPolicy>,
    interval: Duration,
    recheck: Recheck,
    last: Mutex<Checked>,
}

impl Rights {
    /// The rights of a query of `state`. Made before the start's own check, so that a grant that
    /// changes during that check is seen by the first epoch.
    pub(super) fn of(state: &SessionState, recheck: Recheck) -> Self {
        let interval = state
            .runtime
            .config
            .get(&STREAM_AUTHORIZATION_INTERVAL)
            .and_then(ConfigValue::as_duration)
            .unwrap_or(Duration::from_secs(60));
        Self::new(Arc::clone(&state.policy), interval, recheck)
    }

    fn new(policy: Arc<dyn AccessPolicy>, interval: Duration, recheck: Recheck) -> Self {
        let last = Mutex::new(Checked {
            at: Instant::now(),
            version: policy.version(),
        });
        Self {
            policy,
            interval,
            recheck,
            last,
        }
    }

    /// Checks the rights when a check is due; an error is the one a new start would give.
    pub(super) async fn check(&self) -> Result<(), KrishivError> {
        // Read before the check: a change that lands during it makes the next epoch check again.
        let now = Checked {
            at: Instant::now(),
            version: self.policy.version(),
        };
        let last = *self.last.lock().unwrap_or_else(PoisonError::into_inner);
        if !due(last, now, self.interval) {
            return Ok(());
        }
        (self.recheck)().await?;
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = now;
        Ok(())
    }
}

/// Whether a check is due: the grants changed, or `interval` has passed (zero: always).
fn due(last: Checked, now: Checked, interval: Duration) -> bool {
    last.version != now.version || now.at.saturating_duration_since(last.at) >= interval
}

#[cfg(test)]
pub(super) mod tests;
