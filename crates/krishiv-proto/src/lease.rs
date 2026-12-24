// SPDX-License-Identifier: Apache-2.0
//! How long a leader may give orders.
//!
//! A leader's lease counts from the moment its last successful renewal was *sent*: the store cannot have started it
//! earlier. The leader stops [`STEP_DOWN`] after that moment by its own clock, before the store lets another node
//! take over.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::store::{MetaStore, STEP_DOWN, StoreError, Term};

/// How often a leader renews its lease.
const RENEW: Duration = Duration::from_millis(500);

/// The right to give orders, shared by all that send them.
#[derive(Clone, Debug)]
pub struct Lease {
    /// When the last successful renewal was sent; none for a leader without a store.
    sent: Option<Arc<Mutex<Instant>>>,
}

impl Lease {
    /// A lease that never ends, for a leader without a store.
    #[must_use]
    pub fn always() -> Self {
        Self { sent: None }
    }

    /// The lease of a campaign that was sent at `sent` and won.
    #[must_use]
    pub fn won(sent: Instant) -> Self {
        Self {
            sent: Some(Arc::new(Mutex::new(sent))),
        }
    }

    /// When the leader must stop if no renewal succeeds.
    fn until(&self) -> Option<Instant> {
        let sent = self.sent.as_ref()?;
        Some(*sent.lock().unwrap_or_else(PoisonError::into_inner) + STEP_DOWN)
    }

    /// Whether orders may still be given.
    #[must_use]
    pub fn holds(&self) -> bool {
        self.until().is_none_or(|until| Instant::now() < until)
    }

    /// Renews the lease until it is lost, and says why.
    pub async fn keep<S: MetaStore>(&self, store: &S, term: Term) -> String {
        let Some(last) = &self.sent else {
            return std::future::pending().await;
        };
        let mut problem = String::from("no renewal was tried");
        while let Some(until) = self.until() {
            if Instant::now() >= until {
                break;
            }
            let sent = Instant::now();
            match tokio::time::timeout_at(until.into(), store.renew(term)).await {
                Ok(Ok(())) => *last.lock().unwrap_or_else(PoisonError::into_inner) = sent,
                Ok(Err(StoreError::Deposed)) => return StoreError::Deposed.to_string(),
                Ok(Err(e)) => problem = e.to_string(),
                Err(_) => break,
            }
            tokio::time::sleep(RENEW).await;
        }
        format!("the lease could not be renewed: {problem}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lease_counts_from_the_moment_its_renewal_was_sent() {
        assert!(Lease::always().holds());
        assert!(Lease::won(Instant::now()).holds());
        let old = Instant::now().checked_sub(STEP_DOWN);
        assert!(old.is_some_and(|sent| !Lease::won(sent).holds()));
    }
}
