// SPDX-License-Identifier: Apache-2.0
//! The cap on concurrent `AnalyzePlan` requests per principal (audit F-32, threat T-D11).
//!
//! Analysis does not take a slot of the workload admission controller: a client that asks for a
//! schema while its own execution holds the last slot of its resource group would wait for itself.
//! It has its own cap instead, and a request over it waits. [`MAX_WAITING`] requests of a principal
//! can wait; one more is refused as unavailable, which clients retry.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

/// The requests of one principal that can wait for a slot.
const MAX_WAITING: usize = 64;

/// Tenant and principal.
type PrincipalKey = (Option<String>, String);

#[derive(Debug)]
pub(crate) struct AnalysisGate {
    limit: usize,
    /// One semaphore per tenant and principal that has a request running or waiting.
    principals: Mutex<HashMap<PrincipalKey, Arc<Semaphore>>>,
}

impl AnalysisGate {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit: limit.clamp(1, Semaphore::MAX_PERMITS),
            principals: Mutex::default(),
        }
    }

    /// Waits for one of `principal`'s slots. Dropping the future or the permit gives it up.
    /// One name in two tenants is two principals.
    pub(crate) async fn admit(
        &self,
        tenant: Option<&str>,
        principal: String,
    ) -> Result<OwnedSemaphorePermit, Status> {
        let slots = {
            let mut principals = self
                .principals
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // A permit and a waiter each hold the semaphore: one that only the map holds is idle.
            principals.retain(|_, s| Arc::strong_count(s) > 1);
            let slots = principals
                .entry((tenant.map(str::to_owned), principal))
                .or_insert_with(|| Arc::new(Semaphore::new(self.limit)));
            // The map's own hold, then one for each request running or waiting.
            if Arc::strong_count(slots) > self.limit.saturating_add(MAX_WAITING) {
                return Err(Status::unavailable(
                    "too many AnalyzePlan requests of this principal are waiting; retry later",
                ));
            }
            Arc::clone(slots)
        };
        // Fails only for a closed semaphore, and none is ever closed.
        slots
            .acquire_owned()
            .await
            .map_err(|_| Status::internal("the analysis gate is closed"))
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Waker};

    use super::{AnalysisGate, MAX_WAITING};

    fn ready<F: Future>(f: F) -> Option<F::Output> {
        match pin!(f).poll(&mut Context::from_waker(Waker::noop())) {
            std::task::Poll::Ready(v) => Some(v),
            std::task::Poll::Pending => None,
        }
    }

    #[test]
    fn a_principal_waits_over_its_cap_and_others_do_not() {
        let gate = AnalysisGate::new(2);
        let first = ready(gate.admit(None, "a".into())).expect("free");
        let _second = ready(gate.admit(None, "a".into())).expect("free");
        assert!(
            ready(gate.admit(None, "a".into())).is_none(),
            "over the cap"
        );
        assert!(
            ready(gate.admit(None, "b".into())).is_some(),
            "another principal"
        );
        drop(first);
        assert!(
            ready(gate.admit(None, "a".into())).is_some(),
            "a slot came back"
        );
    }

    #[test]
    fn a_principal_has_a_bounded_number_of_waiters() {
        let gate = AnalysisGate::new(1);
        let held = ready(gate.admit(None, "a".into()))
            .expect("free")
            .expect("open");
        let mut cx = Context::from_waker(Waker::noop());
        let mut waiting: Vec<_> = (0..MAX_WAITING)
            .map(|_| Box::pin(gate.admit(None, "a".into())))
            .collect();
        for w in &mut waiting {
            assert!(w.as_mut().poll(&mut cx).is_pending());
        }
        let refused = ready(gate.admit(None, "a".into())).expect("not waiting");
        assert_eq!(refused.expect_err("full").code(), tonic::Code::Unavailable);
        waiting.pop();
        assert!(ready(gate.admit(None, "a".into())).is_none(), "waits again");
        drop(held);
    }

    #[test]
    fn one_name_in_two_tenants_has_two_caps() {
        let gate = AnalysisGate::new(1);
        let _held = ready(gate.admit(Some("x"), "a".into())).expect("free");
        assert!(ready(gate.admit(Some("y"), "a".into())).is_some());
        assert!(ready(gate.admit(None, "a".into())).is_some());
    }

    #[test]
    fn idle_principals_are_forgotten() {
        let gate = AnalysisGate::new(1);
        for i in 0..100 {
            drop(ready(gate.admit(None, format!("p{i}"))).expect("free"));
        }
        assert_eq!(gate.principals.lock().expect("lock").len(), 1);
    }
}
