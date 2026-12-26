// SPDX-License-Identifier: Apache-2.0
//! When a running query's rights are checked again.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use futures::FutureExt as _;
use futures::executor::block_on;
use krishiv_plan::analyzer::{AccessDecision, Principal, Privilege, Securable};

use super::*;
use crate::partitions::internal;

/// A policy whose version the test moves, and whether the query still has its rights.
#[derive(Default)]
pub(in crate::stream) struct Gate {
    version: AtomicU64,
    lost: AtomicBool,
    asked: AtomicU64,
}

impl Gate {
    /// Takes the rights away and moves the policy's version, as a revoke does.
    pub(in crate::stream) fn revoke(&self) {
        self.lost.store(true, Ordering::SeqCst);
        self.touch();
    }

    fn touch(&self) {
        self.version.fetch_add(1, Ordering::SeqCst);
    }

    fn asked(&self) -> u64 {
        self.asked.load(Ordering::SeqCst)
    }

    pub(in crate::stream) fn rights(self: &Arc<Self>, interval: Duration) -> Rights {
        let gate = Arc::clone(self);
        let recheck: Recheck = Box::new(move || {
            gate.asked.fetch_add(1, Ordering::SeqCst);
            let lost = gate.lost.load(Ordering::SeqCst);
            async move {
                if lost {
                    return Err(internal("the right is gone".to_owned()));
                }
                Ok(())
            }
            .boxed()
        });
        Rights::new(Arc::clone(self) as Arc<dyn AccessPolicy>, interval, recheck)
    }
}

impl AccessPolicy for Gate {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(self.version.load(Ordering::SeqCst))
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        std::future::ready(Ok(AccessDecision::Allow)).boxed()
    }
}

const HOUR: Duration = Duration::from_secs(3_600);

#[test]
fn a_check_is_due_after_the_interval_or_a_grant_change() {
    let at = Instant::now();
    let checked = |secs, version| Checked {
        at: at + Duration::from_secs(secs),
        version: PolicyVersion(version),
    };
    let minute = Duration::from_secs(60);
    assert!(!due(checked(0, 1), checked(59, 1), minute));
    assert!(due(checked(0, 1), checked(60, 1), minute));
    assert!(due(checked(0, 1), checked(0, 2), minute));
    assert!(due(checked(0, 1), checked(0, 1), Duration::ZERO));
}

#[test]
fn a_grant_change_is_checked_once() {
    let gate = Arc::new(Gate::default());
    let rights = gate.rights(HOUR);
    block_on(rights.check()).unwrap();
    assert_eq!(gate.asked(), 0, "the start has just checked");
    gate.touch();
    block_on(rights.check()).unwrap();
    block_on(rights.check()).unwrap();
    assert_eq!(gate.asked(), 1);
}

#[test]
fn a_zero_interval_checks_before_every_epoch() {
    let gate = Arc::new(Gate::default());
    let rights = gate.rights(Duration::ZERO);
    for _ in 0..3 {
        block_on(rights.check()).unwrap();
    }
    assert_eq!(gate.asked(), 3);
}

#[test]
fn a_lost_right_stays_an_error() {
    let gate = Arc::new(Gate::default());
    let rights = gate.rights(HOUR);
    gate.revoke();
    for _ in 0..2 {
        let e = block_on(rights.check()).unwrap_err();
        assert!(e.message().contains("the right is gone"), "{e}");
    }
    assert_eq!(gate.asked(), 2);
}

#[test]
fn a_change_during_a_check_is_checked_again() {
    let gate = Arc::new(Gate::default());
    let seen = Arc::new(AtomicU64::new(0));
    let (changes, count) = (Arc::clone(&gate), Arc::clone(&seen));
    let recheck: Recheck = Box::new(move || {
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            changes.touch();
        }
        std::future::ready(Ok(())).boxed()
    });
    let rights = Rights::new(Arc::clone(&gate) as Arc<dyn AccessPolicy>, HOUR, recheck);
    gate.touch();
    for _ in 0..3 {
        block_on(rights.check()).unwrap();
    }
    assert_eq!(seen.load(Ordering::SeqCst), 2);
}
