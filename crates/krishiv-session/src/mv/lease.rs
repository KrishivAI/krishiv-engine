// SPDX-License-Identifier: Apache-2.0
//! The lease of the refresh schedule: of the servers over one [`MvStore`], one runs `REFRESH EVERY`.
//!
//! Without it, two schedules start the same refresh at the same time and fence each other. It saves that
//! work and nothing more: nobody waits for it, a refresh that is running when the lease is lost goes on,
//! and what may be committed is decided by the refresh's own fencing, never by the lease.

use krishiv_common::error::KrishivError;

use crate::mv::store::MvStore;

/// How long a lease lasts without a renewal: another server takes over that long after a crash.
const LENGTH_US: i64 = 30_000_000;

/// One schedule's side of the lease.
pub(super) struct Lease {
    holder: String,
    until_us: Option<i64>,
}

impl Lease {
    pub(super) fn new() -> Self {
        Self {
            holder: crate::session::job_uuid(),
            until_us: None,
        }
    }

    /// Whether this schedule is the one that starts refreshes at `now_us`. Asks the store only when less
    /// than half of the lease is left, or when there is none.
    pub(super) fn hold(&mut self, store: &dyn MvStore, now_us: i64) -> Result<bool, KrishivError> {
        // More than a whole lease is left when the clock was set back.
        let fresh = LENGTH_US / 2..=LENGTH_US;
        if self
            .until_us
            .is_some_and(|until| fresh.contains(&until.saturating_sub(now_us)))
        {
            return Ok(true);
        }
        let held = store.lease_schedule(&self.holder, now_us, LENGTH_US)?;
        self.until_us = held.then(|| now_us.saturating_add(LENGTH_US));
        Ok(held)
    }

    /// Lets another schedule start at once.
    pub(super) fn release(&mut self, store: &dyn MvStore, now_us: i64) {
        if self.until_us.take().is_some()
            && let Err(e) = store.lease_schedule(&self.holder, now_us, 0)
        {
            tracing::warn!(target: "krishiv::mv", error = %e,
                "cannot give up the schedule of materialized views; another server takes it over later");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mv::store::MemoryMvStore;

    #[test]
    fn one_schedule_holds_the_lease_until_it_ends_or_is_given_up() {
        let store = MemoryMvStore::new();
        let (mut one, mut two) = (Lease::new(), Lease::new());
        assert!(one.hold(&store, 0).unwrap());
        assert!(!two.hold(&store, 1).unwrap());
        // Renewed in its second half, so it outlasts its first end.
        assert!(one.hold(&store, LENGTH_US / 2 + 1).unwrap());
        assert!(!two.hold(&store, LENGTH_US + 1).unwrap());
        // `one` crashed: the lease runs out.
        let later = 2 * LENGTH_US;
        assert!(two.hold(&store, later).unwrap());
        assert!(!one.hold(&store, later + 1).unwrap());
        // One that has no lease gives none up.
        one.release(&store, later + 2);
        assert!(!one.hold(&store, later + 3).unwrap());
        two.release(&store, later + 4);
        assert!(one.hold(&store, later + 4).unwrap());
    }

    #[test]
    fn a_clock_that_was_set_back_does_not_keep_a_lease() {
        let store = MemoryMvStore::new();
        let (mut one, mut two) = (Lease::new(), Lease::new());
        let hour = 3_600_000_000;
        assert!(one.hold(&store, hour).unwrap());
        // Two servers that read the clock at almost the same time.
        assert!(!two.hold(&store, hour - 1).unwrap());
        assert!(two.hold(&store, 0).unwrap());
        assert!(!one.hold(&store, 1).unwrap());
    }
}
