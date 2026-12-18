// SPDX-License-Identifier: Apache-2.0
//! The bound on result reads in progress per caller (rev-f1 round 2, finding 2): a chunk or a
//! JSON answer is served under a [`ReadPermit`], and past [`StatementConfig::max_reads_per_caller`]
//! permits the caller's next read answers `429 KRISHIV_STATEMENT_TOO_MANY_READS`. A permit lives
//! as long as the answer's body, so a client that opens reads and never consumes them holds
//! at most that many open files and pieces, never whole chunks.
//!
//! [`StatementConfig::max_reads_per_caller`]: super::StatementConfig::max_reads_per_caller

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use krishiv_common::error::{KrishivError, KrishivStatementTooManyReads};

use crate::auth::SessionOwner;

type Counts = Arc<Mutex<HashMap<SessionOwner, usize>>>;

fn lock(m: &Mutex<HashMap<SessionOwner, usize>>) -> MutexGuard<'_, HashMap<SessionOwner, usize>> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Result reads in progress, per caller (the owner's [`SessionOwner::cap_key`]).
#[derive(Debug)]
pub(crate) struct Reads {
    max: usize,
    counts: Counts,
}

/// One read in progress; dropping it ends the read.
#[derive(Debug)]
pub(crate) struct ReadPermit {
    counts: Counts,
    key: SessionOwner,
}

impl Reads {
    /// At most `max` (at least 1) reads in progress per caller.
    pub(crate) fn new(max: usize) -> Self {
        Self {
            max: max.max(1),
            counts: Arc::default(),
        }
    }

    /// A permit for one more read of `owner`'s.
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_TOO_MANY_READS` when the caller already has the most reads in progress.
    pub(crate) fn acquire(&self, owner: &SessionOwner) -> Result<ReadPermit, KrishivError> {
        let key = owner.cap_key();
        let mut counts = lock(&self.counts);
        let n = counts.entry(key.clone()).or_default();
        if *n >= self.max {
            return Err(KrishivStatementTooManyReads {
                reads: n.to_string(),
            }
            .into());
        }
        *n += 1;
        Ok(ReadPermit {
            counts: Arc::clone(&self.counts),
            key,
        })
    }

    /// Reads in progress for all callers (tests).
    #[cfg(test)]
    fn in_progress(&self) -> usize {
        lock(&self.counts).values().sum()
    }
}

impl Drop for ReadPermit {
    fn drop(&mut self) {
        let mut counts = lock(&self.counts);
        if let Some(n) = counts.get_mut(&self.key) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                counts.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;
    use krishiv_common::principal::{Principal, PrincipalKind};
    use krishiv_session::auth::{Authenticated, Method, Role};

    use super::*;

    fn owner(name: &str) -> SessionOwner {
        SessionOwner::of(&Authenticated::new(
            Principal::new(name, PrincipalKind::User),
            Some(Role::Operator),
            Method::Token,
        ))
    }

    #[test]
    fn a_caller_past_the_bound_is_refused_until_a_read_ends() {
        let r = Reads::new(2);
        let a = r.acquire(&owner("alice")).unwrap();
        let _b = r.acquire(&owner("alice")).unwrap();
        let e = r.acquire(&owner("alice")).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivStatementTooManyReads);
        // Another caller has its own bound.
        let _c = r.acquire(&owner("bob")).unwrap();
        drop(a);
        let _d = r.acquire(&owner("alice")).unwrap();
        assert_eq!(r.in_progress(), 3);
    }

    #[test]
    fn a_caller_with_no_reads_left_leaves_no_entry() {
        let r = Reads::new(1);
        drop(r.acquire(&owner("alice")).unwrap());
        assert!(lock(&r.counts).is_empty());
    }
}
