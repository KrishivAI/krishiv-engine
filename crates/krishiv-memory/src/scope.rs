// SPDX-License-Identifier: Apache-2.0
//! The pool of the query a thread is running synchronous operator code for.
//!
//! A scalar function sees its arguments only, not the query. One whose working memory depends on the data (an
//! image decode) still has to reserve it first: the pipeline driver runs an operator's synchronous step inside
//! [`with_pool`], and the function takes a [`scoped_reservation`].

use std::cell::RefCell;
use std::sync::Arc;

use crate::{ConsumerHandle, MemoryPool, Reservation};

thread_local! {
    static POOL: RefCell<Option<Arc<dyn MemoryPool>>> = const { RefCell::new(None) };
}

/// Puts the outer scope's pool back, also when the step unwinds.
struct Restore(Option<Arc<dyn MemoryPool>>);

impl Drop for Restore {
    fn drop(&mut self) {
        let outer = self.0.take();
        // A thread that is being torn down has no scope to restore.
        let _ = POOL.try_with(|p| p.replace(outer));
    }
}

/// Runs `step` with `pool` as this thread's query pool. Scopes nest; the step is synchronous, so a scope never
/// crosses an await point to another thread or query.
pub fn with_pool<T>(pool: &Arc<dyn MemoryPool>, step: impl FnOnce() -> T) -> T {
    let _restore = Restore(POOL.with(|p| p.replace(Some(Arc::clone(pool)))));
    step()
}

/// An empty reservation of a new consumer `name` of this thread's query pool, or `None` outside [`with_pool`]
/// (constant folding, a unit test). The consumer is gone once the reservation is dropped.
///
/// The code that takes it cannot spill or wait, so a refusal fails the query and the reservation is
/// [`unguarded`](Reservation::unguarded).
#[must_use]
pub fn scoped_reservation(name: &str) -> Option<Reservation> {
    let pool = POOL.with(|p| p.borrow().clone())?;
    Some(
        ConsumerHandle::register(pool, name, None)
            .reservation()
            .unguarded(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryConfig, TreePool};

    fn query(root: &Arc<TreePool>, name: &str) -> Arc<dyn MemoryPool> {
        root.child(name, None)
    }

    fn root() -> Arc<TreePool> {
        TreePool::new(&MemoryConfig {
            limit: Some(1000),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        })
    }

    #[test]
    fn a_reservation_is_on_the_innermost_scopes_pool() {
        let root = root();
        let (a, b) = (query(&root, "a"), query(&root, "b"));
        assert!(scoped_reservation("f").is_none());
        with_pool(&a, || {
            let mut outer = scoped_reservation("f").unwrap();
            outer.try_grow(10).unwrap();
            with_pool(&b, || {
                let mut inner = scoped_reservation("f").unwrap();
                inner.try_grow(20).unwrap();
                assert_eq!((a.reserved(), b.reserved()), (10, 20));
            });
            assert_eq!(b.reserved(), 0);
            let mut again = scoped_reservation("f").unwrap();
            again.try_grow(5).unwrap();
            assert_eq!(a.reserved(), 15);
            assert!(again.try_grow(5000).is_err());
        });
        assert_eq!(a.reserved(), 0);
        assert!(scoped_reservation("f").is_none());
    }

    #[test]
    fn a_step_that_unwinds_leaves_its_scope() {
        let pool = query(&root(), "a");
        let step = std::panic::AssertUnwindSafe(|| with_pool(&pool, || panic!("step")));
        assert!(std::panic::catch_unwind(step).is_err());
        assert!(scoped_reservation("f").is_none());
    }
}
