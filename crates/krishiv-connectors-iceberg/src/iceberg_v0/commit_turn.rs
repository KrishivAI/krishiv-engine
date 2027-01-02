// SPDX-License-Identifier: Apache-2.0
//! The order in which the writes of this process send their requests for one table. Without it a
//! slow write (a compaction) that competes with a fast one (a stream that appends all the time)
//! loses every attempt: the table moves between its load and its request. A write that holds the
//! turn from its load to the answer meets only writers of other processes.
//!
//! The turn is a matter of speed, never of correctness: the catalog alone decides which request
//! is applied. So a write that waited [`LIMIT`] goes on without it, and a request that hangs
//! stops no other write.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};
use std::time::Duration;

use futures::future::{Either, select};
use tokio::sync::{Mutex as TurnLock, OwnedMutexGuard};

use super::commit::CommitClock;

/// The longest wait for the turn.
const LIMIT: Duration = Duration::from_secs(5);

/// The locks of the tables that are being written, by table uuid.
static TABLES: LazyLock<Mutex<HashMap<String, Weak<TurnLock<()>>>>> = LazyLock::new(Mutex::default);

/// The turn at one table; dropping it lets the next write go on, in the order they asked.
pub(super) struct Turn(#[expect(dead_code, reason = "held for its drop")] OwnedMutexGuard<()>);

/// Waits for the turn at the table `uuid`; `None` once [`LIMIT`] has passed.
pub(super) async fn turn(uuid: &str, clock: &dyn CommitClock) -> Option<Turn> {
    let wait = std::pin::pin!(lock_of(uuid).lock_owned());
    // The lock is asked first, so a free one starts no timer.
    match select(wait, clock.sleep(LIMIT)).await {
        Either::Left((guard, _)) => Some(Turn(guard)),
        Either::Right(_) => None,
    }
}

fn lock_of(uuid: &str) -> Arc<TurnLock<()>> {
    let mut tables = TABLES.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = tables.get(uuid).and_then(Weak::upgrade) {
        return lock;
    }
    tables.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::new(TurnLock::new(()));
    tables.insert(uuid.to_owned(), Arc::downgrade(&lock));
    lock
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use futures::FutureExt;

    use super::*;

    /// A clock whose waits end at once, or never.
    struct Clock {
        ends: bool,
        slept_ms: AtomicU64,
    }

    impl Clock {
        fn new(ends: bool) -> Self {
            let slept_ms = AtomicU64::new(0);
            Self { ends, slept_ms }
        }
    }

    #[async_trait::async_trait]
    impl CommitClock for Clock {
        fn now_ms(&self) -> i64 {
            0
        }

        async fn sleep(&self, wait: Duration) {
            let ms = u64::try_from(wait.as_millis()).unwrap();
            self.slept_ms.fetch_add(ms, Ordering::SeqCst);
            if !self.ends {
                std::future::pending::<()>().await;
            }
        }

        fn jitter_ms(&self, _bound: u64) -> u64 {
            0
        }
    }

    #[test]
    fn one_write_of_a_table_at_a_time() {
        let clock = Clock::new(false);
        let first = turn("t-order", &clock).now_or_never().unwrap();
        assert!(first.is_some());
        assert_eq!(clock.slept_ms.load(Ordering::SeqCst), 0);

        let mut second = Box::pin(turn("t-order", &clock));
        assert!((&mut second).now_or_never().is_none());
        // Another table does not wait.
        assert!(
            turn("t-other", &clock)
                .now_or_never()
                .is_some_and(|turn| turn.is_some())
        );
        drop(first);
        assert!(second.now_or_never().is_some_and(|turn| turn.is_some()));
    }

    #[test]
    fn a_write_that_waited_long_enough_goes_on_without_the_turn() {
        let clock = Clock::new(true);
        let _first = turn("t-limit", &clock).now_or_never().unwrap().unwrap();
        assert!(
            turn("t-limit", &clock)
                .now_or_never()
                .is_some_and(|turn| turn.is_none())
        );
        assert_eq!(clock.slept_ms.load(Ordering::SeqCst), 5_000);
    }

    #[test]
    fn a_table_nobody_writes_is_forgotten() {
        let clock = Clock::new(true);
        drop(turn("t-old", &clock).now_or_never());
        drop(turn("t-new", &clock).now_or_never());
        assert!(!TABLES.lock().unwrap().contains_key("t-old"));
    }
}
