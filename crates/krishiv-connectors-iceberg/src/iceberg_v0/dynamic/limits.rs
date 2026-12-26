// SPDX-License-Identifier: Apache-2.0
//! What one process asks of the catalog: calls in flight, new tables per minute, new tables in all.
//!
//! The counts belong to the process and start at zero with it. A query can therefore reach each
//! limit once per process, and again after a restart.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::{Instant, sleep_until};

const MINUTE: Duration = Duration::from_secs(60);

/// The longest pause for one answer. A catalog that needs longer says so again.
const MAX_PAUSE: Duration = Duration::from_secs(5 * 60);

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every value here is complete between two statements.
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The calls to one catalog.
#[derive(Debug)]
pub(crate) struct CatalogGate {
    calls: Semaphore,
    paused_until: Mutex<Option<Instant>>,
}

/// One call in flight. It ends when this is dropped.
#[derive(Debug)]
pub(crate) struct Call<'a> {
    /// `None` only for a closed semaphore, and nothing closes it.
    _permit: Option<SemaphorePermit<'a>>,
}

impl CatalogGate {
    /// At most `in_flight` calls (`dynamicCatalogMaxInFlight`), and at least one.
    pub(crate) fn new(in_flight: usize) -> Self {
        Self {
            calls: Semaphore::new(in_flight.clamp(1, Semaphore::MAX_PERMITS)),
            paused_until: Mutex::new(None),
        }
    }

    /// Waits until a call may leave.
    pub(crate) async fn enter(&self) -> Call<'_> {
        let permit = self.calls.acquire().await.ok();
        // A pause can grow while this waits for its end.
        while let Some(until) = self.pause_at(Instant::now()) {
            sleep_until(until).await;
        }
        Call { _permit: permit }
    }

    /// The catalog asked for a pause (`Retry-After`). It holds for every table: the limit of a
    /// catalog is rarely one table's. A shorter pause never ends a longer one.
    pub(crate) fn pause(&self, now: Instant, wait: Duration) {
        let until = now + wait.min(MAX_PAUSE);
        let mut paused = lock(&self.paused_until);
        *paused = (*paused).max(Some(until));
    }

    fn pause_at(&self, now: Instant) -> Option<Instant> {
        lock(&self.paused_until).filter(|until| *until > now)
    }
}

/// The tables and namespaces that the sink creates.
///
/// A wrong column as table name, such as an order id, would fill the catalog. These limits slow it
/// down, then stop it.
#[derive(Debug)]
pub(crate) struct Creates {
    per_minute: usize,
    max_tables: usize,
    state: Mutex<CreateState>,
}

#[derive(Debug, Default)]
struct CreateState {
    /// When the last `per_minute` creations start, oldest first. The newest can be in the future.
    starts: VecDeque<Instant>,
    tables: usize,
}

/// The right to create one table. Dropped without [`NewTable::created`], it is given back.
#[derive(Debug)]
pub(crate) struct NewTable<'a> {
    creates: &'a Creates,
    created: bool,
}

impl Creates {
    /// `dynamicMaxTableCreatesPerMinute` (at least one) and `dynamicMaxTables`.
    pub(crate) fn new(per_minute: usize, max_tables: usize) -> Self {
        Self {
            per_minute: per_minute.max(1),
            max_tables,
            state: Mutex::default(),
        }
    }

    /// Room for one more table, or `None` if the sink has created its share.
    ///
    /// Taken before the wait for [`Creates::turn`], so many new names at once cannot pass the limit
    /// together, and a name without room does not wait.
    pub(crate) fn table(&self) -> Option<NewTable<'_>> {
        let mut state = lock(&self.state);
        if state.tables >= self.max_tables {
            return None;
        }
        state.tables += 1;
        Some(NewTable {
            creates: self,
            created: false,
        })
    }

    /// Waits for the turn of one creation, of a table or a namespace.
    #[cfg_attr(
        test,
        expect(
            dead_code,
            reason = "ice-dynamic-sink-2: every table and namespace creation waits here"
        )
    )]
    pub(crate) async fn turn(&self) {
        let start = self.start_at(Instant::now());
        sleep_until(start).await;
    }

    /// The first moment that keeps every span of one minute within the limit.
    fn start_at(&self, now: Instant) -> Instant {
        let mut state = lock(&self.state);
        let mut start = now;
        if state.starts.len() >= self.per_minute
            && let Some(oldest) = state.starts.pop_front()
        {
            start = start.max(oldest + MINUTE);
        }
        // Two callers may read the clock in one order and come here in the other.
        if let Some(newest) = state.starts.back() {
            start = start.max(*newest);
        }
        state.starts.push_back(start);
        start
    }
}

impl NewTable<'_> {
    /// The catalog has the table, so it counts from now on.
    pub(crate) fn created(mut self) {
        self.created = true;
    }
}

impl Drop for NewTable<'_> {
    fn drop(&mut self) {
        if !self.created {
            let mut state = lock(&self.creates.state);
            state.tables = state.tables.saturating_sub(1);
        }
    }
}

#[cfg(test)]
mod tests;
