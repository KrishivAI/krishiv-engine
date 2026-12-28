// SPDX-License-Identifier: Apache-2.0
//! When a runtime last had work: the count of the things that keep it busy, and the time that
//! count last changed (`GetLoad`'s `idle_since`).
//!
//! The time is taken when work starts or ends, never sampled, so a query shorter than the gap
//! between two readings still moves it. Work is an action, a query from the start of its wait for
//! admission to the end of its stream, a live stream of the registry, and whatever a server holds
//! for a client (`EngineRuntime::begin_work`: a Flight SQL ticket nobody fetched). An open session
//! without work is none.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use krishiv_exec::WorkloadClass;

#[derive(Debug)]
struct State {
    active: usize,
    changed_ms: i64,
    /// The queries waiting for admission, by session number.
    queued: HashMap<u64, usize>,
    /// The admitted queries that have not ended, by class. Counted whatever
    /// `krishiv.metrics.enabled` says, unlike the gauge `krishiv.query.active`.
    running: HashMap<WorkloadClass, usize>,
}

/// The work of one runtime.
#[derive(Debug)]
pub(crate) struct WorkClock {
    state: Mutex<State>,
}

impl Default for WorkClock {
    /// Idle since now: a runtime that never ran anything is idle since its start.
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                active: 0,
                changed_ms: crate::system::now_ms(),
                queued: HashMap::new(),
                running: HashMap::new(),
            }),
        }
    }
}

impl WorkClock {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts one piece of work until the guard drops.
    pub(crate) fn begin(self: &Arc<Self>) -> WorkGuard {
        let mut state = self.lock();
        state.active += 1;
        state.changed_ms = crate::system::now_ms();
        drop(state);
        WorkGuard {
            clock: Arc::clone(self),
        }
    }

    /// Counts one query of session `session` as waiting for admission until the guard drops.
    pub(crate) fn enter_queue(self: &Arc<Self>, session: u64) -> QueuedGuard {
        *self.lock().queued.entry(session).or_default() += 1;
        QueuedGuard {
            clock: Arc::clone(self),
            session,
        }
    }

    /// The queries waiting for admission, of every session.
    pub(crate) fn queued_total(&self) -> usize {
        self.lock().queued.values().sum()
    }

    /// The queries of session `session` waiting for admission.
    pub(crate) fn queued_in(&self, session: u64) -> usize {
        self.lock().queued.get(&session).copied().unwrap_or(0)
    }

    /// Counts one admitted query of `class` until the guard drops.
    pub(crate) fn run(self: &Arc<Self>, class: WorkloadClass) -> RunningGuard {
        *self.lock().running.entry(class).or_default() += 1;
        RunningGuard {
            clock: Arc::clone(self),
            class,
        }
    }

    /// The admitted queries of `class` that have not ended.
    pub(crate) fn running_in(&self, class: WorkloadClass) -> usize {
        self.lock().running.get(&class).copied().unwrap_or(0)
    }

    /// Since when there is no work (Unix milliseconds); `None` while there is some.
    pub(crate) fn idle_since_ms(&self) -> Option<i64> {
        let state = self.lock();
        (state.active == 0).then_some(state.changed_ms)
    }
}

/// One piece of work of a runtime (`EngineRuntime::begin_work`): the runtime is not idle until it
/// drops, and is idle from that time on when it was the last.
#[derive(Debug)]
#[must_use = "the work ends when the guard drops"]
pub struct WorkGuard {
    clock: Arc<WorkClock>,
}

impl Drop for WorkGuard {
    fn drop(&mut self) {
        let mut state = self.clock.lock();
        state.active = state.active.saturating_sub(1);
        state.changed_ms = crate::system::now_ms();
    }
}

/// One query waiting for admission.
#[derive(Debug)]
pub(crate) struct QueuedGuard {
    clock: Arc<WorkClock>,
    session: u64,
}

impl Drop for QueuedGuard {
    fn drop(&mut self) {
        let mut state = self.clock.lock();
        if let Some(n) = state.queued.get_mut(&self.session) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                state.queued.remove(&self.session);
            }
        }
    }
}

/// One admitted query that has not ended.
#[derive(Debug)]
pub(crate) struct RunningGuard {
    clock: Arc<WorkClock>,
    class: WorkloadClass,
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        if let Some(n) = self.clock.lock().running.get_mut(&self.class) {
            *n = n.saturating_sub(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn running_queries_are_counted_by_class() {
        let clock = Arc::new(WorkClock::default());
        let a = clock.run(WorkloadClass::Interactive);
        let b = clock.run(WorkloadClass::Batch);
        assert_eq!(clock.running_in(WorkloadClass::Interactive), 1);
        drop(a);
        assert_eq!(clock.running_in(WorkloadClass::Interactive), 0);
        assert_eq!(clock.running_in(WorkloadClass::Batch), 1);
        drop(b);
        assert_eq!(clock.running_in(WorkloadClass::Batch), 0);
    }

    #[test]
    fn work_unsets_the_idle_time_and_its_end_sets_it() {
        let clock = Arc::new(WorkClock::default());
        clock.lock().changed_ms = 1;
        assert_eq!(clock.idle_since_ms(), Some(1));
        let first = clock.begin();
        let second = clock.begin();
        drop(first);
        assert_eq!(clock.idle_since_ms(), None);
        drop(second);
        assert!(clock.idle_since_ms().is_some_and(|ms| ms > 1));
    }

    #[test]
    fn queued_queries_are_counted_by_session() {
        let clock = Arc::new(WorkClock::default());
        let a = clock.enter_queue(1);
        let b = clock.enter_queue(1);
        let c = clock.enter_queue(2);
        assert_eq!((clock.queued_total(), clock.queued_in(1)), (3, 2));
        drop((a, b));
        assert_eq!((clock.queued_total(), clock.queued_in(1)), (1, 0));
        drop(c);
        assert!(clock.lock().queued.is_empty());
    }
}
