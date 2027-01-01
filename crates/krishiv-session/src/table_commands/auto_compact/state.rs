// SPDX-License-Identifier: Apache-2.0
//! What the process remembers for automatic compaction (design `0.4-ice-auto-compact.md` §3 and
//! §4): per table, by its UUID, how many small files its own commits added since the last run and
//! which row-level statements run on it now; and the one maintenance slot of the process, with
//! the tables of streaming sinks that wait for it in the order they became due.
//!
//! It lives in memory only. A restart loses the counts, which delays a run and harms nothing.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The most tables counted; past it the one written longest ago is forgotten.
const MAX_TABLES: usize = 1024;
/// The most commits remembered per table; past it the oldest are forgotten, and the partitions
/// only they wrote wait for their next write.
const MAX_SNAPSHOTS: usize = 4096;
/// Failed runs in a row before the threshold grows.
const FAILURES_BEFORE_BACKOFF: u32 = 3;
/// The threshold grows to 2 to this power times the setting.
const MAX_BACKOFF_SHIFT: u32 = 3;

#[derive(Debug, Default)]
struct Counted {
    /// Small files added since the last run.
    small_files: u64,
    /// The commits whose partitions no run has taken yet, oldest first.
    snapshots: VecDeque<i64>,
    /// Runs that failed since the last that did not.
    failures: u32,
    /// Why the table was last left alone, once that is in the log.
    told: Option<&'static str>,
    /// When a commit was last counted, in [`Inner::clock`]'s ticks.
    used: u64,
}

#[derive(Debug, Default)]
struct Inner {
    clock: u64,
    tables: HashMap<Arc<str>, Counted>,
    /// Row-level statements running now, per table.
    changing: HashMap<Arc<str>, usize>,
    /// Whether a run holds the process's slot.
    running: bool,
    /// Tables of streaming sinks that wait for the slot, the first due first.
    #[cfg(feature = "streaming")]
    waiting: VecDeque<Arc<str>>,
}

/// The process's record; one per engine runtime.
#[derive(Debug, Default)]
pub(crate) struct AutoCompactState {
    inner: Mutex<Inner>,
    /// Told whenever a waiting table may have its turn.
    #[cfg(feature = "streaming")]
    freed: tokio::sync::Notify,
}

impl AutoCompactState {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts the commit `snapshot` of `table`, which added `small_files` files below the size
    /// worth keeping.
    pub(crate) fn committed(&self, table: &str, snapshot: i64, small_files: u64) {
        let mut inner = self.lock();
        inner.clock += 1;
        let now = inner.clock;
        if !inner.tables.contains_key(table) {
            if small_files == 0 {
                return;
            }
            if inner.tables.len() >= MAX_TABLES
                && let Some(oldest) = inner
                    .tables
                    .iter()
                    .min_by_key(|(_, c)| c.used)
                    .map(|(name, _)| Arc::clone(name))
            {
                inner.tables.remove(&oldest);
            }
        }
        let counted = inner.tables.entry(Arc::from(table)).or_default();
        counted.used = now;
        if small_files > 0 {
            counted.small_files = counted.small_files.saturating_add(small_files);
            counted.snapshots.push_back(snapshot);
            if counted.snapshots.len() > MAX_SNAPSHOTS {
                counted.snapshots.pop_front();
            }
        }
    }

    /// Whether a run on `table` is due: `min_files` small files counted, more after failed runs.
    pub(crate) fn is_due(&self, table: &str, min_files: u64) -> bool {
        self.lock().is_due(table, min_files)
    }

    /// Lists a row-level statement on `table` until the guard is dropped.
    pub(crate) fn changing(self: &Arc<Self>, table: &str) -> ChangeGuard {
        let table: Arc<str> = Arc::from(table);
        *self.lock().changing.entry(Arc::clone(&table)).or_default() += 1;
        ChangeGuard {
            state: Arc::clone(self),
            table,
        }
    }

    /// Whether a row-level statement runs on `table`.
    pub(crate) fn is_changing(&self, table: &str) -> bool {
        self.lock().changing.contains_key(table)
    }

    /// Takes the process's slot for a run on `table` and starts its count anew. `None`, with the
    /// count kept for the next commit to ask again, while another run or a row-level statement on
    /// the table is running.
    pub(crate) fn start(self: &Arc<Self>, table: &str) -> Option<RunGuard> {
        let snapshots = self.lock().start(table)?;
        Some(RunGuard {
            state: Arc::clone(self),
            table: Arc::from(table),
            snapshots,
        })
    }

    /// Queues `table`, due at `min_files`, for the process's slot. `None` when it waits already.
    #[cfg(feature = "streaming")]
    pub(crate) fn queue(self: &Arc<Self>, table: &str, min_files: u64) -> Option<Turn> {
        let mut inner = self.lock();
        if inner.waiting.iter().any(|t| **t == *table) {
            return None;
        }
        let table: Arc<str> = Arc::from(table);
        inner.waiting.push_back(Arc::clone(&table));
        drop(inner);
        Some(Turn {
            state: Arc::clone(self),
            table,
            min_files,
        })
    }

    /// Lets the waiting tables look again. Call it without the lock.
    fn wake(&self) {
        #[cfg(feature = "streaming")]
        self.freed.notify_waiters();
    }
}

impl Inner {
    fn is_due(&self, table: &str, min_files: u64) -> bool {
        let Some(counted) = self.tables.get(table) else {
            return false;
        };
        let shift = (counted.failures + 1)
            .saturating_sub(FAILURES_BEFORE_BACKOFF)
            .min(MAX_BACKOFF_SHIFT);
        counted.small_files >= min_files.saturating_mul(1 << shift)
    }

    /// Takes the slot for `table` and starts its count anew; the commits the run may take.
    fn start(&mut self, table: &str) -> Option<Vec<i64>> {
        if self.running || self.changing.contains_key(table) {
            return None;
        }
        let counted = self.tables.get_mut(table)?;
        counted.small_files = 0;
        let snapshots = counted.snapshots.iter().copied().collect();
        self.running = true;
        Some(snapshots)
    }
}

/// A table's place in the queue for the slot ([`AutoCompactState::queue`]), given up when it is
/// dropped.
#[cfg(feature = "streaming")]
#[derive(Debug)]
pub(crate) struct Turn {
    state: Arc<AutoCompactState>,
    table: Arc<str>,
    min_files: u64,
}

#[cfg(feature = "streaming")]
impl Turn {
    /// Waits for the slot: the tables take it in the order they became due, and one under a
    /// row-level statement lets the next go first. `None` when a run meanwhile left the table no
    /// longer due.
    pub(crate) async fn wait(self) -> Option<RunGuard> {
        loop {
            // Listening before looking, so that no wake-up between the two is missed.
            let mut freed = std::pin::pin!(self.state.freed.notified());
            freed.as_mut().enable();
            {
                let mut inner = self.state.lock();
                if !inner.is_due(&self.table, self.min_files) {
                    return None;
                }
                let next = inner
                    .waiting
                    .iter()
                    .find(|t| !inner.changing.contains_key(*t));
                if next == Some(&self.table)
                    && let Some(snapshots) = inner.start(&self.table)
                {
                    drop(inner);
                    return Some(RunGuard {
                        state: Arc::clone(&self.state),
                        table: Arc::clone(&self.table),
                        snapshots,
                    });
                }
            }
            freed.await;
        }
    }
}

#[cfg(feature = "streaming")]
impl Drop for Turn {
    fn drop(&mut self) {
        self.state.lock().waiting.retain(|t| *t != self.table);
        self.state.wake();
    }
}

/// A running row-level statement ([`AutoCompactState::changing`]).
#[derive(Debug)]
pub(crate) struct ChangeGuard {
    state: Arc<AutoCompactState>,
    table: Arc<str>,
}

impl Drop for ChangeGuard {
    fn drop(&mut self) {
        let mut inner = self.state.lock();
        if let Some(n) = inner.changing.get_mut(&self.table) {
            *n -= 1;
            if *n == 0 {
                inner.changing.remove(&self.table);
            }
        }
        drop(inner);
        self.state.wake();
    }
}

/// How a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunEnd {
    /// Everything planned was committed, or nothing was worth it.
    Done,
    /// Committed up to the byte limit; partitions are left for the next run.
    More,
    /// The run failed: a conflict, no memory, an error.
    Failed,
}

/// The process's maintenance slot, held for one run. Dropped without [`Self::finish`] (a
/// cancellation) it frees the slot and leaves the run's commits for the next one.
#[derive(Debug)]
pub(crate) struct RunGuard {
    state: Arc<AutoCompactState>,
    table: Arc<str>,
    snapshots: Vec<i64>,
}

impl RunGuard {
    /// The commits whose partitions the run may take, oldest first.
    pub(crate) fn snapshots(&self) -> &[i64] {
        &self.snapshots
    }

    /// Whether a row-level statement started on the run's table.
    pub(crate) fn overtaken(&self) -> bool {
        self.state.is_changing(&self.table)
    }

    /// Whether `reason` for leaving the table alone is new to the log, and notes it.
    pub(crate) fn is_news(&self, reason: &'static str) -> bool {
        let mut inner = self.state.lock();
        inner
            .tables
            .get_mut(&self.table)
            .is_none_or(|counted| counted.told.replace(reason) != Some(reason))
    }

    /// Records how the run ended and frees the slot.
    pub(crate) fn finish(self, end: RunEnd) {
        let mut inner = self.state.lock();
        // Forgotten meanwhile when other tables pushed it out.
        let Some(counted) = inner.tables.get_mut(&self.table) else {
            return;
        };
        match end {
            RunEnd::Failed => counted.failures = counted.failures.saturating_add(1),
            RunEnd::More => counted.failures = 0,
            RunEnd::Done => {
                counted.failures = 0;
                // Commits made while it ran stay.
                let taken: HashSet<i64> = self.snapshots.iter().copied().collect();
                counted.snapshots.retain(|s| !taken.contains(s));
            }
        }
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        self.state.lock().running = false;
        self.state.wake();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> Arc<AutoCompactState> {
        Arc::default()
    }

    /// Counts a commit and asks whether a run is due at 5 files.
    fn due(s: &AutoCompactState, table: &str, snapshot: i64, small_files: u64) -> bool {
        s.committed(table, snapshot, small_files);
        s.is_due(table, 5)
    }

    #[test]
    fn a_run_is_due_at_the_threshold_and_starts_the_count_anew() {
        let s = state();
        for i in 0..4 {
            assert!(!due(&s, "t", i, 1));
        }
        assert!(!due(&s, "other", 9, 4));
        assert!(due(&s, "t", 4, 1));
        let run = s.start("t").unwrap();
        assert_eq!(run.snapshots(), [0, 1, 2, 3, 4]);
        // A commit made during the run is the next run's.
        assert!(!due(&s, "t", 5, 1));
        run.finish(RunEnd::Done);
        assert_eq!(s.start("t").unwrap().snapshots(), [5]);
    }

    #[test]
    fn large_files_are_not_counted() {
        let s = state();
        assert!(!due(&s, "t", 1, 0));
        assert!(s.start("t").is_none());
        assert!(!due(&s, "t", 2, 4));
        assert!(!due(&s, "t", 3, 0));
        assert_eq!(s.start("t").unwrap().snapshots(), [2]);
    }

    #[test]
    fn one_run_at_a_time_and_the_other_keeps_its_count() {
        let s = state();
        assert!(due(&s, "a", 1, 5));
        assert!(due(&s, "b", 2, 5));
        let a = s.start("a").unwrap();
        assert!(s.start("a").is_none());
        assert!(s.start("b").is_none());
        a.finish(RunEnd::Done);
        // The next commit asks again, whatever it added.
        assert!(due(&s, "b", 3, 0));
        assert!(s.start("b").is_some());
    }

    #[test]
    fn a_row_level_statement_holds_a_run_back() {
        let s = state();
        assert!(due(&s, "t", 1, 5));
        let (first, second) = (s.changing("t"), s.changing("t"));
        drop(first);
        assert!(s.start("t").is_none());
        drop(second);
        let run = s.start("t").unwrap();
        assert!(!run.overtaken());
        let other = s.changing("other");
        assert!(!run.overtaken());
        let late = s.changing("t");
        assert!(run.overtaken());
        drop((late, other));
        assert!(!run.overtaken());
    }

    #[test]
    fn what_a_run_left_is_the_next_runs() {
        for end in [Some(RunEnd::More), Some(RunEnd::Failed), None] {
            let s = state();
            assert!(due(&s, "t", 1, 5));
            let run = s.start("t").unwrap();
            match end {
                Some(end) => run.finish(end),
                None => drop(run),
            }
            assert!(!due(&s, "t", 2, 1));
            assert_eq!(s.start("t").unwrap().snapshots(), [1, 2]);
        }
    }

    #[test]
    fn a_reason_is_told_once_per_table() {
        let s = state();
        for table in ["a", "b"] {
            for (reason, news) in [("x", true), ("x", false), ("y", true), ("x", true)] {
                assert!(due(&s, table, 1, 5));
                let run = s.start(table).unwrap();
                assert_eq!(run.is_news(reason), news, "{table} {reason}");
                run.finish(RunEnd::Done);
            }
        }
    }

    #[test]
    fn failures_raise_the_threshold_up_to_eight_times() {
        let s = state();
        for factor in [1, 1, 1, 2, 4, 8, 8, 8] {
            assert!(!due(&s, "t", 0, 5 * factor - 1), "{factor}");
            assert!(due(&s, "t", 0, 1), "{factor}");
            s.start("t").unwrap().finish(RunEnd::Failed);
        }
        assert!(due(&s, "t", 0, 40));
        s.start("t").unwrap().finish(RunEnd::Done);
        assert!(due(&s, "t", 0, 5));
    }

    #[test]
    fn the_table_written_longest_ago_is_forgotten() {
        let s = state();
        for i in 0..MAX_TABLES {
            due(&s, &format!("t{i}"), 0, 4);
        }
        assert!(!due(&s, "t0", 0, 0));
        due(&s, "new", 0, 4);
        assert_eq!(s.lock().tables.len(), MAX_TABLES);
        assert!(due(&s, "t0", 0, 1));
        assert!(!due(&s, "t1", 0, 1));
    }

    /// Polls `future` once.
    #[cfg(feature = "streaming")]
    fn poll<T>(future: std::pin::Pin<&mut impl Future<Output = T>>) -> std::task::Poll<T> {
        future.poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
    }

    #[cfg(feature = "streaming")]
    #[test]
    fn waiting_tables_take_the_slot_in_the_order_they_became_due() {
        let s = state();
        for table in ["batch", "a", "b", "c"] {
            assert!(due(&s, table, 1, 5));
        }
        let batch = s.start("batch").unwrap();
        let mut a = Box::pin(s.queue("a", 5).unwrap().wait());
        assert!(s.queue("a", 5).is_none(), "it waits once");
        let mut b = Box::pin(s.queue("b", 5).unwrap().wait());
        let mut c = Box::pin(s.queue("c", 5).unwrap().wait());
        for waiting in [&mut a, &mut b, &mut c] {
            assert!(poll(waiting.as_mut()).is_pending());
        }
        drop(batch);
        // Asked in the wrong order, they still run in theirs.
        assert!(poll(c.as_mut()).is_pending());
        assert!(poll(b.as_mut()).is_pending());
        let std::task::Poll::Ready(Some(run)) = poll(a.as_mut()) else {
            panic!("the first table waits");
        };
        assert!(poll(b.as_mut()).is_pending());
        // Files that come while the table runs make it wait again, behind the others.
        assert!(due(&s, "a", 2, 5));
        let mut again = Box::pin(s.queue("a", 5).unwrap().wait());
        run.finish(RunEnd::Done);
        assert!(poll(again.as_mut()).is_pending());
        // A query that stops gives its place up.
        drop(b);
        let std::task::Poll::Ready(Some(run)) = poll(c.as_mut()) else {
            panic!("the third table waits");
        };
        run.finish(RunEnd::Done);
        let std::task::Poll::Ready(Some(run)) = poll(again.as_mut()) else {
            panic!("the first table waits for its second run");
        };
        assert_eq!(run.snapshots(), [2]);
        drop(run);
        assert!(s.lock().waiting.is_empty());
    }

    #[cfg(feature = "streaming")]
    #[test]
    fn a_waiting_table_lets_others_pass_during_a_row_level_statement() {
        let s = state();
        assert!(due(&s, "a", 1, 5));
        assert!(due(&s, "b", 1, 5));
        let delete = s.changing("a");
        let mut a = Box::pin(s.queue("a", 5).unwrap().wait());
        let mut b = Box::pin(s.queue("b", 5).unwrap().wait());
        assert!(poll(a.as_mut()).is_pending());
        assert!(matches!(poll(b.as_mut()), std::task::Poll::Ready(Some(_))));
        drop(delete);
        assert!(matches!(poll(a.as_mut()), std::task::Poll::Ready(Some(_))));
    }

    #[cfg(feature = "streaming")]
    #[test]
    fn a_table_another_run_took_waits_no_longer() {
        let s = state();
        assert!(due(&s, "t", 1, 5));
        let turn = s.queue("t", 5).unwrap();
        s.start("t").unwrap().finish(RunEnd::Done);
        let mut turn = Box::pin(turn.wait());
        assert!(matches!(poll(turn.as_mut()), std::task::Poll::Ready(None)));
        assert!(s.lock().waiting.is_empty());
    }

    #[cfg(feature = "streaming")]
    #[tokio::test]
    async fn a_freed_slot_wakes_the_waiting_table() {
        let s = state();
        assert!(due(&s, "a", 1, 5));
        assert!(due(&s, "b", 1, 5));
        let a = s.start("a").unwrap();
        let waiting = tokio::spawn(s.queue("b", 5).unwrap().wait());
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        drop(a);
        let run = tokio::time::timeout(std::time::Duration::from_secs(30), waiting);
        assert!(run.await.unwrap().unwrap().is_some());
    }
}
