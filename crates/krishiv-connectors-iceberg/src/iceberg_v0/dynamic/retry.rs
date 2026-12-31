// SPDX-License-Identifier: Apache-2.0
//! The retry timer of a dynamic sink: when a deferred table is tried again without a new group,
//! the last tries before the query ends, and what a progress event says about the tables that wait.
//!
//! A group's commit takes a table's deferred sections along anyway. The timer is for the time
//! between groups and for tables that get no more rows.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::error::KrishivError;

use super::super::commit::CommitClock;
use super::attempt::Table;
use super::group::{Report, Rules, commit_group};
use super::tables::{DeferStore, Due, SinkTables, Waiting};

/// The longest time before the first retry. Each later one waits up to twice as long.
const FIRST: Duration = Duration::from_secs(5);
/// The longest time between two retries. Well below the limit of a table that is denied, so a
/// table that is given up was tried shortly before.
const MOST: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy)]
struct Next {
    /// The deferral that it belongs to. A table that caught up and fell behind again starts over.
    since_ms: u64,
    /// The retries so far.
    tries: u32,
    at_ms: u64,
    /// Whether [`Retries::follow`] has given the table to the caller.
    told: bool,
}

/// When each deferred table is tried again, by uuid.
#[derive(Debug, Default)]
pub(crate) struct Retries(BTreeMap<String, Next>);

impl Retries {
    /// The tables that an earlier run left behind: all are due now, and none of them is news.
    pub(crate) fn restored(waiting: &[Waiting]) -> Self {
        let next = |w: &Waiting| Next {
            since_ms: w.since_ms,
            tries: 0,
            at_ms: 0,
            told: true,
        };
        Self(waiting.iter().map(|w| (w.uuid.clone(), next(w))).collect())
    }

    /// Follows the list of deferred tables. It gives the tables that are newly deferred, each once;
    /// a progress event goes out for them at once. Call it after each group's commit and each
    /// retry, and before a drain: a table that comes and goes between two calls is not reported.
    pub(crate) fn follow<'w>(
        &mut self,
        waiting: &'w [Waiting],
        clock: &dyn CommitClock,
    ) -> Vec<&'w Waiting> {
        self.update(waiting, clock);
        let mut new = Vec::new();
        for table in waiting {
            if let Some(next) = self.0.get_mut(&table.uuid).filter(|next| !next.told) {
                next.told = true;
                new.push(table);
            }
        }
        new
    }

    /// Takes over the list. A table that is new in it stays unreported until the next `follow`.
    fn update(&mut self, waiting: &[Waiting], clock: &dyn CommitClock) {
        let mut before = std::mem::take(&mut self.0);
        for table in waiting {
            let known = before.remove(&table.uuid);
            let next = known
                .filter(|next| next.since_ms == table.since_ms)
                .unwrap_or_else(|| Next {
                    since_ms: table.since_ms,
                    tries: 0,
                    at_ms: after(clock, 0),
                    told: false,
                });
            self.0.insert(table.uuid.clone(), next);
        }
    }

    /// The time until the next retry. `None`: no table waits.
    pub(crate) fn pause(&self, now_ms: u64) -> Option<Duration> {
        let at_ms = self.0.values().map(|next| next.at_ms).min()?;
        Some(Duration::from_millis(at_ms.saturating_sub(now_ms)))
    }

    /// The tables whose time has come. Each gets its next time, counted from now.
    fn take_due<'w>(
        &mut self,
        waiting: &'w [Waiting],
        clock: &dyn CommitClock,
    ) -> Vec<&'w Waiting> {
        let now_ms = now(clock);
        let mut due = Vec::new();
        for table in waiting {
            let Some(next) = self.0.get_mut(&table.uuid) else {
                continue;
            };
            if next.at_ms <= now_ms {
                next.tries = next.tries.saturating_add(1);
                next.at_ms = after(clock, next.tries);
                due.push(table);
            }
        }
        due
    }
}

fn now(clock: &dyn CommitClock) -> u64 {
    u64::try_from(clock.now_ms()).unwrap_or(0)
}

/// The time of the retry after `tries` others: between half of the wait and all of it, so that the
/// tables of a catalog that was down do not all come back in the same moment.
fn after(clock: &dyn CommitClock, tries: u32) -> u64 {
    let wait = FIRST.saturating_mul(2_u32.saturating_pow(tries)).min(MOST);
    let half = u64::try_from(wait.as_millis() / 2).unwrap_or(u64::MAX);
    now(clock)
        .saturating_add(half)
        .saturating_add(clock.jitter_ms(half.saturating_add(1)))
}

/// The retries of one sink: its tables and how one of them is opened from its record.
pub(crate) struct Retrier<'a, T: Table, D, O> {
    /// The sink's tables.
    pub(crate) tables: &'a SinkTables<'a, T, D>,
    /// Gives the work of a retry, with `group: None`. It opens nothing remote: a table that is gone
    /// or was created again shows when it is loaded.
    pub(crate) open: O,
    /// The rules of the sink's commits.
    pub(crate) rules: Rules,
    /// The clock of the timer and the pauses.
    pub(crate) clock: &'a dyn CommitClock,
}

impl<T, D, O> Retrier<'_, T, D, O>
where
    T: Table<Error = KrishivError> + Send + Sync,
    T::File: Clone,
    D: DeferStore<T::File>,
    O: Fn(&Waiting) -> Due<T>,
{
    async fn retry(&self, tables: &[&Waiting]) -> Report<KrishivError> {
        let work: Vec<Due<T>> = tables.iter().map(|table| (self.open)(table)).collect();
        commit_group(self.tables, &work, self.rules).await
    }

    /// Tries the tables whose time has come. `failed` in the report ends the query; the places in
    /// it are of no use to the caller.
    pub(crate) async fn tick(&self, retries: &mut Retries) -> Report<KrishivError> {
        let waiting = self.tables.waiting();
        retries.update(&waiting, self.clock);
        let due = retries.take_due(&waiting, self.clock);
        self.retry(&due).await
    }

    /// The end of `availableNow` and `once`: returns when no table waits any more. A table that
    /// waits too long ends it with that table's error.
    pub(crate) async fn drain(&self, retries: &mut Retries) -> Result<(), KrishivError> {
        loop {
            let report = self.tick(retries).await;
            if let Some((_, error)) = report.failed.into_iter().next() {
                return Err(error);
            }
            retries.update(&self.tables.waiting(), self.clock);
            let Some(pause) = retries.pause(now(self.clock)) else {
                return Ok(());
            };
            self.clock.sleep(pause).await;
        }
    }

    /// A graceful stop: one more try for each table that waits, whenever its next one was due. It
    /// gives the tables that still wait; their sections stay on disk for the next start.
    pub(crate) async fn stop(&self) -> (Vec<Waiting>, Report<KrishivError>) {
        let waiting = self.tables.waiting();
        let report = self.retry(&waiting.iter().collect::<Vec<_>>()).await;
        let left = self.tables.waiting();
        for table in &left {
            tracing::warn!(
                table = %table.table,
                error = %table.error,
                "the query stops while this table is deferred; the next start goes on with it"
            );
        }
        (left, report)
    }
}

/// What every progress event of the sink says about the deferred tables. `waiting` has the one that
/// waits longest first.
pub(crate) fn metrics(waiting: &[Waiting]) -> BTreeMap<&'static str, String> {
    let mut metrics = BTreeMap::from([("deferredTables", waiting.len().to_string())]);
    if let Some(oldest) = waiting.first() {
        metrics.insert("oldestDeferredTable", oldest.table.clone());
        metrics.insert("oldestDeferredSinceMs", oldest.since_ms.to_string());
        metrics.insert("oldestDeferredError", oldest.error.clone());
    }
    metrics
}

#[cfg(test)]
mod tests;
