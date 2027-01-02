// SPDX-License-Identifier: Apache-2.0
//! The tables of a dynamic sink that are behind: one that cannot commit now is deferred and tried
//! again, one that never can is skipped if the query says so.
//!
//! A deferred table's sections are on disk before the group counts as committed. Everything about
//! one table happens under its lock, so a retry and a group's commit never overlap.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use krishiv_common::error::{KrishivError, KrishivStreamDynamicTableFailed};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::super::commit::CommitClock;
use super::attempt::{History, OnLost, Order, Refused, Table, TableState, commit_table};
use super::decide::walk;
use super::defer::{Deferred, Files, Lag, Skipped, join, table_key, uuid_of};
use super::group::{Failure, TableCommits, TableLocks};
use super::intent::{Floor, IntentId, Landed, TableIntent};
use super::records::{Intents, Records, RecordsError};
use super::shares::{Request, ShareRunner};
use super::table::records_failure;

/// Where the records of deferred and skipped sections are kept. A `key` is a [`table_key`].
pub(crate) trait DeferStore<F>: Sync {
    /// Writes the record, or keeps the one that is there. It gives the one on disk.
    fn write(
        &self,
        key: &str,
        group: u64,
        record: Deferred<F>,
    ) -> impl Future<Output = Result<Deferred<F>, RecordsError>> + Send;

    /// Deletes the records of these groups.
    fn delete(
        &self,
        key: &str,
        groups: &[u64],
    ) -> impl Future<Output = Result<(), RecordsError>> + Send;

    /// Writes down which rows were left out.
    fn skip(
        &self,
        key: &str,
        group: u64,
        record: Skipped,
    ) -> impl Future<Output = Result<(), RecordsError>> + Send;

    /// The newest intent of a table's branch.
    fn newest_intent(
        &self,
        uuid: &str,
        branch: &str,
    ) -> impl Future<Output = Result<Newest, RecordsError>> + Send;
}

/// What the records say about a table's intents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Newest {
    pub(crate) intent: Option<(IntentId, TableIntent)>,
    /// Whether every record could be read, so that no newer intent can be missing.
    pub(crate) proven: bool,
}

impl<F: Serialize + DeserializeOwned + Send + Sync> DeferStore<F> for Records {
    async fn write(
        &self,
        key: &str,
        group: u64,
        record: Deferred<F>,
    ) -> Result<Deferred<F>, RecordsError> {
        self.write_deferred(key, group, record).await
    }

    async fn delete(&self, key: &str, groups: &[u64]) -> Result<(), RecordsError> {
        self.delete_deferred(key, groups).await
    }

    async fn skip(&self, key: &str, group: u64, record: Skipped) -> Result<(), RecordsError> {
        self.write_skipped(key, group, record).await.map(drop)
    }

    async fn newest_intent(&self, uuid: &str, branch: &str) -> Result<Newest, RecordsError> {
        let intents = self.intents().await?;
        let proven = intents.proven_floor().is_some();
        let mut newest_first = intents.records.into_iter().rev();
        let intent = newest_first.find_map(|(id, tables)| {
            let mut tables = tables.into_iter();
            let intent = tables.find(|t| t.uuid == uuid && t.branch == branch)?;
            Some((id, intent))
        });
        Ok(Newest { intent, proven })
    }
}

/// One table's part of a group, or a retry of what the table still waits for.
#[derive(Debug)]
pub(crate) struct Due<T: Table> {
    /// The table as the attempts see it.
    pub(crate) table: T,
    /// Its name, for messages and records.
    pub(crate) name: String,
    /// Its uuid. A table that was dropped and created again is another table.
    pub(crate) uuid: String,
    /// The branch that the sink writes.
    pub(crate) branch: String,
    /// The group and its sections. `None`: a retry.
    pub(crate) group: Option<(u64, Vec<Files<T::File>>)>,
    /// The floor of the intents, if it proves anything.
    pub(crate) floor: Option<Floor>,
    /// Whether this run prepared the group.
    pub(crate) fresh: bool,
    /// What happens to sections whose commit mark is lost.
    pub(crate) on_lost: OnLost,
}

impl<T: Table> Due<T> {
    /// What its records and its lock are kept under.
    fn key(&self) -> String {
        table_key(&self.uuid, &self.branch)
    }
}

/// What is known about one table's branch between its commits.
#[derive(Debug)]
struct Behind<T: Table> {
    state: TableState<T::Loaded>,
    /// The sections that wait, by group. Each is on disk.
    deferred: BTreeMap<u64, Deferred<T::File>>,
    lag: Option<Lag>,
    /// Groups whose record is of no use but may still be on disk.
    stale: BTreeSet<u64>,
    /// The groups that waited when the latest retry began.
    retried: BTreeSet<u64>,
    /// Whether a share may have written an intent that this state does not know.
    unsure: bool,
}

impl<T: Table> Behind<T> {
    /// Whether a group was deferred after the retry `work` began. The retry's failure then says
    /// nothing about that group, so it must neither skip it nor change how the table lags.
    fn outran(&self, work: &Due<T>) -> bool {
        work.group.is_none() && self.deferred.keys().any(|g| !self.retried.contains(g))
    }
}

impl<T: Table> Default for Behind<T> {
    fn default() -> Self {
        Self {
            state: TableState::default(),
            deferred: BTreeMap::new(),
            lag: None,
            stale: BTreeSet::new(),
            retried: BTreeSet::new(),
            unsure: false,
        }
    }
}

/// A deferred table, as the progress events name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Waiting {
    /// The table's name.
    pub(crate) table: String,
    /// Its uuid.
    pub(crate) uuid: String,
    /// The branch that the sink writes.
    pub(crate) branch: String,
    /// Its first deferral.
    pub(crate) since_ms: u64,
    /// Its last error.
    pub(crate) error: String,
}

impl Waiting {
    /// The table and its branch: after a restart that changed the branch, a table can wait for both.
    pub(crate) fn key(&self) -> String {
        table_key(&self.uuid, &self.branch)
    }
}

/// The clock of a [`SinkTables`]: the caller's, or one that a long-lived owner holds with it.
enum Clock<'a> {
    Borrowed(&'a dyn CommitClock),
    Shared(Arc<dyn CommitClock>),
}

/// The tables of one sink.
pub(crate) struct SinkTables<'a, T: Table, D> {
    store: D,
    clock: Clock<'a>,
    /// The option `dynamicMaxDeferAge`.
    max_age: Duration,
    /// By [`table_key`], as `waiting`.
    locks: TableLocks<Behind<T>>,
    /// The deferred tables, readable while a table is locked.
    waiting: Mutex<BTreeMap<String, Waiting>>,
    /// The newest intents of earlier runs by uuid and branch, until the table's next commit.
    earlier: Mutex<BTreeMap<(String, String), (IntentId, TableIntent)>>,
    /// Where the commits run; in this task when none.
    shares: Option<&'a dyn ShareRunner<T::File>>,
}

impl<'a, T, D> SinkTables<'a, T, D>
where
    T: Table<Error = KrishivError>,
    T::File: Clone,
    D: DeferStore<T::File>,
{
    /// No table is behind yet.
    pub(crate) fn new(store: D, clock: &'a dyn CommitClock, max_age: Duration) -> Self {
        Self::with_clock(store, Clock::Borrowed(clock), max_age)
    }

    /// As [`SinkTables::new`], for an owner that holds the clock too.
    pub(crate) fn shared(store: D, clock: Arc<dyn CommitClock>, max_age: Duration) -> Self {
        Self::with_clock(store, Clock::Shared(clock), max_age)
    }

    fn with_clock(store: D, clock: Clock<'a>, max_age: Duration) -> Self {
        Self {
            store,
            clock,
            max_age,
            locks: TableLocks::default(),
            waiting: Mutex::default(),
            earlier: Mutex::default(),
            shares: None,
        }
    }

    /// Lets the commits of the groups and of the retries run in other tasks.
    pub(crate) fn with_shares(mut self, shares: &'a dyn ShareRunner<T::File>) -> Self {
        self.shares = Some(shares);
        self
    }

    /// Takes over the table's intent of an earlier run. After a lost share, reads what it may have
    /// written. Returns the floor for the next commit and whether a share was lost.
    async fn catch_up(
        &self,
        work: &Due<T>,
        behind: &mut Behind<T>,
    ) -> Result<(Option<Floor>, bool), RecordsError> {
        let key = (work.uuid.clone(), work.branch.clone());
        let found = {
            let mut earlier = self.earlier.lock().unwrap_or_else(PoisonError::into_inner);
            earlier.remove(&key)
        };
        if let Some(found) = found
            && behind
                .state
                .intent
                .as_ref()
                .is_none_or(|(id, _)| *id < found.0)
        {
            behind.state.intent = Some(found);
            behind.state.current = None;
        }
        if !behind.unsure {
            return Ok((work.floor, false));
        }
        let newest = self.store.newest_intent(&work.uuid, &work.branch).await?;
        behind.state.current = None;
        // An intent that is known is never given up for an older one.
        let known = behind.state.intent.as_ref().map(|(id, _)| *id);
        if newest.intent.as_ref().map(|(id, _)| *id) > known {
            behind.state.intent = newest.intent;
        }
        // Without every record, "no intent" proves nothing.
        Ok((work.floor.filter(|_| newest.proven), true))
    }

    /// Runs a table's commit in its share.
    async fn commit_in_share(
        &self,
        shares: &dyn ShareRunner<T::File>,
        work: &Due<T>,
        behind: &mut Behind<T>,
        (floor, fresh): (Option<Floor>, bool),
    ) -> Result<Vec<u64>, Failure<KrishivError>> {
        let deferred = behind.deferred.iter();
        let request = Request {
            name: work.name.clone(),
            uuid: work.uuid.clone(),
            branch: work.branch.clone(),
            floor,
            fresh,
            on_lost: work.on_lost,
            deferred: deferred.map(|(group, d)| (*group, d.clone())).collect(),
            group: work.group.clone(),
            intent: behind.state.intent.clone().map(Into::into),
        };
        // Until the reply is here: this future may be dropped at the time limit.
        behind.unsure = true;
        behind.state.current = None;
        let reply = shares.run(request).await.map_err(|e| Failure::Passing {
            denied: false,
            error: table_failed(&work.name, &format!("the task of its commit was lost: {e}")),
        })?;
        let (result, intent) = reply.into_parts();
        behind.state.intent = intent;
        behind.unsure = false;
        result
    }

    /// Takes over what earlier runs deferred and their intents, before the first commit. Without
    /// the intents, a commit that the owner rolled back would look like one that never landed, and
    /// a replay would write its rows again. A table that waited too long is still tried once.
    pub(crate) async fn restore(
        &self,
        found: BTreeMap<String, BTreeMap<u64, Deferred<T::File>>>,
        intents: Intents,
    ) {
        {
            let mut earlier = self.earlier.lock().unwrap_or_else(PoisonError::into_inner);
            // In ascending order, so the newest one of a table stays.
            for (id, tables) in intents.records {
                for intent in tables {
                    let key = (intent.uuid.clone(), intent.branch.clone());
                    earlier.insert(key, (id, intent));
                }
            }
        }
        for (key, deferred) in found {
            let mut behind = self.locks.lock(&key).await;
            behind.lag = Lag::of(&deferred);
            behind.deferred = deferred;
            self.note(&key, &behind, None);
        }
    }

    /// The deferred tables, the one that waits longest first.
    pub(crate) fn waiting(&self) -> Vec<Waiting> {
        let waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let mut tables: Vec<_> = waiting.values().cloned().collect();
        tables.sort_by_key(|w| w.since_ms);
        tables
    }

    /// Brings the list of deferred tables up to date. `error` is the last one, if it is newer
    /// than the records.
    fn note(&self, key: &str, behind: &Behind<T>, error: Option<&KrishivError>) {
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let (Some((_, last)), Some(lag)) = (behind.deferred.last_key_value(), behind.lag) else {
            waiting.remove(key);
            return;
        };
        waiting.insert(
            key.to_owned(),
            Waiting {
                table: last.table.clone(),
                uuid: uuid_of(key).to_owned(),
                branch: last.branch.clone(),
                since_ms: lag.since_ms,
                error: error.map_or_else(|| last.error.clone(), ToString::to_string),
            },
        );
    }

    fn now_ms(&self) -> u64 {
        let now_ms = match &self.clock {
            Clock::Borrowed(clock) => clock.now_ms(),
            Clock::Shared(clock) => clock.now_ms(),
        };
        u64::try_from(now_ms).unwrap_or(0)
    }

    /// Forgets the deferred `groups` and deletes their records. A record that stays is harmless:
    /// the table's mark says that its sections are in. The next commit tries the deletion again.
    async fn done(&self, key: &str, behind: &mut Behind<T>, groups: Vec<u64>) {
        for group in groups {
            behind.deferred.remove(&group);
            behind.stale.insert(group);
        }
        behind.lag = Lag::of(&behind.deferred);
        self.note(key, behind, None);
        if behind.stale.is_empty() {
            return;
        }
        let stale: Vec<u64> = behind.stale.iter().copied().collect();
        match self.store.delete(key, &stale).await {
            Ok(()) => behind.stale.clear(),
            Err(error) => {
                tracing::debug!(%error, uuid = uuid_of(key), "deferred records of committed sections stay");
            }
        }
    }

    /// Commits a snapshot with only `mark`, so that no later run asks about the sections up to it.
    async fn mark_only(
        &self,
        work: &Due<T>,
        state: &mut TableState<T::Loaded>,
        mark: u64,
        mut current: T::Loaded,
    ) -> Result<(), Failure<KrishivError>> {
        if let Some((id, _)) = &state.intent {
            // A share may have written it.
            work.table.number_above(id.n).await;
        }
        let mut attempts = 0_u32;
        loop {
            let head = current.head();
            let intent = state.intent.as_ref().map(|(_, intent)| intent);
            let landed_through = walk(head, intent, |id| current.node(id)).landed;
            if matches!(landed_through, Landed::Epoch(landed) if landed >= mark) {
                state.current = Some(current);
                return Ok(());
            }
            let intent = TableIntent {
                uuid: work.uuid.clone(),
                branch: work.branch.clone(),
                base: head,
                landed_through,
                // No section goes in with it.
                first: mark.saturating_add(1),
            };
            let id = work.table.write_intent(mark, intent.clone()).await?;
            state.intent = Some((id, intent));
            let error = match work.table.append(&current, mark, &[]).await {
                Ok(committed) => {
                    state.current = Some(committed);
                    return Ok(());
                }
                Err(Refused::Failed(failure)) => return Err(failure),
                Err(Refused::Conflict(error) | Refused::Unknown(error)) => error,
            };
            attempts = attempts.saturating_add(1);
            if !work.table.wait(&current, attempts).await {
                return Err(Failure::Passing {
                    denied: false,
                    error,
                });
            }
            current = work.table.load().await?;
        }
    }
}

impl<T, D> TableCommits for SinkTables<'_, T, D>
where
    T: Table<Error = KrishivError> + Send,
    T::File: Clone,
    D: DeferStore<T::File>,
{
    type Work = Due<T>;
    type Error = KrishivError;

    async fn commit(&self, work: &Due<T>) -> Result<(), Failure<KrishivError>> {
        let mut behind = self.locks.lock(&work.key()).await;
        if work.group.is_none() {
            behind.retried = behind.deferred.keys().copied().collect();
        }
        let (floor, caught_up) = self
            .catch_up(work, &mut behind)
            .await
            .map_err(records_failure)?;
        let fresh = work.fresh && !caught_up;
        if let Some(shares) = self.shares {
            let taken = self
                .commit_in_share(shares, work, &mut behind, (floor, fresh))
                .await?;
            self.done(&work.key(), &mut behind, taken).await;
            return Ok(());
        }
        let order = Order {
            uuid: &work.uuid,
            branch: &work.branch,
            floor,
            fresh,
            on_lost: work.on_lost,
        };
        // Copies: the commit may be dropped at its time limit, and the sections then still wait.
        let deferred = behind.deferred.clone();
        let group = work.group.clone();
        let taken = commit_table(&work.table, &mut behind.state, order, deferred, group).await?;
        self.done(&work.key(), &mut behind, taken).await;
        Ok(())
    }

    fn timed_out(&self, work: &Due<T>, limit: Duration) -> KrishivError {
        table_failed(
            &work.name,
            &format!("its commit did not finish within {} ms", limit.as_millis()),
        )
    }

    async fn defer(
        &self,
        work: &Due<T>,
        denied: bool,
        error: KrishivError,
    ) -> Result<(), KrishivError> {
        let mut behind = self.locks.lock(&work.key()).await;
        if behind.outran(work) {
            return Ok(());
        }
        let now_ms = self.now_ms();
        if let Some((group, sections)) = &work.group {
            let record = Deferred {
                table: work.name.clone(),
                branch: work.branch.clone(),
                at_ms: now_ms,
                denied,
                error: error.to_string(),
                sections: sections.clone(),
            };
            let written = self.store.write(&work.key(), *group, record).await;
            let written = written.map_err(|e| error_of(records_failure(e)))?;
            behind.stale.remove(group);
            if behind.deferred.is_empty() {
                tracing::warn!(table = %work.name, group, %error, "table deferred");
            }
            behind.deferred.insert(*group, written);
        } else if behind.deferred.is_empty() {
            // A group's commit took the sections while the retry waited for the lock.
            return Ok(());
        }
        let lag = Lag::failed(behind.lag, now_ms, denied);
        behind.lag = Some(lag);
        self.note(&work.key(), &behind, Some(&error));
        if lag.too_long(now_ms, self.max_age) {
            let waited = now_ms.saturating_sub(lag.since_ms) / 1000;
            return Err(table_failed(
                &work.name,
                &format!("it could not commit for {waited} s; the last error: {error}"),
            ));
        }
        Ok(())
    }

    async fn skip(&self, work: &Due<T>, error: KrishivError) -> Result<(), KrishivError> {
        let mut behind = self.locks.lock(&work.key()).await;
        if behind.outran(work) {
            return Ok(());
        }
        let Some(batch) = join(behind.deferred.clone(), work.group.clone()) else {
            return Ok(());
        };
        let mut sections = batch.sections;
        // An earlier attempt may have landed. Its rows must not be named as left out: they would
        // be written twice after a fall-back.
        self.catch_up(work, &mut behind)
            .await
            .map_err(|e| error_of(records_failure(e)))?;
        behind.state.current = None;
        let current = match work.table.load().await {
            Ok(current) => Some(current),
            Err(Failure::Lasting(_)) => None,
            Err(failure) => return Err(error_of(failure)),
        };
        if let Some(current) = &current {
            let intent = behind.state.intent.as_ref().map(|(_, intent)| intent);
            let walked = walk(current.head(), intent, |id| current.node(id));
            if let Landed::Epoch(landed) = walked.landed {
                sections.retain(|s| s.epoch > landed);
            }
        }
        if !sections.is_empty() {
            let record = Skipped::new(&work.name, &sections, &error.to_string());
            let written = self.store.skip(&work.key(), batch.mark, record).await;
            written.map_err(|e| error_of(records_failure(e)))?;
            tracing::warn!(table = %work.name, group = batch.mark, %error, "rows left out");
        }
        // A table that is gone, or that refuses also this snapshot for good, gets no mark.
        if let Some(current) = current {
            match self
                .mark_only(work, &mut behind.state, batch.mark, current)
                .await
            {
                Ok(()) | Err(Failure::Lasting(_)) => {}
                Err(failure) => return Err(error_of(failure)),
            }
        }
        self.done(&work.key(), &mut behind, batch.taken).await;
        Ok(())
    }
}

/// The error that ends the query because of one table.
pub(crate) fn table_failed(table: &str, reason: &str) -> KrishivError {
    KrishivStreamDynamicTableFailed {
        table_name: table.to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

fn error_of<E>(failure: Failure<E>) -> E {
    match failure {
        Failure::Passing { error, .. } | Failure::Lasting(error) | Failure::Undecided(error) => {
            error
        }
    }
}

#[cfg(test)]
mod tests;
