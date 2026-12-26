// SPDX-License-Identifier: Apache-2.0
//! Commits one group to its tables: many at once, and no table holds up the others for long.
//!
//! [`commit_group`] only orders the work and sorts how each table ended. What a commit, a deferral
//! and a skip are is in [`TableCommits`]. A group is closed when no table failed: then every
//! section is in its table, durably deferred, or left out with a record of it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::OwnedMutexGuard;
use tokio::time::timeout;

/// Why a table did not take its sections.
#[derive(Debug)]
pub(crate) enum Failure<E> {
    /// It can pass: the catalog is down or busy, access is denied, others committed all the time.
    Passing {
        /// Whether the table refused access.
        denied: bool,
        /// The error.
        error: E,
    },
    /// It cannot pass: the table is gone or was recreated, a type changed, the branch is missing.
    Lasting(E),
    /// Nobody but the operator can decide, as for a lost commit mark. It is never deferred, and
    /// the option for incompatible tables does not cover it.
    Undecided(E),
}

/// What the sink does with the tables of a group.
pub(crate) trait TableCommits: Sync {
    /// The sections of one table.
    type Work: Sync;
    /// An error of one table.
    type Error: Send;

    /// Walks, writes the intent and commits. It may be dropped at any await when the time is up;
    /// a request that was sent then has an unknown outcome, as after a crash.
    fn commit(
        &self,
        work: &Self::Work,
    ) -> impl Future<Output = Result<(), Failure<Self::Error>>> + Send;

    /// The error of a commit that did not end within `limit`.
    fn timed_out(&self, work: &Self::Work, limit: Duration) -> Self::Error;

    /// Makes the sections durable for a later commit. An error fails the query, also when the
    /// record is written but the table has waited too long.
    fn defer(
        &self,
        work: &Self::Work,
        denied: bool,
        error: Self::Error,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Records that the rows never go into the table.
    fn skip(
        &self,
        work: &Self::Work,
        error: Self::Error,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// The options for a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rules {
    /// `dynamicCommitParallelism`; at least one.
    pub(crate) parallel: usize,
    /// `dynamicCommitTimeout`, for each table from its own start.
    pub(crate) timeout: Duration,
    /// `onTableError = defer`; otherwise a passing error fails the query.
    pub(crate) defer: bool,
    /// `onIncompatibleGroup = skip`; otherwise a lasting error fails the query.
    pub(crate) skip: bool,
}

/// How the tables of a group ended, by their places in the work.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Report<E> {
    /// How many tables took their sections.
    pub(crate) committed: usize,
    /// The tables whose sections wait.
    pub(crate) deferred: Vec<usize>,
    /// The tables whose sections were left out.
    pub(crate) skipped: Vec<usize>,
    /// The tables that fail the query. Empty: the group is closed.
    pub(crate) failed: Vec<(usize, E)>,
}

enum End<E> {
    Committed,
    Deferred,
    Skipped,
    Failed(E),
}

/// Commits a group. Every table is tried, also after one failed, so that a broken table costs the
/// others nothing.
pub(crate) async fn commit_group<T: TableCommits>(
    tables: &T,
    work: &[T::Work],
    rules: Rules,
) -> Report<T::Error> {
    let runs: Vec<_> = work
        .iter()
        .enumerate()
        .map(|(at, work)| async move { (at, commit_table(tables, work, rules).await) })
        .collect();
    let mut ends: Vec<_> = futures::stream::iter(runs)
        .buffer_unordered(rules.parallel.max(1))
        .collect()
        .await;
    ends.sort_unstable_by_key(|(at, _)| *at);

    let mut report = Report {
        committed: 0,
        deferred: Vec::new(),
        skipped: Vec::new(),
        failed: Vec::new(),
    };
    for (at, end) in ends {
        match end {
            End::Committed => report.committed += 1,
            End::Deferred => report.deferred.push(at),
            End::Skipped => report.skipped.push(at),
            End::Failed(error) => report.failed.push((at, error)),
        }
    }
    report
}

async fn commit_table<T: TableCommits>(tables: &T, work: &T::Work, rules: Rules) -> End<T::Error> {
    let failure = match timeout(rules.timeout, tables.commit(work)).await {
        Ok(Ok(())) => return End::Committed,
        Ok(Err(failure)) => failure,
        Err(_) => Failure::Passing {
            denied: false,
            error: tables.timed_out(work, rules.timeout),
        },
    };
    match failure {
        Failure::Passing { denied, error } if rules.defer => {
            match tables.defer(work, denied, error).await {
                Ok(()) => End::Deferred,
                Err(error) => End::Failed(error),
            }
        }
        Failure::Lasting(error) if rules.skip => match tables.skip(work, error).await {
            Ok(()) => End::Skipped,
            Err(error) => End::Failed(error),
        },
        Failure::Passing { error, .. } | Failure::Lasting(error) | Failure::Undecided(error) => {
            End::Failed(error)
        }
    }
}

/// One lock per table uuid, so that a retry of deferred sections and the commit of a group never
/// work on the same table together. The lock holds what is remembered about the table, so `S` has to
/// be small.
#[derive(Debug, Default)]
pub(crate) struct TableLocks<S> {
    /// One entry for each table that was used; never removed.
    tables: Mutex<HashMap<String, Arc<tokio::sync::Mutex<S>>>>,
}

impl<S: Default> TableLocks<S> {
    /// Waits for the table. It is free again when the guard is dropped.
    pub(crate) async fn lock(&self, uuid: &str) -> OwnedMutexGuard<S> {
        let table = {
            let mut tables = self.tables.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(tables.entry(uuid.to_owned()).or_default())
        };
        table.lock_owned().await
    }
}

#[cfg(test)]
mod tests;
