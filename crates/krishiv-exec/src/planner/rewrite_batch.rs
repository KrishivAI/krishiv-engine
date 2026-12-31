// SPDX-License-Identifier: Apache-2.0
//! One `rewrite_data_files` call: file groups staged by their queries and committed together, or
//! several at a time under partial progress (design `0.4-W2-iceberg-v3.md` §4.1a).
//!
//! The table offers a [`RewriteBatch`], which stages, commits and aborts groups;
//! [`run_rewrite`] decides when, as Iceberg's `RewriteDataFilesSparkAction` does.

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use krishiv_common::error::{ErrorClass, KrishivError, KrishivIcebergProcedureArgument};

use super::row_level::{RewriteGroup, RowLevelWrite};
use crate::error::Result;
use crate::operator::Sink;

/// How a `rewrite_data_files` call runs its groups and commits them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RewriteCadence {
    /// Group queries running at once (`max-concurrent-file-group-rewrites`; 0 runs as 1).
    pub max_concurrent: usize,
    /// Several commits instead of one (`partial-progress.enabled`).
    pub partial: Option<PartialProgress>,
    /// Whether delete files no data file needs are removed at the end
    /// (`remove-dangling-deletes`).
    pub remove_dangling_deletes: bool,
}

/// The limits of a call that commits as it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartialProgress {
    /// The most commits the groups are spread over (`partial-progress.max-commits`).
    pub max_commits: usize,
    /// The commits that may be missing before the call fails
    /// (`partial-progress.max-failed-commits`); a negative limit always fails, as Iceberg's does.
    pub max_failed_commits: i64,
}

/// What one commit of a [`RewriteBatch`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RewriteCommit {
    /// Data files the commit added.
    pub added_files: usize,
}

/// What a whole `rewrite_data_files` call did: its result row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RewriteOutcome {
    /// Data files replaced by the commits that succeeded.
    pub rewritten_files: usize,
    /// Data files those commits added.
    pub added_files: usize,
    /// Bytes of the replaced files.
    pub rewritten_bytes: i64,
    /// Data files of the groups whose query failed (partial progress only).
    pub failed_files: usize,
    /// Delete files removed because no data file needed them.
    pub removed_delete_files: usize,
}

/// The staged groups of one `rewrite_data_files` call over one pinned snapshot
/// ([`RowLevelTable::rewrite_batch`](super::RowLevelTable::rewrite_batch)). A group is named by
/// its index in the planned list. Every commit is validated from the pinned snapshot.
///
/// Dropping a batch with staged groups deletes their files in the background.
pub trait RewriteBatch: Send + Sync + fmt::Debug {
    /// How the call's options ask for the groups to run and commit.
    fn cadence(&self) -> RewriteCadence;

    /// The sink of `group`'s query. Its finalize stages the written files under the group and
    /// commits nothing.
    ///
    /// # Errors
    /// As [`RowLevelTable::rewriter`](super::RowLevelTable::rewriter).
    fn group_sink(&self, group: usize, request: &RowLevelWrite) -> Result<Arc<dyn Sink>>;

    /// Replaces the files of `groups` by their staged ones in one commit. A commit that is known
    /// to have failed deletes the groups' staged files; one without an answer deletes nothing.
    /// Either way the groups are no longer staged.
    ///
    /// # Errors
    /// A conflict with a concurrent change, or a commit that failed or got no answer.
    fn commit<'a>(&'a self, groups: &'a [usize]) -> BoxFuture<'a, Result<RewriteCommit>>;

    /// Deletes the staged files of `groups` and returns once they are gone. The groups' queries
    /// must have ended. A group whose sink never finished has nothing staged: the sink's own guard
    /// deletes its files. A file that cannot be deleted is logged, and is an orphan.
    fn abort<'a>(&'a self, groups: &'a [usize]) -> BoxFuture<'a, ()>;

    /// Removes the delete files no live data file needs, in a commit of its own; without one,
    /// nothing is committed. Returns how many it removed.
    ///
    /// # Errors
    /// As [`commit`](Self::commit).
    fn remove_dangling_deletes(&self) -> BoxFuture<'_, Result<usize>>;

    /// The last commit this batch made, in the form a sink reports: the call commits outside any
    /// query, so no query's metrics carry it. With partial progress only the last snapshot is
    /// named. `None` when nothing landed or the table format does not tell.
    fn committed_outcome(&self) -> Option<super::TableWriteOutcome> {
        None
    }
}

/// Runs the `groups` of a call and commits them at the batch's cadence. `run` runs one group's
/// query into its [`group_sink`](RewriteBatch::group_sink); `check` fails once the statement is
/// cancelled, and is asked before every group and commit.
///
/// Without partial progress one failed group fails the call and nothing is committed. With it, a
/// failed group is counted and a failed commit is logged, and the call fails only when more than
/// [`PartialProgress::max_failed_commits`] are missing. Whatever fails, no group query is left
/// running and no uncommitted group staged when this returns.
///
/// The group queries are polled by this one future: up to `max_concurrent` are open at a time,
/// whatever the session's task slots, and they stand still while a commit runs.
///
/// # Errors
/// The first failure of a group or a commit without partial progress; a cancellation;
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for too many missing commits; a failed removal of
/// dangling deletes.
pub async fn run_rewrite<'a>(
    batch: &dyn RewriteBatch,
    groups: &[RewriteGroup],
    run: impl Fn(usize) -> BoxFuture<'a, Result<()>>,
    check: impl Fn() -> Result<()>,
) -> Result<RewriteOutcome> {
    let cadence = batch.cadence();
    let mut call = Call {
        batch,
        groups,
        outcome: RewriteOutcome::default(),
        staged: Vec::new(),
        commits: 0,
        unknown_commits: 0,
    };
    if !groups.is_empty() {
        if let Err(e) = call.run(cadence, &run, &check).await {
            call.batch.abort(&call.staged).await;
            return Err(e);
        }
        if let Some(partial) = cadence.partial {
            call.check_commits(partial)?;
        }
    }
    if cadence.remove_dangling_deletes {
        check()?;
        call.outcome.removed_delete_files = batch.remove_dangling_deletes().await?;
    }
    Ok(call.outcome)
}

/// A call in progress.
struct Call<'c> {
    batch: &'c dyn RewriteBatch,
    groups: &'c [RewriteGroup],
    outcome: RewriteOutcome,
    /// Groups whose query succeeded, in that order, not yet committed.
    staged: Vec<usize>,
    /// Commits that succeeded.
    commits: usize,
    /// Failed commits that got no answer, so the table may hold them.
    unknown_commits: usize,
}

impl Call<'_> {
    /// Runs every group and commits them. On an error no query is running, and `staged` holds
    /// what is left to abort.
    async fn run<'a>(
        &mut self,
        cadence: RewriteCadence,
        run: &impl Fn(usize) -> BoxFuture<'a, Result<()>>,
        check: &impl Fn() -> Result<()>,
    ) -> Result<()> {
        let per_commit = cadence
            .partial
            .map(|p| self.groups.len().div_ceil(p.max_commits.max(1)));
        let mut waiting = 0..self.groups.len();
        let mut running = FuturesUnordered::new();
        let mut failure: Option<KrishivError> = None;
        loop {
            while failure.is_none() && running.len() < cadence.max_concurrent.max(1) {
                let Some(group) = waiting.next() else { break };
                if let Err(e) = check() {
                    failure = Some(e);
                    break;
                }
                let query = run(group);
                running.push(async move { (group, query.await) });
            }
            let Some((group, result)) = running.next().await else {
                break;
            };
            match result {
                Ok(()) => self.staged.push(group),
                Err(e) => {
                    self.batch.abort(&[group]).await;
                    if per_commit.is_some() && failure.is_none() && !is_cancelled(&e) {
                        tracing::warn!(group, error = %e, "a file group was not rewritten");
                        self.outcome.failed_files += self.files(&[group]);
                    } else {
                        failure.get_or_insert(e);
                    }
                }
            }
            if failure.is_none() && per_commit.is_some_and(|n| self.staged.len() >= n) {
                failure = self.commit_partial(check).await.err();
            }
        }
        if let Some(e) = failure {
            return Err(e);
        }
        if per_commit.is_some() {
            return self.commit_partial(check).await;
        }
        check()?;
        self.staged.sort_unstable();
        let groups = std::mem::take(&mut self.staged);
        let commit = self.batch.commit(&groups).await?;
        self.committed(&groups, commit);
        Ok(())
    }

    /// Commits the staged groups, if any. Only a cancellation is an error.
    async fn commit_partial(&mut self, check: &impl Fn() -> Result<()>) -> Result<()> {
        if self.staged.is_empty() {
            return Ok(());
        }
        check()?;
        let groups = std::mem::take(&mut self.staged);
        match self.batch.commit(&groups).await {
            Ok(commit) => self.committed(&groups, commit),
            Err(e) if is_cancelled(&e) => return Err(e),
            // An unknown outcome is a failed commit too, as in Iceberg's `BaseCommitService`: the
            // batch kept its files, and it counts against `max-failed-commits`.
            Err(e) if is_unknown(&e) => {
                self.unknown_commits += 1;
                tracing::warn!(
                    groups = groups.len(),
                    error = %e,
                    "a partial-progress commit of rewritten files got no answer and may have \
                     landed; the result does not count its files"
                );
            }
            Err(e) => {
                tracing::warn!(
                    groups = groups.len(),
                    error = %e,
                    "a partial-progress commit of rewritten files failed"
                );
            }
        }
        Ok(())
    }

    fn committed(&mut self, groups: &[usize], commit: RewriteCommit) {
        self.commits += 1;
        self.outcome.added_files += commit.added_files;
        self.outcome.rewritten_files += self.files(groups);
        // Saturating: the commit is made, so a count too large to hold must not fail it.
        self.outcome.rewritten_bytes = groups
            .iter()
            .filter_map(|&g| self.groups.get(g))
            .fold(self.outcome.rewritten_bytes, |n, g| {
                n.saturating_add(g.input_bytes)
            });
    }

    fn files(&self, groups: &[usize]) -> usize {
        let groups = groups.iter().filter_map(|&g| self.groups.get(g));
        groups.map(|g| g.files.len()).sum()
    }

    /// Iceberg's check after the last commit. It counts against `min(groups, max-commits)`, so
    /// 5 groups in at most 4 commits (3 commits of 2, 2 and 1) already miss one.
    fn check_commits(&self, partial: PartialProgress) -> Result<()> {
        let missing = (self.groups.len().min(partial.max_commits)).saturating_sub(self.commits);
        let max = partial.max_failed_commits;
        if i64::try_from(missing).unwrap_or(i64::MAX) > max {
            // Iceberg's text, then what it leaves out: an unanswered commit may be in the table.
            let landed = match self.unknown_commits {
                0 => String::new(),
                n => format!(
                    " The outcome of {n} of them is unknown: they may have landed, so check the \
                     table's snapshots before running the rewrite again."
                ),
            };
            return Err(KrishivIcebergProcedureArgument {
                message: format!(
                    "partial-progress.enabled is true but {missing} rewrite commits failed. This \
                     is more than the maximum allowed failures of {max}. Check the logs to \
                     determine why the individual commits failed. If this is persistent it may \
                     help to increase partial-progress.max-commits which will split the rewrite \
                     operation into smaller commits.{landed}"
                ),
            }
            .into());
        }
        if missing > 0 {
            tracing::warn!(
                missing,
                "partial progress made fewer commits than partial-progress.max-commits allows"
            );
        }
        Ok(())
    }
}

fn is_cancelled(e: &KrishivError) -> bool {
    e.error_class() == ErrorClass::OperationCanceled
}

fn is_unknown(e: &KrishivError) -> bool {
    e.error_class() == ErrorClass::KrishivIcebergCommitStateUnknown
}

#[cfg(test)]
#[path = "rewrite_batch_tests.rs"]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]; never runs on a compute worker"
)]
mod tests;
