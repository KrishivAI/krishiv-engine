// SPDX-License-Identifier: Apache-2.0
//! Carries out a [`CleanPolicy`]: deletes or moves the files of the batches whose retention has
//! passed, and records how far it got in the [`CleanLog`].
//!
//! - A file is touched only while it still has the size and modification time of its log entry.
//!   One written again since then was not read in that form, so it stays.
//! - The files go first, the record after them. A crash in between repeats the work, which then
//!   finds the files gone.
//! - Cleaning is best effort: a file that cannot be cleaned does not stop the stream. Its batch
//!   is not recorded as done, so the next start tries it again; this run goes on with later ones.
//! - A move does not replace another file. A target with the same bytes is the copy of an earlier
//!   move that a crash cut short, so the source file is deleted; any other file at the target
//!   keeps the source file where it is.
//! - A [`FileStore`] has no conditional operations, so the check and the delete or move are two
//!   steps. A file written again in between is deleted or moved in its new form, and a file that
//!   appears at the target in between can be replaced. Writers must not reuse the name of an input
//!   file, or write under the archive directory, while the stream runs.

use std::sync::Arc;

use futures::{StreamExt, stream};
use krishiv_exec::Result;

use super::clean_log::CleanLog;
use super::clean_policy::{CleanAction, CleanPolicy};
use super::file::{FileEntry, FileStore};
use super::fingerprint::Fingerprints;

/// How many files are cleaned at a time.
const PARALLEL: usize = 16;

/// The cleaning of one source.
#[derive(Debug)]
pub struct Cleaner {
    policy: CleanPolicy,
    store: Arc<dyn FileStore>,
    log: CleanLog,
    /// Told of files before they go, when the source skips copies.
    fingerprints: Option<Arc<Fingerprints>>,
    /// The first entry this run has not tried.
    next: u64,
    /// Whether an entry before `next` has files left, so that no later one is recorded.
    left_over: bool,
}

impl Cleaner {
    /// Cleans the files in `store` by `policy`, going on where `log` ends.
    #[must_use]
    pub fn new(policy: CleanPolicy, store: Arc<dyn FileStore>, log: CleanLog) -> Self {
        Self {
            policy,
            store,
            log,
            fingerprints: None,
            next: 0,
            left_over: false,
        }
    }

    /// The cleaner that has `fingerprints` hash the files before they go.
    #[must_use]
    pub fn with_fingerprints(mut self, fingerprints: Option<Arc<Fingerprints>>) -> Self {
        self.fingerprints = fingerprints;
        self
    }

    /// To call once entry `n` is committed: records the time and cleans what is due at `now_ms`.
    /// `files` gives the files of an entry; one that is void has none.
    ///
    /// # Errors
    /// The clean log's, and that of storing the hashes of the files to remove; a file that cannot
    /// be cleaned is not an error.
    pub async fn committed(
        &mut self,
        n: u64,
        now_ms: i64,
        files: impl Fn(u64) -> Vec<FileEntry>,
    ) -> Result<()> {
        self.log.committed(n, now_ms).await?;
        let due = self.log.due(n, now_ms, self.policy.retention_ms).await?;
        let mut done = None;
        for entry in due.start.max(self.next)..due.end {
            let (policy, store) = (&self.policy, self.store.as_ref());
            let files = files(entry);
            if let Some(fingerprints) = &self.fingerprints {
                fingerprints.before_removal(&files).await?;
            }
            let all_clean = stream::iter(files)
                .map(|file| async move { clean(policy, store, &file).await })
                .buffer_unordered(PARALLEL)
                .fold(true, |all, outcome| async move { all && outcome.is_ok() })
                .await;
            // The crate has no logger, so a failure shows only as a file that is still there.
            self.left_over |= !all_clean;
            if !self.left_over {
                done = Some(entry);
            }
            self.next = entry.saturating_add(1);
        }
        match done {
            Some(entry) => self.log.cleaned_through(entry).await,
            None => Ok(()),
        }
    }
}

/// Deletes or moves `file`; fine when it is gone, was written again, or has nowhere to go.
async fn clean(policy: &CleanPolicy, store: &dyn FileStore, file: &FileEntry) -> Result<()> {
    let unchanged = store
        .stat(&file.path)
        .await?
        .is_some_and(|now| now.size == file.size && now.modified_ms == file.modified_ms);
    if !unchanged {
        return Ok(());
    }
    match &policy.action {
        CleanAction::Delete => store.delete(&file.path).await,
        CleanAction::Move(target) => {
            let Some(to) = target.of(&file.path) else {
                return Ok(());
            };
            let Some(other) = store.stat(&to).await? else {
                return store.rename(&file.path, &to).await;
            };
            // Only the same bytes make the target a copy of this file.
            if other.size == file.size && store.read(&to).await? == store.read(&file.path).await? {
                store.delete(&file.path).await
            } else {
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests;
