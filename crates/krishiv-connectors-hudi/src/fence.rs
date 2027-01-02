// SPDX-License-Identifier: Apache-2.0
//! What a write may still store in the table, asked before every request of the library.
//!
//! - Files that complete an instant make a commit, which the table's lock decides ([`Lease::commit`]). The
//!   library completes a write first in the metadata table and then in the table itself: the first file is
//!   kept here until the second one comes, and both are one commit.
//! - Other files and deletes need the lock ([`Lease::confirm`]).
//! - A cancelled query stores no more data files and does not commit. Once its write is committed, the cancel
//!   is too late, and the work after the commit goes on. Rollbacks of other writes and the files of a new
//!   table do not ask, so that they are not left half done.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use krishiv_common::error::KrishivError;
use object_store::path::Path;

use crate::lock::{Cancelled, Lease};

/// The guard of one write's requests.
pub(crate) struct Fence {
    lease: Arc<Lease>,
    cancelled: Cancelled,
    /// The table's folder.
    root: Path,
    progress: Mutex<Progress>,
}

#[derive(Default)]
struct Progress {
    /// The instants of the table that are started and not complete, without rollbacks.
    started: HashSet<String>,
    /// Completions in the metadata table whose instant is not complete in the table: instant, path, content.
    kept: Vec<(String, Path, Bytes)>,
    /// Set by the write's commit.
    committed: bool,
}

/// What a file is to the table.
#[derive(Debug, PartialEq, Eq)]
enum Role<'a> {
    Data,
    /// The start of an instant of the table.
    Start(&'a str),
    /// The completion of an instant, in the table or in its metadata table.
    Completion {
        instant: &'a str,
        in_metadata: bool,
        rollback: bool,
    },
    Other,
}

/// The role of the file at `path` below the table's folder.
fn role(path: &str) -> Role<'_> {
    let Some(path) = path.strip_prefix(".hoodie/") else {
        return Role::Data;
    };
    let (in_metadata, path) = match path.strip_prefix("metadata/.hoodie/") {
        Some(rest) => (true, rest),
        None => (false, path),
    };
    // Since table version 8 the timeline has a folder.
    let name = path.strip_prefix("timeline/").unwrap_or(path);
    let Some((times, action)) = name.split_once('.') else {
        return Role::Other;
    };
    let instant = times.split('_').next().unwrap_or(times);
    if name.contains('/') || instant.is_empty() || !instant.bytes().all(|b| b.is_ascii_digit()) {
        return Role::Other;
    }
    let (action, state) = action.rsplit_once('.').unwrap_or(("", action));
    let rollback = action == "rollback" || state == "rollback";
    match state {
        "requested" | "inflight" if in_metadata || rollback => Role::Other,
        "requested" | "inflight" => Role::Start(instant),
        _ => Role::Completion {
            instant,
            in_metadata,
            rollback,
        },
    }
}

impl Fence {
    pub(crate) fn new(lease: Arc<Lease>, cancelled: Cancelled, root: Path) -> Self {
        Self {
            lease,
            cancelled,
            root,
            progress: Mutex::default(),
        }
    }

    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Fails for a cancelled query whose write is not committed.
    pub(crate) fn check_cancelled(&self) -> Result<(), KrishivError> {
        if self.progress().committed {
            return Ok(());
        }
        (self.cancelled)().map_or(Ok(()), Err)
    }

    /// Asks for the put of `bytes` at `path`. `true` when it is done, and `false` when the caller may do it.
    ///
    /// # Errors
    /// `KRISHIV_CONCURRENT_COMMIT` when another writer has the table's lock, and the cancelled query's error.
    pub(crate) async fn put(&self, path: &Path, bytes: &Bytes) -> Result<bool, KrishivError> {
        let within = path.as_ref().strip_prefix(self.root.as_ref());
        match role(within.unwrap_or_default().trim_start_matches('/')) {
            Role::Data => self.check_cancelled()?,
            Role::Start(instant) => {
                self.progress().started.insert(instant.to_owned());
            }
            Role::Completion {
                instant,
                in_metadata,
                rollback,
            } => {
                let mut files = Vec::new();
                {
                    let mut progress = self.progress();
                    if in_metadata && progress.started.contains(instant) {
                        let kept = (instant.to_owned(), path.clone(), bytes.clone());
                        progress.kept.push(kept);
                        return Ok(true);
                    }
                    if !in_metadata {
                        let all = std::mem::take(&mut progress.kept);
                        let (of_this, others) = all.into_iter().partition(|(i, ..)| i == instant);
                        progress.kept = others;
                        let of_this: Vec<(String, Path, Bytes)> = of_this;
                        files.extend(of_this.into_iter().map(|(_, path, bytes)| (path, bytes)));
                        progress.started.remove(instant);
                    }
                }
                files.push((path.clone(), bytes.clone()));
                let of_write = !in_metadata && !rollback;
                if of_write {
                    self.check_cancelled()?;
                }
                let cancelled = of_write.then_some(&self.cancelled);
                self.lease.commit(&files, cancelled).await?;
                if of_write {
                    self.progress().committed = true;
                }
                return Ok(true);
            }
            Role::Other => {}
        }
        self.lease.confirm().await?;
        Ok(false)
    }

    /// Asks for a delete.
    ///
    /// # Errors
    /// `KRISHIV_CONCURRENT_COMMIT` when another writer has the table's lock.
    pub(crate) async fn delete(&self) -> Result<(), KrishivError> {
        self.lease.confirm().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_have_their_roles() {
        let done = |instant, in_metadata, rollback| Role::Completion {
            instant,
            in_metadata,
            rollback,
        };
        for (path, expected) in [
            ("a=1/f_0-1-0_20270101.parquet", Role::Data),
            (".hoodie/hoodie.properties", Role::Other),
            (".hoodie/timeline/20.commit.requested", Role::Start("20")),
            (".hoodie/timeline/20.inflight", Role::Start("20")),
            (".hoodie/timeline/20_21.commit", done("20", false, false)),
            (".hoodie/20.commit", done("20", false, false)),
            (".hoodie/timeline/20_21.rollback", done("20", false, true)),
            (".hoodie/timeline/20.rollback.inflight", Role::Other),
            (".hoodie/timeline/history/20_21_0.parquet", Role::Other),
            (".hoodie/metadata/files/20_21.hfile", Role::Other),
            (
                ".hoodie/metadata/.hoodie/timeline/20_21.deltacommit",
                done("20", true, false),
            ),
            (
                ".hoodie/metadata/.hoodie/timeline/20.deltacommit.requested",
                Role::Other,
            ),
        ] {
            assert_eq!(role(path), expected, "{path}");
        }
    }
}
