// SPDX-License-Identifier: Apache-2.0
//! The commit files of a table whose catalog decides its commits (Delta's `catalogManaged`
//! feature; design note `0.4-unity` §6.4).
//!
//! Such a commit is a file under `_delta_log/_staged_commits/` until the catalog accepts it for a
//! version. From then on it is the table's commit, whether or not `N.json` exists: copying it
//! there (publishing) only lets the catalog forget it, so a failed copy never fails the commit and
//! the next writer makes it up.
//!
//! Three rules keep the log right:
//! - A resend goes under the same staged file name, so the catalog sees the same commit.
//! - Commits are published in version order without a gap, and a version is reported only when it
//!   and all before it are in the log: the catalog drops every commit up to a reported version.
//! - Staged files are never deleted here. One whose send had no clear answer may still be
//!   accepted, and a reader may hold a list that names a published one.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use delta_kernel::{KernelError, StorageHandler as _};
use krishiv_common::error::{InternalError, KrishivError};
use serde_json::{Map, Value};
use url::Url;

use super::{LogStore, Put};
use crate::commit::column_mapping::uuid4;
use crate::commit::winner::{commit_url, read_bytes, read_url};
use crate::engine::DeltaEngine;
use crate::engine::json::check_size;
use crate::error::from_kernel;

/// How often one put sends its commit to a catalog that asks to be asked again.
const SENDS: u32 = 5;

/// A commit the catalog has accepted, or is asked to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::commit) struct RatifiedCommit {
    pub(in crate::commit) version: u64,
    /// The name of its file in `_delta_log/_staged_commits/`.
    pub(in crate::commit) file_name: String,
    /// The file's size in bytes.
    pub(in crate::commit) size: u64,
    /// When the store last wrote the file, in epoch milliseconds.
    pub(in crate::commit) modified_ms: i64,
    /// Its in-commit timestamp.
    pub(in crate::commit) timestamp_ms: i64,
}

/// What a catalog says to a commit.
#[derive(Debug)]
pub(in crate::commit) enum Answer {
    /// It is the table's commit of its version.
    Accepted,
    /// The version has a commit. It may be this one, from an earlier send.
    VersionExists,
    /// Not accepted: too many accepted commits are not published yet.
    PublishFirst(KrishivError),
    /// Not accepted: too many requests.
    Throttled(KrishivError),
    /// No clear answer: it may be accepted now or later.
    Unknown(KrishivError),
    /// Not accepted, and the same commit never will be.
    Refused(KrishivError),
}

/// A catalog's answer on its way.
pub(in crate::commit) type Reply<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The catalog's side of one table's commits.
pub(in crate::commit) trait CatalogCommitter: Send + Sync {
    /// Asks the catalog to accept `commit`. The future is always run to its end.
    fn add<'a>(&'a self, commit: &'a RatifiedCommit) -> Reply<'a, Answer>;

    /// The accepted commits the catalog still holds, in any order. Every accepted commit missing
    /// here must have been reported as published.
    fn unpublished(&self) -> Reply<'_, Result<Vec<RatifiedCommit>, KrishivError>>;

    /// Tells the catalog that every commit up to `version` is in `_delta_log`.
    fn published(&self, version: u64) -> Reply<'_, Result<(), KrishivError>>;
}

/// The commits of a table whose catalog decides them. Used on the log pool.
pub(in crate::commit) struct CatalogLog<'a> {
    engine: &'a DeltaEngine,
    table: &'a str,
    catalog: &'a dyn CatalogCommitter,
    /// The first wait after [`Answer::Throttled`]; each later one is twice as long.
    wait: Duration,
    /// The file of the last put, which a resend uses again.
    staged: RefCell<Option<(Bytes, RatifiedCommit)>>,
}

impl<'a> CatalogLog<'a> {
    pub(in crate::commit) fn new(
        engine: &'a DeltaEngine,
        table: &'a str,
        catalog: &'a dyn CatalogCommitter,
    ) -> Self {
        Self {
            engine,
            table,
            catalog,
            wait: Duration::from_millis(500),
            staged: RefCell::new(None),
        }
    }

    #[cfg(test)]
    pub(super) fn with_wait(self, wait: Duration) -> Self {
        Self { wait, ..self }
    }

    fn kernel(&self, e: &KernelError) -> KrishivError {
        from_kernel(e, self.table)
    }

    /// The staged file of `bytes` for `version`, written unless the last put wrote it.
    fn stage(&self, version: u64, bytes: &Bytes) -> Result<RatifiedCommit, KrishivError> {
        if let Some((last, commit)) = &*self.staged.borrow()
            && commit.version == version
            && last == bytes
        {
            return Ok(commit.clone());
        }
        let timestamp_ms = in_commit_timestamp(bytes)
            .ok_or_else(|| malformed(version, "it has no in-commit timestamp"))?;
        let file_name = format!("{version:020}.{}.json", uuid4());
        let url = self.staged_url(version, &file_name)?;
        let size = bytes.len() as u64;
        // A file over the limit could not be read again.
        check_size(self.engine.limits(), url.as_str(), size)?;
        let storage = self.engine.storage();
        storage
            .put_bytes(&url, bytes.clone(), false)
            .map_err(|e| self.kernel(&e))?;
        let meta = storage.head(&url).map_err(|e| self.kernel(&e))?;
        let commit = RatifiedCommit {
            version,
            file_name,
            size,
            modified_ms: meta.last_modified,
            timestamp_ms,
        };
        *self.staged.borrow_mut() = Some((bytes.clone(), commit.clone()));
        Ok(commit)
    }

    /// The URL of a staged file. A listed name comes from the server, so it is checked: it must be
    /// a plain file name of its version.
    fn staged_url(&self, version: u64, file_name: &str) -> Result<Url, KrishivError> {
        let unique = file_name
            .strip_prefix(&format!("{version:020}."))
            .and_then(|rest| rest.strip_suffix(".json"));
        let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_');
        if !unique.is_some_and(|u| !u.is_empty() && u.chars().all(plain)) {
            return Err(malformed(version, "its staged file has an invalid name"));
        }
        self.engine
            .table_root()
            .join(&format!("_delta_log/_staged_commits/{file_name}"))
            .map_err(|e| malformed(version, &e.to_string()))
    }

    fn unpublished(&self) -> Result<Vec<RatifiedCommit>, KrishivError> {
        let mut commits = self
            .engine
            .shared()
            .block_on(self.catalog.unpublished())
            .map_err(|e| self.kernel(&e))?;
        commits.sort_by_key(|c| c.version);
        Ok(commits)
    }

    fn logged(&self, version: u64) -> Result<Option<Bytes>, KrishivError> {
        Ok(read_bytes(self.engine, version, self.table)?.map(|(_, bytes)| bytes))
    }

    /// Copies the catalog's unpublished commits to `_delta_log`, oldest first, and reports the
    /// last version up to which the log is whole. Stops at the first commit it cannot copy.
    ///
    /// # Errors
    /// Why it stopped; the commits before that are published and reported.
    pub(in crate::commit) fn publish(&self) -> Result<(), KrishivError> {
        let commits = self.unpublished()?;
        let Some(first) = commits.first() else {
            return Ok(());
        };
        if let Some(before) = first.version.checked_sub(1)
            && self.logged(before)?.is_none()
        {
            return Err(malformed(
                before,
                "it is neither in the log nor the catalog",
            ));
        }
        let mut whole = None;
        let mut stopped = Ok(());
        for (version, commit) in (first.version..).zip(&commits) {
            stopped = if commit.version == version {
                self.publish_one(commit)
            } else {
                Err(malformed(version, "the catalog's list of commits skips it"))
            };
            if stopped.is_err() {
                break;
            }
            whole = Some(version);
        }
        if let Some(version) = whole {
            self.engine
                .shared()
                .block_on(self.catalog.published(version))
                .map_err(|e| self.kernel(&e))?;
        }
        stopped
    }

    fn publish_one(&self, commit: &RatifiedCommit) -> Result<(), KrishivError> {
        let version = commit.version;
        let staged = self.staged_url(version, &commit.file_name)?;
        let Some(bytes) = read_url(self.engine, &staged, self.table)? else {
            // Published by another writer, and its staged file cleaned up.
            return match self.logged(version)? {
                Some(_) => Ok(()),
                None => Err(malformed(version, "its staged file is missing")),
            };
        };
        let url = commit_url(self.engine.table_root(), version)?;
        let Err(e) = self.engine.storage().put_bytes(&url, bytes.clone(), false) else {
            return Ok(());
        };
        if !matches!(e.without_backtrace(), KernelError::FileAlreadyExists(_)) {
            return Err(self.kernel(&e));
        }
        if self.logged(version)?.is_some_and(|there| there == bytes) {
            Ok(())
        } else {
            Err(malformed(
                version,
                "the log holds another commit than the catalog accepted",
            ))
        }
    }
}

impl LogStore for CatalogLog<'_> {
    fn put(&self, version: u64, bytes: Bytes) -> Result<Put, KrishivError> {
        let commit = self.stage(version, &bytes)?;
        let mut wait = self.wait;
        let mut sends = 1;
        loop {
            let answer = self
                .engine
                .shared()
                .block_on_to_completion(async { Ok(self.catalog.add(&commit).await) })
                // Cancelled before the send; every earlier answer in this loop was a clear no.
                .map_err(|e| self.kernel(&e))?;
            match answer {
                Answer::Accepted => {
                    // The commit is the table's whether or not this works; the next one retries.
                    drop(self.publish());
                    return Ok(Put::Written);
                }
                Answer::VersionExists => return Ok(Put::Exists),
                Answer::Unknown(error) => return Ok(Put::Unknown(error)),
                Answer::Refused(error) => return Err(error),
                Answer::PublishFirst(error) | Answer::Throttled(error) if sends == SENDS => {
                    return Err(error);
                }
                Answer::PublishFirst(_) => self.publish()?,
                Answer::Throttled(_) => {
                    self.engine
                        .shared()
                        .block_on(async {
                            tokio::time::sleep(wait).await;
                            Ok(())
                        })
                        .map_err(|e| self.kernel(&e))?;
                    wait *= 2;
                }
            }
            sends += 1;
        }
    }

    /// The commit of `version`: its published file, or else the staged one the catalog names.
    fn read(&self, version: u64) -> Result<Option<Bytes>, KrishivError> {
        if let Some(bytes) = self.logged(version)? {
            return Ok(Some(bytes));
        }
        let commits = self.unpublished()?;
        if let Some(commit) = commits.iter().find(|c| c.version == version) {
            let url = self.staged_url(version, &commit.file_name)?;
            if let Some(bytes) = read_url(self.engine, &url, self.table)? {
                return Ok(Some(bytes));
            }
        }
        // Published since the first look.
        self.logged(version)
    }
}

/// `inCommitTimestamp` of the first action of `bytes`.
fn in_commit_timestamp(bytes: &[u8]) -> Option<i64> {
    let first = bytes.split(|b| *b == b'\n').next()?;
    let action: Map<String, Value> = serde_json::from_slice(first).ok()?;
    action.get("commitInfo")?.get("inCommitTimestamp")?.as_i64()
}

fn malformed(version: u64, why: &str) -> KrishivError {
    InternalError {
        message: format!("version {version} of a catalog-managed table: {why}"),
    }
    .into()
}
