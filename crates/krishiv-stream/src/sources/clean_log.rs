// SPDX-License-Identifier: Apache-2.0
//! What `cleanSource` with a retention must remember across restarts, kept beside the entries of
//! a source's log (`sources/<id>/<n>`), because an entry never changes:
//!
//! - `<n>.committed`: when batch `n` was committed. The retention counts from it.
//! - `<n>.cleaned`: the entries up to and including `n` are done with.
//!
//! Each file is created once and never rewritten. Batches commit in order, so an entry without a
//! commit time (it was committed while `cleanSource` was off, or a crash came before the write)
//! takes the time of the next later entry that has one: never earlier than its own, so no file
//! goes too soon. Without a later one the entry waits.

use std::collections::BTreeMap;

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_types::stream::SourceId;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, WriterId};
use crate::checkpoint_root::CheckpointRoot;

/// The format version of both files.
pub const CLEAN_LOG_FORMAT_VERSION: u16 = 1;
/// The oldest format this build reads.
pub const CLEAN_LOG_MIN_FORMAT_VERSION: u16 = 1;

const COMMITTED: &str = "source_commit_time";
const CLEANED: &str = "source_cleaned";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommitTime {
    /// Milliseconds since the Unix epoch.
    committed_ms: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CleanedThrough {}

/// The commit times and the cleaning progress of one source's log.
#[derive(Debug)]
pub struct CleanLog {
    root: CheckpointRoot,
    dir: String,
    writer: WriterId,
    /// The first entry that is not cleaned yet.
    next: u64,
    /// The entries from `next` on with a commit time; `None` until it is read.
    times: BTreeMap<u64, Option<i64>>,
}

impl CleanLog {
    /// Reads the progress of source `id` under `root`; new files are written by `writer`.
    ///
    /// # Errors
    /// The newest cleaned record cannot be read; the store's error.
    pub async fn open(root: CheckpointRoot, id: SourceId, writer: WriterId) -> Result<Self> {
        let dir = format!("sources/{id}");
        let names = root.list(&dir).await?;
        let numbers = |suffix: &str| -> Vec<u64> {
            names
                .iter()
                .filter_map(|name| name.strip_suffix(suffix))
                .filter_map(|n| n.parse().ok().filter(|v: &u64| v.to_string() == n))
                .collect()
        };
        let next = match numbers(".cleaned").into_iter().max() {
            Some(n) => {
                let path = format!("{dir}/{n}.cleaned");
                let _: CleanedThrough =
                    read_record(&root, &path, CLEANED, "source cleaned record").await?;
                n.saturating_add(1)
            }
            None => 0,
        };
        let times = numbers(".committed")
            .into_iter()
            .filter(|n| *n >= next)
            .map(|n| (n, None))
            .collect();
        Ok(Self {
            root,
            dir,
            writer,
            next,
            times,
        })
    }

    /// Records that entry `n` was committed at `now_ms`. A repeated call, also after a restart,
    /// keeps the first time.
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another writer recorded it since [`Self::open`]; the
    /// store's error.
    pub async fn committed(&mut self, n: u64, now_ms: i64) -> Result<()> {
        if n < self.next || self.times.contains_key(&n) {
            return Ok(());
        }
        let body = CommitTime {
            committed_ms: now_ms,
        };
        let bytes =
            checkpoint_file::encode(COMMITTED, CLEAN_LOG_FORMAT_VERSION, self.writer, &body)?;
        self.root.create(&self.path(n, "committed"), bytes).await?;
        self.times.insert(n, Some(now_ms));
        Ok(())
    }

    /// The entries whose files may be cleaned at `now_ms`: those not cleaned yet, oldest first,
    /// that were committed at least `retention_ms` ago. None is above `newest`, the entry committed
    /// last: after a start from an earlier checkpoint the entries above it keep the times of the
    /// run before, and are yet to be read again.
    ///
    /// # Errors
    /// A commit time that is missing or cannot be read; the store's error.
    pub async fn due(
        &mut self,
        newest: u64,
        now_ms: i64,
        retention_ms: i64,
    ) -> Result<std::ops::Range<u64>> {
        let mut end = self.next;
        // One entry at a time: most calls stop at the first one, however many wait.
        let mut from = self.next;
        while let Some((&n, &known)) = self.times.range(from..).next() {
            if n > newest {
                break;
            }
            let committed = match known {
                Some(ms) => ms,
                None => {
                    let ms = self.read_time(n).await?;
                    self.times.insert(n, Some(ms));
                    ms
                }
            };
            if now_ms.saturating_sub(committed) < retention_ms {
                break;
            }
            end = n.saturating_add(1);
            let Some(after) = n.checked_add(1) else { break };
            from = after;
        }
        Ok(self.next..end)
    }

    /// Records that every entry up to and including `n` is done with, so that no later start
    /// cleans it again.
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another writer recorded it; the store's error.
    pub async fn cleaned_through(&mut self, n: u64) -> Result<()> {
        if n < self.next {
            return Ok(());
        }
        let bytes = checkpoint_file::encode(
            CLEANED,
            CLEAN_LOG_FORMAT_VERSION,
            self.writer,
            &CleanedThrough {},
        )?;
        self.root.create(&self.path(n, "cleaned"), bytes).await?;
        self.next = n.saturating_add(1);
        self.times = self.times.split_off(&self.next);
        Ok(())
    }

    fn path(&self, n: u64, suffix: &str) -> String {
        format!("{}/{n}.{suffix}", self.dir)
    }

    async fn read_time(&self, n: u64) -> Result<i64> {
        let path = self.path(n, "committed");
        let time: CommitTime =
            read_record(&self.root, &path, COMMITTED, "source commit time").await?;
        Ok(time.committed_ms)
    }
}

/// Reads and decodes the record at `path`; `what` names it in the error.
async fn read_record<T: DeserializeOwned>(
    root: &CheckpointRoot,
    path: &str,
    kind: &'static str,
    what: &str,
) -> Result<T> {
    let broken = |why: String| -> KrishivError {
        InternalError {
            message: format!("{what} `{path}` {why}"),
        }
        .into()
    };
    let bytes = root
        .get(path)
        .await?
        .ok_or_else(|| broken("is missing".to_owned()))?;
    let versions = CLEAN_LOG_MIN_FORMAT_VERSION..=CLEAN_LOG_FORMAT_VERSION;
    let (_, record): (u16, T) =
        checkpoint_file::decode(kind, versions, &bytes).map_err(|e| match e {
            CheckpointFileError::Version { .. } => e.into(),
            e => broken(format!("cannot be read: {e}")),
        })?;
    Ok(record)
}

#[cfg(test)]
mod tests;
