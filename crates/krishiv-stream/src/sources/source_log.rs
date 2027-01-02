// SPDX-License-Identifier: Apache-2.0
//! The file source's durable log: `sources/<id>/<n>` under the checkpoint root, one versioned file
//! per batch, `n` dense from 0.
//!
//! An entry is written with create-if-absent before any task reads its files, and is never
//! rewritten, compacted or deleted. An entry a crash left behind is adopted by the next start: it
//! says which input was found, not what was done with it. Names that are not a plain number are
//! left alone (they are for files kept beside the entries).

use futures::{StreamExt, TryStreamExt, stream};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_types::stream::SourceId;
use serde::{Deserialize, Serialize};

use super::file::FileEntry;
use crate::checkpoint_file::{self, CheckpointFileError, WriterId};
use crate::checkpoint_root::CheckpointRoot;

/// The format version of a source log entry.
pub const SOURCE_LOG_FORMAT_VERSION: u16 = 1;
/// The oldest source log entry format this build reads.
pub const SOURCE_LOG_MIN_FORMAT_VERSION: u16 = 1;

const KIND: &str = "source_log";
/// How many entries a start reads at a time.
const READ_AHEAD: usize = 16;

/// A file that was not loaded because it is a copy of one that was.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkippedCopy {
    /// The copy.
    pub file: FileEntry,
    /// The path of the loaded file with the same content.
    pub copy_of: String,
}

/// One entry: the files one cut selected.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceLogEntry {
    /// The files, in the order they were selected.
    pub files: Vec<FileEntry>,
    /// Entry 0 of a `cloudFiles` source only: `includeExistingFiles` at the first start, which
    /// holds for the life of the log. With `false`, entry 0 names the files that were there
    /// already; they are seen but never read.
    pub include_existing_files: Option<bool>,
    /// Whether the content fingerprint was on when the files were selected.
    pub fingerprint: bool,
    /// The files selected with `files` that are copies of loaded ones: seen but never read.
    #[serde(default)]
    pub skipped: Vec<SkippedCopy>,
    /// A hash of the options that decide which files belong to the source.
    pub options_hash: String,
    /// Earlier entries that do not count: not read, and their files not seen.
    pub voids: Vec<u64>,
    /// When the files were selected, in microseconds since the epoch: the arrival time of their rows. Never before
    /// that of an earlier entry. `None` in an entry of an older build.
    #[serde(default)]
    pub arrival_us: Option<i64>,
}

/// The durable log of one source.
#[derive(Debug, Clone)]
pub struct SourceLog {
    root: CheckpointRoot,
    dir: String,
    writer: WriterId,
}

impl SourceLog {
    /// The log of source `id` under `root`, its entries written by `writer`.
    #[must_use]
    pub fn new(root: CheckpointRoot, id: SourceId, writer: WriterId) -> Self {
        Self {
            root,
            dir: format!("sources/{id}"),
            writer,
        }
    }

    /// Entry `n`'s path under the checkpoint root.
    #[must_use]
    pub fn path(&self, n: u64) -> String {
        format!("{}/{n}", self.dir)
    }

    /// Creates entry `n`.
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another writer's entry `n` exists; the store's error.
    pub async fn create(&self, n: u64, entry: &SourceLogEntry) -> Result<()> {
        let bytes = checkpoint_file::encode(KIND, SOURCE_LOG_FORMAT_VERSION, self.writer, entry)?;
        self.root.create(&self.path(n), bytes).await
    }

    /// Every entry, oldest first.
    ///
    /// # Errors
    /// A missing, damaged or inconsistent entry; `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` for
    /// one a newer build wrote; the store's error. None is skipped: its files would be read again.
    pub async fn read_all(&self) -> Result<Vec<SourceLogEntry>> {
        let mut numbers: Vec<u64> = self
            .root
            .list(&self.dir)
            .await?
            .iter()
            .filter_map(|name| name.parse().ok().filter(|n: &u64| n.to_string() == *name))
            .collect();
        numbers.sort_unstable();
        for (expected, found) in (0u64..).zip(&numbers) {
            if expected != *found {
                return Err(self.broken(expected, "is missing, but later entries exist"));
            }
        }
        stream::iter(numbers)
            .map(|n| self.read(n))
            .buffered(READ_AHEAD)
            .try_collect()
            .await
    }

    async fn read(&self, n: u64) -> Result<SourceLogEntry> {
        let bytes = self
            .root
            .get(&self.path(n))
            .await?
            .ok_or_else(|| self.broken(n, "is missing"))?;
        let versions = SOURCE_LOG_MIN_FORMAT_VERSION..=SOURCE_LOG_FORMAT_VERSION;
        let (_, entry): (u16, SourceLogEntry) = checkpoint_file::decode(KIND, versions, &bytes)
            .map_err(|e| match e {
                CheckpointFileError::Version { .. } => e.into(),
                e => self.broken(n, &format!("cannot be read: {e}")),
            })?;
        if entry.voids.iter().any(|v| *v >= n) {
            return Err(self.broken(n, "voids an entry that is not before it"));
        }
        Ok(entry)
    }

    fn broken(&self, n: u64, what: &str) -> KrishivError {
        InternalError {
            message: format!("source log entry `{}` {what}", self.path(n)),
        }
        .into()
    }
}
