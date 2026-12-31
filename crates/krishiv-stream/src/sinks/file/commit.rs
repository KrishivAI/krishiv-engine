// SPDX-License-Identifier: Apache-2.0
//! The commit of one group to a file sink's log.
//!
//! The data files are already written under their final names. A commit creates the next log file, which holds their
//! entries and the commit's mark, with create-if-absent. A writer that loses the id lists again and looks for its mark
//! first, so a group lands at most once.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::Result;

use super::log::{
    CONFIG_FILE, CommitMark, FileLogError, LogConfig, LogEntry, LogListing, MarkWriter, compact,
    newest_mark, parse, serialize,
};
use crate::sink::{StreamCommit, StreamCommitOutcome};

/// One file of the log's directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFile {
    /// Its name in the directory.
    pub name: String,
    /// Its modification time, in milliseconds since 1970.
    pub modified_ms: i64,
}

/// What a create-if-absent did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Create {
    /// This call created the file, also when only reading it back could tell.
    Created,
    /// Another writer's file has the name.
    Exists,
    /// The store has no create-if-absent.
    Unsupported,
}

/// The sink's directory in a store. `name` is a file name in the log's directory.
///
/// A commit is decided by which files are here, so on a local disk an implementation creates a file durably (its
/// bytes and its name are synced before `create` returns), and `list` and `read` answer only with files that are
/// synced: a file a stopped process left can be in place and still be lost with the power.
pub trait FileLogStore: Send + Sync + fmt::Debug {
    /// The files directly in the log's directory; none when there is no such directory.
    fn list(&self) -> BoxFuture<'_, Result<Vec<LogFile>>>;
    /// A log file's bytes; `None` when it is not there.
    fn read<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Option<Bytes>>>;
    /// Creates a log file only if there is none.
    fn create<'a>(&'a self, name: &'a str, bytes: Bytes) -> BoxFuture<'a, Result<Create>>;
    /// Deletes a log file.
    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<()>>;
    /// Whether the data file of a log entry's `path` exists.
    fn data_file_exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<bool>>;
}

/// The sink option `onLostCommitMark`: what to do with a recovered group when the log no longer says whether it landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnLostMark {
    /// Fail the query.
    #[default]
    Fail,
    /// Commit the files that the log does not name.
    Commit,
    /// Drop the group's files; only the mark is committed.
    Skip,
}

/// The settings of a [`FileCommitter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileCommitOptions {
    /// `spark.sql.streaming.fileSink.log.compactInterval`, for a directory that has no [`CONFIG_FILE`] yet.
    pub compact_interval: u32,
    /// `spark.sql.streaming.fileSink.log.deletion`: whether log files that a compaction replaces are deleted.
    pub delete_expired: bool,
    /// `spark.sql.streaming.fileSink.log.cleanupDelay`, in milliseconds.
    pub cleanup_delay_ms: i64,
    /// `spark.sql.streaming.minBatchesToRetain`.
    pub min_batches_to_retain: u64,
    /// The sink option `retention`, in milliseconds.
    pub retention_ms: Option<i64>,
    /// The sink option `onLostCommitMark`.
    pub on_lost_mark: OnLostMark,
}

impl Default for FileCommitOptions {
    fn default() -> Self {
        Self {
            compact_interval: 10,
            delete_expired: true,
            cleanup_delay_ms: 10 * 60 * 1000,
            min_batches_to_retain: 100,
            retention_ms: None,
            on_lost_mark: OnLostMark::Fail,
        }
    }
}

/// Why a group was not committed.
#[derive(Debug, thiserror::Error)]
pub enum FileCommitError {
    /// The log's newest mark of this sink was written by a run that this one does not descend from.
    #[error("commit group {} of this sink was committed by another run", .0.commit)]
    ForeignWriter(Box<CommitMark>),
    /// The mark that says whether a recovered group landed is gone.
    #[error("the log's mark is {stored:?}, but group {expected} was committed")]
    MarkLost {
        /// The group of the mark in the log.
        stored: Option<u64>,
        /// The group it should at least be.
        expected: u64,
    },
    /// A recovered group's data file is gone.
    #[error("the staged file {0:?} is missing")]
    StagedFileMissing(String),
    /// The store has no create-if-absent.
    #[error("the store cannot create a file only if there is none")]
    Unsupported,
    /// Another attempt would see the same log.
    #[error("the file sink log does not advance past id {0}")]
    Stuck(u64),
    /// The log is damaged, or a newer version's.
    #[error(transparent)]
    Log(#[from] FileLogError),
    /// The store failed.
    #[error(transparent)]
    Store(#[from] KrishivError),
}

/// A commit's result.
#[derive(Debug)]
pub struct FileCommitted {
    /// What the commit did.
    pub outcome: StreamCommitOutcome,
    /// Why expired log files were left behind. The commit stands; the next one tries again.
    pub cleanup_error: Option<KrishivError>,
}

impl FileCommitted {
    fn new(outcome: StreamCommitOutcome) -> Self {
        Self {
            outcome,
            cleanup_error: None,
        }
    }
}

/// What one attempt at a commit found.
enum Attempt {
    Done(StreamCommitOutcome),
    /// Created the log file of this id.
    Created(u64),
    /// The log moved on, or the listing lacked this file: list again.
    Raced(Option<FileLogError>),
}

/// Commits groups to the log of one directory.
#[derive(Debug)]
pub struct FileCommitter {
    store: Arc<dyn FileLogStore>,
    /// The sink's path, URI-encoded.
    base: String,
    writer: MarkWriter,
    ancestors: Vec<MarkWriter>,
    options: FileCommitOptions,
    /// The directory's own interval, once read.
    interval: OnceLock<u32>,
}

impl FileCommitter {
    /// A committer for the run `writer`. `base` is the sink's path, URI-encoded. `ancestors` are the earlier runs this
    /// one continues, each at its highest generation. A mark of any other run, or of a later generation, stops the query.
    #[must_use]
    pub fn new(
        store: Arc<dyn FileLogStore>,
        base: String,
        writer: MarkWriter,
        ancestors: Vec<MarkWriter>,
        options: FileCommitOptions,
    ) -> Self {
        Self {
            store,
            base,
            writer,
            ancestors,
            options,
            interval: OnceLock::new(),
        }
    }

    /// Whether `stored` is this run or one it continues, up to the generation named for it. The same rule as the
    /// table sinks' `SinkLineage::admit`.
    fn admits(&self, stored: &MarkWriter) -> bool {
        std::iter::once(&self.writer)
            .chain(&self.ancestors)
            .any(|run| {
                run.cluster_id == stored.cluster_id
                    && run.incarnation == stored.incarnation
                    && stored.generation <= run.generation
            })
    }

    /// Commits `files`, the entries of the group's data files, at the time `now_ms`.
    ///
    /// # Errors
    /// See [`FileCommitError`]. After [`FileCommitError::Store`] the group may have landed; calling again finds out.
    pub async fn commit(
        &self,
        key: &StreamCommit,
        files: &[LogEntry],
        now_ms: i64,
    ) -> Result<FileCommitted, FileCommitError> {
        let interval = self.interval().await?;
        let mut last_id = None;
        let mut missing = None;
        loop {
            let listing = listing_of(&self.store.list().await?, interval)?;
            let id = listing.next_id()?;
            // Every lost race means that someone else's id landed. Otherwise the next attempt cannot do better.
            if last_id.is_some_and(|last| id <= last) {
                return Err(missing.map_or(FileCommitError::Stuck(id), FileCommitError::Log));
            }
            last_id = Some(id);
            match self.attempt(&listing, key, files, now_ms).await? {
                Attempt::Done(outcome) => return Ok(FileCommitted::new(outcome)),
                Attempt::Raced(file) => missing = file,
                Attempt::Created(id) => {
                    let log_files = self.store.list().await?;
                    let listing = listing_of(&log_files, interval)?;
                    if self.landed(&listing, id, key).await? {
                        let mut done = FileCommitted::new(StreamCommitOutcome::Committed);
                        done.cleanup_error =
                            self.clean(&listing, &log_files, id, now_ms).await.err();
                        return Ok(done);
                    }
                    // No reader needs the file: a newer compaction holds the log. Left behind, a late compaction file
                    // misleads readers about the interval.
                    self.store.delete(&listing.file_name(id)).await?;
                    missing = None;
                }
            }
        }
    }

    async fn attempt(
        &self,
        listing: &LogListing,
        key: &StreamCommit,
        group: &[LogEntry],
        now_ms: i64,
    ) -> Result<Attempt, FileCommitError> {
        let mut entries = match self.state(listing).await {
            Err(FileCommitError::Log(e @ FileLogError::MissingFile(_))) => {
                return Ok(Attempt::Raced(Some(e)));
            }
            entries => entries?,
        };
        let mark = newest_mark(&entries, key.query_id, &key.sink_id)?;
        if let Some(mark) = &mark {
            if !self.admits(&mark.writer) {
                return Err(FileCommitError::ForeignWriter(Box::new(mark.clone())));
            }
            if mark.commit >= key.c.0 {
                return Ok(Attempt::Done(StreamCommitOutcome::NoOp));
            }
        }
        let stored = mark.map(|m| m.commit);
        let lost = key.committed_through.filter(|c| stored < Some(c.0));
        // A lost mark is written again even without files: the next recovery needs it.
        if group.is_empty() && lost.is_none() {
            return Ok(Attempt::Done(StreamCommitOutcome::SkippedEmpty));
        }
        let files = self.files_to_commit(&entries, key, group, stored, lost.map(|c| c.0))?;
        if key.recovered {
            for file in &files {
                if !self.store.data_file_exists(&file.path).await? {
                    return Err(FileCommitError::StagedFileMissing(file.path.clone()));
                }
            }
        }
        let own = CommitMark {
            query: key.query_id,
            sink: key.sink_id.clone(),
            commit: key.c.0,
            writer: self.writer.clone(),
        }
        .to_entry(&self.base, now_ms)?;
        let mut new: Vec<LogEntry> = files.into_iter().cloned().collect();
        new.push(own);
        let id = listing.next_id()?;
        if listing.is_compaction(id) {
            entries.extend(new);
            new = compact(entries, now_ms, self.options.retention_ms)?;
        }
        let bytes = Bytes::from(serialize(&new)?);
        match self.store.create(&listing.file_name(id), bytes).await? {
            Create::Created => Ok(Attempt::Created(id)),
            Create::Exists => Ok(Attempt::Raced(None)),
            Create::Unsupported => Err(FileCommitError::Unsupported),
        }
    }

    /// The files of the group that the commit adds.
    fn files_to_commit<'a>(
        &self,
        log: &[LogEntry],
        key: &StreamCommit,
        group: &'a [LogEntry],
        stored: Option<u64>,
        lost: Option<u64>,
    ) -> Result<Vec<&'a LogEntry>, FileCommitError> {
        if !key.recovered {
            return Ok(group.iter().collect());
        }
        if let Some(expected) = lost.filter(|_| key.recovered_set_has_files) {
            match self.options.on_lost_mark {
                OnLostMark::Fail => return Err(FileCommitError::MarkLost { stored, expected }),
                OnLostMark::Skip => return Ok(Vec::new()),
                OnLostMark::Commit => {}
            }
        }
        // Once the first recovered group has written the mark again, a later one no longer sees that it was lost. So
        // every recovered group leaves out what the log already names.
        let named: HashSet<&str> = log.iter().map(|e| e.path.as_str()).collect();
        Ok(group
            .iter()
            .filter(|f| !named.contains(f.path.as_str()))
            .collect())
    }

    /// The directory's compact interval. The first commit to a directory records it in [`CONFIG_FILE`], so that all
    /// writers name the same ids compaction files.
    async fn interval(&self) -> Result<u32, FileCommitError> {
        if let Some(interval) = self.interval.get() {
            return Ok(*interval);
        }
        let mut stored = self.store.read(CONFIG_FILE).await?;
        if stored.is_none() {
            // A log without the file, such as Spark's, already has an interval: the one its compaction files imply.
            let files = self.store.list().await?;
            let names = files.iter().map(|f| f.name.as_str());
            let existing = LogListing::new(names, self.options.compact_interval)?.interval();
            let own = LogConfig {
                compact_interval: u32::try_from(existing).unwrap_or(u32::MAX),
            };
            let bytes = Bytes::from(own.serialize()?);
            stored = match self.store.create(CONFIG_FILE, bytes.clone()).await? {
                Create::Created => Some(bytes),
                Create::Exists => self.store.read(CONFIG_FILE).await?,
                Create::Unsupported => return Err(FileCommitError::Unsupported),
            };
        }
        let bytes = stored.ok_or_else(|| FileLogError::MissingFile(CONFIG_FILE.to_owned()))?;
        let interval = LogConfig::parse(&bytes)?.compact_interval;
        Ok(*self.interval.get_or_init(|| interval))
    }

    /// The entries of the whole log.
    async fn state(&self, listing: &LogListing) -> Result<Vec<LogEntry>, FileCommitError> {
        let mut entries = Vec::new();
        for name in listing.state_files()? {
            match self.store.read(&name).await? {
                Some(bytes) => entries.extend(parse(&bytes)?),
                None => return Err(FileLogError::MissingFile(name).into()),
            }
        }
        Ok(entries)
    }

    /// Whether the created file `id` is part of the log. It is not when this writer slept while others passed `id`,
    /// compacted and deleted their file of that id: then the newest compaction file lacks this commit's mark.
    async fn landed(
        &self,
        listing: &LogListing,
        id: u64,
        key: &StreamCommit,
    ) -> Result<bool, FileCommitError> {
        let own = listing.file_name(id);
        let Some(newest) = listing.compactions_from(id).pop().filter(|n| *n != own) else {
            return Ok(true);
        };
        let Some(bytes) = self.store.read(&newest).await? else {
            return Ok(false);
        };
        let mark = newest_mark(&parse(&bytes)?, key.query_id, &key.sink_id)?;
        Ok(mark.is_some_and(|m| m.commit == key.c.0 && m.writer == self.writer))
    }

    /// Deletes the log files that no reader needs after the commit of `id`.
    async fn clean(
        &self,
        listing: &LogListing,
        files: &[LogFile],
        id: u64,
        now_ms: i64,
    ) -> Result<()> {
        if !self.options.delete_expired {
            return Ok(());
        }
        let newest = now_ms.saturating_sub(self.options.cleanup_delay_ms);
        let old: HashSet<&str> = files
            .iter()
            .filter(|f| f.modified_ms <= newest)
            .map(|f| f.name.as_str())
            .collect();
        for name in listing.expired(id, self.options.min_batches_to_retain) {
            if old.contains(name.as_str()) {
                self.store.delete(&name).await?;
            }
        }
        Ok(())
    }
}

fn listing_of(files: &[LogFile], interval: u32) -> Result<LogListing, FileLogError> {
    LogListing::with_interval(files.iter().map(|f| f.name.as_str()), interval)
}

#[cfg(test)]
mod tests;
