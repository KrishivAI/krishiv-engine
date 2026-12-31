// SPDX-License-Identifier: Apache-2.0
//! The format of Spark's file sink log, `<path>/_spark_metadata`, and Krishiv's commit mark in it. No I/O.
//!
//! Spark keeps one file for each batch, `<id>`, and every `interval` ids one `<id>.compact` that holds all entries
//! before it (Spark 4.2.0 `CompactibleFileStreamLog`, `FileStreamSinkLog`). A file is `v1`, then one JSON object a line.
//! The interval is not stored: readers derive it from the file names, so [`LogListing`] follows Spark's rule exactly.
//!
//! A commit's mark is an entry with `isDir: true`, which no Spark reader returns and Spark's compaction copies.

use std::collections::{BTreeSet, HashMap};
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;

use krishiv_common::error::{
    InternalError, InvalidLogVersionMaxSupportedVersion, KrishivError, MalformedLogFile,
};
use krishiv_io::spark_sink_log::{MAX_SEARCHED_BATCHES, smallest_divisor_from};
use krishiv_types::stream::{QueryId, SinkId};
use serde::{Deserialize, Serialize};

/// The log's directory under the sink's path.
pub const LOG_DIR: &str = "_spark_metadata";
/// The suffix of a compaction file.
pub const COMPACT_SUFFIX: &str = ".compact";
/// The log version this build writes, and the newest it reads.
pub const LOG_VERSION: i32 = 1;
/// Krishiv's own file in [`LOG_DIR`], which Spark's readers skip: see [`LogConfig`].
pub const CONFIG_FILE: &str = "krishiv.json";
/// The version of [`CONFIG_FILE`] this build writes, and the newest it reads.
pub const CONFIG_VERSION: i32 = 1;
/// The version of the commit mark this build writes, and the newest it reads.
pub const MARK_VERSION: i32 = 1;

const MARK_DIR: &str = "krishiv-mark";
/// Stands for "no cluster id" in a mark.
const NO_CLUSTER: &str = "-";

/// A log file or listing this build cannot use.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FileLogError {
    /// The file is empty.
    #[error("Incomplete log file")]
    Incomplete,
    /// The first line, or a mark's version, is not `v<positive number>`.
    #[error("no log version in {0:?}")]
    BadVersion(String),
    /// A newer writer's file or mark.
    #[error("version v{found} is newer than v{max}")]
    NewerVersion {
        /// The version found.
        found: i32,
        /// The newest one this build reads.
        max: i32,
    },
    /// A line that is not an entry.
    #[error("line {line} is not a file sink log entry: {reason}")]
    BadEntry {
        /// The line's number, from 1.
        line: usize,
        /// The parser's message.
        reason: String,
    },
    /// A mark that does not read as one, or a cluster id that cannot be in a mark.
    #[error("not a commit mark: {0:?}")]
    BadMark(String),
    /// [`CONFIG_FILE`] does not read as one.
    #[error("{CONFIG_FILE} of the file sink log is damaged: {0}")]
    BadConfig(String),
    /// The ids the newest state needs are not all there.
    #[error("the file sink log has no file {0:?}")]
    MissingFile(String),
    /// The compaction interval is not positive.
    #[error("the compact interval must be positive")]
    ZeroInterval,
    /// The only compaction file has an id too large to derive the interval from.
    #[error(
        "the file sink log's only compaction id {0} is too large to derive the compact interval from"
    )]
    IdTooLarge(u64),
    /// The newest file has the largest id a log file can have.
    #[error("the file sink log has no id left after {0}")]
    NoIdLeft(u64),
}

impl From<FileLogError> for KrishivError {
    fn from(e: FileLogError) -> Self {
        match e {
            FileLogError::BadVersion(text) => MalformedLogFile { text }.into(),
            FileLogError::NewerVersion { found, max } => InvalidLogVersionMaxSupportedVersion {
                max_supported_version: max.to_string(),
                version: found.to_string(),
            }
            .into(),
            e => InternalError {
                message: e.to_string(),
            }
            .into(),
        }
    }
}

/// One line of the log: Spark's `SinkFileStatus`. The field order is the order Spark writes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogEntry {
    /// The file's path, already URI-encoded.
    pub path: String,
    /// The file's size in bytes.
    pub size: i64,
    /// Whether it is a directory. Readers skip those entries.
    pub is_dir: bool,
    /// When the file was modified, in milliseconds since 1970.
    pub modification_time: i64,
    /// The file system's replication count.
    pub block_replication: i32,
    /// The file system's block size.
    pub block_size: i64,
    /// Always `add`.
    pub action: String,
}

impl LogEntry {
    /// The entry of a data file. `path` is URI-encoded.
    #[must_use]
    pub fn add(path: String, size: i64, modification_time: i64) -> Self {
        Self {
            path,
            size,
            is_dir: false,
            modification_time,
            block_replication: 1,
            block_size: 0,
            action: "add".to_owned(),
        }
    }

    /// Whether `retention_ms` keeps the entry at `now_ms`; `None` keeps everything.
    #[must_use]
    pub fn is_retained(&self, now_ms: i64, retention_ms: Option<i64>) -> bool {
        retention_ms.is_none_or(|r| now_ms.saturating_sub(self.modification_time) <= r)
    }
}

/// The bytes of a log file.
///
/// # Errors
/// Only when an entry cannot be written as JSON.
pub fn serialize(entries: &[LogEntry]) -> Result<Vec<u8>, KrishivError> {
    let mut out = format!("v{LOG_VERSION}").into_bytes();
    for entry in entries {
        out.push(b'\n');
        serde_json::to_writer(&mut out, entry).map_err(|e| InternalError {
            message: e.to_string(),
        })?;
    }
    Ok(out)
}

/// The entries of a log file, marks included.
///
/// # Errors
/// An empty file, a version that is missing or too new, or a line that is not an entry.
pub fn parse(bytes: &[u8]) -> Result<Vec<LogEntry>, FileLogError> {
    let text = std::str::from_utf8(bytes).map_err(|e| FileLogError::BadEntry {
        line: bytes
            .iter()
            .take(e.valid_up_to())
            .filter(|b| **b == b'\n')
            .count()
            + 1,
        reason: e.to_string(),
    })?;
    let mut lines = text.lines();
    check_version(lines.next().ok_or(FileLogError::Incomplete)?, LOG_VERSION)?;
    lines
        .enumerate()
        .map(|(i, line)| {
            serde_json::from_str(line).map_err(|e| FileLogError::BadEntry {
                line: i + 2,
                reason: e.to_string(),
            })
        })
        .collect()
}

/// Spark's `MetadataVersionUtil.validateVersion`.
fn check_version(text: &str, max: i32) -> Result<(), FileLogError> {
    let found = text
        .strip_prefix('v')
        .and_then(|v| v.parse::<i32>().ok())
        .filter(|v| *v > 0)
        .ok_or_else(|| FileLogError::BadVersion(text.to_owned()))?;
    if found > max {
        return Err(FileLogError::NewerVersion { found, max });
    }
    Ok(())
}

/// The settings all Krishiv writers of one directory share, so that they agree on which ids are compactions. Created
/// before the first commit and never changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogConfig {
    /// The interval [`LogListing::new`] takes as its default.
    pub compact_interval: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfigWire {
    version: i32,
    compact_interval: u32,
}

#[derive(Deserialize)]
struct ConfigVersion {
    version: i32,
}

impl LogConfig {
    /// The bytes of [`CONFIG_FILE`].
    ///
    /// # Errors
    /// An interval of zero.
    pub fn serialize(self) -> Result<Vec<u8>, KrishivError> {
        if self.compact_interval == 0 {
            return Err(FileLogError::ZeroInterval.into());
        }
        let wire = ConfigWire {
            version: CONFIG_VERSION,
            compact_interval: self.compact_interval,
        };
        serde_json::to_vec(&wire).map_err(|e| {
            InternalError {
                message: e.to_string(),
            }
            .into()
        })
    }

    /// Reads [`CONFIG_FILE`].
    ///
    /// # Errors
    /// Damage, a newer version (whatever its other fields are), or an interval of zero.
    pub fn parse(bytes: &[u8]) -> Result<Self, FileLogError> {
        let bad = |e: serde_json::Error| FileLogError::BadConfig(e.to_string());
        let ConfigVersion { version } = serde_json::from_slice(bytes).map_err(bad)?;
        if version > CONFIG_VERSION {
            return Err(FileLogError::NewerVersion {
                found: version,
                max: CONFIG_VERSION,
            });
        }
        if version < 1 {
            return Err(FileLogError::BadConfig(format!("version {version}")));
        }
        let wire: ConfigWire = serde_json::from_slice(bytes).map_err(bad)?;
        if wire.compact_interval == 0 {
            return Err(FileLogError::ZeroInterval);
        }
        Ok(Self {
            compact_interval: wire.compact_interval,
        })
    }
}

/// Who committed: the run of the query that wrote a mark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkWriter {
    /// The cluster's id; `None` without a coordinator log.
    pub cluster_id: Option<Arc<str>>,
    /// The cluster's incarnation.
    pub incarnation: u64,
    /// The checkpoint generation.
    pub generation: u32,
}

/// The proof, in the same file as the data files' entries, that a sink committed a commit group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitMark {
    /// The query.
    pub query: QueryId,
    /// The query's sink.
    pub sink: SinkId,
    /// The commit group.
    pub commit: u64,
    /// The run that committed it.
    pub writer: MarkWriter,
}

impl CommitMark {
    /// The mark as a log entry. `base` is the sink's path, URI-encoded.
    ///
    /// # Errors
    /// A cluster id that is `-`, empty, or holds a character outside `[A-Za-z0-9_-]`: it would not read back.
    pub fn to_entry(&self, base: &str, now_ms: i64) -> Result<LogEntry, FileLogError> {
        let cluster = match self.writer.cluster_id.as_deref() {
            None => NO_CLUSTER,
            Some(id) if is_cluster_id(id) => id,
            Some(id) => return Err(FileLogError::BadMark(id.to_owned())),
        };
        let path = format!(
            "{}/{LOG_DIR}/{MARK_DIR}/v{MARK_VERSION}/{}/{}/{}/{cluster}/{}/{}",
            base.trim_end_matches('/'),
            self.query,
            self.sink,
            self.commit,
            self.writer.incarnation,
            self.writer.generation,
        );
        Ok(LogEntry {
            is_dir: true,
            ..LogEntry::add(path, 0, now_ms)
        })
    }

    /// The mark an entry holds; `None` for every other entry.
    ///
    /// # Errors
    /// A mark of a newer version, or a damaged one. Neither may be skipped: the batch would be written twice.
    pub fn from_entry(entry: &LogEntry) -> Result<Option<Self>, FileLogError> {
        if !entry.is_dir {
            return Ok(None);
        }
        let dir = format!("/{LOG_DIR}/{MARK_DIR}/");
        let Some((_, tail)) = entry.path.rsplit_once(dir.as_str()) else {
            return Ok(None);
        };
        let (version, fields) = tail.split_once('/').unwrap_or((tail, ""));
        check_version(version, MARK_VERSION)?;
        Self::parse_fields(fields)
            .map(Some)
            .ok_or_else(|| FileLogError::BadMark(entry.path.clone()))
    }

    fn parse_fields(fields: &str) -> Option<Self> {
        let mut parts = fields.split('/');
        let mark = Self {
            query: parse_query_id(parts.next()?)?,
            sink: SinkId::parse(parts.next()?)?,
            commit: parts.next()?.parse().ok()?,
            writer: MarkWriter {
                cluster_id: match parts.next()? {
                    NO_CLUSTER => None,
                    id if is_cluster_id(id) => Some(Arc::from(id)),
                    _ => return None,
                },
                incarnation: parts.next()?.parse().ok()?,
                generation: parts.next()?.parse().ok()?,
            },
        };
        parts.next().is_none().then_some(mark)
    }
}

fn is_cluster_id(id: &str) -> bool {
    !id.is_empty()
        && id != NO_CLUSTER
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Reads only the form [`QueryId`] prints.
fn parse_query_id(text: &str) -> Option<QueryId> {
    let id = QueryId(uuid::Uuid::try_parse(text).ok()?.as_u128());
    (id.to_string() == text).then_some(id)
}

/// The newest mark of one sink of one query: the one with the highest commit group.
///
/// # Errors
/// As [`CommitMark::from_entry`], for any sink's mark.
pub fn newest_mark(
    entries: &[LogEntry],
    query: QueryId,
    sink: &SinkId,
) -> Result<Option<CommitMark>, FileLogError> {
    let mut newest: Option<CommitMark> = None;
    for entry in entries {
        if let Some(mark) = CommitMark::from_entry(entry)?
            && mark.query == query
            && mark.sink == *sink
            && newest.as_ref().is_none_or(|m| mark.commit >= m.commit)
        {
            newest = Some(mark);
        }
    }
    Ok(newest)
}

/// The entries of a compaction file, from those of the files it replaces and of the new batch, in log order.
///
/// Files past `retention_ms` are dropped, as Spark does. Of the marks only the newest of each (query, sink) stays, and
/// it stays whatever its age: without it a restarted query would commit its last batch again.
///
/// # Errors
/// As [`CommitMark::from_entry`].
pub fn compact(
    entries: Vec<LogEntry>,
    now_ms: i64,
    retention_ms: Option<i64>,
) -> Result<Vec<LogEntry>, FileLogError> {
    let mut newest: HashMap<(QueryId, SinkId), (u64, usize)> = HashMap::new();
    let mut marks = BTreeSet::new();
    for (i, entry) in entries.iter().enumerate() {
        if let Some(mark) = CommitMark::from_entry(entry)? {
            marks.insert(i);
            let slot = newest
                .entry((mark.query, mark.sink))
                .or_insert((mark.commit, i));
            if mark.commit >= slot.0 {
                *slot = (mark.commit, i);
            }
        }
    }
    let kept: BTreeSet<usize> = newest.into_values().map(|(_, i)| i).collect();
    Ok(entries
        .into_iter()
        .enumerate()
        .filter(|(i, entry)| {
            if marks.contains(i) {
                kept.contains(i)
            } else {
                entry.is_retained(now_ms, retention_ms)
            }
        })
        .map(|(_, entry)| entry)
        .collect())
}

/// The id in a log file's name, and whether it is a compaction file. `None` for any other file's name.
#[must_use]
pub fn parse_file_name(name: &str) -> Option<(u64, bool)> {
    let (id, compact) = match name.strip_suffix(COMPACT_SUFFIX) {
        Some(id) => (id, true),
        None => (name, false),
    };
    // Spark's ids are signed 64-bit numbers.
    let id = id.parse::<i64>().ok()?;
    Some((u64::try_from(id).ok()?, compact))
}

/// The log files in a listing of `_spark_metadata`, and the compaction interval they imply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogListing {
    plain: BTreeSet<u64>,
    compact: BTreeSet<u64>,
    interval: u64,
}

impl LogListing {
    /// Reads the file names of a listing. `default_interval` is the directory's configured interval.
    ///
    /// # Errors
    /// `default_interval` is 0, or the only compaction id is too large to derive the interval from.
    pub fn new<'a>(
        names: impl IntoIterator<Item = &'a str>,
        default_interval: u32,
    ) -> Result<Self, FileLogError> {
        let mut listing = Self::with_interval(names, default_interval)?;
        let mut newest = listing.compact.iter().rev();
        listing.interval = match (newest.next(), newest.next()) {
            (Some(last), Some(previous)) => last - previous,
            (Some(only), None) => derive_interval(listing.interval, *only)?,
            (None, _) => listing.interval,
        };
        Ok(listing)
    }

    /// Reads the file names of a listing of a directory whose interval is known. A writer uses this: a compaction file
    /// that a sleeping writer creates after others compacted and deleted that id would change the interval that
    /// [`Self::new`] derives, and no later commit would find the log's state.
    ///
    /// # Errors
    /// `interval` is 0.
    pub fn with_interval<'a>(
        names: impl IntoIterator<Item = &'a str>,
        interval: u32,
    ) -> Result<Self, FileLogError> {
        if interval == 0 {
            return Err(FileLogError::ZeroInterval);
        }
        let (mut plain, mut compact) = (BTreeSet::new(), BTreeSet::new());
        for (id, is_compact) in names.into_iter().filter_map(parse_file_name) {
            let ids = if is_compact { &mut compact } else { &mut plain };
            ids.insert(id);
        }
        Ok(Self {
            plain,
            compact,
            interval: u64::from(interval),
        })
    }

    /// The compaction interval, by Spark's rule.
    #[must_use]
    pub fn interval(&self) -> u64 {
        self.interval
    }

    /// The newest id in the log.
    #[must_use]
    pub fn newest(&self) -> Option<u64> {
        self.plain.last().max(self.compact.last()).copied()
    }

    /// The id of the next commit.
    ///
    /// # Errors
    /// [`FileLogError::NoIdLeft`] when the newest file has the largest id Spark reads, a
    /// signed 64-bit number.
    pub fn next_id(&self) -> Result<u64, FileLogError> {
        match self.newest() {
            None => Ok(0),
            Some(newest) if newest >= i64::MAX.unsigned_abs() => {
                Err(FileLogError::NoIdLeft(newest))
            }
            Some(newest) => Ok(newest + 1),
        }
    }

    /// Whether `id` is written as a compaction file.
    #[must_use]
    pub fn is_compaction(&self, id: u64) -> bool {
        (id + 1).is_multiple_of(self.interval)
    }

    /// The name of the file of `id`.
    #[must_use]
    pub fn file_name(&self, id: u64) -> String {
        if self.is_compaction(id) {
            format!("{id}{COMPACT_SUFFIX}")
        } else {
            id.to_string()
        }
    }

    /// The files that hold the log's whole state, oldest first; empty for an empty log.
    ///
    /// # Errors
    /// One of them is not in the listing: a reader raced a cleanup (list again), or the log is damaged.
    pub fn state_files(&self) -> Result<Vec<String>, FileLogError> {
        match self.newest() {
            Some(newest) => self.names(state_ids(newest, self.interval)),
            None => Ok(Vec::new()),
        }
    }

    /// The files that go into the compaction file `id`, oldest first.
    ///
    /// # Errors
    /// One of them is not in the listing.
    pub fn compaction_inputs(&self, id: u64) -> Result<Vec<String>, FileLogError> {
        self.names(compaction_ids(id, self.interval))
    }

    fn names(&self, ids: impl Iterator<Item = u64>) -> Result<Vec<String>, FileLogError> {
        ids.map(|id| {
            let files = if self.is_compaction(id) {
                &self.compact
            } else {
                &self.plain
            };
            let name = self.file_name(id);
            if files.contains(&id) {
                Ok(name)
            } else {
                Err(FileLogError::MissingFile(name))
            }
        })
        .collect()
    }

    /// The compaction files with an id of `id` or more, oldest first. A commit that created `id` has landed only when
    /// each of them holds its mark: a writer that slept can create an id that others already compacted and deleted.
    #[must_use]
    pub fn compactions_from(&self, id: u64) -> Vec<String> {
        self.compact
            .range(id..)
            .map(|id| format!("{id}{COMPACT_SUFFIX}"))
            .collect()
    }

    /// The files Spark's cleanup deletes after the commit of `current`, when they are also older than its cleanup
    /// delay. Everything from the last compaction before the newest `min_batches` batches stays.
    #[must_use]
    pub fn expired(&self, current: u64, min_batches: u64) -> Vec<String> {
        let Some(oldest_kept) = (current + 1).checked_sub(min_batches) else {
            return Vec::new();
        };
        if self.interval > oldest_kept {
            return Vec::new();
        }
        let compaction = oldest_kept - oldest_kept % self.interval - 1;
        let plain = self.plain.range(..compaction).map(u64::to_string);
        let compact = self.compact.range(..compaction);
        plain
            .chain(compact.map(|id| format!("{id}{COMPACT_SUFFIX}")))
            .collect()
    }
}

/// Spark's `deriveCompactInterval`: the smallest divisor of `only + 1` that is at least `default` and at most half of
/// it, else `only + 1`. The search is bounded ([`MAX_SEARCHED_BATCHES`]): an id from a damaged directory must not
/// stall a commit, and a guessed interval would write the log wrong, so a larger one is refused.
fn derive_interval(default: u64, only: u64) -> Result<u64, FileLogError> {
    let n = only.saturating_add(1);
    if default >= n / 2 {
        return Ok(n);
    }
    if n > MAX_SEARCHED_BATCHES {
        return Err(FileLogError::IdTooLarge(only));
    }
    Ok(smallest_divisor_from(n, default).unwrap_or(n))
}

/// Spark's `getAllValidBatches`.
fn state_ids(id: u64, interval: u64) -> RangeInclusive<u64> {
    ((id + 1) / interval * interval).saturating_sub(1)..=id
}

/// Spark's `getValidBatchesBeforeCompactionBatch`.
fn compaction_ids(id: u64, interval: u64) -> Range<u64> {
    id.saturating_sub(interval)..id
}

#[cfg(test)]
mod tests;
