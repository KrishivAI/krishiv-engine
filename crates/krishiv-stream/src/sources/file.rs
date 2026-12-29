// SPDX-License-Identifier: Apache-2.0
//! Spark's file directory source: every epoch reads the files that appeared since the previous one.
//!
//! One logical split. Its offset is Spark's `logOffset`, the id of the newest batch of the source
//! log (`-1` before the first), so the progress JSON matches Spark's `{"logOffset":N}`. A batch is
//! the files one cut selected; once appended it is never rewritten, and a cut that finds batches
//! above its start adopts them instead of selecting again (a crash between the log entry and the
//! epoch record). Each file is one read unit.
//!
//! The file system and the file decoder are the caller's ([`FileStore`], [`FileDecoder`]); the
//! source owns selection (hidden names, `maxFileAge`, identity, `latestFirst`, the read limits),
//! the log and `cleanSource`. With [`FileSource::with_log`] every batch is written to the
//! [`SourceLog`] under the checkpoint before the cut returns, and [`FileSource::open`] reads the
//! log back at a start; without it the log is in memory only.
//!
//! `cloudFiles.cleanSource` ([`CleanSource::Policy`]) needs the durable log: its [`Cleaner`] runs
//! from the `committed` hook, by the time each entry was committed.
//! A directory written by Spark's streaming file sink is read through its `_spark_metadata` log
//! ([`FileSource::with_sink_log_conf`]); a `cloudFiles` source never uses that log.
//!
//! Limits: the store reads a whole file into memory, and the set of seen files is never pruned.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::checksum::crc32c;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivStreamSourceOptionsChanged,
};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use serde::{Deserialize, Serialize};

use super::clean_log::CleanLog;
use super::clean_policy::{CleanPolicy, split_location};
use super::cleaner::Cleaner;
use super::path_glob::PathGlob;
use super::source_log::{SourceLog, SourceLogEntry};
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

mod sink_log;

use sink_log::SinkLog;

const FORMAT: &str = "file";
const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;
/// Spark's default `maxFileAge`: seven days.
const DEFAULT_MAX_FILE_AGE_MS: i64 = 7 * 24 * 3600 * 1000;

/// One file of the input directory. Part of the source log's format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileEntry {
    /// The path (or key) as the store names it.
    pub path: String,
    /// Its size in bytes.
    pub size: u64,
    /// Its modification time, milliseconds since the epoch.
    pub modified_ms: i64,
}

/// The file system under the source.
pub trait FileStore: Send + Sync + std::fmt::Debug {
    /// Every file under the input path, at any depth.
    fn list(&self) -> BoxFuture<'_, Result<Vec<FileEntry>>>;
    /// Whether `path` is an existing directory, empty or not.
    fn is_dir<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<bool>>;
    /// A file's bytes.
    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Vec<u8>>>;
    /// The file at `path` as it is now, or `None` when there is none. `path` may lie outside the
    /// input path: a move looks at its target.
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<FileEntry>>>;
    /// Removes a file (`cleanSource = delete`).
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>>;
    /// Moves a file to `to` (`cleanSource = archive`).
    fn rename<'a>(&'a self, path: &'a str, to: &'a str) -> BoxFuture<'a, Result<()>>;
}

/// Turns one file's bytes into rows of the source's schema.
pub type FileDecoder = Arc<dyn Fn(&str, &[u8]) -> Result<Batch> + Send + Sync>;

/// What `cleanSource` does with a file once a later batch is durable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CleanSource {
    /// Nothing.
    Off,
    /// Delete the file.
    Delete,
    /// Move the file under this directory, keeping its path.
    Archive(String),
    /// Delete or move the file some time after its commit (`cloudFiles.cleanSource`).
    Policy(CleanPolicy),
}

/// The time now, in milliseconds since the epoch.
pub type WallClock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// The cleaner while one commit works with it. Dropping returns it to its slot, also when the
/// commit future is cancelled.
struct TakenCleaner<'a> {
    slot: &'a Mutex<Option<Cleaner>>,
    cleaner: Option<Cleaner>,
}

impl Drop for TakenCleaner<'_> {
    fn drop(&mut self) {
        *self.slot.lock().unwrap_or_else(PoisonError::into_inner) = self.cleaner.take();
    }
}

/// The file source's options, parsed with Spark's rules and messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSourceOptions {
    /// `maxFilesPerTrigger`.
    pub max_files: Option<u64>,
    /// `maxBytesPerTrigger`.
    pub max_bytes: Option<u64>,
    /// Whether the file that crosses `max_bytes` is still taken. Spark stops before it.
    pub soft_max_bytes: bool,
    /// `latestFirst`.
    pub latest_first: bool,
    /// `maxFileAge`, milliseconds; `None` for no limit.
    pub max_file_age_ms: Option<i64>,
    /// `fileNameOnly`.
    pub file_name_only: bool,
    /// `cleanSource` and `sourceArchiveDir`.
    pub clean_source: CleanSource,
    /// `cloudFiles.includeExistingFiles`: whether the files there at the first start are read.
    /// `None` for Spark's formats, which have no such option and always read them.
    pub include_existing_files: Option<bool>,
    /// `cloudFiles.allowOverwrites`: whether a file with a new modification time is read again.
    /// One overwritten between its selection and its reading can be read twice.
    pub allow_overwrites: bool,
    /// The pattern the files must match, from `FileSourceOptions::glob_of`; `None` when the
    /// store does the matching. The store then lists everything under the pattern's base.
    pub path_glob: Option<PathGlob>,
}

impl FileSourceOptions {
    /// Parses the reader's options; names are case-insensitive, as in Spark.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE`, with Spark's message as the reason.
    pub fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        let count = |name: &str| -> Result<Option<u64>> {
            get(name)
                .map(|text| match text.trim().parse::<i64>() {
                    Ok(n) if n > 0 => Ok(n.unsigned_abs()),
                    _ => Err(invalid(
                        name,
                        text,
                        &format!(
                            "Invalid value '{text}' for option '{name}', must be a positive integer"
                        ),
                    )),
                })
                .transpose()
        };
        let flag = |name: &str| -> Result<bool> {
            match get(name).map(|t| (t, t.to_ascii_lowercase())) {
                None => Ok(false),
                Some((_, t)) if t == "true" => Ok(true),
                Some((_, t)) if t == "false" => Ok(false),
                Some((text, _)) => Err(invalid(
                    name,
                    text,
                    &format!(
                        "Invalid value '{text}' for option '{name}', must be 'true' or 'false'"
                    ),
                )),
            }
        };
        let max_files = count("maxFilesPerTrigger")?;
        let max_bytes = count("maxBytesPerTrigger")?;
        if max_files.is_some() && max_bytes.is_some() {
            return Err(invalid(
                "maxBytesPerTrigger",
                &max_bytes.unwrap_or_default().to_string(),
                "Options 'maxFilesPerTrigger' and 'maxBytesPerTrigger' can't be both set at the same time",
            ));
        }
        let max_file_age_ms = match get("maxFileAge") {
            None => DEFAULT_MAX_FILE_AGE_MS,
            Some(text) => parse_duration_ms(text).ok_or_else(|| {
                invalid(
                    "maxFileAge",
                    text,
                    &format!(
                        "Time must be specified as seconds (s), milliseconds (ms), microseconds (us), minutes (m or min), hour (h), or day (d). E.g. 50s, 100ms, or 250us.\nFailed to parse time string: {text}"
                    ),
                )
            })?,
        };
        let clean_source = match get("cleanSource").map(|t| (t, t.to_ascii_lowercase())) {
            None => CleanSource::Off,
            Some((_, t)) if t == "off" => CleanSource::Off,
            Some((_, t)) if t == "delete" => CleanSource::Delete,
            Some((_, t)) if t == "archive" => {
                let dir = get("sourceArchiveDir")
                    .filter(|d| !d.is_empty())
                    .ok_or_else(|| {
                        invalid(
                            "sourceArchiveDir",
                            "",
                            "Archive mode must be used with 'sourceArchiveDir' option.",
                        )
                    })?;
                CleanSource::Archive(dir.trim_end_matches('/').to_owned())
            }
            Some((text, _)) => {
                return Err(invalid(
                    "cleanSource",
                    text,
                    &format!(
                        "Invalid mode for clean source option Some({text}). Must be one of ARCHIVE,DELETE,OFF"
                    ),
                ));
            }
        };
        check_cache_options(get("maxCachedFiles"), get("discardCachedInputRatio"))?;
        Ok(Self {
            max_files,
            max_bytes,
            soft_max_bytes: false,
            latest_first: flag("latestFirst")?,
            max_file_age_ms: Some(max_file_age_ms),
            file_name_only: flag("fileNameOnly")?,
            clean_source,
            include_existing_files: None,
            allow_overwrites: false,
            path_glob: None,
        })
    }
}

/// Spark 4's two options for its cache of listed, unread files (`FileStreamOptions.scala`). The
/// source lists the input for every batch and keeps no such cache, so a valid value changes
/// nothing; an invalid one is refused as in Spark.
fn check_cache_options(max_cached: Option<&str>, ratio: Option<&str>) -> Result<()> {
    if let Some(text) = max_cached
        && !text.parse::<i32>().is_ok_and(|n| n >= 0)
    {
        return Err(invalid(
            "maxCachedFiles",
            text,
            &format!(
                "Invalid value '{text}' for option 'maxCachedFiles', must be an integer greater than or equal to 0"
            ),
        ));
    }
    if let Some(text) = ratio
        && !text
            .trim()
            .parse::<f32>()
            .is_ok_and(|x| (0.0..=1.0).contains(&x))
    {
        return Err(invalid(
            "discardCachedInputRatio",
            text,
            &format!(
                "Invalid value '{text}' for option 'discardCachedInputRatio', must be a positive float between 0 and 1"
            ),
        ));
    }
    Ok(())
}

impl FileSourceOptions {
    /// The check at query start that `cleanSource = archive` needs: the archive directory must
    /// not be, lie under or contain the input path, or archived files are read again for ever
    /// (Spark refuses the pair at start, `FileStreamSource.scala`). A `..` part is refused too.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for `sourceArchiveDir`.
    pub fn check_archive_dir(&self, input_path: &str) -> Result<()> {
        let CleanSource::Archive(dir) = &self.clean_source else {
            return Ok(());
        };
        let (archive, input) = (path_parts(dir), path_parts(input_path));
        let overlaps = archive.iter().any(|p| p == "..")
            || archive.starts_with(&input)
            || input.starts_with(&archive);
        if overlaps {
            return Err(invalid(
                "sourceArchiveDir",
                dir,
                &format!(
                    "Archive path '{dir}' must not be, contain or lie under the source path '{input_path}', and must not hold '..'"
                ),
            ));
        }
        Ok(())
    }

    /// The pattern of `path`, or `None` when it names one place as written: no wildcards and no
    /// escapes. It is over the path below the bucket or container, so that a file matches however
    /// its scheme is written.
    ///
    /// # Errors
    /// The reason a pattern cannot be read.
    pub(super) fn glob_of(path: &str) -> std::result::Result<Option<PathGlob>, String> {
        let key = path_key(path);
        let glob = PathGlob::parse(&key).map_err(|e| e.to_string())?;
        // An escaped path keeps its matcher: the listed directory holds files outside it.
        Ok((glob.has_wildcards() || key.contains('\\')).then_some(glob))
    }

    /// The hash of what decides **which files belong** to a source over `input_path`. Limits,
    /// order and age stay out: changing them must not refuse a start. An option counts only when
    /// it is not at its default, so one added later leaves the hashes of older logs as they are.
    fn identity_hash(&self, input_path: &str) -> String {
        let mut parts = BTreeMap::from([("path", input_path.trim_end_matches('/'))]);
        if self.file_name_only {
            parts.insert("fileNameOnly", "true");
        }
        if self.allow_overwrites {
            parts.insert("allowOverwrites", "true");
        }
        if self.path_glob.is_some() {
            parts.insert("globber", "loose");
        }
        let text: String = parts.iter().map(|(k, v)| format!("{k}={v}\0")).collect();
        format!("crc32c:{:08x}", crc32c(text.as_bytes()))
    }
}

/// The source log: one entry per cut, in order.
#[derive(Debug, Default)]
struct Log {
    entries: Vec<SourceLogEntry>,
    /// The entries a later entry voids.
    voided: HashSet<usize>,
    seen: HashSet<String>,
    /// The newest modification time of any file in the log.
    newest_ms: Option<i64>,
    /// The newest batch a `committed` call has named.
    committed: i64,
    /// The newest batch whose files `cleanSource` has handled.
    cleaned: i64,
    /// Whether [`FileSource::open`] has read the durable log.
    opened: bool,
    /// An `AvailableNow` run's listing (Spark's `allFilesForTriggerAvailableNow`, S4 §3.2): the
    /// run reads these files and lists no more, so one that vanishes fails its read.
    available_now: Option<Vec<FileEntry>>,
    /// Whether the last cut took every file the listing found.
    at_head: bool,
}

impl Log {
    fn new() -> Self {
        Self {
            committed: -1,
            cleaned: -1,
            ..Self::default()
        }
    }

    fn last(&self) -> i64 {
        i64::try_from(self.entries.len()).map_or(i64::MAX, |n| n - 1)
    }

    /// The files of batch `id` that are read: none of a voided entry, nor of an entry 0 that only
    /// names the files the first start left out. `None` when the log has no such batch.
    fn read_files(&self, id: i64) -> Option<&[FileEntry]> {
        let i = usize::try_from(id).ok()?;
        let entry = self.entries.get(i)?;
        let unread = self.voided.contains(&i) || entry.include_existing_files == Some(false);
        Some(if unread { &[] } else { &entry.files })
    }
}

/// The file directory source.
pub struct FileSource {
    id: SourceId,
    schema: SchemaRef,
    store: Arc<dyn FileStore>,
    decoder: FileDecoder,
    options: FileSourceOptions,
    /// The parts of the input path: names below it are tested for hiding, not the path itself.
    input_parts: Vec<String>,
    /// [`FileSourceOptions::identity_hash`].
    options_hash: String,
    durable: Option<SourceLog>,
    /// Where the progress of a [`CleanSource::Policy`] is kept: beside the durable log.
    clean_log: Option<(CheckpointRoot, WriterId)>,
    /// Built by [`Self::open`] for a [`CleanSource::Policy`]; out of its place while it runs.
    cleaner: Mutex<Option<Cleaner>>,
    clock: WallClock,
    sink_log: SinkLog,
    log: Mutex<Log>,
}

impl std::fmt::Debug for FileSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileSource")
            .field("id", &self.id)
            .field("options", &self.options)
            .field("store", &self.store)
            .finish_non_exhaustive()
    }
}

impl FileSource {
    /// A source of the files `store` lists under `input_path`, decoded by `decoder` into
    /// `schema`. The source runs `cleanSource = archive`'s directory check against `input_path`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for `sourceArchiveDir`, see
    /// [`FileSourceOptions::check_archive_dir`].
    pub fn new(
        id: SourceId,
        schema: SchemaRef,
        store: Arc<dyn FileStore>,
        decoder: FileDecoder,
        options: FileSourceOptions,
        input_path: &str,
    ) -> Result<Self> {
        options.check_archive_dir(input_path)?;
        let options_hash = options.identity_hash(input_path);
        let input_parts = match &options.path_glob {
            Some(glob) => path_parts(glob.base()),
            None => path_parts(input_path),
        };
        let cloud_files = options.include_existing_files.is_some();
        Ok(Self {
            id,
            schema,
            store,
            decoder,
            options,
            input_parts,
            options_hash,
            durable: None,
            clean_log: None,
            cleaner: Mutex::new(None),
            clock: Arc::new(system_time_ms),
            sink_log: SinkLog::new(input_path, cloud_files),
            log: Mutex::new(Log::new()),
        })
    }

    /// The source with its log kept under `sources/<id>/` of `root`, written by `writer`. Call
    /// [`Self::open`] before the first cut.
    #[must_use]
    pub fn with_log(mut self, root: CheckpointRoot, writer: WriterId) -> Self {
        self.durable = Some(SourceLog::new(root.clone(), self.id, writer));
        self.clean_log = Some((root, writer));
        self
    }

    /// The source with `clock` in place of the system's time, for [`CleanSource::Policy`].
    #[must_use]
    pub fn with_clock(mut self, clock: WallClock) -> Self {
        self.clock = clock;
        self
    }

    /// Reads the durable log at a start whose restored position is `position` (`-1` for none).
    /// Entries above it, left by a crash, are adopted by the next cut.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_SOURCE_OPTIONS_CHANGED` when such an entry was selected under other
    /// options; the errors of [`SourceLog::read_all`]; a position the log does not reach; a
    /// source without a durable log.
    pub async fn open(&self, position: i64) -> Result<()> {
        let durable = self
            .durable
            .as_ref()
            .ok_or_else(|| internal("the file source has no durable log to open"))?;
        let entries = durable.read_all().await?;
        let mut log = self.rebuild(entries, position);
        if position > log.last() {
            return Err(internal(&format!(
                "the checkpoint is at entry {position} of the log of source {}, which ends at {}",
                self.id,
                log.last()
            )));
        }
        for (i, entry) in log.entries.iter().enumerate() {
            let above = i64::try_from(i).is_ok_and(|n| n > position);
            if above && !log.voided.contains(&i) && entry.options_hash != self.options_hash {
                return Err(KrishivStreamSourceOptionsChanged {
                    source: self.id.to_string(),
                    file: durable.path(i as u64),
                }
                .into());
            }
        }
        if let (CleanSource::Policy(policy), Some((root, writer))) =
            (&self.options.clean_source, &self.clean_log)
        {
            let progress = CleanLog::open(root.clone(), self.id, *writer).await?;
            let cleaner = Cleaner::new(policy.clone(), Arc::clone(&self.store), progress);
            *self.lock_cleaner() = Some(cleaner);
        }
        log.opened = true;
        *self.lock() = log;
        Ok(())
    }

    /// The log's batches, oldest first.
    #[must_use]
    pub fn log(&self) -> Vec<Vec<FileEntry>> {
        let log = self.lock();
        log.entries.iter().map(|e| e.files.clone()).collect()
    }

    /// Replaces the in-memory log with `batches`, `committed` being the newest batch known
    /// durable (`-1` for none). The identities of the files, and the newest time, are rebuilt.
    pub fn restore(&self, batches: Vec<Vec<FileEntry>>, committed: i64) {
        let entries = batches.into_iter().map(|files| SourceLogEntry {
            files,
            options_hash: self.options_hash.clone(),
            ..SourceLogEntry::default()
        });
        let log = self.rebuild(entries.collect(), committed);
        *self.lock() = log;
    }

    fn rebuild(&self, entries: Vec<SourceLogEntry>, committed: i64) -> Log {
        let mut log = Log::new();
        log.voided = entries
            .iter()
            .flat_map(|e| &e.voids)
            .filter_map(|n| usize::try_from(*n).ok())
            .collect();
        for (i, entry) in entries.into_iter().enumerate() {
            if !log.voided.contains(&i) {
                self.mark_seen(&mut log, &entry.files);
            }
            log.entries.push(entry);
        }
        log.committed = committed;
        log.cleaned = committed.min(log.last()) - 1;
        log
    }

    fn mark_seen(&self, log: &mut Log, files: &[FileEntry]) {
        for file in files {
            log.seen.insert(self.identity(file));
            log.newest_ms = log.newest_ms.max(Some(file.modified_ms));
        }
    }

    /// An offset's rendering for `StreamingQueryProgress`: Spark's `{"logOffset":N}`.
    ///
    /// # Errors
    /// When `offset` is not a file offset.
    pub fn offset_json(offset: &SourceOffset) -> Result<String> {
        Ok(format!("{{\"logOffset\":{}}}", decode(offset)?))
    }

    fn lock(&self) -> MutexGuard<'_, Log> {
        self.log.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What a file is known by once read: two files of the same identity are read once.
    fn identity(&self, file: &FileEntry) -> String {
        let path = &file.path;
        let name = if self.options.file_name_only {
            path.rsplit('/').next().unwrap_or(path).to_owned()
        } else {
            path.clone()
        };
        if self.options.allow_overwrites {
            format!("{name}\0{}", file.modified_ms)
        } else {
            name
        }
    }

    /// Whether a listed path belongs to the input: not hidden, and matched by the pattern if any.
    fn is_input(&self, path: &str) -> bool {
        match &self.options.path_glob {
            Some(glob) => {
                let key = path_key(path);
                glob.matches(&key) && !is_hidden_path(&key, &self.input_parts)
            }
            None => !is_hidden_path(path, &self.input_parts),
        }
    }

    /// Whether an earlier batch already holds the file at `rel`, a path below the input path:
    /// the same path, or with `fileNameOnly` the same name.
    fn was_read(&self, rel: &str) -> bool {
        let log = self.lock();
        if self.options.file_name_only {
            let name = rel.rsplit('/').next().unwrap_or(rel);
            return log
                .seen
                .iter()
                .any(|identity| identity.split('\0').next() == Some(name));
        }
        log.seen.iter().any(|identity| {
            // With `allowOverwrites` the identity ends in the modification time.
            let identity = identity
                .split_once('\0')
                .map_or(&**identity, |(path, _)| path);
            let parts = path_parts(identity);
            let below = parts.strip_prefix(&*self.input_parts).unwrap_or(&parts);
            below.join("/") == rel
        })
    }

    /// The next entry selected from `listed`, with its number (`None` when there is nothing
    /// new), and whether it takes every file the listing found.
    /// The first entry of a `cloudFiles` source is made even without files: it fixes
    /// `includeExistingFiles`.
    fn select(
        &self,
        listed: Vec<FileEntry>,
        limit: &ReadLimit,
    ) -> (Option<(usize, SourceLogEntry)>, bool) {
        let sinked = self.sink_log.used() == Some(true);
        let log = self.lock();
        let number = log.entries.len();
        let include_existing_files = self.options.include_existing_files.filter(|_| number == 0);
        let entry = |files| SourceLogEntry {
            files,
            include_existing_files,
            options_hash: self.options_hash.clone(),
            ..SourceLogEntry::default()
        };
        // Spark ignores `maxFileAge` when `latestFirst` meets `maxFilesPerTrigger`
        // (`FileStreamSource.scala:105-110`): the oldest files would never be read.
        let age_applies = !(self.options.latest_first && self.options.max_files.is_some());
        let threshold = log
            .newest_ms
            .filter(|_| age_applies)
            .zip(self.options.max_file_age_ms)
            .map(|(newest, age)| newest.saturating_sub(age));
        let mut fresh: Vec<FileEntry> = listed
            .into_iter()
            .filter(|f| {
                (sinked || self.is_input(&f.path))
                    && !log.seen.contains(&self.identity(f))
                    && threshold.is_none_or(|t| f.modified_ms >= t)
            })
            .collect();
        fresh.sort_by(|a, b| (a.modified_ms, &a.path).cmp(&(b.modified_ms, &b.path)));
        if self.options.latest_first {
            fresh.reverse();
        }
        if include_existing_files == Some(false) {
            // Every file already there, whatever the limits: one left out would be read later.
            return (Some((number, entry(fresh))), true);
        }
        let (mut max_files, mut max_bytes) = (self.options.max_files, self.options.max_bytes);
        apply_limit(limit, &mut max_files, &mut max_bytes);
        let mut taken: Vec<FileEntry> = Vec::new();
        let mut bytes = 0u64;
        let mut exhausted = true;
        for file in fresh {
            if max_files.is_some_and(|n| u64::try_from(taken.len()).is_ok_and(|len| len >= n)) {
                exhausted = false;
                break;
            }
            let total = bytes.saturating_add(file.size);
            let reached = |m| {
                if self.options.soft_max_bytes {
                    bytes >= m
                } else {
                    total > m
                }
            };
            if !taken.is_empty() && max_bytes.is_some_and(reached) {
                exhausted = false;
                break;
            }
            bytes = total;
            taken.push(file);
        }
        let make = !taken.is_empty() || include_existing_files.is_some();
        (make.then(|| (number, entry(taken))), exhausted)
    }

    /// The end of the batches a cut from `start` adopts without selecting, or `None` when it
    /// has a new batch to select.
    fn adopted(&self, start: i64) -> Result<Option<i64>> {
        let (last, opened) = {
            let log = self.lock();
            (log.last(), log.opened)
        };
        if !opened && matches!(self.options.clean_source, CleanSource::Policy(_)) {
            // Refused here, not at the commit: by then the rows are out.
            return Err(internal(
                "'cloudFiles.cleanSource' needs the source's durable log, and it is not open",
            ));
        }
        // Batches above the start exist already: adopt them, select nothing new.
        if start < last {
            self.lock().at_head = false;
            return Ok(Some(last));
        }
        Ok(None)
    }

    /// Cuts the next batch from `listed`, durably when the source has a log, and returns the end.
    async fn add_batch(&self, listed: Vec<FileEntry>, limit: &ReadLimit) -> Result<i64> {
        let (selected, exhausted) = self.select(listed, limit);
        let Some((number, entry)) = selected else {
            let mut log = self.lock();
            log.at_head = exhausted;
            return Ok(log.last());
        };
        // Durable first: no task may read a batch that a restart would select differently.
        if let Some(durable) = &self.durable {
            durable.create(number as u64, &entry).await?;
        }
        let mut log = self.lock();
        if log.entries.len() != number {
            return Err(internal("two cuts of one file source ran at the same time"));
        }
        self.mark_seen(&mut log, &entry.files);
        log.entries.push(entry);
        log.at_head = exhausted;
        Ok(log.last())
    }

    /// [`Self::cut`] among the files of the `AvailableNow` listing only.
    async fn cut_listed(&self, start: i64, limit: &ReadLimit) -> Result<i64> {
        if let Some(last) = self.adopted(start)? {
            return Ok(last);
        }
        let Some(listed) = self.lock().available_now.clone() else {
            return Err(internal(
                "an AvailableNow cut of the file source before its listing",
            ));
        };
        self.add_batch(listed, limit).await
    }

    async fn cut(&self, start: i64, limit: &ReadLimit) -> Result<i64> {
        if let Some(last) = self.adopted(start)? {
            return Ok(last);
        }
        let listed = self.through_sink_log(self.store.list().await?).await?;
        self.add_batch(listed, limit).await
    }

    fn units(&self, split: &SplitId, from: i64, to: i64) -> Result<Vec<ReadUnit>> {
        let log = self.lock();
        let mut units = Vec::new();
        for id in (from + 1)..=to {
            let batch = log
                .read_files(id)
                .ok_or_else(|| internal("a file offset names a batch the log lacks"))?;
            for file in batch {
                let index = u32::try_from(units.len())
                    .map_err(|_| internal("an epoch holds too many files"))?;
                let mut bytes = id.to_le_bytes().to_vec();
                bytes.extend_from_slice(file.path.as_bytes());
                units.push(ReadUnit {
                    split: split.clone(),
                    index,
                    version: UNIT_VERSION,
                    descriptor: bytes.into(),
                });
            }
        }
        Ok(units)
    }

    fn lock_cleaner(&self) -> MutexGuard<'_, Option<Cleaner>> {
        self.cleaner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records that batch `newest` is committed and cleans what the policy says is due.
    async fn clean_by_policy(&self, newest: i64) -> Result<()> {
        let Ok(n) = u64::try_from(newest) else {
            return Ok(());
        };
        let taken = self
            .lock_cleaner()
            .take()
            .ok_or_else(|| internal("the file source's cleaner is not open, or already runs"))?;
        let mut taken = TakenCleaner {
            slot: &self.cleaner,
            cleaner: Some(taken),
        };
        let files = |entry: u64| {
            let log = self.lock();
            let entry = i64::try_from(entry).ok();
            let files = entry.and_then(|i| log.read_files(i)).unwrap_or_default();
            files.to_vec()
        };
        let Some(cleaner) = taken.cleaner.as_mut() else {
            return Err(internal("the file source's cleaner is missing"));
        };
        cleaner.committed(n, (self.clock)(), files).await
    }

    async fn clean(&self, newest_committed: i64) -> Result<()> {
        if let CleanSource::Policy(_) = &self.options.clean_source {
            {
                let mut log = self.lock();
                log.committed = log.committed.max(newest_committed);
            }
            return self.clean_by_policy(newest_committed).await;
        }
        // Files of the batches before the newest committed one; the newest stays in place.
        let (files, upto) = {
            let mut log = self.lock();
            let prior = log.committed;
            log.committed = log.committed.max(newest_committed);
            let from = log.cleaned + 1;
            let files: Vec<String> = (from..=prior)
                .filter_map(|i| log.read_files(i))
                .flatten()
                .map(|f| f.path.clone())
                .collect();
            (files, prior)
        };
        for path in &files {
            let outcome = match &self.options.clean_source {
                CleanSource::Off | CleanSource::Policy(_) => Ok(()),
                CleanSource::Delete => self.store.delete(path).await,
                CleanSource::Archive(dir) => {
                    let to = format!("{dir}/{}", path.trim_start_matches('/'));
                    self.store.rename(path, &to).await
                }
            };
            // Spark logs a warning and goes on (`FileStreamSource.scala:644-670`): a file
            // removed by someone else must not stop the stream.
            // The crate has no logger; the file stays where it is.
            drop(outcome);
        }
        let mut log = self.lock();
        log.cleaned = log.cleaned.max(upto);
        Ok(())
    }
}

/// The system's time in milliseconds since the epoch.
fn system_time_ms() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// `path` below its bucket or container, without empty parts and `.`: how patterns and files are
/// compared.
fn path_key(path: &str) -> String {
    path_parts(split_location(path).1).join("/")
}

/// The parts of `path`, without empty parts and `.`.
fn path_parts(path: &str) -> Vec<String> {
    path.split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .map(str::to_owned)
        .collect()
}

/// Whether the file's own name is hidden, whatever directories it lies in.
fn is_hidden_name(path: &str) -> bool {
    is_hidden_path(path.rsplit('/').next().unwrap_or(path), &[])
}

/// Spark's `shouldFilterOutPathName`, tested on every part of the path below the input path
/// (Spark filters names under the path it is given, not the path itself): a part starting with
/// `.`, or with `_` and no `=`, hides the file (`_k=1` is a partition directory).
fn is_hidden_path(path: &str, input_parts: &[String]) -> bool {
    let parts = path_parts(path);
    let below = parts.strip_prefix(input_parts).unwrap_or(&parts);
    below
        .iter()
        .any(|part| part.starts_with('.') || (part.starts_with('_') && !part.contains('=')))
}

fn apply_limit(limit: &ReadLimit, files: &mut Option<u64>, bytes: &mut Option<u64>) {
    let tighter = |own: &mut Option<u64>, n: u64| *own = Some(own.map_or(n, |o| o.min(n)));
    match limit {
        ReadLimit::MaxFiles(n) => tighter(files, *n),
        ReadLimit::MaxBytes(n) => tighter(bytes, *n),
        ReadLimit::Composite(all) => {
            for l in all {
                apply_limit(l, files, bytes);
            }
        }
        ReadLimit::All | ReadLimit::MaxRows(_) => {}
    }
}

/// Spark's `JavaUtils.timeStringAsMs`: a number with an optional unit, milliseconds by default.
pub(super) fn parse_duration_ms(text: &str) -> Option<i64> {
    let text = text.trim().to_ascii_lowercase();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    let n: i64 = digits.parse().ok()?;
    match unit {
        "" | "ms" => Some(n),
        "us" => Some(n / 1000),
        "s" => n.checked_mul(1000),
        "m" | "min" => n.checked_mul(60_000),
        "h" => n.checked_mul(3_600_000),
        "d" => n.checked_mul(86_400_000),
        _ => None,
    }
}

impl StreamSource for FileSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(SPLIT)])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        ready(Ok(encode(-1))).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let mut out = BTreeMap::new();
            for (split, offset) in start {
                let end = self.cut(decode(offset)?, limit).await?;
                out.insert(split.clone(), encode(end));
            }
            Ok(out)
        }
        .boxed()
    }

    fn head(
        &self,
        cut: &BTreeMap<SplitId, SourceOffset>,
    ) -> Option<BTreeMap<SplitId, SourceOffset>> {
        self.lock().at_head.then(|| cut.clone())
    }

    fn reached(&self, _split: &SplitId, at: &SourceOffset, head: &SourceOffset) -> bool {
        matches!((decode(at), decode(head)), (Ok(at), Ok(head)) if at >= head)
    }

    fn supports_available_now(&self) -> bool {
        // Spark's `FileStreamSource` implements `SupportsTriggerAvailableNow`.
        true
    }

    fn prepare_available_now<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let listed = self.through_sink_log(self.store.list().await?).await?;
            let mut log = self.lock();
            log.available_now = Some(listed);
            // The targets are the listing kept above; the offsets only name the splits.
            Ok(start.clone())
        }
        .boxed()
    }

    fn latest_offset_until<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
        until: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let mut out = BTreeMap::new();
            for (split, offset) in start {
                let end = if until.contains_key(split) {
                    encode(self.cut_listed(decode(offset)?, limit).await?)
                } else {
                    offset.clone()
                };
                out.insert(split.clone(), end);
            }
            Ok(out)
        }
        .boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        let units = to
            .ok_or_else(|| internal("the file source has no unbounded read"))
            .and_then(|to| self.units(&split, decode(&from)?, decode(&to)?));
        ready(units).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        let opened = (|| {
            let bytes: &[u8] = &unit.descriptor;
            let (id, path) = match bytes.split_first_chunk::<8>() {
                Some((id, path)) if unit.version == UNIT_VERSION => (i64::from_le_bytes(*id), path),
                _ => return Err(internal("not a file read unit")),
            };
            let path = String::from_utf8(path.to_vec())
                .map_err(|_| internal("a file read unit's path is not UTF-8"))?;
            Ok(Box::new(FileReader {
                store: Arc::clone(&self.store),
                decoder: Arc::clone(&self.decoder),
                path,
                batch: id,
                done: false,
            }) as Box<dyn SplitReader>)
        })();
        ready(opened).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "the file source does not run in the continuous profile",
        ))
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        async move {
            let newest = offsets
                .values()
                .map(decode)
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .max()
                .unwrap_or(-1);
            self.clean(newest).await
        }
        .boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        self.options.clean_source != CleanSource::Off
    }
}

struct FileReader {
    store: Arc<dyn FileStore>,
    decoder: FileDecoder,
    path: String,
    batch: i64,
    done: bool,
}

impl SplitReader for FileReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        async move {
            if self.done {
                return Ok(SplitEvent::End);
            }
            let bytes = self.store.read(&self.path).await?;
            let batch = (self.decoder)(&self.path, &bytes)?;
            self.done = true;
            Ok(SplitEvent::Data(batch))
        }
        .boxed()
    }

    fn position(&self) -> SourceOffset {
        encode(if self.done {
            self.batch
        } else {
            self.batch - 1
        })
    }
}

fn encode(log_offset: i64) -> SourceOffset {
    SourceOffset::new(OFFSET_VERSION, &log_offset.to_le_bytes())
}

fn decode(offset: &SourceOffset) -> Result<i64> {
    match offset.bytes.first_chunk::<8>() {
        Some(bytes) if offset.version == OFFSET_VERSION && offset.bytes.len() == 8 => {
            Ok(i64::from_le_bytes(*bytes))
        }
        _ => Err(internal("not a file source offset")),
    }
}

fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    invalid_for(FORMAT, option, value, reason)
}

/// The error for a bad option of `format`.
pub(super) fn invalid_for(format: &str, option: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{format}\""),
        reason: reason.to_owned(),
    }
    .into()
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}
