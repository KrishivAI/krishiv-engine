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
//! the log and `cleanSource`. The log is in memory: [`FileSource::log`] and [`FileSource::restore`]
//! are how the coordinator persists it under `sources/<id>/`. A directory written by Spark's
//! streaming file sink is read through its `_spark_metadata` log ([`FileSource::with_sink_log_conf`]).

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{InternalError, KrishivError, KrishivInvalidFormatOptionValue};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

mod sink_log;

use sink_log::SinkLog;

const FORMAT: &str = "file";
const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;
/// Spark's default `maxFileAge`: seven days.
const DEFAULT_MAX_FILE_AGE_MS: i64 = 7 * 24 * 3600 * 1000;

/// One file of the input directory.
#[derive(Debug, Clone, PartialEq, Eq)]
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
}

/// The file source's options, parsed with Spark's rules and messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSourceOptions {
    /// `maxFilesPerTrigger`.
    pub max_files: Option<u64>,
    /// `maxBytesPerTrigger`.
    pub max_bytes: Option<u64>,
    /// `latestFirst`.
    pub latest_first: bool,
    /// `maxFileAge`, milliseconds.
    pub max_file_age_ms: i64,
    /// `fileNameOnly`.
    pub file_name_only: bool,
    /// `cleanSource` and `sourceArchiveDir`.
    pub clean_source: CleanSource,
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
            latest_first: flag("latestFirst")?,
            max_file_age_ms,
            file_name_only: flag("fileNameOnly")?,
            clean_source,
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
}

/// The source log: one batch per cut, in order.
#[derive(Debug, Default)]
struct Log {
    batches: Vec<Vec<FileEntry>>,
    seen: HashSet<String>,
    /// The newest modification time of any file in the log.
    newest_ms: Option<i64>,
    /// The newest batch a `committed` call has named.
    committed: i64,
    /// The newest batch whose files `cleanSource` has handled.
    cleaned: i64,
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
        i64::try_from(self.batches.len()).map_or(i64::MAX, |n| n - 1)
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
        Ok(Self {
            id,
            schema,
            store,
            decoder,
            options,
            input_parts: path_parts(input_path),
            sink_log: SinkLog::new(input_path),
            log: Mutex::new(Log::new()),
        })
    }

    /// The log's batches, oldest first: what the coordinator persists.
    #[must_use]
    pub fn log(&self) -> Vec<Vec<FileEntry>> {
        self.lock().batches.clone()
    }

    /// Replaces the log with the persisted `batches`, `committed` being the newest batch known
    /// durable (`-1` for none). The identities of the files, and the newest time, are rebuilt.
    pub fn restore(&self, batches: Vec<Vec<FileEntry>>, committed: i64) {
        let mut log = Log::new();
        for batch in &batches {
            for file in batch {
                log.seen.insert(self.identity(&file.path));
                log.newest_ms = log.newest_ms.max(Some(file.modified_ms));
            }
        }
        log.batches = batches;
        log.committed = committed;
        log.cleaned = committed.min(log.last()) - 1;
        *self.lock() = log;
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

    fn identity(&self, path: &str) -> String {
        if self.options.file_name_only {
            path.rsplit('/').next().unwrap_or(path).to_owned()
        } else {
            path.to_owned()
        }
    }

    /// Whether an earlier batch already holds the file at `rel`, a path below the input path:
    /// the same path, or with `fileNameOnly` the same name.
    fn was_read(&self, rel: &str) -> bool {
        let log = self.lock();
        if self.options.file_name_only {
            return log.seen.contains(&self.identity(rel));
        }
        log.seen.iter().any(|identity| {
            let parts = path_parts(identity);
            let below = parts.strip_prefix(&*self.input_parts).unwrap_or(&parts);
            below.join("/") == rel
        })
    }

    /// Selects the next batch from `listed` and appends it; the newest batch id after.
    fn select(&self, listed: Vec<FileEntry>, limit: &ReadLimit) -> Result<i64> {
        let sinked = self.sink_log.used() == Some(true);
        let mut log = self.lock();
        // Spark ignores `maxFileAge` when `latestFirst` meets `maxFilesPerTrigger`
        // (`FileStreamSource.scala:105-110`): the oldest files would never be read.
        let age_applies = !(self.options.latest_first && self.options.max_files.is_some());
        let threshold = log
            .newest_ms
            .filter(|_| age_applies)
            .map(|newest| newest.saturating_sub(self.options.max_file_age_ms));
        let mut fresh: Vec<FileEntry> = listed
            .into_iter()
            .filter(|f| {
                (sinked || !is_hidden_path(&f.path, &self.input_parts))
                    && !log.seen.contains(&self.identity(&f.path))
                    && threshold.is_none_or(|t| f.modified_ms >= t)
            })
            .collect();
        fresh.sort_by(|a, b| (a.modified_ms, &a.path).cmp(&(b.modified_ms, &b.path)));
        if self.options.latest_first {
            fresh.reverse();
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
            if !taken.is_empty() && max_bytes.is_some_and(|m| total > m) {
                exhausted = false;
                break;
            }
            bytes = total;
            taken.push(file);
        }
        if !taken.is_empty() {
            for file in &taken {
                let identity = self.identity(&file.path);
                log.seen.insert(identity);
                log.newest_ms = log.newest_ms.max(Some(file.modified_ms));
            }
            log.batches.push(taken);
        }
        log.at_head = exhausted;
        Ok(log.last())
    }

    /// [`Self::cut`] among the files of the `AvailableNow` listing only.
    fn cut_listed(&self, start: i64, limit: &ReadLimit) -> Result<i64> {
        if start < self.lock().last() {
            self.lock().at_head = false;
            return Ok(self.lock().last());
        }
        let Some(listed) = self.lock().available_now.clone() else {
            return Err(internal(
                "an AvailableNow cut of the file source before its listing",
            ));
        };
        self.select(listed, limit)
    }

    async fn cut(&self, start: i64, limit: &ReadLimit) -> Result<i64> {
        if start < self.lock().last() {
            self.lock().at_head = false;
            // Batches above the start exist already: adopt them, select nothing new.
            return Ok(self.lock().last());
        }
        let listed = self.through_sink_log(self.store.list().await?).await?;
        self.select(listed, limit)
    }

    fn units(&self, split: &SplitId, from: i64, to: i64) -> Result<Vec<ReadUnit>> {
        let log = self.lock();
        let mut units = Vec::new();
        for id in (from + 1)..=to {
            let batch = usize::try_from(id)
                .ok()
                .and_then(|i| log.batches.get(i))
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

    async fn clean(&self, newest_committed: i64) -> Result<()> {
        // Files of the batches before the newest committed one; the newest stays in place.
        let (files, upto) = {
            let mut log = self.lock();
            let prior = log.committed;
            log.committed = log.committed.max(newest_committed);
            let from = log.cleaned + 1;
            let files: Vec<String> = (from..=prior)
                .filter_map(|i| usize::try_from(i).ok().and_then(|i| log.batches.get(i)))
                .flatten()
                .map(|f| f.path.clone())
                .collect();
            (files, prior)
        };
        for path in &files {
            let outcome = match &self.options.clean_source {
                CleanSource::Off => Ok(()),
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
fn parse_duration_ms(text: &str) -> Option<i64> {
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
                    encode(self.cut_listed(decode(offset)?, limit)?)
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
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{FORMAT}\""),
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
