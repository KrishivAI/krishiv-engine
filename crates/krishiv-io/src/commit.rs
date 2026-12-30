// SPDX-License-Identifier: Apache-2.0
//! Writes to a plain directory (P2-T082a): Spark's save modes and the commit
//! of the files a write produced.
//!
//! - **Modes** (`DataFrameWriter.mode`): `error` / `errorifexists` /
//!   `default` fail with `PATH_ALREADY_EXISTS` when the path exists (a file,
//!   anything under it, or an empty directory); `ignore` then writes
//!   nothing; `append` adds files; `overwrite` replaces everything under
//!   the path (or the file at it).
//! - **Files are written under their final names**, unique per write
//!   (`part-<task>-<job uuid>-c<n>`), and never renamed (ADR 0014). The
//!   file sink deletes the files of a failed or cancelled write.
//! - **A failed overwrite keeps the old data.** The objects under the path
//!   are listed when the write begins and deleted only once every new file
//!   is complete (Spark deletes them before writing), except with a dynamic
//!   partition overwrite, which lists only the partition directories the
//!   write produced at commit time. A file at the path itself is deleted
//!   first, as it would block the directory.
//! - **Commit**, as Spark's: an output without any file gets one empty file
//!   holding the schema, and an empty `_SUCCESS` marker is written last.
//! - Readers listing the directory during the write can see new files
//!   before the commit, and old and new files between the two steps of an
//!   overwrite (as with Spark on object stores); atomic publication is the
//!   manifest commit's (P2-T082b).

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use arrow_schema::SchemaRef;
use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use krishiv_common::error::{InvalidSaveMode, PathAlreadyExists};
use object_store::path::Path;

use crate::commit_log::{AddedFile, CommitLog, CommitMode, Keyed, LOG_DIR, LogEntry};
use crate::error::{Result, internal};
use crate::format::FileFormat;
use crate::io::staging::is_part_name;
use crate::io::{Held, IoContext, StoreId};
use crate::options::FormatOptions;
use crate::write::{WriteOptions, WrittenFileInfo, spark_file_name};

/// Name of the marker a committed write leaves (Hadoop's committers).
pub const SUCCESS_MARKER: &str = "_SUCCESS";

/// Deletes in flight while an overwrite removes the old objects.
const PARALLEL_DELETES: usize = 16;

/// Spark's `SaveMode` for a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveMode {
    /// `error`, `errorifexists`, `default`: fail if the path exists.
    ErrorIfExists,
    /// `append`: add files.
    Append,
    /// `overwrite`: replace what is there.
    Overwrite,
    /// `ignore`: write nothing if the path exists.
    Ignore,
}

impl SaveMode {
    /// The mode named `mode` (ASCII case-insensitive, as Spark).
    ///
    /// # Errors
    /// `INVALID_SAVE_MODE` for any other name.
    pub fn parse(mode: &str) -> Result<Self> {
        match mode.to_ascii_lowercase().as_str() {
            "error" | "errorifexists" | "default" => Ok(Self::ErrorIfExists),
            "append" => Ok(Self::Append),
            "overwrite" => Ok(Self::Overwrite),
            "ignore" => Ok(Self::Ignore),
            _ => Err(InvalidSaveMode {
                mode: format!("\"{mode}\""),
            }
            .into()),
        }
    }
}

/// One write to a directory, from [`Self::begin`] to [`Self::commit`].
#[derive(Debug)]
pub struct DirectoryWrite {
    store: StoreId,
    dir: Path,
    job_uuid: String,
    /// Whether an overwrite replaces only the partition directories the
    /// write produced (`DYNAMIC`) rather than the whole directory.
    dynamic: bool,
    /// The partition directory a static `INSERT OVERWRITE ... PARTITION` empties: everything under
    /// it is replaced, whether or not the write produced a file there.
    under: Option<Path>,
    /// The objects an overwrite replaces, listed at the start (empty for
    /// a `DYNAMIC` overwrite, which lists what it wrote at commit time).
    replaced: Vec<Path>,
    /// The highest task attempt observed, for the commit's orphan sweep.
    max_attempt: AtomicU32,
    /// Whether the output is partitioned: an empty one then has no data
    /// file (Spark writes only `_SUCCESS`), since a file at the root next
    /// to the partition directories breaks partition discovery.
    partitioned: bool,
    /// Whether the mode replaces what is there.
    overwrite: bool,
    /// The commit log state, when the write goes through the log.
    log: Option<LogState>,
    /// Minimum age of an unlogged file an overwrite sweeps.
    grace: chrono::Duration,
    /// The caller's idempotency key (E34), recorded in the log entry.
    idempotency_key: Option<Box<str>>,
}

/// What a logged write read before it started.
#[derive(Debug)]
struct LogState {
    /// The log version the write is based on (`None`: no log yet).
    base: Option<u64>,
    /// Files visible in the log at that version, relative to the root.
    visible: Vec<String>,
    /// Data files of an overwrite's directory that no log entry lists and that are older than
    /// [`UNLOGGED_GRACE`], and files of writers whose process is gone: what a killed earlier write
    /// left (PY-054). Deleted after the commit (a dynamic overwrite's old files only in the
    /// partitions it wrote).
    stale: Vec<Stale>,
    /// The records of writes whose process is gone (PY-054), deleted with the commit.
    dead_records: Vec<Path>,
}

/// A file an overwrite sweeps after its commit.
#[derive(Debug)]
struct Stale {
    path: Path,
    /// Written by a writer whose process is gone: swept wherever it is. Otherwise an old unlogged
    /// file, which a dynamic overwrite deletes only in a partition it writes (Spark 4.2.0 keeps the
    /// other partitions' files, logged or not).
    of_dead: bool,
}

/// How old an unlogged data file must be before an overwrite sweeps it: a younger one may be the
/// task output of a concurrent write that has not committed yet.
const UNLOGGED_GRACE: chrono::Duration = chrono::Duration::hours(1);

impl DirectoryWrite {
    /// Starts a write of `dir` in `store` with `mode`; `job_uuid` names its
    /// files. `None`: `ignore` found the path, so nothing is to be written.
    /// With `dynamic_overwrite`, an overwrite lists nothing now: at commit
    /// it deletes only under the partition directories the write produced.
    ///
    /// # Errors
    /// `PATH_ALREADY_EXISTS` (`error` mode on an existing path); store
    /// failures.
    pub async fn begin(
        io: &IoContext,
        store: StoreId,
        dir: Path,
        mode: SaveMode,
        job_uuid: impl Into<String>,
        dynamic_overwrite: bool,
    ) -> Result<Option<Self>> {
        let shown = shown_path(&store, &dir);
        let file = io
            .head(&store, &dir)
            .await
            .map_err(|e| as_write_failure(e, &shown))?;
        // An append needs no listing: only a file at the path blocks it. A
        // dynamic overwrite lists what it wrote at commit time instead.
        let listed = match mode {
            SaveMode::Append => Held::default(),
            SaveMode::Overwrite if dynamic_overwrite => Held::default(),
            _ => io
                .list(&store, &dir)
                .await
                .map_err(|e| as_write_failure(e, &shown))?,
        };
        let exists = file.is_some()
            || !listed.is_empty()
            || (matches!(mode, SaveMode::ErrorIfExists | SaveMode::Ignore)
                && io
                    .is_directory(&store, &dir)
                    .await
                    .map_err(|e| as_write_failure(e, &shown))?);
        let replaced = match mode {
            SaveMode::ErrorIfExists if exists => {
                return Err(PathAlreadyExists {
                    output_path: shown_path(&store, &dir),
                }
                .into());
            }
            SaveMode::Ignore if exists => return Ok(None),
            // A file at the path cannot hold files: Spark rejects an
            // append to it, and overwriting replaces it.
            SaveMode::Append if file.is_some() => {
                return Err(PathAlreadyExists {
                    output_path: shown_path(&store, &dir),
                }
                .into());
            }
            SaveMode::Overwrite => {
                if let Some(f) = file {
                    // A file system cannot hold a directory where a file
                    // is: the file goes first (it cannot survive a failed
                    // write, as in Spark).
                    io.delete(&store, &f.location).await?;
                }
                listed.into_iter().map(|m| m.location).collect()
            }
            _ => Vec::new(),
        };
        Ok(Some(Self {
            store,
            dir,
            job_uuid: job_uuid.into(),
            dynamic: dynamic_overwrite && matches!(mode, SaveMode::Overwrite),
            under: None,
            replaced,
            max_attempt: AtomicU32::new(0),
            partitioned: false,
            overwrite: matches!(mode, SaveMode::Overwrite),
            log: None,
            grace: UNLOGGED_GRACE,
            idempotency_key: None,
        }))
    }

    /// This write through the commit log of the directory (design §2.3):
    /// the commit records the files in `_krishiv_log/` before it deletes
    /// the objects an overwrite replaces, and readers of the log see only
    /// committed files. The first logged write into a directory that has
    /// files but no log adopts them (an append keeps its data visible).
    ///
    /// # Errors
    /// Store failures; `KRISHIV_COMMIT_LOG_CORRUPT`.
    pub async fn logged(mut self, io: &IoContext) -> Result<Self> {
        let log = self.commit_log(io);
        let mut snap = log.snapshot().await?;
        if snap.version.is_none() {
            // Initialize the log before any task writes a file: the files already here are adopted
            // now, so a first write that dies leaves them visible and its own files outside the log
            // (a later write finds a log and adopts nothing).
            let mut adopted = Vec::new();
            for meta in io.list(&self.store, &self.dir).await? {
                let rel = self.relative(&meta.location);
                if rel.is_empty() || rel.split('/').any(is_hidden) {
                    continue;
                }
                adopted.push(AddedFile {
                    partition: partition_of(&rel),
                    path: rel,
                    size: meta.size,
                    rows: 0,
                });
            }
            let init = LogEntry {
                query_id: self.job_uuid.clone(),
                write_id: format!("{}:init", self.job_uuid),
                job_uuid: self.job_uuid.clone(),
                mode: CommitMode::Append,
                add: adopted,
                remove: Vec::new(),
                idempotency_key: None,
            };
            // Version 0 only: a writer that loses this race drops its listing and reads the winner's
            // snapshot (its files may have been replaced since it listed them).
            log.initialize(&init).await?;
            snap = log.snapshot().await?;
        }
        // The log's own objects are never data to replace.
        let log_dir = self.dir.clone().join(LOG_DIR);
        self.replaced
            .retain(|p| !p.prefix_matches(&log_dir) && *p != log_dir);
        let visible: Vec<String> = snap.files.into_keys().collect();
        let mut stale = Vec::new();
        // Writes whose process died before their commit: their unlogged files are swept at once.
        let (dead_jobs, dead_records) = self.dead_writers(io).await?;
        if let Some(me) = writers::current() {
            // Best effort: without the record a killed write is swept after the grace only.
            let record = writers::record_path(&self.dir, &self.job_uuid);
            if let Err(e) = io.put_object(&self.store, &record, Bytes::from(me)).await {
                tracing::warn!(error = %e, path = %record, "could not record the writer");
            }
        }
        // The staging files of an upload that never completed are hidden from listings (PY-054):
        // the store that staged them deletes those of a dead writer at once, and on an overwrite
        // those older than the grace, whichever job they name (a writer killed with its container
        // leaves a record nobody can judge).
        let cutoff = chrono::Utc::now() - self.grace;
        let clean = if dead_jobs.is_empty() && !self.overwrite {
            true
        } else {
            let (dead, overwrite, dynamic) = (dead_jobs.clone(), self.overwrite, self.dynamic);
            io.sweep_staging(&self.store, &self.dir, move |name, modified| {
                let base = name.split_once('#').map_or(name, |(base, _)| base);
                let base = base.strip_prefix('.').unwrap_or(base);
                // A dynamic overwrite keeps the partitions it does not write: only what an engine
                // staged goes, not a hidden file somebody else named `.<name>#<digits>`.
                let ours = !dynamic || is_part_name(base);
                dead.iter().any(|j| is_job_file(base, j))
                    || (overwrite && ours && modified <= cutoff)
            })
            .await
        };
        // A record stays while its job's files may remain: the next write looks again.
        let dead_records = if clean { dead_records } else { Vec::new() };
        if self.overwrite || !dead_jobs.is_empty() {
            if self.overwrite {
                // The old marker goes first: a run killed before its commit must not leave the
                // `_SUCCESS` of the data it began to replace (readers take it for complete).
                let marker = self.dir.clone().join(SUCCESS_MARKER);
                // Best effort: a marker that stays is rewritten by this write's commit.
                if matches!(io.head(&self.store, &marker).await, Ok(Some(_))) {
                    self.clean_up(io, &marker).await;
                }
            }
            let seen: std::collections::HashSet<&str> =
                visible.iter().map(String::as_str).collect();
            for meta in io.list(&self.store, &self.dir).await? {
                let rel = self.relative(&meta.location);
                if self.overwrite && !self.dynamic && rel != SUCCESS_MARKER && is_old_hidden(&rel) {
                    // Spark's static overwrite empties the directory: checksum files, `_`-prefixed
                    // markers and hidden directories of the old output go with it (QA2-24).
                    stale.push(Stale {
                        path: meta.location,
                        of_dead: false,
                    });
                    continue;
                }
                if rel.is_empty() || rel.split('/').any(is_hidden) || seen.contains(rel.as_str()) {
                    continue;
                }
                let of_dead = meta
                    .location
                    .filename()
                    .is_some_and(|n| dead_jobs.iter().any(|j| is_job_file(n, j)));
                if of_dead || (self.overwrite && meta.last_modified <= cutoff) {
                    stale.push(Stale {
                        path: meta.location,
                        of_dead,
                    });
                }
            }
        }
        self.log = Some(LogState {
            base: snap.version,
            visible,
            stale,
            dead_records,
        });
        Ok(self)
    }

    /// The jobs whose writer process is gone, and their records (PY-054).
    async fn dead_writers(&self, io: &IoContext) -> Result<(Vec<String>, Vec<Path>)> {
        let (mut jobs, mut records) = (Vec::new(), Vec::new());
        for meta in io.list(&self.store, &writers::log_dir(&self.dir)).await? {
            let Some(job) = writers::job_of(&meta.location) else {
                continue;
            };
            if job == self.job_uuid {
                continue;
            }
            // A record that cannot be read is not judged.
            let Ok(Some(body)) = io.get_object(&self.store, &meta.location).await else {
                continue;
            };
            if writers::is_dead(&body) {
                jobs.push(job.to_owned());
                records.push(meta.location);
            }
        }
        Ok((jobs, records))
    }

    /// Removes this write's record and the dead writers' (best effort: a record that stays is
    /// judged again by the next write).
    async fn drop_records(&self, io: &IoContext) {
        if self.log.is_none() {
            return;
        }
        let own = writers::record_path(&self.dir, &self.job_uuid);
        let dead = self.log.iter().flat_map(|l| l.dead_records.iter());
        for p in std::iter::once(&own).chain(dead) {
            self.clean_up(io, p).await;
        }
    }

    /// The age an unlogged file must have for an overwrite to sweep it.
    #[cfg(test)]
    pub(crate) fn with_grace(mut self, grace: chrono::Duration) -> Self {
        self.grace = grace;
        self
    }

    /// An append that another writer's commit overtook publishes only files that are still there: an
    /// overwrite sweeps unlogged files older than its grace, and an append that stayed uncommitted
    /// that long would otherwise list files that are gone. A file that vanishes after this check
    /// needs the sweep to run inside the window between the check and the publish; the sweep's one-hour grace
    /// is the real guard, this check only turns the rare late append into a refusal.
    async fn refuse_if_files_swept(
        &self,
        io: &IoContext,
        state: &LogState,
        add: &[AddedFile],
    ) -> Result<()> {
        let now = self.commit_log(io).snapshot().await?;
        if now.version == state.base {
            return Ok(());
        }
        // Concurrent HEADs, bounded: a large append that lost a race must not cost one request after another.
        // Only a missing file (`Ok(None)`) is a swept one; a failed request is its own error.
        for chunk in add.chunks(32) {
            let mut heads = Vec::with_capacity(chunk.len());
            for f in chunk {
                let path = Path::parse(format!("{}/{}", self.dir, f.path)).map_err(|e| {
                    crate::error::unsupported(format!("committed file names ({e})"))
                })?;
                heads.push(Box::pin(async move { io.head(&self.store, &path).await }));
            }
            for head in futures::future::join_all(heads).await {
                if head?.is_none() {
                    return Err(krishiv_common::error::KrishivConcurrentCommit {
                        root: format!("{}/{}", self.store, self.dir),
                        version: now
                            .version
                            .map_or_else(|| "0".to_owned(), |v| v.to_string()),
                    }
                    .into());
                }
            }
        }
        Ok(())
    }

    /// Records the caller's idempotency key (`krishiv.write.idempotencyKey`) in the commit: a
    /// log that already has a commit with the key makes this write a no-op at [`Self::commit`]
    /// (its files are deleted and no file is returned). Only a logged write can be deduplicated.
    #[must_use]
    pub fn with_idempotency_key(mut self, key: Option<String>) -> Self {
        // Boxed: the write sits in the statement futures, which are near their size limit.
        self.idempotency_key = key.map(String::into_boxed_str);
        self
    }

    fn commit_log<'a>(&self, io: &'a IoContext) -> CommitLog<'a> {
        CommitLog::new(
            io,
            self.store.clone(),
            self.dir.clone(),
            format!("{}/{}", self.store, self.dir),
        )
    }

    /// `path` relative to the root, `/`-separated.
    fn relative(&self, path: &Path) -> String {
        path.prefix_match(&self.dir)
            .map(|parts| {
                parts
                    .map(|p| p.as_ref().to_owned())
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .unwrap_or_default()
    }

    /// Records that a task attempt ran: the commit lists for orphans only
    /// when an attempt above 0 ran. Single-process writes (attempt 0 only)
    /// then skip the commit-time listing.
    pub fn note_attempt(&self, attempt: u32) {
        self.max_attempt.fetch_max(attempt, Ordering::Relaxed);
    }

    /// This write with a partitioned layout: an empty result writes no data
    /// file.
    #[must_use]
    pub fn partitioned(mut self, partitioned: bool) -> Self {
        self.partitioned = partitioned;
        self
    }

    /// This write, begun as a dynamic overwrite, replacing everything under `relative` (an
    /// escaped `col=value/...` directory below the root) and nothing else.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `relative` is no path.
    pub fn replacing_under(mut self, relative: &str) -> Result<Self> {
        let base = self.dir.as_ref();
        let full = if base.is_empty() {
            relative.to_owned()
        } else {
            format!("{base}/{relative}")
        };
        // Parsed, never joined: joining would encode Spark's `%`-escapes again.
        self.under = Some(
            Path::parse(&full)
                .map_err(|e| internal(format!("invalid partition path {full:?}: {e}")))?,
        );
        Ok(self)
    }

    /// The writer options of task `task` (no `maxRecordsPerFile`, no
    /// target size, unpartitioned: set them on the result).
    #[must_use]
    pub fn write_options(&self, task: u32) -> WriteOptions {
        WriteOptions {
            store: self.store.clone(),
            dir: self.dir.clone(),
            task,
            job_uuid: self.job_uuid.clone(),
            max_records_per_file: 0,
            target_file_bytes: 0,
            partition_by: Vec::new(),
            partition_names: Vec::new(),
            zone: Some(0),
            zone_name: None,
        }
    }

    /// Commits the write of `files` (all of them, from every committed
    /// task): an empty file of `schema` if there are none (none for a
    /// partitioned output, which Spark leaves without data files), then every
    /// object of this write no committed task listed (a failed or late
    /// attempt's files, or orphans) is deleted, then the old objects of an
    /// overwrite are deleted, then `_SUCCESS` is written. Returns the files
    /// of the output. Files listed twice (one task result
    /// reported twice) commit once. Retried attempts write under their own
    /// names (the attempt number is part of the job segment), so their files
    /// are swept as orphans unless a committed task lists them.
    ///
    /// # Errors
    /// Encode and store failures. A failure while deleting the old objects
    /// of an overwrite leaves some of them next to the new files.
    pub async fn commit(
        self,
        io: &IoContext,
        format: &dyn FileFormat,
        schema: SchemaRef,
        o: &FormatOptions,
        files: Vec<WrittenFileInfo>,
    ) -> Result<Vec<WrittenFileInfo>> {
        let max_attempt = self.max_attempt.load(Ordering::Relaxed);
        self.commit_with_attempts(io, format, schema, o, files, max_attempt)
            .await
    }

    /// [`Self::commit`], sweeping orphans only when `max_attempt > 0`: with
    /// no retried attempt no late or failed attempt file can exist on the
    /// success path (a failed task fails the write before the commit), so an
    /// append into many files skips the commit-time listing. Callers that
    /// ran tasks pass the highest attempt they started.
    ///
    /// # Errors
    /// Writing the empty file, deleting orphans, listing the files to replace,
    /// publishing, or removing replaced files fails, or a logged overwrite's commit
    /// is refused.
    pub async fn commit_with_attempts(
        self,
        io: &IoContext,
        format: &dyn FileFormat,
        schema: SchemaRef,
        o: &FormatOptions,
        files: Vec<WrittenFileInfo>,
        max_attempt: u32,
    ) -> Result<Vec<WrittenFileInfo>> {
        let mut files = files;
        if files.is_empty() && !self.partitioned {
            files.push(self.empty_file(io, format, schema, o).await?);
        }
        files = dedupe_by_path(files);
        // Never a file of this write, even if its job UUID was reused.
        let new: std::collections::HashSet<&Path> = files.iter().map(|f| &f.path).collect();
        let observed = self.max_attempt.load(Ordering::Relaxed).max(max_attempt);
        if observed > 0 {
            self.delete_orphans(io, &new).await?;
        }
        let listed = if let Some(under) = &self.under {
            io.list(&self.store, under)
                .await
                .map(|l| l.into_iter().map(|m| m.location).collect())
        } else if self.dynamic {
            self.dynamic_replaced(io, &files).await
        } else {
            Ok(self.replaced.clone())
        };
        let replaced = match listed {
            Ok(replaced) => replaced,
            Err(e) => {
                // Nothing is published yet, and the new files sit at their final paths: remove them
                // so that a reader never sees them beside the old files the overwrite did not replace.
                self.delete_new_files(io, &files).await;
                return Err(e);
            }
        };
        // A logged overwrite replaces only what its base snapshot shows: another writer's task files
        // (written, not yet committed) are never in it, so a concurrent append's files survive it. The unlogged-file sweep can still take an append's files older than
        // its grace; that append's commit is then refused (`refuse_if_files_swept`).
        // A static partition overwrite (`under`) empties its directory as Spark does: the hidden files
        // there (checksums, markers) go too, though the log never lists them (they stay out of its
        // `remove`). Other partitions' hidden files are never listed here.
        let mut hidden_under: Vec<Path> = Vec::new();
        let replaced: Vec<Path> = match &self.log {
            Some(state) => {
                let visible: std::collections::HashSet<&str> =
                    state.visible.iter().map(String::as_str).collect();
                let mut kept = Vec::new();
                for p in replaced {
                    let rel = self.relative(&p);
                    if visible.contains(rel.as_str()) {
                        kept.push(p);
                    } else if self.under.is_some() && is_old_hidden(&rel) {
                        hidden_under.push(p);
                    }
                }
                kept
            }
            None => replaced,
        };
        if let Some(state) = &self.log {
            // The entry exists before any old object is deleted: a reader
            // of the log never sees a file that is gone.
            let remove: Vec<String> = if self.overwrite {
                // A static overwrite replaces everything visible; a dynamic one only the files of
                // the partitions it wrote (`replaced`), and leaves the other partitions in the log.
                let mut r: std::collections::BTreeSet<String> = if self.dynamic {
                    std::collections::BTreeSet::new()
                } else {
                    state.visible.iter().cloned().collect()
                };
                r.extend(
                    replaced
                        .iter()
                        .filter(|p| !new.contains(p))
                        .map(|p| self.relative(p)),
                );
                r.into_iter().collect()
            } else {
                Vec::new()
            };
            let add: Vec<AddedFile> = files
                .iter()
                .map(|f| {
                    let rel = self.relative(&f.path);
                    AddedFile {
                        partition: partition_of(&rel),
                        path: rel,
                        size: f.size,
                        rows: f.rows,
                    }
                })
                .collect();
            let entry = LogEntry {
                query_id: self.job_uuid.clone(),
                write_id: self.job_uuid.clone(),
                job_uuid: self.job_uuid.clone(),
                mode: if self.overwrite {
                    CommitMode::Overwrite
                } else {
                    CommitMode::Append
                },
                add,
                remove,
                idempotency_key: self.idempotency_key.as_deref().map(str::to_owned),
            };
            if !self.overwrite {
                self.refuse_if_files_swept(io, state, &entry.add).await?;
            }
            if let Keyed::Replayed(version) =
                Box::pin(self.commit_log(io).commit_keyed(state.base, &entry)).await?
            {
                // The statement committed before: this attempt's files are all orphans.
                tracing::info!(
                    version,
                    "write skipped: its idempotency key is already committed"
                );
                self.delete_orphans(io, &std::collections::HashSet::new())
                    .await?;
                if self.overwrite {
                    // This attempt removed the marker the winner wrote (overlapping same-key writes):
                    // the data is complete, so put it back.
                    let marker = io
                        .put_object(
                            &self.store,
                            &self.dir.clone().join(SUCCESS_MARKER),
                            Bytes::new(),
                        )
                        .await;
                    after_publish(true, "restoring the success marker", marker)?;
                }
                self.drop_records(io).await;
                return Ok(Vec::new());
            }
        }
        // The (lazy) delete futures are built first: a stream mapping
        // through a borrowing closure makes this future unprovably `Send`
        // for callers that spawn it.
        // An append past the grace may have committed between the sweep's listing and now: the log
        // is read again and a stale file it lists is kept (this narrows the window to the deletes
        // themselves; the grace is what makes the remainder rare).
        // The entry is published: a failed re-read is maintenance, so the stale files are left for the
        // next overwrite instead of failing a write that is already visible.
        let committed_since: Option<std::collections::HashSet<String>> = match &self.log {
            Some(l) if !l.stale.is_empty() => match self.commit_log(io).snapshot().await {
                Ok(snapshot) => Some(snapshot.files.into_keys().collect()),
                Err(e) => {
                    after_publish(true, "reading the log before the stale sweep", Err(e))?;
                    None
                }
            },
            _ => Some(std::collections::HashSet::new()),
        };
        // A dynamic overwrite replaces only the partitions it wrote: an old unlogged file elsewhere
        // stays, as Spark 4.2.0 keeps it.
        let written = self.dynamic.then(|| self.written_dirs(&files));
        let swept: Vec<&Path> = match &committed_since {
            Some(committed) => self
                .log
                .as_ref()
                .map_or(&[][..], |l| l.stale.as_slice())
                .iter()
                .filter(|s| {
                    s.of_dead
                        || written
                            .as_ref()
                            .is_none_or(|dirs| s.path.parent().is_some_and(|d| dirs.contains(&d)))
                })
                .map(|s| &s.path)
                .filter(|p| !committed.contains(&self.relative(p)))
                .collect(),
            None => Vec::new(),
        };
        let deletes: Vec<_> = replaced
            .iter()
            .chain(swept)
            .chain(&hidden_under)
            .filter(|p| !new.contains(p))
            .map(|p| io.delete(&self.store, p))
            .collect();
        // With a log entry published the rows are durably visible: a failure of the old objects'
        // deletion or of the marker is maintenance, never a failed write (a retry of an append
        // would publish the same rows again under a new job id).
        let logged = self.log.is_some();
        let cleaned = futures::stream::iter(deletes)
            .buffer_unordered(PARALLEL_DELETES)
            .try_collect::<Vec<()>>()
            .await
            .map(|_| ());
        after_publish(logged, "deleting the replaced files", cleaned)?;
        let marker = io
            .put_object(
                &self.store,
                &self.dir.clone().join(SUCCESS_MARKER),
                Bytes::new(),
            )
            .await;
        after_publish(logged, "writing the success marker", marker)?;
        self.drop_records(io).await;
        Ok(files)
    }

    /// Deletes every object under the write's directory that looks like a
    /// file of this job but no committed task listed: the files of a failed
    /// or late attempt (attempt `k > 0` appends `_<k>` to the job-id
    /// segment, so they still contain the job UUID), or orphans. Files of
    /// other writes (other job UUIDs) and `_SUCCESS` are kept.
    async fn delete_orphans(
        &self,
        io: &IoContext,
        committed: &std::collections::HashSet<&Path>,
    ) -> Result<()> {
        let listed = io.list(&self.store, &self.dir).await?;
        let mut orphans = Vec::new();
        for meta in &listed {
            if committed.contains(&meta.location) {
                continue;
            }
            let Some(name) = meta.location.filename() else {
                continue;
            };
            // Data files of this write (`part-<task>-<job>-c<n>...`, or
            // `part-<task>-<job>_<attempt>-c<n>...` for a retry); `_SUCCESS`
            // and other writes' files never carry this job in that slot.
            // A bare `contains(job)` over-matches single-letter test jobs
            // (`part-` and `-c000` contain `a` and `c`), so match the job
            // segment anchored to its layout: after `part-<task>-` the name
            // starts with `<job>-c` or `<job>_<attempt>-c`.
            if is_job_file(name, &self.job_uuid) {
                orphans.push(meta.location.clone());
            }
        }
        let deletes: Vec<_> = orphans.iter().map(|p| io.delete(&self.store, p)).collect();
        futures::stream::iter(deletes)
            .buffer_unordered(PARALLEL_DELETES)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(())
    }

    /// The directory of each new file (its leaf partition) when it is
    /// strictly below the write's root. Only leaves are replaced: with
    /// `partitionBy(a, b)` a write of `a=1/b=2` leaves `a=1/b=3` alone,
    /// and the listing of a leaf holds its data files only.
    fn written_dirs(&self, files: &[WrittenFileInfo]) -> std::collections::BTreeSet<Path> {
        files
            .iter()
            .filter_map(|f| f.path.parent())
            .filter(|d| {
                *d != self.dir && (self.dir.as_ref().is_empty() || d.prefix_matches(&self.dir))
            })
            .collect()
    }

    /// Best effort: deletes the files this write produced, after a failure before anything is
    /// published. A delete that fails leaves the file to the next overwrite or orphan sweep.
    async fn delete_new_files(&self, io: &IoContext, files: &[WrittenFileInfo]) {
        let deletes: Vec<_> = files.iter().map(|f| self.clean_up(io, &f.path)).collect();
        futures::stream::iter(deletes)
            .buffer_unordered(PARALLEL_DELETES)
            .collect::<()>()
            .await;
    }

    /// Deletes an object the write no longer needs. The write goes on when that fails: the object
    /// stays on the store, so the failure is logged and counted (`cleanup_deletes_failed`).
    async fn clean_up(&self, io: &IoContext, path: &Path) {
        if let Err(e) = io.delete(&self.store, path).await {
            let cause = e.cause().map(ToString::to_string);
            tracing::warn!(error = %e, cause, %path, "could not delete a file while cleaning up");
            io.count(|c| &c.cleanup_deletes_failed, 1);
        }
    }

    /// The old objects a dynamic overwrite replaces: everything already
    /// under the partition directories `files` were written to (never the
    /// new files themselves). Computed from the task outputs at commit
    /// time, never by listing before the write.
    async fn dynamic_replaced(
        &self,
        io: &IoContext,
        files: &[WrittenFileInfo],
    ) -> Result<Vec<Path>> {
        let mut out = Vec::new();
        for dir in &self.written_dirs(files) {
            // A partition directory holds data files only; the write's own
            // `_SUCCESS` (at the root) is never listed here.
            let listed = io.list(&self.store, dir).await?;
            out.extend(listed.into_iter().map(|m| m.location));
        }
        Ok(out)
    }

    /// One file of `schema` without rows: Spark writes it so that the
    /// output keeps its schema.
    async fn empty_file(
        &self,
        io: &IoContext,
        format: &dyn FileFormat,
        schema: SchemaRef,
        o: &FormatOptions,
    ) -> Result<WrittenFileInfo> {
        let name = spark_file_name(0, &self.job_uuid, 0, &format.file_suffix(o));
        let path = self.dir.clone().join(name);
        let display = format!("{}/{path}", self.store);
        let seed = format!("{}/0/0", self.job_uuid);
        let mut encoder = format
            .writer(io, Arc::clone(&schema), &o.clone().with_write_seed(seed))
            .await
            .map_err(|e| e.into_error(&display))?;
        let mut bytes = BytesMut::new();
        while let Some(b) = encoder.take_bytes() {
            bytes.extend_from_slice(&b);
        }
        let done = encoder.finish().map_err(|e| e.into_error(&display))?;
        bytes.extend_from_slice(&done.tail);
        let size = bytes.len() as u64;
        io.put_object(&self.store, &path, bytes.freeze()).await?;
        Ok(WrittenFileInfo {
            path,
            size,
            rows: 0,
            statistics: done.statistics,
        })
    }
}

/// A path as Spark's messages show it: a local file is `file:/<path>` (a Hadoop `Path` with its
/// scheme), an object store `<scheme>://<bucket>/<key>`.
pub(crate) fn shown_path(store: &StoreId, dir: &Path) -> String {
    let store = store.to_string();
    if store == "file" {
        format!("file:/{dir}")
    } else {
        format!("{store}/{dir}")
    }
}

/// A storage failure while a write starts (`HEAD` or listing of its path) is a failed write, not
/// "Reading the file" (PY-075): `TASK_WRITE_FAILED` carrying the store's reason (the OS error) as its
/// cause. Any other error is returned as it is.
fn as_write_failure(
    e: krishiv_common::error::KrishivError,
    shown: &str,
) -> krishiv_common::error::KrishivError {
    if e.error_class() != krishiv_common::error::ErrorClass::KrishivObjectStoreRequestFailed {
        return e;
    }
    let reason = e
        .message_parameters()
        .iter()
        .find(|(k, _)| *k == "reason")
        .map(|(_, v)| v.clone());
    reason.map_or(e, |r| crate::error::write_failed(shown, &r))
}

/// Spark's hidden-name rule for one path component.
fn is_hidden(name: &str) -> bool {
    // The same rule as the reads' (`krishiv-exec` `hidden`), or adopted files would vanish from them.
    let exclude = name.starts_with('.')
        || (name.starts_with('_') && !name.contains('='))
        || name.ends_with("._COPYING_");
    exclude && !(name.starts_with("_common_metadata") || name.starts_with("_metadata"))
}

/// Whether the relative path is a hidden file of the old output a static overwrite removes: some
/// component is hidden, and it is not the commit log's own (`_krishiv_log/`). Parquet summary
/// files (`_metadata`, `_common_metadata`) go too: reads keep them, but Spark's overwrite deletes
/// the whole directory, and a summary of the old output would describe the wrong schema.
fn is_old_hidden(rel: &str) -> bool {
    let swept = |name: &str| {
        is_hidden(name) || name.starts_with("_common_metadata") || name.starts_with("_metadata")
    };
    !rel.is_empty() && rel.split('/').next() != Some(LOG_DIR) && rel.split('/').any(swept)
}

/// The `name=value` directories of the relative file path `rel`.
fn partition_of(rel: &str) -> Vec<(String, Option<String>)> {
    let mut parts: Vec<&str> = rel.split('/').collect();
    parts.pop();
    parts.into_iter().filter_map(crate::parse_segment).collect()
}

/// The outcome of a step after the commit point. In a logged write the entry is published, so a
/// failure is logged and the write still succeeds; without a log the step is part of the commit
/// and its failure fails the write.
fn after_publish(logged: bool, step: &str, outcome: Result<()>) -> Result<()> {
    match outcome {
        Err(e) if logged => {
            tracing::warn!(error = %e, step, "the write is committed; a step after the commit failed");
            Ok(())
        }
        other => other,
    }
}

/// Whether `name` is a data file of the write with job id `job`: anchored
/// to `part-<task>-<job>-c<n>` or `part-<task>-<job>_<attempt>-c<n>` (and
/// `.c<n>` for the files of a partitioned write), so a job id that is a
/// suffix of another write's (`"1"` vs `"job-1"`) never matches the other's
/// files.
fn is_job_file(name: &str, job: &str) -> bool {
    let Some(rest) = name.strip_prefix("part-") else {
        return false;
    };
    let Some(dash) = rest.find('-') else {
        return false;
    };
    let Some(after_job) = rest[dash + 1..].strip_prefix(job) else {
        return false;
    };
    // Optional `_<digits>` parts (the attempt, then a bucketed file's bucket id), then `-c<n>` or
    // `.c<n>`; the suffix check stays lenient so future suffixes still match.
    let mut after_attempt = after_job;
    let mut parts = 0;
    while let Some(after_underscore) = after_attempt.strip_prefix('_') {
        let digits = after_underscore
            .bytes()
            .take_while(u8::is_ascii_digit)
            .count();
        if digits == 0 || parts == 2 {
            return false;
        }
        after_attempt = &after_underscore[digits..];
        parts += 1;
    }
    after_attempt
        .strip_prefix("-c")
        .or_else(|| after_attempt.strip_prefix(".c"))
        .and_then(|after_c| after_c.chars().next())
        .is_some_and(|c| c.is_ascii_digit())
}

#[cfg(test)]
mod tests;
mod writers;

/// Files with repeated paths (one task result reported twice) commit once, in first-seen order.
fn dedupe_by_path(files: Vec<WrittenFileInfo>) -> Vec<WrittenFileInfo> {
    use std::collections::HashSet;
    let mut seen = HashSet::new();
    files
        .into_iter()
        .filter(|f| seen.insert(f.path.clone()))
        .collect()
}
