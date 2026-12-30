// SPDX-License-Identifier: Apache-2.0
//! The persisted query history (P3-T051): one compact profile per finished query, kept as Parquet files
//! under `krishiv.history.path` and bounded by `krishiv.history.maxBytes`.
//!
//! A query's end hands a [`HistoryEntry`] to [`ProfileHistory::record`], which only queues it. A writer
//! thread builds the profile JSON, groups entries into one file (a *segment*) and writes it after the
//! result stream has ended, so the query's critical path pays for a channel send. A failed write, a full
//! queue and a profile that does not serialize are counted ([`ProfileHistory::failures`]) and never fail
//! the query.
//!
//! A segment is `history-<first finish, ms, 13 digits>-<writer id>-<seq, 6 digits>.parquet` (the writer id keeps
//! two engines on one directory from naming the same file), written to a temporary
//! name and renamed, so a reader never sees half a file. Retention is by whole segments, oldest first,
//! until the directory is within the byte bound; the newest segment is always kept.
//!
//! Schema (v1; a reader takes the columns it knows by name, so a later optional column loads under it):
//! `query_id`, `finished_at_ms`, `state`, `error_class`, `principal`, `sql`, `duration_ns`,
//! `profile_version`, `profile_minor`, `profile` (the versioned profile JSON of `krishiv-exec`).
//! `sql` is the statement text as the session redacted it for credentials (ADR 0038), and with
//! `krishiv.history.literals = mask` (the default) every literal in it and in the profile's plan lines is `?`.
//! The profile's `scans` member (minor 6) names the tables a query read and the columns it compared with values,
//! with the table statistics known at planning: the partition advisor's input (T025).
//! The profile has no result data. A file carries `krishiv.history.schema_version` in its Parquet metadata;
//! a reader skips a file of a later major version, so a store written by a newer build never misreads.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TryRecvError, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::{InternalError, KrishivError, KrishivInvalidConfigValue};
use krishiv_exec::QueryMetrics;
use krishiv_exec::planner::PhysicalPlan;
use krishiv_exec::profile::{PROFILE_MINOR, PROFILE_VERSION, ProfileIdentity, QueryProfile};
use parquet::arrow::ArrowWriter;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;

/// Entries the queue holds before [`ProfileHistory::record`] drops one (and counts it).
const QUEUE: usize = 1024;
/// The most rows one segment holds.
const SEGMENT_ROWS: usize = 256;
/// How long the writer waits for more entries before it writes what it has.
const LINGER: Duration = Duration::from_millis(500);
/// The file name prefix and extension of a segment.
const PREFIX: &str = "history-";
const SUFFIX: &str = ".parquet";
/// The segment schema's major version and the Parquet metadata key that carries it.
pub(crate) const SCHEMA_VERSION: u32 = 1;
const VERSION_KEY: &str = "krishiv.history.schema_version";
/// The most bytes of statement text one row keeps.
const SQL_MAX: usize = 4096;

/// What a query leaves behind when it ends.
pub(crate) struct HistoryEntry {
    pub(crate) query_id: String,
    pub(crate) finished_at_ms: i64,
    pub(crate) state: &'static str,
    pub(crate) error_class: Option<String>,
    pub(crate) sql: Option<String>,
    pub(crate) detailed: bool,
    pub(crate) duration_ns: i64,
    pub(crate) plan: PhysicalPlan,
    pub(crate) metrics: QueryMetrics,
    pub(crate) identity: ProfileIdentity,
    pub(crate) trace: Option<serde_json::Value>,
    /// The tables it scanned, with the statistics known when it was planned (the advisor's input, T025).
    pub(crate) scans: Vec<krishiv_exec::profile::ProfileScan>,
    /// The advisor's hints (minor 7 of the profile).
    pub(crate) hints: Vec<krishiv_exec::profile::Hint>,
    /// `system.queries.planning_ns` of the query (minor 8 of the profile).
    pub(crate) planning_ns: Option<u64>,
}

/// Where a file write's entry waits for its commit: the query ends before the commit does, and a commit that
/// fails is the write's outcome, so the entry is recorded once the write has settled.
#[derive(Default)]
pub(crate) struct HistoryHold(Mutex<HoldState>);

#[derive(Default)]
enum HoldState {
    /// The query has not ended.
    #[default]
    Waiting,
    /// The query ended; its entry waits for the write's outcome.
    Held(Box<HistoryEntry>),
    /// The write is settled: a late entry is recorded as it comes.
    Settled,
}

impl HistoryHold {
    /// Holds `entry` until [`Self::settle`], or records it now when the write already settled.
    pub(crate) fn offer(&self, entry: HistoryEntry, store: &ProfileHistory) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*state, HoldState::Settled) {
            drop(state);
            store.record(entry);
        } else {
            *state = HoldState::Held(Box::new(entry));
        }
    }

    /// Records the held entry as `cancelled`, unless the write already settled: the write's future was dropped.
    fn settle_cancelled(&self, store: &ProfileHistory) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let held = std::mem::replace(&mut *state, HoldState::Settled);
        drop(state);
        if let HoldState::Held(mut entry) = held {
            entry.state = "cancelled";
            store.record(*entry);
        }
    }

    /// Records the held entry with the write's final outcome (`error` set when it failed).
    pub(crate) fn settle(&self, error: Option<&KrishivError>, store: &ProfileHistory) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let held = std::mem::replace(&mut *state, HoldState::Settled);
        drop(state);
        if let HoldState::Held(mut entry) = held {
            if let Some(error) = error {
                let (status, class) = krishiv_exec::Status::from_error(Some(error));
                entry.state = match status {
                    krishiv_exec::Status::Succeeded => "finished",
                    krishiv_exec::Status::Failed => "failed",
                    krishiv_exec::Status::Cancelled => "cancelled",
                    krishiv_exec::Status::Denied => "denied",
                };
                entry.error_class = class;
            }
            store.record(*entry);
        }
    }
}

/// Settles a [`HistoryHold`] as `cancelled` when dropped unsettled: a write whose future is dropped
/// never reaches its own settle call, and its held entry would vanish.
pub(crate) struct HoldGuard {
    hold: Arc<HistoryHold>,
    store: Option<Arc<ProfileHistory>>,
}

impl HoldGuard {
    pub(crate) fn new(hold: Arc<HistoryHold>, store: Option<Arc<ProfileHistory>>) -> Self {
        Self { hold, store }
    }

    /// Records the held entry with the write's final outcome and disarms the guard's drop.
    pub(crate) fn settle(&self, error: Option<&KrishivError>) {
        if let Some(store) = &self.store {
            self.hold.settle(error, store);
        }
    }
}

impl Drop for HoldGuard {
    fn drop(&mut self) {
        if let Some(store) = &self.store {
            self.hold.settle_cancelled(store);
        }
    }
}

/// A profile read back from the store.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoredProfile {
    /// The query's id in `system.queries`.
    pub query_id: String,
    /// When the query ended, in milliseconds since the Unix epoch.
    pub finished_at_ms: i64,
    /// `finished`, `failed`, `cancelled` or `denied`.
    pub state: String,
    /// The Spark error class of a failed query.
    pub error_class: Option<String>,
    /// The principal that ran it.
    pub principal: String,
    /// The statement, redacted as `system.queries` shows it.
    pub sql: Option<String>,
    /// Wall time, in nanoseconds.
    pub duration_ns: i64,
    /// The profile document's major version.
    pub profile_version: i64,
    /// The profile document's minor version.
    pub profile_minor: i64,
    /// The profile document (`krishiv.query-profile` JSON), as [`QueryProfile::from_json`] reads it.
    pub profile: String,
}

/// The writer side: a bounded queue to the thread that writes segments.
pub(crate) struct ProfileHistory {
    dir: PathBuf,
    tx: Mutex<Option<SyncSender<Msg>>>,
    failures: Arc<AtomicU64>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

enum Msg {
    Entry(Box<HistoryEntry>),
    /// Write what is queued, then answer.
    #[cfg_attr(not(test), expect(dead_code, reason = "tests flush the writer"))]
    Flush(SyncSender<()>),
}

impl std::fmt::Debug for ProfileHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProfileHistory")
            .field("failures", &self.failures())
            .finish_non_exhaustive()
    }
}

impl ProfileHistory {
    /// Opens the store at `dir` (created if missing) and starts its writer.
    ///
    /// # Errors
    /// The directory cannot be created.
    pub(crate) fn open(dir: &Path, max_bytes: u64, mask: bool) -> Result<Self, KrishivError> {
        std::fs::create_dir_all(dir).map_err(|e| {
            KrishivError::from(KrishivInvalidConfigValue {
                value: format!("'{}'", dir.display()),
                key: "\"krishiv.history.path\"".to_owned(),
                reason: format!("the directory cannot be created: {e}"),
            })
        })?;
        let (tx, rx) = sync_channel(QUEUE);
        let failures = Arc::new(AtomicU64::new(0));
        let writer = Writer {
            dir: dir.to_owned(),
            max_bytes,
            failures: Arc::clone(&failures),
            seq: 0,
            id: writer_id(),
            mask,
        };
        let thread = std::thread::Builder::new()
            .name("krishiv-history".to_owned())
            .spawn(move || writer.run(&rx))
            .map_err(|e| internal(format!("cannot start the history writer: {e}")))?;
        Ok(Self {
            dir: dir.to_owned(),
            tx: Mutex::new(Some(tx)),
            failures,
            thread: Mutex::new(Some(thread)),
        })
    }

    /// The directory of the segments.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// Queues `entry`; a full queue drops it and counts a failure.
    pub(crate) fn record(&self, entry: HistoryEntry) {
        let tx = self.tx.lock().unwrap_or_else(PoisonError::into_inner);
        let sent = tx
            .as_ref()
            .is_some_and(|tx| tx.try_send(Msg::Entry(Box::new(entry))).is_ok());
        if !sent {
            self.failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Entries that did not reach a file: queue full, serialization or write failures.
    pub(crate) fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// Waits until everything queued so far is on disk.
    #[cfg(test)]
    pub(crate) fn flush(&self) {
        let (done_tx, done_rx) = sync_channel(1);
        let sent = {
            let tx = self.tx.lock().unwrap_or_else(PoisonError::into_inner);
            tx.as_ref()
                .is_some_and(|tx| tx.send(Msg::Flush(done_tx)).is_ok())
        };
        if sent {
            let _ = done_rx.recv();
        }
    }
}

impl Drop for ProfileHistory {
    fn drop(&mut self) {
        // Closing the channel makes the writer write its last segment and end.
        drop(
            self.tx
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        let thread = self
            .thread
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }
}

struct Writer {
    dir: PathBuf,
    max_bytes: u64,
    failures: Arc<AtomicU64>,
    seq: u64,
    /// Names this writer's files, unique among the engines on one directory.
    id: String,
    mask: bool,
}

impl Writer {
    fn run(mut self, rx: &Receiver<Msg>) {
        let mut rows: Vec<StoredProfile> = Vec::new();
        // When the oldest buffered row entered: the flush is due LINGER after it, however often later rows arrive.
        let mut since: Option<std::time::Instant> = None;
        loop {
            if rows.is_empty() {
                since = None;
            }
            let msg = match since {
                None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
                Some(t) => rx.recv_timeout(LINGER.saturating_sub(t.elapsed())),
            };
            if since.is_none() && matches!(msg, Ok(Msg::Entry(_))) {
                since = Some(std::time::Instant::now());
            }
            match msg {
                Ok(Msg::Entry(entry)) => {
                    match stored(*entry, self.mask) {
                        Some(row) => rows.push(row),
                        None => {
                            self.failures.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    // Take what is already queued, up to a segment.
                    while rows.len() < SEGMENT_ROWS {
                        match rx.try_recv() {
                            Ok(Msg::Entry(e)) => match stored(*e, self.mask) {
                                Some(row) => rows.push(row),
                                None => {
                                    self.failures.fetch_add(1, Ordering::Relaxed);
                                }
                            },
                            Ok(Msg::Flush(done)) => {
                                self.write(&mut rows);
                                let _ = done.send(());
                            }
                            Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
                        }
                    }
                    if rows.len() >= SEGMENT_ROWS {
                        self.write(&mut rows);
                    }
                }
                Ok(Msg::Flush(done)) => {
                    self.write(&mut rows);
                    let _ = done.send(());
                }
                Err(RecvTimeoutError::Timeout) => self.write(&mut rows),
                Err(RecvTimeoutError::Disconnected) => {
                    self.write(&mut rows);
                    return;
                }
            }
        }
    }

    /// Writes `rows` as one segment and applies the byte bound; a failure counts one per row.
    fn write(&mut self, rows: &mut Vec<StoredProfile>) {
        if rows.is_empty() {
            return;
        }
        let taken = std::mem::take(rows);
        self.seq += 1;
        let first = taken.iter().map(|r| r.finished_at_ms).min().unwrap_or(0);
        let name = format!("{PREFIX}{first:013}-{}-{:06}{SUFFIX}", self.id, self.seq);
        if write_segment(&self.dir, &name, &taken).is_err() {
            self.failures
                .fetch_add(taken.len() as u64, Ordering::Relaxed);
            return;
        }
        // A failed trim leaves the store over its bound until the next write tries again.
        let _ = trim(&self.dir, self.max_bytes);
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The hints a stored profile keeps: those of a finished query only.
fn kept_hints(
    state: &str,
    hints: Vec<krishiv_exec::profile::Hint>,
) -> Vec<krishiv_exec::profile::Hint> {
    if state == "finished" {
        hints
    } else {
        Vec::new()
    }
}

fn stored(e: HistoryEntry, mask: bool) -> Option<StoredProfile> {
    let mut profile = QueryProfile::new(&e.plan, e.metrics, e.detailed);
    profile.trace = e.trace;
    profile.identity = Some(e.identity.clone());
    profile.scans = e.scans;
    profile.planning_ns = e.planning_ns;
    // `system.queries.hints` shows succeeded queries only; a failed, cancelled or denied one keeps none.
    profile.hints = kept_hints(e.state, e.hints);
    let mut sql = e.sql;
    if mask {
        // A literal's text reaches the plan through any name: a generated output name (`SELECT 'x'` is named
        // `x`), a view's inlined definition, a grouping key, a partition or sort name, printed with or without an
        // alias marker. No scan finds every such name, so the arguments of every node are dropped: the operator
        // tree and the metrics remain.
        blank_details(&mut profile.plan);
        // A join key's text can carry a literal (`l_partkey + 7`): the facts keep the key's position, not its
        // text, and a hint names a key by its position, so the hints are stored as `EXPLAIN ANALYZE` shows them.
        sql = sql.map(|t| krishiv_sql::mask_literals(&t));
    }
    let sql = sql.map(|t| cut(t, SQL_MAX));
    Some(StoredProfile {
        query_id: e.query_id,
        finished_at_ms: e.finished_at_ms,
        state: e.state.to_owned(),
        error_class: e.error_class,
        principal: e.identity.principal,
        sql,
        duration_ns: e.duration_ns,
        profile_version: i64::try_from(PROFILE_VERSION).ok()?,
        profile_minor: i64::try_from(PROFILE_MINOR).ok()?,
        profile: profile.to_json(),
    })
}

/// Replaces the argument text of every node with `?`.
pub(crate) fn blank_details(node: &mut krishiv_exec::profile::ProfileNode) {
    node.detail = "?".to_owned();
    if let Some(facts) = &mut node.facts {
        for gap in &mut Arc::make_mut(facts).filter_gaps {
            gap.probe_key = "?".to_owned();
        }
    }
    for child in &mut node.children {
        blank_details(child);
    }
}

/// `text` cut to at most `max` bytes at a character boundary.
fn cut(mut text: String, max: usize) -> String {
    if text.len() > max {
        let mut end = max;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

/// A name for one writer: the process, the moment it opened and a process-wide count, so no two writers on a
/// directory share one, even two opened in the same clock tick.
fn writer_id() -> String {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "{:x}{nanos:x}{:x}",
        std::process::id(),
        COUNT.fetch_add(1, Ordering::Relaxed)
    )
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("query_id", DataType::Utf8, false),
        Field::new("finished_at_ms", DataType::Int64, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("error_class", DataType::Utf8, true),
        Field::new("principal", DataType::Utf8, false),
        Field::new("sql", DataType::Utf8, true),
        Field::new("duration_ns", DataType::Int64, false),
        Field::new("profile_version", DataType::Int64, false),
        Field::new("profile_minor", DataType::Int64, false),
        Field::new("profile", DataType::Utf8, false),
    ]))
}

fn write_segment(dir: &Path, name: &str, rows: &[StoredProfile]) -> Result<(), String> {
    let strings = |f: &dyn Fn(&StoredProfile) -> Option<&str>| -> ArrayRef {
        Arc::new(rows.iter().map(f).collect::<StringArray>())
    };
    let ints = |f: &dyn Fn(&StoredProfile) -> i64| -> ArrayRef {
        Arc::new(rows.iter().map(f).collect::<Int64Array>())
    };
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            strings(&|r| Some(&r.query_id)),
            ints(&|r| r.finished_at_ms),
            strings(&|r| Some(&r.state)),
            strings(&|r| r.error_class.as_deref()),
            strings(&|r| Some(&r.principal)),
            strings(&|r| r.sql.as_deref()),
            ints(&|r| r.duration_ns),
            ints(&|r| r.profile_version),
            ints(&|r| r.profile_minor),
            strings(&|r| Some(&r.profile)),
        ],
    )
    .map_err(|e| e.to_string())?;
    let tmp = dir.join(format!(".{name}.tmp"));
    let file = File::create(&tmp).map_err(|e| e.to_string())?;
    // Any failure below removes the temporary file: it is outside `list_segments`, so nothing else would.
    let written = (|| {
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                VERSION_KEY.to_owned(),
                SCHEMA_VERSION.to_string(),
            )]))
            .build();
        let mut writer =
            ArrowWriter::try_new(file, schema(), Some(props)).map_err(|e| e.to_string())?;
        writer.write(&batch).map_err(|e| e.to_string())?;
        writer.close().map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, dir.join(name)).map_err(|e| e.to_string())
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

/// The size of the segment file at `path`; `None` when it is gone (another engine trimmed it) or is not a regular file
/// (a link is never followed, so its target's size is never counted and a loop cannot fail the listing).
fn segment_len(path: &Path) -> std::io::Result<Option<u64>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(meta.len())),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The segments of `dir`, oldest first, with their sizes.
fn list_segments(dir: &Path) -> std::io::Result<Vec<(PathBuf, u64)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(PREFIX) && name.ends_with(SUFFIX) {
            // Another engine's trim can remove a segment after the listing: it is gone, not an error.
            let path = entry.path();
            if let Some(len) = segment_len(&path)? {
                out.push((path, len));
            }
        }
    }
    // The name leads with the first finish time and ends with a sequence number.
    out.sort();
    Ok(out)
}

/// Removes the oldest segments while the directory is over `max_bytes`; the newest stays.
fn trim(dir: &Path, max_bytes: u64) -> std::io::Result<()> {
    trim_listed(&list_segments(dir)?, max_bytes)
}

/// [`trim`] over a listing already taken: the segments may be gone by now (another engine's trim), which is fine.
fn trim_listed(segments: &[(PathBuf, u64)], max_bytes: u64) -> std::io::Result<()> {
    let mut total: u64 = segments.iter().map(|(_, n)| n).sum();
    for (path, size) in segments.iter().take(segments.len().saturating_sub(1)) {
        if total <= max_bytes {
            break;
        }
        match std::fs::remove_file(path) {
            Ok(()) => {}
            // Another engine on the directory trimmed it first.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        total -= size;
    }
    Ok(())
}

/// Reads every stored profile under `dir`, oldest first. A file that does not read is skipped, as a
/// crash can leave one. Works with no engine running: this is what an offline viewer calls.
///
/// # Errors
/// The directory cannot be read.
pub fn read_history(dir: &Path) -> Result<Vec<StoredProfile>, KrishivError> {
    let segments =
        list_segments(dir).map_err(|e| internal(format!("history {}: {e}", dir.display())))?;
    let mut out = Vec::new();
    for (path, _) in segments {
        if let Ok(rows) = read_segment(&path) {
            out.extend(rows);
        }
    }
    out.sort_by_key(|r| r.finished_at_ms);
    Ok(out)
}

/// The newest stored profile of `query_id` under `dir`, `None` when the store holds none. Segments are read
/// newest first. A segment is named by its first finish time, so when several engines write to one directory an
/// earlier-named segment can hold a later finish: after a match, an older segment is still a candidate, but only
/// when its footer says it holds a finish later than the match, so a query that ended recently costs one segment
/// and the footers of the others. Only the id and finish-time columns of a segment are read to find the row; the
/// profile documents of a segment that does not name the query are never read, so a miss costs the two small
/// columns of each segment. Of two profiles with one finish time, the one in the later-named segment is returned.
/// A file that does not read is skipped, as in [`read_history`].
///
/// # Errors
/// The directory cannot be read.
pub(crate) fn read_stored(
    dir: &Path,
    query_id: &str,
) -> Result<Option<StoredProfile>, KrishivError> {
    let segments =
        list_segments(dir).map_err(|e| internal(format!("history {}: {e}", dir.display())))?;
    let mut newest: Option<StoredProfile> = None;
    for (path, _) in segments.iter().rev() {
        let after = newest.as_ref().map(|p| p.finished_at_ms);
        if let Ok(Some(found)) = find_in_segment(path, query_id, after) {
            newest = Some(found);
        }
    }
    Ok(newest)
}

/// The latest finish time in a segment, from its footer statistics; `None` when a row group carries none.
fn last_finish(builder: &ParquetRecordBatchReaderBuilder<File>) -> Option<i64> {
    let mut last = None;
    for group in builder.metadata().row_groups() {
        let column = group
            .columns()
            .iter()
            .find(|c| c.column_path().string() == "finished_at_ms")?;
        let Some(Statistics::Int64(stats)) = column.statistics() else {
            return None;
        };
        let max = *stats.max_opt()?;
        last = Some(last.map_or(max, |l: i64| l.max(max)));
    }
    last
}

/// A reader of the segment at `path`, refused when a later major version wrote it.
fn open_segment(path: &Path) -> Result<ParquetRecordBatchReaderBuilder<File>, String> {
    let file = File::open(path).map_err(|e| e.to_string())?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| e.to_string())?;
    // A file without the key is the first v1; one of a later major version is not this build's to read.
    let version = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == VERSION_KEY))
        .and_then(|k| k.value.as_deref()?.parse::<u32>().ok())
        .unwrap_or(1);
    if version > SCHEMA_VERSION {
        return Err(format!(
            "history schema version {version} is newer than {SCHEMA_VERSION}"
        ));
    }
    Ok(builder)
}

/// The row of `query_id` with the latest finish in the segment at `path`, `None` when that finish is not later
/// than `after`. A segment whose footer says it ends at or before `after` is not read further. The first pass
/// reads the `query_id` and `finished_at_ms` columns alone; the second reads that one row.
fn find_in_segment(
    path: &Path,
    query_id: &str,
    after: Option<i64>,
) -> Result<Option<StoredProfile>, String> {
    let builder = open_segment(path)?;
    if let (Some(after), Some(last)) = (after, last_finish(&builder))
        && last <= after
    {
        return Ok(None);
    }
    let ids = ProjectionMask::columns(builder.parquet_schema(), ["query_id", "finished_at_ms"]);
    // The rows of each row group, to turn the row found into its group and its place there.
    let group_rows: Vec<usize> = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|g| usize::try_from(g.num_rows()).unwrap_or(0))
        .collect();
    let reader = builder
        .with_projection(ids)
        .build()
        .map_err(|e| e.to_string())?;
    // (finish time, row in the file) of the newest match; of two with one finish time, the later row.
    let mut newest: Option<(i64, usize)> = None;
    let mut seen = 0;
    for batch in reader {
        let batch = batch.map_err(|e| e.to_string())?;
        let (Some(id), Some(at)) = (
            batch
                .column_by_name("query_id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            batch
                .column_by_name("finished_at_ms")
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>()),
        ) else {
            return Err("a required column is missing".to_owned());
        };
        for i in 0..batch.num_rows() {
            if id.value(i) == query_id && newest.is_none_or(|(best, _)| at.value(i) >= best) {
                newest = Some((at.value(i), seen + i));
            }
        }
        seen += batch.num_rows();
    }
    let Some((at, mut row)) = newest else {
        return Ok(None);
    };
    if after.is_some_and(|after| at <= after) {
        return Ok(None);
    }
    let mut group = 0;
    while group < group_rows.len() && row >= group_rows[group] {
        row -= group_rows[group];
        group += 1;
    }
    let reader = open_segment(path)?
        .with_row_groups(vec![group])
        .with_row_selection(RowSelection::from(vec![
            RowSelector::skip(row),
            RowSelector::select(1),
        ]))
        .build()
        .map_err(|e| e.to_string())?;
    let mut found = Vec::new();
    for batch in reader {
        rows_of(&batch.map_err(|e| e.to_string())?, &mut found)?;
    }
    Ok(found.pop())
}

fn read_segment(path: &Path) -> Result<Vec<StoredProfile>, String> {
    let reader = open_segment(path)?.build().map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for batch in reader {
        rows_of(&batch.map_err(|e| e.to_string())?, &mut out)?;
    }
    Ok(out)
}

/// Appends the stored profiles of `batch` (every column of a segment) to `out`.
fn rows_of(batch: &RecordBatch, out: &mut Vec<StoredProfile>) -> Result<(), String> {
    let text = |name: &str| -> Option<&StringArray> {
        batch.column_by_name(name)?.as_any().downcast_ref()
    };
    let int =
        |name: &str| -> Option<&Int64Array> { batch.column_by_name(name)?.as_any().downcast_ref() };
    let (Some(id), Some(at), Some(state), Some(principal), Some(profile)) = (
        text("query_id"),
        int("finished_at_ms"),
        text("state"),
        text("principal"),
        text("profile"),
    ) else {
        return Err("a required column is missing".to_owned());
    };
    let (error_class, sql) = (text("error_class"), text("sql"));
    let (duration, version, minor) = (
        int("duration_ns"),
        int("profile_version"),
        int("profile_minor"),
    );
    let opt = |a: Option<&StringArray>, i: usize| {
        a.filter(|a| a.is_valid(i)).map(|a| a.value(i).to_owned())
    };
    for i in 0..batch.num_rows() {
        out.push(StoredProfile {
            query_id: id.value(i).to_owned(),
            finished_at_ms: at.value(i),
            state: state.value(i).to_owned(),
            error_class: opt(error_class, i),
            principal: principal.value(i).to_owned(),
            sql: opt(sql, i),
            duration_ns: duration.map_or(0, |a| a.value(i)),
            // A file from before the minor column: the first v1.
            profile_version: version.map_or(1, |a| a.value(i)),
            profile_minor: minor.map_or(0, |a| a.value(i)),
            profile: profile.value(i).to_owned(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
