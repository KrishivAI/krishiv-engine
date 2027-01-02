// SPDX-License-Identifier: Apache-2.0
//! The Iceberg streaming source (P4-T022, S0 §6.1), shaped after iceberg-spark's micro-batch
//! stream: one logical split; the offset is `{"version":1,"snapshot_id":S,"position":N,
//! "scan_all_files":B}`. A start with `scan_all_files` reads every data file of snapshot `S`
//! (path order), then each later snapshot's added files; a snapshot-less table starts at
//! `snapshot_id = -1`. `replace` snapshots are skipped, `delete` and `overwrite` snapshots refuse
//! unless `streaming-skip-delete-snapshots` / `streaming-skip-overwrite-snapshots`. The one
//! snapshot a start reads whole is a read of the table's state, not a change, so its operation
//! is not checked (iceberg-spark, which reads only that snapshot's added files, refuses it
//! there too). Each data
//! file is one read unit, read through the provider's delete-aware scan of the snapshot that
//! holds it. The caller runs the scans ([`ScanRunner`]) and says how to reload the table.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use iceberg::spec::Operation;
use krishiv_common::config::Config;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivUnsupportedFeature,
};
use krishiv_exec::planner::TableProvider;
use krishiv_exec::{ScanPushdowns, Source};
use krishiv_io::ColumnPath;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use serde::{Deserialize, Serialize};

use super::changelog::rows::open_under;
use super::table::IcebergTable;
use super::write::retype;
use crate::plan::{EntryStatus, TableSnapshot, VersionSpec};

const SPLIT: &str = "0";
const VERSION: u16 = 1;
/// The position of an offset that waits after its snapshot: `stream-from-timestamp` is later than
/// everything committed, so nothing of that snapshot is read.
const WAITING: u64 = u64::MAX;
const FORMAT: &str = "iceberg";
/// The options that let a scan pass over a file it cannot read, off for a stream.
const READ_EVERY_FILE: [&str; 2] = [
    "spark.sql.files.ignoreCorruptFiles",
    "spark.sql.files.ignoreMissingFiles",
];

/// Runs a scan and returns its batches.
pub type ScanRunner = Arc<
    dyn Fn(
            Arc<dyn Source>,
        ) -> BoxFuture<
            'static,
            krishiv_exec::Result<BoxStream<'static, krishiv_exec::Result<Batch>>>,
        > + Send
        + Sync,
>;

/// Loads the table again, to see snapshots committed since.
pub type TableLoader =
    Arc<dyn Fn() -> BoxFuture<'static, Result<IcebergTable, KrishivError>> + Send + Sync>;

/// The source's options, with iceberg-spark's names.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IcebergStreamOptions {
    /// `stream-from-timestamp`: start at the oldest snapshot committed at or after this time (ms).
    pub from_timestamp_ms: Option<i64>,
    /// `streaming-skip-delete-snapshots`: pass over a `delete` snapshot and go on with the next
    /// one; the deleted rows are not taken back from earlier batches. Without it the query fails.
    pub skip_delete: bool,
    /// `streaming-skip-overwrite-snapshots`: pass over an `overwrite` snapshot, so the rows it
    /// added or rewrote are never read. Without it the query fails.
    pub skip_overwrite: bool,
    /// `streaming-max-files-per-micro-batch`.
    pub max_files: Option<u64>,
    /// `streaming-max-rows-per-micro-batch`.
    pub max_rows: Option<u64>,
}

impl IcebergStreamOptions {
    /// Parses the options.
    ///
    /// # Errors
    /// `INVALID_FORMAT_OPTION_VALUE` for a value that does not parse.
    pub fn parse(options: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        fn num<T: std::str::FromStr>(
            o: &BTreeMap<String, String>,
            key: &str,
        ) -> Result<Option<T>, KrishivError> {
            o.get(key)
                .map(|v| {
                    v.trim().parse::<T>().map_err(|_| {
                        KrishivInvalidFormatOptionValue {
                            value: format!("'{v}'"),
                            option: format!("\"{key}\""),
                            format: format!("\"{FORMAT}\""),
                            reason: "expected a number".to_owned(),
                        }
                        .into()
                    })
                })
                .transpose()
        }
        let flag = |key: &str| {
            options
                .get(key)
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        };
        Ok(Self {
            from_timestamp_ms: num(options, "stream-from-timestamp")?,
            skip_delete: flag("streaming-skip-delete-snapshots"),
            skip_overwrite: flag("streaming-skip-overwrite-snapshots"),
            max_files: num(options, "streaming-max-files-per-micro-batch")?,
            max_rows: num(options, "streaming-max-rows-per-micro-batch")?,
        })
    }

    /// The limits of a micro-batch as Spark prints them, for the warning of a trigger that ignores
    /// them; `None` without one.
    #[must_use]
    pub fn read_limit(&self) -> Option<String> {
        let files = self.max_files.map(|n| format!("MaxFiles: {n}"));
        let rows = self.max_rows.map(|n| format!("MaxRows: {n}"));
        let limits: Vec<String> = files.into_iter().chain(rows).collect();
        (!limits.is_empty()).then(|| limits.join(", "))
    }
}

/// The source's offset, as iceberg-spark's `StreamingOffset` renders it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergOffset {
    /// Offset format version.
    pub version: u32,
    /// The snapshot; `-1` before the table has one.
    pub snapshot_id: i64,
    /// Files of that snapshot already read.
    pub position: u64,
    /// Whether the snapshot is read whole (the start) or by its added files.
    pub scan_all_files: bool,
}

impl IcebergOffset {
    const START: Self = Self {
        version: 1,
        snapshot_id: -1,
        position: 0,
        scan_all_files: false,
    };

    fn encode(&self) -> Result<SourceOffset, KrishivError> {
        let bytes = serde_json::to_vec(self).map_err(|e| internal(format!("an offset: {e}")))?;
        Ok(SourceOffset::new(VERSION, &bytes))
    }

    fn decode(offset: &SourceOffset) -> Result<Self, KrishivError> {
        if offset.version > VERSION {
            return Err(internal(format!(
                "an Iceberg source offset of version {} is newer than {VERSION}",
                offset.version
            )));
        }
        let parsed: Self = serde_json::from_slice(&offset.bytes)
            .map_err(|e| internal(format!("an Iceberg source offset: {e}")))?;
        if parsed.version != Self::START.version {
            return Err(internal(format!(
                "an Iceberg offset of version {} is not supported",
                parsed.version
            )));
        }
        Ok(parsed)
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// One data file to read.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    snapshot_id: i64,
    scan_all: bool,
    /// Index within the snapshot's files for this kind of read.
    index: u64,
    path: String,
    size: u64,
    rows: u64,
}

#[derive(Serialize, Deserialize)]
struct Descriptor {
    snapshot_id: i64,
    scan_all: bool,
    index: u64,
    path: String,
}

enum Until<'a> {
    Limit(&'a ReadLimit, &'a IcebergStreamOptions),
    /// As `Limit`, and never past the offset.
    LimitTo(&'a ReadLimit, &'a IcebergStreamOptions, &'a IcebergOffset),
    Offset(&'a IcebergOffset),
    All,
}

impl<'a> Until<'a> {
    /// The offset the walk may not pass.
    fn end(&self) -> Option<&'a IcebergOffset> {
        match self {
            Self::LimitTo(_, _, to) | Self::Offset(to) => Some(to),
            Self::Limit(..) | Self::All => None,
        }
    }
}

/// Running totals of a cut.
struct Budget {
    files: u64,
    bytes: u64,
    rows: u64,
    max_files: u64,
    max_bytes: u64,
    max_rows: u64,
}

impl Budget {
    fn new(limit: &ReadLimit, options: &IcebergStreamOptions) -> Self {
        let mut b = Self {
            files: 0,
            bytes: 0,
            rows: 0,
            max_files: options.max_files.unwrap_or(u64::MAX),
            max_bytes: u64::MAX,
            max_rows: options.max_rows.unwrap_or(u64::MAX),
        };
        if limit.reads_all() {
            // `Trigger.Once` reads every new file whatever the options say.
            (b.max_files, b.max_rows) = (u64::MAX, u64::MAX);
        } else {
            b.apply(limit);
        }
        b
    }

    fn apply(&mut self, limit: &ReadLimit) {
        match limit {
            ReadLimit::SourceDefault | ReadLimit::All => {}
            ReadLimit::MaxRows(n) => self.max_rows = self.max_rows.min(*n),
            ReadLimit::MaxFiles(n) => self.max_files = self.max_files.min(*n),
            ReadLimit::MaxBytes(n) => self.max_bytes = self.max_bytes.min(*n),
            ReadLimit::Composite(all) => all.iter().for_each(|l| self.apply(l)),
        }
    }

    /// Whether `e` still fits; the first file always does.
    fn admit(&mut self, e: &Entry) -> bool {
        if self.files > 0
            && (self.files + 1 > self.max_files
                || self.bytes.saturating_add(e.size) > self.max_bytes
                || self.rows.saturating_add(e.rows) > self.max_rows)
        {
            return false;
        }
        self.files += 1;
        self.bytes = self.bytes.saturating_add(e.size);
        self.rows = self.rows.saturating_add(e.rows);
        true
    }
}

/// The Iceberg source.
pub struct IcebergStreamSource {
    id: SourceId,
    table: Mutex<Arc<IcebergTable>>,
    loader: TableLoader,
    options: IcebergStreamOptions,
    config: Config,
    runner: ScanRunner,
    schema: SchemaRef,
    /// The provider of the last snapshot read, so that its files do not each plan it again.
    provider: Mutex<Option<CachedProvider>>,
    files: Mutex<Option<((i64, bool), Files)>>,
}

/// A snapshot's provider, valid while the table it was opened from is the current one.
struct CachedProvider {
    table: Arc<IcebergTable>,
    snapshot_id: i64,
    provider: Arc<super::provider::IcebergTableProvider>,
}

/// `(path, size, rows)` of the files to read for one snapshot, sorted by path.
type Files = Arc<Vec<(String, u64, u64)>>;

impl std::fmt::Debug for IcebergStreamSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergStreamSource")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl IcebergStreamSource {
    /// A source over `table`, whose rows have the table's current schema.
    ///
    /// The scans read with `ignoreCorruptFiles` and `ignoreMissingFiles` off, whatever `config`
    /// says: the offset moves past a file once its batch is committed, so a skipped file would
    /// lose its rows for good.
    ///
    /// # Errors
    /// The errors of opening the table's current snapshot.
    pub async fn open(
        id: SourceId,
        table: IcebergTable,
        loader: TableLoader,
        options: IcebergStreamOptions,
        mut config: Config,
        runner: ScanRunner,
    ) -> Result<Self, KrishivError> {
        for key in READ_EVERY_FILE {
            config.set(key, "false")?;
        }
        let provider =
            super::provider::IcebergTableProvider::open(&table, &VersionSpec::Current, &config, 1)
                .await?;
        let schema = provider.scan()?.table_schema();
        Ok(Self {
            id,
            table: Mutex::new(Arc::new(table)),
            loader,
            options,
            config,
            runner,
            schema,
            provider: Mutex::new(None),
            files: Mutex::new(None),
        })
    }

    pub(super) fn table(&self) -> Arc<IcebergTable> {
        Arc::clone(&self.table.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The provider of snapshot `id` of `table`, read with the current snapshot's schema.
    async fn provider_of(
        &self,
        table: &Arc<IcebergTable>,
        id: i64,
        read: &TableSnapshot,
    ) -> Result<Arc<super::provider::IcebergTableProvider>, KrishivError> {
        {
            let cached = self.provider.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(c) = cached.as_ref()
                && c.snapshot_id == id
                && Arc::ptr_eq(&c.table, table)
            {
                return Ok(Arc::clone(&c.provider));
            }
        }
        let provider = Arc::new(open_under(table, id, read, &self.config).await?);
        *self.provider.lock().unwrap_or_else(PoisonError::into_inner) = Some(CachedProvider {
            table: Arc::clone(table),
            snapshot_id: id,
            provider: Arc::clone(&provider),
        });
        Ok(provider)
    }

    async fn reload(&self) -> Result<Arc<IcebergTable>, KrishivError> {
        let fresh = Arc::new((self.loader)().await?);
        *self.table.lock().unwrap_or_else(PoisonError::into_inner) = Arc::clone(&fresh);
        Ok(fresh)
    }

    /// The table to read the range from `from` to `to` in. The one at hand may be older than the
    /// range: after a restart it is the one the query was analyzed with, perhaps from the
    /// catalog's cache, while the range was cut in a later load. It is then loaded again, once.
    async fn table_holding(
        &self,
        from: &IcebergOffset,
        to: Option<&IcebergOffset>,
    ) -> Result<Arc<IcebergTable>, KrishivError> {
        let table = self.table();
        let chain = Self::chain(&table);
        let held = std::iter::once(from)
            .chain(to)
            .all(|o| o.snapshot_id == -1 || chain.contains(&o.snapshot_id));
        if held { Ok(table) } else { self.reload().await }
    }

    /// The ancestors of the current snapshot, oldest first.
    fn chain(table: &IcebergTable) -> Vec<i64> {
        let metadata = table.table.metadata();
        let mut out = Vec::new();
        let mut at = current_id(table);
        while let Some(s) = at.and_then(|id| metadata.snapshot_by_id(id)) {
            if out.len() >= metadata.snapshots().len() {
                break;
            }
            out.push(s.snapshot_id());
            at = s.parent_snapshot_id();
        }
        out.reverse();
        out
    }

    /// The files after `start`, in order, up to the cut. The second value is the last snapshot
    /// walked over after the last of those files that had nothing to read, where the cut can end;
    /// or the end of `until` itself, once the walk came to it.
    async fn collect(
        &self,
        table: &IcebergTable,
        start: &IcebergOffset,
        until: &Until<'_>,
    ) -> Result<(Vec<Entry>, Option<IcebergOffset>), KrishivError> {
        // An empty range: its snapshot may be one the walk below passes over.
        let end = until.end();
        if end == Some(start) {
            return Ok((Vec::new(), None));
        }
        let chain = Self::chain(table);
        // `stream-from-timestamp` holds until the first snapshot committed at or after it.
        let mut not_before = self
            .options
            .from_timestamp_ms
            .filter(|_| start.snapshot_id == -1 || start.position == WAITING);
        let mut budget = match until {
            Until::Limit(l, o) | Until::LimitTo(l, o, _) => Some(Budget::new(l, o)),
            Until::Offset(_) | Until::All => None,
        };
        // Where the walk begins: the start's own snapshot, or the oldest one.
        let (first, mut skip, mut scan_all) = if start.snapshot_id == -1 {
            if chain.is_empty() {
                return Ok((Vec::new(), None));
            }
            (0, 0, not_before.is_none())
        } else {
            let at = chain
                .iter()
                .position(|id| *id == start.snapshot_id)
                .ok_or_else(|| {
                    internal(format!(
                        "snapshot {} is no longer in the table's history",
                        start.snapshot_id
                    ))
                })?;
            (at, start.position, start.scan_all_files)
        };
        // The end must be in the history and not before the start: the walk would never meet
        // it and would take every later file, which the next batch would read again.
        if let Some(to) = end {
            let at = chain
                .iter()
                .position(|id| *id == to.snapshot_id)
                .ok_or_else(|| {
                    internal(format!(
                        "snapshot {} is no longer in the table's history",
                        to.snapshot_id
                    ))
                })?;
            if at < first || (at == first && to.position < skip) {
                return Err(internal(format!(
                    "the end offset in snapshot {} is before the start offset",
                    to.snapshot_id
                )));
            }
        }
        let mut out = Vec::new();
        let mut passed = None;
        let pass = |id: i64, scan_all_files: bool| {
            (id != start.snapshot_id).then_some(IcebergOffset {
                version: 1,
                snapshot_id: id,
                position: 0,
                scan_all_files,
            })
        };
        for id in &chain[first..] {
            let metadata = table.table.metadata();
            let snapshot = metadata.snapshot_by_id(*id);
            let operation = snapshot.map(|s| s.summary().operation.clone());
            // The snapshot a waiting offset stands after, and those older than the boundary.
            if skip == WAITING
                || not_before.is_some_and(|ts| snapshot.is_some_and(|s| s.timestamp_ms() < ts))
            {
                skip = 0;
                scan_all = false;
                continue;
            }
            not_before = None;
            let is_start_snapshot = scan_all;
            if !is_start_snapshot {
                match operation {
                    Some(Operation::Delete) if !self.options.skip_delete => {
                        return Err(unsupported(format!(
                            "Cannot process delete snapshot: {id}, to ignore deletes, set streaming-skip-delete-snapshots=true"
                        )));
                    }
                    Some(Operation::Overwrite) if !self.options.skip_overwrite => {
                        return Err(unsupported(format!(
                            "Cannot process overwrite snapshot: {id}, to ignore overwrites, set streaming-skip-overwrite-snapshots=true"
                        )));
                    }
                    Some(Operation::Replace | Operation::Delete | Operation::Overwrite) => {
                        skip = 0;
                        // Nothing after the end belongs to this range.
                        if let Some(to) = end.filter(|to| to.snapshot_id == *id) {
                            passed = Some(to.clone());
                            break;
                        }
                        passed = pass(*id, false).or(passed);
                        continue;
                    }
                    _ => {}
                }
            }
            let files = self.files_of(table, *id, scan_all).await?;
            let stop_here = end.filter(|to| to.snapshot_id == *id);
            if files.is_empty() {
                passed = pass(*id, scan_all).or(passed);
            }
            // Straight to the first file not yet read: a large snapshot is cut many times.
            let read = usize::try_from(skip).unwrap_or(usize::MAX);
            for (index, (path, size, rows)) in files.iter().enumerate().skip(read) {
                let index = index as u64;
                if stop_here.is_some_and(|to| index >= to.position) {
                    break;
                }
                let e = Entry {
                    snapshot_id: *id,
                    scan_all,
                    index,
                    path: path.clone(),
                    size: *size,
                    rows: *rows,
                };
                if budget.as_mut().is_some_and(|b| !b.admit(&e)) {
                    return Ok((out, passed));
                }
                out.push(e);
                // What was passed before this file is behind the cut's end.
                passed = None;
            }
            if let Some(to) = stop_here {
                passed = Some(to.clone());
                break;
            }
            skip = 0;
            scan_all = false;
        }
        Ok((out, passed))
    }

    /// The files of one snapshot. A snapshot never changes, so the last list is kept: a
    /// limit that cuts one snapshot into many batches plans it once.
    pub(super) async fn files_of(
        &self,
        table: &IcebergTable,
        id: i64,
        scan_all: bool,
    ) -> Result<Files, KrishivError> {
        {
            let cached = self.files.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((key, files)) = cached.as_ref()
                && *key == (id, scan_all)
            {
                return Ok(Arc::clone(files));
            }
        }
        // The snapshot's own manifests say what it added, so an expired parent is not needed.
        let snapshot = table.snapshot(&VersionSpec::Id(id))?;
        let (plan, _) = table.plan_files(&snapshot).await?;
        let mut files: Vec<_> = plan
            .tasks
            .iter()
            .map(|t| &t.file)
            .filter(|f| scan_all || (f.status == EntryStatus::Added && f.snapshot_id == id))
            .map(|f| (f.file.path.clone(), f.file.size, f.file.record_count))
            .collect();
        files.sort();
        let files = Arc::new(files);
        *self.files.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(((id, scan_all), Arc::clone(&files)));
        Ok(files)
    }

    /// Where the cut ends: at `passed`, a snapshot after the last file taken, or else after that
    /// file. Expiring the snapshots already walked over then does not strand the offset.
    fn end_of(
        start: &IcebergOffset,
        taken: &[Entry],
        passed: Option<IcebergOffset>,
    ) -> IcebergOffset {
        match (passed, taken.last()) {
            (Some(passed), _) => passed,
            (None, Some(e)) => IcebergOffset {
                version: 1,
                snapshot_id: e.snapshot_id,
                position: e.index + 1,
                scan_all_files: e.scan_all,
            },
            (None, None) => start.clone(),
        }
    }
}

fn current_id(table: &IcebergTable) -> Option<i64> {
    table
        .table
        .metadata()
        .current_snapshot()
        .map(|s| s.snapshot_id())
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

fn split_key(split: &SplitId) -> Result<(), KrishivError> {
    if split.as_str() == SPLIT {
        Ok(())
    } else {
        Err(internal(format!(
            "the Iceberg source has no split {}",
            split.as_str()
        )))
    }
}

impl StreamSource for IcebergStreamSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    /// Skipped overwrites drop the rows they rewrote or added.
    fn may_lose(&self) -> bool {
        self.options.skip_overwrite
    }

    fn splits(&self) -> BoxFuture<'_, krishiv_exec::Result<Vec<SplitId>>> {
        async { Ok(vec![SplitId::new(SPLIT)]) }.boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, krishiv_exec::Result<SourceOffset>> {
        async move {
            split_key(&split)?;
            let table = self.reload().await?;
            let offset = match self.options.from_timestamp_ms {
                None => IcebergOffset {
                    version: 1,
                    snapshot_id: Self::chain(&table).first().copied().unwrap_or(-1),
                    position: 0,
                    scan_all_files: true,
                },
                Some(ts) => {
                    let metadata = table.table.metadata();
                    let found = Self::chain(&table).into_iter().find(|id| {
                        metadata
                            .snapshot_by_id(*id)
                            .is_some_and(|s| s.timestamp_ms() >= ts)
                    });
                    match found {
                        Some(id) => IcebergOffset {
                            version: 1,
                            snapshot_id: id,
                            position: 0,
                            scan_all_files: false,
                        },
                        // Nothing committed since `ts`: wait for the next snapshot.
                        None => match current_id(&table) {
                            Some(id) => IcebergOffset {
                                version: 1,
                                snapshot_id: id,
                                position: WAITING,
                                scan_all_files: false,
                            },
                            None => IcebergOffset::START,
                        },
                    }
                }
            };
            offset.encode()
        }
        .boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, krishiv_exec::Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let mut out = BTreeMap::new();
            for (split, offset) in start {
                split_key(split)?;
                let from = IcebergOffset::decode(offset)?;
                let table = self.reload().await?;
                let (taken, passed) = self
                    .collect(&table, &from, &Until::Limit(limit, &self.options))
                    .await?;
                out.insert(split.clone(), Self::end_of(&from, &taken, passed).encode()?);
            }
            Ok(out)
        }
        .boxed()
    }

    /// As Iceberg's Spark source: the limits hold for each batch of `Trigger.AvailableNow`.
    fn supports_available_now(&self) -> bool {
        true
    }

    fn prepare_available_now<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, krishiv_exec::Result<BTreeMap<SplitId, SourceOffset>>> {
        self.latest_offset(start, &ReadLimit::All)
    }

    fn latest_offset_until<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
        until: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, krishiv_exec::Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let mut out = BTreeMap::new();
            for (split, offset) in start {
                split_key(split)?;
                let Some(to) = until.get(split) else {
                    out.insert(split.clone(), offset.clone());
                    continue;
                };
                let (from, to) = (IcebergOffset::decode(offset)?, IcebergOffset::decode(to)?);
                let table = self.reload().await?;
                let (taken, passed) = self
                    .collect(&table, &from, &Until::LimitTo(limit, &self.options, &to))
                    .await?;
                out.insert(split.clone(), Self::end_of(&from, &taken, passed).encode()?);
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
    ) -> BoxFuture<'_, krishiv_exec::Result<Vec<ReadUnit>>> {
        async move {
            split_key(&split)?;
            let from = IcebergOffset::decode(&from)?;
            let to = to.as_ref().map(IcebergOffset::decode).transpose()?;
            let table = self.table_holding(&from, to.as_ref()).await?;
            let (entries, _) = match &to {
                Some(to) => self.collect(&table, &from, &Until::Offset(to)).await?,
                None => self.collect(&table, &from, &Until::All).await?,
            };
            entries
                .into_iter()
                .enumerate()
                .map(|(i, e)| {
                    let bytes = serde_json::to_vec(&Descriptor {
                        snapshot_id: e.snapshot_id,
                        scan_all: e.scan_all,
                        index: e.index,
                        path: e.path,
                    })
                    .map_err(|e| internal(format!("a read unit: {e}")))?;
                    Ok(ReadUnit {
                        split: split.clone(),
                        index: u32::try_from(i)
                            .map_err(|_| internal("too many units".to_owned()))?,
                        version: VERSION,
                        descriptor: Arc::from(bytes),
                    })
                })
                .collect()
        }
        .boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, krishiv_exec::Result<Box<dyn SplitReader>>> {
        async move {
            let d: Descriptor = serde_json::from_slice(&unit.descriptor)
                .map_err(|e| internal(format!("a read unit: {e}")))?;
            let table = self.table();
            let read = table.snapshot(&VersionSpec::Current)?;
            let provider = self.provider_of(&table, d.snapshot_id, &read).await?;
            let scan = provider.file_scan_of(&d.path)?;
            // The query was planned with the schema at open; rows of another one would not fit.
            if scan.table_schema() != self.schema {
                return Err(unsupported(
                    "a change of an Iceberg table's schema while it is streamed; restart the query"
                        .to_owned(),
                ));
            }
            let columns: Vec<ColumnPath> = read
                .schema
                .fields()
                .iter()
                .map(|f| ColumnPath::new(f.name()))
                .collect();
            let source = scan.build(ScanPushdowns {
                projection: Some(columns),
                ..ScanPushdowns::default()
            })?;
            let stream = (self.runner)(source).await?;
            Ok(Box::new(IcebergReader {
                stream,
                schema: Arc::clone(&self.schema),
                at: d.path,
                snapshot_id: d.snapshot_id,
                scan_all: d.scan_all,
                index: d.index,
                done: false,
            }) as Box<dyn SplitReader>)
        }
        .boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> krishiv_exec::Result<SourceOffset> {
        Err(unsupported(
            "the Iceberg source in the continuous profile (its units finish out of order)"
                .to_owned(),
        ))
    }

    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        async { Ok(()) }.boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

/// `batch` under `schema`, the one the source promised: a file scan says that every column may
/// be null, the table that a required one may not. `at` is the file.
pub(super) fn under(schema: &SchemaRef, batch: Batch, at: &str) -> Result<Batch, KrishivError> {
    if batch.schema() == *schema {
        return Ok(batch);
    }
    let split = batch.split();
    let (data, weights) = batch.into_parts();
    let (got, want) = (data.schema(), schema.fields());
    if got.fields().len() != want.len()
        || got
            .fields()
            .iter()
            .zip(want)
            .any(|(a, b)| a.name() != b.name())
    {
        return Err(internal(format!(
            "the rows of {at} have the columns {got}, not {schema}"
        )));
    }
    let columns = data
        .columns()
        .iter()
        .zip(want)
        .map(|(c, f)| retype(c, f.data_type(), at))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| internal(format!("the rows of {at} do not fit the table: {e}")))?;
    let options = RecordBatchOptions::new().with_row_count(Some(data.num_rows()));
    let data = RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(|e| internal(format!("the rows of {at} do not fit the table: {e}")))?;
    Ok(Batch::with_weights(data, weights)?.with_split(split))
}

struct IcebergReader {
    stream: BoxStream<'static, krishiv_exec::Result<Batch>>,
    schema: SchemaRef,
    /// The file, for errors.
    at: String,
    snapshot_id: i64,
    scan_all: bool,
    index: u64,
    done: bool,
}

impl SplitReader for IcebergReader {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<SplitEvent>> {
        async move {
            match self.stream.next().await {
                Some(batch) => Ok(SplitEvent::Data(under(&self.schema, batch?, &self.at)?)),
                None => {
                    self.done = true;
                    Ok(SplitEvent::End)
                }
            }
        }
        .boxed()
    }

    fn position(&self) -> SourceOffset {
        let offset = IcebergOffset {
            version: 1,
            snapshot_id: self.snapshot_id,
            position: self.index + u64::from(self.done),
            scan_all_files: self.scan_all,
        };
        // The offset is plain numbers: encoding cannot fail.
        offset
            .encode()
            .unwrap_or_else(|_| SourceOffset::new(VERSION, b"{}"))
    }
}
