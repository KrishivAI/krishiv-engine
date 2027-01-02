// SPDX-License-Identifier: Apache-2.0
//! `PaimonStreamSource`: a Paimon table as a streaming source, snapshot by snapshot.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::{BoxFuture, ready};
use futures::{FutureExt, StreamExt};
use krishiv_arrow_bridge::record_batch_59_to_60;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::Result;
use krishiv_io::{IoContext, StoreRegistry};
use krishiv_stream::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use paimon::spec::{ChangelogProducer, CoreOptions, DataField};
use paimon::table::{
    ArrowRecordBatchStream, DataSplit, IncrementalScanMode, IncrementalSplit, SnapshotManager,
    Table,
};
use tokio::sync::Mutex;
use url::Url;

use crate::ElsewhereCheck;
use crate::error::internal;
use crate::incremental::{Changes, Unit, millis, units};
use crate::table::{Opener, PaimonReadOptions, invalid, plan};
use crate::types::{engine_schema, to_engine};
use crate::zoned::check_read;

const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;
/// How many snapshots' plans are kept: one batch asks for the same plan up to three times.
const KEPT_PLANS: usize = 8;

const MODE: &str = "scan.mode";
const SNAPSHOT: &str = "scan.snapshot-id";
const TIMESTAMP: &str = "scan.timestamp";
const TIMESTAMP_MILLIS: &str = "scan.timestamp-millis";
const MAX_FILES: &str = "read.stream.maxFilesPerTrigger";
const MAX_BYTES: &str = "read.stream.maxBytesPerTrigger";
const MAX_ROWS: &str = "read.stream.maxRowsPerTrigger";

/// Read options a stream does not take, and why.
const REFUSED: [(&str, &str); 13] = [
    ("scan.tag-name", "a stream cannot start from a tag"),
    ("scan.version", "a stream cannot start from a version"),
    ("scan.watermark", "a stream cannot start from a watermark"),
    (
        "scan.file-creation-time-millis",
        "a stream cannot start from a file creation time",
    ),
    (
        "scan.creation-time-millis",
        "a stream cannot start from a creation time",
    ),
    ("incremental-between", "a stream cannot read a fixed range"),
    (
        "incremental-between-timestamp",
        "a stream cannot read a fixed range",
    ),
    (
        "incremental-between-scan-mode",
        "a stream cannot read a fixed range",
    ),
    (
        "incremental-between-tag-to-snapshot",
        "a stream cannot read a fixed range",
    ),
    (
        "incremental-to-auto-tag",
        "a stream cannot read a fixed range",
    ),
    (
        "consumer-id",
        "the checkpoint keeps the position of a stream",
    ),
    (
        "read.stream.minRowsPerTrigger",
        "a trigger does not wait for rows",
    ),
    (
        "read.stream.maxTriggerDelayMs",
        "a trigger does not wait for rows",
    ),
];

/// Where a new stream starts. A stream with a checkpoint goes on from there instead.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum PaimonStreamStart {
    /// The rows of the newest snapshot, then every change after it.
    #[default]
    LatestFull,
    /// Only the changes after the newest snapshot.
    Latest,
    /// The changes of this snapshot and later ones.
    Snapshot(i64),
    /// The rows of this snapshot, then every change after it.
    SnapshotFull(i64),
    /// The changes of the snapshots made at this time (milliseconds since 1970) or later.
    Timestamp(i64),
}

/// The options of a stream over a Paimon table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PaimonStreamOptions {
    start: PaimonStreamStart,
    /// The most that one trigger reads, on top of the query's own limit.
    limits: Vec<ReadLimit>,
    branch: Option<String>,
}

impl PaimonStreamOptions {
    /// Reads the options that belong to the stream; keys are matched without regard to case.
    ///
    /// # Errors
    /// An option of the stream that has no such value, or that a stream does not take.
    pub fn parse(options: &BTreeMap<String, OptionValue>) -> Result<Self, KrishivError> {
        let text = |key: &str| -> Result<Option<&str>, KrishivError> {
            let Some((_, value)) = options.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)) else {
                return Ok(None);
            };
            let plain = value.as_plain();
            let secret = || invalid(key, "<redacted>", "it may not come from a secret");
            plain.map(Some).ok_or_else(secret)
        };
        let number = |key: &str, least: i64| -> Result<Option<i64>, KrishivError> {
            let Some(value) = text(key)? else {
                return Ok(None);
            };
            let number = value.trim().parse().ok().filter(|n| *n >= least);
            let bad = || {
                invalid(
                    key,
                    value,
                    &format!("it must be a whole number from {least}"),
                )
            };
            number.map(Some).ok_or_else(bad)
        };
        for (key, reason) in REFUSED {
            if let Some(value) = text(key)? {
                return Err(invalid(key, value, reason));
            }
        }
        if let Some(value) = text("read.changelog")?
            && !value.trim().eq_ignore_ascii_case("false")
        {
            let reason = "a stream does not return the kind of each change";
            return Err(invalid("read.changelog", value, reason));
        }

        let snapshot = number(SNAPSHOT, 1)?;
        let time = match (text(TIMESTAMP)?, number(TIMESTAMP_MILLIS, 0)?) {
            (Some(value), Some(_)) => {
                let reason = format!("{TIMESTAMP_MILLIS} is set too");
                return Err(invalid(TIMESTAMP, value, &reason));
            }
            (Some(value), None) => {
                let bad = || invalid(TIMESTAMP, value, "it is not a time");
                Some(millis(value).ok_or_else(bad)?)
            }
            (None, millis) => millis,
        };
        let given = text(MODE)?.unwrap_or("default").trim();
        let mode = given.to_ascii_lowercase();
        let needs = |key: &str| invalid(MODE, given, &format!("it needs the option {key}"));
        let start = match (mode.as_str(), snapshot, time) {
            (_, Some(id), Some(_)) => {
                let reason = "a stream starts from a snapshot or from a time, not both";
                return Err(invalid(SNAPSHOT, &id.to_string(), reason));
            }
            ("default" | "from-timestamp", None, Some(time)) => PaimonStreamStart::Timestamp(time),
            ("default" | "from-snapshot", Some(id), None) => PaimonStreamStart::Snapshot(id),
            ("from-snapshot-full", Some(id), None) => PaimonStreamStart::SnapshotFull(id),
            ("default" | "latest-full" | "full", None, None) => PaimonStreamStart::LatestFull,
            ("latest", None, None) => PaimonStreamStart::Latest,
            ("from-timestamp", ..) => return Err(needs(TIMESTAMP_MILLIS)),
            ("from-snapshot" | "from-snapshot-full", ..) => return Err(needs(SNAPSHOT)),
            ("latest-full" | "full" | "latest", ..) => {
                let reason = "it does not go with a snapshot or a time to start from";
                return Err(invalid(MODE, given, reason));
            }
            _ => return Err(invalid(MODE, given, "a stream does not have this mode")),
        };

        let limit = |key: &str| -> Result<Option<u64>, KrishivError> {
            Ok(number(key, 1)?.map(i64::unsigned_abs))
        };
        let limits = [
            limit(MAX_FILES)?.map(ReadLimit::MaxFiles),
            limit(MAX_BYTES)?.map(ReadLimit::MaxBytes),
            limit(MAX_ROWS)?.map(ReadLimit::MaxRows),
        ];
        Ok(Self {
            start,
            limits: limits.into_iter().flatten().collect(),
            branch: text("branch")?.map(str::to_owned),
        })
    }
}

/// The next unit to read: number `units` of `snapshot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Offset {
    /// The units are those of all rows of the snapshot, not of its changes.
    full: bool,
    snapshot: i64,
    units: u64,
}

impl Offset {
    /// The changes of `snapshot`, from the first.
    fn changes_of(snapshot: i64) -> Self {
        Self {
            full: false,
            snapshot,
            units: 0,
        }
    }

    /// Also the form of a unit's descriptor.
    fn to_bytes(self) -> Vec<u8> {
        [
            u64::from(self.full),
            self.snapshot.unsigned_abs(),
            self.units,
        ]
        .iter()
        .flat_map(|word| word.to_le_bytes())
        .collect()
    }

    fn from_bytes(version: u16, known: u16, bytes: &[u8]) -> Option<Self> {
        let (words, rest) = bytes.as_chunks::<8>();
        let &[full, snapshot, units] = words else {
            return None;
        };
        let full = match u64::from_le_bytes(full) {
            0 => false,
            1 => true,
            _ => return None,
        };
        let snapshot = i64::try_from(u64::from_le_bytes(snapshot)).ok()?;
        (version == known && rest.is_empty()).then_some(Self {
            full,
            snapshot,
            units: u64::from_le_bytes(units),
        })
    }

    fn encode(self) -> SourceOffset {
        SourceOffset::new(OFFSET_VERSION, &self.to_bytes())
    }

    fn decode(offset: &SourceOffset) -> Result<Self> {
        Self::from_bytes(offset.version, OFFSET_VERSION, &offset.bytes)
            .ok_or_else(|| internal("not a Paimon stream offset"))
    }
}

/// What is left of a trigger's limit.
#[derive(Default)]
struct Budget {
    rows: Option<u64>,
    files: Option<u64>,
    bytes: Option<u64>,
    started: bool,
}

/// What a unit takes of a [`Budget`].
#[derive(Clone, Copy)]
struct Cost {
    rows: u64,
    files: u64,
    bytes: u64,
}

impl Cost {
    fn of(unit: &Unit) -> Self {
        let mut cost = Self {
            rows: 0,
            files: 0,
            bytes: unit.bytes(),
        };
        for split in data_splits(unit) {
            let rows = u64::try_from(split.row_count()).unwrap_or(0);
            cost.rows = cost.rows.saturating_add(rows);
            cost.files = cost.files.saturating_add(split.data_files().len() as u64);
        }
        cost
    }
}

impl Budget {
    fn new(limits: &[ReadLimit], limit: &ReadLimit) -> Self {
        let mut budget = Self::default();
        limits.iter().for_each(|own| budget.tighten(own));
        budget.tighten(limit);
        budget
    }

    fn tighten(&mut self, limit: &ReadLimit) {
        let tighter = |own: &mut Option<u64>, n: u64| {
            *own = Some(own.map_or(n, |own| own.min(n)));
        };
        match limit {
            ReadLimit::SourceDefault | ReadLimit::All => {}
            ReadLimit::MaxRows(n) => tighter(&mut self.rows, *n),
            ReadLimit::MaxFiles(n) => tighter(&mut self.files, *n),
            ReadLimit::MaxBytes(n) => tighter(&mut self.bytes, *n),
            ReadLimit::Composite(limits) => limits.iter().for_each(|limit| self.tighten(limit)),
        }
    }

    fn unlimited(&self) -> bool {
        self.rows.is_none() && self.files.is_none() && self.bytes.is_none()
    }

    /// Whether the trigger also reads a unit of this cost. The first one always fits: a unit
    /// larger than the limit would otherwise stop the stream for good.
    fn admits(&mut self, cost: Cost) -> bool {
        let mut parts = [
            (&mut self.rows, cost.rows),
            (&mut self.files, cost.files),
            (&mut self.bytes, cost.bytes),
        ];
        let fits = parts
            .iter()
            .all(|(left, cost)| left.is_none_or(|left| *cost <= left));
        if !fits && self.started {
            return false;
        }
        for (left, cost) in &mut parts {
            if let Some(left) = left {
                *left = left.saturating_sub(*cost);
            }
        }
        self.started = true;
        true
    }
}

/// The splits of `unit` whose rows are read as they are.
fn data_splits(unit: &Unit) -> impl Iterator<Item = &DataSplit> {
    let (one, many) = match unit {
        Unit::Rows(split) => (Some(split), None),
        Unit::Changes(plan) => (None, Some(plan.splits())),
    };
    let many = many.into_iter().flatten().filter_map(|split| match split {
        IncrementalSplit::Data(split) => Some(split),
        IncrementalSplit::DiffPair { .. } => None,
    });
    one.into_iter().chain(many)
}

/// Units in the order that offsets count them in: by partition, then by bucket. The sort is
/// stable, so the splits of one bucket keep the library's order.
fn in_order(units: &mut [Unit]) {
    units.sort_by_cached_key(|unit| {
        data_splits(unit)
            .next()
            .map(|split| (split.partition().to_serialized_bytes(), split.bucket()))
    });
}

type Plans = Vec<((bool, i64), Arc<Vec<Unit>>)>;

struct Inner {
    opener: Opener,
    /// Not pinned to a snapshot. Its schema is the one the stream has until it ends.
    table: Table,
    fields: Vec<DataField>,
    schema: SchemaRef,
    options: PaimonStreamOptions,
    /// The plans made last, the newest at the end.
    plans: Mutex<Plans>,
}

impl Inner {
    fn error(&self, error: &paimon::Error) -> KrishivError {
        self.opener.error(error)
    }

    fn snapshots(&self) -> SnapshotManager {
        self.table.snapshot_manager()
    }

    async fn latest_id(&self) -> Result<i64> {
        let latest = self.snapshots().get_latest_snapshot_id().await;
        Ok(latest.map_err(|e| self.error(&e))?.unwrap_or(0))
    }

    async fn earliest_id(&self) -> Result<i64> {
        let earliest = self.snapshots().earliest_snapshot_id().await;
        Ok(earliest.map_err(|e| self.error(&e))?.unwrap_or(1))
    }

    async fn start(&self) -> Result<Offset> {
        let latest = self.latest_id().await?;
        // The snapshot that comes next may be named before it is there.
        let known = |id: i64| {
            if id > latest.saturating_add(1) {
                let reason = format!("the newest snapshot of the table is {latest}");
                return Err(invalid(SNAPSHOT, &id.to_string(), &reason));
            }
            Ok(())
        };
        let next = Offset::changes_of(latest.saturating_add(1));
        Ok(match self.options.start {
            PaimonStreamStart::LatestFull if latest > 0 => Offset {
                full: true,
                snapshot: latest,
                units: 0,
            },
            PaimonStreamStart::LatestFull | PaimonStreamStart::Latest => next,
            PaimonStreamStart::Snapshot(id) => {
                known(id)?;
                Offset::changes_of(id.max(self.earliest_id().await?))
            }
            PaimonStreamStart::SnapshotFull(id) => {
                known(id)?;
                let earliest = self.earliest_id().await?;
                // As in Spark: of an expired snapshot only the changes since are read.
                Offset {
                    full: id >= earliest,
                    snapshot: id.max(earliest),
                    units: 0,
                }
            }
            PaimonStreamStart::Timestamp(time) => {
                let before = self
                    .snapshots()
                    .earlier_or_equal_time_millis(time.saturating_sub(1))
                    .await
                    .map_err(|e| self.error(&e))?;
                match before {
                    Some(before) => Offset::changes_of(before.id().saturating_add(1)),
                    None => Offset::changes_of(self.earliest_id().await?),
                }
            }
        })
    }

    /// Fails when the snapshots from `from` on are not all there. Going on would leave out rows
    /// without a word.
    async fn check(&self, from: Offset, latest: i64) -> Result<()> {
        if from.snapshot > latest.saturating_add(1) {
            return Err(invalid(
                "checkpointLocation",
                &from.snapshot.to_string(),
                &format!(
                    "the checkpoint is at a snapshot that {} does not have, its newest is \
                     {latest}: the table was replaced or rolled back; start the query with a new \
                     checkpoint",
                    self.opener.name
                ),
            ));
        }
        let earliest = self.earliest_id().await?;
        if from.snapshot <= latest && from.snapshot < earliest {
            return Err(invalid(
                "checkpointLocation",
                &from.snapshot.to_string(),
                &format!(
                    "the snapshot the checkpoint is at has expired in {}, its oldest is \
                     {earliest}: start the query with a new checkpoint, and keep snapshots longer",
                    self.opener.name
                ),
            ));
        }
        Ok(())
    }

    /// The offset after what one trigger reads from `from` on.
    async fn latest(&self, from: Offset, limit: &ReadLimit) -> Result<Offset> {
        let latest = self.latest_id().await?;
        self.check(from, latest).await?;
        let mut budget = Budget::new(&self.options.limits, limit);
        if budget.unlimited() {
            return Ok(if from.snapshot > latest {
                from
            } else {
                Offset::changes_of(latest.saturating_add(1))
            });
        }
        let mut at = from;
        while at.snapshot <= latest {
            let units = self.plan(at.full, at.snapshot).await?;
            let first = usize::try_from(at.units).unwrap_or(usize::MAX);
            for unit in units.iter().skip(first) {
                if !budget.admits(Cost::of(unit)) {
                    return Ok(at);
                }
                at.units = at.units.saturating_add(1);
            }
            at = Offset::changes_of(at.snapshot.saturating_add(1));
        }
        Ok(at)
    }

    /// All rows of a snapshot, or its changes, as units in a fixed order. The files of a
    /// snapshot never change, so every call gives the same units.
    async fn plan(&self, full: bool, id: i64) -> Result<Arc<Vec<Unit>>> {
        // Held while planning: two callers that want one plan make it once.
        let mut plans = self.plans.lock().await;
        if let Some((_, units)) = plans.iter().find(|(key, _)| *key == (full, id)) {
            return Ok(Arc::clone(units));
        }
        let snapshot = self.snapshots().get_snapshot(id).await;
        let snapshot = snapshot.map_err(|e| self.error(&e))?;
        let mut planned = if full {
            let table = self.table.copy_with_pinned_snapshot(Some(&snapshot));
            let splits = plan(&table, None).await.map_err(|e| self.error(&e))?;
            self.check_compacted(&splits)?;
            splits.into_iter().map(Unit::Rows).collect()
        } else {
            let changes = Changes::Added {
                mode: IncrementalScanMode::Auto,
                start: id.saturating_sub(1),
                end: Box::new(snapshot),
            };
            units(&self.table, &changes, None, &self.opener.name).await?
        };
        in_order(&mut planned);
        let planned = Arc::new(planned);
        if plans.len() >= KEPT_PLANS {
            plans.remove(0);
        }
        plans.push(((full, id), Arc::clone(&planned)));
        Ok(planned)
    }

    /// Fails when the first read would return rows that the changelog brings again: with these
    /// two producers a row enters the changelog only when its file is compacted. Paimon leaves
    /// such files out of its first read.
    fn check_compacted(&self, splits: &[DataSplit]) -> Result<()> {
        let options = self.table.schema().options();
        let producer = CoreOptions::new(options).try_changelog_producer();
        let number = |key: &str| options.get(key).and_then(|v| v.trim().parse::<i32>().ok());
        let lowest = match producer.map_err(|e| self.error(&e))? {
            ChangelogProducer::Lookup => 1,
            // Paimon's `CoreOptions.numLevels()`, less one.
            ChangelogProducer::FullCompaction => number("num-levels")
                .map(|levels| levels.saturating_sub(1))
                .or_else(|| number("num-sorted-run.compaction-trigger"))
                .unwrap_or(5),
            _ => return Ok(()),
        };
        let mut files = splits.iter().flat_map(DataSplit::data_files);
        if files.all(|file| file.level >= lowest) {
            return Ok(());
        }
        Err(crate::error::unsupported(
            &self.opener.name,
            "a stream that starts with all rows of a table whose newest files are not compacted \
             yet: compact the table first, or start with scan.mode = latest",
        ))
    }

    async fn read_units(&self, split: &SplitId, from: Offset, to: Offset) -> Result<Vec<ReadUnit>> {
        let mut out = Vec::new();
        for id in from.snapshot..=to.snapshot {
            let (first, last) = (id == from.snapshot, id == to.snapshot);
            // The snapshot after the last one read may not be there yet.
            if last && to.units == 0 {
                break;
            }
            let full = first && from.full;
            let count = self.plan(full, id).await?.len() as u64;
            let start = if first { from.units } else { 0 };
            let end = if last { to.units } else { count };
            if end > count {
                return Err(internal(
                    "a snapshot has fewer units than its stream offset",
                ));
            }
            for units in start..end {
                let unit = Offset {
                    full,
                    snapshot: id,
                    units,
                };
                let index = u32::try_from(out.len())
                    .map_err(|_| internal("too many units in one trigger"))?;
                out.push(ReadUnit {
                    split: split.clone(),
                    index,
                    version: UNIT_VERSION,
                    descriptor: unit.to_bytes().into(),
                });
            }
        }
        Ok(out)
    }

    async fn reader(self: Arc<Self>, unit: ReadUnit) -> Result<UnitReader> {
        let at = Offset::from_bytes(unit.version, UNIT_VERSION, &unit.descriptor)
            .ok_or_else(|| internal("not a Paimon stream unit"))?;
        let planned = self.plan(at.full, at.snapshot).await?;
        let unit = usize::try_from(at.units).ok().and_then(|i| planned.get(i));
        let unit = unit.ok_or_else(|| internal("a stream unit is not in its snapshot"))?;
        let names: Vec<&str> = self.fields.iter().map(DataField::name).collect();
        check_read(&self.table, &unit.splits(), &self.opener.name).await?;
        let mut read = self.table.new_read_builder();
        read.with_projection(&names).map_err(|e| self.error(&e))?;
        let batches = read
            .new_read()
            .and_then(|read| match unit {
                Unit::Rows(split) => read.to_arrow(std::slice::from_ref(split)),
                Unit::Changes(plan) => read.to_incremental_arrow(plan),
            })
            .map_err(|e| self.error(&e))?;
        Ok(UnitReader {
            inner: self,
            at,
            batches,
        })
    }
}

/// A Paimon table as a streaming source.
///
/// It returns the rows of each new snapshot as the table's files hold them: of a table without a
/// changelog the rows that were added, of one with a changelog all its rows. The columns are
/// those the table has when the stream starts. A snapshot that expired before the stream read it
/// is an error; Spark starts again without one.
#[derive(Clone)]
pub struct PaimonStreamSource {
    id: SourceId,
    split: SplitId,
    inner: Arc<Inner>,
}

impl fmt::Debug for PaimonStreamSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PaimonStreamSource")
            .field("table", &self.inner.opener.name)
            .field("options", &self.inner.options)
            .finish_non_exhaustive()
    }
}

impl PaimonStreamSource {
    /// Opens the table in the folder `url`. `storage` holds the options of its store, and
    /// `elsewhere` says which files outside the folder may be read.
    ///
    /// # Errors
    /// No table there, a table this crate does not read, or a branch that does not exist.
    pub async fn open(
        id: SourceId,
        ctx: IoContext,
        registry: Arc<StoreRegistry>,
        storage: BTreeMap<String, OptionValue>,
        url: &Url,
        elsewhere: ElsewhereCheck,
        options: PaimonStreamOptions,
    ) -> Result<Self> {
        let read = PaimonReadOptions::of_branch(options.branch.clone());
        let opener = Opener::new(ctx, registry, storage, url, elsewhere);
        let table = opener.unpinned(&read).await?;
        let fields = table.schema().fields().to_vec();
        let schema = engine_schema(&fields, &opener.name)?;
        Ok(Self {
            id,
            split: SplitId::new("0"),
            inner: Arc::new(Inner {
                opener,
                table,
                fields,
                schema,
                options,
                plans: Mutex::default(),
            }),
        })
    }
}

impl StreamSource for PaimonStreamSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.inner.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![self.split.clone()])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move { Ok(self.inner.start().await?.encode()) }.boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let start = start
                .get(&self.split)
                .ok_or_else(|| internal("a Paimon stream without a start offset"))?;
            let to = self.inner.latest(Offset::decode(start)?, limit).await?;
            Ok(BTreeMap::from([(self.split.clone(), to.encode())]))
        }
        .boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        async move {
            let to = to.ok_or_else(|| internal("the Paimon source has no unbounded read"))?;
            let (from, to) = (Offset::decode(&from)?, Offset::decode(&to)?);
            self.inner.read_units(&split, from, to).await
        }
        .boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        async move {
            let reader = Arc::clone(&self.inner).reader(unit).await?;
            Ok(Box::new(reader) as Box<dyn SplitReader>)
        }
        .boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "the Paimon source does not run in the continuous profile",
        ))
    }

    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

/// Reads one unit.
struct UnitReader {
    inner: Arc<Inner>,
    at: Offset,
    batches: ArrowRecordBatchStream,
}

impl UnitReader {
    async fn read(&mut self) -> Result<Option<RecordBatch>> {
        let Some(batch) = self.batches.next().await else {
            return Ok(None);
        };
        let batch = batch.map_err(|e| self.inner.error(&e))?;
        to_engine(&record_batch_59_to_60(&batch)?, &self.inner.schema).map(Some)
    }
}

impl SplitReader for UnitReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        async move {
            loop {
                match self.read().await? {
                    Some(batch) if batch.num_rows() == 0 => {}
                    Some(batch) => return Ok(SplitEvent::Data(Batch::new(batch))),
                    None => return Ok(SplitEvent::End),
                }
            }
        }
        .boxed()
    }

    /// The start of the unit: a unit is read whole or again.
    fn position(&self) -> SourceOffset {
        self.at.encode()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(pairs: &[(&str, &str)]) -> Result<PaimonStreamOptions, KrishivError> {
        let options = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), OptionValue::Plain((*v).to_owned())))
            .collect();
        PaimonStreamOptions::parse(&options)
    }

    fn start(pairs: &[(&str, &str)]) -> PaimonStreamStart {
        parse(pairs).unwrap().start
    }

    #[test]
    fn the_start_follows_the_mode_and_its_option() {
        use PaimonStreamStart::{Latest, LatestFull, Snapshot, SnapshotFull, Timestamp};
        assert_eq!(start(&[]), LatestFull);
        assert_eq!(start(&[("scan.mode", "full")]), LatestFull);
        assert_eq!(start(&[("SCAN.MODE", "Latest")]), Latest);
        assert_eq!(start(&[("scan.snapshot-id", "3")]), Snapshot(3));
        assert_eq!(start(&[("scan.timestamp-millis", "17")]), Timestamp(17));
        let full = [
            ("scan.mode", "from-snapshot-full"),
            ("scan.snapshot-id", "3"),
        ];
        assert_eq!(start(&full), SnapshotFull(3));
    }

    #[test]
    fn options_that_a_stream_cannot_follow_are_refused() {
        for bad in [
            &[("scan.mode", "from-snapshot")][..],
            &[("scan.mode", "from-timestamp")],
            &[("scan.mode", "compacted-full")],
            &[("scan.mode", "latest"), ("scan.snapshot-id", "3")],
            &[("scan.snapshot-id", "3"), ("scan.timestamp-millis", "17")],
            &[("scan.snapshot-id", "0")],
            &[("scan.timestamp", "yesterday")],
            &[("scan.tag-name", "one")],
            &[("incremental-between", "1,2")],
            &[("consumer-id", "me")],
            &[("read.changelog", "true")],
            &[("read.stream.minRowsPerTrigger", "5")],
            &[("read.stream.maxFilesPerTrigger", "0")],
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
        assert!(parse(&[("read.changelog", "false"), ("other", "x")]).is_ok());
    }

    #[test]
    fn an_offset_survives_its_bytes_and_other_bytes_are_refused() {
        let offset = Offset {
            full: true,
            snapshot: 7,
            units: 2,
        };
        assert_eq!(Offset::decode(&offset.encode()).unwrap(), offset);
        let bytes = offset.to_bytes();
        let mut flag = bytes.clone();
        flag[0] = 2;
        for (version, bytes) in [
            (OFFSET_VERSION + 1, &bytes[..]),
            (OFFSET_VERSION, &bytes[..23]),
            (OFFSET_VERSION, &[bytes.as_slice(), &[0]].concat()),
            (OFFSET_VERSION, &flag),
        ] {
            assert!(Offset::decode(&SourceOffset::new(version, bytes)).is_err());
        }
    }

    #[test]
    fn a_trigger_takes_one_unit_whatever_its_size_and_then_keeps_to_the_limit() {
        let cost = |rows, files, bytes| Cost { rows, files, bytes };
        let limit = ReadLimit::Composite(vec![ReadLimit::MaxRows(10), ReadLimit::MaxFiles(3)]);
        let mut budget = Budget::new(&[ReadLimit::MaxFiles(2)], &limit);
        assert!(!budget.unlimited());
        assert!(budget.admits(cost(4, 1, 900)));
        assert!(!budget.admits(cost(7, 1, 1)), "too many rows");
        assert!(budget.admits(cost(6, 1, 1)));
        assert!(
            !budget.admits(cost(0, 1, 0)),
            "the source's own limit is 2 files"
        );

        let mut budget = Budget::new(&[], &ReadLimit::MaxBytes(1));
        assert!(budget.admits(cost(1, 1, 100)));
        assert!(!budget.admits(cost(1, 1, 1)));
        assert!(Budget::new(&[], &ReadLimit::All).unlimited());
    }
}
