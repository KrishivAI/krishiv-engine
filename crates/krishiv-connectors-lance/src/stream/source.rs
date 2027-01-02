// SPDX-License-Identifier: Apache-2.0
//! The streaming source: what each version of a Lance table appended, in version order.
//!
//! Only the main branch is read. An offset names a version and how many of its fragments were
//! read, so a trigger's limit stops between fragments and never inside one.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, new_null_array};
use arrow_schema::SchemaRef;
use futures::future::{BoxFuture, ready};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_arrow_bridge::record_batch_59_to_60;
use krishiv_common::error::KrishivError;
use krishiv_exec::Result;
use krishiv_memory::{ConsumerHandle, Reservation};
use krishiv_stream::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use lance_core::datatypes::Schema as LanceSchema;
use lance_table::transaction::Operation;
use lance_table::utils::stream::{ReadBatchFut, ReadBatchFutStream};
use lance_table_runtime::Table;
use lance_table_runtime::blob::materialize_blob_v2_binary_batch;
use lance_table_runtime::fragment::FragReadConfig;

use super::{LanceStreamOptions, LanceStreamStart, STARTING_VERSION, open, unsupported};
use crate::blobs::rows_within;
use crate::error::{from_lance, internal};
use crate::metadata::stored_only;
use crate::scan::{BLOB_BATCH_BYTES, ReadSchemas};
use crate::table::{COUNTING, LanceLocation, LanceRef, ScanUnit, invalid, units_of};

/// Version 2 adds the identity of the table; version 1 offsets have none.
const OFFSET_VERSION: u16 = 2;
const UNIT_VERSION: u16 = 1;
const BATCH_ROWS: u32 = 8192;

/// How far a stream has read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Offset {
    /// True while the rows the table had at the start are read: all rows of `version`. Otherwise
    /// everything before `version` was read, and only what it appended counts.
    snapshot: bool,
    version: u64,
    /// The fragments of `version` that were read.
    fragments: u64,
    /// When the newest version read was written, in nanoseconds: a table written again at the
    /// same location has another time there. 0 is unknown.
    table: u64,
}

impl Offset {
    /// The offset before anything `version` appended.
    fn before(version: u64) -> Self {
        Self {
            snapshot: false,
            version,
            fragments: 0,
            table: 0,
        }
    }

    /// The newest version whose rows were read, in part or whole; 0 for none.
    fn read(self) -> u64 {
        self.version
            .saturating_sub(u64::from(!self.snapshot && self.fragments == 0))
    }

    fn encode(self) -> SourceOffset {
        let words = [
            u64::from(self.snapshot),
            self.version,
            self.fragments,
            self.table,
        ];
        SourceOffset::new(OFFSET_VERSION, &to_bytes(&words))
    }

    fn decode(offset: &SourceOffset) -> Result<Self> {
        let read = match offset.version {
            1 => words(&offset.bytes).map(|[s, v, f]| [s, v, f, 0]),
            OFFSET_VERSION => words(&offset.bytes),
            _ => None,
        };
        match read {
            Some([snapshot @ 0..=1, version, fragments, table]) => Ok(Self {
                snapshot: snapshot == 1,
                version,
                fragments,
                table,
            }),
            _ => Err(internal("not a Lance stream offset")),
        }
    }
}

fn to_bytes(words: &[u64]) -> Vec<u8> {
    words.iter().flat_map(|w| w.to_le_bytes()).collect()
}

fn words<const N: usize>(bytes: &[u8]) -> Option<[u64; N]> {
    let (words, rest) = bytes.as_chunks::<8>();
    let words: [[u8; 8]; N] = words.try_into().ok()?;
    rest.is_empty().then(|| words.map(u64::from_le_bytes))
}

/// The rows of one read unit.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unit {
    /// Where a query that has not finished this unit starts again.
    from: Offset,
    fragment: u64,
    start: u64,
    end: u64,
    /// When the version of the fragment was written, as [`Offset::table`] keeps it.
    written: u64,
}

impl Unit {
    fn encode(&self) -> Arc<[u8]> {
        let from = self.from;
        let words = [
            u64::from(from.snapshot),
            from.version,
            from.fragments,
            self.fragment,
            self.start,
            self.end,
            self.written,
        ];
        to_bytes(&words).into()
    }

    fn decode(unit: &ReadUnit) -> Result<Self> {
        match words(&unit.descriptor) {
            Some(
                [
                    snapshot @ 0..=1,
                    version,
                    fragments,
                    fragment,
                    start,
                    end,
                    written,
                ],
            ) if unit.version == UNIT_VERSION => Ok(Self {
                from: Offset {
                    snapshot: snapshot == 1,
                    version,
                    fragments,
                    table: 0,
                },
                fragment,
                start,
                end,
                written,
            }),
            _ => Err(internal("not a Lance stream read unit")),
        }
    }
}

/// What one trigger may still read.
#[derive(Debug, Default)]
struct Budget {
    rows: Option<u64>,
    fragments: Option<u64>,
    bytes: Option<u64>,
    started: bool,
}

impl Budget {
    fn new(limit: &ReadLimit) -> Self {
        let mut budget = Self::default();
        // `All` wins over every other limit of a composite.
        if !limit.reads_all() {
            budget.tighten(limit);
        }
        budget
    }

    fn tighten(&mut self, limit: &ReadLimit) {
        let tighter = |own: &mut Option<u64>, n: u64| *own = Some(own.map_or(n, |o| o.min(n)));
        match limit {
            // The Lance stream has no limit option of its own.
            ReadLimit::SourceDefault | ReadLimit::All => {}
            ReadLimit::MaxRows(n) => tighter(&mut self.rows, *n),
            ReadLimit::MaxFiles(n) => tighter(&mut self.fragments, *n),
            ReadLimit::MaxBytes(n) => tighter(&mut self.bytes, *n),
            ReadLimit::Composite(limits) => limits.iter().for_each(|l| self.tighten(l)),
        }
    }

    /// Whether a fragment in `units` is read too. The first one always is, or a fragment over the
    /// limit would hold the stream for good.
    fn admits(&mut self, units: &[ScanUnit]) -> bool {
        let rows = units.iter().map(|u| u.rows.end - u.rows.start).sum();
        // An unknown size counts as nothing; the row and file limits still hold.
        let bytes = units.iter().filter_map(|u| u.bytes).sum();
        let costs = [
            (&mut self.rows, rows),
            (&mut self.fragments, 1),
            (&mut self.bytes, bytes),
        ];
        let fits = costs
            .iter()
            .all(|(left, cost)| left.is_none_or(|left| *cost <= left));
        if !fits && self.started {
            return false;
        }
        for (left, cost) in costs {
            *left = left.map(|left| left.saturating_sub(cost));
        }
        self.started = true;
        true
    }
}

/// What a version means to a stream of appended rows.
#[derive(Debug, PartialEq, Eq)]
enum Change {
    /// It added this many fragments, the newest of the version; `None`: all of them are new.
    Appended(Option<usize>),
    /// The same rows as the version before.
    Nothing,
    /// It removed or replaced rows.
    Rewrote,
}

fn change(version: u64, operation: Option<&Operation>) -> Change {
    match operation {
        Some(Operation::Append { fragments }) => Change::Appended(Some(fragments.len())),
        // The version that made the table.
        _ if version == 1 => Change::Appended(None),
        Some(Operation::Update {
            removed_fragment_ids,
            updated_fragments,
            new_fragments,
            ..
        }) if removed_fragment_ids.is_empty() && updated_fragments.is_empty() => {
            Change::Appended(Some(new_fragments.len()))
        }
        Some(Operation::Delete {
            updated_fragments,
            deleted_fragment_ids,
            ..
        }) if updated_fragments.is_empty() && deleted_fragment_ids.is_empty() => Change::Nothing,
        Some(
            Operation::Rewrite { .. }
            | Operation::ReserveFragments { .. }
            | Operation::CreateIndex { .. }
            | Operation::UpdateConfig { .. }
            | Operation::UpdateBases { .. }
            | Operation::UpdateMemWalState { .. }
            | Operation::Project { .. }
            | Operation::Merge { .. }
            | Operation::DataReplacement {
                data_change: false, ..
            },
        ) => Change::Nothing,
        _ => Change::Rewrote,
    }
}

/// The columns of one version that make up the stream's, `None` for one it did not have yet.
type Columns = Vec<Option<usize>>;

/// What one version adds: when it was written, and the units of each fragment in the order of
/// their ids.
type Added = (Offset, u64, Vec<Vec<ScanUnit>>);

struct Inner {
    location: LanceLocation,
    options: LanceStreamOptions,
    /// The version whose schema is the stream's.
    opened: u64,
    stored: LanceSchema,
    schema: SchemaRef,
}

impl Inner {
    /// Which columns of `table` are the stream's. A column is the same one when both its id and
    /// its name are: ids start again when a table is overwritten, and names when a column is
    /// dropped and added.
    fn columns(&self, table: &Table, read: &ReadSchemas) -> Result<Columns> {
        let version = table.version_id();
        let differs = |column: &str| {
            let operation = format!(
                "streaming version {version}, whose column `{column}` is not as in version {} the \
                 query started with; restart the query, with a new checkpoint if that does not help",
                self.opened
            );
            unsupported(&self.location.name, operation)
        };
        let theirs = &table.schema().fields;
        let ours = &self.stored.fields;
        // A column of an older version that the stream lacks was dropped since.
        if version > self.opened
            && let Some(new) = theirs
                .iter()
                .find(|t| ours.iter().all(|o| o.id != t.id || o.name != t.name))
        {
            return Err(differs(&new.name));
        }
        ours.iter()
            .zip(self.schema.fields())
            .map(|(own, field)| {
                let at = theirs
                    .iter()
                    .position(|t| t.id == own.id || t.name == own.name);
                let Some(at) = at else {
                    return if field.is_nullable() {
                        Ok(None)
                    } else {
                        Err(differs(&own.name))
                    };
                };
                let same = theirs
                    .get(at)
                    .is_some_and(|t| t.id == own.id && t.name == own.name)
                    && read.pruned.fields().get(at).is_some_and(|t| {
                        t.data_type() == field.data_type()
                            && (field.is_nullable() || !t.is_nullable())
                    });
                if same {
                    Ok(Some(at))
                } else {
                    Err(differs(&own.name))
                }
            })
            .collect()
    }

    /// The fragments that count at `from`, with those already read.
    async fn added(&self, from: Offset) -> Result<Added> {
        let name = &self.location.name;
        let version = from.version;
        let table = open(&self.location, &LanceRef::Version(version)).await?;
        let mut fragments = table.get_fragments();
        fragments.sort_unstable_by_key(|f| f.metadata().id);
        if !from.snapshot {
            let transaction = table
                .read_transaction_by_version(version)
                .await
                .map_err(|e| from_lance(&e, name))?;
            match change(version, transaction.as_ref().map(|t| &t.operation)) {
                Change::Appended(None) => {}
                // Ids only grow, and the transaction does not have the ones that were given.
                Change::Appended(Some(new)) => {
                    let old = fragments
                        .len()
                        .checked_sub(new)
                        .ok_or_else(|| internal("a Lance version without its new fragments"))?;
                    fragments.drain(..old);
                }
                Change::Rewrote if !self.options.skip_change_commits => {
                    let operation = format!(
                        "streaming version {version}, which deletes, updates or overwrites rows; \
                         set the option skipChangeCommits to true to skip such versions"
                    );
                    return Err(unsupported(name, operation));
                }
                Change::Nothing | Change::Rewrote => fragments.clear(),
            }
        }
        if !fragments.is_empty() {
            // Before the rows are planned, so the query stops at the version that differs.
            self.columns(&table, &ReadSchemas::new(table.schema(), None, name)?)?;
        }
        let units = futures::stream::iter(fragments)
            .map(|fragment| async move { units_of(&fragment).await }.boxed())
            .buffered(COUNTING)
            .try_collect()
            .await
            .map_err(|e| from_lance(&e, name))?;
        Ok((from, written_at(&table), units))
    }

    /// What each version adds, from `from` through version `end`.
    fn walk(&self, from: Offset, end: u64) -> BoxStream<'_, Result<Added>> {
        let later = (from.version.saturating_add(1)..=end).map(Offset::before);
        let first = (from.version <= end).then_some(from);
        futures::stream::iter(first.into_iter().chain(later))
            .map(|at| self.added(at).boxed())
            .buffered(COUNTING)
            .boxed()
    }

    /// When `version` was written, as [`Offset::table`] keeps it.
    async fn written(&self, version: u64) -> Result<u64> {
        let table = open(&self.location, &LanceRef::Version(version)).await?;
        Ok(written_at(&table))
    }

    /// [`Self::written`], or 0 (unknown) when cleaning up old versions removed `version`: a
    /// version that is gone says nothing about the table.
    async fn written_if_kept(&self, version: u64) -> Result<u64> {
        let error = match self.written(version).await {
            Ok(written) => return Ok(written),
            Err(error) => error,
        };
        let table = open(&self.location, &LanceRef::Latest).await?;
        match table.versions().await {
            Ok(all) if all.iter().all(|v| v.version != version) => Ok(0),
            _ => Err(error),
        }
    }

    /// The error of a stream whose table was written again at the same location.
    fn replaced(&self, version: u64, found: &str) -> KrishivError {
        let operation = format!(
            "streaming on from version {version}, as {found}: the table was replaced; start the \
             query with a new checkpoint"
        );
        unsupported(&self.location.name, operation)
    }

    /// The newest version, when the table at this location is still the one `at` was read from.
    async fn unreplaced(&self, at: Offset) -> Result<u64> {
        let table = open(&self.location, &LanceRef::Latest).await?;
        let latest = table.version_id();
        let read = at.read();
        if latest < read {
            return Err(self.replaced(read, &format!("its newest version is {latest}")));
        }
        if at.table != 0 && read > 0 {
            let written = self.written_if_kept(read).await?;
            if written != 0 && written != at.table {
                return Err(self.replaced(read, "another table wrote that version"));
            }
        }
        Ok(latest)
    }

    async fn latest(&self, from: Offset, limit: &ReadLimit) -> Result<Offset> {
        let latest = self.unreplaced(from).await?;
        let mut budget = Budget::new(limit);
        let mut at = from;
        let mut versions = self.walk(from, latest);
        'versions: while let Some((offset, _, fragments)) = versions.try_next().await? {
            at = offset;
            for units in fragments.iter().skip(index(offset.fragments)?) {
                if !budget.admits(units) {
                    break 'versions;
                }
                at.fragments += 1;
            }
            at = Offset::before(offset.version + 1);
        }
        if at != from && at.read() > 0 {
            at.table = if at.read() == from.read() && from.table != 0 {
                from.table
            } else {
                self.written(at.read()).await?
            };
        }
        Ok(at)
    }

    async fn units(&self, split: &SplitId, from: Offset, to: Offset) -> Result<Vec<ReadUnit>> {
        // A replayed epoch names its versions by number: check that they are still this table's.
        self.unreplaced(to).await?;
        // An offset before a version's first fragment ends with the version before.
        let end = if to.snapshot || to.fragments > 0 {
            to.version
        } else {
            to.version.saturating_sub(1)
        };
        let mut units = Vec::new();
        let mut versions = self.walk(from, end);
        while let Some((offset, written, fragments)) = versions.try_next().await? {
            let last = offset.version == to.version && offset.snapshot == to.snapshot;
            let until = if last {
                index(to.fragments)?
            } else {
                fragments.len()
            };
            if until > fragments.len() {
                return Err(internal(
                    "a Lance stream offset past the end of its version",
                ));
            }
            let read = fragments.iter().zip(0_u64..).take(until);
            for (scans, at) in read.skip(index(offset.fragments)?) {
                for scan in scans {
                    let unit = Unit {
                        from: Offset {
                            fragments: at,
                            table: 0,
                            ..offset
                        },
                        fragment: scan.fragment,
                        start: scan.rows.start,
                        end: scan.rows.end,
                        written,
                    };
                    units.push(ReadUnit {
                        split: split.clone(),
                        index: u32::try_from(units.len())
                            .map_err(|_| internal("too many Lance read units"))?,
                        version: UNIT_VERSION,
                        descriptor: unit.encode(),
                    });
                }
            }
        }
        // The walk opens versions by number too: a table replaced during it is another one now.
        self.unreplaced(to).await?;
        Ok(units)
    }

    async fn reader(self: Arc<Self>, unit: Unit) -> Result<LanceReader> {
        let name = &self.location.name;
        let lance = |e: lance_core::Error| from_lance(&e, name);
        let table = open(&self.location, &LanceRef::Version(unit.from.version)).await?;
        if unit.written != 0 && written_at(&table) != unit.written {
            return Err(self.replaced(unit.from.version, "another table wrote that version"));
        }
        let schemas = ReadSchemas::new(table.schema(), None, name)?;
        let columns = self.columns(&table, &schemas)?;
        let fragment = table
            .get_fragment(index(unit.fragment)?)
            .ok_or_else(|| internal("a Lance read unit of a fragment its version lacks"))?;
        let config = FragReadConfig::default()
            .with_row_address(schemas.blobs || schemas.read.fields.is_empty());
        let rows = unit.start..unit.end;
        let batches = fragment
            .open(&schemas.read, config)
            .await
            .map_err(lance)?
            .read_ranges([rows].into(), BATCH_ROWS)
            .await
            .map_err(lance)?;
        Ok(LanceReader {
            table: Arc::new(table),
            schemas,
            columns,
            batches,
            pending: None,
            described: None,
            memory: None,
            from: unit.from,
            source: self,
        })
    }
}

/// When the version `table` has open was written, as [`Offset::table`] keeps it.
fn written_at(table: &Table) -> u64 {
    u64::try_from(table.manifest().timestamp_nanos).unwrap_or(0)
}

fn index(n: u64) -> Result<usize> {
    usize::try_from(n).map_err(|_| internal("a Lance fragment number out of range"))
}

/// A Lance table as the source of a streaming query.
///
/// It starts with the rows the table has, or where [`LanceStreamOptions::start`] says, and then
/// emits what each later version appends. Versions that only move rows or change properties are
/// skipped. One that deletes, updates or overwrites rows fails the query, unless
/// [`LanceStreamOptions::skip_change_commits`] is set. So does a version that was cleaned up
/// before the stream read it: its rows cannot be told apart any more.
///
/// The schema is the one the table has when the source is made. A query must be restarted to read
/// a column added later; it reads NULL for that column from versions that lack it.
#[derive(Clone)]
pub struct LanceStreamSource {
    id: SourceId,
    split: SplitId,
    inner: Arc<Inner>,
    memory: Option<Arc<ConsumerHandle>>,
}

impl fmt::Debug for LanceStreamSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceStreamSource")
            .field("id", &self.id)
            .field("table", &self.inner.location.name)
            .field("options", &self.inner.options)
            .finish_non_exhaustive()
    }
}

impl LanceStreamSource {
    /// Charges the blobs a reader loads to `consumer`. Without it, a row whose blobs are larger
    /// than one block is refused.
    #[must_use]
    pub fn with_memory(mut self, consumer: Arc<ConsumerHandle>) -> Self {
        self.memory = Some(consumer);
        self
    }

    /// The source `id` of a query, over the table at `location`.
    ///
    /// # Errors
    /// When the table cannot be opened or has a type the engine lacks.
    pub async fn open(
        id: SourceId,
        location: LanceLocation,
        options: LanceStreamOptions,
    ) -> Result<Self> {
        let table = open(&location, &LanceRef::Latest).await?;
        let schema = ReadSchemas::new(table.schema(), None, &location.name)?.pruned;
        Ok(Self {
            id,
            split: SplitId::new("0"),
            memory: None,
            inner: Arc::new(Inner {
                options,
                opened: table.version_id(),
                stored: table.schema().clone(),
                schema,
                location,
            }),
        })
    }

    async fn start(&self) -> Result<SourceOffset> {
        let inner = &self.inner;
        let latest = open(&inner.location, &LanceRef::Latest).await?.version_id();
        let start = match inner.options.start {
            LanceStreamStart::Snapshot => Offset {
                snapshot: true,
                ..Offset::before(latest)
            },
            LanceStreamStart::Latest => Offset::before(latest + 1),
            LanceStreamStart::Version(version) if version <= latest => Offset::before(version),
            LanceStreamStart::Version(version) => {
                let reason = format!("the newest version of the table is {latest}");
                return Err(invalid(STARTING_VERSION, &version.to_string(), &reason));
            }
        };
        let start = match start.read() {
            0 => start,
            read => Offset {
                table: inner.written_if_kept(read).await?,
                ..start
            },
        };
        Ok(start.encode())
    }
}

impl StreamSource for LanceStreamSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.inner.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn may_lose(&self) -> bool {
        self.inner.options.skip_change_commits
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![self.split.clone()])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        self.start().boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let from = start
                .get(&self.split)
                .ok_or_else(|| internal("a Lance stream without a start offset"))?;
            let to = self.inner.latest(Offset::decode(from)?, limit).await?;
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
            let to = to.ok_or_else(|| internal("the Lance source has no unbounded read"))?;
            let (from, to) = (Offset::decode(&from)?, Offset::decode(&to)?);
            self.inner.units(&split, from, to).await
        }
        .boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        async move {
            let unit = Unit::decode(&unit)?;
            let mut reader = Arc::clone(&self.inner).reader(unit).await?;
            reader.memory = self.memory.as_ref().map(ConsumerHandle::reservation);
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
            "the Lance source does not run in the continuous profile",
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

/// Reads the rows of one unit.
struct LanceReader {
    source: Arc<Inner>,
    table: Arc<Table>,
    schemas: ReadSchemas,
    columns: Columns,
    batches: ReadBatchFutStream,
    /// The batch being read: kept here, so a dropped `read` loses no rows.
    pending: Option<ReadBatchFut>,
    /// Rows read but not yet returned.
    described: Option<arrow_array_59::RecordBatch>,
    from: Offset,
    /// Holds the blobs of the last block returned.
    memory: Option<Reservation>,
}

impl LanceReader {
    async fn read(&mut self) -> Result<Option<RecordBatch>> {
        let name = &self.source.location.name;
        // A dropped call must lose no rows: everything taken stays in `self` across each await.
        if self.described.is_none() {
            if self.pending.is_none() {
                self.pending = self.batches.next().await;
            }
            let Some(pending) = self.pending.as_mut() else {
                return Ok(None);
            };
            let read = pending.await;
            self.pending = None;
            self.described = Some(read.map_err(|e| from_lance(&e, name))?);
        }
        let Some(described) = self.described.clone() else {
            return Ok(None);
        };
        let mut batch = described.clone();
        if self.schemas.blobs && batch.num_rows() > 0 {
            let view = &self.schemas.view;
            let (rows, bytes) =
                rows_within(view, &batch, BLOB_BATCH_BYTES).map_err(|e| from_lance(&e, name))?;
            if let Some(memory) = &mut self.memory {
                memory.shrink(memory.size());
                memory.try_grow(usize::try_from(bytes).unwrap_or(usize::MAX))?;
            } else if bytes > BLOB_BATCH_BYTES {
                let what = format!("streaming a row with {bytes} bytes of blobs without memory");
                return Err(unsupported(name, what));
            }
            batch = batch.slice(0, rows);
            batch = materialize_blob_v2_binary_batch(&self.table, view, batch)
                .await
                .map_err(|e| from_lance(&e, name))?;
        }
        let taken = batch.num_rows();
        self.described = (taken < described.num_rows())
            .then(|| described.slice(taken, described.num_rows() - taken));
        let batch = record_batch_59_to_60(&stored_only(&batch)?)?;
        let rows = batch.num_rows();
        let batch = self.schemas.engine_batch(&batch)?;
        let columns = self
            .columns
            .iter()
            .zip(self.source.schema.fields())
            .map(|(at, field)| match at {
                Some(at) => batch
                    .columns()
                    .get(*at)
                    .cloned()
                    .ok_or_else(|| internal("a Lance batch without a column of its version")),
                None => Ok(new_null_array(field.data_type(), rows)),
            })
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let schema = Arc::clone(&self.source.schema);
        RecordBatch::try_new_with_options(schema, columns, &options)
            .map(Some)
            .map_err(|e| internal(&e.to_string()))
    }
}

impl SplitReader for LanceReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        async move {
            loop {
                match self.read().await? {
                    // Every row of the batch was deleted.
                    Some(batch) if batch.num_rows() == 0 => {}
                    Some(batch) => return Ok(SplitEvent::Data(Batch::new(batch))),
                    None => return Ok(SplitEvent::End),
                }
            }
        }
        .boxed()
    }

    /// The start of the unit's fragment: only the continuous profile asks for more.
    fn position(&self) -> SourceOffset {
        self.from.encode()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unit(rows: u64, bytes: Option<u64>) -> Vec<ScanUnit> {
        vec![ScanUnit {
            fragment: 0,
            rows: 0..rows,
            bytes,
        }]
    }

    #[test]
    fn offsets_and_units_survive_encoding() {
        let from = Offset {
            snapshot: true,
            version: 7,
            fragments: 3,
            table: 5,
        };
        assert_eq!(Offset::decode(&from.encode()).unwrap(), from);
        let old = SourceOffset::new(1, &to_bytes(&[1, 7, 3]));
        assert_eq!(Offset::decode(&old).unwrap(), Offset { table: 0, ..from });
        assert!(Offset::decode(&SourceOffset::new(OFFSET_VERSION, &[0; 31])).is_err());
        assert!(Offset::decode(&SourceOffset::new(OFFSET_VERSION, &[2; 32])).is_err());
        assert!(Offset::decode(&SourceOffset::new(3, &[0; 32])).is_err());

        let unit = Unit {
            from: Offset { table: 0, ..from },
            fragment: 9,
            start: 10,
            end: 20,
            written: 5,
        };
        let mut read = ReadUnit {
            split: SplitId::new("0"),
            index: 0,
            version: UNIT_VERSION,
            descriptor: unit.encode(),
        };
        assert_eq!(Unit::decode(&read).unwrap(), unit);
        read.version = 2;
        assert!(Unit::decode(&read).is_err());
    }

    #[test]
    fn a_budget_admits_the_first_fragment_and_then_what_fits() {
        let mut rows = Budget::new(&ReadLimit::MaxRows(10));
        assert!(rows.admits(&unit(50, None)));
        assert!(!rows.admits(&unit(1, None)));

        let limits = vec![ReadLimit::MaxFiles(2), ReadLimit::MaxBytes(100)];
        let mut both = Budget::new(&ReadLimit::Composite(limits));
        assert!(both.admits(&unit(1, Some(60))));
        assert!(!both.admits(&unit(1, Some(60))));
        assert!(both.admits(&unit(1, Some(40))));
        assert!(!both.admits(&unit(1, None)));

        let mut all = Budget::new(&ReadLimit::All);
        assert!((0..5).all(|_| all.admits(&unit(u64::MAX, Some(u64::MAX)))));
    }

    #[test]
    fn versions_are_told_apart_by_their_operation() {
        let append = Operation::Append { fragments: vec![] };
        assert_eq!(change(4, Some(&append)), Change::Appended(Some(0)));
        let restore = Operation::Restore { version: 1 };
        assert_eq!(change(1, Some(&restore)), Change::Appended(None));
        assert_eq!(change(2, Some(&restore)), Change::Rewrote);
        assert_eq!(change(2, None), Change::Rewrote);
        let reserve = Operation::ReserveFragments { num_fragments: 1 };
        assert_eq!(change(2, Some(&reserve)), Change::Nothing);
    }
}
