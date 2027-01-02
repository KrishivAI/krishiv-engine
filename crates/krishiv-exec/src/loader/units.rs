// SPDX-License-Identifier: Apache-2.0
//! The units of a loader plan: the row groups of a table's files, how many
//! rows and bytes the query keeps of each, and how one of them is read.
//!
//! - [`list_units`] reads the footers and lists the row groups in **plan
//!   order**: files by store and path, then row groups as the file has them.
//!   Row groups without rows are left out.
//! - [`count_rows`] fills in the rows of [`LoaderUnit::size`]. With a filter
//!   every unit is scanned once; without one the footers have the rows.
//! - [`list_costs`] has what the scan itself holds for each unit with rows,
//!   from the footers ([`UnitCost`]).
//! - [`measure_units`] fills in the bytes. Without a filter one unit is decoded
//!   to learn them, the small ones, and more when the query gives text or lists.
//!   Either way the columns the scan reads are measured on up to three units,
//!   for the memory decoding takes.
//! - [`bind_units`] is the check a saved plan makes before it reads: every
//!   file it names is still there, unchanged.
//! - [`UnitReader`] reads one unit's rows in file order. [`PlanUnitReader`]
//!   does it by running the query's physical plan with the scan narrowed to
//!   that row group ([`scan_splits`]).

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array as _, RecordBatch};
use arrow_buffer::{Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, Schema};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use krishiv_common::error::{KrishivError, KrishivMlLoaderUnitChanged};
use krishiv_io::split::{FilePartition, FileSplit};
use krishiv_io::{
    ByteRange, FileFormat, FormatOptions, IoContext, MetadataNeeds, ScanRequest, UnitCost,
    VersionToken, unit_costs,
};
use krishiv_memory::{ConsumerHandle, MemoryPool};

use super::UnitSize;
use crate::context::QueryContext;
use crate::error::{Result, internal};
use crate::executor::{Executor, run_blocking};
use crate::physical::{
    PhysicalPlan, ScanId, ScanSplits, SplitFileRef, TaskSpec, WorkerContext, file_request,
    instantiate_task, scan_alone,
};
use crate::runner::QueryRunner;
use crate::views::{compact_views, has_views};

/// Footers read at once.
const FOOTERS_AT_ONCE: usize = 32;

/// What a unit is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UnitKind {
    /// One row group of a Parquet file.
    ParquetRowGroup,
}

/// One unit of a loader plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoaderUnit {
    /// What it is.
    pub kind: UnitKind,
    /// The file, with the version it was planned at.
    pub file: SplitFileRef,
    /// The row group's index in the file.
    pub group: u32,
    /// The row group's bytes in the file.
    pub bytes: Range<u64>,
    /// The row group's rows, before the query's filter.
    pub group_rows: u64,
    /// What the query keeps of it ([`count_rows`], [`measure_units`]).
    pub size: UnitSize,
}

impl LoaderUnit {
    /// The unit as an error names it.
    fn name(&self) -> String {
        format!("{} row group {}", path_of(&self.file), self.group)
    }
}

fn path_of(file: &SplitFileRef) -> String {
    file.to_file_ref().display_path()
}

fn changed(path: String, reason: impl Into<String>) -> KrishivError {
    KrishivMlLoaderUnitChanged {
        path,
        reason: reason.into(),
    }
    .into()
}

/// The order of files in a plan; it does not depend on the listing.
pub(super) fn file_key(file: &SplitFileRef) -> (String, String) {
    (file.store.to_string(), file.path.to_string())
}

/// Lists the row groups of `files` in plan order, their sizes not counted.
///
/// # Errors
/// A footer that cannot be read.
pub async fn list_units(
    io: &IoContext,
    format: &dyn FileFormat,
    options: &FormatOptions,
    mut files: Vec<SplitFileRef>,
) -> Result<Vec<LoaderUnit>> {
    files.sort_by_cached_key(file_key);
    let per_file: Vec<Vec<LoaderUnit>> = stream::iter(files)
        .map(|file| file_units(io, format, options, file))
        .buffered(FOOTERS_AT_ONCE)
        .try_collect()
        .await?;
    Ok(per_file.into_iter().flatten().collect())
}

async fn file_units(
    io: &IoContext,
    format: &dyn FileFormat,
    options: &FormatOptions,
    file: SplitFileRef,
) -> Result<Vec<LoaderUnit>> {
    let listed = file.to_file_ref();
    let metadata = io
        .read_metadata(format, &listed, MetadataNeeds::new(false, false), options)
        .await?;
    // No column and no predicate: every row group is planned, none pruned.
    let request = ScanRequest::new(Arc::new(Schema::empty()), Vec::new());
    let planned = format
        .plan_units(metadata.as_ref(), &ByteRange::whole(file.size), &request)
        .map_err(|e| e.into_error(&listed.display_path()))?;
    planned
        .units
        .into_iter()
        .filter(|u| u.rows > 0)
        .map(|u| {
            Ok(LoaderUnit {
                kind: UnitKind::ParquetRowGroup,
                file: file.clone(),
                group: u32::try_from(u.index)
                    .map_err(|_| internal(format!("row group index {} is too large", u.index)))?,
                bytes: u.bytes,
                group_rows: u.rows,
                size: UnitSize::default(),
            })
        })
        .collect()
}

/// What decoding each of `units` holds, in their order, for the columns
/// `request` reads ([`PlanUnitReader::file_request`]). Reads footers only.
///
/// A unit without kept rows ([`count_rows`]) is never read again and costs
/// nothing. A file of only such units is not opened: the query may read none
/// of it, and its columns need not fit the table.
///
/// # Errors
/// A footer that cannot be read; `KRISHIV_ML_LOADER.UNIT_CHANGED` when a
/// file no longer has a unit.
pub async fn list_costs(
    io: &IoContext,
    format: &dyn FileFormat,
    options: &FormatOptions,
    units: &[LoaderUnit],
    request: &ScanRequest,
) -> Result<Vec<UnitCost>> {
    // Collected first: a stream that maps borrowed units is not `Send` for every lifetime.
    let reads: Vec<_> = units
        .chunk_by(|a, b| a.file == b.file)
        .map(|of_file| file_costs(io, format, options, of_file, request))
        .collect();
    let per_file: Vec<Vec<UnitCost>> = stream::iter(reads)
        .buffered(FOOTERS_AT_ONCE)
        .try_collect()
        .await?;
    Ok(per_file.into_iter().flatten().collect())
}

async fn file_costs(
    io: &IoContext,
    format: &dyn FileFormat,
    options: &FormatOptions,
    units: &[LoaderUnit],
    request: &ScanRequest,
) -> Result<Vec<UnitCost>> {
    if units.iter().all(|unit| unit.size.rows == 0) {
        return Ok(vec![UnitCost::default(); units.len()]);
    }
    let file = units[0].file.to_file_ref();
    let costs: HashMap<usize, UnitCost> = unit_costs(io, format, &file, request, options)
        .await?
        .into_iter()
        .collect();
    units
        .iter()
        .map(|unit| {
            if unit.size.rows == 0 {
                return Ok(UnitCost::default());
            }
            costs
                .get(&(unit.group as usize))
                .cloned()
                .ok_or_else(|| changed(unit.name(), "the file no longer has it"))
        })
        .collect()
}

/// Whether a file listed now is the file the plan was made from: the same
/// `ETag`, else the same modification time and size.
pub(super) fn same_version(planned: &SplitFileRef, now: &SplitFileRef) -> bool {
    match (&planned.version, &now.version) {
        (VersionToken::ETag(a), VersionToken::ETag(b)) => a == b,
        (VersionToken::Immutable, VersionToken::Immutable) => planned.size == now.size,
        _ => {
            planned.size == now.size
                && planned.modified_micros.is_some()
                && planned.modified_micros == now.modified_micros
        }
    }
}

/// Binds a plan's units to the table's files now: the units to read, and how
/// many files are new. The plan does not read those.
///
/// Only the returned units may be read. A plan file names a store by its
/// location, without the settings and credentials it was opened with, and is
/// untrusted: the store and file to open always come from `current`, the
/// files the query lists for this user.
///
/// # Errors
/// `KRISHIV_ML_LOADER.UNIT_CHANGED` for a planned file that is gone or was
/// written again.
pub fn bind_units(
    units: &[LoaderUnit],
    current: &[SplitFileRef],
) -> Result<(Arc<[LoaderUnit]>, usize)> {
    let now: HashMap<_, _> = current.iter().map(|f| (file_key(f), f)).collect();
    let mut bound = Vec::with_capacity(units.len());
    // A file's units are neighbours in plan order.
    let mut planned = 0;
    for of_file in units.chunk_by(|a, b| a.file == b.file) {
        let file = &of_file[0].file;
        planned += 1;
        let current = match now.get(&file_key(file)) {
            None => return Err(changed(path_of(file), "the file is gone")),
            Some(current) if !same_version(file, current) => {
                return Err(changed(path_of(file), "the file was written again"));
            }
            Some(current) => *current,
        };
        bound.extend(of_file.iter().map(|unit| LoaderUnit {
            file: current.clone(),
            ..unit.clone()
        }));
    }
    Ok((bound.into(), now.len().saturating_sub(planned)))
}

/// The splits that make a scan read `unit` and nothing else.
#[must_use]
pub fn scan_splits(unit: &LoaderUnit) -> ScanSplits {
    ScanSplits::Files {
        files: Arc::from([unit.file.clone()]),
        partitions: vec![FilePartition {
            index: 0,
            splits: vec![FileSplit {
                file: 0,
                // A split owns the row groups whose midpoint it holds: of
                // the row group's own bytes, that is this one alone.
                range: ByteRange::new(unit.bytes.start, unit.bytes.end),
            }],
        }],
    }
}

/// Reads the rows the query keeps of one unit, in file order.
pub trait UnitReader: Send + Sync + fmt::Debug {
    /// The unit's rows. Dropping the stream stops the read.
    fn read(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>>;

    /// The columns the query reads of the unit, before its filter and
    /// expressions: every row of the pages it reads, without the pages its
    /// filter skips. [`measure_units`] measures what decoding takes on them.
    /// The default is for a reader that gives what it reads.
    fn read_inputs(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        self.read(unit)
    }
}

/// Makes the context each unit's query runs in. It must ask for
/// `krishiv.deterministicOrder`: with one driver a unit's rows keep their
/// order.
pub type QueryContexts = Arc<dyn Fn() -> Result<Arc<QueryContext>> + Send + Sync>;

/// Reads units by running the query's physical plan on one row group.
#[derive(Clone)]
pub struct PlanUnitReader {
    plan: Arc<PhysicalPlan>,
    scan: ScanId,
    worker: WorkerContext,
    executor: Arc<dyn Executor>,
    contexts: QueryContexts,
}

impl fmt::Debug for PlanUnitReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlanUnitReader")
            .field("scan", &self.scan)
            .finish_non_exhaustive()
    }
}

impl PlanUnitReader {
    /// A reader of `plan`, whose only file scan is `scan`.
    #[must_use]
    pub fn new(
        plan: Arc<PhysicalPlan>,
        scan: ScanId,
        worker: WorkerContext,
        executor: Arc<dyn Executor>,
        contexts: QueryContexts,
    ) -> Self {
        Self {
            plan,
            scan,
            worker,
            executor,
            contexts,
        }
    }

    /// The request its scan reads files with, without the query's filter.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the scan reads no files.
    pub fn file_request(&self) -> Result<ScanRequest> {
        file_request(&self.plan, &self.worker, self.scan)?
            .ok_or_else(|| internal("a loader query that reads no files".to_owned()))
    }

    async fn start(self, splits: ScanSplits) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let query = (self.contexts)()?;
        if !query.config().deterministic_order {
            return Err(internal(
                "a loader unit is read without krishiv.deterministicOrder".to_owned(),
            ));
        }
        let mut task = TaskSpec::whole();
        task.scans.insert(self.scan, splits);
        let (plan, worker) = (self.plan, self.worker);
        let node = run_blocking(self.executor.as_ref(), move || {
            instantiate_task(&plan, &worker, &task)
        })
        .await?;
        let batches = QueryRunner::new(self.executor).execute(node, query).await?;
        Ok(batches
            .map(|batch| {
                let batch = batch?;
                if !batch.is_unweighted() {
                    return Err(internal("a loader unit gave weighted rows".to_owned()));
                }
                Ok(batch.into_parts().0)
            })
            .boxed())
    }
}

impl UnitReader for PlanUnitReader {
    fn read(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        stream::once(self.clone().start(scan_splits(unit)))
            .try_flatten()
            .boxed()
    }

    fn read_inputs(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        match scan_alone(&self.plan, &self.worker, self.scan) {
            Ok(plan) => Self {
                plan: Arc::new(plan),
                worker: self.worker.clone().with_whole_pages(),
                ..self.clone()
            }
            .read(unit),
            Err(e) => stream::once(async move { Err(e) }).boxed(),
        }
    }
}

/// `batch` without the page buffers its string views share with rows that
/// are not in it.
pub(super) fn owned_views(batch: RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|f| has_views(f.data_type())) {
        return Ok(batch);
    }
    let columns = batch.columns().iter().cloned().map(compact_views).collect();
    RecordBatch::try_new(schema, columns).map_err(|e| internal(e.to_string()))
}

/// The error of a unit that no longer gives the rows the plan counted.
pub(super) fn wrong_rows(unit: &LoaderUnit, rows: u64) -> KrishivError {
    changed(
        unit.name(),
        format!("it gives {rows} rows, the plan counted {}", unit.size.rows),
    )
}

/// What the query keeps of a unit.
#[derive(Debug, Clone, Copy)]
struct Kept {
    rows: u64,
    bytes: u64,
    /// Every row takes the same bytes, whatever its values are.
    fixed: bool,
    /// What a batch of them may take besides its values.
    spare: Spare,
    /// The rows of the longest batch.
    batch: u64,
}

impl Kept {
    /// What a unit of `rows` rows may take more than by its rows, going by this
    /// one. A batch is allocated for as many rows as the longest one has, and
    /// the last of a unit can have few.
    fn spare_bytes(&self, rows: u64) -> u64 {
        scale(self.bytes, self.rows, self.batch).saturating_add(self.spare.bytes(rows))
    }
}

/// What the arrays of a batch take besides the values of its rows.
#[derive(Debug, Clone, Copy, Default)]
struct Spare {
    /// The arrays, those in other arrays too.
    arrays: u64,
    /// The bits that say which values are null, for each row.
    null_bits: u64,
    /// The arrays of values that are text or in a list: each can have one
    /// column's.
    copies: u64,
}

impl Spare {
    fn add(&mut self, field: &Field, a_row: u64, in_list: bool) {
        self.arrays += 1;
        if field.is_nullable() {
            self.null_bits = self.null_bits.saturating_add(a_row);
        }
        match field.data_type() {
            DataType::Struct(fields) => {
                fields.iter().for_each(|f| self.add(f, a_row, in_list));
            }
            DataType::FixedSizeList(item, n) => {
                let items = u64::try_from(*n).unwrap_or(0);
                self.add(item, a_row.saturating_mul(items), in_list);
            }
            // How many items a row has is not in the type.
            DataType::List(item) | DataType::LargeList(item) | DataType::Map(item, _) => {
                self.add(item, 0, true);
            }
            other if in_list || !is_fixed(other) => self.copies += 1,
            _ => {}
        }
    }

    /// The bytes for `rows` rows: [`ARRAY_BYTES`] of each array once, and the
    /// null bits, which the unit that was read may lack.
    fn bytes(self, rows: u64) -> u64 {
        (self.null_bits.saturating_mul(rows) / 8)
            .saturating_add(self.arrays.saturating_mul(ARRAY_BYTES))
    }
}

/// The most an array takes without its values: the array itself, and its
/// buffers rounded up.
const ARRAY_BYTES: u64 = 512;

/// A unit with fewer rows is read for its size: what its arrays take besides
/// the values counts for so few rows.
const SMALL_UNIT_ROWS: u64 = 8192;

/// Whether values of `data_type` all take the same bytes.
fn is_fixed(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null | DataType::Boolean | DataType::FixedSizeBinary(_) => true,
        DataType::FixedSizeList(item, _) => is_fixed(item.data_type()),
        DataType::Struct(fields) => fields.iter().all(|f| is_fixed(f.data_type())),
        other => other.is_primitive(),
    }
}

/// Rows and decoded bytes of `batches`, what a unit gives.
async fn measure(
    mut batches: BoxStream<'static, Result<RecordBatch>>,
    memory: &Arc<ConsumerHandle>,
) -> Result<Kept> {
    let (mut rows, mut bytes, mut fixed) = (0_u64, 0_u64, true);
    let (mut spare, mut longest) = (Spare::default(), 0_u64);
    while let Some(batch) = batches.next().await {
        let batch = owned_views(batch?)?;
        let size = batch.get_array_memory_size();
        // Held while the batch is.
        let mut reservation = memory.reservation();
        reservation.try_grow(size)?;
        rows += batch.num_rows() as u64;
        bytes += size as u64;
        fixed &= batch
            .schema()
            .fields()
            .iter()
            .all(|f| is_fixed(f.data_type()));
        longest = longest.max(batch.num_rows() as u64);
        spare = Spare::default();
        for field in batch.schema().fields() {
            spare.add(field, 1, false);
        }
    }
    Ok(Kept {
        rows,
        bytes,
        fixed,
        spare,
        batch: longest,
    })
}

/// `bytes` of `rows` rows, scaled to `to` rows and rounded up.
fn scale(bytes: u64, rows: u64, to: u64) -> u64 {
    let scaled = (u128::from(bytes) * u128::from(to)).div_ceil(u128::from(rows.max(1)));
    u64::try_from(scaled).unwrap_or(u64::MAX)
}

/// [`measure`] of what the query keeps of `unit`. The read starts when the
/// future is polled, not when it is made.
async fn measure_unit(
    reader: &dyn UnitReader,
    unit: &LoaderUnit,
    memory: &Arc<ConsumerHandle>,
) -> Result<Kept> {
    measure(reader.read(unit), memory).await
}

/// Adds the allocations `data` holds to `out`: where each starts, and its
/// bytes.
fn allocations(data: &ArrayData, out: &mut HashMap<usize, usize>) {
    let nulls = data.nulls().map(NullBuffer::buffer);
    for buffer in data.buffers().iter().chain(nulls) {
        // A foreign buffer has no capacity.
        let bytes = buffer.capacity().max(buffer.len());
        out.insert(buffer.data_ptr().as_ptr().addr(), bytes);
    }
    for child in data.child_data() {
        allocations(child, out);
    }
}

/// The bytes `data` has for its own rows: without the dictionaries and text
/// pages that its rows refer to, of which more rows need no more.
fn row_bytes(data: &ArrayData) -> usize {
    let buffers = match data.data_type() {
        DataType::Utf8View | DataType::BinaryView => &data.buffers()[..1],
        _ => data.buffers(),
    };
    let children = match data.data_type() {
        DataType::Dictionary(..) => &[],
        _ => data.child_data(),
    };
    let nulls = data.nulls().map_or(0, |n| n.len().div_ceil(8));
    nulls
        + buffers.iter().map(Buffer::len).sum::<usize>()
        + children.iter().map(row_bytes).sum::<usize>()
}

/// What a read of a unit took.
#[derive(Debug, Clone, Copy)]
struct Measured {
    /// The bytes of what was read.
    bytes: u64,
    /// An estimate of them had no page been skipped.
    whole: u64,
}

impl Measured {
    /// Of a read that skipped nothing.
    fn all(bytes: u64) -> Self {
        Self {
            bytes,
            whole: bytes,
        }
    }
}

/// The decoded bytes of the columns the query reads of `unit`, as the scan
/// gives them. A dictionary or page that neighbouring batches share counts once,
/// and nothing is copied.
///
/// Where the filter skipped pages, `whole` has the skipped rows too, but not
/// more text pages or dictionaries: how many more there are is not known, and
/// a unit's [`UnitCost`] has them as the file stores them.
async fn measure_inputs(
    reader: &dyn UnitReader,
    unit: &LoaderUnit,
    memory: &Arc<ConsumerHandle>,
) -> Result<Measured> {
    let mut batches = reader.read_inputs(unit);
    let (mut rows, mut total, mut own) = (0_u64, 0_u64, 0_u64);
    // The batch before is held, so that no new allocation has its address.
    let mut before: Option<(RecordBatch, HashMap<usize, usize>)> = None;
    let mut reservation = memory.reservation();
    while let Some(batch) = batches.next().await {
        let batch = batch?;
        rows += batch.num_rows() as u64;
        let mut held = HashMap::new();
        for column in batch.columns() {
            let data = column.to_data();
            allocations(&data, &mut held);
            own = own.saturating_add(row_bytes(&data) as u64);
        }
        let new: usize = held
            .iter()
            .filter(|(at, _)| {
                before
                    .as_ref()
                    .is_none_or(|(_, last)| !last.contains_key(at))
            })
            .map(|(_, bytes)| bytes)
            .sum();
        reservation.try_grow(new)?;
        total = total.saturating_add(new as u64);
        let now: usize = held.values().sum();
        before = Some((batch, held));
        reservation.shrink(reservation.size().saturating_sub(now));
    }
    let skipped = unit.group_rows.saturating_sub(rows);
    Ok(Measured {
        bytes: total,
        whole: total.saturating_add(scale(own, rows, skipped)),
    })
}

/// The units that are measured for the others, of those the query keeps rows
/// of: the one with the most rows, the one with the most bytes in the columns
/// it reads, and the one with the most of those bytes a row. They may be the
/// same unit.
pub(super) struct Samples {
    longest: usize,
    largest: usize,
    widest: usize,
}

impl Samples {
    pub(super) fn of(units: &[LoaderUnit], costs: &[UnitCost]) -> Option<Self> {
        let kept = || (0..units.len()).filter(|&i| units[i].size.rows > 0);
        // Stored bytes a row of `a` against `b`, without dividing.
        let wider = |&a: &usize, &b: &usize| {
            let times =
                |x: usize, y: usize| u128::from(costs[x].stored) * u128::from(units[y].group_rows);
            times(a, b).cmp(&times(b, a))
        };
        Some(Self {
            longest: kept().max_by_key(|&i| units[i].group_rows)?,
            largest: kept().max_by_key(|&i| costs[i].stored)?,
            widest: kept().max_by(wider)?,
        })
    }

    /// The units to measure, each once.
    pub(super) fn each(&self) -> Vec<usize> {
        let mut all = vec![self.longest, self.largest, self.widest];
        all.sort_unstable();
        all.dedup();
        all
    }

    /// The bytes of each unit, from those `measured`, which keep their own.
    ///
    /// Another unit has the bytes a row of the longest. It has more if it is
    /// like the largest or the widest both by its rows and by its bytes in
    /// the file. By one of them alone it need not be: one long row does not
    /// make many short ones long, and a column the query only reads makes no
    /// row it gives longer.
    fn spread(
        &self,
        units: &[LoaderUnit],
        costs: &[UnitCost],
        measured: &[(usize, Measured)],
    ) -> Vec<u64> {
        let estimate = |i: usize| {
            measured
                .iter()
                .map(|&(at, Measured { whole, .. })| {
                    let by_rows = scale(whole, units[at].group_rows, units[i].group_rows);
                    if at == self.longest {
                        return by_rows;
                    }
                    by_rows.min(scale(whole, costs[at].stored, costs[i].stored))
                })
                .max()
                .unwrap_or(0)
        };
        (0..units.len())
            .map(|i| match measured.iter().find(|(at, _)| *at == i) {
                Some((_, own)) => own.bytes,
                None => estimate(i),
            })
            .collect()
    }
}

/// Raises `decoded_bytes` of the units the query keeps rows of to what the
/// scan reserves for them (`costs`) and to what the columns it reads take
/// ([`Samples`]). A unit without kept rows is never read again, so it is
/// neither measured nor raised.
async fn cover_inputs(
    reader: &dyn UnitReader,
    units: &mut [LoaderUnit],
    costs: &[UnitCost],
    samples: &Samples,
    filtered: bool,
    memory: &Arc<ConsumerHandle>,
) -> Result<()> {
    let mut measured = Vec::new();
    for at in samples.each() {
        measured.push((at, measure_inputs(reader, &units[at], memory).await?));
    }
    let inputs = samples.spread(units, costs, &measured);
    for ((unit, inputs), cost) in units.iter_mut().zip(inputs).zip(costs) {
        if unit.size.rows > 0 {
            let decoded = &mut unit.size.decoded_bytes;
            *decoded = inputs.max(cost.reserved(filtered)).max(*decoded);
        }
    }
    Ok(())
}

/// [`measure_unit`] of a unit whose every row the query keeps.
async fn measure_whole(
    reader: &dyn UnitReader,
    unit: &LoaderUnit,
    memory: &Arc<ConsumerHandle>,
) -> Result<Kept> {
    let kept = measure_unit(reader, unit, memory).await?;
    if kept.rows != unit.group_rows {
        return Err(wrong_rows(unit, kept.rows));
    }
    Ok(kept)
}

/// The most bytes that one column of the result can take more in a unit of
/// `rows` rows and the cost `cost` than in as many rows of a unit of `of_rows`
/// rows and the cost `of`.
///
/// It can have its values from several columns, as `coalesce(a, b)` has, so what
/// each of those has more is added up, and what the metadata does not say of the
/// measured unit. Of that, text so short that it takes no bytes of its own is at
/// most 12 bytes a value of the result.
///
/// Fewer values do not make up for longer text, as the metadata does not say
/// whether the query reads a value as bytes or as a number, which has no text.
pub(super) fn growth(of: &UnitCost, of_rows: u64, cost: &UnitCost, rows: u64) -> u64 {
    // Rounded down: one byte less than rounded up.
    let scaled = |bytes| scale(bytes, of_rows, rows).saturating_sub(1);
    let (mut more, mut inline) = (0_u64, 0_u64);
    for (at, c) in cost.columns.iter().enumerate() {
        // Units of one schema have their columns in one order.
        let same = of.columns.get(at).filter(|s| s.path == c.path);
        let same = same.or_else(|| of.columns.iter().find(|s| s.path == c.path));
        let Some(s) = same else {
            more = more.saturating_add(c.values).saturating_add(c.text);
            continue;
        };
        let unsure = (s.values.saturating_add(s.text))
            .saturating_sub(s.least)
            .saturating_sub(s.inline);
        more = more
            .saturating_add(c.values.saturating_sub(scaled(s.values)))
            .saturating_add(c.text.saturating_sub(scaled(s.text)))
            .saturating_add(scale(unsure, of_rows, rows));
        inline = inline.saturating_add(scale(s.inline, of_rows, rows));
    }
    more.saturating_add(inline.min(rows.saturating_mul(12)))
}

/// The bytes a query that keeps every row gives of each unit.
///
/// The unit with the most rows is read, and every unit of few rows
/// ([`SMALL_UNIT_ROWS`]). For rows of one width the others follow by their rows.
/// Text and lists do not: the units `samples` names are read too, and the
/// others estimated from them ([`Samples::spread`]). The footers have how large
/// the columns are decoded ([`UnitCost::decoded`]), and a unit takes at least
/// that. Where columns have longer text or lists than in a measured unit, the
/// query may give them in every column of its result, so what they have more
/// counts once for each ([`growth`], [`Spare::copies`]). Where either is more than
/// twice the estimate, there is long text that the samples lack or a large
/// column the query only reads; the footer does not say which, so that unit is
/// read. So is one whose footer does not have the size.
///
/// The estimate takes what the query does with the values to be as in the
/// samples: the text it makes or takes from a file's partition is as long, the
/// lists it makes have as many values, and where it chooses between columns it
/// chooses the longer one as often.
async fn whole_bytes(
    reader: &dyn UnitReader,
    units: &[LoaderUnit],
    costs: &[UnitCost],
    samples: &Samples,
    at_once: usize,
    memory: &Arc<ConsumerHandle>,
) -> Result<Vec<u64>> {
    let longest = measure_whole(reader, &units[samples.longest], memory).await?;
    let mut measured = vec![(samples.longest, Measured::all(longest.bytes))];
    let mut sizes: Vec<u64> = if longest.fixed {
        units
            .iter()
            .map(|unit| scale(longest.bytes, longest.rows, unit.group_rows))
            .collect()
    } else {
        for at in samples.each() {
            if at != samples.longest {
                let kept = measure_whole(reader, &units[at], memory).await?;
                measured.push((at, Measured::all(kept.bytes)));
            }
        }
        samples.spread(units, costs, &measured)
    };
    let mut unsure = Vec::new();
    for (i, size) in sizes.iter_mut().enumerate() {
        if let Some((_, own)) = measured.iter().find(|(at, _)| *at == i) {
            *size = own.bytes;
            continue;
        }
        let rows = units[i].group_rows;
        let least = if longest.fixed {
            Some(0)
        } else {
            // Each measured unit gives a limit, so the lowest is one.
            let limit = measured
                .iter()
                .filter(|(at, _)| costs[*at].decoded.is_some())
                .map(|&(at, Measured { whole, .. })| {
                    let of = units[at].group_rows;
                    let more = growth(&costs[at], of, &costs[i], rows);
                    scale(whole, of, rows).saturating_add(more.saturating_mul(longest.spare.copies))
                })
                .min();
            costs[i]
                .decoded
                .zip(limit)
                .map(|(decoded, limit)| limit.max(decoded))
        };
        match least {
            Some(least) if rows >= SMALL_UNIT_ROWS && least / 2 <= *size => {
                *size = least.max(*size).saturating_add(longest.spare_bytes(rows));
            }
            _ => unsure.push(i),
        }
    }
    // Collected first, as in `count_rows`.
    let reads: Vec<_> = unsure
        .iter()
        .map(|&i| measure_whole(reader, &units[i], memory))
        .collect();
    let read: Vec<Kept> = stream::iter(reads)
        .buffered(at_once.max(1))
        .try_collect()
        .await?;
    for (i, kept) in unsure.into_iter().zip(read) {
        sizes[i] = kept.bytes;
    }
    Ok(sizes)
}

/// Fills in the rows the query keeps of `units`, and for a query that can drop
/// rows (`filtered`) the bytes of those too. Such a query is run on every unit,
/// `at_once` of them at a time; else the footers have the rows.
///
/// # Errors
/// A read that fails, or a batch `pool` cannot take.
pub async fn count_rows(
    reader: &dyn UnitReader,
    units: &mut [LoaderUnit],
    filtered: bool,
    at_once: usize,
    pool: Arc<dyn MemoryPool>,
) -> Result<()> {
    if !filtered {
        for unit in units {
            unit.size = UnitSize {
                rows: unit.group_rows,
                ..UnitSize::default()
            };
        }
        return Ok(());
    }
    let memory = ConsumerHandle::register(pool, "ml loader sizing", None);
    // Collected first: a stream that maps borrowed units is not `Send` for every lifetime.
    let reads: Vec<_> = units
        .iter()
        .map(|unit| measure_unit(reader, unit, &memory))
        .collect();
    let kept: Vec<Kept> = stream::iter(reads)
        .buffered(at_once.max(1))
        .try_collect()
        .await?;
    for (unit, Kept { rows, bytes, .. }) in units.iter_mut().zip(kept) {
        unit.size = UnitSize {
            rows,
            bytes,
            decoded_bytes: bytes,
        };
    }
    Ok(())
}

/// Fills in the bytes of `units`, whose rows [`count_rows`] has, reading
/// `at_once` of them at a time. `costs` has what the scan holds for each
/// ([`list_costs`]).
///
/// A query that can drop rows (`filtered`) was run on every unit, which gave
/// the bytes it keeps. Otherwise the unit with the most rows is read and every
/// one of few rows, and for text and lists two more, with those whose footer
/// has no decoded size or one far above their estimate.
///
/// Decoding a unit holds the columns the query reads, also those it only
/// filters by or computes from. So `decoded_bytes` is at least what the scan
/// reserves for the unit, and what the columns take decoded
/// ([`UnitReader::read_inputs`]): measured on up to three of the units that
/// keep rows, estimated for the others.
///
/// # Errors
/// A read that fails, a batch `pool` cannot take, `INTERNAL_ERROR` for
/// `costs` of other units, or `KRISHIV_ML_LOADER.UNIT_CHANGED` when an unfiltered
/// unit does not give its row group's rows.
pub async fn measure_units(
    reader: &dyn UnitReader,
    units: &mut [LoaderUnit],
    costs: &[UnitCost],
    filtered: bool,
    at_once: usize,
    pool: Arc<dyn MemoryPool>,
) -> Result<()> {
    if costs.len() != units.len() {
        return Err(internal(format!(
            "{} costs of {} loader units",
            costs.len(),
            units.len()
        )));
    }
    let Some(samples) = Samples::of(units, costs) else {
        return Ok(());
    };
    let memory = ConsumerHandle::register(pool, "ml loader sizing", None);
    if !filtered {
        let sizes = whole_bytes(reader, units, costs, &samples, at_once, &memory).await?;
        for (unit, bytes) in units.iter_mut().zip(sizes) {
            unit.size.bytes = bytes;
            unit.size.decoded_bytes = bytes;
        }
    }
    cover_inputs(reader, units, costs, &samples, filtered, &memory).await
}
