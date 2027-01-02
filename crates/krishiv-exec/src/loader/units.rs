// SPDX-License-Identifier: Apache-2.0
//! The units of a loader plan: the row groups of a table's files, how many
//! rows and bytes the query keeps of each, and how one of them is read.
//!
//! - [`list_units`] reads the footers and lists the row groups in **plan
//!   order**: files by store and path, then row groups as the file has them.
//!   Row groups without rows are left out.
//! - [`count_units`] fills in [`LoaderUnit::size`]. With a filter every unit
//!   is scanned once; without one the footers have the rows, and one or two
//!   units are decoded to learn their bytes. Either way the columns the scan
//!   reads are measured on one or two units, for the memory decoding takes.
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
use arrow_buffer::NullBuffer;
use arrow_data::ArrayData;
use arrow_schema::Schema;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use krishiv_common::error::{KrishivError, KrishivMlLoaderUnitChanged};
use krishiv_io::split::{FilePartition, FileSplit};
use krishiv_io::{
    ByteRange, FileFormat, FormatOptions, IoContext, MetadataNeeds, ScanRequest, VersionToken,
};
use krishiv_memory::{ConsumerHandle, MemoryPool};

use super::UnitSize;
use crate::context::QueryContext;
use crate::error::{Result, internal};
use crate::executor::{Executor, run_blocking};
use crate::physical::{
    PhysicalPlan, ScanId, ScanSplits, SplitFileRef, TaskSpec, WorkerContext, instantiate_task,
    scan_alone,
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
    /// What the query keeps of it ([`count_units`]).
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
    /// filter skips. [`count_units`] measures what decoding takes on them.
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

/// Rows and decoded bytes of `batches`, what a unit gives.
async fn measure(
    mut batches: BoxStream<'static, Result<RecordBatch>>,
    memory: &Arc<ConsumerHandle>,
) -> Result<(u64, u64)> {
    let (mut rows, mut bytes) = (0_u64, 0_u64);
    while let Some(batch) = batches.next().await {
        let batch = owned_views(batch?)?;
        let size = batch.get_array_memory_size();
        // Held while the batch is.
        let mut reservation = memory.reservation();
        reservation.try_grow(size)?;
        rows += batch.num_rows() as u64;
        bytes += size as u64;
    }
    Ok((rows, bytes))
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
) -> Result<(u64, u64)> {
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

/// Rows and decoded bytes of the columns the query reads of `unit`, as the
/// scan gives them. A dictionary or page that neighbouring batches share counts once,
/// and nothing is copied.
async fn measure_inputs(
    reader: &dyn UnitReader,
    unit: &LoaderUnit,
    memory: &Arc<ConsumerHandle>,
) -> Result<(u64, u64)> {
    let mut batches = reader.read_inputs(unit);
    let (mut rows, mut total) = (0_u64, 0_u64);
    // The batch before is held, so that no new allocation has its address.
    let mut before: Option<(RecordBatch, HashMap<usize, usize>)> = None;
    let mut reservation = memory.reservation();
    while let Some(batch) = batches.next().await {
        let batch = batch?;
        rows += batch.num_rows() as u64;
        let mut held = HashMap::new();
        for column in batch.columns() {
            allocations(&column.to_data(), &mut held);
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
    Ok((rows, total))
}

/// The bytes of a unit in its file.
fn file_bytes(unit: &LoaderUnit) -> u64 {
    unit.bytes.end.saturating_sub(unit.bytes.start)
}

/// The units that are measured for the others: the one with the most rows and
/// the one with the most bytes in its file, of those the query keeps rows of.
/// They may be the same unit.
#[derive(Clone, Copy)]
struct Samples {
    longest: usize,
    largest: usize,
}

impl Samples {
    fn of(units: &[LoaderUnit]) -> Option<Self> {
        let kept = || units.iter().enumerate().filter(|(_, u)| u.size.rows > 0);
        Some(Self {
            longest: kept().max_by_key(|(_, u)| u.group_rows)?.0,
            largest: kept().max_by_key(|(_, u)| file_bytes(u))?.0,
        })
    }

    /// The bytes of each unit, from the rows read and the bytes they took of
    /// the longest and of the largest.
    ///
    /// These two keep what was measured. Another unit is estimated from both,
    /// by its rows and by its bytes in the file, and gets the larger. Where
    /// the filter skipped pages of a measured unit, the estimates take its
    /// rows as if all had been read: another unit may skip none.
    fn spread(self, units: &[LoaderUnit], longest: (u64, u64), largest: (u64, u64)) -> Vec<u64> {
        let most = &units[self.largest];
        let whole = scale(largest.1, largest.0, most.group_rows);
        let estimate = |unit: &LoaderUnit| {
            scale(longest.1, longest.0, unit.group_rows).max(scale(
                whole,
                file_bytes(most),
                file_bytes(unit),
            ))
        };
        (0..)
            .zip(units)
            .map(|(i, unit)| match i {
                i if i == self.longest => longest.1,
                i if i == self.largest => largest.1,
                _ => estimate(unit),
            })
            .collect()
    }
}

/// Raises `decoded_bytes` of the units the query keeps rows of to what the
/// columns it reads take ([`Samples`]). A unit without kept rows is never
/// read again, so it is neither measured nor raised.
async fn cover_inputs(
    reader: &dyn UnitReader,
    units: &mut [LoaderUnit],
    memory: &Arc<ConsumerHandle>,
) -> Result<()> {
    let Some(samples) = Samples::of(units) else {
        return Ok(());
    };
    let longest = measure_inputs(reader, &units[samples.longest], memory).await?;
    let largest = if samples.longest == samples.largest {
        longest
    } else {
        measure_inputs(reader, &units[samples.largest], memory).await?
    };
    let inputs = samples.spread(units, longest, largest);
    for (unit, inputs) in units.iter_mut().zip(inputs) {
        if unit.size.rows > 0 {
            unit.size.decoded_bytes = unit.size.decoded_bytes.max(inputs);
        }
    }
    Ok(())
}

/// [`measure_unit`] of a unit whose every row the query keeps.
async fn measure_whole(
    reader: &dyn UnitReader,
    unit: &LoaderUnit,
    memory: &Arc<ConsumerHandle>,
) -> Result<(u64, u64)> {
    let (rows, bytes) = measure_unit(reader, unit, memory).await?;
    if rows != unit.group_rows {
        return Err(wrong_rows(unit, rows));
    }
    Ok((rows, bytes))
}

/// Fills in the sizes of `units`, reading `at_once` of them at a time.
///
/// `filtered` says whether the query can drop rows. If it can, every unit is
/// scanned. If not, only the unit with the most rows and the one with the most
/// bytes in its file are, and the others are estimated from them: text that
/// repeats in a dictionary takes little of a file and much in a batch of its
/// own, which a unit's rows alone do not show.
///
/// Decoding a unit holds the columns the query reads, also those it only
/// filters by or computes from, so `decoded_bytes` is at least what those
/// take ([`UnitReader::read_inputs`]): measured on one or two of the units
/// that keep rows, estimated for the others.
///
/// # Errors
/// A read that fails, a batch `pool` cannot take, or `KRISHIV_ML_LOADER.UNIT_CHANGED` when an unfiltered
/// unit does not give its row group's rows.
pub async fn count_units(
    reader: &dyn UnitReader,
    units: &mut [LoaderUnit],
    filtered: bool,
    at_once: usize,
    pool: Arc<dyn MemoryPool>,
) -> Result<()> {
    let memory = ConsumerHandle::register(pool, "ml loader sizing", None);
    if filtered {
        // Collected first: a stream that maps borrowed units is not `Send` for every lifetime.
        let reads: Vec<_> = units
            .iter()
            .map(|unit| measure_unit(reader, unit, &memory))
            .collect();
        let measured: Vec<(u64, u64)> = stream::iter(reads)
            .buffered(at_once.max(1))
            .try_collect()
            .await?;
        for (unit, (rows, bytes)) in units.iter_mut().zip(measured) {
            let decoded = if rows == 0 {
                // Nothing was kept to measure: its size in the file.
                file_bytes(unit)
            } else {
                scale(bytes, rows, unit.group_rows)
            };
            unit.size = UnitSize {
                rows,
                bytes,
                decoded_bytes: decoded,
            };
        }
        return cover_inputs(reader, units, &memory).await;
    }
    for unit in units.iter_mut() {
        unit.size.rows = unit.group_rows;
    }
    let Some(samples) = Samples::of(units) else {
        return Ok(());
    };
    let longest = measure_whole(reader, &units[samples.longest], &memory).await?;
    let largest = if samples.longest == samples.largest {
        longest
    } else {
        measure_whole(reader, &units[samples.largest], &memory).await?
    };
    let sizes = samples.spread(units, longest, largest);
    for (unit, bytes) in units.iter_mut().zip(sizes) {
        unit.size.bytes = bytes;
        unit.size.decoded_bytes = bytes;
    }
    cover_inputs(reader, units, &memory).await
}
