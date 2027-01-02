// SPDX-License-Identifier: Apache-2.0
//! The Parquet [`Decoder`]: arrow-rs's `ParquetPushDecoder` (sans-IO) behind
//! the framework's step/push interface. The framework fetches what it asks
//! for on the I/O runtime; decoding runs where `step` is called (a compute
//! worker), one batch per step.
//!
//! The decoder hands out one row group's reader at a time, so between row
//! groups it sits at a clean boundary: there, when a runtime filter
//! published a new generation since the units were planned, the row groups
//! not started yet are pruned again with it and the push decoder is
//! rebuilt over the survivors (its buffered bytes carry over).
//!
//! **Memory.** [`Decoder::buffered_bytes`] covers the push decoder's
//! buffered column chunks; [`Decoder::working_bytes`] the row group being
//! decoded: once the push decoder hands out a row group's reader it no
//! longer counts that row group's column chunks, but the reader holds them
//! until it ends, plus one decompressed page per column and the batch being
//! built. From when the reader is handed out until it ends it is charged its
//! row group's compressed chunks (exact) and [`Unit::decode`], an estimate of
//! the rest: per column `min(uncompressed chunk, PAGE_ESTIMATE)` plus one
//! batch of decoded rows.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    TimestampMicrosecondType, TimestampMillisecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, LargeListArray, ListArray, MapArray, RecordBatch, RecordBatchOptions,
    StructArray,
};
use arrow_schema::{DataType, Field, SchemaRef, TimeUnit};
use bytes::Bytes;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    RowSelection as ParquetSelection,
};
use parquet::arrow::push_decoder::{
    ParquetPushDecoder, ParquetPushDecoderBuilder, RowGroupSelection,
};
use parquet::arrow::{ProjectionMask, RowNumber};
use parquet::basic::{Compression, Encoding, LogicalType, Type as PhysicalType};
use parquet::errors::ParquetError;
use parquet::file::metadata::page_index::{PageIndex, PageIndexBuilder};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaDataBuilder};
use parquet::file::page_index::offset_index::{OffsetIndexMetaData, PageLocation};
use parquet::file::statistics::Statistics;

use super::calendar::Guard;
use super::code_stage::CodeStage;
use super::meta::{ParquetMetadata, spark_read_type};
use super::page_stage::{Offsets, PageStage};
use super::row_filter::{CACHE_BYTES, LateMaterialization, Worth};
use super::{bloom_probe, dict_probe, index_guard};
use crate::error::{FormatError, FormatResult};
use crate::format::{ColumnBytes, Decoder, ScanUnitMetrics, Step, UnitPlan, UnitWeight};
use crate::options::FormatOptions;
use crate::request::{ColumnPath, Projector, PushdownExpr, RowFilterPolicy, ScanRequest};
use crate::runtime_filter::ScanFilter;
use crate::stats::{TriState, prune};

/// Rows per decoded batch (`krishiv.exec.batchSize`'s default).
pub(crate) const BATCH_ROWS: usize = 4096;

/// A decode error: invalid UTF-8 in a `STRING` column is its own class
/// (`INVALID_UTF8_STRING`), anything else is corrupt data.
fn decode_error(e: &ParquetError) -> FormatError {
    let text = e.to_string();
    if text.contains("UTF-8") || text.contains("UTF8") || text.contains("utf-8") {
        FormatError::InvalidUtf8(text)
    } else {
        FormatError::Corrupt(text)
    }
}

/// A planned row group.
struct Unit {
    index: usize,
    selection: Option<ParquetSelection>,
    /// Projected column chunk ranges.
    chunks: Vec<Range<u64>>,
    /// Compressed bytes of the row group.
    bytes: u64,
    /// Bytes of `chunks`: what the row group's reader holds compressed.
    chunk_bytes: usize,
    /// What decoding the row group holds on top of its chunks (module
    /// docs).
    decode: usize,
}

/// Decompressed bytes one column holds per page while it is decoded: the
/// common writers' data page size limit (parquet-rs, parquet-mr and
/// DuckDB all default to 1 MiB pages), capped by the column chunk's own
/// uncompressed size.
const PAGE_ESTIMATE: u64 = 1 << 20;

/// Puts one leaf's offset index into `builder`. Row group and leaf come from the file's own footer, so only a
/// corrupt footer puts one out of bounds, which is a corrupt-format error, never a silently missing page index.
fn put_offset_index(
    builder: &mut PageIndexBuilder,
    index: OffsetIndexMetaData,
    row_group: usize,
    leaf: usize,
) -> FormatResult<()> {
    builder
        .try_put_offset_index(index, row_group, leaf)
        .map_err(|e| FormatError::Corrupt(e.to_string()))
}

/// [`Unit::decode`] of row group `rg` over the projected `leaves`: a
/// decompressed page per column and one output batch (`BATCH_ROWS` rows at
/// the row group's average uncompressed row width). The sizes come from the
/// footer (untrusted): saturating, and only ever an estimate to reserve.
///
/// `converts` is whether `finish` builds a second copy of the batch's variant
/// data (pushed extractions, the widened or whole-variant conversions): the
/// output is bounded by the input's bytes per row plus the output's slots, so
/// the estimate holds one more batch.
pub(super) fn decode_bytes(
    rg: &parquet::file::metadata::RowGroupMetaData,
    leaves: &[usize],
    converts: bool,
) -> usize {
    let mut pages = 0u64;
    let mut uncompressed = 0u64;
    for c in leaves.iter().filter_map(|&l| rg.columns().get(l)) {
        let unc = u64::try_from(c.uncompressed_size()).unwrap_or(0);
        pages = pages.saturating_add(unc.min(PAGE_ESTIMATE));
        uncompressed = uncompressed.saturating_add(unc);
    }
    let rows = u64::try_from(rg.num_rows()).unwrap_or(0).max(1);
    let batch_rows = (BATCH_ROWS as u64).min(rows);
    let batch = (uncompressed / rows).saturating_mul(batch_rows);
    let converted = if converts { batch } else { 0 };
    usize::try_from(pages.saturating_add(batch).saturating_add(converted)).unwrap_or(usize::MAX)
}

/// See the module docs.
pub(crate) struct ParquetDecoder {
    /// `None` only while it is rebuilt.
    decoder: Option<ParquetPushDecoder>,
    /// The current row group's reader.
    reader: Option<ParquetRecordBatchReader>,
    /// What the current reader holds: its row group's chunk bytes and
    /// decoding estimate (0 without a reader).
    reading: usize,
    /// The row group (file index) whose chunks the decoder asked for last:
    /// the push decoder asks for every row group's chunks before it hands
    /// out that row group's reader.
    fetching: Option<usize>,
    /// Planned row groups, in order.
    planned: Vec<Unit>,
    /// The column chunk ranges of every unit planned at the start, sorted
    /// by start: what [`Self::check_page_headers`] looks pushed ranges up
    /// in (pruned units may stay; checking their chunks is harmless), with
    /// the codec their pages are compressed with.
    chunk_ranges: Vec<(Range<u64>, Compression)>,
    meta: Arc<ParquetMetadata>,
    /// Runtime filters (file level) and the generation each had when the
    /// remaining units were last pruned with it.
    dynamic: Vec<(ScanFilter, u64)>,
    /// Whether the row filter may evaluate the runtime filters
    /// ([`crate::RowLevel::runtime_filters`]).
    dynamic_rows: bool,
    /// The batch projection with its plan cached across batches.
    projector: Projector,
    /// Variant columns read as extractions (`variant_read.rs`).
    variant_requests: Vec<crate::VariantRequest>,
    /// The file's engine schema with the requested variant columns typed as
    /// their extraction structs.
    engine: SchemaRef,
    output: SchemaRef,
    row_index: bool,
    widen: bool,
    metrics: ScanUnitMetrics,
    /// arrow-rs panicked: its state is not used again.
    poisoned: bool,
    /// Spark's calendar rules for the output columns.
    guard: Guard,
    /// Late materialisation (`row_filter.rs`).
    late: LateMaterialization,
    /// The projected leaves.
    leaves: Vec<usize>,
    /// The projection the push decoder is built with.
    mask: ProjectionMask,
    /// Every leaf a fetch of this decoder reads: the output leaves plus
    /// the leaves the pushed predicate and the runtime filters name (the
    /// row filter reads those under a separate projection).
    attach_leaves: Vec<usize>,
    /// Row groups whose offset indexes are attached: their pages are
    /// fetched as the selection needs them, so they are not prefetched
    /// whole.
    sparse_units: Vec<usize>,
    /// The attached offset indexes' pages by column chunk (sorted by start):
    /// what [`Self::check_page_headers`] walks in a sparse range.
    sparse: Vec<SparseChunk>,
    /// Heap bytes of the footer copy the attached offset indexes live in
    /// (held by the reader; the cached footer is not shared with it).
    attached_bytes: usize,
    /// The row filter's leaves while it is on (the only ones prefetched).
    late_leaves: Vec<usize>,
    /// The page-index stage (`page_stage.rs`) until it has decided.
    pages: Option<PageStage>,
    /// Whether the stage reads offset indexes for the units' own selections
    /// (a take): without it, offsets alone change nothing.
    page_takes: bool,
    /// Dictionary pages the page stage fetched for row groups that stay, by
    /// file offset (each starts its column chunk): a chunk read asks only
    /// for the bytes after one, and [`Self::join_prefixes`] puts the page
    /// back in front, so no byte is fetched twice.
    prefixes: std::collections::BTreeMap<u64, Bytes>,
    /// The ranges pushed into arrow-rs's decoder since its last reader
    /// started: a row group in flight already holds them, so
    /// [`Decoder::upcoming`] does not list them again.
    pushed: Vec<Range<u64>>,
    /// Runtime filters on dictionary codes (`code_stage.rs`).
    codes: CodeStage,
}

impl std::fmt::Debug for ParquetDecoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetDecoder")
            .field("row_groups", &self.planned.len())
            .field("metrics", &self.metrics)
            .finish_non_exhaustive()
    }
}

/// Whether a unit's own selection is sparse enough for its offset indexes to
/// pay: it keeps at most half the unit's rows. A denser one (a deletion
/// vector or position deletes removing a few rows) touches every page, so
/// reading the indexes would cost a round trip per file and skip nothing
/// (review of b79e8ac9a).
fn skips_pages(selection: &ParquetSelection) -> bool {
    let kept = selection.row_count();
    kept.saturating_mul(2) <= kept.saturating_add(selection.skipped_row_count())
}

/// The reader options of `meta`, with the `row_number` virtual column
/// appended when the scan asks for `_metadata.row_index`.
fn reader_options(meta: &ParquetMetadata, row_index: bool) -> FormatResult<ArrowReaderOptions> {
    let options = meta.reader_options.clone();
    if !row_index {
        return Ok(options);
    }
    let rn =
        Arc::new(Field::new("row_number", DataType::Int64, false).with_extension_type(RowNumber));
    options
        .with_virtual_columns(vec![rn])
        .map_err(|e| FormatError::Corrupt(e.to_string()))
}

/// The leaves of `paths`: every leaf under a path through structs, or the
/// whole top-level column for a path into a list or map (pruned after
/// decoding). A variant column with a request (`variants`: its path and
/// [`super::variant_read::needed_leaves`]) reads only those leaves.
pub(super) fn projection_mask(
    meta: &ParquetMetadata,
    paths: &[ColumnPath],
    variants: &[(ColumnPath, Vec<usize>)],
) -> (ProjectionMask, Vec<usize>) {
    let descr = meta.reader.parquet_schema();
    let leaves: Vec<&[String]> = descr.columns().iter().map(|c| c.path().parts()).collect();
    let mut picked = Vec::new();
    for p in paths {
        // A variant is read whole: its shredded `typed_value` leaves are not
        // in the engine schema the paths come from.
        let whole = meta.variants.roots.contains(p.root());
        let mut hits: Vec<usize> = (0..leaves.len())
            .filter(|&i| leaves[i].starts_with(&p.0) && !whole)
            .collect();
        if hits.is_empty() {
            hits = (0..leaves.len())
                .filter(|&i| leaves[i].first().map(String::as_str) == Some(p.root()))
                .collect();
        }
        if whole && !variants.is_empty() {
            hits.retain(|&i| !variants.iter().any(|(c, _)| leaves[i].starts_with(&c.0)));
            for (c, needed) in variants {
                if c.root() == p.root() {
                    hits.extend(needed);
                }
            }
        }
        picked.extend(hits);
    }
    picked.sort_unstable();
    picked.dedup();
    (
        ProjectionMask::leaves(descr, picked.iter().copied()),
        picked,
    )
}

/// Every leaf a scan of `req` may read, sorted: the projection and the
/// columns of the filters it may evaluate.
pub(super) fn read_leaves(meta: &ParquetMetadata, req: &ScanRequest) -> Vec<usize> {
    let mut paths = req.projection.clone();
    for p in req.predicate.iter().chain(req.row_level.predicate(None)) {
        paths.extend(p.columns().into_iter().cloned());
    }
    paths.extend(
        req.dynamic
            .iter()
            .filter_map(|d| d.column())
            .map(|(c, _)| c.clone()),
    );
    projection_mask(meta, &paths, &[]).1
}

/// A column chunk with an attached offset index.
struct SparseChunk {
    range: Range<u64>,
    codec: Compression,
    pages: Vec<PageLocation>,
}

/// The footer with the offset indexes attached, and the pages they list.
struct Attached {
    reader: ArrowReaderMetadata,
    sparse: Vec<SparseChunk>,
    /// Heap bytes of the footer copy with the offset indexes.
    bytes: usize,
}

impl ParquetDecoder {
    pub(crate) fn new(
        meta: &Arc<ParquetMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<Self> {
        // Dates and timestamps Spark would rebase do not prune or filter
        // rows before the guard sees them (`calendar.rs`).
        let rebased = super::calendar::rebased_datetime_roots(
            meta.calendars,
            meta.reader.parquet_schema(),
            o.str("datetimeRebaseMode"),
        );
        let stripped;
        let req = if rebased.is_empty() {
            req
        } else {
            let mut r = req.clone();
            r.predicate = super::calendar::without_columns(req.predicate.as_ref(), &rebased);
            if let crate::request::RowLevel::Prefix(p) = &req.row_level {
                r.row_level = crate::request::RowLevel::Prefix(super::calendar::without_columns(
                    p.as_ref(),
                    &rebased,
                ));
            }
            r.dynamic
                .retain(|d| !super::calendar::reads_root(d, &rebased));
            stripped = r;
            &stripped
        };
        let output = req.output_schema().map_err(FormatError::Other)?;
        let roots: Vec<&str> = output.fields().iter().map(|f| f.name().as_str()).collect();
        let guard = Guard::new(meta.calendars, meta.reader.parquet_schema(), &roots, o);
        let row_index = req.metadata_cols.row_index;
        let variant_leaves = if req.variant_requests.is_empty() {
            Vec::new()
        } else {
            let descr = meta.reader.parquet_schema();
            let paths: Vec<&[String]> = descr.columns().iter().map(|c| c.path().parts()).collect();
            let row_groups: Vec<usize> = units.units.iter().map(|u| u.index).collect();
            req.variant_requests
                .iter()
                .map(|r| {
                    let needed = super::variant_read::needed_leaves(
                        &paths,
                        meta.reader.schema().fields(),
                        meta.reader.metadata(),
                        &row_groups,
                        r,
                    );
                    (r.column.clone(), needed)
                })
                .collect()
        };
        let engine = if req.variant_requests.is_empty() {
            Arc::clone(&meta.schema)
        } else {
            crate::request::with_variant_outputs(&meta.schema, &req.variant_requests)
                .map_err(FormatError::Other)?
        };
        let (mask, leaves) = projection_mask(meta, &req.projection, &variant_leaves);
        let mask_kept = mask.clone();
        let converts = !req.variant_requests.is_empty() || !meta.variants.roots.is_empty();
        let mut planned = Vec::with_capacity(units.units.len());
        let mut chunk_ranges: Vec<(Range<u64>, Compression)> = Vec::new();
        let mut pruned = 0u64;
        for u in &units.units {
            let rows = usize::try_from(u.rows)
                .map_err(|_| FormatError::Corrupt("row group too large".to_owned()))?;
            let selection = match &req.selection {
                None => None,
                Some(s) => {
                    let within = s.within(u.first_row..u.first_row + u.rows);
                    if within.is_empty() {
                        pruned += 1;
                        continue;
                    }
                    let ranges = within.into_iter().filter_map(|r| {
                        Some(usize::try_from(r.start).ok()?..usize::try_from(r.end).ok()?)
                    });
                    Some(ParquetSelection::from_consecutive_ranges(ranges, rows))
                }
            };
            let rg = meta.reader.metadata().row_group(u.index);
            let first = chunk_ranges.len();
            chunk_ranges.extend(leaves.iter().filter_map(|&l| {
                let c = rg.columns().get(l)?;
                let start =
                    u64::try_from(c.dictionary_page_offset().unwrap_or(c.data_page_offset()))
                        .ok()?;
                let len = u64::try_from(c.compressed_size()).ok()?;
                Some((start..start.checked_add(len)?, c.compression()))
            }));
            let chunks: Vec<Range<u64>> = chunk_ranges[first..]
                .iter()
                .map(|(r, _)| r.clone())
                .collect();
            let chunk_bytes = chunks
                .iter()
                .fold(0u64, |n, r| n.saturating_add(r.end - r.start));
            planned.push(Unit {
                index: u.index,
                selection,
                chunks,
                bytes: u.bytes.end - u.bytes.start,
                chunk_bytes: usize::try_from(chunk_bytes).unwrap_or(usize::MAX),
                decode: decode_bytes(rg, &leaves, converts),
            });
        }
        let selections = planned
            .iter()
            .map(|u| RowGroupSelection::new(u.index, u.selection.clone()))
            .collect();
        let reader = if row_index {
            let options = reader_options(meta, true)?;
            super::contain("planning", FormatError::Corrupt, || {
                ArrowReaderMetadata::try_new(Arc::clone(meta.reader.metadata()), options)
                    .map_err(|e| FormatError::Corrupt(e.to_string()))
            })?
        } else {
            meta.reader.clone()
        };
        let widen = spark_read_type(&DataType::Struct(meta.reader.schema().fields().clone()))
            != DataType::Struct(meta.reader.schema().fields().clone());
        let policy = match (req.row_filter, o.str("lateMaterialization")) {
            (RowFilterPolicy::Auto, Some("on")) => RowFilterPolicy::On,
            (RowFilterPolicy::Auto, Some("off")) => RowFilterPolicy::Off,
            (p, _) => p,
        };
        // Rows are dropped only by what the request allows at row level
        // (`RowLevel`); pruning below uses the whole predicate.
        let row_predicate = req.row_level.predicate(req.predicate.as_ref());
        let kept = row_predicate.and_then(|p| {
            let p = p.to_nnf();
            let (mut rows, mut kept) = (0f64, 0f64);
            for u in &planned {
                let rg = meta.row_groups.get(u.index)?;
                #[expect(clippy::cast_precision_loss, reason = "an estimate")]
                let n = rg.rows as f64;
                rows += n;
                kept += n * super::row_filter::estimate(&p, &rg.statistics)?;
            }
            (rows > 0.0).then(|| kept / rows)
        });
        let mut late = LateMaterialization::new(
            policy,
            row_predicate,
            widen.then_some(widen_column as super::row_filter::Widen),
            guard.is_empty(),
            kept,
        )
        .resuming(req.row_filter_start);
        let (bounds, others): (Vec<&crate::ScanFilter>, Vec<&crate::ScanFilter>) = req
            .dynamic
            .iter()
            .filter(|_| req.row_level.runtime_filters())
            .partition(|f| f.is_tightening());
        let predicates = |filters: Vec<&crate::ScanFilter>| -> Vec<PushdownExpr> {
            filters
                .into_iter()
                .filter_map(crate::ScanFilter::predicate)
                .collect()
        };
        let (bounds, dynamic) = (predicates(bounds), predicates(others));
        let mut late_leaves = Vec::new();
        let row_filter = late.filter(late.is_on(), &dynamic, &bounds, |cols| {
            predicate_mask(meta, cols, &leaves, &mut late_leaves, &planned)
        });
        let decoder = super::contain("planning", FormatError::Corrupt, || {
            ParquetPushDecoderBuilder::new_with_metadata(reader)
                .with_projection(mask)
                .with_batch_size(BATCH_ROWS)
                .with_row_group_selections(selections)
                .with_row_filter(row_filter)
                .with_max_predicate_cache_size(CACHE_BYTES)
                .build()
                .map_err(|e| FormatError::Corrupt(e.to_string()))
        })?;
        let metrics = ScanUnitMetrics {
            units: planned.len() as u64,
            units_pruned: pruned,
            ..ScanUnitMetrics::default()
        };
        chunk_ranges.sort_by_key(|(r, _)| (r.start, r.end));
        // The page index answers only what statistics left undecided, for a
        // scan that pushes a filter, and attaches the offset indexes of a
        // unit that has a selection (a take, a deletion vector: W2a), when
        // the scan allows it. Row numbers stay file positions when pages
        // are skipped (`page_stage/take_tests.rs`).
        let page = o.bool("pageIndex").unwrap_or(true);
        let bloom = o.bool("bloomFilter").unwrap_or(true);
        let dict = o.bool("dictionaryFilter").unwrap_or(true);
        let codes =
            o.bool("dictionaryCodeFilter").unwrap_or(false) && req.row_level.runtime_filters();
        // The row filter reads the predicate's and the runtime filters'
        // columns under a projection of its own: an offset index attached
        // for some of a row group's fetched columns and not others would
        // throw arrow-rs's sparse-read bookkeeping out of step.
        let mut attach_leaves = leaves.clone();
        let mut filter_columns: Vec<ColumnPath> = req
            .predicate
            .iter()
            .flat_map(|p| p.columns().into_iter().cloned())
            .collect();
        // A runtime filter still pending now may publish after the indexes
        // are attached and the row filter then reads its column, so its
        // column counts whatever its current value.
        filter_columns.extend(
            req.dynamic
                .iter()
                .filter_map(|d| d.column())
                .map(|(c, _)| c.clone()),
        );
        attach_leaves.extend(projection_mask(meta, &filter_columns, &[]).1);
        attach_leaves.sort_unstable();
        attach_leaves.dedup();
        let mut page_takes = false;
        let pages = if page || bloom || dict {
            let units: Vec<usize> = planned.iter().map(|u| u.index).collect();
            // All or nothing (`attached`): every unit with a selection, or
            // none when no selection is sparse enough to skip a page.
            let selected: Vec<usize> = if planned
                .iter()
                .any(|u| u.selection.as_ref().is_some_and(skips_pages))
            {
                planned
                    .iter()
                    .filter(|u| u.selection.is_some())
                    .map(|u| u.index)
                    .collect()
            } else {
                Vec::new()
            };
            page_takes = page && !selected.is_empty();
            PageStage::plan(
                meta,
                &units,
                req.predicate.as_ref(),
                &selected,
                &attach_leaves,
                page,
                bloom,
                dict,
            )
        } else {
            None
        };
        Ok(Self {
            decoder: Some(decoder),
            reader: None,
            reading: 0,
            fetching: None,
            planned,
            chunk_ranges,
            meta: Arc::clone(meta),
            // The units were planned with these generations' filters.
            dynamic: req
                .dynamic
                .iter()
                .map(|d| (d.clone(), d.generation()))
                .collect(),
            dynamic_rows: req.row_level.runtime_filters(),
            projector: Projector::new(&req.projection),
            variant_requests: req.variant_requests.clone(),
            engine,
            output,
            row_index,
            widen,
            metrics,
            poisoned: false,
            guard,
            late,
            leaves,
            late_leaves,
            pages,
            page_takes,
            mask: mask_kept,
            attach_leaves,
            sparse_units: Vec::new(),
            sparse: Vec::new(),
            attached_bytes: 0,
            prefixes: std::collections::BTreeMap::new(),
            pushed: Vec::new(),
            codes: CodeStage::new(codes),
        })
    }

    /// The decoded batch in the file-level output schema.
    fn finish(&mut self, batch: RecordBatch) -> FormatResult<RecordBatch> {
        let rows = batch.num_rows();
        let mut batch = batch;
        let row_number = if self.row_index {
            let last = batch.num_columns().checked_sub(1).ok_or_else(|| {
                FormatError::Corrupt("the decoder returned no row numbers".to_owned())
            })?;
            let c = Arc::clone(batch.column(last));
            batch.remove_column(last);
            Some(c)
        } else {
            None
        };
        if self.widen {
            let schema = batch.schema();
            let columns = batch
                .columns()
                .iter()
                .map(spark_read_array)
                .collect::<FormatResult<Vec<_>>>()?;
            let fields: Vec<Field> = schema
                .fields()
                .iter()
                .zip(&columns)
                .map(|(f, c)| f.as_ref().clone().with_data_type(c.data_type().clone()))
                .collect();
            batch = RecordBatch::try_new_with_options(
                Arc::new(arrow_schema::Schema::new_with_metadata(
                    fields,
                    schema.metadata().clone(),
                )),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        }
        if !self.variant_requests.is_empty() {
            batch = super::variant_read::decode_columns(&batch, &self.variant_requests)?;
        }
        // Before the variants, which give a column its whole engine type: the
        // spatial values beside one must have theirs by then.
        if !self.meta.geos.roots.is_empty() {
            batch = super::geo::to_engine(&batch, &self.meta.schema, &self.meta.geos.roots)?;
        }
        if !self.meta.variants.roots.is_empty() {
            batch = variant_columns(&batch, &self.engine, &self.meta.variants.roots)?;
        }
        let projected = self.projector.project(&batch).map_err(FormatError::Other)?;
        let mut columns = projected
            .columns()
            .iter()
            .zip(self.output.fields())
            .map(|(c, f)| super::intervals::as_intervals(c, f.data_type()))
            .collect::<FormatResult<Vec<_>>>()?;
        if let Some(rn) = row_number {
            columns.push(rn);
        }
        let out = RecordBatch::try_new_with_options(
            Arc::clone(&self.output),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| {
            FormatError::Corrupt(format!("decoded batch does not match the request: {e}"))
        })?;
        self.guard.check(&out)?;
        Ok(out)
    }
}

impl ParquetDecoder {
    fn decoder(&mut self) -> FormatResult<&mut ParquetPushDecoder> {
        self.decoder
            .as_mut()
            .ok_or_else(|| FormatError::Corrupt("the decoder failed earlier".to_owned()))
    }

    /// At a row-group boundary, prunes the row groups not started yet with
    /// the runtime filters that changed since they were planned (see the
    /// module docs).
    fn prune_remaining(&mut self) -> FormatResult<()> {
        let Some(decoder) = self.decoder.as_ref() else {
            return Ok(());
        };
        if !decoder.is_at_row_group_boundary() {
            return Ok(());
        }
        let changed = self
            .dynamic
            .iter()
            .any(|(f, seen)| f.filter().generation_hint() != *seen);
        if changed {
            self.late
                .runtime_filters_changed(&self.dynamic_predicates());
        }
        let late = self.late.want();
        if !changed {
            return self.rebuild(None, late, false, None);
        }
        let remaining = decoder.row_groups_remaining();
        let start = self.planned.len().saturating_sub(remaining);
        let mut predicates = Vec::new();
        for (f, seen) in &mut self.dynamic {
            *seen = f.generation();
            if let Some(p) = f.predicate() {
                predicates.push((p, Arc::clone(f.filter())));
            }
        }
        let rows = &self.meta.row_groups;
        let pruned_by = |u: &Unit| {
            let stats = &rows.get(u.index)?.statistics;
            predicates
                .iter()
                .find(|(p, _)| prune(p, stats) == TriState::False)
                .map(|(_, f)| f)
        };
        let tail = self.planned.split_off(start);
        let before = tail.len();
        for u in tail {
            match pruned_by(&u) {
                Some(f) => {
                    f.stats().add_unit(u.bytes);
                    self.metrics.units_pruned += 1;
                }
                None => self.planned.push(u),
            }
        }
        let selections = (self.planned.len() - start != before).then(|| {
            self.planned[start..]
                .iter()
                .map(|u| RowGroupSelection::new(u.index, u.selection.clone()))
                .collect()
        });
        self.rebuild(selections, late, true, None)
    }

    /// Rebuilds the decoder at a row-group boundary when the remaining row
    /// groups changed (`selections`) or the row filter should be switched
    /// or refreshed (`late`, and a new runtime-filter generation:
    /// `regenerated`; see `row_filter.rs`).
    fn rebuild(
        &mut self,
        selections: Option<Vec<RowGroupSelection>>,
        late: bool,
        regenerated: bool,
        reader: Option<ArrowReaderMetadata>,
    ) -> FormatResult<()> {
        let bounds = self.dynamic_filtered(true);
        // A decoder built over other metadata starts from the request's
        // settings, so it always gets the row filter again.
        let refresh = reader.is_some()
            || late != self.late.is_on()
            || (regenerated && (late || !bounds.is_empty() || self.late.filters_first()));
        if selections.is_none() && !refresh {
            return Ok(());
        }
        let decoder = self
            .decoder
            .take()
            .ok_or_else(|| FormatError::Corrupt("the decoder failed earlier".to_owned()))?;
        let filter = refresh.then(|| {
            let dynamic = self.dynamic_predicates();
            let (meta, leaves, picked, planned) = (
                &self.meta,
                &self.leaves,
                &mut self.late_leaves,
                &self.planned,
            );
            picked.clear();
            self.late.filter(late, &dynamic, &bounds, |cols| {
                predicate_mask(meta, cols, leaves, picked, planned)
            })
        });
        let mask = self.mask.clone();
        let rebuilt = super::contain("planning", FormatError::Corrupt, || {
            match reader {
                Some(r) => Ok(ParquetPushDecoderBuilder::new_with_metadata(r)
                    .with_projection(mask)
                    .with_batch_size(BATCH_ROWS)
                    .with_max_predicate_cache_size(CACHE_BYTES)),
                None => decoder.into_builder(),
            }
            .and_then(|mut b| {
                if let Some(s) = selections {
                    b = b.with_row_group_selections(s);
                }
                if let Some(f) = filter {
                    b = b.with_row_filter(f);
                }
                b.build()
            })
            .map_err(|e| FormatError::Corrupt(e.to_string()))
        })?;
        self.decoder = Some(rebuilt);
        Ok(())
    }

    /// The current runtime filters that are not top-N bounds as file-level
    /// predicates, for the row filter (none when the request does not allow
    /// them at row level).
    fn dynamic_predicates(&self) -> Vec<PushdownExpr> {
        self.dynamic_filtered(false)
    }

    /// [`Self::dynamic_predicates`], of the top-N bounds or of the others.
    fn dynamic_filtered(&self, bounds: bool) -> Vec<PushdownExpr> {
        self.dynamic
            .iter()
            .filter(|(f, _)| self.dynamic_rows && f.is_tightening() == bounds)
            .filter_map(|(f, _)| f.predicate())
            .collect()
    }

    /// Walks the page headers of every planned column chunk that `ranges`
    /// hold before arrow-rs reads them ([`super::thrift_guard::check_pages`]).
    ///
    /// The push decoder asks for whole column chunks: the footer is read
    /// without the page index (`PageIndexPolicy::Skip` in `meta.rs`), and
    /// only an offset index lets arrow-rs fetch part of a chunk. Loading the
    /// page index would need this check to handle partial ranges.
    fn check_page_headers(&self, ranges: &[Range<u64>], bytes: &[Bytes]) -> FormatResult<()> {
        // Pages of a chunk whose offset index is attached arrive in sparse
        // ranges: walk the headers of the pages each range holds.
        for (range, held) in ranges.iter().zip(bytes) {
            let first = self.sparse.partition_point(|s| s.range.end <= range.start);
            for s in self.sparse[first..]
                .iter()
                .take_while(|s| s.range.start < range.end)
            {
                super::index_guard::sparse_pages(
                    held,
                    range.start,
                    s.range.start,
                    &s.pages,
                    s.codec,
                )
                .map_err(|why| {
                    FormatError::Corrupt(format!("a page header is malformed: {}", why.0))
                })?;
            }
        }
        for (range, held) in ranges.iter().zip(bytes) {
            let first = self
                .chunk_ranges
                .partition_point(|(c, _)| c.start < range.start);
            let inside = self.chunk_ranges[first..]
                .iter()
                .take_while(|(c, _)| c.start < range.end)
                .filter(|(c, _)| c.end <= range.end);
            for (c, codec) in inside {
                let at = |offset: u64| usize::try_from(offset - range.start).ok();
                if let Some(chunk) = at(c.start)
                    .zip(at(c.end))
                    .and_then(|(from, to)| held.get(from..to))
                {
                    super::thrift_guard::check_pages(chunk, *codec).map_err(|why| {
                        FormatError::Corrupt(format!("a page header is malformed: {why}"))
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Once every index range arrived: the stage's row selections replace
    /// the units', and the decoder is rebuilt with them.
    fn decide_pages(&mut self) -> FormatResult<()> {
        let Some(stage) = self.pages.as_mut() else {
            return Ok(());
        };
        if !stage.complete() {
            return Ok(());
        }
        let outcome = stage.finish(&self.meta);
        self.metrics.pages_pruned += stage.pages_pruned;
        self.metrics.page_index_rejected += stage.rejected;
        self.metrics.units_pruned_bloom += stage.bloom_pruned;
        self.metrics.bloom_rejected += stage.bloom_rejected;
        self.metrics.units_pruned_dictionary += stage.dict_pruned;
        self.metrics.dictionary_rejected += stage.dict_rejected;
        self.pages = None;
        self.prefixes.extend(outcome.dictionaries);
        // No page pruned, and no take to attach offset indexes for (a
        // filter's units carry offsets whatever it pruned): the decoder
        // stays as it is.
        if outcome.decisions.is_empty() && (outcome.offsets.is_empty() || !self.page_takes) {
            return Ok(());
        }
        for d in outcome.decisions {
            if let Some(u) = self.planned.iter_mut().find(|u| u.index == d.index) {
                u.selection = Some(match u.selection.take() {
                    Some(existing) => existing.intersection(&d.keep),
                    None => d.keep,
                });
            }
        }
        // A unit with no row left is dropped: its chunks must not be
        // prefetched for a reader that never takes them.
        let before = self.planned.len();
        self.planned.retain(|u| {
            u.selection
                .as_ref()
                .is_none_or(ParquetSelection::selects_any)
        });
        self.metrics.units_pruned += (before - self.planned.len()) as u64;
        let attached = self.attached(&outcome.offsets)?;
        let (reader, sparse, attached_bytes) = match attached {
            Some(a) => (Some(a.reader), a.sparse, a.bytes),
            None => (None, Vec::new(), 0),
        };
        let sparse_units: Vec<usize> = if reader.is_some() {
            self.planned
                .iter()
                .filter(|u| u.selection.is_some())
                .map(|u| u.index)
                .collect()
        } else {
            Vec::new()
        };
        let selections = self
            .planned
            .iter()
            .map(|u| RowGroupSelection::new(u.index, u.selection.clone()))
            .collect();
        let late = self.late.want();
        self.rebuild(Some(selections), late, false, reader)?;
        self.sparse = sparse;
        self.attached_bytes = attached_bytes;
        self.sparse_units = sparse_units;
        Ok(())
    }

    /// The footer with the offset indexes attached, so that arrow-rs asks
    /// only for the pages a selection needs, or `None` to keep reading
    /// whole chunks. All or nothing: in arrow-rs 60 a projected column
    /// without an offset index in a row group that has a selection and a
    /// page index leaves the sparse-read bookkeeping of the row group's
    /// columns out of step. So every planned unit with a selection needs an
    /// offset index for every projected leaf.
    fn attached(&self, offsets: &[Offsets]) -> FormatResult<Option<Attached>> {
        let mut with_selection = self
            .planned
            .iter()
            .filter(|u| u.selection.is_some())
            .peekable();
        if with_selection.peek().is_none() {
            return Ok(None);
        }
        let covered = with_selection.all(|u| {
            offsets
                .iter()
                .find(|o| o.index == u.index)
                .is_some_and(|o| {
                    self.attach_leaves
                        .iter()
                        .all(|l| o.leaves.iter().any(|(leaf, _)| leaf == l))
                })
        });
        if !covered {
            return Ok(None);
        }
        let footer = self.meta.reader.metadata();
        let columns = footer.file_metadata().schema_descr().num_columns();
        // The rebuilt decoder must still append the row numbers.
        let options = reader_options(&self.meta, self.row_index)?;
        let planned: Vec<usize> = self.planned.iter().map(|u| u.index).collect();
        super::contain("attaching the offset indexes", FormatError::Corrupt, || {
            let mut builder = PageIndexBuilder::new(footer.num_row_groups(), columns);
            for o in offsets.iter().filter(|o| planned.contains(&o.index)) {
                for (leaf, index) in &o.leaves {
                    put_offset_index(&mut builder, index.clone(), o.index, *leaf)?;
                }
            }
            let metadata = ParquetMetaDataBuilder::new_from_metadata(footer.as_ref().clone())
                .set_page_index(Some(Arc::new(builder.build())))
                .build();
            let bytes = metadata.memory_size();
            let reader = ArrowReaderMetadata::try_new(Arc::new(metadata), options)
                .map_err(|e| FormatError::Corrupt(e.to_string()))?;
            let mut sparse = Vec::new();
            for o in offsets.iter().filter(|o| planned.contains(&o.index)) {
                let rg = footer.row_group(o.index);
                for (leaf, index) in &o.leaves {
                    if let Some((range, c)) = chunk(rg, *leaf).zip(rg.columns().get(*leaf)) {
                        sparse.push(SparseChunk {
                            range,
                            codec: c.compression(),
                            pages: index.page_locations().clone(),
                        });
                    }
                }
            }
            sparse.sort_by_key(|s: &SparseChunk| (s.range.start, s.range.end));
            Ok(Some(Attached {
                reader,
                sparse,
                bytes,
            }))
        })
    }

    fn step_inner(&mut self) -> FormatResult<Step> {
        // The page index first: one read, then the row groups' selections.
        if let Some(ranges) = self.pages.as_mut().and_then(PageStage::request) {
            self.fetching = None;
            return Ok(Step::NeedData(ranges));
        }
        loop {
            if let Some(reader) = self.reader.as_mut() {
                let next = super::contain("decoding", FormatError::Corrupt, || {
                    reader
                        .next()
                        .transpose()
                        .map_err(|e| decode_error(&ParquetError::from(e)))
                })?;
                match next {
                    Some(batch) => {
                        if self.late.sampling() {
                            let dynamic = self.dynamic_predicates();
                            self.late.observe(&batch, &dynamic);
                        }
                        self.metrics.rows += batch.num_rows() as u64;
                        return Ok(Step::Batch(self.finish(batch)?));
                    }
                    None => {
                        self.reader = None;
                        self.reading = 0;
                        continue;
                    }
                }
            }
            self.prune_remaining()?;
            if let Some(step) = self.filter_codes()? {
                return Ok(step);
            }
            let decoder = self.decoder()?;
            let result = super::contain("decoding", FormatError::Corrupt, || {
                decoder.try_next_reader().map_err(|e| decode_error(&e))
            })?;
            match result {
                DecodeResult::NeedsData(ranges) => {
                    let (held, ranges) = self.split_held(ranges);
                    // The row group being read, also when it is held whole.
                    if let Some(first) = ranges.first().or(held.first().map(|(r, _)| r)) {
                        let unit = self.planned.iter().find(|u| {
                            u.chunks
                                .iter()
                                .any(|c| c.start <= first.start && first.start < c.end)
                        });
                        self.fetching = unit.map(|u| u.index);
                    }
                    if !held.is_empty() {
                        let (r, b): (Vec<_>, Vec<_>) = held.into_iter().unzip();
                        self.push_chunks(r, b)?;
                    }
                    // Every range held: the decoder goes on without a read.
                    if !ranges.is_empty() {
                        return Ok(Step::NeedData(ranges));
                    }
                }
                DecodeResult::Data(reader) => {
                    // No chunk was asked for (no column projected): the
                    // reader holds no column data.
                    let index = self.fetching.take();
                    self.reading = index
                        .and_then(|i| self.planned.iter().find(|u| u.index == i))
                        .map_or(0, |u| u.chunk_bytes.saturating_add(u.decode));
                    self.late.start_row_group();
                    self.reader = Some(reader);
                    self.pushed.clear();
                }
                DecodeResult::Finished => return Ok(Step::Done),
            }
        }
    }
}

impl ParquetDecoder {
    /// Runs the runtime filters that suit it on the dictionary codes of the
    /// next row group, at its boundary (`code_stage.rs`): asks for the
    /// filters' column chunks, then narrows the row group's selection, or
    /// drops the row group and looks at the one after it.
    ///
    /// Not with attached offset indexes: a new selection on a row group
    /// planned without one would need its index too.
    fn filter_codes(&mut self) -> FormatResult<Option<Step>> {
        loop {
            if !self.codes.is_on() || !self.sparse_units.is_empty() {
                return Ok(None);
            }
            let Some(decoder) = self.decoder.as_ref() else {
                return Ok(None);
            };
            if !decoder.is_at_row_group_boundary() {
                return Ok(None);
            }
            let remaining = decoder.row_groups_remaining();
            let at = self.planned.len().saturating_sub(remaining);
            let Some(index) = self.planned.get(at).map(|u| u.index) else {
                return Ok(None);
            };
            if self.codes.is_new(index) {
                let ranges = self.codes.start(index, &self.meta, &self.dynamic);
                self.codes
                    .release(self.planned[at..].iter().flat_map(|u| u.chunks.iter()));
                let (held, ranges) = self.split_held(ranges);
                for (range, bytes) in held {
                    self.codes.accept(&range, &bytes);
                }
                if !ranges.is_empty() {
                    self.fetching = Some(index);
                    return Ok(Some(Step::NeedData(ranges)));
                }
            }
            if !self.select_codes(at)? {
                return Ok(None);
            }
        }
    }

    /// Tests the chunks the stage waited for against unit `at` of the plan.
    /// Whether the unit was dropped.
    fn select_codes(&mut self, at: usize) -> FormatResult<bool> {
        let Some(unit) = self.planned.get(at) else {
            return Ok(false);
        };
        let mut kept: Option<ParquetSelection> = None;
        let mut last = None;
        let mut rows = 0;
        for c in self.codes.take_waiting() {
            let Some(f) = self.dynamic.get(c.filter).map(|(f, _)| f) else {
                continue;
            };
            let Some(filter) = f.current() else { continue };
            let Some(mask) = self.codes.run(&c, unit.index, &filter, &self.meta) else {
                continue;
            };
            rows = mask.len();
            let dropped = (mask.len() - mask.count_set_bits()) as u64;
            f.filter().stats().add_rows(mask.len() as u64, dropped);
            let mask = ParquetSelection::from_boolean_buffer(mask);
            kept = Some(match kept {
                Some(k) => k.intersection(&mask),
                None => mask,
            });
            last = Some(Arc::clone(f.filter()));
        }
        let (Some(mut kept), Some(last)) = (kept, last) else {
            return Ok(false);
        };
        let before = match &unit.selection {
            Some(own) => {
                kept = kept.intersection(own);
                own.row_count() as u64
            }
            None => rows as u64,
        };
        self.metrics.units_code_filtered += 1;
        self.metrics.code_rows_dropped += before.saturating_sub(kept.row_count() as u64);
        let drop = !kept.selects_any();
        if drop {
            last.stats().add_unit(unit.bytes);
            self.metrics.units_pruned += 1;
            self.planned.remove(at);
        } else if let Some(unit) = self.planned.get_mut(at) {
            unit.selection = Some(kept);
        }
        let selections = self.planned[at..]
            .iter()
            .map(|u| RowGroupSelection::new(u.index, u.selection.clone()))
            .collect();
        let late = self.late.want();
        self.rebuild(Some(selections), late, false, None)?;
        Ok(drop)
    }
}

/// A file range and its bytes.
type Chunk = (Range<u64>, Bytes);

/// The longest rest of a column chunk that a held dictionary page is joined
/// with ([`ParquetDecoder::split_held`]). The join's copy is not reserved,
/// so this bounds it, with the page, at one MiB more than the page.
pub(super) const MAX_JOINED_REST_BYTES: u64 = 1 << 20;

impl ParquetDecoder {
    /// Hands chunk bytes to arrow-rs's decoder, after
    /// [`Self::check_page_headers`].
    fn push_chunks(&mut self, ranges: Vec<Range<u64>>, bytes: Vec<Bytes>) -> FormatResult<()> {
        if let Err(e) = self.check_page_headers(&ranges, &bytes) {
            self.poisoned = true;
            return Err(e);
        }
        self.pushed.extend(ranges.iter().cloned());
        let decoder = self.decoder()?;
        let result = super::contain("buffering", FormatError::Corrupt, || {
            decoder
                .push_ranges(ranges, bytes)
                .map_err(|e| FormatError::Corrupt(e.to_string()))
        });
        self.poisoned |= result.is_err();
        result
    }

    /// `r` without the held dictionary page it starts with: the bytes
    /// after the page, `None` when the page holds all of `r`, or all of `r`
    /// when the bytes after the page are more than
    /// [`MAX_JOINED_REST_BYTES`] (the page is not joined with them). `None`
    /// too for a range of a chunk [`CodeStage`] holds.
    fn trimmed(&self, r: Range<u64>) -> Option<Range<u64>> {
        // Asked for every range of every row group still to read, at each
        // step: nothing is held in most scans, so look up nothing then.
        if self.prefixes.is_empty() && !self.codes.holds_any() {
            return Some(r);
        }
        if self.codes.slice(&r).is_some() {
            return None;
        }
        match self.prefixes.get(&r.start) {
            Some(page) => {
                let after = r.start.saturating_add(page.len() as u64);
                if after >= r.end {
                    None
                } else if r.end - after > MAX_JOINED_REST_BYTES {
                    Some(r)
                } else {
                    Some(after..r.end)
                }
            }
            None => Some(r),
        }
    }

    /// Splits the ranges arrow-rs asks for into those a held dictionary
    /// page holds whole (served from it, the page released) and those
    /// still to fetch ([`Self::trimmed`]). A held page is joined with the
    /// rest of its chunk only when that rest is at most
    /// [`MAX_JOINED_REST_BYTES`]: the join copies both, unreserved, while
    /// they are alive. A longer chunk releases the page and is fetched
    /// whole.
    fn split_held(&mut self, ranges: Vec<Range<u64>>) -> (Vec<Chunk>, Vec<Range<u64>>) {
        let mut held = Vec::new();
        let mut wanted = Vec::new();
        for r in ranges {
            if let Some(bytes) = self.codes.slice(&r) {
                self.codes.take(&r);
                self.prefixes.remove(&r.start);
                held.push((r, bytes));
                continue;
            }
            match self.trimmed(r.clone()) {
                Some(rest) => {
                    // Fetched whole: a page held for it is not joined.
                    if rest == r {
                        self.prefixes.remove(&r.start);
                    }
                    wanted.push(rest);
                }
                None => {
                    if let (Some(page), Ok(len)) = (
                        self.prefixes.remove(&r.start),
                        usize::try_from(r.end - r.start),
                    ) {
                        held.push((r, page.slice(..len)));
                    }
                }
            }
        }
        (held, wanted)
    }

    /// Puts each held dictionary page back in front of the range that
    /// starts where it ends (asked for via [`Self::trimmed`]): arrow-rs
    /// serves a range only from one buffer that holds all of it.
    fn join_prefixes(&mut self, data: Vec<(Range<u64>, Bytes)>) -> Vec<(Range<u64>, Bytes)> {
        if self.prefixes.is_empty() {
            return data;
        }
        data.into_iter()
            .map(|(range, bytes)| {
                let start = self
                    .prefixes
                    .range(..range.start)
                    .next_back()
                    .filter(|(at, page)| at.saturating_add(page.len() as u64) == range.start)
                    .map(|(at, _)| *at);
                match start.and_then(|at| self.prefixes.remove(&at).map(|p| (at, p))) {
                    Some((at, page)) => {
                        let mut joined = bytes::BytesMut::with_capacity(page.len() + bytes.len());
                        joined.extend_from_slice(&page);
                        joined.extend_from_slice(&bytes);
                        (at..range.end, joined.freeze())
                    }
                    None => (range, bytes),
                }
            })
            .collect()
    }
}

impl Decoder for ParquetDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if self.poisoned {
            return Err(FormatError::Corrupt(
                "the decoder failed earlier".to_owned(),
            ));
        }
        let result = self.step_inner();
        self.poisoned = result.is_err();
        result
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        // Index bytes go to the page stage, never to arrow-rs's decoder, and
        // are counted apart from the chunk bytes.
        let data: Vec<(Range<u64>, Bytes)> = match self.pages.as_mut() {
            Some(stage) => data
                .into_iter()
                .filter(|(range, bytes)| {
                    let index = stage.accept(range, bytes);
                    if index {
                        self.metrics.index_bytes += bytes.len() as u64;
                    }
                    !index
                })
                .collect(),
            None => data,
        };
        self.metrics.bytes_pushed += data.iter().map(|(_, b)| b.len() as u64).sum::<u64>();
        if let Err(e) = self.decide_pages() {
            self.poisoned = true;
            return Err(e);
        }
        let mut data = self.join_prefixes(data);
        data.retain(|(range, bytes)| !self.codes.accept(range, bytes));
        if data.is_empty() {
            return Ok(());
        }
        let (ranges, bytes): (Vec<_>, Vec<_>) = data.into_iter().unzip();
        self.push_chunks(ranges, bytes)
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        let Some(decoder) = self.decoder.as_ref() else {
            return Vec::new();
        };
        let next = self
            .planned
            .len()
            .saturating_sub(decoder.row_groups_remaining());
        let mut out = Vec::new();
        let mut total = 0u64;
        // With the filter on by default (nothing measured yet), the row
        // group in flight asks for the filter's chunks first: fetch its
        // other chunks meanwhile, as without the filter.
        if self.late.is_guess()
            && self.reader.is_none()
            && !decoder.is_at_row_group_boundary()
            && let Some(u) = next
                .checked_sub(1)
                .and_then(|i| self.planned.get(i))
                .filter(|u| !self.sparse_units.contains(&u.index))
        {
            let rg = self.meta.reader.metadata().row_group(u.index);
            for l in &self.leaves {
                if self.late_leaves.binary_search(l).is_err()
                    && let Some(r) = chunk(rg, *l)
                    && !self
                        .pushed
                        .iter()
                        .any(|p| p.start <= r.start && r.end <= p.end)
                    && total + (r.end - r.start) <= max_bytes
                {
                    total += r.end - r.start;
                    out.push(r);
                }
            }
        }
        // With the filter on after a selective row group, a row group's
        // other chunks are fetched only if some row passes (none for most
        // groups of a selective filter). Otherwise every chunk is prefetched,
        // as the next row group may be read without the filter.
        if self.late.filters_first() && !self.late.is_guess() {
            for u in self
                .planned
                .iter()
                .skip(next)
                .filter(|u| !self.sparse_units.contains(&u.index))
            {
                let rg = self.meta.reader.metadata().row_group(u.index);
                let chunks: Vec<Range<u64>> = self
                    .late_leaves
                    .iter()
                    .filter_map(|&l| chunk(rg, l))
                    .collect();
                let size: u64 = chunks.iter().map(|r| r.end - r.start).sum();
                if total + size > max_bytes {
                    break;
                }
                total += size;
                out.extend(chunks);
            }
            return out.into_iter().filter_map(|r| self.trimmed(r)).collect();
        }
        for chunks in self
            .planned
            .iter()
            .skip(next)
            .filter(|u| !self.sparse_units.contains(&u.index))
            .map(|u| &u.chunks)
        {
            let size: u64 = chunks.iter().map(|r| r.end - r.start).sum();
            if total + size > max_bytes {
                break;
            }
            total += size;
            out.extend(chunks.iter().cloned());
        }
        out.into_iter().filter_map(|r| self.trimmed(r)).collect()
    }

    fn buffered_bytes(&self) -> usize {
        self.decoder
            .as_ref()
            .map_or(0, |d| {
                usize::try_from(d.buffered_bytes()).unwrap_or(usize::MAX)
            })
            .saturating_add(self.pages.as_ref().map_or(0, PageStage::held_bytes))
            .saturating_add(sparse_bytes(&self.sparse))
            .saturating_add(self.attached_bytes)
            .saturating_add(self.prefixes.values().map(Bytes::len).sum())
            .saturating_add(self.codes.held_bytes())
    }

    fn working_bytes(&self) -> usize {
        self.reading
    }

    fn next_decode_bytes(&self) -> usize {
        self.fetching
            .and_then(|i| self.planned.iter().find(|u| u.index == i))
            .map_or(0, |u| u.decode)
    }

    fn row_filter_measured(&self) -> Option<bool> {
        self.late.measurement()
    }

    fn metrics(&self) -> ScanUnitMetrics {
        let (units_filtered, units_unfiltered, row_filter_rows, row_filter_kept) =
            self.late.report();
        ScanUnitMetrics {
            units_filtered,
            units_unfiltered,
            row_filter_rows,
            row_filter_kept,
            ..self.metrics
        }
    }
}

/// The byte range of leaf `l`'s column chunk in `rg` (as the planned
/// units' chunks).
pub(super) fn chunk(
    rg: &parquet::file::metadata::RowGroupMetaData,
    l: usize,
) -> Option<Range<u64>> {
    let c = rg.columns().get(l)?;
    let start = u64::try_from(c.dictionary_page_offset().unwrap_or(c.data_page_offset())).ok()?;
    let len = u64::try_from(c.compressed_size()).ok()?;
    Some(start..start + len)
}

/// The filter pays only where the projected columns outside the predicate
/// hold at least this many times the compressed bytes of those inside it:
/// the predicate columns are decoded a second time for the rows that pass
/// (arrow-rs's predicate cache is off, see `row_filter.rs`), and with the
/// filter wrongly on for a row group that costs that much again.
const SIZE_RATIO: u64 = 2;

/// The predicate's projection over `cols` (top-level columns), added to
/// `picked` as sorted leaves, and whether filtering may pay: some projected
/// leaf lies outside it, holding at least [`SIZE_RATIO`] times the
/// predicate leaves' compressed bytes in the `planned` row groups.
fn predicate_mask(
    meta: &ParquetMetadata,
    cols: &[ColumnPath],
    leaves: &[usize],
    picked: &mut Vec<usize>,
    planned: &[Unit],
) -> (ProjectionMask, Worth) {
    let (mask, p) = projection_mask(meta, cols, &[]);
    let (mut inside, mut outside) = (0u64, 0u64);
    for u in planned {
        let rg = meta.reader.metadata().row_group(u.index);
        for &l in leaves {
            let size = chunk(rg, l).map_or(0, |r| r.end - r.start);
            if p.binary_search(&l).is_ok() {
                inside = inside.saturating_add(size);
            } else {
                outside = outside.saturating_add(size);
            }
        }
    }
    let worth = if leaves.iter().all(|l| p.binary_search(l).is_ok()) {
        Worth::Never
    } else if outside >= inside.saturating_mul(SIZE_RATIO) {
        Worth::Yes
    } else {
        Worth::Small
    };
    picked.extend(p);
    picked.sort_unstable();
    picked.dedup();
    (mask, worth)
}

/// `batch` with its variant columns (top level or nested in the `roots`)
/// in the in-memory form of `engine`, the file's engine schema.
fn variant_columns(
    batch: &RecordBatch,
    engine: &arrow_schema::Schema,
    roots: &std::collections::HashSet<String>,
) -> FormatResult<RecordBatch> {
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        match engine.field_with_name(f.name()) {
            Ok(target) if roots.contains(f.name()) => {
                columns.push(super::variant::to_engine(c, target.data_type())?);
                fields.push(Arc::new(target.clone()));
            }
            _ => {
                columns.push(Arc::clone(c));
                fields.push(Arc::clone(f));
            }
        }
    }
    RecordBatch::try_new_with_options(
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        )),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| FormatError::Corrupt(e.to_string()))
}

/// [`spark_read_array`] for the row filter: a column it cannot widen is
/// not evaluated there.
fn widen_column(a: &ArrayRef) -> Option<ArrayRef> {
    spark_read_array(a).ok()
}

/// `a` as [`spark_read_type`] types it.
///
/// # Errors
/// A millisecond timestamp beyond the microsecond range (Spark's
/// `multiplyExact` fails on it too).
fn spark_read_array(a: &ArrayRef) -> FormatResult<ArrayRef> {
    let bad = |e: arrow_schema::ArrowError| FormatError::Corrupt(e.to_string());
    Ok(match a.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, tz) => Arc::new(
            a.as_primitive::<TimestampMillisecondType>()
                .try_unary::<_, TimestampMicrosecondType, FormatError>(|ms| {
                    ms.checked_mul(1000).ok_or_else(|| {
                        FormatError::Corrupt(format!(
                            "the millisecond timestamp {ms} is out of the microsecond range"
                        ))
                    })
                })?
                .with_timezone_opt(tz.clone()),
        ) as ArrayRef,
        DataType::UInt8 => Arc::new(
            a.as_primitive::<UInt8Type>()
                .unary::<_, arrow_array::types::Int16Type>(i16::from),
        ) as ArrayRef,
        DataType::UInt16 => Arc::new(
            a.as_primitive::<UInt16Type>()
                .unary::<_, arrow_array::types::Int32Type>(i32::from),
        ),
        DataType::UInt32 => Arc::new(
            a.as_primitive::<UInt32Type>()
                .unary::<_, arrow_array::types::Int64Type>(i64::from),
        ),
        DataType::UInt64 => Arc::new(
            a.as_primitive::<UInt64Type>()
                .unary::<_, arrow_array::types::Decimal128Type>(i128::from)
                .with_precision_and_scale(20, 0)
                .map_err(bad)?,
        ),
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let children = s
                .columns()
                .iter()
                .map(spark_read_array)
                .collect::<FormatResult<Vec<_>>>()?;
            let fields = fields
                .iter()
                .zip(&children)
                .map(|(f, c)| Arc::new(f.as_ref().clone().with_data_type(c.data_type().clone())))
                .collect::<Vec<_>>();
            Arc::new(
                StructArray::try_new_with_length(
                    fields.into(),
                    children,
                    s.nulls().cloned(),
                    s.len(),
                )
                .map_err(bad)?,
            )
        }
        DataType::List(f) => {
            let l = a.as_list::<i32>();
            let values = spark_read_array(l.values())?;
            let f = Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(values.data_type().clone()),
            );
            Arc::new(
                ListArray::try_new(f, l.offsets().clone(), values, l.nulls().cloned())
                    .map_err(bad)?,
            )
        }
        DataType::LargeList(f) => {
            let l = a.as_list::<i64>();
            let values = spark_read_array(l.values())?;
            let f = Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(values.data_type().clone()),
            );
            Arc::new(
                LargeListArray::try_new(f, l.offsets().clone(), values, l.nulls().cloned())
                    .map_err(bad)?,
            )
        }
        DataType::Map(f, sorted) => {
            let m = a.as_map();
            let entries: ArrayRef = Arc::new(m.entries().clone());
            let entries = spark_read_array(&entries)?;
            let f = Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(entries.data_type().clone()),
            );
            Arc::new(
                MapArray::try_new(
                    f,
                    m.offsets().clone(),
                    entries.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(bad)?,
            )
        }
        _ => Arc::clone(a),
    })
}

/// The bytes the page locations kept for the sparse header checks hold:
/// a copy of each attached chunk's offset index, alive while the decoder
/// is, so it counts toward the decoder's buffered bytes.
fn sparse_bytes(sparse: &[SparseChunk]) -> usize {
    sparse
        .iter()
        .map(|s| s.pages.capacity() * std::mem::size_of::<PageLocation>())
        .sum::<usize>()
        .saturating_add(std::mem::size_of_val(sparse))
}

/// The most heap bytes one byte of a stored offset index becomes. A page's
/// location takes 7 bytes at least; read, it is kept twice
/// ([`Attached::reader`] and [`SparseChunk::pages`]), 24 bytes each. The
/// optional text size of a page adds 8 bytes and is stored in one at least.
const OFFSET_INDEX_GROWTH: u64 = 7;

/// The bytes of the values of a column besides the 16 that each has as text.
struct Payload {
    least: u64,
    most: u64,
    /// See [`ColumnBytes::inline`].
    inline: u64,
}

/// The [`Payload`] of `col` if it is read as text or bytes. `number`: the engine
/// reads it as a number, which takes none. `None` for text whose length the
/// footer does not have.
fn payload(col: &ColumnChunkMetaData, number: bool) -> Option<Payload> {
    let values = u64::try_from(col.num_values()).ok()?;
    let descr = col.column_descr();
    let (least, most, mut inline) = match descr.physical_type() {
        PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            let len = u64::try_from(descr.type_length()).ok()?;
            let len = if len > 12 { len } else { 0 };
            // A UUID is read as its 36 characters or its 16 bytes.
            let uuid = descr.logical_type_ref() == Some(&LogicalType::Uuid);
            let nulls = match col.statistics().and_then(Statistics::null_count_opt) {
                _ if descr.max_def_level() == 0 => Some(0),
                nulls => nulls,
            };
            let full = values.saturating_sub(nulls.unwrap_or(0));
            let least = if nulls.is_some() { full } else { 0 };
            let most = full.saturating_mul(if uuid { 36 } else { len });
            (least.saturating_mul(len), most, 0)
        }
        PhysicalType::BYTE_ARRAY => {
            // These store every value whole. A dictionary stores a repeated
            // one once, and a delta a part that two share.
            let whole = |e: Encoding| {
                matches!(
                    e,
                    Encoding::PLAIN | Encoding::RLE | Encoding::DELTA_LENGTH_BYTE_ARRAY
                )
            };
            match col.unencoded_byte_array_data_bytes() {
                // A decimal is read without the bytes that only repeat its sign.
                Some(bytes) if number => (0, u64::try_from(bytes).ok()?, 0),
                Some(bytes) => {
                    let (bytes, short) = (u64::try_from(bytes).ok()?, values.saturating_mul(12));
                    (bytes.saturating_sub(short), bytes, bytes.min(short))
                }
                // The widest decimal has 16 bytes.
                None if number => (0, values.saturating_mul(16), 0),
                // With the headers and levels of its pages, which can be most.
                None if col.encodings().all(whole) => {
                    (0, u64::try_from(col.uncompressed_size()).ok()?, 0)
                }
                None => return None,
            }
        }
        _ => (0, 0, 0),
    };
    if descr.max_rep_level() > 0 {
        inline = 0;
    }
    Some(Payload {
        least,
        most,
        inline,
    })
}

/// The least and the most bytes the values of `col` take without their
/// [`Payload`], each of `bits` bits, `rows` being those of its row group. Each
/// list takes `end` bytes to say where it ends.
fn value_bytes(col: &ColumnChunkMetaData, rows: u64, bits: u64, end: u64) -> (u64, u64) {
    let values = u64::try_from(col.num_values()).unwrap_or(0);
    let wide = |values: u64| values.saturating_mul(bits).div_ceil(8);
    // A list or struct around the values can be null too.
    let levels = u64::try_from(col.column_descr().max_def_level()).unwrap_or(0);
    let nulls = values.div_ceil(8).saturating_mul(levels);
    let (lists, innermost) = list_counts(col, rows);
    let most = [nulls, lists.saturating_mul(end)]
        .into_iter()
        .fold(wide(values), u64::saturating_add);
    // A list without an item counts as a value.
    (wide(values.saturating_sub(innermost)), most)
}

/// The most lists the values of `col` are in, those in other lists too: one a
/// row, and for each level below that as many as the footer's histogram has
/// starts of, or without one as there are values. Also those of the last level.
fn list_counts(col: &ColumnChunkMetaData, rows: u64) -> (u64, u64) {
    let levels = usize::try_from(col.column_descr().max_rep_level()).unwrap_or(0);
    let values = u64::try_from(col.num_values()).unwrap_or(0);
    let starts = |depth: usize| {
        // A value that repeats at a level of `depth` or more starts no list there.
        let levels = col.repetition_level_histogram()?.values().get(..depth)?;
        levels.iter().try_fold(0_u64, |sum, &n| {
            Some(sum.saturating_add(u64::try_from(n).ok()?))
        })
    };
    (1..=levels)
        .map(|depth| match depth {
            1 => rows,
            _ => starts(depth).map_or(values, |n| n.min(values)),
        })
        .fold((0, 0), |(sum, _), n| (sum.saturating_add(n), n))
}

/// What the values of one leaf column become.
#[derive(Debug, Clone, Copy)]
struct Leaf {
    /// The bits of each value, `None` for text, whose values differ.
    bits: Option<u64>,
    /// The bytes each list around it takes to say where it ends.
    end: u64,
}

/// The leaves of the engine type `t`, in the order of the file's columns. The
/// lists around it take `end` bytes an end.
fn leaves_of(t: &DataType, end: u64, out: &mut Vec<Leaf>) {
    match t {
        DataType::Struct(fields) => {
            for f in fields {
                leaves_of(f.data_type(), end, out);
            }
        }
        // All of a leaf's lists count as large if one is.
        DataType::LargeList(f) => leaves_of(f.data_type(), 8, out),
        DataType::List(f) | DataType::Map(f, _) | DataType::FixedSizeList(f, _) => {
            leaves_of(f.data_type(), end, out);
        }
        other => {
            let bits = match other {
                DataType::Null => Some(0),
                DataType::Boolean => Some(1),
                DataType::FixedSizeBinary(n) => u64::try_from(*n).ok().map(|n| 8 * n),
                other => other.primitive_width().map(|n| 8 * n as u64),
            };
            out.push(Leaf { bits, end });
        }
    }
}

/// [`FileMetadata::unit_weights`](crate::FileMetadata::unit_weights): the
/// decoded sizes the footer gives, what [`ParquetDecoder::attached`] and
/// [`sparse_bytes`] hold for a row group read alone, and the ranges
/// [`PageStage::plan`] chooses from.
pub(super) fn unit_weights(
    meta: &ParquetMetadata,
    columns: &[ColumnPath],
    o: &FormatOptions,
) -> Vec<UnitWeight> {
    let on = |name| o.bool(name).unwrap_or(true);
    let (page, bloom, dict) = (on("pageIndex"), on("bloomFilter"), on("dictionaryFilter"));
    let footer = meta.reader.metadata();
    // Each with its path, shared by the units.
    let descr = footer.file_metadata().schema_descr();
    let mut types = Vec::new();
    for field in meta.schema.fields() {
        leaves_of(field.data_type(), 4, &mut types);
    }
    let leaves: Vec<(usize, Arc<[String]>, Option<Leaf>)> = projection_mask(meta, columns, &[])
        .1
        .into_iter()
        .map(|leaf| {
            let path = Arc::from(descr.column(leaf).path().parts());
            // None if the schema does not have the file's columns one by one.
            let of = types
                .get(leaf)
                .filter(|_| types.len() == descr.num_columns());
            (leaf, path, of.copied())
        })
        .collect();
    // Once for the file: it walks every chunk of every row group.
    let copy = footer.memory_size() as u64;
    // An entry of the page index (its key with it) and of `sparse`.
    let entry = 16
        + std::mem::size_of::<OffsetIndexMetaData>() as u64
        + std::mem::size_of::<SparseChunk>() as u64;
    // The index itself, behind an `Arc`.
    let index = 16 + std::mem::size_of::<PageIndex>() as u64;
    footer
        .row_groups()
        .iter()
        .map(|rg| {
            let rows = u64::try_from(rg.num_rows()).unwrap_or(0);
            let mut decoded = Some(0_u64);
            let (mut probes, mut dictionaries) = (Vec::new(), Vec::new());
            // Pages are skipped only if every column has an offset index.
            let mut skipping = page.then(|| copy.saturating_add(index));
            let mut columns = Vec::new();
            for (leaf, path, of) in &leaves {
                let Some(c) = rg.columns().get(*leaf) else {
                    continue;
                };
                let bytes = of.and_then(|of| Some((of, payload(c, of.bits.is_some())?)));
                decoded = decoded.zip(bytes.as_ref()).map(|(sum, (of, text))| {
                    let (_, most) = value_bytes(c, rows, of.bits.unwrap_or(128), of.end);
                    let text = if of.bits.is_none() { text.most } else { 0 };
                    sum.saturating_add(most).saturating_add(text)
                });
                let d = c.column_descr();
                let text = matches!(
                    d.physical_type(),
                    PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
                );
                if text || d.max_rep_level() > 0 {
                    columns.extend(bytes.map(|(of, text)| {
                        // As wide as text and the widest number, a decimal.
                        let (least, values) = value_bytes(c, rows, 128, of.end);
                        ColumnBytes {
                            path: Arc::clone(path),
                            values,
                            text: text.most,
                            least: least.saturating_add(text.least),
                            inline: text.inline,
                        }
                    }));
                }
                let (start, len) = c.byte_range();
                let declared = start
                    .checked_add(len)
                    .and_then(|end| index_guard::declared(c, meta.size, &(start..end)).ok());
                let (pages, offsets, filter) = declared.map_or((None, None, None), |d| {
                    (d.column_index, d.offset_index, d.bloom)
                });
                skipping = skipping.zip(offsets.as_ref()).map(|(sum, r)| {
                    let locations = (r.end - r.start).saturating_mul(OFFSET_INDEX_GROWTH);
                    sum.saturating_add(entry).saturating_add(locations)
                });
                if page {
                    probes.extend(pages.into_iter().chain(offsets));
                }
                if !bloom_probe::eligible(c.column_descr()) {
                    continue;
                }
                probes.extend(filter.filter(|r| bloom && bloom_probe::worth(r, len)));
                if dict && dict_probe::all_dictionary(c) {
                    dictionaries.extend(dict_probe::dictionary_range(c, meta.size));
                }
            }
            probes.extend(dictionaries.iter().cloned());
            UnitWeight {
                decoded,
                columns,
                page_skipping: skipping.unwrap_or(0),
                probes,
                dictionaries,
            }
        })
        .collect()
}

#[cfg(test)]
mod offset_index_tests {
    use parquet::file::metadata::page_index::PageIndexBuilder;
    use parquet::file::page_index::offset_index::OffsetIndexMetaData;

    use super::put_offset_index;
    use crate::error::FormatError;

    /// An offset index for a row group or leaf the footer does not have is a corrupt file.
    #[test]
    fn an_offset_index_out_of_bounds_is_corrupt() {
        let index = OffsetIndexMetaData {
            page_locations: Vec::new(),
            unencoded_byte_array_data_bytes: None,
        };
        let mut builder = PageIndexBuilder::new(1, 1);
        assert!(put_offset_index(&mut builder, index.clone(), 0, 0).is_ok());
        let e = put_offset_index(&mut builder, index.clone(), 1, 0).unwrap_err();
        assert!(matches!(e, FormatError::Corrupt(_)), "{e:?}");
        let e = put_offset_index(&mut builder, index, 0, 1).unwrap_err();
        assert!(matches!(e, FormatError::Corrupt(_)), "{e:?}");
    }
}
