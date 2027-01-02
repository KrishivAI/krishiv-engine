// SPDX-License-Identifier: Apache-2.0
//! The file scan: [`FileScan`] (what the planner pushes into, over any
//! [`FileFormat`]) and the [`FileScanSource`] it builds.
//!
//! - **Morsels are pieces of Spark's file partitions**
//!   ([`krishiv_io::split::morsels`]): about four per driver, each a run of
//!   one partition's splits or a byte range of one split, in partition
//!   order. Drivers claim them as they finish, so a filter that keeps
//!   one stretch of a sorted file (the row groups of a few dates) is read
//!   by every driver, not by the two or three that own that stretch's
//!   split. A driver reads a morsel's pieces in order, each through a
//!   [`ScanStream`] (metadata from the cache, schema mapping, the format's
//!   sans-IO decoder, fetches and prefetch through the I/O scheduler); a
//!   piece reads the units its range owns, as a split does, so the rows
//!   and their order are those of the partitions.
//! - **Footers are pipelined**: when a driver opens a split it starts
//!   reading the footer of the next split's file on the I/O runtime
//!   ([`IoContext::prefetch_metadata`]), so it is cached, or held by the driver, by the time that
//!   file is opened.
//! - **Pushdown** ([`ScanPushdown`]) becomes the immutable table-level
//!   [`ScanRequest`]: nested projection, the typed predicates of the pushed
//!   filters, a limit hint, per-file row selections, field mapping and
//!   `_metadata` columns. Pruning keeps a superset of the matching rows, so
//!   pushed filters are never [`FilterPushdown::Exact`]: the `Filter` above
//!   the scan stays. When a conjunct of a pushed filter may raise, rows are
//!   dropped only by the conjuncts written before it and no runtime filter
//!   applies ([`RowLevel`]): the `Filter` sees every row it would raise on.
//! - **Runtime filters** (design P2-T163), attached after planning, join
//!   the request when the scan starts. A split whose filter drops every row
//!   (an empty join build) is skipped without opening its file; the format
//!   prunes row groups with them (re-read at row-group boundaries); each
//!   driver's row stage drops rows from the mapped batches, with its
//!   adaptive switch-off.
//! - **`_metadata`** columns are one `_metadata` struct column appended
//!   after the projection, with Spark's field names, types and order
//!   (`file_path`, `file_name`, `file_size`, `file_block_start`,
//!   `file_block_length`, `file_modification_time`, `row_index`); the file
//!   constants are built once per batch without copying the strings per
//!   row, `row_index` comes from the decoder.
//! - **Memory**: each split's stream reserves its decoder buffers and
//!   prefetch through the scan's consumer in the driver; prefetch is only
//!   ever `try_grow`n, so it never forces arbitration.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::builder::make_view;
use arrow_array::{
    ArrayRef, BinaryViewArray, Int64Array, RecordBatch, RecordBatchOptions, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, FieldRef, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_io::runtime_filter::ScanFilter;
use krishiv_io::split::{
    FilePartition, KeptUnit, MORSELS_PER_DRIVER, MorselSplit, SplitConfig, SplitFile,
};
use krishiv_io::{
    ByteRange, ColumnPath, FileConstants, FileFormat, FileMetadata, FileRef, FormatOptions,
    HeldReads, IoContext, MetadataPins, PushdownExpr, RowFile, RowLevel, ScanOptions, ScanRequest,
    ScanStream, ScanUnitMetrics, SchemaMapper, StoreId, TakeRequest, TakeStream,
};
use krishiv_memory::ConsumerHandle;
use krishiv_types::batch::Batch;
use object_store::path::Path;

use super::partition_prune::{
    dropping_filter, reads_partition_column, static_partition_filters, statically_dropped,
};
use super::scan::{
    FileSelections, FilterPushdown, PushedFilter, ScanPushdown, ScanPushdowns, TakeRows,
};
use super::{global_ref, local_mut};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::morsel::Lane;
use crate::morsel::MorselCursor;
use crate::operator::{GlobalState, LocalState, Source};
use crate::physical::{ScanDeal, SplitFileRef};

mod meta_cols;
pub(crate) use meta_cols::spark_dir_text;
pub(crate) use meta_cols::spark_file_uri;
use meta_cols::{
    any_metadata, constant_string, spark_file_name, spark_file_path, with_metadata_column,
    with_row_id,
};

/// The row id's file column (`BinaryView`, an encoded [`RowFile`]). Internal:
/// never reaches a query's output.
pub const ROW_FILE_COLUMN: &str = "_krishiv_row_file";
/// The row id's position column (`Int64`, the row's position in its file).
pub const ROW_POSITION_COLUMN: &str = "_krishiv_row_index";

/// Name of the `_metadata` struct column (Spark's).
pub const METADATA_COLUMN: &str = "_metadata";

/// How a file scan finds its partitions.
#[derive(Debug, Clone)]
enum Partitions {
    /// Spark's split planning over the listed files.
    Plan(SplitConfig),
    /// Given (a distributed task's partitions, tests).
    Given(Arc<[FilePartition]>),
}

/// The roots Spark prints a read's files under in `_metadata.file_path`: per read path (its
/// store and key), the scheme and authority it was written with (`s3a://bucket` for a store
/// whose id is `s3://bucket`; `s3://` and `s3a://` paths share a store, and Spark prints each
/// file under the spelling of the path that listed it). A file without a root prints under its
/// store id.
///
/// Kept beside the scan, not in the plan (plans stay pure data): a worker that builds the scan
/// from plan data must list the read's paths and derive the roots from them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PathRoots(Arc<[PathRoot]>);

/// One read path's root (see [`PathRoots`]).
#[derive(Debug, Clone, PartialEq, Eq)]
struct PathRoot {
    store: StoreId,
    /// The read path's key (a glob's directory).
    key: Path,
    /// Its number of segments.
    depth: usize,
    /// `<scheme>://<authority>` as written.
    root: Arc<str>,
}

impl PathRoots {
    /// Roots of read paths: `(store, key of the path or a glob's directory, root)`.
    #[must_use]
    pub fn new(roots: impl IntoIterator<Item = (StoreId, Path, String)>) -> Self {
        Self(
            roots
                .into_iter()
                .map(|(store, key, root)| PathRoot {
                    depth: key.parts().count(),
                    store,
                    key,
                    root: Arc::from(root),
                })
                .collect(),
        )
    }

    /// The root of the file `path` in `store`: that of the read path nearest above it (the
    /// longest key it is under; of equal keys the first path's). A file listed under one key
    /// through two spellings is read once (the listing keeps one entry per store and path),
    /// where Spark, reading two file systems, reads it twice.
    #[must_use]
    pub fn root(&self, store: &StoreId, path: &Path) -> Option<&str> {
        let mut best: Option<(usize, &str)> = None;
        for r in self.0.iter() {
            if r.store != *store || path.prefix_match(&r.key).is_none() {
                continue;
            }
            if best.is_none_or(|(d, _)| r.depth > d) {
                best = Some((r.depth, &r.root));
            }
        }
        best.map(|(_, root)| root)
    }
}

/// A scan of listed files of one format, before pushdown (see the module
/// docs). [`ScanPushdown::build`] makes its [`FileScanSource`].
#[derive(Clone)]
pub struct FileScan {
    format: Arc<dyn FileFormat>,
    io: IoContext,
    table: SchemaRef,
    files: Arc<[FileRef]>,
    format_options: FormatOptions,
    scan_options: ScanOptions,
    partitions: Partitions,
    /// The partition columns: constant per file, never read from the file:
    /// from the `name=value` directories above it (the last columns of
    /// `table`), or from `constants`.
    partition_columns: Arc<[FieldRef]>,
    /// Each file's values of the partition columns, when a table format
    /// gives them (Iceberg identity partitions, Delta partition values);
    /// `None` reads them from the directories.
    constants: Option<Arc<FileConstants>>,
    /// The smallest morsel: `spark.sql.files.openCostInBytes`.
    min_morsel_bytes: u64,
    /// `spark.sql.caseSensitive`: table columns find file columns by exact
    /// name (Spark's Parquet reader), unless the pushdown maps otherwise.
    case_sensitive: bool,
    /// Whether files may hold a column under an older type
    /// ([`krishiv_io::FieldMapping::ByNameChangedTypes`]), and then whether names count with their case.
    changed_types: Option<bool>,
    /// The roots `_metadata.file_path` prints files under.
    roots: PathRoots,
    /// Ranges a planning read of the files fetched ([`Self::offer_held`]),
    /// shared by the clones: the first source built takes them.
    held: Arc<Mutex<Option<Arc<HeldReads>>>>,
    /// The footers the table was opened with, kept for this scan's reads.
    pins: Option<Arc<MetadataPins>>,
}

impl std::fmt::Debug for FileScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileScan")
            .field("format", &self.format.name())
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

impl FileScan {
    /// A scan of `files` (in listing order) as the table `table`, planned
    /// into partitions with `splits` (Spark's file split planning).
    #[must_use]
    pub fn new(
        format: Arc<dyn FileFormat>,
        io: IoContext,
        table: SchemaRef,
        files: Vec<FileRef>,
        format_options: FormatOptions,
        scan_options: ScanOptions,
        splits: SplitConfig,
    ) -> Self {
        Self {
            format,
            io,
            table,
            files: files.into(),
            format_options,
            scan_options,
            partitions: Partitions::Plan(splits),
            partition_columns: Arc::from([]),
            constants: None,
            min_morsel_bytes: splits.open_cost_in_bytes,
            case_sensitive: false,
            changed_types: None,
            roots: PathRoots::default(),
            held: Arc::default(),
            pins: None,
        }
    }

    /// Offers the ranges a planning read of these files fetched to the next
    /// source built from this scan or a clone of it: that source reads them
    /// from `held` instead of the store, and drops them when it is dropped
    /// (its query ended). A later source fetches as usual. The planner hands
    /// `held` to the query too, which clears it when it ends even if no
    /// source took it ([`krishiv_io::IoContext::hold_until_query_end`]).
    pub fn offer_held(&self, held: Arc<HeldReads>) {
        *self.held.lock().unwrap_or_else(PoisonError::into_inner) = Some(held);
    }

    /// The same scan with table columns matched to file columns by exact
    /// name (`spark.sql.caseSensitive=true`); the default folds case.
    #[must_use]
    pub fn with_case_sensitive(mut self, case_sensitive: bool) -> Self {
        self.case_sensitive = case_sensitive;
        self
    }

    /// The same scan over files that may hold a column under the type it had
    /// before a later write changed it
    /// ([`krishiv_io::FieldMapping::ByNameChangedTypes`]). `case_sensitive`: as in that mapping.
    #[must_use]
    pub fn with_changed_types(mut self, case_sensitive: bool) -> Self {
        self.changed_types = Some(case_sensitive);
        self
    }

    /// The same scan keeping `pins`, its files' metadata as the planner read
    /// it, until the scan and every source built from it are gone.
    #[must_use]
    pub fn with_metadata_pins(mut self, pins: Option<Arc<MetadataPins>>) -> Self {
        self.pins = pins;
        self
    }

    /// The same scan printing its files' `_metadata.file_path` under `roots` (the scheme and
    /// authority the read's paths were written with).
    #[must_use]
    pub fn with_path_roots(mut self, roots: PathRoots) -> Self {
        self.roots = roots;
        self
    }

    /// The same scan with `columns` as its partition columns: the last
    /// columns of the table, whose values are the `name=value` directories
    /// above each file (Spark's partition discovery).
    #[must_use]
    pub fn with_partition_columns(mut self, columns: Vec<FieldRef>) -> Self {
        self.partition_columns = columns.into();
        self.constants = None;
        self
    }

    /// The same scan with `columns` (columns of the table, anywhere in it)
    /// read from `constants` instead of the files: a table format's
    /// per-file values, which win over a column the file has and fill one
    /// it lacks. Every file of the scan needs values in `constants`, in
    /// the order of `columns`.
    #[must_use]
    pub fn with_file_constants(
        mut self,
        columns: Vec<FieldRef>,
        constants: Arc<FileConstants>,
    ) -> Self {
        self.partition_columns = columns.into();
        self.constants = Some(constants);
        self
    }

    /// The same scan reading exactly `partitions` (split file indexes refer
    /// to the listed files), as a distributed task does.
    ///
    /// Prefer [`Self::with_file_splits`] when the files differ too: split
    /// file indexes always refer to the files the scan was given.
    #[must_use]
    pub fn with_partitions(mut self, partitions: Vec<FilePartition>) -> Self {
        self.partitions = Partitions::Given(partitions.into());
        self
    }

    /// The same scan reading exactly `files` in `partitions` (split file
    /// indexes refer to `files`), as a distributed task does: the listed
    /// files with their versions pinned.
    #[must_use]
    pub fn with_file_splits(mut self, files: Vec<FileRef>, partitions: Vec<FilePartition>) -> Self {
        self.files = files.into();
        self.partitions = Partitions::Given(partitions.into());
        self
    }

    /// The source reading `pushdowns` ([`ScanPushdown::build`] without the
    /// type erasure).
    ///
    /// # Errors
    /// As [`ScanPushdown::build`].
    pub fn source(&self, pushdowns: ScanPushdowns) -> Result<FileScanSource> {
        FileScanSource::new(self, pushdowns)
    }

    /// The listed files, in listing order (split file indexes refer to
    /// them).
    #[must_use]
    pub fn files(&self) -> &[FileRef] {
        &self.files
    }

    /// The URI of each of [`Self::files`], as Spark's `inputFiles` and `input_file_name()` print it.
    pub(crate) fn file_uris(&self) -> impl Iterator<Item = String> + '_ {
        self.files.iter().map(|f| spark_file_uri(f, &self.roots))
    }

    /// The format the files are read with.
    #[must_use]
    pub fn format(&self) -> &Arc<dyn FileFormat> {
        &self.format
    }

    /// The parsed read options.
    #[must_use]
    pub fn format_options(&self) -> &FormatOptions {
        &self.format_options
    }

    fn plan(&self) -> Arc<[FilePartition]> {
        match &self.partitions {
            Partitions::Given(p) => Arc::clone(p),
            Partitions::Plan(cfg) => {
                let caps = self.format.capabilities(&self.format_options);
                let files: Vec<SplitFile> = self
                    .files
                    .iter()
                    .map(|f| SplitFile {
                        size: f.size,
                        splittable: caps.is_splittable(f.path.as_ref()),
                    })
                    .collect();
                krishiv_io::split::plan(cfg, &files).into()
            }
        }
    }
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

impl ScanPushdown for FileScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.table)
    }

    fn is_partition_column(&self, column: &ColumnPath) -> bool {
        column.0.len() == 1
            && self
                .partition_columns
                .iter()
                .any(|p| p.name() == column.root())
    }

    /// Spark's `QUERY_ONLY_CORRUPT_RECORD_COLUMN` rule: a JSON or CSV read whose referenced data
    /// columns (partition columns left out; `_metadata` and the row index are not columns of the
    /// table) are exactly the corrupt-record column.
    fn only_reads_corrupt_record(&self, referenced: &[&str]) -> bool {
        let Some(corrupt) = self.format.corrupt_record_column(&self.format_options) else {
            return false;
        };
        let mut data = referenced
            .iter()
            .filter(|n| !self.partition_columns.iter().any(|p| p.name() == **n));
        data.next().is_some_and(|n| *n == corrupt) && data.next().is_none()
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        if reads_partition_column(&self.partition_columns, filter) {
            return FilterPushdown::Unsupported;
        }
        // Pruning keeps a superset of the matching rows; the row evaluator
        // is never run by the scan.
        if filter.expr.is_some() {
            FilterPushdown::Inexact
        } else {
            FilterPushdown::Unsupported
        }
    }

    fn supports_selection(&self) -> bool {
        self.format.capabilities(&self.format_options).selection
    }

    fn supports_variant_requests(&self) -> bool {
        self.format
            .capabilities(&self.format_options)
            .variant_requests
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        Ok(Arc::new(self.source(pushdowns)?))
    }

    fn supports_take(&self) -> bool {
        let caps = self.format.capabilities(&self.format_options);
        caps.selection
            && caps.row_index
            && caps.random_access.is_some()
            // A skipped file would make the second read differ from the first.
            && !self.scan_options.ignore_corrupt_files
            && !self.scan_options.ignore_missing_files
    }

    fn in_files(&self, column: &str) -> bool {
        !self.partition_columns.iter().any(|p| p.name() == column)
    }

    fn take(&self, take: TakeRows) -> BoxFuture<'_, Result<TakeStream>> {
        Box::pin(async move {
            let TakeRows {
                file,
                rows,
                projection,
                mem,
                gate,
                reads,
            } = take;
            let p = ScanPushdowns {
                projection: Some(projection),
                ..ScanPushdowns::default()
            };
            let table = table_request(self, &p)?;
            if table.layout.iter().any(|s| matches!(s, Slot::Partition(_))) {
                return Err(internal("take of a partition column".to_owned()));
            }
            let request = TakeRequest::new(
                file,
                table.request.table_schema,
                table.request.projection,
                table.request.mapping,
                rows,
            );
            let stream = krishiv_io::take(
                self.format.as_ref(),
                &self.io.charging(reads.as_ref()),
                request,
                &self.format_options,
                mem,
                self.scan_options,
            )
            .await?;
            Ok(stream.with_gate(gate))
        })
    }

    fn with_file_splits(
        &self,
        files: Vec<FileRef>,
        partitions: Vec<FilePartition>,
    ) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(self.clone().with_file_splits(files, partitions)))
    }

    fn deal(&self) -> Option<ScanDeal> {
        Some(ScanDeal::Files {
            files: self.files.iter().map(SplitFileRef::from_file_ref).collect(),
            partitions: self.plan().to_vec(),
        })
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        check_capabilities(self, pushdowns)?;
        Ok(table_request(self, pushdowns)?.output)
    }
}

/// Counters of a file scan, summed over every split read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileScanMetrics {
    /// Splits opened.
    pub splits: u64,
    /// Files opened (each counts once, with the first piece of it that is opened).
    pub files: u64,
    /// Units (row groups) decoders were opened with, after statistics pruning.
    pub units: u64,
    /// Units skipped by dynamic filters or dictionaries.
    pub units_pruned: u64,
    /// Pages skipped by page indexes.
    pub pages_pruned: u64,
    /// Row groups whose page index failed a check and was not used.
    pub page_index_rejected: u64,
    /// Units a stored Bloom filter ruled out (also in `units_pruned`).
    pub units_pruned_bloom: u64,
    /// Units whose Bloom filter failed a check and was not used.
    pub bloom_rejected: u64,
    /// Units a dictionary page ruled out (also in `units_pruned`).
    pub units_pruned_dictionary: u64,
    /// Row groups whose rows a runtime filter selected by dictionary code.
    pub units_code_filtered: u64,
    /// Rows dropped that way.
    pub code_rows_dropped: u64,
    /// Units whose dictionary page failed a check and was not used.
    pub dictionary_rejected: u64,
    /// Rows decoded.
    pub rows: u64,
    /// Bytes pushed into decoders.
    pub bytes: u64,
    /// Bytes of decode working sets taken without a reservation: the pool
    /// was full and nothing could be spilled for them
    /// (`krishiv_io::ScanGate`).
    pub decode_overcommit_bytes: u64,
    /// Nanoseconds streams waited for their decode share
    /// (`krishiv_io::ScanGate`: another stream's share, or the pool
    /// spilling for it); part of the scan's `blocked_io`.
    pub decode_gate_wait_ns: u64,
    /// Records the decoders dropped because they could not decode them.
    pub bad_records: u64,
    /// Units decoded with the row filter (predicate columns first).
    pub units_filtered: u64,
    /// Units decoded without it.
    pub units_unfiltered: u64,
    /// Rows the row filter evaluated while decoding.
    pub row_filter_rows: u64,
    /// Rows it kept.
    pub row_filter_kept: u64,
    /// Filters marked as Spark's dynamic partition pruning that were not
    /// published when a scan under a row-level prefix started: treated as
    /// absent (expected 0: the scan's pipeline waits for their builds).
    pub dpp_filters_unready: u64,
    /// What the splits' reads cost (byte ranges read, bytes, time waited,
    /// time outstanding).
    pub reads: krishiv_io::ReadStats,
}

impl FileScanMetrics {
    /// The `EXPLAIN ANALYZE` counters, once a split was read or a unit pruned: units
    /// (row groups) decoded and skipped, rows and bytes decoded, and how
    /// the row filter ran (`row_filter_*` only where it did); the page
    /// index and stored Bloom filters' work where either pruned or was
    /// rejected; the decode over-commit when there was any.
    pub(super) fn extra(&self) -> crate::metrics::ExtraMetrics {
        let mut out = Vec::new();
        // Also when every file was pruned unopened (no split read).
        if self.splits > 0 || self.units_pruned > 0 {
            out = crate::metrics::counts([
                ("scan_splits", self.splits),
                ("scan_files", self.files),
                ("scan_units", self.units),
                ("scan_units_pruned", self.units_pruned),
                ("scan_rows_decoded", self.rows),
                ("scan_bytes", self.bytes),
            ]);
        }
        if self.units_filtered > 0 || self.row_filter_rows > 0 {
            out.extend(crate::metrics::counts([
                ("row_filter_units", self.units_filtered),
                ("row_filter_units_skipped", self.units_unfiltered),
                ("row_filter_rows", self.row_filter_rows),
                ("row_filter_kept", self.row_filter_kept),
            ]));
        }
        if self.dpp_filters_unready > 0 {
            out.extend(crate::metrics::counts([(
                "dpp_filters_unready",
                self.dpp_filters_unready,
            )]));
        }
        if self.pages_pruned > 0 || self.page_index_rejected > 0 {
            out.extend(crate::metrics::counts([
                ("scan_pages_pruned", self.pages_pruned),
                ("page_index_rejected", self.page_index_rejected),
            ]));
        }
        if self.units_pruned_bloom > 0 || self.bloom_rejected > 0 {
            out.extend(crate::metrics::counts([
                ("scan_units_pruned_bloom", self.units_pruned_bloom),
                ("bloom_rejected", self.bloom_rejected),
            ]));
        }
        if self.units_pruned_dictionary > 0 || self.dictionary_rejected > 0 {
            out.extend(crate::metrics::counts([
                ("scan_units_pruned_dictionary", self.units_pruned_dictionary),
                ("dictionary_rejected", self.dictionary_rejected),
            ]));
        }
        if self.units_code_filtered > 0 {
            out.extend(crate::metrics::counts([
                ("scan_units_code_filtered", self.units_code_filtered),
                ("scan_code_rows_dropped", self.code_rows_dropped),
            ]));
        }
        if self.reads.reads > 0 {
            // Mean reads in flight over a span is `scan_read_inflight_ns`
            // divided by that span (the scan's wall time in the profile).
            out.extend(crate::metrics::counts([
                ("scan_reads", self.reads.reads),
                ("scan_read_bytes", self.reads.bytes),
                ("scan_read_wait_ns", self.reads.wait_ns),
                ("scan_read_inflight_ns", self.reads.inflight_ns),
            ]));
        }
        if self.decode_overcommit_bytes > 0 {
            out.extend(crate::metrics::counts([(
                "decode_overcommit_bytes",
                self.decode_overcommit_bytes,
            )]));
        }
        if self.bad_records > 0 {
            out.extend(crate::metrics::counts([(
                "scan_bad_records",
                self.bad_records,
            )]));
        }
        if self.decode_gate_wait_ns > 0 {
            out.extend(crate::metrics::counts([(
                "decode_gate_wait_ns",
                self.decode_gate_wait_ns,
            )]));
        }
        out
    }

    pub(super) fn add_reads(&mut self, r: &krishiv_io::ReadStats) {
        self.reads.add(r);
    }

    pub(super) fn add(&mut self, m: &ScanUnitMetrics, overcommitted: u64, gate_wait_ns: u64) {
        self.decode_overcommit_bytes += overcommitted;
        self.decode_gate_wait_ns += gate_wait_ns;
        self.splits += 1;
        self.units += m.units;
        self.units_pruned += m.units_pruned;
        self.pages_pruned += m.pages_pruned;
        self.page_index_rejected += m.page_index_rejected;
        self.units_pruned_bloom += m.units_pruned_bloom;
        self.bloom_rejected += m.bloom_rejected;
        self.units_pruned_dictionary += m.units_pruned_dictionary;
        self.dictionary_rejected += m.dictionary_rejected;
        self.units_code_filtered += m.units_code_filtered;
        self.code_rows_dropped += m.code_rows_dropped;
        self.rows += m.rows;
        self.bytes += m.bytes_pushed;
        self.units_filtered += m.units_filtered;
        self.units_unfiltered += m.units_unfiltered;
        self.row_filter_rows += m.row_filter_rows;
        self.row_filter_kept += m.row_filter_kept;
        self.bad_records += m.bad_records;
    }
}

/// The source of a file scan (see the module docs).
pub struct FileScanSource {
    format: Arc<dyn FileFormat>,
    io: IoContext,
    files: Arc<[FileRef]>,
    partitions: Arc<[FilePartition]>,
    min_morsel_bytes: u64,
    /// Table level, immutable.
    request: ScanRequest,
    selection: Option<Arc<dyn FileSelections>>,
    format_options: FormatOptions,
    scan_options: ScanOptions,
    output: SchemaRef,
    /// The decoded batches' schema (`output` before `_metadata`).
    mapped: SchemaRef,
    /// The partition columns as the table types them.
    partition_fields: Arc<[FieldRef]>,
    /// Their values per file, when not from the directories.
    constants: Option<Arc<FileConstants>>,
    /// Where each column of `mapped` comes from; empty without partition
    /// columns (the decoded batch is `mapped`).
    layout: Vec<Slot>,
    runtime: super::RuntimeFilters,
    metrics: Arc<Mutex<FileScanMetrics>>,
    /// The files a piece was opened for, so `FileScanMetrics::files` counts each once however many pieces
    /// (of one split, or of splits that do not start at byte 0) are read.
    opened_files: Arc<Mutex<std::collections::HashSet<usize>>>,
    /// The pushed filters that read a partition column, as the typed trees they are: a file whose partition
    /// values none of them can match is never opened (static partition pruning, P3-T025).
    static_partition: Vec<PushdownExpr>,
    /// Whether the row id ends the output.
    row_id: bool,
    /// One morsel per partition, its batches tagged with the partition's
    /// index ([`ScanPushdowns::partition_order`]).
    partition_order: bool,
    /// The roots `_metadata.file_path` prints files under.
    roots: PathRoots,
    /// The key bounds cell a sorted-runs aggregate above reads
    /// ([`ScanPushdowns::sorted_bounds`]), filled by the global state.
    sorted_bounds: Option<super::SortedBoundsTarget>,
    /// Ranges a planning read fetched, taken from the scan when this source
    /// was built ([`FileScan::offer_held`]).
    held: Option<Arc<HeldReads>>,
    /// Held, never read: the cache serves the scan these footers.
    _pins: Option<Arc<MetadataPins>>,
}

impl std::fmt::Debug for FileScanSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileScanSource")
            .field("format", &self.format.name())
            .field("partitions", &self.partitions.len())
            .field("request", &self.request)
            .finish_non_exhaustive()
    }
}

struct FileScanGlobal {
    /// The morsels, in partition order.
    morsels: Vec<Vec<MorselSplit>>,
    /// With [`ScanPushdowns::partition_order`], the index of each morsel's
    /// partition (a morsel is a whole partition); else empty.
    morsel_partitions: Vec<u32>,
    cursor: MorselCursor,
    /// The table-level request with the runtime filters attached.
    request: ScanRequest,
    /// The runtime filters on partition columns, with the column's index
    /// among the partition fields: a file whose value none passes is never
    /// opened (dynamic partition pruning).
    partition_filters: Vec<(usize, ScanFilter)>,
    /// Rows returned by every driver (for a limit hint).
    returned: AtomicU64,
    /// The scan's context forked for this execution: its reads charge this query's read budget
    /// (`krishiv.query.maxScanBytes`) and no other execution's.
    io: IoContext,
}

/// Adds what a finished (or abandoned) split cost to the scan's totals, and
/// the records it left out to the task's count.
fn record_split(
    metrics: &Mutex<FileScanMetrics>,
    current: &Current,
    bad_records: Option<&krishiv_types::bad_record::BadRecords>,
) {
    if let Some(kept) = bad_records {
        kept.count(current.stream.metrics().bad_records);
    }
    let mut metrics = metrics.lock().unwrap_or_else(PoisonError::into_inner);
    metrics.add(
        &current.stream.metrics(),
        current.stream.overcommitted(),
        current.stream.gate_wait_ns(),
    );
    metrics.add_reads(&current.stream.read_stats());
}

/// The piece being read.
struct Current {
    stream: ScanStream,
    file: usize,
    /// The planned split the piece belongs to (for `_metadata`).
    split: ByteRange,
    /// The file's partition values, one row each, as the partition fields
    /// type them.
    partition_values: Vec<ArrayRef>,
    /// The encoded file of the row id, when the scan appends one.
    row_file: Option<Buffer>,
}

type MetadataFuture = BoxFuture<'static, krishiv_io::Result<Arc<dyn FileMetadata>>>;

struct FileScanLocal {
    /// The execution's context ([`FileScanGlobal::io`]): every read of this driver goes through it.
    io: IoContext,
    consumer: Arc<ConsumerHandle>,
    /// The query's scan decode gate.
    gate: Arc<krishiv_io::ScanGate>,
    /// The driver's turn in an ordered result, handed to every stream it
    /// opens ([`Source::set_turn`]).
    turn: Option<Arc<krishiv_io::ScanTurn>>,
    /// Where it reports each claim, with the turn ([`Source::set_turn`]).
    claims: Option<crate::operator::ClaimReport>,
    /// The claimed morsel and its next piece.
    morsel: Option<(usize, usize)>,
    current: Option<Current>,
    /// The footer read in flight for a file this driver opens next.
    ahead: Option<(usize, MetadataFuture)>,
    claimed: u64,
    lane: Option<Lane>,
    taken: usize,
    /// The claim ordinal of the claimed morsel.
    position: Option<u64>,
    /// What the last piece read measured for its row-level filter, and its
    /// file: the next piece of that file starts from it instead of guessing
    /// again.
    row_filter: Option<(usize, bool)>,
    rows: super::ScanRows,
    /// The scan's totals, to record a split this driver abandons (a limit above
    /// stopped it before the split's end): its reads were made and paid for. The
    /// split's rows, bytes and unit counts are added with them; the decode
    /// over-commit of its last unit is added when the stream drops, later.
    totals: Arc<Mutex<FileScanMetrics>>,
    /// The first partition id of the driver's pipeline-group member (a
    /// `UNION ALL` input after the first): added to a partition-ordered
    /// batch's partition index, as Spark's `UnionRDD` numbers partitions.
    base: u32,
    /// Where the undecodable records are counted, and with
    /// `onBadRecord=dead_letter` kept. `None` when the query has no collector.
    bad_records: Option<Arc<krishiv_types::bad_record::BadRecords>>,
}

impl Drop for FileScanLocal {
    fn drop(&mut self) {
        if let Some(current) = self.current.take() {
            record_split(&self.totals, &current, self.bad_records.as_deref());
        }
    }
}

/// Rejects pushdowns the format cannot honour (`build` and
/// `output_schema` alike).
fn check_capabilities(scan: &FileScan, p: &ScanPushdowns) -> Result<()> {
    let caps = scan.format.capabilities(&scan.format_options);
    if p.selection.is_some() && !caps.selection {
        return Err(unsupported(format!(
            "row selections over the {} format",
            scan.format.name()
        )));
    }
    if p.metadata.row_index && !caps.row_index {
        return Err(unsupported(format!(
            "_metadata.row_index over the {} format",
            scan.format.name()
        )));
    }
    if p.row_id && (any_metadata(&p.metadata) || !scan.supports_take()) {
        return Err(internal(format!(
            "a row id over this scan of the {} format",
            scan.format.name()
        )));
    }
    Ok(())
}

/// Where a column of a partitioned scan's output comes from.
#[derive(Clone, Copy, Debug)]
enum Slot {
    /// The decoded batch's column.
    Data(usize),
    /// The partition column (index into the scan's partition fields).
    Partition(usize),
}

/// What [`table_request`] decides for a scan.
struct TableRequest {
    request: ScanRequest,
    /// The output before `_metadata`, partition columns included.
    mapped: SchemaRef,
    /// The output with `_metadata`.
    output: SchemaRef,
    partition_fields: Arc<[FieldRef]>,
    layout: Vec<Slot>,
}

/// The table-level request of a scan of `scan` with `p`, the schema its
/// columns map to (the mapped output does not depend on the file: it maps
/// onto the table) and the output schema (with `_metadata`).
///
/// Partition columns are not in the files: the format is asked for the
/// data columns only (a CSV reader would otherwise find every record
/// short), and the partition columns are added from each file's path.
fn table_request(scan: &FileScan, p: &ScanPushdowns) -> Result<TableRequest> {
    let projection: Vec<ColumnPath> = p.projection.clone().unwrap_or_else(|| {
        scan.table
            .fields()
            .iter()
            .map(|f| ColumnPath::new(f.name()))
            .collect()
    });
    // The partition columns with the types the table (the analyzer's
    // binding) gives them, which may differ from this listing's.
    let partition_fields: Arc<[FieldRef]> = scan
        .partition_columns
        .iter()
        .map(|f| {
            scan.table.field_with_name(f.name()).map_or_else(
                |_| Arc::clone(f),
                |t| {
                    // The listing's mark of a column a user schema typed
                    // (how its values read) stays on the table's field.
                    let mut metadata = t.metadata().clone();
                    if let Some(mark) = f.metadata().get(krishiv_io::PARTITION_VALUE_KEY) {
                        metadata.insert(krishiv_io::PARTITION_VALUE_KEY.to_owned(), mark.clone());
                    }
                    Arc::new(t.clone().with_metadata(metadata))
                },
            )
        })
        .collect();
    let partition_of = |c: &ColumnPath| {
        partition_fields
            .iter()
            .position(|f| c.0.len() == 1 && f.name() == c.root())
    };
    let data_table: SchemaRef = if partition_fields.is_empty() {
        Arc::clone(&scan.table)
    } else {
        Arc::new(Schema::new_with_metadata(
            scan.table
                .fields()
                .iter()
                .filter(|f| !partition_fields.iter().any(|p| p.name() == f.name()))
                .cloned()
                .collect::<Vec<_>>(),
            scan.table.metadata().clone(),
        ))
    };
    let data_projection: Vec<ColumnPath> = projection
        .iter()
        .filter(|c| partition_of(c).is_none())
        .cloned()
        .collect();
    // A filter on a partition column is not applied here, nor any filter
    // written after it: the filter above evaluates all of them.
    let usable: Vec<PushedFilter> = p
        .filters
        .iter()
        .take_while(|f| !reads_partition_column(&scan.partition_columns, f))
        .cloned()
        .collect();
    let exprs: Vec<PushdownExpr> = usable.iter().filter_map(|f| f.expr.clone()).collect();
    let mut request = ScanRequest::new(Arc::clone(&data_table), data_projection);
    request.predicate = match exprs.len() {
        0 => None,
        1 => exprs.into_iter().next(),
        _ => Some(PushdownExpr::And(exprs)),
    };
    // A pushed strict `variant_get` that may raise is evaluated on every row
    // the scan reads, as Spark's reader does: no row stage, late
    // materialisation or runtime filter keeps a row from it. Static
    // row-group and page pruning and partition filters still apply.
    request.row_level = if p
        .variant_requests
        .iter()
        .any(krishiv_io::VariantRequest::may_raise)
    {
        RowLevel::Prefix(None)
    } else {
        scan_row_level(&p.filters, usable.len())
    };
    request.partition_columns = partition_fields.iter().map(|f| f.name().clone()).collect();
    request.limit = p.limit.filter(|_| p.filters.is_empty());
    request.metadata_cols = p.metadata;
    request.variant_requests.clone_from(&p.variant_requests);
    request.variant_predicates.clone_from(&p.variant_predicates);
    request.metadata_cols.row_index |= p.row_id;
    request.mapping = match &p.mapping {
        // A pushdown that names no mapping takes the scan's rule for changed types, or the session's case rule.
        krishiv_io::FieldMapping::ByName {
            case_sensitive: false,
        } => match scan.changed_types {
            Some(case_sensitive) => krishiv_io::FieldMapping::ByNameChangedTypes { case_sensitive },
            None => krishiv_io::FieldMapping::ByName {
                case_sensitive: scan.case_sensitive,
            },
        },
        other => other.clone(),
    };
    let decoded = Arc::clone(SchemaMapper::new(&request, data_table, "")?.output_schema());
    let (mapped, layout) = if partition_fields.is_empty() {
        (decoded, Vec::new())
    } else {
        // The decoded batch has one column per distinct top-level column
        // of the projection, in order of first appearance (nested paths
        // of one column merge into it).
        let mut fields: Vec<FieldRef> = Vec::new();
        let mut layout = Vec::new();
        let mut seen: Vec<&str> = Vec::new();
        let mut data = 0;
        for c in &projection {
            if seen.contains(&c.root()) {
                continue;
            }
            seen.push(c.root());
            if let Some(k) = partition_of(c) {
                fields.push(Arc::new(
                    partition_fields[k].as_ref().clone().with_nullable(true),
                ));
                layout.push(Slot::Partition(k));
            } else {
                fields.push(Arc::clone(&decoded.fields()[data]));
                layout.push(Slot::Data(data));
                data += 1;
            }
        }
        // What the format adds after the projection (the row index).
        for i in data..decoded.fields().len() {
            fields.push(Arc::clone(&decoded.fields()[i]));
            layout.push(Slot::Data(i));
        }
        (
            Arc::new(Schema::new_with_metadata(
                fields,
                decoded.metadata().clone(),
            )),
            layout,
        )
    };
    let output = if p.row_id {
        with_row_id(&mapped)
    } else {
        with_metadata_column(&mapped, &request.metadata_cols)
    };
    Ok(TableRequest {
        request,
        mapped,
        output,
        partition_fields,
        layout,
    })
}

/// [`row_level`] over the first `usable` of `filters`, the rest being left
/// to the filter above the scan. A filter left out that may raise must
/// still see every row it could raise on, so then no runtime filter and no
/// later conjunct may drop rows: the prefix is all the scan has.
fn scan_row_level(filters: &[PushedFilter], usable: usize) -> RowLevel {
    let level = row_level(&filters[..usable]);
    let left_out_may_raise = filters[usable..]
        .iter()
        .any(|f| matches!(f.rows, RowLevel::Prefix(_)));
    if !matches!(level, RowLevel::Full) || !left_out_may_raise {
        return level;
    }
    let mut parts: Vec<PushdownExpr> = filters[..usable]
        .iter()
        .filter_map(|f| f.expr.clone())
        .collect();
    RowLevel::Prefix(match parts.len() {
        0 | 1 => parts.pop(),
        _ => Some(PushdownExpr::And(parts)),
    })
}

/// What the scan may drop rows by, over the pushed `filters` (a
/// conjunction, in written order): every filter's typed form while none
/// has a conjunct that may raise; at the first that has one, its prefix,
/// and no later filter.
fn row_level(filters: &[PushedFilter]) -> RowLevel {
    let mut parts = Vec::new();
    for f in filters {
        match &f.rows {
            RowLevel::Prefix(p) => {
                parts.extend(p.iter().cloned());
                return RowLevel::Prefix(match parts.len() {
                    0 | 1 => parts.pop(),
                    _ => Some(PushdownExpr::And(parts)),
                });
            }
            _ => parts.extend(f.expr.iter().cloned()),
        }
    }
    RowLevel::Full
}

impl FileScanSource {
    fn new(scan: &FileScan, p: ScanPushdowns) -> Result<Self> {
        check_capabilities(scan, &p)?;
        let TableRequest {
            request,
            mapped,
            output,
            partition_fields,
            layout,
        } = table_request(scan, &p)?;
        let static_partition = static_partition_filters(&scan.partition_columns, &p.filters);
        Ok(Self {
            format: Arc::clone(&scan.format),
            io: scan.io.clone(),
            files: Arc::clone(&scan.files),
            partitions: scan.plan(),
            min_morsel_bytes: scan.min_morsel_bytes,
            request,
            selection: p.selection,
            format_options: scan.format_options.clone(),
            scan_options: scan.scan_options,
            output,
            partition_fields,
            constants: scan.constants.clone(),
            layout,
            mapped,
            runtime: p.dynamic,
            metrics: Arc::new(Mutex::new(FileScanMetrics::default())),
            opened_files: Arc::default(),
            static_partition,
            row_id: p.row_id,
            partition_order: p.partition_order,
            roots: scan.roots.clone(),
            _pins: scan.pins.clone(),
            sorted_bounds: p.sorted_bounds,
            held: scan
                .held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        })
    }

    /// The table-level request every split reads.
    #[must_use]
    pub fn request(&self) -> &ScanRequest {
        &self.request
    }

    /// The planned partitions (cut into morsels when the scan starts).
    #[must_use]
    pub fn partitions(&self) -> &[FilePartition] {
        &self.partitions
    }

    /// Counters of the splits read so far.
    #[must_use]
    pub fn metrics(&self) -> FileScanMetrics {
        *self.metrics.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn file(&self, i: usize) -> Result<&FileRef> {
        self.files
            .get(i)
            .ok_or_else(|| internal(format!("split of file {i} out of {}", self.files.len())))
    }

    fn end_split(&self, current: &Current, local: &FileScanLocal) {
        record_split(&self.metrics, current, local.bad_records.as_deref());
    }

    /// The morsels the drivers of `ctx`'s executor claim: whole splits
    /// when the scan reports a `row_index` that isn't positional (a text
    /// format would count the lines before every piece again), else byte
    /// pieces, no smaller than `spark.sql.files.openCostInBytes` when it is
    /// above zero.
    ///
    /// When pruning at scan start (`request`'s predicate and the runtime
    /// filters already published) keeps at most half the bytes, the
    /// morsels share the rows left instead ([`Self::pruned_morsels`]): byte
    /// morsels of clustered data would leave those rows on a driver or two.
    /// So do the morsels of a small scan: one too small for four byte
    /// morsels per driver at the floor, in no more splits than the morsels
    /// it is cut into (which bounds the cached footers it plans). A table of a few
    /// MiB is otherwise one morsel, however many row groups it has. The
    /// bound grows with the floor and the drivers (512 MiB at 32 drivers
    /// and the default 4 MiB), and a zero floor makes no scan small.
    fn morsels(
        &self,
        ctx: &TaskContext,
        request: &ScanRequest,
        partition_filters: &[(usize, ScanFilter)],
    ) -> Vec<Vec<MorselSplit>> {
        let caps = self.format.capabilities(&self.format_options);
        let splittable = |f: usize| {
            self.files
                .get(f)
                .is_some_and(|f| caps.is_splittable(f.path.as_ref()))
        };
        let drivers = ctx.layout_parallelism();
        // Whole partitions: one driver reads each in its row order.
        if self.partition_order
            || (self.request.metadata_cols.row_index && caps.random_access.is_none())
        {
            return krishiv_io::split::morsels(&self.partitions, u64::MAX, splittable);
        }
        let target =
            krishiv_io::split::morsel_bytes(&self.partitions, drivers, self.min_morsel_bytes);
        let splits = self
            .partitions
            .iter()
            .map(|p| p.splits.len())
            .sum::<usize>() as u64;
        let small = target <= self.min_morsel_bytes
            && splits <= (drivers.max(1) as u64).saturating_mul(MORSELS_PER_DRIVER);
        if let Some(m) =
            self.pruned_morsels(request, partition_filters, drivers, &splittable, small)
        {
            return m;
        }
        krishiv_io::split::morsels(&self.partitions, target, splittable)
    }

    /// [`MORSELS_PER_DRIVER`] morsels per driver of about equal rows kept by
    /// `request`'s pruning, or `None` when a pruning predicate is missing,
    /// pruning keeps more than half the bytes, or a split's file is not
    /// splittable or its footer (with its units) is not cached: the planner
    /// read every footer, so it normally is. Pruning here only weighs the
    /// morsels: each reader prunes its pieces again and counts what it
    /// skips. Also `None` when a filter conjunct above may raise: a small
    /// file stays one morsel, so the first row in file order that raises
    /// is the one reported.
    ///
    /// Each file's units are weighed with the file-level request its reader
    /// uses (`SchemaMapper::file_request`): with the table-level one a
    /// field-id read of a file whose names are swapped weighs another
    /// column's units (rows are never lost: pruned units stay in the pieces,
    /// `split::pruned_morsels`). A file that does not map (its reader fails)
    /// gives up pruning. A file a partition filter drops keeps
    /// nothing. When nothing is kept, each partition is one morsel.
    ///
    /// A `small` scan (its byte morsels are at the floor) needs neither a
    /// predicate nor half the bytes pruned: its morsels are cut by rows
    /// anyway, one unit at least each.
    fn pruned_morsels(
        &self,
        request: &ScanRequest,
        partition_filters: &[(usize, ScanFilter)],
        drivers: usize,
        splittable: &impl Fn(usize) -> bool,
        small: bool,
    ) -> Option<Vec<Vec<MorselSplit>>> {
        if !request.row_level.runtime_filters() && partition_filters.is_empty() {
            return None;
        }
        let mut conjuncts: Vec<PushdownExpr> = request.predicate.iter().cloned().collect();
        conjuncts.extend(request.dynamic.iter().filter_map(ScanFilter::predicate));
        let predicate = match conjuncts.len() {
            0 if small => None,
            0 => return None,
            1 => conjuncts.pop(),
            _ => Some(PushdownExpr::And(conjuncts)),
        };
        // Without runtime filters, so no filter counts a unit skipped here.
        let mut req = request.clone();
        req.dynamic = Vec::new();
        req.predicate = predicate;
        // Walked in order, a scan that is not small gives up as soon as more
        // than half its bytes are kept, without pruning the rest.
        let bytes = self
            .partitions
            .iter()
            .flat_map(|p| &p.splits)
            .map(|s| s.range.len())
            .fold(0, u64::saturating_add);
        let (mut kept_bytes, mut kept_rows) = (0_u64, 0_u64);
        let mut kept = Vec::with_capacity(self.partitions.len());
        for p in self.partitions.iter() {
            let mut splits = Vec::with_capacity(p.splits.len());
            for s in &p.splits {
                if !splittable(s.file) {
                    return None;
                }
                let file = self.files.get(s.file)?;
                let dropped = self.drops_file(partition_filters, file);
                if dropped {
                    splits.push(Vec::new());
                    continue;
                }
                let needs = self.scan_options.needs;
                let meta = self.io.cached_metadata(
                    self.format.as_ref(),
                    file,
                    needs,
                    &self.format_options,
                )?;
                meta.unit_count()?;
                // The file-level request, mapped as the reader maps it
                // (`ScanStream`): by the table's names, a field-id mapping
                // could prune by another column of the file.
                let file_schema = if self
                    .format
                    .capabilities(&self.format_options)
                    .self_describing
                {
                    meta.schema()
                } else {
                    Arc::clone(&req.table_schema)
                };
                let file_req = SchemaMapper::for_read(
                    self.format.as_ref(),
                    &req,
                    Arc::clone(&file_schema),
                    file_schema,
                    "",
                    &self.format_options,
                )
                .ok()?
                .file_request(&req);
                let plan = self
                    .format
                    .plan_units(meta.as_ref(), &s.range, &file_req)
                    .ok()?;
                let units: Vec<KeptUnit> = plan
                    .units
                    .iter()
                    .map(|u| {
                        kept_bytes = kept_bytes.saturating_add(u.bytes.end - u.bytes.start);
                        kept_rows = kept_rows.saturating_add(u.rows);
                        KeptUnit {
                            start: u.bytes.start,
                            rows: u.rows,
                        }
                    })
                    .collect();
                if !small && kept_bytes.saturating_mul(2) > bytes {
                    return None;
                }
                splits.push(units);
            }
            kept.push(splits);
        }
        let morsels = (drivers.max(1) as u64).saturating_mul(MORSELS_PER_DRIVER);
        let target = kept_rows.div_ceil(morsels);
        Some(krishiv_io::split::pruned_morsels(
            &self.partitions,
            &kept,
            target,
        ))
    }

    /// The ranges of `column` in every row group a reader of this scan may
    /// read (design `P3-sortagg-morsel-runs.md` §2), from the cached footers
    /// only: this runs where no I/O is possible, so any miss proves nothing.
    /// No predicate prunes here: the readers prune on their own, and a row
    /// group left out here but read there would break the proof. A file a
    /// partition filter drops is read by nobody and adds nothing: a file a
    /// runtime filter drops now stays dropped for the rest of the query
    /// (filters only tighten).
    fn key_bounds(
        &self,
        partition_filters: &[(usize, ScanFilter)],
        column: &ColumnPath,
    ) -> std::result::Result<krishiv_io::key_bounds::KeyRanges, super::BoundsRefusal> {
        use super::BoundsRefusal;
        if !matches!(
            self.request.mapping,
            krishiv_io::FieldMapping::ByName { .. }
        ) {
            return Err(BoundsRefusal::MappedColumns);
        }
        // The data schema: a partition column, whose values come from the
        // path, is not in it.
        let table = &self.request.table_schema;
        let Ok(field) = table.field_with_name(column.root()) else {
            return Err(BoundsRefusal::TypeDiffers);
        };
        let caps = self.format.capabilities(&self.format_options);
        let files: std::collections::BTreeSet<usize> = self
            .partitions
            .iter()
            .flat_map(|p| &p.splits)
            .map(|s| s.file)
            .collect();
        let mut metas = Vec::with_capacity(files.len());
        for file in files {
            let file = self
                .files
                .get(file)
                .ok_or(BoundsRefusal::NoUnitStatistics)?;
            if self.drops_file(partition_filters, file) {
                continue;
            }
            if !caps.is_splittable(file.path.as_ref()) {
                return Err(BoundsRefusal::NoUnitStatistics);
            }
            let needs = self.scan_options.needs;
            let meta = self
                .io
                .cached_metadata(self.format.as_ref(), file, needs, &self.format_options)
                .ok_or(BoundsRefusal::FooterNotCached)?;
            let schema = meta.schema();
            // Equal types do not cover unsigned columns: a `UINT_32` column
            // reads as `Int64` and passes; `column_statistics` makes its
            // bounds inexact, which `key_bounds` refuses.
            match schema.field_with_name(column.root()) {
                Ok(f) if f.data_type() == field.data_type() => {}
                // A file without the column has no statistics for it.
                Err(_) => {}
                Ok(_) => return Err(BoundsRefusal::TypeDiffers),
            }
            metas.push(meta);
        }
        let mut stats = Vec::new();
        for meta in &metas {
            let count = meta.unit_count().ok_or(BoundsRefusal::NoUnitStatistics)?;
            for i in 0..usize::try_from(count).unwrap_or(usize::MAX) {
                stats.push(
                    meta.unit_statistics(i)
                        .ok_or(BoundsRefusal::NoUnitStatistics)?,
                );
            }
        }
        krishiv_io::key_bounds::key_bounds(stats, column).map_err(BoundsRefusal::Key)
    }

    /// Starts reading the footer of the file after piece `next` of
    /// `morsel` if it is another file and none is in flight for it.
    fn read_ahead(
        &self,
        local: &mut FileScanLocal,
        partition_filters: &[(usize, ScanFilter)],
        morsel: &[MorselSplit],
        next: usize,
    ) {
        let Some(piece) = morsel.get(next + 1) else {
            return;
        };
        let opening = morsel[next].file;
        let wanted = piece.file;
        if wanted == opening || local.ahead.as_ref().is_some_and(|(f, _)| *f == wanted) {
            return;
        }
        if let Some(file) = self.files.get(wanted) {
            // A file its partition's filter drops is never opened. (An error
            // reading its path is reported by the open.)
            if self.drops_file(partition_filters, file) {
                return;
            }
            let fut = local.io.prefetch_metadata(
                Arc::clone(&self.format),
                file.clone(),
                self.scan_options.needs,
                self.format_options.clone(),
            );
            local.ahead = Some((wanted, fut));
        }
    }

    async fn open(
        &self,
        local: &mut FileScanLocal,
        request: &ScanRequest,
        partition_filters: &[(usize, ScanFilter)],
        piece: MorselSplit,
        ahead: Option<MetadataFuture>,
    ) -> Result<()> {
        let MorselSplit { file, range, split } = piece;
        // Stage 0: a filter that drops every row skips the piece unopened.
        if let Some(f) = request.dynamic.iter().find(|f| f.drops_everything()) {
            f.filter().stats().add_split(range.len());
            return Ok(());
        }
        let f = self.file(file)?.clone();
        let partition_values = self.partition_values(&f)?;
        // Dynamic partition pruning: no row of the file passes.
        if let Some(filter) = dropping_filter(partition_filters, &partition_values) {
            filter.filter().stats().add_split(range.len());
            return Ok(());
        }
        // Static partition pruning: the filters on partition columns rule the file out.
        if statically_dropped(
            &self.static_partition,
            &self.partition_fields,
            &partition_values,
        ) {
            self.metrics
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .units_pruned += 1;
            return Ok(());
        }
        // Held until the open below has it: a footer the cache has no room for is found only while
        // someone holds it, and would be read a second time.
        let _footer = match ahead {
            // The read's own error (if any) is reported by the open below.
            Some(fut) => fut.await.ok(),
            None => None,
        };
        let row_file = self.row_id.then(|| Buffer::from(RowFile::encode(&f)));
        let row_filter_start = local
            .row_filter
            .and_then(|(last, on)| (last == file).then_some(on));
        let selected;
        let req = if self.selection.is_some() || row_filter_start.is_some() {
            let mut r = request.clone();
            if let Some(s) = &self.selection {
                r.selection = s.selection(&f);
            }
            r.row_filter_start = row_filter_start;
            selected = r;
            &selected
        } else {
            request
        };
        let mut stream = ScanStream::open(
            &local.io,
            self.format.as_ref(),
            f,
            range,
            req,
            &self.format_options,
            local.consumer.reservation(),
            self.scan_options,
        )
        .await?
        .with_gate(Arc::clone(&local.gate))
        .with_turn(local.turn.clone());
        if let Some(held) = &self.held {
            stream = stream.serving_from(Arc::clone(held));
        }
        if self
            .opened_files
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(file)
        {
            self.metrics
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .files += 1;
        }
        local.current = Some(Current {
            stream,
            file,
            split,
            partition_values,
            row_file,
        });
        Ok(())
    }

    async fn next_batch(
        &self,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> Result<Option<Batch>> {
        let g = global_ref::<FileScanGlobal>(global, "FileScan")?;
        let local = local_mut::<FileScanLocal>(local, "FileScan")?;
        loop {
            if self
                .request
                .limit
                .is_some_and(|l| g.returned.load(Ordering::Relaxed) >= l)
            {
                return Ok(None);
            }
            if let Some(cur) = local.current.as_mut() {
                let next = cur.stream.next_batch().await?;
                let file = self.file(cur.file)?;
                if let Some(kept) = &local.bad_records {
                    kept.extend(cur.stream.take_bad_records().into_iter().map(|mut r| {
                        r.split = Some(file.display_path());
                        r
                    }))?;
                }
                match next {
                    Some(b) => {
                        let b = self.with_partition_columns(b, &cur.partition_values)?;
                        let b = local.rows.apply(b)?;
                        let b = match &cur.row_file {
                            Some(row_file) => self.append_row_id(&b, row_file)?,
                            None => self.append_metadata(b, file, cur.split)?,
                        };
                        g.returned.fetch_add(b.num_rows() as u64, Ordering::Relaxed);
                        let split = local
                            .morsel
                            .and_then(|(m, _)| g.morsel_partitions.get(m))
                            .map(|p| local.base.saturating_add(*p));
                        return Ok(Some(Batch::new(b).with_split(split)));
                    }
                    None => {
                        if let Some(done) = local.current.take() {
                            self.end_split(&done, local);
                            if let Some(on) = done.stream.row_filter_measured() {
                                local.row_filter = Some((done.file, on));
                            }
                        }
                        continue;
                    }
                }
            }
            if let Some((m, next)) = local.morsel
                && let Some(piece) = g.morsels[m].get(next).copied()
            {
                local.morsel = Some((m, next + 1));
                // Taken first: reading ahead of the next file replaces it.
                let ahead = local.ahead.take_if(|(f, _)| *f == piece.file);
                let ahead = ahead.map(|(_, fut)| fut);
                self.read_ahead(local, &g.partition_filters, &g.morsels[m], next);
                self.open(local, &g.request, &g.partition_filters, piece, ahead)
                    .await?;
                continue;
            }
            let Some((ordinal, m)) = g.cursor.claim_for(local.lane, &mut local.taken) else {
                return Ok(None);
            };
            local.position = Some(ordinal);
            // Before the morsel's stream asks the gate for memory: with the
            // last morsel's turn it would pass parked shares it must not.
            if let Some(c) = &local.claims {
                c.claimed(ordinal);
            }
            if m >= g.morsels.len() {
                return Err(internal(format!("morsel {m} out of {}", g.morsels.len())));
            }
            local.morsel = Some((m, 0));
            local.claimed += 1;
            // Runtime filters are measured afresh about as often as a driver
            // reads a planned split's worth of rows, not at every morsel.
            if local.claimed % MORSELS_PER_DRIVER == 1 {
                local.rows.start_partition();
            }
        }
    }

    /// The runtime filters whose target is a partition column.
    fn partition_filters(&self) -> Vec<(usize, ScanFilter)> {
        self.runtime
            .filters()
            .into_iter()
            .filter_map(|f| {
                let k = self
                    .partition_fields
                    .iter()
                    .position(|p| f.target().0.len() == 1 && p.name() == f.target().root())?;
                let column = (
                    f.target().clone(),
                    self.partition_fields[k].data_type().clone(),
                );
                Some((k, ScanFilter::at(f, Some(column))))
            })
            .collect()
    }

    /// Whether a runtime filter or a filter on a partition column rules out the file: it is never opened.
    fn drops_file(&self, partition_filters: &[(usize, ScanFilter)], file: &FileRef) -> bool {
        (!partition_filters.is_empty() || !self.static_partition.is_empty())
            && self.partition_values(file).is_ok_and(|v| {
                dropping_filter(partition_filters, &v).is_some()
                    || statically_dropped(&self.static_partition, &self.partition_fields, &v)
            })
    }

    /// The values of `file`'s partition columns, one row each.
    fn partition_values(&self, file: &FileRef) -> Result<Vec<ArrayRef>> {
        if self.layout.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(constants) = &self.constants {
            let values = constants.get(&file.store, &file.path).ok_or_else(|| {
                internal(format!(
                    "no constant column values for {}",
                    file.display_path()
                ))
            })?;
            if values.len() != self.partition_fields.len() {
                return Err(internal(format!(
                    "{} constant values for {} columns of {}",
                    values.len(),
                    self.partition_fields.len(),
                    file.display_path()
                )));
            }
            return self
                .partition_fields
                .iter()
                .zip(values)
                .map(|(field, v)| krishiv_io::scalar_column(field, v, 1))
                .collect();
        }
        let texts = krishiv_io::file_values(&file.path, self.partition_fields.len())?;
        self.partition_fields
            .iter()
            .zip(&texts)
            .map(|(field, text)| krishiv_io::constant_column(field, text.as_deref(), 1))
            .collect()
    }

    /// The decoded `batch` as the mapped output: the partition columns
    /// between its data columns, each `values` repeated.
    fn with_partition_columns(
        &self,
        batch: RecordBatch,
        values: &[ArrayRef],
    ) -> Result<RecordBatch> {
        if self.layout.is_empty() {
            return Ok(batch);
        }
        let rows = batch.num_rows();
        let zeros = arrow_array::UInt32Array::from(vec![0_u32; rows]);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.layout.len());
        for slot in &self.layout {
            columns.push(match *slot {
                Slot::Data(i) => Arc::clone(batch.column(i)),
                Slot::Partition(k) => arrow_select::take::take(&values[k], &zeros, None)
                    .map_err(|e| internal(format!("partition column of {rows} rows: {e}")))?,
            });
        }
        RecordBatch::try_new_with_options(
            Arc::clone(&self.mapped),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| internal(format!("invalid partition columns: {e}")))
    }

    /// `batch` (the mapped table-level output) with the row id: its last
    /// column, the decoder's row index, then `row_file` once per row. The
    /// rows share the buffer, so a row costs one view.
    fn append_row_id(&self, batch: &RecordBatch, row_file: &Buffer) -> Result<RecordBatch> {
        let rows = batch.num_rows();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        let position = columns
            .pop()
            .ok_or_else(|| internal("decoder returned no row index".to_owned()))?;
        let view = make_view(row_file.as_slice(), 0, 0);
        let file = BinaryViewArray::try_new(
            ScalarBuffer::from(vec![view; rows]),
            vec![row_file.clone()],
            None,
        )
        .map_err(|e| internal(format!("invalid row file column: {e}")))?;
        columns.push(Arc::new(file));
        columns.push(position);
        RecordBatch::try_new_with_options(
            Arc::clone(&self.output),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| internal(format!("invalid file scan batch: {e}")))
    }

    /// `batch` (the mapped table-level output) with the `_metadata` column.
    fn append_metadata(
        &self,
        batch: RecordBatch,
        file: &FileRef,
        range: ByteRange,
    ) -> Result<RecordBatch> {
        let cols = &self.request.metadata_cols;
        if !any_metadata(cols) {
            return Ok(batch);
        }
        let rows = batch.num_rows();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        let row_index = if cols.row_index { columns.pop() } else { None };
        let Some(DataType::Struct(fields)) =
            self.output.fields().last().map(|f| f.data_type().clone())
        else {
            return Err(internal("file scan output without _metadata".to_owned()));
        };
        let long = |v: u64| -> Result<ArrayRef> {
            let v = i64::try_from(v).map_err(|_| internal(format!("{v} overflows a long")))?;
            Ok(Arc::new(Int64Array::from_value(v, rows)))
        };
        let mut children = Vec::with_capacity(fields.len());
        for f in &fields {
            children.push(match f.name().as_str() {
                "file_path" => constant_string(&spark_file_path(file, &self.roots), rows)?,
                "file_name" => constant_string(&spark_file_name(file), rows)?,
                "file_size" => long(file.size)?,
                "file_block_start" => long(range.start)?,
                "file_block_length" => long(range.len())?,
                "file_modification_time" => {
                    let micros = file.modified_micros.ok_or_else(|| {
                        internal(format!(
                            "{} was listed without a modification time",
                            file.display_path()
                        ))
                    })?;
                    Arc::new(
                        TimestampMicrosecondArray::from_value(micros, rows)
                            .with_data_type(f.data_type().clone()),
                    )
                }
                "row_index" => row_index
                    .clone()
                    .ok_or_else(|| internal("decoder returned no row index".to_owned()))?,
                other => return Err(internal(format!("unknown _metadata field {other}"))),
            });
        }
        let meta = StructArray::try_new_with_length(fields, children, None, rows)
            .map_err(|e| internal(format!("invalid _metadata column: {e}")))?;
        columns.push(Arc::new(meta));
        RecordBatch::try_new_with_options(
            Arc::clone(&self.output),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| internal(format!("invalid file scan batch: {e}")))
    }
}

impl Source for FileScanSource {
    fn name(&self) -> &'static str {
        "FileScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let mut request = self.request.clone();
        // With a filter conjunct that may raise, no runtime filter on rows or
        // row groups: Spark evaluates its runtime filter as the filter's
        // last conjunct, so it skips no row group or row that conjunct still
        // has to see. Its dynamic partition pruning runs before files are
        // listed, so those filters still drop files.
        if request.row_level.runtime_filters() {
            let table = &self.request.table_schema;
            request.dynamic = self.runtime.scan_filters(table);
        }
        let partition_filters = self.admitted_partition_filters()?;
        let morsels = self.morsels(ctx, &request, &partition_filters);
        if let Some(target) = &self.sorted_bounds {
            target
                .cell
                .fill(self.key_bounds(&partition_filters, &target.column));
        }
        let morsel_partitions = if self.partition_order {
            // Partitions without splits give no morsel.
            let indexes: Vec<u32> = self
                .partitions
                .iter()
                .filter(|p| !p.splits.is_empty())
                .map(|p| u32::try_from(p.index).unwrap_or(u32::MAX))
                .collect();
            if indexes.len() != morsels.len() {
                return Err(internal(format!(
                    "a partition-ordered scan cut {} partitions into {} morsels",
                    indexes.len(),
                    morsels.len()
                )));
            }
            indexes
        } else {
            Vec::new()
        };
        Ok(Arc::new(FileScanGlobal {
            request,
            morsel_partitions,
            partition_filters,
            cursor: MorselCursor::new(morsels.len(), ctx.query().config().seed),
            morsels,
            returned: AtomicU64::new(0),
            io: self.io.charging(ctx.query().read_budget()),
        }))
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        global_ref::<FileScanGlobal>(global, "FileScan").map_or(1, |g| g.cursor.len().max(1))
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        global_ref::<FileScanGlobal>(global, "FileScan")
            .ok()
            .filter(|g| g.request.limit.is_none())
            .map(|g| g.cursor.len().max(1))
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<FileScanGlobal>(global, "FileScan")?;
        Ok(Box::new(FileScanLocal {
            io: g.io.clone(),
            rows: self
                .runtime
                .scan_stage(&g.request.dynamic, &self.mapped, ctx.partition()),
            consumer: Arc::clone(ctx.consumer().consumer()),
            gate: Arc::clone(ctx.query().scan_gate()),
            turn: None,
            claims: None,
            morsel: None,
            current: None,
            ahead: None,
            claimed: 0,
            lane: ctx.lane(),
            taken: 0,
            row_filter: None,
            position: None,
            totals: Arc::clone(&self.metrics),
            base: ctx.partition_base(),
            bad_records: if self.format_options.str(krishiv_io::ON_BAD_RECORD)
                == Some("dead_letter")
            {
                Some(super::dead_letters(ctx)?)
            } else {
                ctx.bad_records().cloned()
            },
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(self.next_batch(local, global))
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local
            .downcast_ref::<FileScanLocal>()
            .map_or(0, |l| l.claimed)
    }

    fn reports_positions(&self) -> bool {
        true
    }

    fn set_turn(
        &self,
        local: &mut LocalState,
        turn: Arc<krishiv_io::ScanTurn>,
        claims: crate::operator::ClaimReport,
    ) {
        if let Some(l) = local.downcast_mut::<FileScanLocal>() {
            l.turn = Some(turn);
            l.claims = Some(claims);
        }
    }

    fn parked(&self, local: &LocalState, parked: bool) {
        if let Some(cur) = local
            .downcast_ref::<FileScanLocal>()
            .and_then(|l| l.current.as_ref())
        {
            cur.stream.park(parked);
        }
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        local
            .downcast_ref::<FileScanLocal>()
            .and_then(|l| l.position)
    }

    fn runtime_filters(&self) -> Vec<krishiv_io::FilterId> {
        if !self.request.row_level.runtime_filters() {
            return self
                .partition_filters()
                .iter()
                .map(|(_, f)| f.filter().id())
                .filter(|id| self.runtime.is_spark_dpp(*id))
                .collect();
        }
        self.runtime.filters().iter().map(|f| f.id()).collect()
    }

    fn unmark_spark_dpp(&self, id: krishiv_io::FilterId) {
        self.runtime.unmark_spark_dpp(id);
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        let mut m = self.runtime.extra_metrics();
        m.extend(
            self.metrics
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extra(),
        );
        m
    }
}

mod dpp;

#[cfg(all(test, not(loom)))]
mod tests;

#[cfg(test)]
mod row_level_tests;

#[cfg(all(test, not(loom)))]
#[expect(
    clippy::disallowed_methods,
    reason = "the test thread blocks on its own runtime to write a file; never a compute worker"
)]
mod bounds_tests;
