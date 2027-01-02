// SPDX-License-Identifier: Apache-2.0
//! The [`FileFormat`] trait and its sans-IO [`Decoder`] / [`Encoder`].
//!
//! # Reading one split of one file
//! 1. [`IoContext::read_metadata`](crate::IoContext::read_metadata) returns
//!    the file's [`FileMetadata`] from the cache or through
//!    [`FileFormat::read_metadata`] (one speculative tail read, then exact
//!    reads only if the footer is larger).
//! 2. The framework maps the table-level [`ScanRequest`] to the file's names
//!    and types ([`SchemaMapper`](crate::SchemaMapper)).
//! 3. [`FileFormat::plan_units`] picks the units (row groups, chunks) the
//!    split owns (the **midpoint rule**, [`ByteRange::owns`]) and prunes them
//!    with statistics: pruning stage 1, synchronous, no I/O.
//! 4. [`FileFormat::open`] returns a [`Decoder`], a state machine the
//!    framework drives with [`Decoder::step`]: it asks for byte ranges
//!    ([`Step::NeedData`], in dependency order: predicate columns, then
//!    dictionary pages and page indexes for pruning stages 2–3, then the
//!    surviving projection), is pushed the bytes, and returns batches in the
//!    file-level output schema ([`ScanRequest::output_schema`]).
//!
//! A step does about one batch of work and never blocks or awaits; every
//! await is in the framework, which is drop-safe (cancellation).
//!
//! Libraries that only offer an async "read at" interface fit through
//! [`AsyncDecoder`]: their reads go to a [`PushReadAt`] that turns them into
//! [`Step::NeedData`], so their I/O still goes through the scheduler.

use crate::text::codec::{Codec, CompressionSuffixes};
use std::any::Any;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_types::bad_record::BadRecord;

use crate::error::{FormatError, FormatResult, internal};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionSchema};
use crate::request::{ColumnPath, ScanRequest};
use crate::stats::{ColumnStatistics, FileStatistics};

/// The Spark version whose file conventions the writers follow: Spark's
/// readers take the values of a file marked with it (or any version from
/// 3.0) as proleptic Gregorian.
pub const SPARK_FILE_VERSION: &str = "4.2.0";

/// One file format (Parquet, CSV, Vortex, ...), implemented once.
///
/// Every method that can fail returns a [`FormatError`]; the framework adds
/// the file's redacted path. A format reads bytes only through the
/// [`IoContext`] (never `object_store`), so caching, budgets, counters,
/// retries and version checks apply to every byte.
pub trait FileFormat: Send + Sync + 'static {
    /// The registry key and Spark `format(...)` name, e.g. `parquet`.
    fn name(&self) -> &'static str;

    /// The options this format understands.
    fn options(&self) -> &'static OptionSchema;

    /// What this format can do with these options.
    fn capabilities(&self, o: &FormatOptions) -> Capabilities;

    /// The column that receives malformed records under `o` (JSON and CSV:
    /// `columnNameOfCorruptRecord`), if the format has one. A scan whose read
    /// schema is only this column is refused (Spark's
    /// `QUERY_ONLY_CORRUPT_RECORD_COLUMN`).
    fn corrupt_record_column(&self, _o: &FormatOptions) -> Option<String> {
        None
    }

    /// The suffix of files it writes, after Spark's `-c000`: e.g.
    /// `.snappy.parquet`, `.csv.gz`.
    fn file_suffix(&self, o: &FormatOptions) -> String;

    /// The file-native schema of `files` (one file unless the format samples
    /// several, as CSV/JSON inference does). Merging schemas across files
    /// (`mergeSchema`) is the framework's. The default reads the first
    /// file's metadata through the cache.
    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(async move {
            let Some(first) = files.first() else {
                return Err(FormatError::Other(internal(
                    "schema inference without files",
                )));
            };
            let m = io
                .read_metadata(self, first, MetadataNeeds::default(), o)
                .await?;
            Ok(m.schema())
        })
    }

    /// Reads the file's metadata (footer, plus the page index or bloom
    /// filters when `needs` asks). Called through
    /// [`IoContext::read_metadata`](crate::IoContext::read_metadata), which
    /// caches the result. Use [`IoContext::get_tail`] for the footer.
    /// Resolve decryption keys here with
    /// [`FormatOptions::resolve_secret`], and drop them before returning.
    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>>;

    /// The units of `split` to read, pruned with statistics (stage 1):
    /// synchronous, no I/O. `req` is file-level. A unit belongs to the split
    /// holding its byte midpoint, so any split boundaries read each unit
    /// exactly once.
    ///
    /// # Errors
    /// [`FormatError`] if `m` is not this format's metadata.
    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        req: &ScanRequest,
    ) -> FormatResult<UnitPlan>;

    /// A decoder for `units` (from [`Self::plan_units`]). `req` is
    /// file-level. Async only so that column decryption keys can be
    /// resolved here (and dropped with the decoder); data bytes are fetched
    /// by the decoder's [`Step::NeedData`], never here.
    fn open<'a>(
        &'a self,
        io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>>;

    /// Refuses a read the format cannot do as `req` (table-level: the
    /// table's names and types) asks, before anything is decoded: Parquet
    /// refuses a non-variant read of a group annotated `VARIANT`, as Spark
    /// 4.1 and later do. The default accepts every read.
    ///
    /// # Errors
    /// The refusal ([`FormatError::Failed`] for Spark's
    /// `FAILED_READ_FILE.NO_HINT`).
    fn check_read(
        &self,
        m: &dyn FileMetadata,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<()> {
        let _ = (m, req, o);
        Ok(())
    }

    /// An encoder for one file of `schema`. Formats that cannot write return
    /// `KRISHIV_UNSUPPORTED_FEATURE`. Async only for key resolution, as
    /// [`Self::open`].
    fn writer<'a>(
        &'a self,
        io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>>;

    /// Checks, when a write is planned, that files of `schema` can be
    /// written with `o` (a known codec, a supported timestamp type), so a
    /// bad setting fails before any task runs. [`Self::writer`] may still
    /// fail later on the data itself. Default: no checks.
    ///
    /// # Errors
    /// The error the write would fail with.
    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        let _ = (schema, o);
        Ok(())
    }
}

/// What [`FileFormat::read_metadata`] must load beyond the footer. A cached
/// entry serves a request it [covers](Self::covers); otherwise the metadata
/// is read again with both sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub struct MetadataNeeds {
    /// The page index (column and offset indexes), for page pruning.
    pub page_index: bool,
    /// Bloom filters.
    pub bloom: bool,
}

impl MetadataNeeds {
    /// What to load besides the footer.
    #[must_use]
    pub fn new(page_index: bool, bloom: bool) -> Self {
        Self { page_index, bloom }
    }

    /// Whether metadata loaded with `self` serves a request for `other`.
    #[must_use]
    pub fn covers(&self, other: &Self) -> bool {
        (self.page_index || !other.page_index) && (self.bloom || !other.bloom)
    }

    /// Both sets.
    #[must_use]
    pub fn union(self, other: Self) -> Self {
        Self {
            page_index: self.page_index || other.page_index,
            bloom: self.bloom || other.bloom,
        }
    }
}

/// What the values of one column of text, bytes or lists take decoded in a unit,
/// each row with its own copy of a text that the file stores once for many.
///
/// The schema a file is read with decides whether a value is a number or bytes,
/// and how wide the number is. So the values and their bytes are apart: as a
/// number a value takes at most what `values` has for it, as bytes that and its
/// part of `text`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBytes {
    /// The names on the column's path in the file.
    pub path: std::sync::Arc<[String]>,
    /// The most without the text: 16 bytes a value, the ends of the lists and
    /// which values are null.
    pub values: u64,
    /// The most the text or bytes take besides, which for one of up to 12 bytes
    /// is nothing. How many are so short the metadata may not say.
    pub text: u64,
    /// The least of both. Where the metadata has no exact length of the text,
    /// no text counts here, nor for decimals of any length, which are read in
    /// fewer bytes than they may be stored in.
    pub least: u64,
    /// What `least` lacks of an exactly known text because it may be that short,
    /// for a column with one value a row. It is at most 12 bytes a row.
    pub inline: u64,
}

/// What the metadata says about some columns of one unit
/// ([`FileMetadata::unit_weights`]).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UnitWeight {
    /// Their values decoded, each row with its own copy of a text that the
    /// file stores once for many. `None` when the metadata does not say.
    pub decoded: Option<u64>,
    /// Those of the columns whose rows are not all of one size. Without a
    /// column whose size the metadata does not say, as `decoded` is then `None`.
    pub columns: Vec<ColumnBytes>,
    /// The most a decoder of the unit alone keeps to skip pages: the
    /// metadata it reads with and where each page is. 0 when it cannot skip
    /// any.
    pub page_skipping: u64,
    /// All that a decoder with a filter may read before the columns, to skip
    /// pages or the unit.
    pub probes: Vec<std::ops::Range<u64>>,
    /// Those of `probes` that are the start of a column. The decoder may keep
    /// one and ask for the rest of the column only.
    pub dictionaries: Vec<std::ops::Range<u64>>,
}

/// A file's decoded metadata, cached by the framework. Formats downcast
/// their own type from `Arc<dyn FileMetadata>` (trait upcasting to
/// `Arc<dyn Any + Send + Sync>`).
pub trait FileMetadata: Any + Send + Sync + fmt::Debug {
    /// The file-native schema.
    fn schema(&self) -> SchemaRef;
    /// [`Self::schema`] with what the format knows about how each column is
    /// stored, for resolving a table's types against the file's.
    fn mapping_schema(&self) -> SchemaRef {
        self.schema()
    }
    /// Whole-file statistics.
    fn statistics(&self) -> FileStatistics;
    /// Heap bytes held, for the cache's byte bound.
    fn heap_size(&self) -> usize;
    /// What was loaded besides the footer.
    fn needs(&self) -> MetadataNeeds {
        MetadataNeeds::default()
    }
    /// How many units (row groups) the file has, when the footer says.
    fn unit_count(&self) -> Option<u64> {
        None
    }
    /// The statistics of unit `index` (a row group), when the format keeps
    /// them per unit; exact values only, as pruning reads them.
    fn unit_statistics(&self, index: usize) -> Option<&FileStatistics> {
        let _ = index;
        None
    }
    /// The weight of each unit for the columns `columns` of the file, in
    /// unit order, when the file is read with the options `o`; empty when the
    /// format does not record it.
    fn unit_weights(&self, columns: &[ColumnPath], o: &FormatOptions) -> Vec<UnitWeight> {
        let _ = (columns, o);
        Vec::new()
    }
    /// The whole file, when reading the metadata already fetched all of it
    /// (a file no larger than the footer's tail read): a scan takes its
    /// ranges from these bytes instead of the store. Counted in
    /// [`Self::heap_size`].
    fn whole_file(&self) -> Option<&bytes::Bytes> {
        None
    }

    /// The compressed bytes each column takes in the file, as the footer
    /// records them, by the file's own path of the column. Empty when the
    /// format does not record them. For a table format that lists a file in
    /// its metadata; a scan does not need them.
    fn column_sizes(&self) -> Vec<(ColumnPath, u64)> {
        Vec::new()
    }

    /// The column statistics the footer holds, also where
    /// [`Self::statistics`] leaves them out of a scan's planning (ORC). For a
    /// table format that lists a file in its metadata.
    fn footer_columns(&self) -> Vec<ColumnStatistics> {
        self.statistics().columns
    }
}

/// Whether files of a format can be read in byte ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Splittable {
    /// Never (`multiLine` JSON/CSV, whole-file formats).
    No,
    /// Always (Parquet: units are found from the footer).
    Yes,
    /// By the file's compression codec, as Hadoop decides: an uncompressed or
    /// bzip2 file yes, any other codec no.
    ByCodec,
}

/// What a format can do (for the planner and the framework).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent capability flags the planner checks one by one"
)]
#[non_exhaustive]
pub struct Capabilities {
    /// Whether files can be read in byte-range splits.
    pub splittable: Splittable,
    /// Whether files carry their own schema (Parquet, Avro, Vortex). When
    /// not (CSV, JSON, text), [`FileMetadata::schema`] is not used: the
    /// framework treats the table's data schema as the file's, and the
    /// decoder parses into the file-level request's types.
    pub self_describing: bool,
    /// Whether metadata carries statistics (pruning, the optimizer).
    pub statistics: bool,
    /// Whether the decoder produces `_metadata.row_index`.
    pub row_index: bool,
    /// Whether the decoder honours [`ScanRequest::selection`]. The planner
    /// pushes a selection only into formats that do.
    pub selection: bool,
    /// Whether page-level pruning (stage 3) is implemented.
    pub page_pruning: bool,
    /// Whether page checksums are verified (`pageChecksumVerification`).
    pub page_checksums: bool,
    /// Whether [`FileFormat::writer`] is implemented.
    pub write: bool,
    /// Whether the decoder honours [`ScanRequest::variant_requests`]
    /// (design 0.4-VS1 §3). The planner pushes variant extractions only
    /// into formats that do.
    pub variant_requests: bool,
    /// Whether [`FileFormat::infer_schema`] answers without reading a file, so
    /// a read that lists no files still has a schema (`binaryFile`).
    pub fixed_schema: bool,
    /// Whether a row can be read by its position, and how much is read for
    /// it. The row index is then positional: its value doesn't depend on
    /// how much of the file was read before, so a split may be cut finer.
    pub random_access: Option<Granularity>,
    /// Whether an `INT` column reads as `DATE` and the other way round (days
    /// since 1970), and a timestamp as `BIGINT` (its microseconds). Vortex
    /// reads them so in Spark, Parquet does not.
    pub dates_as_numbers: bool,
    /// Which file suffixes name a codec, for [`Splittable::ByCodec`].
    pub(crate) suffixes: CompressionSuffixes,
}

/// What a read of one row by position costs at least.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Granularity {
    /// The projected columns of the row's whole unit (a Parquet row group).
    Unit,
    /// The page holding the row.
    Page,
    /// The row alone.
    Row,
}

impl Capabilities {
    /// Capabilities with `splittable` and nothing else; set the other
    /// fields on the result.
    #[must_use]
    pub fn new(splittable: Splittable) -> Self {
        Self {
            splittable,
            self_describing: false,
            statistics: false,
            row_index: false,
            selection: false,
            page_pruning: false,
            page_checksums: false,
            write: false,
            variant_requests: false,
            fixed_schema: false,
            random_access: None,
            dates_as_numbers: false,
            suffixes: CompressionSuffixes::default(),
        }
    }

    /// Whether the file at `path` can be split.
    #[must_use]
    pub fn is_splittable(&self, path: &str) -> bool {
        match self.splittable {
            Splittable::No => false,
            Splittable::Yes => true,
            // Only bzip2's blocks can be found from the middle of a file.
            Splittable::ByCodec => {
                Codec::of_path(path, self.suffixes).is_none_or(|c| c == Codec::Bzip2)
            }
        }
    }
}

/// One unit of a file a decoder reads (a row group, a stripe, a chunk).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanUnit {
    /// The format's index of the unit.
    pub index: usize,
    /// Position of the unit's first row in the file (for `row_index` and
    /// [`RowSelection`](crate::RowSelection)).
    pub first_row: u64,
    /// Rows in the unit.
    pub rows: u64,
    /// The unit's bytes in the file (its midpoint decides its split).
    pub bytes: Range<u64>,
}

/// The units a decoder reads, after stage-1 pruning.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UnitPlan {
    /// Units to read, in file order.
    pub units: Vec<ScanUnit>,
    /// Units the split owns (before pruning).
    pub owned: usize,
    /// Owned units skipped by statistics.
    pub pruned_by_statistics: usize,
}

/// What a decoder needs or produced.
#[derive(Debug)]
#[non_exhaustive]
pub enum Step {
    /// Push these byte ranges (absolute file offsets), then step again. A
    /// step without the push returns the same ranges. An empty list asks the
    /// driver to reserve what [`Decoder::buffered_bytes`] now reports (bytes
    /// the decoder is about to build), then call `push(Vec::new())` and step
    /// again: the decoder keeps asking until that push.
    NeedData(Vec<Range<u64>>),
    /// One batch in the file-level output schema.
    Batch(RecordBatch),
    /// No more batches.
    Done,
}

/// Counters of one decoder (`EXPLAIN ANALYZE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct ScanUnitMetrics {
    /// Units the decoder was opened with.
    pub units: u64,
    /// Units skipped by dynamic filters or dictionaries (stage 2).
    pub units_pruned: u64,
    /// Pages skipped by the page index (stage 3).
    pub pages_pruned: u64,
    /// Row groups whose page index failed a check and was not used.
    pub page_index_rejected: u64,
    /// Units a stored Bloom filter ruled out (also in `units_pruned`).
    pub units_pruned_bloom: u64,
    /// Units whose Bloom filter failed a check and was not used.
    pub bloom_rejected: u64,
    /// Units a dictionary page ruled out (also in `units_pruned`).
    pub units_pruned_dictionary: u64,
    /// Units whose dictionary page failed a check and was not used.
    pub dictionary_rejected: u64,
    /// Units whose rows a runtime filter selected by dictionary code.
    pub units_code_filtered: u64,
    /// Rows those selections dropped (units dropped whole included).
    pub code_rows_dropped: u64,
    /// Bytes of page-index reads (not part of `bytes_pushed`).
    pub index_bytes: u64,
    /// Rows decoded.
    pub rows: u64,
    /// Bytes pushed into the decoder.
    pub bytes_pushed: u64,
    /// Units decoded with the row filter (predicate columns first, the
    /// other columns only for the rows it keeps).
    pub units_filtered: u64,
    /// Units decoded without it.
    pub units_unfiltered: u64,
    /// Rows the row filter evaluated while decoding.
    pub row_filter_rows: u64,
    /// Rows it kept (the decoder may still pass a dense batch whole).
    pub row_filter_kept: u64,
    /// Records the decoder dropped because it could not decode them
    /// (`mode` DROPMALFORMED, `onBadRecord` `skip`).
    pub bad_records: u64,
}

/// A sans-IO decoding state machine (see the module docs).
pub trait Decoder: Send {
    /// Does about one batch of work. Never blocks, never awaits.
    ///
    /// # Errors
    /// [`FormatError::Corrupt`] for undecodable data.
    fn step(&mut self) -> FormatResult<Step>;

    /// Hands over bytes for ranges asked by [`Step::NeedData`] (or listed by
    /// [`Self::upcoming`]); each pair is a range and its bytes.
    ///
    /// # Errors
    /// [`FormatError`] if the bytes cannot be used.
    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()>;

    /// Ranges the decoder will ask for next, up to `max_bytes`, for
    /// prefetching; never needed for progress. Default: none.
    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        let _ = max_bytes;
        Vec::new()
    }

    /// Bytes pushed and not yet released (the framework reserves them),
    /// including bytes announced before an empty [`Step::NeedData`].
    fn buffered_bytes(&self) -> usize;

    /// What the unit being decoded holds beyond
    /// [`buffered_bytes`](Self::buffered_bytes): the bytes handed from the
    /// buffer to the unit's reader, decompressed pages and the batch being
    /// built (the last two estimated); 0 between units. The framework
    /// reserves it, revocably, through the query's [`ScanGate`](crate::ScanGate).
    fn working_bytes(&self) -> usize {
        0
    }

    /// The decoding part of [`working_bytes`](Self::working_bytes) (pages
    /// and batch, without the unit's data) of the unit whose data the
    /// decoder asked for last ([`Step::NeedData`]), so the framework can
    /// reserve it before the unit is fetched; 0 if unknown.
    fn next_decode_bytes(&self) -> usize {
        0
    }

    /// What the decoder makes of the data it asked for last before it decodes
    /// it, on top of that data and of
    /// [`next_decode_bytes`](Self::next_decode_bytes): chunks it rewrites for
    /// another codec. It is part of [`buffered_bytes`](Self::buffered_bytes)
    /// once the data is there. Default: nothing.
    fn rewrite_bytes(&self) -> usize {
        0
    }

    /// Whether the bytes the decoder asks for become the buffers of the
    /// batch it returns, at a size no unit estimate bounds (a whole file).
    /// The framework then reserves them before the fetch, fails when they do
    /// not fit instead of over-committing, and keeps them reserved until it
    /// is asked for the next batch. Default: no.
    fn holds_batches(&self) -> bool {
        false
    }

    /// Asked of a decoder that [holds batches](Self::holds_batches) when what it announces it will build
    /// does not fit beside other streams' shares: drop the fetched bytes and ask for them again, so that
    /// they and what is built on them are reserved in one request, made while this stream holds nothing.
    /// Waiting with the bytes in hand, streams could fill the memory with files none of which can be
    /// decoded. Returns whether it did; default: no.
    fn give_back(&mut self) -> bool {
        false
    }

    /// Counters so far.
    fn metrics(&self) -> ScanUnitMetrics;

    /// Whether the last unit's measurements ask for row-level filtering on
    /// the next one, for a later piece of the file to start from
    /// ([`ScanRequest::row_filter_start`]); `None` if nothing was measured
    /// or the format decides nothing.
    fn row_filter_measured(&self) -> Option<bool> {
        None
    }

    /// The records dropped since the last call under
    /// `onBadRecord=dead_letter`, without the name of their file.
    fn take_bad_records(&self) -> Vec<BadRecord> {
        Vec::new()
    }
}

/// What an encoder produced for one file.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WrittenFile {
    /// The last bytes of the file (footer).
    pub tail: Bytes,
    /// The statistics a reader of the file reports.
    pub statistics: FileStatistics,
}

impl WrittenFile {
    /// The file's last bytes and its statistics.
    #[must_use]
    pub fn new(tail: Bytes, statistics: FileStatistics) -> Self {
        Self { tail, statistics }
    }
}

/// A sans-IO encoder for one file: batches in, bytes out. The framework
/// uploads the bytes (multipart) and reserves [`Self::buffered_bytes`].
pub trait Encoder: Send {
    /// Encodes one batch. Never blocks.
    ///
    /// # Errors
    /// [`FormatError`] if the batch cannot be encoded.
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()>;

    /// Encodes buffered rows now (ends the current row group or chunk early)
    /// so that their memory can be released; called under memory pressure.
    /// Default: nothing buffered beyond [`Self::take_bytes`].
    ///
    /// # Errors
    /// [`FormatError`] if encoding fails.
    fn flush(&mut self) -> FormatResult<()> {
        Ok(())
    }

    /// Whether rows are held back to infer the file's layout from them, so
    /// that a [`flush`](Self::flush) now would infer it from fewer rows.
    fn sampling(&self) -> bool {
        false
    }

    /// Encoded bytes ready to upload, in file order.
    fn take_bytes(&mut self) -> Option<Bytes>;

    /// Ends the file: the remaining bytes and its statistics.
    ///
    /// # Errors
    /// [`FormatError`] if encoding fails.
    fn finish(self: Box<Self>) -> FormatResult<WrittenFile>;

    /// Bytes held in memory (rows not yet encoded plus encoded bytes not yet
    /// taken).
    fn buffered_bytes(&self) -> usize;

    /// Bytes of the file produced so far (taken or not), for rollover at a
    /// target file size.
    fn written_bytes(&self) -> u64;
}

/// Random-access reads for libraries with an async interface. The only
/// implementations are over the scheduler: [`IoContext::reader`] (for
/// metadata, which may await) and [`PushReadAt`] (inside a decoder).
pub trait ReadAt: Send + Sync {
    /// The file size.
    fn size(&self) -> u64;
    /// The bytes of `range`.
    fn read_at(&self, range: Range<u64>) -> BoxFuture<'_, FormatResult<Bytes>>;
}

#[derive(Debug, Default)]
struct PushState {
    /// Ranges asked for and not yet pushed, in request order.
    wanted: Vec<Range<u64>>,
    /// Pushed bytes not yet read in full.
    data: Vec<Pushed>,
}

/// One pushed range and the parts of it no read has taken yet: it is
/// released once every byte was read (by one read or several).
#[derive(Debug)]
struct Pushed {
    range: Range<u64>,
    bytes: Bytes,
    unread: Vec<Range<u64>>,
}

impl Pushed {
    fn new(range: Range<u64>, bytes: Bytes) -> Self {
        let unread = vec![range.clone()];
        Self {
            range,
            bytes,
            unread,
        }
    }

    /// Marks `read` as read.
    fn consume(&mut self, read: &Range<u64>) {
        self.unread = std::mem::take(&mut self.unread)
            .into_iter()
            .flat_map(|u| {
                let left = u.start..read.start.min(u.end);
                let right = read.end.max(u.start)..u.end;
                [left, right]
            })
            .filter(|r| r.start < r.end)
            .collect();
    }
}

/// A [`ReadAt`] fed by pushes: a read of bytes not pushed yet stays pending
/// and is reported by [`AsyncDecoder::step`] as [`Step::NeedData`].
#[derive(Debug)]
pub struct PushReadAt {
    size: u64,
    state: Mutex<PushState>,
}

impl PushReadAt {
    /// A reader of a file of `size` bytes.
    #[must_use]
    pub fn new(size: u64) -> Arc<Self> {
        Arc::new(Self {
            size,
            state: Mutex::new(PushState::default()),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, PushState> {
        // Poisoning needs a panic while holding the lock; the critical
        // sections below cannot panic, so recover the data.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn poll_read(&self, range: &Range<u64>) -> Poll<FormatResult<Bytes>> {
        if range.end > self.size || range.start > range.end {
            return Poll::Ready(Err(FormatError::Corrupt(format!(
                "read of {range:?} beyond the end of a {}-byte file",
                self.size
            ))));
        }
        let mut st = self.state();
        let hit = st
            .data
            .iter()
            .position(|p| p.range.start <= range.start && range.end <= p.range.end);
        if let Some(i) = hit {
            let p = &mut st.data[i];
            let slice = usize::try_from(range.start - p.range.start)
                .ok()
                .zip(usize::try_from(range.end - p.range.start).ok())
                .map(|(a, b)| p.bytes.slice(a..b));
            p.consume(range);
            if p.unread.is_empty() {
                st.data.swap_remove(i);
            }
            return Poll::Ready(
                slice.ok_or_else(|| FormatError::Corrupt("range overflows memory".to_owned())),
            );
        }
        if !st.wanted.contains(range) {
            st.wanted.push(range.clone());
        }
        Poll::Pending
    }
}

impl ReadAt for PushReadAt {
    fn size(&self) -> u64 {
        self.size
    }

    fn read_at(&self, range: Range<u64>) -> BoxFuture<'_, FormatResult<Bytes>> {
        Box::pin(std::future::poll_fn(move |_| self.poll_read(&range)))
    }
}

/// A [`Decoder`] over an async batch stream whose only awaits are reads of a
/// [`PushReadAt`] (a library with an async "read at" interface). Each step
/// polls the stream once; reads it is blocked on become
/// [`Step::NeedData`]. The stream must not await anything else (timers,
/// spawned tasks): a stream pending without a read is an error.
pub struct AsyncDecoder {
    stream: BoxStream<'static, FormatResult<RecordBatch>>,
    reader: Arc<PushReadAt>,
    done: bool,
    metrics: ScanUnitMetrics,
}

impl fmt::Debug for AsyncDecoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncDecoder")
            .field("reader", &self.reader)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl AsyncDecoder {
    /// Drives `stream`, whose reads go to `reader`.
    #[must_use]
    pub fn new(
        stream: BoxStream<'static, FormatResult<RecordBatch>>,
        reader: Arc<PushReadAt>,
    ) -> Self {
        Self {
            stream,
            reader,
            done: false,
            metrics: ScanUnitMetrics::default(),
        }
    }
}

impl Decoder for AsyncDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if self.done {
            return Ok(Step::Done);
        }
        {
            let st = self.reader.state();
            if !st.wanted.is_empty() {
                return Ok(Step::NeedData(st.wanted.clone()));
            }
        }
        let mut cx = Context::from_waker(Waker::noop());
        match self.stream.poll_next_unpin(&mut cx) {
            Poll::Ready(Some(Ok(batch))) => {
                self.metrics.rows += batch.num_rows() as u64;
                Ok(Step::Batch(batch))
            }
            Poll::Ready(Some(Err(e))) => Err(e),
            Poll::Ready(None) => {
                self.done = true;
                Ok(Step::Done)
            }
            Poll::Pending => {
                let wanted = self.reader.state().wanted.clone();
                if wanted.is_empty() {
                    Err(FormatError::Other(internal(
                        "an async decoder awaited something other than a read",
                    )))
                } else {
                    Ok(Step::NeedData(wanted))
                }
            }
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        // Reads slice pushed bytes by range: a push must hold exactly its
        // range's bytes, or a later read would slice out of bounds.
        if let Some((r, b)) = data
            .iter()
            .find(|(r, b)| r.start > r.end || b.len() as u64 != r.end - r.start)
        {
            return Err(FormatError::Other(internal(format!(
                "pushed {} bytes for the range {r:?}",
                b.len()
            ))));
        }
        let mut st = self.reader.state();
        for (r, b) in data {
            self.metrics.bytes_pushed += b.len() as u64;
            st.wanted
                .retain(|w| !(r.start <= w.start && w.end <= r.end));
            st.data.push(Pushed::new(r, b));
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.reader.state().data.iter().map(|p| p.bytes.len()).sum()
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
