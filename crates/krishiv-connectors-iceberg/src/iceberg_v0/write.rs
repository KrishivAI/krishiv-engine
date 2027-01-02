// SPDX-License-Identifier: Apache-2.0
//! One write task's data files for an append (P3-T027, PR-36a; design note
//! §6.1, distribution `none`): rows of the table's Arrow schema
//! (`arrow_schema`) in, Parquet files with the table's field ids out, each
//! described by a [`WrittenDataFile`] for its manifest entry.
//!
//! Java references are apache-iceberg 1.12.0 classes and methods (no line
//! numbers verified).
//!
//! - **Partitioning.** Each row's partition key is computed from the default
//!   spec's fields ([`partition_value`] over the source column; a null source
//!   or `void` gives a null value, a transform Krishiv cannot compute fails the
//!   write). Rows are grouped by key (floats as Java's `Float.equals`:
//!   NaN payloads one key, -0.0 and 0.0 two) and taken per key. A spec whose
//!   fields are all `void` (an unpartitioned one included) does no per-row
//!   work. The per-row cost is one `ScalarValue` per partition field and row
//!   (a string source is copied), the key bytes in one reused buffer.
//! - **Fanout** (Java's `FanoutWriter` shape): one open file per key, at most
//!   `max_open_files` open, the oldest-opened closed first; a key seen again
//!   after its file closed gets a new file. The cap is Krishiv's own (design
//!   note §6.1); Java's `FanoutWriter` has none. With more keys per batch
//!   than the cap (say 150 bucket keys and the cap 100), every batch closes
//!   and reopens each key, a new small file per key per batch: such writes
//!   want `hash` distribution (a later step).
//! - **Rollover** as Java's `RollingFileWriter.shouldRollToNewFile`:
//!   `currentFileRows % ROWS_DIVISOR == 0 && currentWriter.length() >=
//!   targetFileSizeInBytes`, `ROWS_DIVISOR` = 1000, the target
//!   `write.target-file-size-bytes` (`TableProperties.
//!   WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT`, 512 MiB). Java deletes an empty
//!   file on close; this writer opens a file only for rows, so none is empty.
//! - **Parquet settings** from the table properties, as Java's
//!   `Parquet.WriteBuilder` reads them (`TableProperties`):
//!   `write.parquet.compression-codec` is the codec, `gzip` when the table
//!   does not set it (`PARQUET_COMPRESSION_DEFAULT`; Java writes `zstd`,
//!   `PARQUET_COMPRESSION_DEFAULT_SINCE_1_4_0`, only into the properties of
//!   the tables it creates; iceberg-rust 0.11's fallback `zstd` differs).
//!   Names as `Parquet.toCodec` (`CompressionCodecName.valueOf` of the upper
//!   case; otherwise "Unsupported compression codec: " + codec); `lzo`, which
//!   Java accepts, is refused (a divergence: Krishiv cannot write it).
//!   `write.parquet.row-group-size-bytes` (`PARQUET_ROW_GROUP_SIZE_BYTES_DEFAULT`,
//!   128 MiB) is the row-group size (`parquet.block.size`),
//!   `write.parquet.page-size-bytes` (`PARQUET_PAGE_SIZE_BYTES_DEFAULT`,
//!   1 MiB) the page size; timestamps are INT64 microseconds, never rebased.
//!   `write.parquet.compression-level` (`PARQUET_COMPRESSION_LEVEL_DEFAULT`
//!   null, the codec's own) is not applied: the Parquet writer has no level
//!   option (zstd writes level 3, parquet-mr's default). Neither are
//!   `write.parquet.dict-size-bytes`, `page-row-limit` nor the bloom-filter
//!   properties.
//! - **Format:** `write.format.default` ([`WriteFormat`]): Parquet; Avro
//!   with the codecs and header schema of Java's `Avro.WriteBuilder`, whose
//!   files record their row count alone; or ORC with the codecs and column
//!   attributes of Java's `ORC.WriteBuilder`.
//! - **Names and locations:** [`file_name`], Java's `OutputFileFactory`
//!   (`"%05d-%d-%s-%05d%s"` over partition id, task attempt id, operation id
//!   and `fileCount.incrementAndGet()` from 0, so the first file is 1), placed
//!   by [`DataLocations::location`] for the file's partition tuple. The
//!   partition and the attempt must name one writer of the write ([`TaskIds`]).
//! - **Abort:** [`DataFileWriter::finish`] failing, [`DataFileWriter::abort`]
//!   and a drop before `finish` abort the open uploads (nothing becomes
//!   visible) and delete the files already finished (a drop deletes in a
//!   task spawned on the I/O runtime, else the current runtime). An abort
//!   dropped midway leaves what it did not delete to the drop. A close
//!   cancelled after the store completed the upload leaves an unreferenced
//!   file (in no manifest); an open upload dropped outside a runtime is not
//!   aborted (`Upload`'s drop).
//!
//! - **Sketches** (PR-54b): with [`DataFileWriter::with_sketches`], every
//!   batch also updates the task's Theta sketch of each sketched column
//!   (`statistics_file.rs`), before it is split by partition; a column
//!   that cannot be sketched drops the task's sketches (and so the write's
//!   statistics), never the write. [`DataFileWriter::take_sketches`] hands
//!   them out before [`DataFileWriter::finish`].
//!
//! `uuid` and `fixed` columns, strings and binaries in Spark's schema, are
//! written as Java writes them, `FIXED_LEN_BYTE_ARRAY` ([`file_schema`]); a
//! value that is not one fails the write (`uuid.rs`). Files carry no `split_offsets` (the writer's statistics have no
//! row-group offsets) and no `iceberg.schema` footer key.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::BinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, LargeListArray, ListArray, MapArray, OffsetSizeTrait,
    RecordBatch, StructArray, UInt32Array,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, TimeUnit};
use arrow_select::nullif::nullif;
use arrow_select::take::take;
use iceberg::spec::{PartitionSpecRef, SchemaRef, Struct, TableMetadata};
use krishiv_common::config::Config;
use krishiv_common::error::{
    ErrorClass, InternalError, KrishivError, KrishivUnsupportedFeature, TaskWriteFailed,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::{LocatedPath, PathLocator};
use krishiv_exec::planner::WriteClustering;
use krishiv_io::io::upload::Upload;
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{Encoder, FileFormat, FormatOptions, IoContext, PinnedStore, ScalarValue};
use krishiv_memory::Reservation;

use super::data_file::{DataLocations, WrittenDataFile, file_name, partition_tuple};
use super::encrypted_write::EncryptedStream;
use super::geo_bounds::GeoBounds;
use super::lineage;
use super::scan::{iceberg_type, plan_transform, schema_fields, variant_fields};
use super::statistics_file::{TaskSketches, task_dropped};
#[cfg(test)]
use super::storage::StorageRegistration;
use super::storage::{Registered, warn_left};
use super::stored::stored_batch;
use super::table_keys::FileKeys;
use super::types::file_schema;
use super::uuid;
use super::write_format::WriteFormat;
use super::write_metrics::WriteMetricsConfig;
use crate::plan::bounds::uuid_string;
use crate::plan::file_metrics::{FileMetrics, file_metrics, variant_metrics};
use crate::plan::transform::partition_value;
use crate::plan::types::{IcebergType, SchemaField, Transform};

/// Open files per task by default (`krishiv.iceberg.write.maxOpenFiles`).
pub(crate) const DEFAULT_MAX_OPEN_FILES: usize = 100;

/// `write.target-file-size-bytes` and its default (Java's
/// `TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT`, 512 MiB).
pub(crate) const TARGET_FILE_SIZE: &str = "write.target-file-size-bytes";
const TARGET_FILE_SIZE_DEFAULT: i64 = 512 * 1024 * 1024;
/// `write.parquet.compression-codec` and Java's fallback when a table does
/// not set it (`PARQUET_COMPRESSION_DEFAULT`, `gzip`; new tables carry `zstd`
/// as a property instead).
pub(crate) const PARQUET_CODEC: &str = "write.parquet.compression-codec";
const PARQUET_CODEC_DEFAULT: &str = "gzip";
/// `write.parquet.row-group-size-bytes` and its default (128 MiB).
pub(crate) const ROW_GROUP_SIZE: &str = "write.parquet.row-group-size-bytes";
const ROW_GROUP_SIZE_DEFAULT: i32 = 128 * 1024 * 1024;
/// `write.parquet.page-size-bytes` and its default (1 MiB).
pub(crate) const PAGE_SIZE: &str = "write.parquet.page-size-bytes";
const PAGE_SIZE_DEFAULT: i32 = 1024 * 1024;
const PARQUET_SHRED_VARIANTS: &str = "write.parquet.shred-variants";
const PARQUET_VARIANT_BUFFER: &str = "write.parquet.variant-inference-buffer-size";
const PARQUET_VARIANT_BUFFER_DEFAULT: i32 = 100;

/// Rows between two checks of the target file size (Java's
/// `RollingFileWriter.ROWS_DIVISOR`).
const ROWS_DIVISOR: u64 = 1000;

/// Who writes: the partition id, the attempt's id and the write's id, which
/// name its files ([`file_name`]). No two writers of one write may share all
/// three: a retried attempt would write the failed attempt's names, and that
/// attempt's abort could then delete the files the retry commits.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TaskIds<'a> {
    /// The writer's partition id, unique over the drivers of every task of the
    /// write ([`TaskContext::write_partition`](krishiv_exec::TaskContext::write_partition)).
    pub(crate) partition_id: u64,
    /// A number no other writer of this process gets and that is
    /// unpredictable across processes (`unique_u64`): a retry, or the same
    /// write run again, never writes over another writer's files. Java's
    /// `OutputFileFactory.builderFor(table, partitionId, taskId)` gets Spark's
    /// `taskAttemptId`.
    pub(crate) attempt_id: u64,
    /// The write's id (Java's operation id).
    pub(crate) write_id: &'a str,
}

/// How one partition field's value is found in a row.
#[derive(Debug, Clone)]
pub(super) struct FieldPlan {
    transform: Transform,
    /// The source column: its top-level index, the names below it, its type;
    /// `None` for `void`.
    source: Option<(usize, Vec<String>, IcebergType)>,
}

struct OpenFile {
    key: Vec<u8>,
    partition: Struct,
    location: String,
    at: LocatedPath,
    store: PinnedStore,
    encoder: Box<dyn Encoder>,
    /// Between the encoder and the upload, in an encrypted table.
    cipher: Option<EncryptedStream>,
    upload: Upload,
    rows: u64,
    /// The bounds of its geometry and geography columns.
    geo: GeoBounds,
}

struct Finished {
    file: WrittenDataFile,
    at: LocatedPath,
    store: PinnedStore,
}

/// One task's data-file writer (see the module docs).
pub(crate) struct DataFileWriter {
    io: IoContext,
    paths: Arc<dyn PathLocator>,
    schema: SchemaRef,
    pub(super) arrow: arrow_schema::SchemaRef,
    spec: PartitionSpecRef,
    fields: Vec<FieldPlan>,
    columns: Vec<SchemaField>,
    /// The `variant` columns reachable through structs: field id and path.
    variants: Vec<(i32, krishiv_io::ColumnPath)>,
    metrics: WriteMetricsConfig,
    locations: DataLocations,
    /// The table's location, which errors name.
    pub(super) table: String,
    format: WriteFormat,
    /// An encrypted table's: each file gets a key of its own.
    keys: Option<FileKeys>,
    /// What the files hold when that is not every column of `arrow` ([`WriteFormat::stored`]).
    stored: Option<arrow_schema::SchemaRef>,
    target_file_bytes: u64,
    /// The table sort order the batches come sorted by.
    sort_order_id: Option<i32>,
    max_open_files: usize,
    partition_id: u64,
    attempt_id: u64,
    write_id: String,
    /// The table's format version (row lineage from 3).
    format_version: u8,
    /// Files opened so far (the last file's number).
    files: u32,
    /// Open files, oldest-opened first.
    open: Vec<OpenFile>,
    finished: Vec<Finished>,
    mem: Reservation,
    /// The task's column sketches, when the write has statistics.
    sketches: Option<TaskSketches>,
    /// Set once the files were handed out or deleted.
    done: bool,
    /// The caller charges [`DataFileWriter::held`] itself.
    uncharged: bool,
}

impl std::fmt::Debug for DataFileWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataFileWriter")
            .field("write_id", &self.write_id)
            .field("open", &self.open.len())
            .field("finished", &self.finished.len())
            .finish_non_exhaustive()
    }
}

impl DataFileWriter {
    /// A writer of the table `metadata` describes (its current schema,
    /// default spec, properties and sort order) through `registration`, at
    /// most `max_open_files` (at least 1) open at once, holding encoder and
    /// upload memory in `mem`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a format or a codec
    /// Krishiv cannot write, a size property that is not a number, a
    /// partition source Krishiv cannot read (inside a list or map), and [`DataLocations::for_table`]'s; the
    /// schema's conversion errors ([`file_schema`]); `INTERNAL_ERROR` when
    /// the registration is gone.
    #[cfg(test)]
    pub(crate) fn new(
        metadata: &TableMetadata,
        registration: &StorageRegistration,
        ids: TaskIds<'_>,
        max_open_files: usize,
        mem: Reservation,
    ) -> Result<Self, KrishivError> {
        let registered = registration.registered()?;
        Self::with_registered(metadata, registered, ids, max_open_files, mem)
    }

    /// As `new`, through a registration already resolved (what an opened
    /// table keeps; the sink's writers).
    ///
    /// # Errors
    /// As `new`, except the registration's.
    pub(crate) fn with_registered(
        metadata: &TableMetadata,
        registered: Registered,
        ids: TaskIds<'_>,
        max_open_files: usize,
        mem: Reservation,
    ) -> Result<Self, KrishivError> {
        let props = metadata.properties();
        let format = WriteFormat::of_data(props)?;
        let keys = FileKeys::of(metadata)?;
        if keys.is_some() && !matches!(format, WriteFormat::Avro(_)) {
            return Err(unsupported(
                "writing Parquet data files of an encrypted Iceberg table".to_owned(),
            ));
        }
        let schema = Arc::clone(metadata.current_schema());
        let arrow = file_schema(&schema)?;
        let spec = Arc::clone(metadata.default_partition_spec());
        let fields = partition_plan(metadata, &schema, &arrow)?;
        let stored = format.stored(&arrow);
        format.check(stored.as_ref().unwrap_or(&arrow), metadata.location())?;
        Ok(Self {
            io: registered.io,
            paths: registered.paths,
            columns: schema_fields(&schema),
            variants: variant_fields(&schema),
            metrics: WriteMetricsConfig::from_table(
                props,
                &schema,
                Some(metadata.default_sort_order()),
            ),
            locations: DataLocations::for_table(metadata)?,
            table: metadata.location().to_owned(),
            target_file_bytes: target_file_bytes(props)?,
            sort_order_id: None,
            schema,
            arrow,
            spec,
            fields,
            format,
            keys,
            stored,
            max_open_files: max_open_files.max(1),
            partition_id: ids.partition_id,
            attempt_id: ids.attempt_id,
            write_id: ids.write_id.to_owned(),
            format_version: metadata.format_version() as u8,
            files: 0,
            open: Vec::new(),
            finished: Vec::new(),
            mem,
            sketches: None,
            done: false,
            uncharged: false,
        })
    }

    /// The writer updating `sketches` with every batch (module docs).
    #[must_use]
    pub(crate) fn with_sketches(mut self, sketches: Option<TaskSketches>) -> Self {
        self.sketches = sketches;
        self
    }

    /// This writer rolling files over at `bytes` instead of `write.target-file-size-bytes`
    /// (`rewrite_data_files`' `target-file-size-bytes` / `write-max-file-size`, as Java's
    /// `SparkWriteRequirements` sizing of the rewrite's writer). Zero is refused.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for zero bytes.
    #[must_use = "the override is on the returned writer"]
    pub(crate) fn with_target_file_bytes(mut self, bytes: u64) -> Result<Self, KrishivError> {
        if bytes == 0 {
            return Err(internal("a zero target file size".to_owned()));
        }
        self.target_file_bytes = bytes;
        Ok(self)
    }

    /// Records the table's sort order `id` on every file: the caller hands the rows in sorted.
    #[must_use]
    pub(crate) fn with_sort_order_id(mut self, id: i32) -> Self {
        self.sort_order_id = Some(id);
        self
    }

    /// The task's sketches; `None` when it has none or dropped them.
    pub(crate) fn take_sketches(&mut self) -> Option<TaskSketches> {
        self.sketches.take()
    }

    /// This writer for a copy-on-write rewrite of a v3 table (design note §8
    /// item 3, [`super::lineage`]): its batches carry `_row_id` and
    /// `_last_updated_sequence_number` after the table's columns, written
    /// into every file under their reserved ids as optional longs, so a
    /// moved row keeps the values it was read with. A null is written as
    /// null and inherits on read (an inserted row's id, an updated row's
    /// sequence number). Their metrics follow the table's default mode, as
    /// Java's `MetricsConfig.columnMode(id)` gives an id outside the table
    /// schema (`MetricsConfig.java:129-137`).
    ///
    /// Call before the first [`Self::write`].
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` on a format v1 or v2 table or one with
    /// a column of either name; `INTERNAL_ERROR` after a write.
    pub(crate) fn with_lineage(mut self) -> Result<Self, KrishivError> {
        lineage::check_table(self.format_version, &self.arrow)?;
        if self.files > 0 {
            return Err(internal(
                "row lineage turned on after a write began".to_owned(),
            ));
        }
        let mut fields: Vec<arrow_schema::FieldRef> = self.arrow.fields().iter().cloned().collect();
        fields.extend(lineage::lineage_fields());
        self.arrow = Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            self.arrow.metadata().clone(),
        ));
        self.stored = self.format.stored(&self.arrow);
        for (id, name) in [
            (lineage::ROW_ID_FIELD_ID, lineage::ROW_ID),
            (lineage::LAST_UPDATED_FIELD_ID, lineage::LAST_UPDATED),
        ] {
            self.columns.push(SchemaField {
                id,
                path: krishiv_io::ColumnPath::new(name),
                ty: IcebergType::Long,
            });
        }
        Ok(self)
    }

    /// Writes `batch` (of the table's Arrow schema), each row into its
    /// partition's file.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a batch of another schema; a transform Krishiv
    /// cannot compute (`KRISHIV_UNSUPPORTED_FEATURE`); encode, upload and
    /// memory errors. The writer should then be aborted.
    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        let batch = conform(&self.arrow, batch, &self.table)?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if let Some(s) = &mut self.sketches
            && !s.update(&batch)
        {
            self.sketches = None;
            task_dropped("a column could not be sketched");
        }
        for (key, values, rows) in self.split(&batch)? {
            self.write_group(&key, &values, &rows).await?;
        }
        Ok(())
    }

    /// The rows of `batch` ([conformed](Self::conform)) by partition key, with
    /// the key's partition values, keys in first-row order.
    #[expect(clippy::type_complexity, reason = "a local triple")]
    pub(crate) fn split(
        &self,
        batch: &RecordBatch,
    ) -> Result<Vec<(Vec<u8>, Vec<Option<ScalarValue>>, RecordBatch)>, KrishivError> {
        if batch.num_rows() == 0 {
            return Ok(Vec::new());
        }
        if self.fields.iter().all(|f| f.source.is_none()) {
            let values = vec![None; self.fields.len()];
            let mut key = Vec::new();
            key_bytes(&values, &mut key);
            return Ok(vec![(key, values, batch.clone())]);
        }
        let mut out = Vec::new();
        for (key, values, rows) in self.groups(batch)? {
            let slice = if rows.len() == batch.num_rows() {
                batch.clone()
            } else {
                arrow_select::take::take_record_batch(batch, &UInt32Array::from(rows))
                    .map_err(|e| internal(format!("taking a partition's rows: {e}")))?
            };
            out.push((key, values, slice));
        }
        Ok(out)
    }

    /// Another writer of the same table state, for the rows of one key: the
    /// table's properties are not parsed again. It charges no memory; the
    /// caller charges [`held`](Self::held). `n` must differ per call, as it
    /// makes the write id, and so the file names, distinct.
    pub(crate) fn another(&mut self, n: u64) -> Self {
        Self {
            io: self.io.clone(),
            paths: Arc::clone(&self.paths),
            schema: Arc::clone(&self.schema),
            arrow: Arc::clone(&self.arrow),
            spec: Arc::clone(&self.spec),
            fields: self.fields.clone(),
            columns: self.columns.clone(),
            variants: self.variants.clone(),
            metrics: self.metrics.clone(),
            locations: self.locations.clone(),
            table: self.table.clone(),
            format: self.format.clone(),
            keys: self.keys,
            stored: self.stored.clone(),
            target_file_bytes: self.target_file_bytes,
            sort_order_id: self.sort_order_id,
            max_open_files: 1,
            partition_id: self.partition_id,
            attempt_id: self.attempt_id,
            write_id: format!("{}-{n}", self.write_id),
            format_version: self.format_version,
            files: 0,
            open: Vec::new(),
            finished: Vec::new(),
            mem: self.mem.split(0),
            sketches: None,
            done: false,
            uncharged: true,
        }
    }

    /// Ends every open file; returns every file written, in the order they
    /// were closed.
    ///
    /// # Errors
    /// Encode and upload errors; every file of the task is then deleted.
    pub(crate) async fn finish(self) -> Result<Vec<WrittenDataFile>, KrishivError> {
        let (files, guard) = self.finish_guarded().await?;
        guard.keep();
        Ok(files)
    }

    /// As [`finish`](Self::finish), with a guard that deletes the files unless
    /// it is kept.
    ///
    /// # Errors
    /// As [`finish`](Self::finish).
    pub(crate) async fn finish_guarded(
        mut self,
    ) -> Result<(Vec<WrittenDataFile>, FileGuard), KrishivError> {
        while !self.open.is_empty() {
            if let Err(e) = self.close(0).await {
                self.abort_files().await;
                return Err(e);
            }
        }
        self.done = true;
        let (files, kept) = std::mem::take(&mut self.finished)
            .into_iter()
            .map(|f| (f.file, (f.at, f.store)))
            .unzip();
        let io = self.io.clone();
        Ok((files, FileGuard { io, files: kept }))
    }

    /// Abandons the write: open uploads are aborted, finished files deleted.
    pub(crate) async fn abort(mut self) {
        self.abort_files().await;
    }

    /// Cancellation-safe: a file leaves `open` or `finished` only once its
    /// abort or delete is done (an upload dropped midway aborts on its own
    /// drop), and `done` is set last, so a dropped abort leaves the rest to
    /// [`Drop`].
    async fn abort_files(&mut self) {
        while let Some(f) = self.open.pop() {
            f.upload.abort().await;
        }
        while let Some(f) = self.finished.last() {
            // Best effort: a file left behind is not in any manifest.
            delete_finished(&self.io, &f.store, &f.at).await;
            self.finished.pop();
        }
        let held = self.mem.size();
        self.mem.shrink(held);
        self.done = true;
    }

    /// The rows of `batch` by partition key, keys in first-row order.
    #[expect(clippy::type_complexity, reason = "a local triple")]
    fn groups(
        &self,
        batch: &RecordBatch,
    ) -> Result<Vec<(Vec<u8>, Vec<Option<ScalarValue>>, Vec<u32>)>, KrishivError> {
        let sources = source_chains(&self.fields, batch)?;
        let mut index: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut groups = Vec::new();
        let mut values = Vec::with_capacity(self.fields.len());
        let mut key = Vec::new();
        for row in 0..batch.num_rows() {
            row_values(&self.fields, &sources, row, &mut values)?;
            key.clear();
            key_bytes(&values, &mut key);
            let at = match index.get(key.as_slice()) {
                Some(at) => *at,
                None => {
                    index.insert(key.clone(), groups.len());
                    groups.push((key.clone(), values.clone(), Vec::new()));
                    groups.len() - 1
                }
            };
            let row = u32::try_from(row).map_err(|_| internal("batch too long".to_owned()))?;
            groups[at].2.push(row);
        }
        Ok(groups)
    }

    /// Writes `batch` (rows of one key) into the key's file, rolling over.
    pub(crate) async fn write_group(
        &mut self,
        key: &[u8],
        values: &[Option<ScalarValue>],
        batch: &RecordBatch,
    ) -> Result<(), KrishivError> {
        let stored = match &self.stored {
            Some(schema) => Some(stored_batch(batch, schema)?),
            None => None,
        };
        let batch = stored.as_ref().unwrap_or(batch);
        let mut offset = 0;
        while offset < batch.num_rows() {
            let at = self.file_for(key, values).await?;
            let f = &mut self.open[at];
            let room = ROWS_DIVISOR - f.rows % ROWS_DIVISOR;
            let n = usize::try_from(room)
                .unwrap_or(usize::MAX)
                .min(batch.num_rows() - offset);
            let rows = batch.slice(offset, n);
            f.encoder
                .write(&rows)
                .map_err(|e| e.into_error(&f.at.display))?;
            f.geo.add(&rows);
            f.rows += n as u64;
            offset += n;
            drain(f).await?;
            self.account().await?;
            let f = &self.open[at];
            if f.rows.is_multiple_of(ROWS_DIVISOR)
                && f.encoder.written_bytes() >= self.target_file_bytes
            {
                self.close(at).await?;
            }
        }
        Ok(())
    }

    /// The index of the open file of `key`, opening one (and closing the
    /// oldest when `max_open_files` are open).
    async fn file_for(
        &mut self,
        key: &[u8],
        values: &[Option<ScalarValue>],
    ) -> Result<usize, KrishivError> {
        if let Some(at) = self.open.iter().position(|f| f.key == key) {
            return Ok(at);
        }
        if self.open.len() >= self.max_open_files {
            self.close(0).await?;
        }
        self.files = self
            .files
            .checked_add(1)
            .ok_or_else(|| internal("too many files in one task".to_owned()))?;
        let name = file_name(
            self.partition_id,
            self.attempt_id,
            &self.write_id,
            self.files,
            self.format.extension(),
        );
        let partition = partition_tuple(&self.spec, &self.schema, values)?;
        let location = self
            .locations
            .location(&self.spec, &self.schema, &partition, &name)?;
        let at = self.paths.locate(&location)?;
        let store = self.io.pin(&at.store)?;
        let seed = format!(
            "{}/{}/{}/{}",
            self.write_id, self.partition_id, self.attempt_id, self.files
        );
        let encoder = self
            .format
            .encoder(
                &self.io,
                self.stored.as_ref().unwrap_or(&self.arrow),
                seed,
                &[],
                &at.display,
            )
            .await?;
        let cipher = self.keys.map(EncryptedStream::new).transpose()?;
        let upload = self
            .io
            .upload_pinned(&store, at.path.clone())?
            .create_only();
        self.open.push(OpenFile {
            key: key.to_vec(),
            partition,
            location,
            at,
            store,
            encoder,
            cipher,
            upload,
            rows: 0,
            geo: GeoBounds::new(&self.columns, |id| self.metrics.mode(id)),
        });
        Ok(self.open.len() - 1)
    }

    /// Ends the open file at `at`.
    async fn close(&mut self, at: usize) -> Result<(), KrishivError> {
        let mut f = self.open.remove(at);
        drain(&mut f).await?;
        let OpenFile {
            partition,
            location,
            at,
            store,
            encoder,
            cipher,
            mut upload,
            rows,
            geo,
            ..
        } = f;
        let done = encoder.finish().map_err(|e| e.into_error(&at.display))?;
        let key_metadata = match cipher {
            None => {
                upload.write(done.tail).await?;
                None
            }
            Some(mut cipher) => {
                for stored in cipher.push(done.tail).await? {
                    upload.write(stored).await?;
                }
                let (last, key) = cipher.finish().await?;
                for stored in last {
                    upload.write(stored).await?;
                }
                Some(key)
            }
        };
        let size = upload.finish().await?;
        let metrics = if self.format.has_metrics() {
            let mode = |id| self.metrics.mode(id);
            let mut m = file_metrics(&done.statistics, &self.columns, mode);
            variant_metrics(&mut m, &done.statistics, &self.variants, mode);
            geo.write_to(&mut m);
            m
        } else {
            FileMetrics::default()
        };
        self.finished.push(Finished {
            file: WrittenDataFile {
                location,
                size,
                rows,
                metrics,
                partition,
                spec_id: self.spec.spec_id(),
                split_offsets: None,
                sort_order_id: self.sort_order_id,
                key_metadata,
            },
            at,
            store,
        });
        self.account().await
    }

    /// Charges what the open files hold to the reservation; under pressure
    /// encodes and ships what they buffer first (as `krishiv-io`'s `FileWriter`).
    async fn account(&mut self) -> Result<(), KrishivError> {
        if self.uncharged {
            return Ok(());
        }
        let held = self.held();
        let size = self.mem.size();
        if held <= size {
            self.mem.shrink(size - held);
            return Ok(());
        }
        if self.mem.try_grow(held - size).is_ok() {
            return Ok(());
        }
        self.flush().await?;
        let grow = self.held().saturating_sub(self.mem.size());
        if grow > 0 {
            self.mem.grow(grow).await?;
        }
        Ok(())
    }

    /// Ends the open files' row groups and waits until their bytes are with
    /// the store.
    ///
    /// # Errors
    /// Encode and upload errors.
    pub(crate) async fn flush(&mut self) -> Result<(), KrishivError> {
        for f in &mut self.open {
            f.encoder.flush().map_err(|e| e.into_error(&f.at.display))?;
            drain(f).await?;
            f.upload.wait_idle().await?;
        }
        Ok(())
    }

    /// The part of [`Self::held`] that [`Self::flush`] does not free.
    pub(crate) fn fixed(&self) -> usize {
        self.open
            .iter()
            .filter_map(|f| f.cipher.as_ref().map(EncryptedStream::held))
            .fold(0, usize::saturating_add)
    }

    /// The bytes the open files buffer.
    pub(crate) fn held(&self) -> usize {
        self.open
            .iter()
            .map(|f| {
                f.encoder
                    .buffered_bytes()
                    .saturating_add(usize::try_from(f.upload.held_bytes()).unwrap_or(usize::MAX))
                    .saturating_add(f.cipher.as_ref().map_or(0, EncryptedStream::held))
            })
            .fold(0, usize::saturating_add)
    }
}

/// Deletes a finished data file no manifest names, best effort: a failure leaves an orphan and is
/// logged. A file that is already gone is no failure.
async fn delete_finished(io: &IoContext, store: &PinnedStore, at: &LocatedPath) {
    if let Err(error) = io.delete_pinned(store, &at.path).await
        && error.error_class() != ErrorClass::FailedReadFileFileNotExist
    {
        warn_left(&at.display, &error);
    }
}

/// Finished files that are deleted in the background unless they are kept.
pub(crate) struct FileGuard {
    io: IoContext,
    files: Vec<(LocatedPath, PinnedStore)>,
}

impl FileGuard {
    /// The files stay.
    pub(crate) fn keep(mut self) {
        self.files.clear();
    }
}

impl Drop for FileGuard {
    fn drop(&mut self) {
        let files = std::mem::take(&mut self.files);
        if files.is_empty() {
            return;
        }
        let io = self.io.clone();
        // A statement that is cancelled is not ended while its files go.
        let kept = krishiv_exec::kept();
        let delete = async move {
            let _kept = kept;
            for (at, store) in files {
                delete_finished(&io, &store, &at).await;
            }
        };
        // The I/O runtime first: it outlives a query's compute runtime, which
        // may be shutting down when a cancelled driver drops its writer.
        let handle = self
            .io
            .scheduler()
            .runtime()
            .cloned()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        if let Some(h) = handle {
            h.spawn(delete);
        }
    }
}

impl Drop for DataFileWriter {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        // Open uploads abort on their own drop; finished files are deleted
        // in the background.
        drop(FileGuard {
            io: self.io.clone(),
            files: std::mem::take(&mut self.finished)
                .into_iter()
                .map(|f| (f.at, f.store))
                .collect(),
        });
    }
}

/// Per field, the arrays down to its source column in `batch`; `None` for `void`.
fn source_chains(
    fields: &[FieldPlan],
    batch: &RecordBatch,
) -> Result<Vec<Option<Vec<ArrayRef>>>, KrishivError> {
    fields
        .iter()
        .map(|f| {
            f.source
                .as_ref()
                .map(|(i, path, _)| source_chain(batch.column(*i), path))
                .transpose()
        })
        .collect()
}

/// The partition values of `row`, into `values`.
fn row_values(
    fields: &[FieldPlan],
    sources: &[Option<Vec<ArrayRef>>],
    row: usize,
    values: &mut Vec<Option<ScalarValue>>,
) -> Result<(), KrishivError> {
    values.clear();
    for (f, chain) in fields.iter().zip(sources) {
        let value = match (chain, &f.source) {
            (Some(chain), Some((_, _, ty))) => {
                let v = value_at(chain, row)?.map(|v| source_value(v, ty));
                partition_value(f.transform, ty, v.as_ref())?
            }
            _ => None,
        };
        values.push(value);
    }
    Ok(())
}

/// Hash write distribution (`write.distribution-mode=hash`): a row's cluster
/// key is its partition key as the writer groups it, so one writer gets every
/// row of a partition value.
#[derive(Debug)]
pub(super) struct IcebergClustering {
    arrow: arrow_schema::SchemaRef,
    fields: Vec<FieldPlan>,
    table: String,
}

impl IcebergClustering {
    /// The clustering for writes to `metadata`'s default spec; `None` when
    /// that spec has no partition field.
    pub(super) fn new(metadata: &TableMetadata) -> Result<Option<Self>, KrishivError> {
        let schema = Arc::clone(metadata.current_schema());
        let arrow = file_schema(&schema)?;
        let fields = partition_plan(metadata, &schema, &arrow)?;
        Ok(fields.iter().any(|f| f.source.is_some()).then_some(Self {
            arrow,
            fields,
            table: metadata.location().to_owned(),
        }))
    }
}

impl WriteClustering for IcebergClustering {
    fn keys(&self, batch: &RecordBatch) -> krishiv_exec::Result<Vec<ArrayRef>> {
        let batch = conform(&self.arrow, batch, &self.table)?;
        let sources = source_chains(&self.fields, &batch)?;
        let mut keys = BinaryBuilder::new();
        let mut values = Vec::with_capacity(self.fields.len());
        let mut key = Vec::new();
        for row in 0..batch.num_rows() {
            row_values(&self.fields, &sources, row, &mut values)?;
            key.clear();
            key_bytes(&values, &mut key);
            keys.append_value(&key);
        }
        Ok(vec![Arc::new(keys.finish())])
    }
}

/// How each field of `metadata`'s default partition spec is read.
fn partition_plan(
    metadata: &TableMetadata,
    schema: &SchemaRef,
    arrow: &arrow_schema::SchemaRef,
) -> Result<Vec<FieldPlan>, KrishivError> {
    metadata
        .default_partition_spec()
        .fields()
        .iter()
        .map(|f| {
            let transform = plan_transform(f.transform);
            refuse_uuid_identity(schema, f.source_id, transform)?;
            field_plan(schema, arrow, f.source_id, transform)
        })
        .collect()
}

/// iceberg-rust 0.11 cannot put a uuid partition value in a manifest (its
/// Avro encoder writes bytes where the schema says uuid), so such a write is
/// refused before any data file exists.
fn refuse_uuid_identity(
    schema: &SchemaRef,
    source_id: i32,
    transform: Transform,
) -> Result<(), KrishivError> {
    let uuid = schema.field_by_id(source_id).is_some_and(|f| {
        matches!(
            f.field_type.as_primitive_type(),
            Some(iceberg::spec::PrimitiveType::Uuid)
        )
    });
    if transform == Transform::Identity && uuid {
        return Err(unsupported(
            "writing an Iceberg table partitioned by the identity of a uuid column".to_owned(),
        ));
    }
    Ok(())
}

/// `batch` under the table's Arrow schema `arrow` (field ids included).
pub(super) fn conform(
    arrow: &arrow_schema::SchemaRef,
    batch: &RecordBatch,
    at: &str,
) -> Result<RecordBatch, KrishivError> {
    let fields = arrow.fields();
    let got = batch.schema();
    if got.fields().len() != fields.len()
        || got
            .fields()
            .iter()
            .zip(fields.iter())
            .any(|(a, b)| a.name() != b.name())
    {
        return Err(internal(format!(
            "an Iceberg write of {arrow} got a batch of {got}"
        )));
    }
    let columns = batch
        .columns()
        .iter()
        .zip(fields.iter())
        .map(|(c, f)| retype(c, f.data_type(), at))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(arrow), columns)
        .map_err(|e| internal(format!("an Iceberg write's batch: {e}")))
}

async fn drain(f: &mut OpenFile) -> Result<(), KrishivError> {
    while let Some(bytes) = f.encoder.take_bytes() {
        match &mut f.cipher {
            None => f.upload.write(bytes).await?,
            Some(cipher) => {
                for stored in cipher.push(bytes).await? {
                    f.upload.write(stored).await?;
                }
            }
        }
    }
    Ok(())
}

/// The Parquet options of a write into a table with `props` (module docs).
pub(crate) fn parquet_options(
    props: &HashMap<String, String>,
) -> Result<FormatOptions, KrishivError> {
    let codec = props
        .get(PARQUET_CODEC)
        .map_or(PARQUET_CODEC_DEFAULT, String::as_str);
    // Java's `CompressionCodecName.valueOf(codec.toUpperCase(Locale.ENGLISH))`.
    let name = codec.to_ascii_lowercase();
    match name.as_str() {
        "uncompressed" | "snappy" | "gzip" | "brotli" | "lz4" | "lz4_raw" | "zstd" => {}
        "lzo" => return Err(unsupported("writing the lzo Parquet codec".to_owned())),
        _ => {
            return Err(unsupported(format!(
                "writing Iceberg data files: Unsupported compression codec: {codec}"
            )));
        }
    }
    let row_group = int_property(props, ROW_GROUP_SIZE, ROW_GROUP_SIZE_DEFAULT)?;
    let page = int_property(props, PAGE_SIZE, PAGE_SIZE_DEFAULT)?;
    let mut user = vec![
        ("compression", name),
        ("parquet.block.size", row_group.to_string()),
        ("parquet.page.size", page.to_string()),
        ("outputTimestampType", "TIMESTAMP_MICROS".to_owned()),
        ("datetimeRebaseModeInWrite", "CORRECTED".to_owned()),
    ];
    // Iceberg's writer shreds no variant unless asked (Java's
    // `Boolean.parseBoolean`), where Spark's Parquet writer does.
    let shred = props
        .get(PARQUET_SHRED_VARIANTS)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    user.push((
        "spark.sql.variant.writeShredding.enabled",
        shred.to_string(),
    ));
    if shred {
        let rows = int_property(
            props,
            PARQUET_VARIANT_BUFFER,
            PARQUET_VARIANT_BUFFER_DEFAULT,
        )?;
        user.push((
            "krishiv.io.parquet.variant.shredding.icebergBufferRows",
            rows.to_string(),
        ));
    }
    let user = user
        .into_iter()
        .map(|(k, v)| (k.to_owned(), OptionValue::Plain(v)))
        .collect();
    let (options, _) = ParquetFormat.options().parse(&user, &Config::new())?;
    Ok(options)
}

/// A positive int property (Java's `PropertyUtil.propertyAsInt`; Krishiv
/// also refuses a value below 1, which parquet-mr cannot use).
fn int_property(
    props: &HashMap<String, String>,
    key: &str,
    default: i32,
) -> Result<i32, KrishivError> {
    match props.get(key) {
        None => Ok(default),
        Some(v) => v
            .parse::<i32>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| bad_property(key, v)),
    }
}

/// `write.target-file-size-bytes` (Java's `propertyAsLong`); a value below 0
/// rolls over as 0 does (every 1,000 rows).
pub(super) fn target_file_bytes(props: &HashMap<String, String>) -> Result<u64, KrishivError> {
    let n = match props.get(TARGET_FILE_SIZE) {
        None => TARGET_FILE_SIZE_DEFAULT,
        Some(v) => v
            .parse::<i64>()
            .map_err(|_| bad_property(TARGET_FILE_SIZE, v))?,
    };
    Ok(u64::try_from(n).unwrap_or(0))
}

fn bad_property(key: &str, value: &str) -> KrishivError {
    unsupported(format!(
        "writing an Iceberg table whose {key} is {value:?}, not a positive number"
    ))
}

/// How the partition field over `source_id` with `transform` is read.
pub(super) fn field_plan(
    schema: &SchemaRef,
    arrow: &arrow_schema::SchemaRef,
    source_id: i32,
    transform: Transform,
) -> Result<FieldPlan, KrishivError> {
    if transform == Transform::Void {
        return Ok(FieldPlan {
            transform,
            source: None,
        });
    }
    let column = schema_fields(schema)
        .into_iter()
        .find(|f| f.id == source_id)
        .ok_or_else(|| {
            unsupported(format!(
                "writing an Iceberg partition of source column {source_id}, which is not a \
                 primitive reachable through structs"
            ))
        })?;
    let names = &column.path.0;
    let top = names
        .first()
        .and_then(|n| arrow.index_of(n).ok())
        .ok_or_else(|| {
            internal(format!(
                "partition source {} not in the schema",
                column.path
            ))
        })?;
    let p = schema
        .field_by_id(source_id)
        .and_then(|f| f.field_type.as_primitive_type().cloned())
        .ok_or_else(|| internal(format!("partition source {source_id} is not primitive")))?;
    Ok(FieldPlan {
        transform,
        source: Some((top, names[1..].to_vec(), iceberg_type(&p))),
    })
}

/// The arrays from the top-level column `top` down `path` (structs).
pub(super) fn source_chain(top: &ArrayRef, path: &[String]) -> Result<Vec<ArrayRef>, KrishivError> {
    let mut chain = vec![Arc::clone(top)];
    for name in path {
        let parent = chain.last().map(AsArray::as_struct_opt);
        let child = parent
            .flatten()
            .and_then(|s| s.column_by_name(name))
            .ok_or_else(|| internal(format!("partition source field {name} not found")))?;
        chain.push(Arc::clone(child));
    }
    Ok(chain)
}

/// The value of the last array of `chain` at `row`; `None` when it or a
/// struct above it is null. An `unknown` column is null in every row, though
/// its array has no validity to say so.
pub(crate) fn value_at(
    chain: &[ArrayRef],
    row: usize,
) -> Result<Option<ScalarValue>, KrishivError> {
    if chain
        .iter()
        .any(|a| a.is_null(row) || *a.data_type() == DataType::Null)
    {
        return Ok(None);
    }
    let Some(a) = chain.last() else {
        return Ok(None);
    };
    Ok(Some(match a.data_type() {
        DataType::Boolean => ScalarValue::Boolean(a.as_boolean().value(row)),
        DataType::Int32 => ScalarValue::Int32(a.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => ScalarValue::Int64(a.as_primitive::<Int64Type>().value(row)),
        DataType::Float32 => ScalarValue::Float32(a.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => ScalarValue::Float64(a.as_primitive::<Float64Type>().value(row)),
        DataType::Date32 => ScalarValue::Date32(a.as_primitive::<Date32Type>().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            ScalarValue::TimestampMicros(a.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        DataType::Decimal128(precision, scale) => ScalarValue::Decimal128 {
            unscaled: a.as_primitive::<Decimal128Type>().value(row),
            precision: *precision,
            scale: *scale,
        },
        DataType::Utf8 => ScalarValue::Utf8(a.as_string::<i32>().value(row).to_owned()),
        DataType::LargeUtf8 => ScalarValue::Utf8(a.as_string::<i64>().value(row).to_owned()),
        DataType::Utf8View => ScalarValue::Utf8(a.as_string_view().value(row).to_owned()),
        DataType::Binary => ScalarValue::Binary(a.as_binary::<i32>().value(row).to_vec()),
        DataType::LargeBinary => ScalarValue::Binary(a.as_binary::<i64>().value(row).to_vec()),
        DataType::BinaryView => ScalarValue::Binary(a.as_binary_view().value(row).to_vec()),
        DataType::FixedSizeBinary(_) => {
            ScalarValue::Binary(a.as_fixed_size_binary().value(row).to_vec())
        }
        other => {
            return Err(internal(format!("partition source of Arrow type {other}")));
        }
    }))
}

/// `v` of a data file's column of type `ty` as the transforms take it: a `uuid` as its text.
fn source_value(v: ScalarValue, ty: &IcebergType) -> ScalarValue {
    if let (IcebergType::Uuid, ScalarValue::Binary(b)) = (ty, &v)
        && let Ok(b) = <[u8; 16]>::try_from(b.as_slice())
    {
        return ScalarValue::Utf8(uuid_string(b));
    }
    v
}

/// A partition key as bytes: equal tuples give equal bytes. Floats compare by
/// bits with every NaN made one NaN, as Java's `Float.equals`/`Double.equals`
/// (`floatToIntBits` collapses NaN payloads; -0.0 and 0.0 stay apart).
pub(super) fn key_bytes(values: &[Option<ScalarValue>], out: &mut Vec<u8>) {
    for v in values {
        let mut put = |tag: u8, bytes: &[u8]| {
            out.push(tag);
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(bytes);
        };
        match v {
            None => put(0, &[]),
            Some(ScalarValue::Boolean(b)) => put(1, &[u8::from(*b)]),
            Some(ScalarValue::Int32(x)) => put(2, &x.to_le_bytes()),
            Some(ScalarValue::Int64(x)) => put(3, &x.to_le_bytes()),
            Some(ScalarValue::Float32(x)) => {
                let x = if x.is_nan() { f32::NAN } else { *x };
                put(4, &x.to_bits().to_le_bytes());
            }
            Some(ScalarValue::Float64(x)) => {
                let x = if x.is_nan() { f64::NAN } else { *x };
                put(5, &x.to_bits().to_le_bytes());
            }
            Some(ScalarValue::Decimal128 { unscaled, .. }) => put(6, &unscaled.to_le_bytes()),
            Some(ScalarValue::Utf8(s)) => put(7, s.as_bytes()),
            Some(ScalarValue::Binary(b)) => put(8, b),
            Some(ScalarValue::Date32(x)) => put(9, &x.to_le_bytes()),
            Some(ScalarValue::TimestampMicros(x)) => put(10, &x.to_le_bytes()),
            Some(other) => put(11, format!("{other:?}").as_bytes()),
        }
    }
}

/// `array` with the type `target`: the same data with the target's nested
/// field names, nullability and metadata (field ids), strings as `uuid` bytes
/// and binaries as `fixed` ones where the target holds them. `at` is the
/// table's location.
///
/// # Errors
/// `TASK_WRITE_FAILED` for a value that is no `uuid` or not of the `fixed`
/// length, with Java's message as the cause;
/// `INTERNAL_ERROR` when the shapes differ (another type, another struct
/// field name or count).
pub(super) fn retype(
    array: &ArrayRef,
    target: &DataType,
    at: &str,
) -> Result<ArrayRef, KrishivError> {
    if array.data_type() == target {
        return Ok(Arc::clone(array));
    }
    let mismatch = || {
        internal(format!(
            "an Iceberg write's column of type {} where {target} is expected",
            array.data_type()
        ))
    };
    let arrow_err =
        |e: arrow_schema::ArrowError| internal(format!("an Iceberg write's column: {e}"));
    Ok(match (array.data_type(), target) {
        (DataType::Struct(got), DataType::Struct(fields)) => {
            if got.len() != fields.len()
                || got
                    .iter()
                    .zip(fields.iter())
                    .any(|(a, b)| a.name() != b.name())
            {
                return Err(mismatch());
            }
            let s = array.as_struct();
            let children = s
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(c, f)| {
                    // A child's slot under a null struct holds anything: not a value to check.
                    let c = match s.nulls() {
                        Some(nulls) if c.data_type() != f.data_type() => {
                            let null = BooleanArray::new(!nulls.inner(), None);
                            nullif(c, &null).map_err(arrow_err)?
                        }
                        _ => Arc::clone(c),
                    };
                    retype(&c, f.data_type(), at)
                })
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(
                StructArray::try_new(fields.clone(), children, s.nulls().cloned())
                    .map_err(arrow_err)?,
            )
        }
        (DataType::List(_), DataType::List(f)) => {
            let array = compacted(array, array.as_list::<i32>().offsets())?;
            let l = array.as_list::<i32>();
            Arc::new(
                ListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    retype(l.values(), f.data_type(), at)?,
                    l.nulls().cloned(),
                )
                .map_err(arrow_err)?,
            )
        }
        (DataType::LargeList(_), DataType::LargeList(f)) => {
            let array = compacted(array, array.as_list::<i64>().offsets())?;
            let l = array.as_list::<i64>();
            Arc::new(
                LargeListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    retype(l.values(), f.data_type(), at)?,
                    l.nulls().cloned(),
                )
                .map_err(arrow_err)?,
            )
        }
        (DataType::Map(_, _), DataType::Map(f, sorted)) => {
            let array = compacted(array, array.as_map().offsets())?;
            let m = array.as_map();
            let entries: ArrayRef = Arc::new(m.entries().clone());
            let entries = retype(&entries, f.data_type(), at)?;
            Arc::new(
                MapArray::try_new(
                    Arc::clone(f),
                    m.offsets().clone(),
                    entries.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(arrow_err)?,
            )
        }
        // Spark's byte and short are Iceberg ints (an MV's Q, design `0.4-M3-lake-mvs.md` §2.5).
        (DataType::Int8, DataType::Int32) => Arc::new(
            array
                .as_primitive::<Int8Type>()
                .unary::<_, Int32Type>(i32::from),
        ),
        (DataType::Int16, DataType::Int32) => Arc::new(
            array
                .as_primitive::<Int16Type>()
                .unary::<_, Int32Type>(i32::from),
        ),
        (_, DataType::FixedSizeBinary(length)) => {
            // Only `uuid` columns are strings in Spark's schema and bytes in the file.
            match uuid::uuids(array).or_else(|| uuid::fixed(array, *length)) {
                Some(values) => values.map_err(|reason| {
                    KrishivError::from(TaskWriteFailed {
                        path: at.to_owned(),
                    })
                    .with_cause(internal(reason))
                })?,
                None => return Err(mismatch()),
            }
        }
        _ => return Err(mismatch()),
    })
}

/// The list or map `array` without the elements no row holds (under a null row,
/// or outside a slice), so that only the rows' values are checked.
fn compacted<O: OffsetSizeTrait>(
    array: &ArrayRef,
    offsets: &OffsetBuffer<O>,
) -> Result<ArrayRef, KrishivError> {
    let err = |e: arrow_schema::ArrowError| internal(format!("an Iceberg write's column: {e}"));
    let held = offsets.last().as_usize();
    let values = match array.data_type() {
        DataType::Map(_, _) => array.as_map().entries().len(),
        _ => match array.to_data().child_data().first() {
            Some(child) => child.len(),
            None => 0,
        },
    };
    if array.null_count() == 0 && offsets.first().as_usize() == 0 && held == values {
        return Ok(Arc::clone(array));
    }
    let rows = u32::try_from(array.len())
        .map_err(|e| internal(format!("an Iceberg write's column: {e}")))?;
    let indices: UInt32Array = (0..rows)
        .map(|row| array.is_valid(row as usize).then_some(row))
        .collect();
    take(array, &indices, None).map_err(err)
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

#[cfg(test)]
mod key_tests {
    use krishiv_io::ScalarValue;

    use super::key_bytes as into;

    fn key_bytes(values: &[Option<ScalarValue>]) -> Vec<u8> {
        let mut out = Vec::new();
        into(values, &mut out);
        out
    }

    #[test]
    fn nan_payloads_are_one_key_and_signed_zeros_two() {
        let f64_key = |x: f64| key_bytes(&[Some(ScalarValue::Float64(x))]);
        let f32_key = |x: f32| key_bytes(&[Some(ScalarValue::Float32(x))]);
        assert_eq!(
            f64_key(f64::NAN),
            f64_key(f64::from_bits(0x7ff0_0000_0000_0001))
        );
        assert_eq!(f64_key(f64::NAN), f64_key(-f64::NAN));
        assert_eq!(f32_key(f32::NAN), f32_key(f32::from_bits(0x7f80_0001)));
        assert_ne!(f64_key(0.0), f64_key(-0.0));
        assert_ne!(f32_key(0.0), f32_key(-0.0));
    }
}

#[cfg(test)]
mod retype_tests {
    use arrow_array::StringArray;
    use arrow_buffer::NullBuffer;
    use arrow_schema::Field;

    use super::*;

    fn texts() -> ArrayRef {
        Arc::new(StringArray::from(vec![
            "not a uuid",
            "00000000-0000-0000-0000-000000000001",
        ]))
    }

    fn uuid_field() -> Arc<Field> {
        Arc::new(Field::new("item", DataType::FixedSizeBinary(16), true))
    }

    #[test]
    fn a_value_under_a_null_struct_is_not_checked() {
        let text = Arc::new(Field::new("item", DataType::Utf8, true));
        let target = DataType::Struct(vec![uuid_field()].into());
        let under = |nulls: Vec<bool>| -> ArrayRef {
            Arc::new(StructArray::new(
                vec![Arc::clone(&text)].into(),
                vec![texts()],
                Some(NullBuffer::from(nulls)),
            ))
        };
        let out = retype(&under(vec![false, true]), &target, "c").unwrap();
        assert!(out.is_null(0) && out.is_valid(1));
        assert!(retype(&under(vec![true, true]), &target, "c").is_err());
    }

    #[test]
    fn a_value_under_a_null_list_is_not_checked() {
        let target = DataType::List(uuid_field());
        let under = |nulls: Vec<bool>| -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", DataType::Utf8, true)),
                OffsetBuffer::from_lengths([1, 1]),
                texts(),
                Some(NullBuffer::from(nulls)),
            ))
        };
        let out = retype(&under(vec![false, true]), &target, "c").unwrap();
        assert!(out.is_null(0) && out.is_valid(1));
        assert!(retype(&under(vec![true, true]), &target, "c").is_err());
    }
}
