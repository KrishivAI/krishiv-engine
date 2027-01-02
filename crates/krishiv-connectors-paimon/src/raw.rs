// SPDX-License-Identifier: Apache-2.0
//! Reads the splits that need no merge with the engine's own Parquet scan.
//!
//! The library reads every split; this route is taken only for a split whose files hold the
//! table's rows as they are, less the rows a deletion vector removes. It prunes row groups and
//! pages by the pushed and the runtime filters, and counts its memory exactly. What it does not
//! read ([`RawScan::takes`]) stays with the library.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock};

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_io::{
    ByteRange, ColumnPath, FIELD_ID_KEY, FieldMapping, FileFormat, FileRef, FormatOptions,
    FormatRegistry, IoContext, MetadataNeeds, PushdownExpr, RowSelection, ScanGate, ScanOptions,
    ScanRequest, ScanStream, VersionToken,
};
use krishiv_memory::Reservation;
use paimon::spec::{DataField, DataFileMeta, DataType};
use paimon::table::{DataSplit, DeletionFile, Table};

use crate::deletes::{Deletes, FRAME};
use crate::error::internal;
use crate::provider::PaimonFiles;
use crate::types::{engine_schema, to_engine};

static REGISTRY: LazyLock<FormatRegistry> = LazyLock::new(FormatRegistry::with_defaults);

/// What a deleted position takes while the row selection is built: its place in the list, a copy
/// that is sorted, and at most one range.
const SLOT: usize = 32;
/// What is left of it afterwards: the range.
const KEPT_SLOT: usize = 16;

/// Whether both readers give the same values for a column of this type.
fn flat(paimon: &DataType) -> bool {
    match paimon {
        DataType::Boolean(_)
        | DataType::TinyInt(_)
        | DataType::SmallInt(_)
        | DataType::Int(_)
        | DataType::BigInt(_)
        | DataType::Float(_)
        | DataType::Double(_)
        | DataType::Decimal(_)
        | DataType::Char(_)
        | DataType::VarChar(_)
        | DataType::Binary(_)
        | DataType::VarBinary(_)
        | DataType::Date(_) => true,
        // Nanoseconds are floored by our own code, not by the scan.
        DataType::Timestamp(t) => t.precision() <= 6,
        DataType::LocalZonedTimestamp(t) => t.precision() <= 6,
        _ => false,
    }
}

/// The width of an integer type.
fn width(paimon: &DataType) -> Option<u8> {
    match paimon {
        DataType::TinyInt(_) => Some(1),
        DataType::SmallInt(_) => Some(2),
        DataType::Int(_) => Some(4),
        DataType::BigInt(_) => Some(8),
        _ => None,
    }
}

/// Whether a column stored as `stored` reads as `wanted`: the same type, or a narrower integer.
fn reads_as(stored: &DataType, wanted: &DataType) -> bool {
    if let (Some(stored), Some(wanted)) = (width(stored), width(wanted)) {
        return stored <= wanted;
    }
    let nullable = |t: &DataType| t.copy_with_nullable(true).ok();
    nullable(stored).is_some_and(|stored| Some(stored) == nullable(wanted))
}

/// Whether a file written with the columns `stored` holds `wanted` in a form the scan converts.
/// Columns are the same when their ids are; one the file lacks reads as null.
fn evolves(stored: &[DataField], wanted: &[DataField]) -> bool {
    wanted
        .iter()
        .all(|field| match stored.iter().find(|s| s.id() == field.id()) {
            Some(old) => reads_as(old.data_type(), field.data_type()),
            None => field.data_type().is_nullable(),
        })
}

/// `schema` with the ids of `fields`, by which the scan finds the columns of a file.
fn with_ids(schema: &Schema, fields: &[DataField]) -> SchemaRef {
    let marked = schema.fields().iter().zip(fields).map(|(field, paimon)| {
        let mut metadata: HashMap<String, String> = field.metadata().clone().into();
        metadata.insert(FIELD_ID_KEY.to_owned(), paimon.id().to_string());
        Field::clone(field).with_metadata(metadata)
    });
    Arc::new(Schema::new(marked.collect::<Vec<_>>()))
}

/// The scan of one query over the files that need no merge.
pub(crate) struct RawScan {
    request: ScanRequest,
    /// The columns a file must hold in a form the scan converts: those read, and with a filter
    /// also those it may name.
    needed: Vec<DataField>,
    /// The schema of the batches: the columns read, in the table's order.
    schema: SchemaRef,
    format: Arc<dyn FileFormat>,
    format_options: FormatOptions,
    options: ScanOptions,
}

impl RawScan {
    /// The scan that reads the columns `read` of `table` as `schema`, or none when the table or a
    /// column is not for this route. `filter` only rules out rows that do not match it.
    pub(crate) fn new(
        table: &Table,
        read: &[DataField],
        schema: &SchemaRef,
        filter: Option<PushdownExpr>,
        name: &str,
    ) -> Result<Option<Self>, KrishivError> {
        let fields = table.schema().fields();
        if table.schema().core_options().data_evolution_enabled()
            || !read.iter().all(|field| flat(field.data_type()))
        {
            return Ok(None);
        }
        // The filter names columns of the whole table.
        let filter = filter.filter(|_| fields.iter().all(|field| flat(field.data_type())));
        let (needed, needed_schema) = if filter.is_some() {
            (fields.to_vec(), engine_schema(fields, name)?)
        } else {
            (read.to_vec(), Arc::clone(schema))
        };
        let columns = read
            .iter()
            .map(|field| ColumnPath(vec![field.name().to_owned()]))
            .collect();
        let mut request = ScanRequest::new(with_ids(&needed_schema, &needed), columns);
        request.mapping = FieldMapping::FieldId;
        request.predicate = filter;
        let format = REGISTRY.get("parquet")?;
        let config = Config::default();
        let format_options = format.options().parse(&BTreeMap::new(), &config)?.0;
        Ok(Some(Self {
            request,
            needed,
            schema: Arc::clone(schema),
            format,
            format_options,
            options: ScanOptions::from_config(&config),
        }))
    }

    /// Whether the files of `split` hold its rows as they are, in a form this scan reads.
    pub(crate) async fn takes(&self, table: &Table, split: &DataSplit) -> paimon::Result<bool> {
        if !split.raw_convertible() || split.row_ranges().is_some() || split.has_query_auth_rules()
        {
            return Ok(false);
        }
        let keyed = !table.schema().primary_keys().is_empty();
        let plain = |file: &DataFileMeta| {
            // A file of a table with keys may hold rows that say "deleted"; the merge drops them.
            let merged = file.level != 0 && file.delete_row_count == Some(0);
            file.file_name.ends_with(".parquet") && file.write_cols.is_none() && (!keyed || merged)
        };
        if !split.data_files().iter().all(plain) {
            return Ok(false);
        }
        let mut checked = table.schema().id();
        for file in split.data_files() {
            if file.schema_id == checked || file.schema_id == table.schema().id() {
                continue;
            }
            let stored = table.schema_manager().schema(file.schema_id).await?;
            if !evolves(stored.fields(), &self.needed) {
                return Ok(false);
            }
            checked = file.schema_id;
        }
        Ok(true)
    }

    /// Opens the file at `index` of `split`, or returns none past the last one.
    pub(crate) async fn open(
        &self,
        files: &PaimonFiles,
        split: &DataSplit,
        index: usize,
        dynamic: &krishiv_exec::RuntimeFilters,
        memory: &mut Reservation,
        gate: Arc<ScanGate>,
    ) -> Result<Option<RawFile>, KrishivError> {
        let Some(meta) = split.data_files().get(index) else {
            return Ok(None);
        };
        let (io, store, path) = files.file(&split.data_file_path(meta))?;
        let size = u64::try_from(meta.file_size)
            .map_err(|_| internal("a Paimon data file has a negative size"))?;
        let file = FileRef {
            store,
            path,
            size,
            // Paimon never writes a data file twice.
            version: VersionToken::Immutable,
            modified_micros: None,
        };
        let mut request = self.request.clone();
        request.dynamic = dynamic.scan_filters(&request.table_schema);
        let mut held = memory.split(0).unguarded();
        // Kept until the stream is open, which then finds the footer without a second read.
        let mut footer = None;
        if let Some(deletion) = split.deletion_file_for_data_file_index(index) {
            let deletes = read_deletes(files, deletion, &mut held).await?;
            let read = held.size();
            let slots = usize::try_from(deletes.len())
                .unwrap_or(usize::MAX)
                .saturating_add(1);
            held.try_grow(slots.saturating_mul(SLOT))?;
            let opened = io
                .read_metadata(
                    self.format.as_ref(),
                    &file,
                    MetadataNeeds::default(),
                    &self.format_options,
                )
                .await?;
            let rows = opened
                .statistics()
                .rows
                .exact()
                .copied()
                .or_else(|| u64::try_from(meta.row_count).ok())
                .ok_or_else(|| internal("a Paimon data file does not give its row count"))?;
            request.selection = Some(RowSelection::excluding(rows, deletes.positions()));
            drop(deletes);
            held.shrink(read.saturating_add(slots.saturating_mul(SLOT - KEPT_SLOT)));
            footer = Some(opened);
        }
        let stream = ScanStream::open(
            &io,
            self.format.as_ref(),
            file,
            ByteRange::whole(size),
            &request,
            &self.format_options,
            memory.split(0),
            self.options,
        )
        .await?;
        drop(footer);
        Ok(Some(RawFile {
            stream: stream.with_gate(gate),
            _selection: held,
        }))
    }

    /// The next batch of `file`, with the table's own types.
    pub(crate) async fn next_batch(
        &self,
        file: &mut RawFile,
    ) -> Result<Option<RecordBatch>, KrishivError> {
        match file.stream.next_batch().await? {
            // Without a column only the row count matters.
            Some(batch) if batch.num_columns() == 0 => Ok(Some(batch)),
            Some(batch) => to_engine(&batch, &self.schema).map(Some),
            None => Ok(None),
        }
    }
}

/// The deletion vector `deletion` names, its bytes charged to `memory`.
async fn read_deletes(
    files: &PaimonFiles,
    deletion: &DeletionFile,
    memory: &mut Reservation,
) -> Result<Deletes, KrishivError> {
    let (io, store, path) = files.file(deletion.path())?;
    let bad = || internal("a Paimon deletion vector lies outside its file");
    let offset = u64::try_from(deletion.offset()).map_err(|_| bad())?;
    let length = u64::try_from(deletion.length()).map_err(|_| bad())?;
    let size = file_size(&io, &store, &path).await?;
    let end = offset
        .checked_add(length)
        .and_then(|end| end.checked_add(FRAME))
        .ok_or_else(bad)?
        .min(size);
    if offset >= end {
        return Err(bad());
    }
    // The bytes, and the bitmaps decoded from them.
    let bytes = usize::try_from(end - offset).map_err(|_| bad())?;
    memory.try_grow(bytes.saturating_mul(2))?;
    let file = FileRef {
        store,
        path,
        size,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    let read = io
        .get_ranges(&file, std::slice::from_ref(&(offset..end)))
        .await?;
    Deletes::read(read.first().ok_or_else(bad)?, length)
}

async fn file_size(
    io: &IoContext,
    store: &krishiv_io::StoreId,
    path: &object_store::path::Path,
) -> Result<u64, KrishivError> {
    match io.head(store, path).await? {
        Some(meta) => Ok(meta.size),
        None => Err(krishiv_common::error::FailedReadFileFileNotExist {
            path: path.to_string(),
        }
        .into()),
    }
}

/// A data file being read.
pub(crate) struct RawFile {
    stream: ScanStream,
    /// The memory of the row selection, as long as the stream has it.
    _selection: Reservation,
}
