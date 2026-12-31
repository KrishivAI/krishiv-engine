// SPDX-License-Identifier: Apache-2.0
//! The `position_deletes` metadata table: one row per deleted position of a
//! snapshot's live position delete files and deletion vectors.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::spec::{
    FormatVersion, NestedField, NestedFieldRef, PrimitiveType, Schema, StructType, TableMetadata,
    Type,
};
use krishiv_common::error::KrishivError;
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{
    ByteRange, ColumnPath, FieldMapping, FileFormat as _, FormatOptions, IoContext, ScanOptions,
    ScanRequest, ScanStream,
};
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};

use super::deletes::{DELETE_FILE_CONCURRENCY, read_dv};
use super::lazy::{Locate, locate_in};
use super::metadata_files::{Entry, Layout};
use super::metadata_tables::{Value, optional, record_batch, required, schema, unsupported};
use super::table::IcebergTable;
use crate::plan::deletes::invalid;
use crate::plan::{ContentFile, ContentKind, FileFormatKind};

/// What a row is charged besides its two paths: its values and their vectors.
const ROW_BYTES: usize = 256;

/// The rows of one delete file, and the reservation paying for them.
type FileRows = (Vec<Vec<Value>>, Reservation);

impl IcebergTable {
    /// The rows of `position_deletes` over `entries`, in manifest order and,
    /// within a file, in the file's order. `pool` pays for the rows while they
    /// are built.
    pub(super) async fn position_deletes(
        &self,
        layout: &Layout,
        entries: &[Entry],
        schema: &Schema,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<RecordBatch, KrishivError> {
        let v3 = self.table.metadata().format_version() >= FormatVersion::V3;
        let mem = ConsumerHandle::register(Arc::clone(pool), "iceberg deletes", None);
        let locate = locate_in(&self.registered);
        let reads: Vec<_> = entries
            .iter()
            .filter(|e| e.is_live() && e.file.content == ContentKind::PositionDeletes)
            .map(|e| file_rows(&self.registered.io, &locate, &mem, layout, &e.file, v3))
            .collect();
        let files: Vec<FileRows> = stream::iter(reads)
            .buffered(DELETE_FILE_CONCURRENCY)
            .try_collect()
            .await?;
        // The reservations live until the batch is built.
        let (rows, _charges): (Vec<_>, Vec<_>) = files.into_iter().unzip();
        record_batch(schema, rows.into_iter().flatten().collect())
    }
}

/// Java's `PositionDeletesTable` schema: the reserved ids of the metadata
/// columns, `row` as the table's current row, and `partition` only for a table
/// that is or was partitioned.
pub(super) fn position_deletes_schema(
    metadata: &TableMetadata,
    layout: &Layout,
) -> Result<Schema, KrishivError> {
    let row = Type::Struct(metadata.current_schema().as_struct().clone());
    let mut fields: Vec<NestedFieldRef> = vec![
        required(2_147_483_546, "file_path", PrimitiveType::String),
        required(2_147_483_545, "pos", PrimitiveType::Long),
        NestedField::optional(2_147_483_544, "row", row).into(),
    ];
    if !layout.partition.is_empty() {
        let ids = unused_ids(metadata);
        let partition = layout
            .partition
            .iter()
            .zip(ids)
            .map(|(column, id)| optional(id, &column.name, column.r#type.clone()))
            .collect();
        let partition = Type::Struct(StructType::new(partition));
        fields.push(NestedField::required(2_147_483_642, "partition", partition).into());
    }
    fields.push(required(2_147_483_643, "spec_id", PrimitiveType::Int));
    fields.push(required(
        2_147_483_646,
        "delete_file_path",
        PrimitiveType::String,
    ));
    if metadata.format_version() >= FormatVersion::V3 {
        fields.push(optional(
            2_147_483_641,
            "content_offset",
            PrimitiveType::Long,
        ));
        fields.push(optional(
            2_147_483_640,
            "content_size_in_bytes",
            PrimitiveType::Long,
        ));
    }
    schema(fields)
}

/// The positive field ids no schema of the table uses, nested ones included.
/// The partition fields take them, as their own ids could be those of the
/// columns inside `row`.
fn unused_ids(metadata: &TableMetadata) -> impl Iterator<Item = i32> + '_ {
    (1..).filter(|id| {
        !metadata
            .schemas_iter()
            .any(|s| s.field_by_id(*id).is_some())
    })
}

/// The rows of the delete file `f`. A path the caller may not learn is refused by `locate` before any error can name it.
async fn file_rows(
    io: &IoContext,
    locate: &Locate,
    mem: &Arc<ConsumerHandle>,
    layout: &Layout,
    f: &ContentFile,
    v3: bool,
) -> Result<FileRows, KrishivError> {
    locate(&f.path)?;
    let mut tail = Vec::with_capacity(6);
    if !layout.partition.is_empty() {
        tail.push(Value::Struct(layout.partition_values(f)?));
    }
    tail.push(Value::int(f.spec_id));
    tail.push(Value::text(&f.path));
    if v3 {
        tail.push(Value::opt(f.content_offset, Value::long));
        tail.push(Value::opt(f.content_size_in_bytes, Value::long));
    }
    let row = |path: &str, pos: i64| {
        let mut row = vec![Value::text(path), Value::long(pos), Value::NULL];
        row.extend(tail.iter().cloned());
        row
    };
    let mut charge = mem.reservation();
    let mut rows = Vec::new();
    if f.format == FileFormatKind::Puffin {
        let Some(path) = f.referenced_data_file.as_deref() else {
            return Err(invalid(format!(
                "Deletion vector {} names no data file",
                f.path
            )));
        };
        let (positions, _held) = read_dv(io, &**locate, mem, f).await?;
        let count = usize::try_from(positions.len()).unwrap_or(usize::MAX);
        charge
            .grow(count.saturating_mul(row_bytes(f, path.len())))
            .await?;
        for pos in &positions {
            let pos = i64::try_from(pos).map_err(|_| {
                invalid(format!(
                    "Deletion vector {} holds the invalid position {pos}",
                    f.path
                ))
            })?;
            rows.push(row(path, pos));
        }
        return Ok((rows, charge));
    }
    let mut stream = open_parquet(io, locate, mem, f).await?;
    while let Some(batch) = stream.next_batch().await? {
        let broken = |what: &str| {
            invalid(format!(
                "Cannot read position delete file {}: {what}",
                f.path
            ))
        };
        let paths = batch
            .column(0)
            .as_string_opt::<i32>()
            .ok_or_else(|| broken("file_path is not a string"))?;
        let positions = batch
            .column(1)
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| broken("pos is not a long"))?;
        if paths.null_count() > 0 || positions.null_count() > 0 {
            return Err(broken("a null position"));
        }
        let bytes = paths
            .value_data()
            .len()
            .saturating_add(paths.len().saturating_mul(row_bytes(f, 0)));
        charge.grow(bytes).await?;
        rows.extend(
            paths
                .iter()
                .flatten()
                .zip(positions.values())
                .map(|(path, pos)| row(path, *pos)),
        );
    }
    Ok((rows, charge))
}

/// The estimated memory of a row of `f` whose data file path has `path` bytes.
fn row_bytes(f: &ContentFile, path: usize) -> usize {
    ROW_BYTES.saturating_add(f.path.len()).saturating_add(path)
}

/// Opens the two position columns of the Parquet delete file `f`. A file that
/// also stores the deleted rows is refused: its `row` would read as null.
async fn open_parquet(
    io: &IoContext,
    locate: &Locate,
    mem: &Arc<ConsumerHandle>,
    f: &ContentFile,
) -> Result<ScanStream, KrishivError> {
    if f.format != FileFormatKind::Parquet {
        return Err(unsupported(format!(
            "reading Iceberg {:?} position delete files ({})",
            f.format, f.path
        )));
    }
    let mut file = locate(&f.path)?;
    file.size = f.size;
    let options = FormatOptions::defaults(ParquetFormat.options());
    let stored = ParquetFormat
        .infer_schema(io, std::slice::from_ref(&file), &options)
        .await
        .map_err(|e| e.into_error(&file.display_path()))?;
    if stored.fields().iter().any(|c| c.name() == "row") {
        return Err(unsupported(format!(
            "the deleted rows stored in the Iceberg position delete file {}",
            f.path
        )));
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("file_path", DataType::Utf8, true),
        Field::new("pos", DataType::Int64, true),
    ]));
    let mut request = ScanRequest::new(
        schema,
        vec![ColumnPath::new("file_path"), ColumnPath::new("pos")],
    );
    request.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    let range = ByteRange::whole(file.size);
    ScanStream::open(
        io,
        &ParquetFormat,
        file,
        range,
        &request,
        &options,
        mem.reservation(),
        ScanOptions::default(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use krishiv_memory::{MemoryConfig, TreePool};

    use super::super::metadata_tables::MetadataTableKind;
    use super::super::metadata_tables_tests::open;
    use super::*;

    /// A malformed delete file at a path the caller may not learn fails with the locator's refusal, not with a text
    /// that names the file.
    #[test]
    fn a_refused_path_is_in_no_error() {
        let oracle = open("part");
        let table = &oracle.table;
        let layout = Layout::new(table.table.metadata()).unwrap();
        let pool = TreePool::new(&MemoryConfig::default()).child("test", None);
        let mem = ConsumerHandle::register(pool, "test", None);
        let refuse: Locate = Arc::new(|_| Err(invalid("refused".to_owned())));
        let mut seen = 0;
        oracle.rt.block_on(async {
            let manifests = table
                .manifests_of(MetadataTableKind::PositionDeletes, None)
                .await;
            for manifest in manifests.unwrap() {
                for mut entry in table.manifest_entries(&manifest).await.unwrap() {
                    entry.file.referenced_data_file = None;
                    for format in [
                        FileFormatKind::Puffin,
                        FileFormatKind::Avro,
                        FileFormatKind::Parquet,
                    ] {
                        entry.file.format = format;
                        let read = file_rows(
                            &table.registered.io,
                            &refuse,
                            &mem,
                            &layout,
                            &entry.file,
                            false,
                        );
                        let Err(e) = read.await else {
                            panic!("{format:?} was read")
                        };
                        let text = e.to_string();
                        assert!(
                            text.contains("refused") && !text.contains(&entry.file.path),
                            "{text}"
                        );
                        seen += 1;
                    }
                }
            }
        });
        assert!(seen > 0);
    }
}
