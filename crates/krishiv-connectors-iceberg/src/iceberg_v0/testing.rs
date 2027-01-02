// SPDX-License-Identifier: Apache-2.0
//! Test tables for other crates (feature `testing`): a small Iceberg table written into a local
//! directory (or, `write_table_with`, any store a path locator places) by iceberg-rust's in-memory
//! catalog over Krishiv's I/O, with Parquet data files, so a catalog test can serve its metadata and
//! read it back through [`crate::IcebergTableProvider`].

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Struct, Type,
};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::files::{LocalPaths, PathLocator};
use krishiv_io::{FIELD_ID_KEY, IoConfig, IoContext, IoScheduler, StoreId};

use super::storage::{KrishivStorageFactory, StorageRegistration, from_iceberg};

/// A table [`write_table`] wrote.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WrittenTable {
    /// The current metadata file (`file://...`).
    pub metadata_location: String,
    /// That file's document, as a catalog returns it in `loadTable`.
    pub metadata: serde_json::Value,
    /// The table's root (`file://<dir>/db/t`).
    pub location: String,
    /// The snapshot ids, oldest first: the first holds rows 1 and 2, the second adds row 3.
    pub snapshots: Vec<i64>,
}

/// How many [`crate::StorageRegistration`]s the process holds now, those of other tests included.
#[must_use]
pub fn storage_registrations() -> usize {
    super::storage::registrations()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// Writes `db.t (id BIGINT NOT NULL, name STRING)` under `dir` in two appends: `(1, 'a'), (2, 'b')`,
/// then `(3, 'c')`.
///
/// # Errors
/// Any failure of the runtime, the catalog or the writes, as `INTERNAL_ERROR`.
pub fn write_table(dir: &Path) -> Result<WrittenTable, KrishivError> {
    write_table_with(&krishiv_exec::files::file_url(dir), local_paths(dir))
}

/// The locator of local files under `dir`, for [`write_table_with`].
fn local_paths(dir: &Path) -> impl FnOnce(&Arc<IoScheduler>) -> Arc<dyn PathLocator> + use<> {
    let root = dir.to_string_lossy().into_owned();
    move |sched| {
        let id = StoreId::new("file://");
        sched.register_store(
            id.clone(),
            Arc::new(object_store::local::LocalFileSystem::new()),
        );
        Arc::new(LocalPaths::new(id, root))
    }
}

/// Writes `<namespace>.t` under `dir` with the columns and rows of `batch` (`INT`, `BIGINT`,
/// `FLOAT`, `DOUBLE` and `STRING` columns) in one append; the field ids are the column positions
/// from 1. Two tables of one namespace need two directories.
///
/// # Errors
/// As [`write_table`], and for a column of another type.
pub fn write_batch(
    dir: &Path,
    namespace: &str,
    batch: &RecordBatch,
) -> Result<WrittenTable, KrishivError> {
    let fields: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .zip(1..)
        .map(|(f, id)| column(f.name(), f.data_type().clone(), f.is_nullable(), id))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())
        .map_err(|e| internal(format!("a batch: {e}")))?;
    write_batches(
        &krishiv_exec::files::file_url(dir),
        local_paths(dir),
        namespace,
        &[batch],
    )
}

/// [`write_table`]'s table under `warehouse` (a URL such as `s3://bucket/wh`), every byte written
/// through the stores of the locator `paths` builds on the writer's own I/O scheduler (where it
/// registers them): metadata, manifests and the Parquet data files under `<warehouse>/db/t/data/`.
///
/// # Errors
/// As [`write_table`].
pub fn write_table_with(
    warehouse: &str,
    paths: impl FnOnce(&Arc<IoScheduler>) -> Arc<dyn PathLocator>,
) -> Result<WrittenTable, KrishivError> {
    let batches = [
        id_name_batch(&[(1, "a"), (2, "b")])?,
        id_name_batch(&[(3, "c")])?,
    ];
    write_batches(warehouse, paths, "db", &batches)
}

/// `<namespace>.t` under `warehouse` with one append per batch; the batches share one schema, whose
/// fields carry their ids.
fn write_batches(
    warehouse: &str,
    paths: impl FnOnce(&Arc<IoScheduler>) -> Arc<dyn PathLocator>,
    namespace: &str,
    batches: &[RecordBatch],
) -> Result<WrittenTable, KrishivError> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| internal(format!("a runtime: {e}")))?;
    let sched = IoScheduler::with_runtime(IoConfig::default(), rt.handle().clone());
    let paths = paths(&sched);
    let io = sched.context();
    let reg = {
        let _entered = rt.enter();
        StorageRegistration::new(io.clone(), Arc::clone(&paths))
    };
    let files = Files {
        io,
        paths: paths.as_ref(),
    };
    rt.block_on(write(&reg, &files, warehouse, namespace, batches))
}

/// Where [`write`] puts the data files and reads the metadata back from.
struct Files<'a> {
    io: IoContext,
    paths: &'a dyn PathLocator,
}

impl Files<'_> {
    async fn put(&self, url: &str, bytes: Vec<u8>) -> Result<(), KrishivError> {
        let at = self.paths.locate(url)?;
        self.io.put_object(&at.store, &at.path, bytes.into()).await
    }

    async fn get(&self, url: &str) -> Result<Vec<u8>, KrishivError> {
        let at = self.paths.locate(url)?;
        self.io
            .get_object(&at.store, &at.path)
            .await?
            .map(|b| b.to_vec())
            .ok_or_else(|| internal(format!("{url} is missing")))
    }
}

async fn write(
    reg: &StorageRegistration,
    files: &Files<'_>,
    warehouse: &str,
    namespace: &str,
    batches: &[RecordBatch],
) -> Result<WrittenTable, KrishivError> {
    let catalog = iceberg::memory::MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(KrishivStorageFactory {
            name: reg.name().to_owned(),
        }))
        .with_runtime(reg.runtime()?)
        .load(
            "mem",
            [(
                iceberg::memory::MEMORY_CATALOG_WAREHOUSE.to_owned(),
                warehouse.to_owned(),
            )]
            .into(),
        )
        .await
        .map_err(from_iceberg)?;
    let ns = NamespaceIdent::new(namespace.to_owned());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .map_err(from_iceberg)?;
    let schema = iceberg::spec::Schema::builder()
        .with_fields(iceberg_fields(batches)?)
        .build()
        .map_err(from_iceberg)?;
    let mut table = catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("t".to_owned())
                .schema(schema)
                .build(),
        )
        .await
        .map_err(from_iceberg)?;
    let data = format!("{}/data", table.metadata().location().trim_end_matches('/'));
    let mut snapshots = Vec::new();
    for (n, batch) in batches.iter().enumerate() {
        let file = format!("{data}/{n}.parquet");
        let bytes = parquet_bytes(batch)?;
        let size = bytes.len() as u64;
        files.put(&file, bytes).await?;
        let entry = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(file)
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(batch.num_rows() as u64)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .map_err(|e| internal(format!("a data file entry: {e}")))?;
        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(vec![entry])
            .apply(tx)
            .map_err(from_iceberg)?;
        table = tx.commit(&catalog).await.map_err(from_iceberg)?;
        if let Some(s) = table.metadata().current_snapshot() {
            snapshots.push(s.snapshot_id());
        }
    }
    let metadata_location = table
        .metadata_location()
        .ok_or_else(|| internal("the table has no metadata location".to_owned()))?
        .to_owned();
    let text = files.get(&metadata_location).await?;
    let metadata = serde_json::from_slice(&text)
        .map_err(|e| internal(format!("the metadata file's JSON: {e}")))?;
    Ok(WrittenTable {
        metadata_location,
        metadata,
        location: table.metadata().location().to_owned(),
        snapshots,
    })
}

/// The metadata key of a column's comment in the batches given to [`write_batches`].
const DOC_KEY: &str = "comment";

/// A column with its field id.
fn column(name: &str, ty: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, ty, nullable)
        .with_metadata(HashMap::from([(FIELD_ID_KEY.to_owned(), id.to_string())]))
}

/// The Iceberg columns of the first batch.
fn iceberg_fields(batches: &[RecordBatch]) -> Result<Vec<Arc<NestedField>>, KrishivError> {
    let first = batches
        .first()
        .ok_or_else(|| internal("a table needs a batch".to_owned()))?;
    let mut fields = Vec::new();
    for f in first.schema().fields() {
        let ty = match f.data_type() {
            DataType::Int32 => PrimitiveType::Int,
            DataType::Int64 => PrimitiveType::Long,
            DataType::Float32 => PrimitiveType::Float,
            DataType::Float64 => PrimitiveType::Double,
            DataType::Utf8 => PrimitiveType::String,
            other => return Err(internal(format!("a test column of type {other}"))),
        };
        let id = f
            .metadata()
            .get(FIELD_ID_KEY)
            .and_then(|id| id.parse().ok())
            .ok_or_else(|| internal(format!("column {} has no field id", f.name())))?;
        let field = NestedField::new(id, f.name(), Type::Primitive(ty), !f.is_nullable());
        fields.push(Arc::new(match f.metadata().get(DOC_KEY) {
            Some(doc) => field.with_doc(doc),
            None => field,
        }));
    }
    Ok(fields)
}

/// `rows` as a batch of [`write_table`]'s columns.
fn id_name_batch(rows: &[(i64, &str)]) -> Result<RecordBatch, KrishivError> {
    let mut name = column("name", DataType::Utf8, true, 2);
    name.metadata_mut()
        .insert(DOC_KEY.to_owned(), "the name".to_owned());
    let schema = Schema::new(vec![column("id", DataType::Int64, false, 1), name]);
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)));
    let names: ArrayRef = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1)));
    RecordBatch::try_new(Arc::new(schema), vec![ids, names])
        .map_err(|e| internal(format!("a batch: {e}")))
}

/// `batch` as one Parquet file with the table's field ids.
fn parquet_bytes(batch: &RecordBatch) -> Result<Vec<u8>, KrishivError> {
    let mut out = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut out, batch.schema(), None)
        .map_err(|e| internal(format!("a Parquet writer: {e}")))?;
    w.write(batch)
        .map_err(|e| internal(format!("a Parquet write: {e}")))?;
    w.close()
        .map_err(|e| internal(format!("a Parquet close: {e}")))?;
    Ok(out)
}

/// Local I/O for a catalog test that opens [`crate::IcebergTableProvider`]s itself: a scheduler on
/// a runtime of its own with the local file system registered for `file://`.
pub struct LocalIo {
    runtime: tokio::runtime::Runtime,
    sched: Arc<IoScheduler>,
    paths: Arc<LocalPaths>,
}

impl std::fmt::Debug for LocalIo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalIo").finish_non_exhaustive()
    }
}

impl LocalIo {
    /// The I/O of `dir` (relative paths resolve under it).
    ///
    /// # Errors
    /// The runtime cannot start (`INTERNAL_ERROR`).
    pub fn new(dir: &Path) -> Result<Self, KrishivError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| internal(format!("a runtime: {e}")))?;
        let sched = IoScheduler::with_runtime(IoConfig::default(), runtime.handle().clone());
        let id = StoreId::new("file://");
        sched.register_store(
            id.clone(),
            Arc::new(object_store::local::LocalFileSystem::new()),
        );
        let paths = Arc::new(LocalPaths::new(id, dir.to_string_lossy().into_owned()));
        Ok(Self {
            runtime,
            sched,
            paths,
        })
    }

    /// The query I/O.
    #[must_use]
    pub fn io(&self) -> krishiv_io::IoContext {
        self.sched.context()
    }

    /// The path placement.
    #[must_use]
    pub fn paths(&self) -> Arc<dyn krishiv_exec::files::PathLocator> {
        Arc::clone(&self.paths) as Arc<dyn krishiv_exec::files::PathLocator>
    }

    /// The runtime the I/O runs on.
    #[must_use]
    pub fn handle(&self) -> tokio::runtime::Handle {
        self.runtime.handle().clone()
    }
}

/// Why [`apply_commit`] refused a request, as an Iceberg REST server answers it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CommitRefusal {
    /// The HTTP status (409 for a failed requirement, 400 for a refused update).
    pub status: u16,
    /// The `ErrorModel` type.
    pub kind: String,
    /// The `ErrorModel` message (iceberg-rust's text for a refused update).
    pub message: String,
}

impl CommitRefusal {
    /// The `ErrorModel` body of the refusal.
    #[must_use]
    pub fn body(&self) -> String {
        serde_json::json!({
            "error": {"message": self.message, "type": self.kind, "code": self.status}
        })
        .to_string()
    }
}

/// What a fake Iceberg REST server does with the `CommitTableRequest` `body` against the table
/// whose metadata is `current` (read from `current_location`): every requirement checked (a failed
/// one is a 409 `CommitFailedException`), the updates applied through iceberg-rust's metadata
/// builder (a refusal is a 400 with iceberg-rust's text: stale, duplicate snapshot id, ...), and
/// the new metadata written to `next_location` (`file://`). The new metadata document.
///
/// # Errors
/// The refusal as the server answers it; a body or metadata that does not parse, or a write that
/// fails, is a 400 / 500 refusal.
pub fn apply_commit(
    current: &serde_json::Value,
    current_location: &str,
    body: &[u8],
    next_location: &str,
) -> Result<serde_json::Value, CommitRefusal> {
    use iceberg::spec::{TableMetadata, TableMetadataBuilder};
    use iceberg::{TableRequirement, TableUpdate};
    let bad = |status: u16, kind: &str, message: String| CommitRefusal {
        status,
        kind: kind.to_owned(),
        message,
    };
    let request: serde_json::Value = serde_json::from_slice(body)
        .map_err(|e| bad(400, "BadRequestException", format!("not JSON: {e}")))?;
    let requirements: Vec<TableRequirement> =
        serde_json::from_value(request["requirements"].clone())
            .map_err(|e| bad(400, "BadRequestException", format!("requirements: {e}")))?;
    let updates: Vec<TableUpdate> = serde_json::from_value(request["updates"].clone())
        .map_err(|e| bad(400, "BadRequestException", format!("updates: {e}")))?;
    let m: TableMetadata = serde_json::from_value(current.clone())
        .map_err(|e| bad(500, "ServiceFailureException", format!("metadata: {e}")))?;
    for r in &requirements {
        if let Err(e) = r.check(Some(&m)) {
            return Err(bad(
                409,
                "CommitFailedException",
                format!("Requirement failed: {e}"),
            ));
        }
    }
    let mut b = TableMetadataBuilder::new_from_metadata(m, Some(current_location.to_owned()));
    for u in updates {
        b = u
            .apply(b)
            .map_err(|e| bad(400, "BadRequestException", e.message().to_owned()))?;
    }
    let next = b
        .build()
        .map_err(|e| bad(400, "BadRequestException", e.message().to_owned()))?
        .metadata;
    let json = serde_json::to_value(&next)
        .map_err(|e| bad(500, "ServiceFailureException", format!("metadata: {e}")))?;
    let local = krishiv_exec::files::native_path(next_location);
    let text = serde_json::to_vec(&json)
        .map_err(|e| bad(500, "ServiceFailureException", format!("metadata: {e}")))?;
    std::fs::write(&local, text)
        .map_err(|e| bad(500, "ServiceFailureException", format!("write: {e}")))?;
    Ok(json)
}

/// Appends `rows` (`id`, `name`, the [`write_table`] schema) through `provider`'s writer, run to
/// the end by the executor on a runtime of its own: the commit happens when the sink finalizes.
///
/// # Errors
/// The write's or the commit's failure.
pub fn append(
    provider: &dyn krishiv_exec::planner::TableProvider,
    rows: &[(i64, &str)],
) -> Result<(), KrishivError> {
    append_with(provider, rows, None)
}

/// [`append`] with `write_id` on the request (a Delta writer needs one).
///
/// # Errors
/// The write's or the commit's failure.
pub fn append_with(
    provider: &dyn krishiv_exec::planner::TableProvider,
    rows: &[(i64, &str)],
    write_id: Option<&str>,
) -> Result<(), KrishivError> {
    use arrow_array::StringViewArray;

    let schema = provider.scan()?.table_schema();
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)));
    let names: ArrayRef = match schema.field(1).data_type() {
        DataType::Utf8View => Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.1))),
        _ => Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
    };
    let batch = RecordBatch::try_new(schema, vec![ids, names])
        .map_err(|e| internal(format!("a batch: {e}")))?;
    append_batch(provider, batch, &[], write_id)
}

/// Appends `batch`, whose columns need not be the table's, with the write options `options`
/// (`mergeSchema`), as [`append`] does.
///
/// # Errors
/// The write's or the commit's failure.
pub fn append_batch(
    provider: &dyn krishiv_exec::planner::TableProvider,
    batch: RecordBatch,
    options: &[(&str, &str)],
    write_id: Option<&str>,
) -> Result<(), KrishivError> {
    use futures::StreamExt;
    use krishiv_exec::planner::{WriteMode, WriteRequest};
    use krishiv_exec::{
        ExecConfig, ExecutorConfig, QueryContext, QueryId, QueryRunner, TokioExecutor,
        WorkloadClass,
    };
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

    let schema = batch.schema();
    let mut request = WriteRequest::new(WriteMode::Append, "`db`.`t`", Arc::clone(&schema));
    request.write_id = write_id.map(str::to_owned);
    request.options = options
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let sink = provider.writer(&request)?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| internal(format!("a runtime: {e}")))?;
    let root = TreePool::new(&MemoryConfig::default());
    let pool = root.child("append", None);
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool,
    );
    let runner = QueryRunner::new(TokioExecutor::new(&ExecutorConfig::default())?);
    let node = Arc::new(Write {
        input: Arc::new(krishiv_exec::testing::Scan(
            krishiv_exec::testing::Batches::new(
                schema,
                vec![krishiv_types::batch::Batch::new(batch)],
            ),
        )),
        sink,
    });
    rt.block_on(async {
        let mut stream = runner.execute(node, Arc::clone(&query)).await?;
        let mut result = Ok(());
        while let Some(b) = stream.next().await {
            if let Err(e) = b {
                result = Err(e);
            }
        }
        query.finished().await;
        result
    })
}

/// `input` written through `sink`.
struct Write {
    input: Arc<dyn krishiv_exec::ExecNode>,
    sink: Arc<dyn krishiv_exec::Sink>,
}

impl std::fmt::Debug for Write {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Write")
    }
}

impl krishiv_exec::ExecNode for Write {
    fn build_pipelines(
        self: Arc<Self>,
        b: &mut krishiv_exec::PipelineBuilder,
    ) -> krishiv_exec::Result<()> {
        let sink = b.child_pipeline(Arc::clone(&self.sink), Arc::clone(&self.input))?;
        b.set_breaker_source(Arc::new(Nothing), sink)?;
        Ok(())
    }
}

/// The source side of the write node: no rows.
struct Nothing;

impl krishiv_exec::Source for Nothing {
    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::new(Schema::empty())
    }
    fn global_state(
        &self,
        _ctx: &krishiv_exec::TaskContext,
    ) -> krishiv_exec::Result<krishiv_exec::GlobalState> {
        Ok(Arc::new(()))
    }
    fn max_parallelism(&self, _global: &krishiv_exec::GlobalState) -> usize {
        1
    }
    fn local_state(
        &self,
        _ctx: &krishiv_exec::TaskContext,
        _global: &krishiv_exec::GlobalState,
    ) -> krishiv_exec::Result<krishiv_exec::LocalState> {
        Ok(Box::new(()))
    }
    fn get_data<'a>(
        &'a self,
        _local: &'a mut krishiv_exec::LocalState,
        _global: &'a krishiv_exec::GlobalState,
    ) -> futures::future::BoxFuture<'a, krishiv_exec::Result<Option<krishiv_types::batch::Batch>>>
    {
        Box::pin(std::future::ready(Ok(None)))
    }
}

/// A live data file of a table's current snapshot.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LiveFile {
    /// Where it is (`file://...`).
    pub location: String,
    /// The table sort order its manifest entry claims, `0` for none.
    pub sort_order_id: i32,
    /// Its first column, an `int`, in file order.
    pub rows: Vec<Option<i32>>,
}

/// The live data files of the local table whose metadata document is `metadata`, with the first
/// column of each (deletes are not applied).
///
/// # Errors
/// A document, manifest or data file that does not read, or a first column that is no `int`.
pub fn live_files(metadata: &serde_json::Value) -> Result<Vec<LiveFile>, KrishivError> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    let metadata: iceberg::spec::TableMetadata = serde_json::from_value(metadata.clone())
        .map_err(|e| internal(format!("the metadata: {e}")))?;
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(Vec::new());
    };
    let read = |url: &str| {
        std::fs::read(krishiv_exec::files::native_path(url))
            .map_err(|e| internal(format!("{url}: {e}")))
    };
    let list = iceberg::spec::ManifestList::parse_with_version(
        &read(snapshot.manifest_list())?,
        metadata.format_version(),
    )
    .map_err(from_iceberg)?;
    let mut out = Vec::new();
    for file in list.entries() {
        let manifest = iceberg::spec::Manifest::parse_avro(&read(&file.manifest_path)?)
            .map_err(from_iceberg)?;
        for entry in manifest.entries().iter().filter(|e| {
            e.is_alive() && e.data_file().content_type() == iceberg::spec::DataContentType::Data
        }) {
            let location = entry.data_file().file_path().to_owned();
            let batches = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                bytes::Bytes::from(read(&location)?),
            )
            .and_then(parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::build)
            .map_err(|e| internal(format!("{location}: {e}")))?;
            let mut rows = Vec::new();
            for batch in batches {
                let batch = batch.map_err(|e| internal(format!("{location}: {e}")))?;
                let ids = batch
                    .column(0)
                    .as_primitive_opt::<Int32Type>()
                    .ok_or_else(|| internal(format!("{location}: the first column is no int")))?;
                rows.extend(ids.iter());
            }
            out.push(LiveFile {
                location,
                sort_order_id: entry.data_file().sort_order_id().unwrap_or(0),
                rows,
            });
        }
    }
    Ok(out)
}

/// The JSON of a metadata file's bytes, gzip or plain.
///
/// # Errors
/// An internal error when the bytes do not decompress or are not JSON.
pub fn metadata_json(bytes: &[u8]) -> Result<serde_json::Value, KrishivError> {
    let json = super::maintenance::expire::gunzipped(bytes, 1 << 26)
        .map_err(|e| internal(e.to_string()))?;
    serde_json::from_slice(json.as_deref().unwrap_or(bytes)).map_err(|e| internal(e.to_string()))
}
