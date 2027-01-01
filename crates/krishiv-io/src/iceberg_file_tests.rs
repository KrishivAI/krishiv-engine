// SPDX-License-Identifier: Apache-2.0
//! Shared by the tests of the Iceberg Avro and ORC writers: the files Iceberg's Java writer wrote
//! (`tests/fixtures/iceberg-1.12.0/file-formats/`), and reading a file as an Iceberg table's.

use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{FixedSizeBinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::io::{ByteRange, FileRef, IoConfig, IoContext, IoScheduler, StoreId};
use crate::parquet::ParquetFormat;
use crate::request::{FieldMapping, ScanRequest, WithoutFieldIds};
use crate::{
    FileFormat, FormatOptions, IcebergFiles, MetadataNeeds, ScanOptions, ScanStream, TableFileKind,
};

pub(crate) struct Env {
    pub(crate) rt: tokio::runtime::Runtime,
    pub(crate) io: IoContext,
    pub(crate) store: Arc<InMemory>,
}

pub(crate) const STORE: &str = "memory://iceberg-files";

impl Env {
    pub(crate) fn new() -> Self {
        let store = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(
            StoreId::new(STORE),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        Self {
            rt: tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap(),
            io: sched.context(),
            store,
        }
    }

    /// The schema and the rows of the file `bytes`, read as an Iceberg table's.
    pub(crate) fn read(
        &self,
        kind: TableFileKind,
        name: &str,
        bytes: Vec<u8>,
    ) -> (SchemaRef, RecordBatch) {
        let format = IcebergFiles::all(kind, Arc::new(ParquetFormat));
        let o = FormatOptions::defaults(ParquetFormat.options());
        self.rt.block_on(async {
            let path = Path::from(name);
            self.store.put(&path, bytes.into()).await.unwrap();
            let meta = self.store.head(&path).await.unwrap();
            let file = FileRef::from_meta(StoreId::new(STORE), &meta);
            let m = self
                .io
                .read_metadata(format.as_ref(), &file, MetadataNeeds::default(), &o)
                .await
                .unwrap();
            let schema = m.schema();
            let mut req = ScanRequest::all(Arc::clone(&schema));
            req.mapping = FieldMapping::FieldIdOr(WithoutFieldIds::Position);
            let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
            let id = pool.register("scan", None);
            let mut s = ScanStream::open(
                &self.io,
                format.as_ref(),
                file.clone(),
                ByteRange::whole(file.size),
                &req,
                &o,
                Reservation::new(pool, id),
                ScanOptions::default(),
            )
            .await
            .unwrap();
            let mut out = Vec::new();
            while let Some(b) = s.next_batch().await.unwrap() {
                out.push(b);
            }
            let rows = arrow_select::concat::concat_batches(&out[0].schema(), &out).unwrap();
            (schema, rows)
        })
    }
}

/// The Avro or ORC files under `folder` of the golden table `name`.
pub(crate) fn golden(name: &str, folder: &str) -> Vec<Vec<u8>> {
    fn walk(dir: &FsPath, out: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                walk(&p, out);
            } else if p.extension().is_some_and(|x| x == "avro" || x == "orc") {
                out.push(p);
            }
        }
    }
    let dir = FsPath::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0/file-formats/wh/db")
        .join(name)
        .join(folder);
    let mut files = Vec::new();
    walk(&dir, &mut files);
    assert!(!files.is_empty(), "{}", dir.display());
    files.sort();
    files.iter().map(|p| std::fs::read(p).unwrap()).collect()
}

/// The rows of `avro_uuid_fixed` and `orc_uuid_fixed` with the types a table's writer gives them: a
/// file's own schema reads its `fixed` as binary and does not mark its `uuid`.
pub(crate) fn uuid_fixed_as_written(
    schema: &SchemaRef,
    rows: &RecordBatch,
) -> (SchemaRef, RecordBatch) {
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut columns = rows.columns().to_vec();
    let mut marked = fields[1].metadata().clone();
    marked.insert(
        crate::ARROW_EXTENSION_KEY.to_owned(),
        crate::UUID_EXTENSION.to_owned(),
    );
    fields[1].set_metadata(marked);
    fields[2].set_data_type(DataType::FixedSizeBinary(4));
    let fixed =
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(columns[2].as_binary_view().iter(), 4)
            .unwrap();
    columns[2] = Arc::new(fixed);
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let rows = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    (schema, rows)
}
