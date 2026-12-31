// SPDX-License-Identifier: Apache-2.0
//! The Avro files Iceberg's Java writer wrote (`tests/fixtures/iceberg-1.12.0/file-formats/`), written
//! again by [`iceberg_avro_encoder`]: the same header schema, and the same rows read back.

use std::collections::HashMap;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{Fields, Schema};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::*;
use crate::io::{ByteRange, FileRef, IoConfig, IoContext, IoScheduler, StoreId};
use crate::parquet::ParquetFormat;
use crate::request::{FieldMapping, ScanRequest, WithoutFieldIds};
use crate::{
    FileFormat, FormatOptions, IcebergFiles, MetadataNeeds, ScanOptions, ScanStream, TableFileKind,
};

struct Env {
    rt: tokio::runtime::Runtime,
    io: IoContext,
    store: Arc<InMemory>,
}

const STORE: &str = "memory://iceberg-avro";

impl Env {
    fn new() -> Self {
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
    fn read(&self, name: &str, bytes: Vec<u8>) -> (SchemaRef, RecordBatch) {
        let format = IcebergFiles::all(TableFileKind::Avro, Arc::new(ParquetFormat));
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

fn encode(
    schema: &SchemaRef,
    rows: &RecordBatch,
    codec: IcebergAvroCodec,
    properties: &[(&str, &str)],
) -> Vec<u8> {
    let mut e = iceberg_avro_encoder(schema, codec, properties, "seed").unwrap();
    let mut out = Vec::new();
    e.write(rows).unwrap();
    while let Some(b) = e.take_bytes() {
        out.extend_from_slice(&b);
    }
    let done = e.finish().unwrap();
    out.extend_from_slice(&done.tail);
    assert_eq!(
        done.statistics.rows.exact(),
        Some(&(rows.num_rows() as u64))
    );
    out
}

/// The metadata of an Avro file's header.
fn header(bytes: &[u8]) -> HashMap<String, Vec<u8>> {
    fn long(b: &mut &[u8]) -> i64 {
        let (mut n, mut shift) = (0_u64, 0);
        loop {
            let c = b[0];
            *b = &b[1..];
            n |= u64::from(c & 127) << shift;
            shift += 7;
            if c < 128 {
                return (n >> 1) as i64 ^ -((n & 1) as i64);
            }
        }
    }
    fn text(b: &mut &[u8]) -> Vec<u8> {
        let n = usize::try_from(long(b)).unwrap();
        let (v, rest) = b.split_at(n);
        *b = rest;
        v.to_vec()
    }
    let mut b = &bytes[4..];
    let mut out = HashMap::new();
    loop {
        let n = long(&mut b);
        if n == 0 {
            return out;
        }
        for _ in 0..n {
            let k = String::from_utf8(text(&mut b)).unwrap();
            let v = text(&mut b);
            out.insert(k, v);
        }
    }
}

fn header_schema(bytes: &[u8]) -> J {
    serde_json::from_slice(&header(bytes)["avro.schema"]).unwrap()
}

/// The Avro or ORC files under `folder` of the golden table `name`.
fn golden(name: &str, folder: &str) -> Vec<Vec<u8>> {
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

const DEFAULT: IcebergAvroCodec = IcebergAvroCodec::Gzip(9);

/// The rows of `avro_uuid_fixed` with the types a table's writer gives them: a
/// file's own schema reads its `fixed` as binary and does not mark its `uuid`.
fn uuid_fixed_as_written(schema: &SchemaRef, rows: &RecordBatch) -> (SchemaRef, RecordBatch) {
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

#[test]
fn files_have_the_schema_java_writes_and_read_back() {
    let env = Env::new();
    for table in [
        "avro_types",
        "avro_nested",
        "avro_uuid_fixed",
        "avro_blocks",
    ] {
        for java in golden(table, "data") {
            let (schema, rows) = env.read("java.avro", java.clone());
            assert!(rows.num_rows() > 0, "{table}");
            let (as_written, values) = if table == "avro_uuid_fixed" {
                uuid_fixed_as_written(&schema, &rows)
            } else {
                (Arc::clone(&schema), rows.clone())
            };
            let ours = encode(&as_written, &values, DEFAULT, &[]);
            assert_eq!(header_schema(&ours), header_schema(&java), "{table}");
            let (schema_again, rows_again) = env.read("ours.avro", ours);
            assert_eq!(schema_again, schema, "{table}");
            assert_eq!(rows_again, rows, "{table}");
        }
    }
}

#[test]
fn a_position_delete_file_has_the_schema_java_writes() {
    let env = Env::new();
    for java in golden("avro_pos_deletes", "data") {
        let h = header(&java);
        if !h.contains_key("delete-type") {
            continue;
        }
        let (schema, rows) = env.read("java.avro", java.clone());
        let ours = encode(&schema, &rows, DEFAULT, &[("delete-type", "position")]);
        assert_eq!(header(&ours)["delete-type"], h["delete-type"]);
        assert_eq!(header_schema(&ours), header_schema(&java));
        return;
    }
    panic!("no delete file");
}

/// A column's comment is the field's `doc`, at the top and in a struct.
#[test]
fn comments_are_docs() {
    let doc = |f: Field, id: i32, text: &str| {
        f.with_metadata(HashMap::from([
            (FIELD_ID_KEY.to_owned(), id.to_string()),
            (crate::COLUMN_DOC_KEY.to_owned(), text.to_owned()),
        ]))
    };
    let inner: Fields = vec![doc(Field::new("x", DataType::Int64, true), 2, "inner")].into();
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        doc(Field::new("s", DataType::Struct(inner), false), 1, "outer"),
        with_id(Field::new("n", DataType::Int64, false), 3),
    ]));
    let j = schema_json(&schema).unwrap();
    assert_eq!(j["fields"][0]["doc"], "outer");
    assert_eq!(j["fields"][0]["type"]["fields"][0]["doc"], "inner");
    assert!(j["fields"][1].get("doc").is_none(), "{j}");
}

/// Rows by position, as row-level writes read them: the same rows as a whole
/// scan gives, from only the blocks or stripes that hold them.
#[test]
fn rows_are_taken_by_position() {
    let env = Env::new();
    let o = FormatOptions::defaults(ParquetFormat.options());
    for (table, kind) in [
        ("avro_blocks", TableFileKind::Avro),
        ("orc_blocks", TableFileKind::Orc),
    ] {
        let format = IcebergFiles::all(kind, Arc::new(ParquetFormat));
        env.rt.block_on(async {
            let path = Path::from(table);
            let bytes = golden(table, "data").remove(0);
            env.store.put(&path, bytes.into()).await.unwrap();
            let meta = env.store.head(&path).await.unwrap();
            let file = FileRef::from_meta(StoreId::new(STORE), &meta);
            let m = env
                .io
                .read_metadata(format.as_ref(), &file, MetadataNeeds::default(), &o)
                .await
                .unwrap();
            let split = ByteRange::whole(file.size);
            let mut req = ScanRequest::all(m.schema());
            let all = format.plan_units(m.as_ref(), &split, &req).unwrap().units;
            assert!(all.len() > 1, "{table}: {} units", all.len());
            let last = all.last().unwrap();
            let rows = [last.first_row, last.first_row + last.rows - 1];
            req.selection = Some(crate::RowSelection::from_ranges(
                rows.iter().map(|r| *r..r + 1),
            ));
            let plan = format.plan_units(m.as_ref(), &split, &req).unwrap();
            assert_eq!((plan.units.len(), plan.owned), (1, all.len()), "{table}");

            let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
            let id = pool.register("take", None);
            let take = crate::TakeRequest::new(
                file,
                m.schema(),
                req.projection.clone(),
                FieldMapping::FieldIdOr(WithoutFieldIds::Position),
                rows.to_vec(),
            );
            let mem = Reservation::new(pool, id);
            let mut s = crate::take(
                format.as_ref(),
                &env.io,
                take,
                &o,
                mem,
                ScanOptions::default(),
            )
            .await
            .unwrap();
            let mut got = 0;
            // The stream itself checks each position.
            while let Some(b) = s.next_batch().await.unwrap() {
                got += b.num_rows();
            }
            assert_eq!(got, if last.rows == 1 { 1 } else { 2 }, "{table}");
        });
    }
}

#[test]
fn every_codec_reads_back() {
    let env = Env::new();
    let (schema, rows) = env.read("java.avro", golden("avro_types", "data").remove(0));
    for (codec, name) in [
        (IcebergAvroCodec::Uncompressed, "null"),
        (IcebergAvroCodec::Snappy, "snappy"),
        (IcebergAvroCodec::Gzip(0), "deflate"),
        (IcebergAvroCodec::Gzip(9), "deflate"),
        (IcebergAvroCodec::Zstd(1), "zstandard"),
        (IcebergAvroCodec::Zstd(19), "zstandard"),
    ] {
        let bytes = encode(&schema, &rows, codec, &[]);
        assert_eq!(header(&bytes)["avro.codec"], name.as_bytes(), "{codec:?}");
        assert_eq!(env.read("codec.avro", bytes).1, rows, "{codec:?}");
    }
}

fn with_id(f: Field, id: i32) -> Field {
    f.with_metadata(HashMap::from([(FIELD_ID_KEY.to_owned(), id.to_string())]))
}

/// Names Avro does not allow are spelled its way and read back as they were, at the top and in a struct.
#[test]
fn names_avro_does_not_allow() {
    let inner: Fields = vec![with_id(Field::new("a b", DataType::Utf8, true), 3)].into();
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        with_id(Field::new("1x", DataType::Int64, false), 1),
        with_id(Field::new("s-t", DataType::Struct(inner.clone()), true), 2),
    ]));
    let texts: ArrayRef = Arc::new(StringArray::from(vec![Some("p"), None]));
    let rows = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StructArray::new(inner, vec![texts], None)),
        ],
    )
    .unwrap();
    let bytes = encode(&schema, &rows, DEFAULT, &[]);
    let j = header_schema(&bytes);
    assert_eq!(j["fields"][0]["name"], "_1x");
    assert_eq!(j["fields"][0][FIELD_NAME], "1x");
    assert_eq!(j["fields"][1]["name"], "s_x2Dt");
    let inner = &j["fields"][1]["type"][1]["fields"][0];
    assert_eq!(
        (&inner["name"], &inner[FIELD_NAME]),
        (&json!("a_x20b"), &json!("a b"))
    );
    let (_, again) = Env::new().read("names.avro", bytes);
    assert_eq!(again.num_rows(), 2);
    let ids: &Int64Array = again.column(0).as_any().downcast_ref().unwrap();
    assert_eq!(ids.values(), &[1, 2]);
}

#[test]
fn a_decimal_has_the_fewest_bytes() {
    // Java's `TypeUtil.REQUIRED_LENGTH`: the bytes of each precision from 1.
    let want = [
        1, 1, 2, 2, 3, 3, 4, 4, 4, 5, 5, 6, 6, 6, 7, 7, 8, 8, 9, 9, 9, 10, 10, 11, 11, 11, 12, 12,
        13, 13, 13, 14, 14, 15, 15, 16, 16, 16,
    ];
    let got: Vec<i32> = (1..=38).map(decimal_bytes).collect();
    assert_eq!(got, want);
}

fn refusal(field: Field) -> ErrorClass {
    let schema: SchemaRef = Arc::new(Schema::new(vec![field]));
    let e: KrishivError = iceberg_avro_encoder(&schema, DEFAULT, &[], "s")
        .err()
        .expect("refused");
    e.error_class()
}

#[test]
fn columns_that_cannot_be_written_are_refused() {
    let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
    assert_eq!(
        refusal(with_id(Field::new("n", nanos, true), 1)),
        ErrorClass::KrishivUnsupportedFeature
    );
    let variant = krishiv_types::DataType::Variant.to_arrow();
    assert_eq!(
        refusal(with_id(Field::new("v", variant, true), 1)),
        ErrorClass::KrishivUnsupportedFeature
    );
    assert_eq!(
        refusal(Field::new("no_id", DataType::Int64, true)),
        ErrorClass::InternalError
    );
}
