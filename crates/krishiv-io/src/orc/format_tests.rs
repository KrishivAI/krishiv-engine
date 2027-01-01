// SPDX-License-Identifier: Apache-2.0
//! The ORC format's tests: metadata, the engine-type schema, scans through `ScanStream`, splits
//! by stripe midpoint, selections, `_metadata.row_index`, row-count-only scans and corrupt tails.
//!
//! Files: two Apache ORC examples (`tests/fixtures/orc/apache-orc/`). Spark's own reading is
//! checked by `spark_tests.rs` (Spark 4.2.0 files).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use krishiv_common::error::KrishivError;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::format::OrcFormat;
use crate::format::FileFormat;
use crate::io::{ByteRange, FileRef, IoConfig, IoContext, IoScheduler, StoreId};
use crate::options::FormatOptions;
use crate::request::{ColumnPath, ROW_INDEX_COLUMN, ScanRequest};
use crate::{MetadataNeeds, RowSelection, ScanOptions, ScanStream};

const TEST1: &[u8] =
    include_bytes!("../../../../tests/fixtures/orc/apache-orc/TestOrcFile.test1.orc");
const STRIPES: &[u8] = include_bytes!(
    "../../../../tests/fixtures/orc/apache-orc/TestOrcFile.testStripeLevelStats.orc"
);

const STORE: &str = "memory://orc";

pub(super) struct Env {
    rt: tokio::runtime::Runtime,
    io: IoContext,
    store: Arc<InMemory>,
}

impl Env {
    pub(super) fn new() -> Self {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let store = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(
            StoreId::new(STORE),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        Self {
            rt,
            io: sched.context(),
            store,
        }
    }

    pub(super) fn put(&self, name: &str, bytes: &[u8]) -> FileRef {
        self.rt.block_on(async {
            let path = Path::from(name);
            object_store::ObjectStoreExt::put(self.store.as_ref(), &path, bytes.to_vec().into())
                .await
                .unwrap();
            let meta = object_store::ObjectStoreExt::head(self.store.as_ref(), &path)
                .await
                .unwrap();
            FileRef::from_meta(StoreId::new(STORE), &meta)
        })
    }

    fn options() -> FormatOptions {
        OrcFormat
            .options()
            .parse(
                &std::collections::BTreeMap::new(),
                &krishiv_common::config::Config::new(),
            )
            .unwrap()
            .0
    }

    pub(super) fn metadata(
        &self,
        file: &FileRef,
    ) -> Result<Arc<dyn crate::FileMetadata>, KrishivError> {
        self.rt.block_on(self.io.read_metadata(
            &OrcFormat,
            file,
            MetadataNeeds::default(),
            &Self::options(),
        ))
    }

    pub(super) fn scan_split(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        split: ByteRange,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        self.rt.block_on(async {
            let pool: Arc<dyn krishiv_memory::MemoryPool> =
                krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
            let id = pool.register("scan", None);
            let mut s = ScanStream::open(
                &self.io,
                &OrcFormat,
                file.clone(),
                split,
                req,
                &Self::options(),
                krishiv_memory::Reservation::new(pool, id),
                ScanOptions::default(),
            )
            .await?;
            let mut out = Vec::new();
            while let Some(b) = s.next_batch().await? {
                out.push(b);
            }
            Ok(out)
        })
    }

    pub(super) fn scan(&self, file: &FileRef, req: &ScanRequest) -> Vec<RecordBatch> {
        self.scan_split(file, req, ByteRange::whole(file.size))
            .unwrap()
    }
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

fn row_indexes(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column_by_name(ROW_INDEX_COLUMN).unwrap();
            c.as_primitive::<Int64Type>().values().to_vec()
        })
        .collect()
}

fn with_row_index(schema: SchemaRef, projection: Vec<ColumnPath>) -> ScanRequest {
    let mut req = ScanRequest::new(schema, projection);
    req.metadata_cols.row_index = true;
    req
}

#[test]
fn test1_schema_is_in_engine_types() {
    let env = Env::new();
    let file = env.put("test1.orc", TEST1);
    let m = env.metadata(&file).unwrap();
    let schema = m.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        [
            "boolean1", "byte1", "short1", "int1", "long1", "float1", "double1", "bytes1",
            "string1", "middle", "list", "map"
        ]
    );
    let ty = |name: &str| schema.field_with_name(name).unwrap().data_type().clone();
    assert_eq!(ty("boolean1"), DataType::Boolean);
    assert_eq!(ty("byte1"), DataType::Int8);
    assert_eq!(ty("short1"), DataType::Int16);
    assert_eq!(ty("int1"), DataType::Int32);
    assert_eq!(ty("long1"), DataType::Int64);
    assert_eq!(ty("float1"), DataType::Float32);
    assert_eq!(ty("double1"), DataType::Float64);
    assert_eq!(ty("bytes1"), DataType::BinaryView);
    assert_eq!(ty("string1"), DataType::Utf8View);
    assert!(matches!(ty("middle"), DataType::Struct(_)));
    assert!(matches!(ty("list"), DataType::List(_)));
    assert!(matches!(ty("map"), DataType::Map(_, _)));
    assert_eq!(m.statistics().rows.exact(), Some(&2));
}

#[test]
fn test1_reads_every_column() {
    let env = Env::new();
    let file = env.put("test1.orc", TEST1);
    let schema = env.metadata(&file).unwrap().schema();
    let batches = env.scan(&file, &ScanRequest::all(Arc::clone(&schema)));
    assert_eq!(rows(&batches), 2);
    let b = &batches[0];
    assert_eq!(b.schema().fields().len(), schema.fields().len());
    let long1 = b
        .column_by_name("long1")
        .unwrap()
        .as_primitive::<Int64Type>();
    assert_eq!(long1.values().as_ref(), [i64::MAX, i64::MAX]);
    let int1 = b
        .column_by_name("int1")
        .unwrap()
        .as_primitive::<Int32Type>();
    assert_eq!(int1.values().as_ref(), [65536, 65536]);
    let string1 = b.column_by_name("string1").unwrap().as_string_view();
    assert_eq!(string1.value(0), "hi");
    assert_eq!(string1.value(1), "bye");
    let bytes1 = b.column_by_name("bytes1").unwrap().as_binary_view();
    assert_eq!(bytes1.value(0), [0, 1, 2, 3, 4]);
    assert!(bytes1.value(1).is_empty());
    let list = b.column_by_name("list").unwrap().as_list::<i32>();
    assert_eq!(list.value_length(0), 2);
    assert_eq!(list.value_length(1), 3);
    let map = b.column_by_name("map").unwrap().as_map();
    assert_eq!(map.value_length(0), 0);
    assert_eq!(map.value_length(1), 2);
}

#[test]
fn projection_reads_only_the_named_columns_in_request_order() {
    let env = Env::new();
    let file = env.put("test1.orc", TEST1);
    let schema = env.metadata(&file).unwrap().schema();
    let req = ScanRequest::new(
        schema,
        vec![ColumnPath::new("string1"), ColumnPath::new("int1")],
    );
    let batches = env.scan(&file, &req);
    let b = &batches[0];
    let names: Vec<&str> = b
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, ["string1", "int1"]);
    assert_eq!(b.num_rows(), 2);
}

#[test]
fn no_columns_reads_row_counts_without_data() {
    let env = Env::new();
    let file = env.put("stripes.orc", STRIPES);
    let m = env.metadata(&file).unwrap();
    let total = usize::try_from(*m.statistics().rows.exact().unwrap()).unwrap();
    let batches = env.scan(&file, &ScanRequest::new(m.schema(), vec![]));
    assert_eq!(rows(&batches), total);
    assert!(batches.iter().all(|b| b.num_columns() == 0));
}

#[test]
fn splits_by_stripe_midpoint_read_every_row_once() {
    let env = Env::new();
    let file = env.put("stripes.orc", STRIPES);
    let m = env.metadata(&file).unwrap();
    assert!(
        m.unit_count().unwrap() > 1,
        "the fixture has several stripes"
    );
    let total = *m.statistics().rows.exact().unwrap();
    let first = m.schema().field(0).name().clone();
    let req = with_row_index(m.schema(), vec![ColumnPath::new(&first)]);
    for parts in [1_u64, 2, 3, 7] {
        let step = file.size.div_ceil(parts);
        let mut seen = Vec::new();
        for i in 0..parts {
            let start = (i * step).min(file.size);
            let end = ((i + 1) * step).min(file.size);
            let split = ByteRange::new(start, end);
            seen.extend(row_indexes(&env.scan_split(&file, &req, split).unwrap()));
        }
        seen.sort_unstable();
        let want: Vec<i64> = (0..i64::try_from(total).unwrap()).collect();
        assert_eq!(seen, want, "{parts} splits");
    }
}

#[test]
fn a_selection_reads_its_rows_with_their_positions() {
    let env = Env::new();
    let file = env.put("stripes.orc", STRIPES);
    let m = env.metadata(&file).unwrap();
    let total = *m.statistics().rows.exact().unwrap();
    let first = m.schema().field(0).name().clone();
    let whole = with_row_index(m.schema(), vec![ColumnPath::new(&first)]);
    let all = env.scan(&file, &whole);
    let ranges = [1..3, total / 2..total / 2 + 5, total - 1..total];
    let mut req = whole;
    req.selection = Some(RowSelection::from_ranges(ranges.clone()));
    let picked = env.scan(&file, &req);
    let want: Vec<i64> = ranges
        .iter()
        .flat_map(Clone::clone)
        .map(|x| i64::try_from(x).unwrap())
        .collect();
    assert_eq!(row_indexes(&picked), want);
    // The values are the ones a whole read has at those positions.
    let whole_values =
        arrow_select::concat::concat(&all.iter().map(|b| b.column(0).as_ref()).collect::<Vec<_>>())
            .unwrap();
    let picked_values = arrow_select::concat::concat(
        &picked
            .iter()
            .map(|b| b.column(0).as_ref())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let positions =
        arrow_array::UInt64Array::from(want.iter().map(|&x| x.cast_unsigned()).collect::<Vec<_>>());
    let expected = arrow_select::take::take(&whole_values, &positions, None).unwrap();
    assert_eq!(picked_values.to_data(), expected.to_data());
}

#[test]
fn a_selection_longer_than_a_batch_reads_each_row_once() {
    // A select run longer than one decoded batch (4,096 rows) spans batches: each later batch
    // continues the run instead of starting it again (CodeRabbit #1250).
    let env = Env::new();
    let file = env.put("stripes.orc", STRIPES);
    let m = env.metadata(&file).unwrap();
    let total = *m.statistics().rows.exact().unwrap();
    assert!(total > 9_000, "{total}");
    let first = m.schema().field(0).name().clone();
    let mut req = with_row_index(m.schema(), vec![ColumnPath::new(&first)]);
    let ranges = [3..9_000, total - 2..total];
    req.selection = Some(RowSelection::from_ranges(ranges.clone()));
    let picked = env.scan(&file, &req);
    let want: Vec<i64> = ranges
        .iter()
        .flat_map(Clone::clone)
        .map(|x| i64::try_from(x).unwrap())
        .collect();
    assert_eq!(row_indexes(&picked), want);
}

#[test]
fn corrupt_tails_are_errors() {
    let env = Env::new();
    for (name, bytes) in [
        ("empty", Vec::new()),
        ("garbage", vec![0x55_u8; 64]),
        ("truncated", TEST1[..TEST1.len() - 7].to_vec()),
        ("one-byte", vec![3]),
    ] {
        let file = env.put(name, &bytes);
        assert!(env.metadata(&file).is_err(), "{name}");
    }
}

#[test]
fn a_corrupt_stripe_is_an_error_not_a_panic() {
    let env = Env::new();
    let m = {
        let file = env.put("stripes.orc", STRIPES);
        env.metadata(&file).unwrap()
    };
    // Flip each of the first 200 bytes after the magic in turn (the first stripe) and read the
    // whole file: any outcome but a panic is fine.
    let mut bytes = STRIPES.to_vec();
    for at in 3..203.min(bytes.len() / 2) {
        bytes[at] ^= 0xa5;
        let file = env.put("flipped.orc", &bytes);
        let _ = env.scan_split(
            &file,
            &ScanRequest::all(m.schema()),
            ByteRange::whole(file.size),
        );
        bytes[at] ^= 0xa5;
    }
}

#[test]
fn a_write_of_a_type_spark_refuses_is_refused() {
    let field = arrow_schema::Field::new("nothing", DataType::Null, true);
    let schema = Arc::new(arrow_schema::Schema::new(vec![field]));
    let e = OrcFormat.check_write(&schema, &Env::options()).unwrap_err();
    assert!(e.to_string().contains("nothing"), "{e}");
}

/// The test file has no field ids. As an Iceberg table's file it is refused by position (Iceberg's rule for
/// Parquet only) and read with a name mapping.
#[test]
fn an_iceberg_file_without_ids_needs_a_name_mapping() {
    use crate::{FieldMapping, NameMapping, WithoutFieldIds};
    let env = Env::new();
    let file = env.put("test1.orc", TEST1);
    let format = crate::IcebergFiles::all(
        crate::TableFileKind::Orc,
        Arc::new(crate::parquet::ParquetFormat),
    );
    let o = FormatOptions::defaults(format.options());
    let read = env
        .io
        .read_metadata(format.as_ref(), &file, MetadataNeeds::default(), &o);
    let m = env.rt.block_on(read).unwrap();
    let mut req = ScanRequest::all(m.schema());
    req.mapping = FieldMapping::FieldIdOr(WithoutFieldIds::Position);
    let e = format.check_read(m.as_ref(), &req, &o).unwrap_err();
    assert!(e.to_string().contains("schema.name-mapping.default"), "{e}");
    let names = Arc::new(NameMapping::default());
    req.mapping = FieldMapping::FieldIdOr(WithoutFieldIds::Names(names));
    format.check_read(m.as_ref(), &req, &o).unwrap();
}

/// `next_decode_bytes`, `working_bytes` and `buffered_bytes` before the first push, then after
/// the first batch, of a scan of `fields` over `STRIPES`.
fn decode_estimates(env: &Env, file: &FileRef, fields: &[usize]) -> [usize; 6] {
    use crate::format::Step;
    let m = env.metadata(file).unwrap();
    let projection = fields
        .iter()
        .map(|&i| ColumnPath::new(m.schema().field(i).name()))
        .collect();
    let req = ScanRequest::new(m.schema(), projection);
    let plan = OrcFormat
        .plan_units(m.as_ref(), &ByteRange::whole(file.size), &req)
        .unwrap();
    let mut d = env
        .rt
        .block_on(OrcFormat.open(&env.io, m, plan, &req, &Env::options()))
        .unwrap();
    let before = [d.next_decode_bytes(), d.working_bytes(), d.buffered_bytes()];
    loop {
        match d.step().unwrap() {
            Step::NeedData(ranges) => {
                let data = ranges
                    .into_iter()
                    .map(|r| {
                        let b = bytes::Bytes::copy_from_slice(
                            &STRIPES[usize::try_from(r.start).unwrap()
                                ..usize::try_from(r.end).unwrap()],
                        );
                        (r, b)
                    })
                    .collect();
                d.push(data).unwrap();
            }
            Step::Batch(_) => break,
            Step::Done => panic!("no batch"),
        }
    }
    let after = [d.next_decode_bytes(), d.working_bytes(), d.buffered_bytes()];
    [
        before[0], before[1], before[2], after[0], after[1], after[2],
    ]
}

#[test]
fn the_decode_estimate_is_reserved_apart_from_the_stripe_bytes() {
    let env = Env::new();
    let file = env.put("stripes.orc", STRIPES);
    // The fixture is ZLIB with 10,000-byte blocks; its first stripe is 205 bytes for at least a
    // batch of rows. Per column: three streams' blocks (30,000), plus a 4,096-row batch at one
    // stored byte and a 16-byte slot a row (69,632 for one column, 135,168 for two).
    let one = decode_estimates(&env, &file, &[0]);
    assert_eq!(one, [99_632, 0, 0, 99_632, 99_632, 205]);
    let two = decode_estimates(&env, &file, &[0, 1]);
    assert_eq!(two, [195_168, 0, 0, 195_168, 195_168, 205]);
    // Row counts only: nothing is decoded.
    assert_eq!(decode_estimates(&env, &file, &[]), [0; 6]);
}

const UNION: &[u8] = include_bytes!(
    "../../../../tests/fixtures/orc/apache-orc/TestOrcFile.testUnionAndTimestamp.orc"
);

fn varint(mut n: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let b = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(b);
            return out;
        }
        out.push(b | 0x80);
    }
}

fn field_varint(tag: u64, v: u64) -> Vec<u8> {
    [varint(tag << 3), varint(v)].concat()
}

fn field_bytes(tag: u64, b: &[u8]) -> Vec<u8> {
    [varint((tag << 3) | 2), varint(b.len() as u64), b.to_vec()].concat()
}

/// A ZLIB file whose footer inflates to `mib` MiB of empty stripe entries (two bytes each),
/// from a few kilobytes (review of b59ea8cc3, P1; Fable's `gen_footer_bomb.py`).
fn footer_bomb(mib: usize) -> Vec<u8> {
    use std::io::Write as _;
    const BLOCK: usize = (1 << 23) - 2;
    let head = [
        field_varint(1, 3),
        field_varint(2, 0),
        field_bytes(4, &field_varint(1, 12)),
        field_varint(6, 0),
    ]
    .concat();
    let mut footer = head.clone();
    footer.extend(std::iter::repeat_n([0x1a_u8, 0x00], ((mib << 20) - head.len()) / 2).flatten());
    let mut stored = Vec::new();
    for part in footer.chunks(BLOCK) {
        let mut z = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::best());
        z.write_all(part).unwrap();
        let z = z.finish().unwrap();
        stored.extend_from_slice(&(u32::try_from(z.len()).unwrap() << 1).to_le_bytes()[..3]);
        stored.extend(z);
    }
    let ps = [
        field_varint(1, stored.len() as u64),
        field_varint(2, 1),
        field_varint(3, BLOCK as u64),
        field_bytes(4, &[varint(0), varint(12)].concat()),
        field_varint(5, 0),
        field_bytes(8000, b"ORC"),
    ]
    .concat();
    let ps_len = u8::try_from(ps.len()).unwrap();
    [b"ORC".to_vec(), stored, ps, vec![ps_len]].concat()
}

#[test]
fn a_footer_that_inflates_far_past_its_bytes_is_refused() {
    let env = Env::new();
    for mib in [16, 64] {
        let bytes = footer_bomb(mib);
        assert!(
            bytes.len() < 70 << 10,
            "{mib} MiB from {} bytes",
            bytes.len()
        );
        let file = env.put(&format!("footer{mib}.orc"), &bytes);
        let e = env.metadata(&file).expect_err("refused");
        assert!(e.to_string().contains("footer"), "{e}");
    }
}

#[test]
fn a_union_without_variants_is_an_error_not_a_panic() {
    let env = Env::new();
    // Fable's mutation: the union type's `subtypes` tag becomes another field.
    let mut bytes = UNION.to_vec();
    assert_eq!(bytes[21217], 0x12);
    bytes[21217] = 0x1a;
    let file = env.put("union-no-variants.orc", &bytes);
    let e = env.metadata(&file).expect_err("refused");
    // Before the fix the footer read and the first batch panicked.
    assert!(e.to_string().contains("CANNOT_READ_FILE_FOOTER"), "{e}");
}

#[test]
fn a_footer_that_inflates_well_reads_and_one_past_its_limit_is_a_resource_limit() {
    use super::reader::metadata::tail_tests::file_with_footer_padding;
    let env = Env::new();
    // Review of c9dac0d71, P1: a footer of a few kilobytes that holds 2 MiB (long string
    // statistics written by pyarrow) was refused as corrupt.
    let file = env.put("long-statistics.orc", &file_with_footer_padding(2 << 20));
    env.metadata(&file).expect("an honest footer reads");
    let file = env.put("footer-past-limit.orc", &file_with_footer_padding(17 << 20));
    let e = env.metadata(&file).expect_err("refused").to_string();
    assert!(e.contains("KRISHIV_ROW_TOO_LARGE_TO_READ"), "{e}");
}

const LIST_BOMB: &[u8] =
    include_bytes!("../../../../tests/fixtures/orc/crafted/list-length-bomb.orc");

#[test]
fn a_list_longer_than_a_batch_may_take_is_refused_before_it_is_allocated() {
    let env = Env::new();
    let file = env.put("list-bomb.orc", LIST_BOMB);
    let meta = env.metadata(&file).unwrap();
    let req = ScanRequest::all(meta.schema());
    let e = env
        .scan_split(&file, &req, ByteRange::whole(file.size))
        .expect_err("refused");
    // Before the fix: one row whose batch held 1,073,743,016 bytes behind a 1.5 MB share. The
    // decoder's reason is `stripe_tests::a_list_bomb_is_refused_before_its_child_allocates`;
    // the one row alone passes the batch limit, and the error names the limit.
    assert!(
        e.to_string().contains("KRISHIV_ROW_TOO_LARGE_TO_READ"),
        "{e}"
    );
    assert!(e.to_string().contains("268435456"), "{e}");
}
