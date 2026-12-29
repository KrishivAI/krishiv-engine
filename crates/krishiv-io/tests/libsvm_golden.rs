// SPDX-License-Identifier: Apache-2.0
//! Replays the Spark 4.2.0 libsvm goldens (`tests/fixtures/spark-4.2.0/libsvm.json`)
//! through the public scan and write API.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{Float64Builder, Int8Builder, Int32Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int8Type, Int32Type};
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, StructArray};
use arrow_schema::{DataType as ArrowType, Schema};
use krishiv_common::config::Config;
use krishiv_common::error::{KrishivError, LegacyErrorTemp3014};
use krishiv_common::secret::OptionValue;
use krishiv_io::{
    ByteRange, FileFormat, FileRef, FileWriter, FormatOptions, IoConfig, IoContext, IoScheduler,
    LibSvmFormat, ScanOptions, ScanRequest, ScanStream, StoreId, WriteOptions,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::DataType;
use krishiv_types::arrow::SPARK_METADATA_KEY;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::Value;

fn golden() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/spark-4.2.0/libsvm.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn options(case: &Value) -> Result<FormatOptions, String> {
    let user: BTreeMap<String, OptionValue> = case["options"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| {
            (
                k.clone(),
                OptionValue::Plain(v.as_str().unwrap().to_owned()),
            )
        })
        .collect();
    LibSvmFormat
        .options()
        .parse(&user, &Config::new())
        .map(|parsed| parsed.0)
        .map_err(|e| e.to_string())
}

struct Env {
    store: Arc<InMemory>,
    id: StoreId,
    pool: Arc<dyn MemoryPool>,
    io: IoContext,
    _sched: Arc<IoScheduler>,
}

impl Env {
    fn new() -> Self {
        let store = Arc::new(InMemory::new());
        let id = StoreId::new("memory://libsvm");
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        let io = sched.context().with_memory(Arc::clone(&pool));
        Self {
            store,
            id,
            pool,
            io,
            _sched: sched,
        }
    }

    async fn file(&self, lines: &Value) -> FileRef {
        let text: String = lines
            .as_array()
            .unwrap()
            .iter()
            .map(|l| format!("{}\n", l.as_str().unwrap()))
            .collect();
        let path = Path::from("in.libsvm");
        self.store
            .put(&path, text.into_bytes().into())
            .await
            .unwrap();
        FileRef::from_meta(self.id.clone(), &self.store.head(&path).await.unwrap())
    }

    fn reservation(&self) -> Reservation {
        Reservation::new(Arc::clone(&self.pool), self.pool.register("libsvm", None))
    }

    async fn read(
        &self,
        file: FileRef,
        o: &FormatOptions,
    ) -> Result<(arrow_schema::SchemaRef, Vec<RecordBatch>), String> {
        let message = |e: krishiv_io::FormatError| e.into_error("in.libsvm").to_string();
        let schema = LibSvmFormat
            .infer_schema(&self.io, std::slice::from_ref(&file), o)
            .await
            .map_err(message)?;
        let mut stream = ScanStream::open(
            &self.io,
            &LibSvmFormat,
            file.clone(),
            ByteRange::whole(file.size),
            &ScanRequest::all(Arc::clone(&schema)),
            o,
            self.reservation(),
            ScanOptions::default(),
        )
        .await
        .map_err(|e| e.to_string())?;
        let mut batches = Vec::new();
        while let Some(batch) = stream.next_batch().await.map_err(|e| e.to_string())? {
            batches.push(batch);
        }
        Ok((schema, batches))
    }
}

/// Bit equality, with every NaN equal to every other.
fn assert_doubles(actual: &[f64], expected: &Value, name: &str) {
    let expected: Vec<f64> = expected
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().parse().unwrap())
        .collect();
    assert_eq!(actual.len(), expected.len(), "{name}");
    for (a, e) in actual.iter().zip(&expected) {
        assert!(
            a.to_bits() == e.to_bits() || (a.is_nan() && e.is_nan()),
            "{name}: {a} != {e}"
        );
    }
}

fn assert_rows(batches: &[RecordBatch], rows: &Value, name: &str) {
    let mut expected = rows.as_array().unwrap().iter();
    for batch in batches {
        let labels = batch.column(0).as_primitive::<Float64Type>();
        let features = batch.column(1).as_struct();
        for i in 0..batch.num_rows() {
            let row = expected.next().unwrap();
            let want = &row["features"];
            assert_doubles(
                &[labels.value(i)],
                &Value::Array(vec![row["label"].clone()]),
                name,
            );
            let sparse = want["sparse"].as_bool().unwrap();
            let kind = features.column(0).as_primitive::<Int8Type>().value(i);
            assert_eq!(kind, i8::from(!sparse), "{name}");
            let values = features.column(3).as_list::<i32>().value(i);
            assert_doubles(
                values.as_primitive::<Float64Type>().values(),
                &want["values"],
                name,
            );
            if sparse {
                let size = features.column(1).as_primitive::<Int32Type>().value(i);
                assert_eq!(i64::from(size), want["size"].as_i64().unwrap(), "{name}");
                let indices = features.column(2).as_list::<i32>().value(i);
                let indices: Vec<i64> = indices
                    .as_primitive::<Int32Type>()
                    .values()
                    .iter()
                    .map(|&x| i64::from(x))
                    .collect();
                let wanted: Vec<i64> = want["indices"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_i64().unwrap())
                    .collect();
                assert_eq!(indices, wanted, "{name}");
            } else {
                assert!(features.column(2).is_null(i), "{name}");
            }
        }
    }
    assert!(expected.next().is_none(), "{name}: missing rows");
}

/// The names, types (`VectorUDT` included) and column metadata are Spark's.
fn assert_schema(actual: &Schema, expected: &Value, name: &str) {
    let DataType::Struct(want) = DataType::from_json(&expected.to_string()).unwrap() else {
        panic!("{name}: the schema is not a struct");
    };
    assert_eq!(actual.fields().len(), want.fields().len(), "{name}");
    for ((field, want), json) in actual
        .fields()
        .iter()
        .zip(want.fields().iter())
        .zip(expected["fields"].as_array().unwrap())
    {
        assert_eq!(field.name(), want.name(), "{name}");
        assert_eq!(field.is_nullable(), want.nullable(), "{name}");
        assert_eq!(
            DataType::from_arrow_field(field).unwrap(),
            want.data_type().clone(),
            "{name}"
        );
        let metadata: Value = field.metadata().get(SPARK_METADATA_KEY).map_or_else(
            || serde_json::json!({}),
            |m| serde_json::from_str(m).unwrap(),
        );
        assert_eq!(metadata, json["metadata"], "{name}");
    }
}

#[tokio::test]
async fn reads_match_spark() {
    for case in golden()["reads"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let env = Env::new();
        let file = env.file(&case["lines"]).await;
        let result = match options(case) {
            Ok(o) => env.read(file, &o).await,
            Err(e) => Err(e),
        };
        if let Some(error) = case.get("error") {
            // Spark prefixes some messages with the Java exception class.
            let want = error["message"].as_str().unwrap().trim_end();
            let want = want
                .split_once("Exception: ")
                .map_or(want, |(_, message)| message);
            let got = result.err().unwrap_or_else(|| panic!("{name}: no error"));
            assert!(got.contains(want), "{name}: {got:?} lacks {want:?}");
            continue;
        }
        let (schema, batches) = result.unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_schema(&schema, &case["schema"], name);
        for batch in &batches {
            assert_schema(&batch.schema(), &case["schema"], name);
        }
        assert_rows(&batches, &case["rows"], name);
    }
}

/// The input schema of a write case.
fn input_schema(case: &Value) -> Schema {
    let json = case["input_schema"].to_string();
    let field = DataType::from_json(&json)
        .unwrap()
        .to_arrow_field("input", true);
    let ArrowType::Struct(fields) = field.data_type() else {
        panic!("input schema is not a struct");
    };
    Schema::new(fields.clone())
}

/// A feature vector of the generator script (`tests/scripts/gen_libsvm.py`).
enum Vector {
    Sparse(i32, &'static [i32], &'static [f64]),
    Dense(&'static [f64]),
}

const VECTORS: [(f64, Vector); 4] = [
    (1.0, Vector::Sparse(4, &[0, 2], &[1.5, 0.0])),
    (-0.0, Vector::Dense(&[0.0, 2.0, -0.0])),
    (1e10, Vector::Dense(&[1e-7, 1e7, f64::NAN, f64::INFINITY])),
    (f64::NAN, Vector::Sparse(3, &[], &[])),
];

/// The rows Spark was given, under the column names and types of `schema`.
fn input_batch(schema: &Arc<Schema>, null_labels: bool) -> RecordBatch {
    let labels: Float64Array = VECTORS
        .iter()
        .map(|(label, _)| (!null_labels).then_some(*label))
        .collect();
    let ArrowType::Struct(fields) = schema.field(1).data_type() else {
        panic!("features is not a struct");
    };
    let item = |i: usize| match fields[i].data_type() {
        ArrowType::List(item) => Arc::clone(item),
        other => panic!("{other} is not a list"),
    };
    let mut kinds = Int8Builder::new();
    let mut sizes = Int32Builder::new();
    let mut indices = ListBuilder::new(Int32Builder::new()).with_field(item(2));
    let mut values = ListBuilder::new(Float64Builder::new()).with_field(item(3));
    for (_, vector) in &VECTORS {
        match vector {
            Vector::Sparse(size, at, data) => {
                kinds.append_value(0);
                sizes.append_value(*size);
                indices.values().append_slice(at);
                indices.append(true);
                values.values().append_slice(data);
            }
            Vector::Dense(data) => {
                kinds.append_value(1);
                sizes.append_null();
                indices.append_null();
                values.values().append_slice(data);
            }
        }
        values.append(true);
    }
    let children: Vec<ArrayRef> = vec![
        Arc::new(kinds.finish()),
        Arc::new(sizes.finish()),
        Arc::new(indices.finish()),
        Arc::new(values.finish()),
    ];
    let features = StructArray::try_new(fields.clone(), children, None).unwrap();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(labels), Arc::new(features)],
    )
    .unwrap()
}

impl Env {
    /// Writes `batch` (or nothing) and returns the text written.
    async fn write(
        &self,
        schema: &Arc<Schema>,
        batch: Option<&RecordBatch>,
    ) -> Result<String, String> {
        let out = WriteOptions {
            store: self.id.clone(),
            dir: Path::from("out"),
            task: 0,
            job_uuid: "job".to_owned(),
            max_records_per_file: 0,
            target_file_bytes: 0,
            partition_by: Vec::new(),
            partition_names: Vec::new(),
            zone: None,
            zone_name: None,
        };
        let mut writer = FileWriter::new(
            &self.io,
            Arc::new(LibSvmFormat),
            schema,
            options(&Value::Null)?,
            out,
            self.reservation(),
        )
        .map_err(|e| e.to_string())?;
        let empty = RecordBatch::new_empty(Arc::clone(schema));
        writer
            .write(batch.unwrap_or(&empty))
            .await
            .map_err(|e| e.to_string())?;
        let mut text = Vec::new();
        for written in writer.finish().await.map_err(|e| e.to_string())? {
            let bytes = self.store.get(&written.path).await.unwrap();
            text.extend_from_slice(&bytes.bytes().await.unwrap());
        }
        Ok(String::from_utf8(text).unwrap())
    }
}

/// Each write case writes the lines Spark wrote for the same input, or refuses
/// its schema with Spark's message.
#[tokio::test]
async fn writes_match_spark() {
    for case in golden()["writes"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let env = Env::new();
        let schema = Arc::new(input_schema(case));
        if let Some(error) = case.get("error") {
            let want = error["message"].as_str().unwrap().trim_end();
            let want = want
                .split_once("Exception) ")
                .map_or(want, |(_, message)| message);
            let got = env
                .write(&schema, None)
                .await
                .err()
                .unwrap_or_else(|| panic!("{name}: no error"));
            assert!(got.contains(want), "{name}: {got:?} lacks {want:?}");
            continue;
        }
        let batch = input_batch(&schema, name == "null-label");
        let text = env.write(&schema, Some(&batch)).await.unwrap();
        let want: Vec<&str> = case["lines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l.as_str().unwrap())
            .collect();
        assert_eq!(text.lines().collect::<Vec<_>>(), want, "{name}");
    }
}

#[tokio::test]
async fn inferring_the_size_of_a_file_without_rows_fails() {
    let env = Env::new();
    let file = env.file(&serde_json::json!(["# no rows", ""])).await;
    let o = options(&serde_json::json!({ "options": {} })).unwrap();
    let error = env.read(file, &o).await.unwrap_err();
    // Spark leaves the class name of a legacy error out of the message.
    let expected = KrishivError::from(LegacyErrorTemp3014 {}).to_string();
    assert_eq!(error, expected);
}
