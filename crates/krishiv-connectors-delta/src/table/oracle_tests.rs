// SPDX-License-Identifier: Apache-2.0
//! The read-path oracle tables of `tests/fixtures/delta-4.4.1/` (Spark 4.2.0 + delta-spark
//! 4.4.1) through [`DeltaTable`] and its scan, run by the executor: every readable table against
//! Spark's `typed_rows` and against the kernel's own `Scan::execute` over the same engine; the
//! refused tables; type widening; pruning by a pushed filter.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, SchemaRef};
use futures::StreamExt;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::{
    CancellationToken, ExecConfig, ExecNode, FilterPushdown, PipelineBuilder, PushedFilter,
    QueryContext, QueryId, QueryRunner, ScanPushdown, ScanPushdowns, Source, TokioExecutor,
    WorkloadClass,
};
use krishiv_io::{ColumnPath, IoConfig, IoScheduler, PushdownExpr, ScalarValue, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use serde_json::{Value, json};
use url::Url;

use super::*;
use crate::engine::pool::LogPool;
use crate::engine::{DeltaLimits, KrishivEngineData};

pub(crate) fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/delta-4.4.1")
}

pub(super) fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A table copied to a temporary root, with the engine, runtimes and pools to read it.
pub(crate) struct Env {
    _tmp: tempfile::TempDir,
    pub(crate) dir: PathBuf,
    rt: tokio::runtime::Runtime,
    query_pool: Arc<dyn MemoryPool>,
    pub(crate) engine: DeltaEngine,
}

impl Env {
    /// The oracle table `name`.
    pub(crate) fn fixture(name: &str) -> Self {
        Self::fixture_in(&fixtures(), name)
    }

    /// The oracle table `name` of the fixture set `root` (another delta-spark release's).
    pub(crate) fn fixture_in(root: &Path, name: &str) -> Self {
        let env = Self::empty();
        copy_dir(&root.join(name), &env.dir);
        env
    }

    /// An empty table directory.
    pub(super) fn empty() -> Self {
        Self::with_memory(&MemoryConfig::default())
    }

    /// An empty table directory, the query's memory under `memory`.
    pub(super) fn with_memory(memory: &MemoryConfig) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
        Self::rooted(tmp, dir, memory, IoConfig::default())
    }

    /// The table at `dir`, which outlives the environment (another engine reads it next).
    pub(super) fn at(dir: PathBuf) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        Self::rooted(tmp, dir, &MemoryConfig::default(), IoConfig::default())
    }

    fn rooted(tmp: tempfile::TempDir, dir: PathBuf, memory: &MemoryConfig, io: IoConfig) -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let sched = IoScheduler::new(io);
        let id = StoreId::new("file");
        sched.register_whole_listing_store(id.clone(), Arc::new(crate::TestLocalStore::new()));
        let root = TreePool::new(memory);
        let query_pool = root.child("query", None);
        let process: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        sched.attach_memory(&process);
        let pool: &'static LogPool = Box::leak(Box::new(LogPool::new(2)));
        let engine = DeltaEngine::new(
            sched.context().with_memory(Arc::clone(&query_pool)),
            id,
            Url::from_directory_path(&dir).unwrap(),
            rt.handle().clone(),
            DeltaLimits::default(),
            Arc::new(CancellationToken::new()),
            pool,
        )
        .unwrap();
        Self {
            _tmp: tmp,
            dir,
            rt,
            query_pool,
            engine,
        }
    }

    /// Runs `f` on the engine's runtime.
    pub(crate) fn block_on<F: std::future::Future>(&self, f: F) -> F::Output {
        self.rt.block_on(f)
    }

    pub(super) fn open(&self) -> Result<DeltaTable, KrishivError> {
        self.rt
            .block_on(DeltaTable::open(self.engine.clone(), None, &Config::new()))
    }

    /// Every batch `source` returns, or the first error.
    pub(crate) fn try_run(
        &self,
        source: Arc<dyn Source>,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        let ct = current_thread();
        let query_pool = Arc::clone(&self.query_pool);
        ct.block_on(async move {
            let runner = QueryRunner::new(TokioExecutor::deterministic(2).unwrap());
            let query = QueryContext::new(
                QueryId(1),
                WorkloadClass::Interactive,
                ExecConfig::default(),
                query_pool,
            );
            let mut stream = runner
                .execute(Arc::new(Leaf(source)), Arc::clone(&query))
                .await?;
            let mut out = Vec::new();
            let mut first = None;
            while let Some(b) = stream.next().await {
                match b {
                    Ok(b) => out.push(b.into_parts().0),
                    Err(e) => {
                        first.get_or_insert(e);
                    }
                }
            }
            query.finished().await;
            first.map_or(Ok(out), Err)
        })
    }

    /// Every batch `source` returns, run by the deterministic executor with two drivers.
    pub(crate) fn run(&self, source: Arc<dyn Source>) -> Vec<RecordBatch> {
        let ct = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let query_pool = Arc::clone(&self.query_pool);
        ct.block_on(async move {
            let runner = QueryRunner::new(TokioExecutor::deterministic(2).unwrap());
            let query = QueryContext::new(
                QueryId(1),
                WorkloadClass::Interactive,
                ExecConfig::default(),
                query_pool,
            );
            let mut stream = runner
                .execute(Arc::new(Leaf(source)), Arc::clone(&query))
                .await
                .unwrap();
            let mut out = Vec::new();
            while let Some(b) = stream.next().await {
                out.push(b.unwrap().into_parts().0);
            }
            query.finished().await;
            out
        })
    }

    /// The kernel's own read of the table (`Scan::execute` over the same engine).
    fn kernel_read(&self, table: &DeltaTable) -> Vec<RecordBatch> {
        let snapshot = Arc::clone(table.snapshot());
        self.rt
            .block_on(self.engine.delta_blocking(move |e| {
                let scan = snapshot.scan_builder().build().unwrap();
                let engine: Arc<dyn delta_kernel::Engine> = Arc::new(e.clone());
                scan.execute(engine)
                    .unwrap()
                    .map(|d| {
                        KrishivEngineData::from_engine_data(d.unwrap())
                            .unwrap()
                            .into_batch()
                    })
                    .collect::<Vec<_>>()
            }))
            .unwrap()
    }
}

/// A current-thread runtime, for the deterministic executor.
fn current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

fn expected(name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(fixtures().join(name).join("EXPECTED.json")).unwrap())
        .unwrap()
}

/// Python's `repr` of a float.
fn float(v: f64) -> Value {
    let s = format!("{v}");
    let s = if s.contains(['.', 'e', 'N', 'i']) {
        s
    } else {
        format!("{s}.0")
    };
    json!({ "float": s })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn binary_at(a: &dyn Array, row: usize) -> Vec<u8> {
    match a.data_type() {
        ArrowType::BinaryView => a.as_binary_view().value(row).to_vec(),
        ArrowType::Binary => a.as_binary::<i32>().value(row).to_vec(),
        other => panic!("not binary: {other}"),
    }
}

/// The value at `row` of `a` in the generator's typed form; `table` is the table's field (the
/// Variant is told by it, as the kernel's read has no Variant marker).
fn typed(a: &dyn Array, row: usize, table: &Field) -> Value {
    if a.is_null(row) {
        return Value::Null;
    }
    if table.data_type() == &krishiv_types::DataType::Variant.to_arrow() {
        let s = a.as_struct();
        let part = |n: &str| hex(&binary_at(s.column_by_name(n).unwrap().as_ref(), row));
        return json!({ "variant": { "metadata": part("metadata"), "value": part("value") } });
    }
    match a.data_type() {
        ArrowType::Boolean => json!(a.as_boolean().value(row)),
        ArrowType::Int8 => json!(a.as_primitive::<Int8Type>().value(row)),
        ArrowType::Int16 => json!(a.as_primitive::<Int16Type>().value(row)),
        ArrowType::Int32 => json!(a.as_primitive::<Int32Type>().value(row)),
        ArrowType::Int64 => json!(a.as_primitive::<Int64Type>().value(row)),
        ArrowType::Float32 => float(f64::from(a.as_primitive::<Float32Type>().value(row))),
        ArrowType::Float64 => float(a.as_primitive::<Float64Type>().value(row)),
        ArrowType::Utf8 => json!(a.as_string::<i32>().value(row)),
        ArrowType::Utf8View => json!(a.as_string_view().value(row)),
        ArrowType::Binary | ArrowType::BinaryView => json!({ "binary": hex(&binary_at(a, row)) }),
        ArrowType::Date32 => {
            let d = chrono::DateTime::from_timestamp(
                i64::from(a.as_primitive::<Date32Type>().value(row)) * 86_400,
                0,
            )
            .unwrap();
            json!({ "date": d.format("%Y-%m-%d").to_string() })
        }
        ArrowType::Timestamp(_, _) => {
            let us = a.as_primitive::<TimestampMicrosecondType>().value(row);
            let t = chrono::DateTime::from_timestamp_micros(us)
                .unwrap()
                .naive_utc();
            let mut s = t.format("%Y-%m-%dT%H:%M:%S").to_string();
            if us.rem_euclid(1_000_000) != 0 {
                s.push_str(&format!(".{:06}", us.rem_euclid(1_000_000)));
            }
            json!({ "timestamp": s })
        }
        ArrowType::Struct(_) => {
            let s = a.as_struct();
            let ArrowType::Struct(tf) = table.data_type() else {
                panic!("struct read for {table}");
            };
            let fields: serde_json::Map<String, Value> = tf
                .iter()
                .zip(s.columns())
                .map(|(f, c)| (f.name().clone(), typed(c.as_ref(), row, f)))
                .collect();
            json!({ "struct": fields })
        }
        other => panic!("no typed form for {other}"),
    }
}

/// The rows of `batches` in the typed form, ordered by the first column (`id`).
pub(super) fn rows(batches: &[RecordBatch], table: &SchemaRef) -> Vec<Vec<Value>> {
    let mut out: Vec<Vec<Value>> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(move |r| {
                b.columns()
                    .iter()
                    .zip(table.fields())
                    .map(|(c, f)| typed(c.as_ref(), r, f))
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    out.sort_by_key(|r| r[0].as_i64());
    out
}

/// The readable oracle tables.
const READABLE_TABLES: &[&str] = &[
    "deletion-vectors",
    "column-mapping-name",
    "column-mapping-id",
    "type-widening",
    "partitioned",
    "timestamp-ntz",
    "variant",
    "variant-shredded",
    "variant-shredded-ga",
    "variant-shredded-off",
    "vacuum-protocol-check",
    "v1-checkpoint",
    "v2-checkpoint",
    "multipart-checkpoint",
];

/// Spark's rows, in the typed form; the checkpoint tables (PR-08a) recorded only `rows`.
fn spark_rows(name: &str) -> Option<(Vec<String>, Vec<Vec<Value>>)> {
    let e = expected(name);
    let fields = e["fields"]
        .as_array()?
        .iter()
        .map(|f| f.as_str().unwrap().to_owned())
        .collect();
    let rows = serde_json::from_value(e["typed_rows"].clone()).unwrap();
    Some((fields, rows))
}

/// The type skeleton of a variant: each value's kind (a decimal with its scale; any integer
/// width as `int`), objects by key, arrays by position. JSON text alone would not tell a decimal
/// from a double or a date from a string.
fn variant_kinds(v: &krishiv_types::variant::VariantRef<'_>) -> Value {
    use krishiv_types::variant::VariantKind as K;
    match v.kind() {
        K::Object => Value::Object(
            (0..v.len().unwrap())
                .map(|i| {
                    let key = v.field_key_at(i).unwrap().to_owned();
                    (key, variant_kinds(&v.field_at(i).unwrap()))
                })
                .collect(),
        ),
        K::Array => Value::Array(
            (0..v.len().unwrap())
                .map(|i| variant_kinds(&v.get_index(i).unwrap()))
                .collect(),
        ),
        K::Int8 | K::Int16 | K::Int32 | K::Int64 => json!("int"),
        K::Decimal { scale, .. } => json!(format!("decimal scale {scale}")),
        other => json!(format!("{other:?}")),
    }
}

/// `rows` with each `{"variant": {metadata, value}}` (hex) replaced by its JSON text and kinds.
fn variants_as_json(rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    let hex = |v: &Value| -> Vec<u8> {
        let s = v.as_str().unwrap();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    };
    let zone = krishiv_kernels::datetime::ZoneRef::Fixed(krishiv_kernels::datetime::FixedOffset(0));
    rows.into_iter()
        .map(|r| {
            r.into_iter()
                .map(|c| match c.get("variant") {
                    Some(v) => {
                        let (m, b) = (hex(&v["metadata"]), hex(&v["value"]));
                        let v = krishiv_types::variant::VariantRef::new(&m, &b).unwrap();
                        let mut text = String::new();
                        krishiv_kernels::variant::write_json(&v, &zone, &mut text).unwrap();
                        json!({ "variant_json": text, "kinds": variant_kinds(&v) })
                    }
                    None => c,
                })
                .collect()
        })
        .collect()
}

#[test]
fn every_readable_table_matches_spark() {
    for name in READABLE_TABLES {
        let env = Env::fixture(name);
        let table = env.open().unwrap_or_else(|e| panic!("{name}: {e}"));
        let scan = table.delta_scan();
        let source = scan.build(ScanPushdowns::default()).unwrap();
        let batches = env.run(source);
        let schema = table.schema();
        let got = rows(&batches, &schema);
        match spark_rows(name) {
            Some((fields, want)) => {
                let names: Vec<&String> = schema.fields().iter().map(|f| f.name()).collect();
                assert_eq!(names, fields.iter().collect::<Vec<_>>(), "{name}: columns");
                if matches!(*name, "variant-shredded" | "variant-shredded-ga") {
                    // The Parquet reader rebuilds a shredded value with a fresh dictionary and
                    // integers at their smallest width, equal to Spark's by `to_json` and by
                    // `variant_kinds`, not by bytes (krishiv-io `parquet/variant.rs`).
                    assert_eq!(
                        variants_as_json(got.clone()),
                        variants_as_json(want),
                        "{name}"
                    );
                } else {
                    assert_eq!(got, want, "{name}");
                }
            }
            None => {
                // PR-08a's tables: ids only.
                let want: Vec<i64> = expected(name)["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect();
                let ids: Vec<i64> = got.iter().map(|r| r[0].as_i64().unwrap()).collect();
                assert_eq!(ids, want, "{name}");
            }
        }
        // Statistics: the live rows, deletion vectors subtracted.
        assert_eq!(
            table.statistics().map(|s| s.rows),
            Some(got.len() as u64),
            "{name}: statistics"
        );
        assert_eq!(table.scan_units(), Some(table.units().len() as u64));
    }
}

#[test]
fn scan_shape_matches_kernel() {
    for name in READABLE_TABLES {
        let env = Env::fixture(name);
        let table = env.open().unwrap();
        let ours = env.run(table.delta_scan().build(ScanPushdowns::default()).unwrap());
        let kernel = env.kernel_read(&table);
        let schema = table.schema();
        // Same columns, of the same Spark types (the kernel's Arrow forms are not the
        // engine's; its Variant carries no marker, so it is compared by its struct form).
        let kernel_schema = kernel.first().map(RecordBatch::schema);
        if let Some(ks) = &kernel_schema {
            assert_eq!(ks.fields().len(), schema.fields().len(), "{name}");
            for (k, o) in ks.fields().iter().zip(schema.fields()) {
                assert_eq!(k.name(), o.name(), "{name}");
                if o.data_type() != &krishiv_types::DataType::Variant.to_arrow() {
                    assert_eq!(
                        krishiv_types::DataType::from_arrow(k.data_type()).unwrap(),
                        krishiv_types::DataType::from_arrow(o.data_type()).unwrap(),
                        "{name}: {}",
                        k.name()
                    );
                }
            }
        }
        assert_eq!(rows(&ours, &schema), rows(&kernel, &schema), "{name}");
    }
}

#[test]
fn delta_type_widening_read() {
    let env = Env::fixture("type-widening");
    let table = env.open().unwrap();
    let schema = table.schema();
    assert_eq!(schema.field(1).data_type(), &ArrowType::Int64);
    assert_eq!(schema.field(2).data_type(), &ArrowType::Float64);
    // A file written before the widening holds the old types.
    let format = crate::engine::columnar::format().unwrap();
    let options = crate::engine::columnar::format_options().unwrap();
    let mut old = 0;
    for u in table.units() {
        let file = krishiv_io::FileRef {
            store: env.engine.store().clone(),
            path: env
                .engine
                .root()
                .confine(&env.engine.table_root().join(&u.path).unwrap())
                .unwrap(),
            size: u.size,
            version: krishiv_io::VersionToken::Immutable,
            modified_micros: None,
        };
        let meta = env
            .rt
            .block_on(env.engine.io().read_metadata(
                format.as_ref(),
                &file,
                krishiv_io::MetadataNeeds::default(),
                &options,
            ))
            .unwrap();
        let s = meta.schema();
        if s.field_with_name("i").unwrap().data_type() == &ArrowType::Int32 {
            assert_eq!(
                s.field_with_name("f").unwrap().data_type(),
                &ArrowType::Float32
            );
            old += 1;
        }
    }
    assert_eq!(old, 1, "one file in the pre-widening types");
    let got = rows(
        &env.run(table.delta_scan().build(ScanPushdowns::default()).unwrap()),
        &schema,
    );
    assert_eq!(got, spark_rows("type-widening").unwrap().1);
}

/// One pushed conjunct (`column op value`).
fn filter(expr: PushdownExpr) -> PushedFilter {
    PushedFilter::typed(
        Arc::new(krishiv_exec::FnPredicate(|b: &RecordBatch| {
            Ok(arrow_array::BooleanArray::from(vec![true; b.num_rows()]))
        })),
        expr,
    )
}

#[test]
fn a_pushed_filter_prunes_files_through_the_kernel() {
    let env = Env::fixture("partitioned");
    let table = env.open().unwrap();
    let scan = table.delta_scan();
    let by_partition = filter(PushdownExpr::eq(
        ColumnPath::new("n"),
        ScalarValue::Int32(2),
    ));
    assert_eq!(scan.filter_pushdown(&by_partition), FilterPushdown::Inexact);
    let contains = filter(PushdownExpr::Contains {
        column: ColumnPath::new("p"),
        needle: "a".to_owned(),
        collation: krishiv_io::Collation::Utf8Binary,
    });
    assert_eq!(scan.filter_pushdown(&contains), FilterPushdown::Unsupported);
    let pushdowns = ScanPushdowns {
        filters: vec![contains, by_partition],
        ..ScanPushdowns::default()
    };
    let source = scan.source(&pushdowns).unwrap();
    assert!(
        source.pushed_predicate().is_some(),
        "recorded for the read set"
    );
    let got = rows(&env.run(Arc::new(source)), &table.schema());
    // The kernel kept the one file of n = 2 (the filter above the scan does the rest).
    let ids: Vec<i64> = got.iter().map(|r| r[0].as_i64().unwrap()).collect();
    assert_eq!(ids, [4]);
}

#[test]
fn a_projection_reads_partition_and_data_columns_in_its_order() {
    let env = Env::fixture("column-mapping-name");
    let table = env.open().unwrap();
    let pushdowns = ScanPushdowns {
        projection: Some(vec![ColumnPath::new("p"), ColumnPath::new("id")]),
        ..ScanPushdowns::default()
    };
    let source = table.delta_scan().build(pushdowns).unwrap();
    let batches = env.run(source);
    let schema = batches[0].schema();
    let names: Vec<&String> = schema.fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, ["p", "id"]);
    let mut got: Vec<(i64, Option<String>)> = batches
        .iter()
        .flat_map(|b| {
            let p = b.column(0).as_string_view().clone();
            let id = b.column(1).as_primitive::<Int64Type>().clone();
            (0..b.num_rows())
                .map(move |r| (id.value(r), (!p.is_null(r)).then(|| p.value(r).to_owned())))
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        [
            (1, Some("p1".to_owned())),
            (2, None),
            (3, Some("p1".to_owned()))
        ]
    );
}

/// The table delta-spark 4.4.1 makes for `delta.enableVariantShredding` (`variantShredding-preview`
/// in both feature lists), once refused, now opens; its shredded rows are read in
/// `READABLE_TABLES` (`variant-shredded*`).
#[test]
fn a_variant_shredding_table_opens() {
    let env = Env::fixture("variant-shredding");
    env.open().unwrap();
}

fn footers_of(e: &Value, file: &str) -> String {
    e["footer_schemas"][file].as_str().unwrap().to_owned()
}

/// The shredded oracle file really is shredded (a `typed_value` group), so the oracle comparison
/// above reads through the Parquet reader's shredded path.
#[test]
fn the_shredded_oracle_table_has_a_shredded_file() {
    let e = expected("variant-shredded");
    let footers = e["footer_schemas"].as_object().unwrap();
    assert!(
        footers
            .values()
            .any(|f| f.as_str().unwrap().contains("typed_value"))
    );
    let ga = expected("variant-shredded-ga");
    let footers = ga["footer_schemas"].as_object().unwrap();
    assert!(
        footers
            .values()
            .any(|f| f.as_str().unwrap().contains("typed_value"))
    );
    // The rows that leave the shape (a string `a`, a missing `b`, another scale of `c.d`) sit
    // in the shredded file, so the shredded read path rebuilds them.
    let files = e["file_of_id"].as_object().unwrap();
    for id in ["200", "201"] {
        let f = files[id].as_str().unwrap();
        assert!(footers_of(&e, f).contains("typed_value"), "{id}");
    }
    let off = expected("variant-shredded-off");
    let footers = off["footer_schemas"].as_object().unwrap();
    assert!(
        footers
            .values()
            .all(|f| !f.as_str().unwrap().contains("typed_value"))
    );
}

/// A protocol the oracle cannot write (section 3.5's rows delta-spark 4.4.1 refuses to create),
/// appended as a new commit to an oracle table.
fn with_commit(name: &str, actions: &[Value]) -> Env {
    let env = Env::fixture(name);
    let log = env.dir.join("_delta_log");
    let next = std::fs::read_dir(&log)
        .unwrap()
        .filter_map(|e| {
            let n = e.unwrap().file_name().into_string().unwrap();
            n.strip_suffix(".json")?.parse::<u64>().ok()
        })
        .max()
        .unwrap()
        + 1;
    let text: String = actions.iter().map(|a| format!("{a}\n")).collect();
    std::fs::write(log.join(format!("{next:020}.json")), text).unwrap();
    env
}

fn protocol(reader: &[&str], writer: &[&str]) -> Value {
    json!({ "protocol": {
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": reader,
        "writerFeatures": writer,
    }})
}

/// The first `metaData` action of the oracle table `name`.
fn metadata_of(name: &str) -> Value {
    std::fs::read_to_string(
        fixtures()
            .join(name)
            .join("_delta_log/00000000000000000000.json"),
    )
    .unwrap()
    .lines()
    .map(|l| serde_json::from_str::<Value>(l).unwrap())
    .find(|a| a.get("metaData").is_some())
    .unwrap()
}

#[test]
fn catalog_managed_read_refused() {
    // A valid catalog-managed protocol (it requires in-commit timestamps, enabled) reaches the
    // kernel's own refusal: no catalog version is given, so no stale log is ever read.
    let mut metadata = metadata_of("vacuum-protocol-check");
    metadata["metaData"]["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    let env = with_commit(
        "vacuum-protocol-check",
        &[
            json!({ "commitInfo": { "timestamp": 1_800_000_000_000_i64, "inCommitTimestamp": 1_800_000_000_000_i64, "operation": "SET TBLPROPERTIES" } }),
            protocol(
                &["vacuumProtocolCheck", "catalogManaged"],
                &["vacuumProtocolCheck", "catalogManaged", "inCommitTimestamp"],
            ),
            metadata,
        ],
    );
    let e = env.open().unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(e.message().contains("catalog-managed"), "{}", e.message());
}

#[test]
fn edited_protocols_are_refused_with_their_classes() {
    let unknown = with_commit(
        "vacuum-protocol-check",
        &[protocol(
            &["vacuumProtocolCheck", "krishivProbeFeature"],
            &["vacuumProtocolCheck", "krishivProbeFeature"],
        )],
    );
    let e = unknown.open().unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaUnsupportedFeaturesForRead,
        "{e}"
    );
    assert!(
        e.message().contains("krishivProbeFeature"),
        "{}",
        e.message()
    );

    // Coordinated commits by configuration: the metadata of the table with one more key.
    let mut metadata = metadata_of("vacuum-protocol-check");
    metadata["metaData"]["configuration"]["delta.coordinatedCommits.commitCoordinator-preview"] =
        json!("dynamodb");
    let coordinated = with_commit("vacuum-protocol-check", &[metadata]);
    let e = coordinated.open().unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(
        e.message().contains("coordinated commits"),
        "{}",
        e.message()
    );
}

#[test]
fn a_reader_version_above_3_is_an_invalid_protocol() {
    let env = with_commit(
        "vacuum-protocol-check",
        &[json!({ "protocol": {
            "minReaderVersion": 4,
            "minWriterVersion": 7,
            "readerFeatures": ["vacuumProtocolCheck"],
            "writerFeatures": ["vacuumProtocolCheck"],
        }})],
    );
    let e = env.open().unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaInvalidProtocolVersion,
        "{e}"
    );
    // The kernel refuses it in its protocol validation (`InvalidProtocol`); the other path,
    // its `Unsupported` reader-version text, is pinned in `features::tests`.
}

/// A catalog-managed protocol without in-commit timestamps is malformed (the protocol requires
/// them): the kernel's validation refuses it first, as `DELTA_INVALID_PROTOCOL_VERSION`, still
/// before any data is read. Pinned so a kernel bump that reorders its checks is noticed.
#[test]
fn catalog_managed_without_in_commit_timestamps_is_an_invalid_protocol() {
    let env = with_commit(
        "vacuum-protocol-check",
        &[protocol(
            &["vacuumProtocolCheck", "catalogManaged"],
            &["vacuumProtocolCheck", "catalogManaged", "inCommitTimestamp"],
        )],
    );
    let e = env.open().unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaInvalidProtocolVersion,
        "{e}"
    );
}

/// An index tells a changed file by its deletes: a file with a deletion vector names it, one
/// without has no text, and every scan unit is named once.
#[test]
fn the_data_files_carry_their_deletion_vectors() {
    use krishiv_exec::planner::TableProvider;

    let env = Env::fixture("deletion-vectors");
    let table = env.open().unwrap();
    let found = table.data_files().unwrap().unwrap();
    assert_eq!(found.version, table.version().to_string());
    assert_eq!(found.files.len(), table.units().len());
    for (file, unit) in found.files.iter().zip(table.units()) {
        let rows = unit.dv.cardinality().unwrap().unwrap();
        assert!(rows > 0);
        assert!(
            file.deletes.starts_with(&format!("{rows}:")),
            "{}",
            file.deletes
        );
        assert!(file.file.size > 0);
    }
    assert!(!table.table_id().is_empty());

    let env = Env::fixture("session-appends");
    let found = env.open().unwrap().data_files().unwrap().unwrap();
    assert!(!found.files.is_empty());
    assert!(found.files.iter().all(|f| f.deletes.is_empty()));
    // Without column mapping a column has no id of its own: its name stands for it.
    assert!(!found.columns.is_empty());
    assert!(found.columns.iter().all(|(name, id)| name == id));
}

/// The name of a data file is the one a scan gives its rows (an index finds its files by it).
#[test]
fn the_data_files_are_named_as_a_scan_names_them() {
    use std::collections::BTreeSet;

    use krishiv_exec::planner::TableProvider;

    for fixture in ["deletion-vectors", "session-appends"] {
        let env = Env::fixture(fixture);
        let table = env.open().unwrap();
        let found = table.data_files().unwrap().unwrap();
        let listed: BTreeSet<Vec<u8>> = found.files.into_iter().map(|f| f.row_file).collect();
        let pushdowns = ScanPushdowns {
            row_id: true,
            ..ScanPushdowns::default()
        };
        let mut scanned = BTreeSet::new();
        for batch in env.run(table.delta_scan().build(pushdowns).unwrap()) {
            let files = batch.column_by_name(krishiv_exec::ROW_FILE_COLUMN).unwrap();
            let files = arrow_cast::cast(files, &ArrowType::Binary).unwrap();
            scanned.extend(
                files
                    .as_binary::<i32>()
                    .iter()
                    .flatten()
                    .map(<[u8]>::to_vec),
            );
        }
        assert!(!scanned.is_empty(), "{fixture}");
        assert_eq!(scanned, listed, "{fixture}");
    }
}

/// The deletion-vector table spans row groups: five of up to 8,332 rows (more than one
/// 8,192-row batch), with deleted rows at both edges of each row group and of each batch.
#[test]
fn deletion_vectors_across_row_groups_and_batches() {
    let e = expected("deletion-vectors");
    let groups: Vec<u64> = serde_json::from_value(e["row_groups"].clone()).unwrap();
    assert!(groups.len() > 1, "{groups:?}");
    assert!(
        groups.iter().any(|g| *g > 8_192),
        "a row group of several batches"
    );
    let env = Env::fixture("deletion-vectors");
    let table = env.open().unwrap();
    assert!(table.units().iter().all(|u| u.dv.has_vector()));
    let batches = env.run(table.delta_scan().build(ScanPushdowns::default()).unwrap());
    // Parquet counts a batch's rows after the selection, so the kept rows come one batch per
    // row group at most: the row-group edges are where krishiv-io slices the file's selection.
    assert!(batches.len() >= groups.len(), "{} batches", batches.len());
    let got = rows(&batches, &table.schema());
    assert_eq!(got, spark_rows("deletion-vectors").unwrap().1);
    let deleted: Vec<i64> = serde_json::from_value(e["deleted_at_edges"].clone()).unwrap();
    for id in deleted {
        assert!(
            !got.iter().any(|r| r[0].as_i64() == Some(id)),
            "{id} is deleted"
        );
        assert!(
            got.iter()
                .any(|r| r[0].as_i64() == Some(id - 2) || r[0].as_i64() == Some(id + 2)),
            "a kept neighbour of {id}"
        );
    }
}

fn pruned_ids(env: &Env, table: &DeltaTable, expr: PushdownExpr) -> Vec<i64> {
    let pushdowns = ScanPushdowns {
        filters: vec![filter(expr)],
        ..ScanPushdowns::default()
    };
    let source = table.delta_scan().source(&pushdowns).unwrap();
    assert!(source.pushed_predicate().is_some());
    let mut ids: Vec<i64> = rows(&env.run(Arc::new(source)), &table.schema())
        .iter()
        .map(|r| r[0].as_i64().unwrap())
        .collect();
    ids.sort_unstable();
    ids
}

/// The kernel prunes what Krishiv's filter would keep a superset of: on a column-mapping table
/// (logical names translated to physical by the kernel), by a NULL partition, under NOT, and by a
/// data column's statistics.
#[test]
fn kernel_pruning_keeps_every_matching_row() {
    let cm = Env::fixture("column-mapping-id");
    let t = cm.open().unwrap();
    // `a2` was renamed from `a`: the stats are under the physical name.
    let ids = pruned_ids(
        &cm,
        &t,
        PushdownExpr::eq(ColumnPath::new("a2"), ScalarValue::Utf8("a3".into())),
    );
    assert!(ids.contains(&3), "{ids:?}");
    assert!(!ids.contains(&1), "a file without a3 is pruned: {ids:?}");

    let pt = Env::fixture("partitioned");
    let t = pt.open().unwrap();
    assert_eq!(
        pruned_ids(&pt, &t, PushdownExpr::IsNull(ColumnPath::new("n"))),
        [2, 6]
    );
    let not_a = PushdownExpr::Not(Box::new(PushdownExpr::eq(
        ColumnPath::new("n"),
        ScalarValue::Int32(1),
    )));
    // NULL partitions fail `NOT (n = 1)` too, but pruning may keep them: a superset.
    let ids = pruned_ids(&pt, &t, not_a);
    for id in [3, 4, 5, 7] {
        assert!(ids.contains(&id), "{ids:?}");
    }
    assert!(!ids.contains(&1), "{ids:?}");
    let ts = PushdownExpr::cmp(
        ColumnPath::new("ts"),
        krishiv_io::CmpOp::GtEq,
        ScalarValue::TimestampMicros(1_704_112_245_123_456),
    );
    let ids = pruned_ids(&pt, &t, ts);
    assert!(
        ids.contains(&1) && ids.contains(&4),
        "µs bound keeps its row: {ids:?}"
    );

    let tw = Env::fixture("type-widening");
    let t = tw.open().unwrap();
    // `id` is a data column: files are pruned by their min/max.
    assert_eq!(
        pruned_ids(
            &tw,
            &t,
            PushdownExpr::eq(ColumnPath::new("id"), ScalarValue::Int64(3))
        ),
        [3]
    );
}

#[test]
fn a_nested_projection_under_column_mapping() {
    for name in ["column-mapping-name", "column-mapping-id"] {
        let env = Env::fixture(name);
        let table = env.open().unwrap();
        let pushdowns = ScanPushdowns {
            projection: Some(vec![
                ColumnPath::new("id"),
                ColumnPath(vec!["s".into(), "x2".into()]),
            ]),
            ..ScanPushdowns::default()
        };
        let batches = env.run(table.delta_scan().build(pushdowns).unwrap());
        let mut got: Vec<(i64, Option<i32>)> = batches
            .iter()
            .flat_map(|b| {
                let id = b.column(0).as_primitive::<Int64Type>().clone();
                let s = b.column(1).as_struct().clone();
                (0..b.num_rows()).map(move |r| {
                    let x = s.column(0).as_primitive::<Int32Type>();
                    (
                        id.value(r),
                        (!s.is_null(r) && !x.is_null(r)).then(|| x.value(r)),
                    )
                })
            })
            .collect();
        got.sort_unstable();
        assert_eq!(got, [(1, Some(100)), (2, None), (3, Some(300))], "{name}");
    }
}

/// The deletion vector is reserved from its cardinality before it is decoded: under a limit
/// below its peak, the read fails with the memory class (and the pool is empty afterwards).
#[test]
fn a_deletion_vector_is_reserved_before_it_is_decoded() {
    let env = Env::with_memory(&MemoryConfig {
        limit: Some(256 << 10),
        ..MemoryConfig::default()
    });
    copy_dir(&fixtures().join("deletion-vectors"), &env.dir);
    let table = env.open().unwrap();
    let cardinality: u64 = table
        .units()
        .iter()
        .map(|u| u.dv.cardinality().unwrap().unwrap())
        .sum();
    assert!(cardinality * 32 > 256 << 10, "{cardinality}");
    let e = env
        .try_run(table.delta_scan().build(ScanPushdowns::default()).unwrap())
        .unwrap_err();
    // The refused request is the DV's peak, from the cardinality, at 32 bytes per row.
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
    let peak = (cardinality + 1) * 32;
    assert!(
        e.message().contains(&format!("acquire {peak} bytes")),
        "{e}"
    );
    assert_eq!(env.query_pool.reserved(), 0);
}

/// A file with a deletion vector has its footer read once, though the metadata cache has no room
/// for it: the footer that sized the vector's selection is the one the scan opens the file with.
#[test]
fn a_file_with_a_deletion_vector_reads_its_footer_once() {
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    copy_dir(&fixtures().join("deletion-vectors"), &dir);
    let io = IoConfig {
        metadata_cache_bytes: 1,
        ..IoConfig::default()
    };
    let env = Env::rooted(tmp, dir, &MemoryConfig::default(), io);
    let table = env.open().unwrap();
    let files = table.units().len() as u64;
    assert!(table.units().iter().all(|u| u.dv.has_vector()));
    let misses = || {
        let counters = env.engine.io().counters();
        counters.cache_misses.load(Ordering::Relaxed)
    };
    let before = misses();
    let batches = env.run(table.delta_scan().build(ScanPushdowns::default()).unwrap());
    assert_eq!(
        rows(&batches, &table.schema()),
        spark_rows("deletion-vectors").unwrap().1
    );
    assert_eq!(misses() - before, files);
}

/// A data file with a deletion vector that is gone is skipped under
/// `spark.sql.files.ignoreMissingFiles`, as one without a vector is, and fails the scan without it
/// (Codex on #744: the vector's metadata read ran before the scan's skip rule).
#[test]
fn a_missing_file_with_a_deletion_vector_follows_ignore_missing_files() {
    let env = Env::fixture("deletion-vectors");
    let table = env.open().unwrap();
    let gone = table.units().iter().find(|u| u.dv.has_vector()).unwrap();
    std::fs::remove_file(env.dir.join(&gone.path)).unwrap();
    let e = env
        .try_run(table.delta_scan().build(ScanPushdowns::default()).unwrap())
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::FailedReadFileFileNotExist,
        "{e}"
    );
    let mut config = Config::new();
    config
        .set("spark.sql.files.ignoreMissingFiles", "true")
        .unwrap();
    let skipping = env
        .rt
        .block_on(DeltaTable::open(env.engine.clone(), None, &config))
        .unwrap();
    let batches = env.run(
        skipping
            .delta_scan()
            .build(ScanPushdowns::default())
            .unwrap(),
    );
    let all = spark_rows("deletion-vectors").unwrap().1.len();
    let got = rows(&batches, &skipping.schema()).len();
    assert!(got < all, "{got} of {all} rows");
}

/// What [`Capture`] keeps of a run: the query and the Delta source's states, built with the
/// run's own task context.
type Captured = (
    Arc<QueryContext>,
    krishiv_exec::GlobalState,
    krishiv_exec::LocalState,
);

/// A source that builds the Delta source's states with the executor's task context and hands
/// them to the test, reading nothing itself.
struct Capture {
    inner: Arc<DeltaScanSource>,
    got: std::sync::Mutex<Option<Captured>>,
}

impl Source for Capture {
    fn name(&self) -> &'static str {
        "Capture"
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn global_state(
        &self,
        ctx: &krishiv_exec::TaskContext,
    ) -> krishiv_exec::Result<krishiv_exec::GlobalState> {
        let global = self.inner.global_state(ctx)?;
        let local = self.inner.local_state(ctx, &global)?;
        *self
            .got
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some((Arc::clone(ctx.query()), Arc::clone(&global), local));
        Ok(global)
    }

    fn max_parallelism(&self, _global: &krishiv_exec::GlobalState) -> usize {
        1
    }

    fn local_state(
        &self,
        ctx: &krishiv_exec::TaskContext,
        global: &krishiv_exec::GlobalState,
    ) -> krishiv_exec::Result<krishiv_exec::LocalState> {
        self.inner.local_state(ctx, global)
    }

    fn get_data<'a>(
        &'a self,
        _local: &'a mut krishiv_exec::LocalState,
        _global: &'a krishiv_exec::GlobalState,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = krishiv_exec::Result<Option<krishiv_types::batch::Batch>>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async { Ok(None) })
    }
}

/// The Delta work of a run (the pushed predicate's re-listing, a deletion vector's read) runs
/// on the table's engine bound to the running query's cancellation, not the planning engine's
/// token: once the query is cancelled, that work ends with `OPERATION_CANCELED`.
#[test]
fn a_cancelled_query_ends_its_delta_work() {
    let cases: [(&str, Vec<PushedFilter>); 2] = [
        (
            "partitioned",
            vec![filter(PushdownExpr::eq(
                ColumnPath::new("n"),
                ScalarValue::Int32(2),
            ))],
        ),
        ("deletion-vectors", Vec::new()),
    ];
    for (name, filters) in cases {
        let env = Env::fixture(name);
        let table = env.open().unwrap();
        let pushdowns = ScanPushdowns {
            filters,
            ..ScanPushdowns::default()
        };
        let source = Arc::new(table.delta_scan().source(&pushdowns).unwrap());
        let capture = Arc::new(Capture {
            inner: Arc::clone(&source),
            got: std::sync::Mutex::new(None),
        });
        env.try_run(Arc::clone(&capture) as Arc<dyn Source>)
            .unwrap();
        let (query, global, mut local) = capture.got.lock().unwrap().take().unwrap();
        query.fail(krishiv_common::error::OperationCanceled {}.into());
        let e = env
            .block_on(source.get_data(&mut local, &global))
            .map(|b| b.map(|b| b.num_rows()))
            .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::OperationCanceled,
            "{name}: {e}"
        );
    }
}

/// A Variant column carries the engine's type tag (the Arrow extension name), as the engine's
/// own Variant fields do, so a union of the scan with a column the engine made agrees on its
/// type (krishiv-exec `physical::same_columns`).
#[test]
fn a_variant_column_carries_the_engines_type_tag() {
    let env = Env::fixture("variant");
    let table = env.open().unwrap();
    let schema = table.schema();
    let v = schema.field_with_name("v").unwrap();
    let engine = krishiv_types::DataType::Variant.to_arrow_field("v", true);
    for (k, value) in engine.metadata() {
        assert_eq!(v.metadata().get(k), Some(value), "{k}");
    }
}
