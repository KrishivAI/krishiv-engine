// SPDX-License-Identifier: Apache-2.0
//! `uuid`, `fixed`, `binary` and `variant` columns written (P4-W2 V3-T), against what Spark 4.1.0 +
//! iceberg-spark-runtime 1.12.0 wrote for the same rows (`tests/fixtures/iceberg-1.12.0/type_writes.json`,
//! `tests/scripts/gen_iceberg_type_write_goldens.py`): the partition directory, the Parquet schema, the counts and
//! bounds, the rows read back, and the reason a bad value is refused for.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
use iceberg::spec::{
    FormatVersion, ListType, MapType, NestedField, PartitionSpec, PrimitiveType, Schema,
    StructType, TableMetadata, Transform, Type, VariantType,
};
use iceberg::{Catalog, NamespaceIdent, TableCreation};
use krishiv_common::error::ErrorClass;
use parquet::basic::{LogicalType, Repetition, Type as Physical};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::Type as ParquetType;
use serde_json::Value;

use super::append::{prepare_attempt, write_new_manifests};
use super::append_tests::{MAX, commit, ids, now};
use super::data_file::{WrittenDataFile, data_file};
use super::provider_tests::{Env, Session, env, json_row, provider_session, render, session};
use super::table::IcebergTable;
use super::write::{DEFAULT_MAX_OPEN_FILES, IcebergClustering};
use super::write_tests::{local, parquet_files, write_all, writer};
use crate::plan::VersionSpec;

/// `text` split on its top-level commas.
fn split(text: &str) -> Vec<&str> {
    let (mut depth, mut start, mut out) = (0, 0, Vec::new());
    for (i, c) in text.char_indices() {
        match c {
            '<' => depth += 1,
            '>' => depth -= 1,
            ',' if depth == 0 => {
                out.push(text[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(text[start..].trim());
    out
}

/// The fields of `text` (`name<sep>type, ...`). Their ids count up from `next`, a field before its children; creating
/// the table numbers them again.
fn fields(text: &str, sep: &str, next: &mut i32) -> Vec<Arc<NestedField>> {
    split(text)
        .into_iter()
        .map(|f| {
            let (name, ty) = f.split_once(sep).unwrap();
            let id = take(next);
            NestedField::optional(id, name, iceberg_type(ty.trim(), next)).into()
        })
        .collect()
}

fn take(next: &mut i32) -> i32 {
    *next += 1;
    *next
}

fn iceberg_type(text: &str, next: &mut i32) -> Type {
    let inner = |prefix: &str| text.strip_prefix(prefix)?.strip_suffix('>');
    if let Some(t) = inner("struct<") {
        return Type::Struct(StructType::new(fields(t, ":", next)));
    }
    if let Some(t) = inner("list<") {
        let id = take(next);
        let element = NestedField::list_element(id, iceberg_type(t, next), false);
        return Type::List(ListType::new(element.into()));
    }
    if let Some(t) = inner("map<") {
        let [k, v] = split(t)[..] else {
            panic!("{text}")
        };
        let (key, value) = (take(next), take(next));
        return Type::Map(MapType::new(
            NestedField::map_key_element(key, iceberg_type(k, next)).into(),
            NestedField::map_value_element(value, iceberg_type(v, next), false).into(),
        ));
    }
    if let Some(n) = text
        .strip_prefix("fixed[")
        .and_then(|t| t.strip_suffix(']'))
    {
        return Type::Primitive(PrimitiveType::Fixed(n.parse().unwrap()));
    }
    match text {
        "uuid" => Type::Primitive(PrimitiveType::Uuid),
        "binary" => Type::Primitive(PrimitiveType::Binary),
        "string" => Type::Primitive(PrimitiveType::String),
        "variant" => Type::Variant(VariantType),
        other => panic!("{other}"),
    }
}

/// The partition field of `text`: the source column, the field's name (Spark's) and the transform.
fn partition(text: &str) -> (&str, String, Transform) {
    let Some((name, args)) = text.strip_suffix(')').and_then(|t| t.split_once('(')) else {
        return (text, text.to_owned(), Transform::Identity);
    };
    let (n, column) = args.split_once(", ").unwrap();
    let n = n.parse().unwrap();
    match name {
        "bucket" => (column, format!("{column}_bucket"), Transform::Bucket(n)),
        "truncate" => (column, format!("{column}_trunc"), Transform::Truncate(n)),
        other => panic!("{other}"),
    }
}

/// The table of a case, and its metadata location.
fn create(env: &Env, case: &Value) -> (TableMetadata, String) {
    let schema = Schema::builder()
        .with_fields(fields(case["columns"].as_str().unwrap(), " ", &mut 0))
        .build()
        .unwrap();
    let mut spec = PartitionSpec::builder(schema.clone()).with_spec_id(0);
    let by = case["partition"].as_str().unwrap();
    if !by.is_empty() {
        let (source, name, transform) = partition(by);
        spec = spec.add_partition_field(source, name, transform).unwrap();
    }
    let creation = TableCreation::builder()
        .name("t".to_owned())
        .schema(schema)
        .partition_spec(spec.build().unwrap().into_unbound())
        .format_version(FormatVersion::V3)
        .build();
    let t = env
        .rt
        .block_on(
            env.catalog
                .create_table(&NamespaceIdent::new("db".to_owned()), creation),
        )
        .unwrap();
    let location = t.metadata_location().unwrap().to_owned();
    (t.metadata().clone(), location)
}

/// The rows of a case's `source` query, its columns named as the table's.
fn source(case: &Value, m: &TableMetadata) -> Vec<RecordBatch> {
    let names = m.current_schema().as_struct().fields();
    session(Vec::new())
        .run(case["source"].as_str().unwrap())
        .unwrap()
        .into_iter()
        .map(|b| {
            let schema = b.schema();
            assert_eq!(schema.fields().len(), names.len());
            let fields: Vec<_> = schema
                .fields()
                .iter()
                .zip(names)
                .map(|(f, n)| f.as_ref().clone().with_name(&n.name))
                .collect();
            RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), b.columns().to_vec()).unwrap()
        })
        .collect()
}

/// `t` and what is in it as parquet-java prints them, without `required` and `optional`: Spark takes those from the
/// query's nullability.
pub(super) fn parquet_text(t: &ParquetType, depth: usize, out: &mut Vec<String>) {
    let info = t.get_basic_info();
    let repeated = info.has_repetition() && info.repetition() == Repetition::REPEATED;
    let mut line = "  ".repeat(depth);
    if repeated {
        line.push_str("repeated ");
    }
    match t {
        ParquetType::GroupType { .. } => line.push_str("group"),
        ParquetType::PrimitiveType {
            physical_type,
            type_length,
            ..
        } => match physical_type {
            Physical::BYTE_ARRAY => line.push_str("binary"),
            Physical::FIXED_LEN_BYTE_ARRAY => {
                line.push_str(&format!("fixed_len_byte_array({type_length})"));
            }
            Physical::INT32 => line.push_str("int32"),
            Physical::INT64 => line.push_str("int64"),
            other => panic!("{other}"),
        },
    }
    line.push_str(&format!(" {}", info.name()));
    if let Some(l @ (LogicalType::Geometry(_) | LogicalType::Geography(_))) =
        info.logical_type_ref()
    {
        // Our own text, CRS and edges included: compared between two files only.
        line.push_str(&format!(" ({l:?})"));
    } else if let Some(l) = info.logical_type_ref() {
        line.push_str(match l {
            LogicalType::Uuid => " (UUID)",
            LogicalType::String => " (STRING)",
            LogicalType::List => " (LIST)",
            LogicalType::Map => " (MAP)",
            LogicalType::Variant(v) if v.specification_version == Some(1) => " (VARIANT(1))",
            other => panic!("{other:?}"),
        });
    }
    if info.has_id() {
        line.push_str(&format!(" = {}", info.id()));
    }
    if t.is_group() {
        out.push(line + " {");
        for f in t.get_fields() {
            parquet_text(f, depth + 1, out);
        }
        out.push("  ".repeat(depth) + "}");
    } else {
        out.push(line + ";");
    }
}

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A written file as the fixture describes one. `root` is the table's location.
fn describe(f: &WrittenDataFile, root: &str) -> String {
    let file = std::fs::File::open(local(&f.location)).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let mut lines = Vec::new();
    for t in reader.metadata().file_metadata().schema().get_fields() {
        parquet_text(t, 1, &mut lines);
    }
    let path = f.location.strip_prefix(root).unwrap();
    let directory = path.trim_start_matches('/').rsplit_once('/').unwrap().0;
    let bounds = |b: &BTreeMap<i32, Vec<u8>>| -> BTreeMap<String, String> {
        b.iter().map(|(k, v)| (k.to_string(), hex(v))).collect()
    };
    let counts = |c: &BTreeMap<i32, u64>| -> BTreeMap<String, u64> {
        c.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    };
    description(
        directory,
        &lines,
        &serde_json::json!({
            "value_counts": counts(&f.metrics.value_counts),
            "null_value_counts": counts(&f.metrics.null_counts),
            "lower_bounds": bounds(&f.metrics.lower_bounds),
            "upper_bounds": bounds(&f.metrics.upper_bounds),
        }),
    )
}

/// A file of the fixture, as [`describe`] gives ours.
fn spark_file(f: &Value) -> String {
    let text = f["parquet"].as_str().unwrap();
    let lines: Vec<String> = text
        .lines()
        .filter(|l| l.starts_with("  "))
        .map(|l| l.replacen("required ", "", 1).replacen("optional ", "", 1))
        .collect();
    description(f["directory"].as_str().unwrap(), &lines, f)
}

fn description(directory: &str, parquet: &[String], metrics: &Value) -> String {
    let mut out = format!("{directory}\n{}\n", parquet.join("\n"));
    for key in [
        "value_counts",
        "null_value_counts",
        "lower_bounds",
        "upper_bounds",
    ] {
        out.push_str(&format!("{key} {}\n", metrics[key]));
    }
    out
}

/// The table after a commit of `files`, as `t`.
pub(super) fn committed(
    env: &Env,
    m: &TableMetadata,
    location: &str,
    files: &[WrittenDataFile],
) -> Session {
    let table = commit_files(env, m, location, files);
    provider_session(env.provider(&table, &VersionSpec::Current).unwrap())
}

/// The table after a commit of `files`.
pub(super) fn commit_files(
    env: &Env,
    m: &TableMetadata,
    location: &str,
    files: &[WrittenDataFile],
) -> IcebergTable {
    let schema = m.current_schema();
    let entries = files
        .iter()
        .map(|f| (f.spec_id, data_file(f, schema).unwrap()))
        .collect();
    let io = env.reg.file_io();
    let attempt = env.rt.block_on(async {
        let mut new = write_new_manifests(&io, m, entries, 501, "uuid-501", &mut Vec::new())
            .await
            .unwrap();
        prepare_attempt(&io, m, &mut new, ids("w1"), now(m), MAX)
            .await
            .unwrap()
    });
    let (_, location) = commit(env, m, location, &attempt, 1);
    env.rt
        .block_on(IcebergTable::load(&env.reg, &location, "db", "t"))
        .unwrap()
}

/// The rows of the table after a commit of `files`, read through SQL.
fn read_back(
    env: &Env,
    m: &TableMetadata,
    location: &str,
    files: &[WrittenDataFile],
) -> Vec<String> {
    let rows = committed(env, m, location, files)
        .run("SELECT to_json(struct(*)) FROM t")
        .unwrap();
    let mut rows: Vec<String> = render(&rows)
        .iter()
        .map(|r| json_row(serde_json::from_str(r).unwrap_or_else(|e| panic!("{r}: {e}"))))
        .collect();
    rows.sort();
    rows
}

#[test]
fn files_and_refusals_are_sparks() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0/type_writes.json");
    let fixture: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    let (mut written, mut refused, mut wrong) = (0, 0, Vec::new());
    for case in cases {
        let name = case["case"].as_str().unwrap();
        let mut check = |what: &str, ours: String, spark: String| {
            if ours != spark {
                wrong.push(format!("{name}: {what}\nours\n{ours}\nspark\n{spark}"));
            }
        };
        let env = env();
        let (m, location) = create(&env, case);
        // Spark writes this one; iceberg-rust 0.11 cannot (see
        // `refuse_uuid_identity`), so it is refused before any file.
        if name == "uuid identity partition" {
            let result = IcebergClustering::new(&m).map(|_| ());
            let error = result.expect_err(name).to_string();
            assert!(error.contains("identity of a uuid column"), "{error}");
            refused += 1;
            continue;
        }
        let batches = source(case, &m);
        let mut w = writer(&env, &m, DEFAULT_MAX_OPEN_FILES);
        if let Some(error) = case.get("error") {
            let result = env.rt.block_on(async {
                for b in &batches {
                    w.write(b).await?;
                }
                Ok::<_, krishiv_common::error::KrishivError>(())
            });
            env.rt.block_on(w.abort());
            let last = error.as_array().unwrap().last().unwrap();
            let want = last["message"].as_str().unwrap();
            match result {
                Ok(()) => check("written", String::new(), want.to_owned()),
                Err(e) => {
                    assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed, "{name}: {e}");
                    let cause = e.causes().last().map(ToString::to_string);
                    let cause = cause.unwrap_or_default();
                    if !cause.contains(want) {
                        check("cause", cause, want.to_owned());
                    }
                }
            }
            check(
                "files left",
                parquet_files(&local(m.location())).join("\n"),
                String::new(),
            );
            refused += 1;
            continue;
        }
        let files = write_all(&env, w, &batches);
        let mut ours: Vec<String> = files.iter().map(|f| describe(f, m.location())).collect();
        let spark = case["files"].as_array().unwrap();
        let mut spark: Vec<String> = spark.iter().map(spark_file).collect();
        ours.sort();
        spark.sort();
        check("files", ours.join("\n"), spark.join("\n"));
        let rows = case["rows"].as_array().unwrap();
        let mut rows: Vec<String> = rows.iter().cloned().map(json_row).collect();
        rows.sort();
        let ours = read_back(&env, &m, &location, &files);
        check("rows", ours.join("\n"), rows.join("\n"));
        written += 1;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    assert_eq!((written, refused), (13, 12), "cases");
}
