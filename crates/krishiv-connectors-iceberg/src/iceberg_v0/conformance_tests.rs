// SPDX-License-Identifier: Apache-2.0
//! Apache Iceberg's own reference tables
//! (`tests/fixtures/iceberg-verification/`): a full scan of every snapshot
//! returns exactly the rows of the table's `expected/scan.json`, keyed by
//! field id.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types as at;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType as A, TimeUnit};
use iceberg::spec::{NestedField, PrimitiveType, Type};
use krishiv_exec::planner::TableProvider;
use krishiv_types::{DataType, StructField, StructType};
use serde_json::{Map, Value, json};

use super::lineage::{LAST_UPDATED, LAST_UPDATED_FIELD_ID, ROW_ID, ROW_ID_FIELD_ID};
use super::lineage_tests::Lineage;
use super::provider_tests::{Env, env_in, session};
use super::table::IcebergTable;
use crate::plan::VersionSpec;

fn fixtures() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-verification")
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02X}")).collect()
}

fn timestamp(micros: i64, zone: &str) -> String {
    let (days, of_day) = (
        micros.div_euclid(86_400_000_000),
        micros.rem_euclid(86_400_000_000),
    );
    let date = at::Date32Type::to_naive_date_opt(i32::try_from(days).unwrap()).unwrap();
    let s = of_day / 1_000_000;
    format!(
        "{date}T{:02}:{:02}:{:02}.{:06}{zone}",
        s / 3600,
        s / 60 % 60,
        s % 60,
        of_day % 1_000_000
    )
}

fn decimal(unscaled: i128, scale: i8) -> String {
    let scale = usize::try_from(scale).unwrap();
    let digits = format!("{:0>w$}", unscaled.unsigned_abs(), w = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let sign = if unscaled < 0 { "-" } else { "" };
    let point = if scale == 0 { "" } else { "." };
    format!("{sign}{whole}{point}{fraction}")
}

/// The value at `row` of `a`, in the fixtures' encoding of the Iceberg type `t`.
fn value(a: &dyn Array, t: &Type, row: usize) -> Value {
    if a.is_null(row) {
        return Value::Null;
    }
    match (t, a.data_type()) {
        (Type::Struct(s), A::Struct(_)) => {
            let a = a.as_struct();
            let fields = s.fields().iter().zip(a.columns());
            Value::Object(
                fields
                    .map(|(f, c)| (f.id.to_string(), value(c.as_ref(), &f.field_type, row)))
                    .collect(),
            )
        }
        (Type::List(l), A::List(_)) => {
            let items = a.as_list::<i32>().value(row);
            let t = &l.element_field.field_type;
            (0..items.len())
                .map(|i| value(items.as_ref(), t, i))
                .collect()
        }
        (Type::Map(m), A::Map(..)) => {
            let entries = a.as_map().value(row);
            let side = |column: usize, t: &Type| -> Vec<Value> {
                (0..entries.len())
                    .map(|i| value(entries.column(column).as_ref(), t, i))
                    .collect()
            };
            json!({
                "keys": side(0, &m.key_field.field_type),
                "values": side(1, &m.value_field.field_type),
            })
        }
        (Type::Primitive(p), dt) => primitive(a, p, dt, row),
        (t, dt) => panic!("Iceberg {t} read as {dt}"),
    }
}

fn primitive(a: &dyn Array, p: &PrimitiveType, dt: &A, row: usize) -> Value {
    match dt {
        A::Boolean => json!(a.as_boolean().value(row)),
        A::Int32 => json!(a.as_primitive::<at::Int32Type>().value(row)),
        A::Int64 => json!(a.as_primitive::<at::Int64Type>().value(row).to_string()),
        A::Float32 => json!(f64::from(a.as_primitive::<at::Float32Type>().value(row))),
        A::Float64 => json!(a.as_primitive::<at::Float64Type>().value(row)),
        A::Decimal64(_, s) => json!(decimal(
            a.as_primitive::<at::Decimal64Type>().value(row).into(),
            *s
        )),
        A::Decimal128(_, s) => json!(decimal(
            a.as_primitive::<at::Decimal128Type>().value(row),
            *s
        )),
        A::Date32 => json!(
            at::Date32Type::to_naive_date_opt(a.as_primitive::<at::Date32Type>().value(row))
                .unwrap()
                .to_string()
        ),
        A::Timestamp(TimeUnit::Microsecond, _) => {
            let micros = a.as_primitive::<at::TimestampMicrosecondType>().value(row);
            let zone = if matches!(p, PrimitiveType::Timestamptz) {
                "+00:00"
            } else {
                ""
            };
            json!(timestamp(micros, zone))
        }
        A::Utf8View => json!(a.as_string_view().value(row)),
        A::Utf8 => json!(a.as_string::<i32>().value(row)),
        A::BinaryView => json!(hex(a.as_binary_view().value(row))),
        A::Binary => json!(hex(a.as_binary::<i32>().value(row))),
        A::FixedSizeBinary(_) => json!(hex(a.as_fixed_size_binary().value(row))),
        other => panic!("Iceberg {p} read as {other}"),
    }
}

fn rows(batches: &[RecordBatch], schema: &iceberg::spec::Schema) -> Vec<Value> {
    let fields = schema.as_struct().fields();
    let mut out = Vec::new();
    for b in batches {
        assert_eq!(b.num_columns(), fields.len());
        for r in 0..b.num_rows() {
            let row: Map<String, Value> = fields
                .iter()
                .zip(b.columns())
                .map(|(f, c)| (f.id.to_string(), value(c.as_ref(), &f.field_type, r)))
                .collect();
            out.push(Value::Object(row));
        }
    }
    out
}

/// The one reference table with a `time` column, which Spark's Iceberg
/// integration refuses (`TypeToSparkType`), so Krishiv does too.
const TIME_TABLE: &str = "v2/primitive-types-parquet-data";

/// The one reference table whose `expected/scan.json` leaves out a snapshot
/// that its metadata lists (the first of its two), against the corpus's own
/// README. Only the listed one can be compared.
const CURRENT_SNAPSHOT_ONLY: &str = "v3/initial-default-parquet-data";

/// Asserts that the table at `metadata` is refused for its `time` column, then
/// writes a copy of its metadata file without that column to
/// `/tmp/without-time.metadata.json` in `env`'s store. The column's field id.
fn remove_time_column(env: &Env, metadata: &str, file: &Path) -> String {
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, metadata, "db", "t"))
        .unwrap();
    let refused = table.snapshot(&VersionSpec::Current).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("Spark does not support time fields"),
        "{refused}"
    );
    let mut document = read_json(file);
    let mut removed = None;
    for schema in document["schemas"].as_array_mut().unwrap() {
        let fields = schema["fields"].as_array_mut().unwrap();
        fields.retain(|f| {
            let time = f["type"] == "time";
            if time {
                removed = Some(f["id"].to_string());
            }
            !time
        });
    }
    std::fs::write(
        env.dir.path().join("tmp/without-time.metadata.json"),
        serde_json::to_vec(&document).unwrap(),
    )
    .unwrap();
    removed.unwrap()
}

/// `schema` followed by the two row lineage columns under their reserved ids.
fn with_lineage_fields(schema: iceberg::spec::Schema) -> iceberg::spec::Schema {
    let long = iceberg::spec::Type::Primitive(PrimitiveType::Long);
    let fields = [
        (ROW_ID_FIELD_ID, ROW_ID),
        (LAST_UPDATED_FIELD_ID, LAST_UPDATED),
    ]
    .map(|(id, name)| Arc::new(NestedField::optional(id, name, long.clone())));
    schema.into_builder().with_fields(fields).build().unwrap()
}

/// Every snapshot of the reference table `name`; the differences found.
fn check(name: &str) -> Vec<String> {
    let root = fixtures().join("reference-tables");
    let index = read_json(&root.join("index.json"));
    let entry = index["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == name)
        .unwrap();
    // The metadata names `/tmp/iceberg-verification/...`: a store rooted at a
    // temporary folder, with a link there to the fixtures.
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("tmp")).unwrap();
    std::os::unix::fs::symlink(fixtures(), dir.path().join("tmp/iceberg-verification")).unwrap();
    let store = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let env = env_in(dir, Arc::new(store), krishiv_io::IoConfig::default());
    let mut metadata = format!(
        "file:/tmp/iceberg-verification/reference-tables/{}",
        entry["metadata"].as_str().unwrap()
    );
    let without_time = (name == TIME_TABLE).then(|| {
        let id = remove_time_column(
            &env,
            &metadata,
            &root.join(entry["metadata"].as_str().unwrap()),
        );
        metadata = "file:/tmp/without-time.metadata.json".to_owned();
        id
    });
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &metadata, "db", "t"))
        .unwrap();
    let expected = read_json(&root.join(name).join("expected/scan.json"));
    let snapshots = expected["snapshots"].as_array().unwrap();
    let listed = table.table.metadata().snapshots().count();
    if name == CURRENT_SNAPSHOT_ONLY {
        let current = table.table.metadata().current_snapshot_id().unwrap();
        assert_eq!((snapshots.len(), listed), (1, 2), "{name}");
        assert_eq!(snapshots[0]["snapshot-id"], current.to_string(), "{name}");
    } else {
        assert_eq!(snapshots.len(), listed, "{name}");
    }
    let mut differences = Vec::new();
    for snapshot in snapshots {
        let id: i64 = snapshot["snapshot-id"].as_str().unwrap().parse().unwrap();
        let version = VersionSpec::Id(id);
        let read = table.snapshot(&version).unwrap();
        let schema = table.table.metadata().schema_by_id(read.schema_id).unwrap();
        let provider = match env.provider(&table, &version) {
            Ok(provider) => provider,
            Err(e) => {
                differences.push(format!("{name}@{id}: {e}"));
                continue;
            }
        };
        // The reference rows of a row-lineage table also hold `_row_id` and
        // `_last_updated_sequence_number`, which only the lineage scan reads.
        let lineage = snapshot["rows"][0]
            .get(ROW_ID_FIELD_ID.to_string())
            .is_some();
        let mut columns = read.schema.fields().to_vec();
        let mut schema = schema.as_ref().clone();
        let provider: Arc<dyn TableProvider> = if lineage {
            columns.push(StructField::new(ROW_ID, DataType::Long, true));
            columns.push(StructField::new(LAST_UPDATED, DataType::Long, true));
            schema = with_lineage_fields(schema);
            Arc::new(Lineage(provider.lineage_scan().unwrap()))
        } else {
            Arc::new(provider)
        };
        let session = session(vec![("t", StructType::new(columns), provider)]);
        let mut actual = match session.run("SELECT * FROM t") {
            Ok(batches) => rows(&batches, &schema),
            Err(e) => {
                differences.push(format!("{name}@{id}: {e}"));
                continue;
            }
        };
        for row in snapshot["rows"].as_array().unwrap() {
            let mut row = row.clone();
            if let Some(id) = &without_time {
                row.as_object_mut().unwrap().remove(id);
            }
            match actual.iter().position(|a| *a == row) {
                Some(i) => drop(actual.swap_remove(i)),
                None => differences.push(format!("{name}@{id}: missing {row}")),
            }
        }
        for row in actual {
            differences.push(format!("{name}@{id}: unexpected {row}"));
        }
    }
    differences
}

#[test]
fn every_reference_table_scans_to_its_expected_rows() {
    let index = read_json(&fixtures().join("reference-tables/index.json"));
    let mut differences = Vec::new();
    for table in index["tables"].as_array().unwrap() {
        differences.extend(check(table["name"].as_str().unwrap()));
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
