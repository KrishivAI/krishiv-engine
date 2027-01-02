// SPDX-License-Identifier: Apache-2.0
//! The metadata tables of `tests/fixtures/iceberg-1.12.0/metadata-tables` against the rows and schemas Spark with
//! Iceberg 1.12.0 reads from the same files (`tests/scripts/gen_iceberg_metadata_table_goldens.py`).

use std::path::PathBuf;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use serde_json::{Map, Value, json};

use super::metadata_tables::MetadataTableKind;
use super::oracle_tests::{Oracle, open_at};

pub(super) fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0/metadata-tables")
}

pub(super) fn goldens() -> Value {
    let text = std::fs::read_to_string(root().join("tables.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

pub(super) fn open(name: &str) -> Oracle {
    let dir = format!("wh/md/{name}/metadata");
    let version = std::fs::read_to_string(root().join(&dir).join("version-hint.text")).unwrap();
    let metadata = format!("file:/{dir}/v{}.metadata.json", version.trim());
    open_at(&root(), name, &metadata)
}

/// Bytes in the form the generator writes them.
fn hex(bytes: &[u8]) -> Value {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    json!({ "hex": hex })
}

/// One Arrow value in the form the generator writes a Spark value.
fn value(array: &dyn Array, i: usize) -> Value {
    if array.is_null(i) {
        return Value::Null;
    }
    let number = |v: f64| {
        serde_json::Number::from_f64(v).map_or_else(
            || {
                let text = if v.is_nan() {
                    "nan"
                } else if v > 0.0 {
                    "inf"
                } else {
                    "-inf"
                };
                json!(text)
            },
            Value::Number,
        )
    };
    match array.data_type() {
        DataType::Boolean => json!(array.as_boolean().value(i)),
        DataType::Int32 => json!(array.as_primitive::<Int32Type>().value(i)),
        DataType::Int64 => json!(array.as_primitive::<Int64Type>().value(i)),
        DataType::Float32 => number(f64::from(array.as_primitive::<Float32Type>().value(i))),
        DataType::Float64 => number(array.as_primitive::<Float64Type>().value(i)),
        DataType::Utf8View => json!(array.as_string_view().value(i)),
        DataType::Binary => hex(array.as_binary::<i32>().value(i)),
        DataType::BinaryView => hex(array.as_binary_view().value(i)),
        DataType::Decimal32(..) => {
            json!(array.as_primitive::<Decimal32Type>().value_as_string(i))
        }
        DataType::Decimal64(..) => {
            json!(array.as_primitive::<Decimal64Type>().value_as_string(i))
        }
        DataType::Decimal128(..) => {
            json!(array.as_primitive::<Decimal128Type>().value_as_string(i))
        }
        DataType::Date32 => {
            let date = array.as_primitive::<Date32Type>().value_as_date(i).unwrap();
            json!(date.to_string())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let at = array
                .as_primitive::<TimestampMicrosecondType>()
                .value_as_datetime(i)
                .unwrap();
            // Python's `isoformat`: six digits of a second, or none.
            let fraction = if at.and_utc().timestamp_subsec_micros() == 0 {
                ""
            } else {
                "%.6f"
            };
            json!(
                at.format(&format!("%Y-%m-%dT%H:%M:%S{fraction}"))
                    .to_string()
            )
        }
        DataType::Struct(fields) => {
            let array = array.as_struct();
            let mut out = Map::new();
            for (field, column) in fields.iter().zip(array.columns()) {
                out.insert(field.name().clone(), value(column.as_ref(), i));
            }
            Value::Object(out)
        }
        DataType::List(_) => {
            let items = array.as_list::<i32>().value(i);
            (0..items.len()).map(|j| value(items.as_ref(), j)).collect()
        }
        DataType::Map(..) => {
            let entries = array.as_map().value(i);
            let mut out: Vec<Value> = (0..entries.len())
                .map(|j| {
                    json!([
                        value(entries.column(0).as_ref(), j),
                        value(entries.column(1).as_ref(), j)
                    ])
                })
                .collect();
            out.sort_by_key(|pair| (pair[0].as_i64(), pair[0].to_string()));
            Value::Array(out)
        }
        other => panic!("no golden form for {other}"),
    }
}

pub(super) fn rows(batch: &RecordBatch) -> Vec<Value> {
    let schema = batch.schema();
    let mut out: Vec<Value> = (0..batch.num_rows())
        .map(|i| {
            let row: Map<String, Value> = schema
                .fields()
                .iter()
                .zip(batch.columns())
                .map(|(f, c)| (f.name().clone(), value(c.as_ref(), i)))
                .collect();
            Value::Object(row)
        })
        .collect();
    out.sort_by_key(ToString::to_string);
    out
}

fn id(field: &Field) -> i64 {
    field
        .metadata()
        .get(krishiv_io::FIELD_ID_KEY)
        .unwrap_or_else(|| panic!("{} has no field id", field.name()))
        .parse()
        .unwrap()
}

/// The Arrow type as Iceberg's schema JSON, which the golden holds.
fn iceberg_type(of: &DataType) -> Value {
    match of {
        DataType::Boolean => json!("boolean"),
        DataType::Int32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Float32 => json!("float"),
        DataType::Float64 => json!("double"),
        DataType::Utf8View => json!("string"),
        DataType::Binary | DataType::BinaryView => json!("binary"),
        DataType::Date32 => json!("date"),
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            json!(format!("decimal({p}, {s})"))
        }
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            json!(if zone.is_some() {
                "timestamptz"
            } else {
                "timestamp"
            })
        }
        DataType::Struct(fields) => json!({ "type": "struct", "fields": iceberg_fields(fields) }),
        DataType::List(item) => json!({
            "type": "list",
            "element-id": id(item),
            "element": iceberg_type(item.data_type()),
            "element-required": !item.is_nullable(),
        }),
        DataType::Map(entries, _) => {
            let DataType::Struct(pair) = entries.data_type() else {
                panic!("a map without entries")
            };
            json!({
                "type": "map",
                "key-id": id(&pair[0]),
                "key": iceberg_type(pair[0].data_type()),
                "value-id": id(&pair[1]),
                "value": iceberg_type(pair[1].data_type()),
                "value-required": !pair[1].is_nullable(),
            })
        }
        other => panic!("no Iceberg type for {other}"),
    }
}

fn iceberg_fields(fields: &Fields) -> Vec<Value> {
    fields
        .iter()
        .map(|f| {
            json!({
                "id": id(f),
                "name": f.name(),
                "required": !f.is_nullable(),
                "type": iceberg_type(f.data_type()),
            })
        })
        .collect()
}

/// The golden's schema without its documentation, and with the types Spark has no own type for as Spark reads them.
fn normal(schema: &Value) -> Value {
    match schema {
        Value::Object(o) => o
            .iter()
            .filter(|(k, _)| !matches!(k.as_str(), "doc" | "schema-id" | "identifier-field-ids"))
            .map(|(k, v)| {
                let v = match (k.as_str(), v.as_str()) {
                    ("type" | "element" | "key" | "value", Some("uuid")) => json!("string"),
                    ("type" | "element" | "key" | "value", Some(t)) if t.starts_with("fixed[") => {
                        json!("binary")
                    }
                    _ => normal(v),
                };
                (k.clone(), v)
            })
            .collect(),
        Value::Array(a) => a.iter().map(normal).collect(),
        other => other.clone(),
    }
}

/// The first place two values differ, so that a failure of a wide row stays readable.
pub(super) fn difference(at: &str, ours: &Value, spark: &Value) -> Option<String> {
    match (ours, spark) {
        (Value::Object(a), Value::Object(b)) if a.keys().eq(b.keys()) => a
            .iter()
            .find_map(|(k, v)| difference(&format!("{at}.{k}"), v, &b[k])),
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => a
            .iter()
            .zip(b)
            .enumerate()
            .find_map(|(i, (v, w))| difference(&format!("{at}[{i}]"), v, w)),
        _ if ours == spark => None,
        _ => {
            let cut = |v: &Value| v.to_string().chars().take(300).collect::<String>();
            Some(format!("{at}: {} instead of {}", cut(ours), cut(spark)))
        }
    }
}

#[test]
fn every_metadata_table_is_what_spark_reads() {
    let goldens = goldens();
    let pool = TreePool::new(&MemoryConfig::default()).child("metadata", None);
    let mut wrong = Vec::new();
    let mut compared = 0;
    for (name, golden) in goldens["tables"].as_object().unwrap() {
        let oracle = open(name);
        for kind in MetadataTableKind::ALL {
            let at = format!("{name}.{}", kind.name());
            let golden = &golden["metadata_tables"][kind.name()];
            assert!(golden["rows"].is_array(), "{at} has no golden rows");
            let batch = match oracle
                .rt
                .block_on(oracle.table.metadata_table(kind, None, &pool))
            {
                Ok(batch) => batch,
                Err(e) => {
                    wrong.push(format!("{at}: {e}"));
                    continue;
                }
            };
            compared += 1;
            let ours = json!(iceberg_fields(batch.schema().fields()));
            wrong.extend(difference(
                &format!("{at} schema"),
                &ours,
                &normal(&golden["iceberg_schema"]["fields"]),
            ));
            let mut spark = golden["rows"].as_array().unwrap().clone();
            spark.sort_by_key(ToString::to_string);
            wrong.extend(difference(&at, &json!(rows(&batch)), &json!(spark)));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} differences:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    assert_eq!(compared, 6 * 16);
}

/// The snapshot a golden's `VERSION AS OF` names: a snapshot id, or a tag or branch of the table.
fn version(oracle: &Oracle, sql: &str) -> i64 {
    let (_, selector) = sql.split_once(" VERSION AS OF ").unwrap();
    match selector.strip_prefix('\'') {
        Some(name) => {
            let name = name.trim_end_matches('\'');
            let metadata = oracle.table.table.metadata();
            metadata.snapshot_for_ref(name).unwrap().snapshot_id()
        }
        None => selector.parse().unwrap(),
    }
}

/// `VERSION AS OF` an id, a tag, a branch and an id the table does not have, as Spark 4.1 answers them. The
/// cases Spark refuses are the caller's; `TIMESTAMP AS OF` is resolved to an id before this layer.
#[test]
fn a_metadata_table_is_read_at_a_snapshot_as_spark_reads_it() {
    let path = root().join("../metadata-tables-spark-4.1.0.json");
    let goldens: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let pool = TreePool::new(&MemoryConfig::default()).child("metadata", None);
    let mut wrong = Vec::new();
    let mut compared = 0;
    for case in goldens["cases"].as_array().unwrap() {
        let at = case["id"].as_str().unwrap();
        let sql = case["sql"].as_str().unwrap();
        let Some(kind) = MetadataTableKind::ALL
            .into_iter()
            .find(|kind| at.split('.').next() == Some(kind.name()))
        else {
            continue;
        };
        let Some(spark) = case["result"]["rows"].as_array() else {
            continue;
        };
        if !sql.starts_with("SELECT * ") || !sql.contains(" VERSION AS OF ") {
            continue;
        }
        let name = sql.split('.').nth(2).unwrap();
        let oracle = open(name);
        let snapshot = version(&oracle, sql);
        compared += 1;
        match oracle
            .rt
            .block_on(oracle.table.metadata_table(kind, Some(snapshot), &pool))
        {
            Ok(batch) => {
                let mut spark = spark.clone();
                spark.sort_by_key(ToString::to_string);
                wrong.extend(difference(at, &json!(rows(&batch)), &json!(spark)));
            }
            Err(e) => wrong.push(format!("{at}: {e}")),
        }
    }
    assert!(
        wrong.is_empty(),
        "{} differences:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    // Four kinds by id, tag and first id; seven also by branch and a missing id.
    assert_eq!(compared, 4 * 3 + 7 * 5);
}

/// What a table read from manifests keeps in memory is charged to the query: a pool without room refuses it.
#[test]
fn a_metadata_table_without_memory_is_refused() {
    let oracle = open("part");
    let read = |kind, limit| {
        let config = MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        };
        let pool = TreePool::new(&config).child("metadata", None);
        let read = oracle
            .rt
            .block_on(oracle.table.metadata_table(kind, None, &pool));
        assert_eq!(pool.reserved(), 0, "{}", kind.name());
        read
    };
    for kind in [
        MetadataTableKind::Files,
        MetadataTableKind::Partitions,
        MetadataTableKind::AllManifests,
    ] {
        let e = read(kind, 64).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnableToAcquireMemory,
            "{}: {e}",
            kind.name()
        );
        assert!(
            read(kind, 16 << 20).unwrap().num_rows() > 0,
            "{}",
            kind.name()
        );
    }
}
