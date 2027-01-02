// SPDX-License-Identifier: Apache-2.0
//! `unknown`, `geometry` and `geography` columns against tables Spark 4.1 + iceberg-spark-runtime 1.12.0
//! wrote (`tests/scripts/gen_iceberg_geo_goldens.py`, fixtures in
//! `tests/fixtures/iceberg-1.12.0/geo/`): the types and rows read, and the files Krishiv writes for the
//! same rows (Parquet schema, counts, bounds).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as A;
use iceberg::spec::{FormatVersion, Schema, TableMetadata, Transform, UnboundPartitionSpec};
use iceberg::{Catalog as _, NamespaceIdent, TableCreation};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use parquet::file::reader::{FileReader as _, SerializedFileReader};
use serde_json::{Value, json};

use super::data_file::data_file;
use super::oracle_tests::{Oracle, open_table_in, root as fixtures};
use super::provider_tests::{Env, Session, env};
use super::scan::schema_fields;
use super::type_write_tests::{committed, hex, parquet_text};
use super::types::spark_schema;
use super::write::{DEFAULT_MAX_OPEN_FILES, DataFileWriter, TaskIds};
use super::write_tests::{local, write_all, writer};
use crate::plan::{IcebergType, VersionSpec};

fn root() -> PathBuf {
    fixtures().join("geo")
}

/// The fixture's tables by name.
fn expected() -> Value {
    let text = std::fs::read_to_string(root().join("wh/EXPECTED.json")).expect("EXPECTED.json");
    let mut all: Value = serde_json::from_str(&text).expect("EXPECTED.json is JSON");
    all["tables"].take()
}

/// Row `row` of `a` as the generator writes values: a struct is a list.
fn value(a: &dyn Array, row: usize) -> Value {
    if a.is_null(row) || *a.data_type() == A::Null {
        return Value::Null;
    }
    match a.data_type() {
        A::Int64 => json!(a.as_primitive::<Int64Type>().value(row)),
        A::Int32 => json!(a.as_primitive::<Int32Type>().value(row)),
        A::Utf8 => json!(a.as_string::<i32>().value(row)),
        A::Utf8View => json!(a.as_string_view().value(row)),
        A::Struct(_) => {
            let columns = a.as_struct().columns();
            columns.iter().map(|c| value(c, row)).collect()
        }
        A::List(_) => {
            let items = a.as_list::<i32>().value(row);
            (0..items.len()).map(|i| value(&items, i)).collect()
        }
        other => panic!("no rendering for {other}"),
    }
}

/// The rows of the fixture's `select` over `s`, ordered by `id`.
fn rows(s: &Session, exp: &Value) -> Value {
    let select: Vec<String> = exp["select"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{} AS c{i}", c.as_str().unwrap()))
        .collect();
    let sql = format!("SELECT {} FROM t ORDER BY id", select.join(", "));
    let batches = s.run(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| b.columns().iter().map(|c| value(c, r)).collect::<Value>())
        })
        .collect()
}

fn open(name: &str, exp: &Value) -> Oracle {
    open_table_in(&root(), name, exp)
}

#[test]
fn types_and_rows_are_sparks() {
    let exp = expected();
    let mut read = 0;
    for (name, table) in exp.as_object().unwrap() {
        if table.get("metadata").is_none_or(Value::is_null) {
            continue;
        }
        let o = open(name, &exp);
        let schema = spark_schema(o.table.table.metadata().current_schema()).unwrap();
        let types: Vec<Value> = schema
            .fields()
            .iter()
            .map(|f| json!([f.name(), f.data_type().simple_string()]))
            .collect();
        assert_eq!(json!(types), table["spark_types"], "{name}");
        let s = o.session(&VersionSpec::Current);
        assert_eq!(rows(&s, table), table["rows"], "{name}");
        let count = table["rows"].as_array().unwrap().len();
        assert_eq!(s.rows("SELECT count(*) FROM t"), [count.to_string()]);
        read += 1;
    }
    assert_eq!(read, 18, "tables read");
}

/// An empty v3 table of `like`'s columns and properties, and its metadata location.
fn create(env: &Env, like: &TableMetadata) -> (TableMetadata, String) {
    let creation = TableCreation::builder()
        .name("t".to_owned())
        .schema(like.current_schema().as_ref().clone())
        .properties(like.properties().clone())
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

/// The columns of a Parquet file, without `required` and `optional`.
fn parquet_columns(path: &Path) -> Vec<String> {
    let file = std::fs::File::open(path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let mut out = Vec::new();
    for t in reader.metadata().file_metadata().schema().get_fields() {
        parquet_text(t, 0, &mut out);
    }
    out
}

/// A map of the fixture's metrics; an Avro file has none.
fn metric(file: &Value, key: &str) -> BTreeMap<i64, String> {
    let Some(entries) = file[key]["map"].as_array() else {
        return BTreeMap::new();
    };
    entries
        .iter()
        .map(|e| {
            let v = e[1]["binary"].as_str().map(str::to_owned);
            (
                e[0].as_i64().unwrap(),
                v.unwrap_or_else(|| e[1].to_string()),
            )
        })
        .collect()
}

/// The rows of one-file tables written again: the file has Spark's columns and metrics, and reads back as
/// Spark's does. Spark writes no bounds of a geo column; Krishiv writes the box of its values.
#[test]
fn written_files_are_sparks() {
    let exp = expected();
    for name in [
        "geometry_nested",
        "geography_nested",
        "geometry_0",
        "geometry_3857",
        "unknown_parquet",
        "unknown_avro",
        "unknown_orc",
    ] {
        let o = open(name, &exp);
        let batches: Vec<RecordBatch> = o
            .session(&VersionSpec::Current)
            .run("SELECT * FROM t ORDER BY id")
            .unwrap();
        let env = env();
        let (m, location) = create(&env, o.table.table.metadata());
        let files = write_all(&env, writer(&env, &m, DEFAULT_MAX_OPEN_FILES), &batches);
        let [ours] = files.as_slice() else {
            panic!("{name}: {} files", files.len());
        };
        let spark = &exp[name]["files"][0];
        let counts = |c: &BTreeMap<i32, u64>| -> BTreeMap<i64, String> {
            c.iter()
                .map(|(k, v)| (i64::from(*k), v.to_string()))
                .collect()
        };
        // Every table's one top-level or nested value is the point (1, 2).
        let schema = m.current_schema();
        let geo = geo_column(schema);
        let point = [1.0_f64.to_le_bytes(), 2.0_f64.to_le_bytes()].concat();
        for b in [&ours.metrics.lower_bounds, &ours.metrics.upper_bounds] {
            assert_eq!(geo.map(|id| &b[&id]), geo.map(|_| &point), "{name}");
        }
        let bounds = |b: &BTreeMap<i32, Vec<u8>>| -> BTreeMap<i64, String> {
            b.iter()
                .filter(|(k, _)| Some(**k) != geo)
                .map(|(k, v)| (i64::from(*k), hex(v)))
                .collect()
        };
        for (key, ours) in [
            ("value_counts", counts(&ours.metrics.value_counts)),
            ("null_value_counts", counts(&ours.metrics.null_counts)),
            ("lower_bounds", bounds(&ours.metrics.lower_bounds)),
            ("upper_bounds", bounds(&ours.metrics.upper_bounds)),
        ] {
            assert_eq!(ours, metric(spark, key), "{name}: {key}");
        }
        if spark["file_format"] == "PARQUET" {
            let theirs = std::fs::read_dir(root().join(format!("wh/db/{name}/data")))
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.extension().is_some_and(|x| x == "parquet"))
                .unwrap();
            assert_eq!(
                parquet_columns(&local(&ours.location)),
                parquet_columns(&theirs),
                "{name}"
            );
        }
        let s = committed(&env, &m, &location, &files);
        assert_eq!(rows(&s, &exp[name]), exp[name]["rows"], "{name}");
    }
}

/// The id of the schema's first geo column outside lists and maps.
fn geo_column(schema: &Schema) -> Option<i32> {
    schema_fields(schema)
        .iter()
        .find(|f| matches!(f.ty, IcebergType::Geometry | IcebergType::Geography))
        .map(|f| f.id)
}

/// Each file of a partitioned write has the box of its own rows, and with the bounds in the manifest every
/// row is found, whatever the filter.
#[test]
fn every_file_has_its_own_box_and_no_row_is_lost() {
    let exp = expected();
    for name in ["geometry_3857", "geography"] {
        let Some(table) = exp.get(name) else {
            panic!("no fixture {name}");
        };
        let o = open(name, &exp);
        let like = o.table.table.metadata();
        let env = env();
        let creation = TableCreation::builder()
            .name("t".to_owned())
            .schema(like.current_schema().as_ref().clone())
            .properties(like.properties().clone())
            .partition_spec(
                UnboundPartitionSpec::builder()
                    .add_partition_field(1, "id", Transform::Identity)
                    .unwrap()
                    .build(),
            )
            .format_version(FormatVersion::V3)
            .build();
        let db = NamespaceIdent::new("db".to_owned());
        let t = env
            .rt
            .block_on(env.catalog.create_table(&db, creation))
            .unwrap();
        let m = t.metadata().clone();
        let ty = table["spark_types"][1][1].as_str().unwrap();
        let (kind, srid) = ty.trim_end_matches(')').split_once('(').unwrap();
        let from_wkb = match kind {
            "geometry" => format!("st_setsrid(st_geomfromwkb(w), {srid})"),
            _ => "st_geogfromwkb(w)".to_owned(),
        };
        let wkb = |x: f64, y: f64| {
            let b = [&[1, 1, 0, 0, 0][..], &x.to_le_bytes(), &y.to_le_bytes()].concat();
            hex(&b)
        };
        let values = [(1, 10.0, 20.0), (1, -30.0, 40.0), (2, 5.0, -6.0)];
        let rows = values.map(|(id, x, y)| format!("({id}L, X'{}')", wkb(x, y)));
        let batches: Vec<RecordBatch> = o
            .session(&VersionSpec::Current)
            .run(&format!(
                "SELECT id, {from_wkb} AS g FROM VALUES {}, (3L, NULL) AS v(id, w)",
                rows.join(", ")
            ))
            .unwrap();
        let files = write_all(&env, writer(&env, &m, DEFAULT_MAX_OPEN_FILES), &batches);
        let geo = geo_column(m.current_schema()).unwrap();
        let corner = |x: f64, y: f64| [x.to_le_bytes(), y.to_le_bytes()].concat();
        let boxes: Vec<_> = files
            .iter()
            .map(|f| {
                let of = |b: &BTreeMap<i32, Vec<u8>>| b.get(&geo).cloned();
                (of(&f.metrics.lower_bounds), of(&f.metrics.upper_bounds))
            })
            .collect();
        assert_eq!(
            boxes,
            [
                (Some(corner(-30.0, 20.0)), Some(corner(10.0, 40.0))),
                (Some(corner(5.0, -6.0)), Some(corner(5.0, -6.0))),
                (None, None),
            ],
            "{name}"
        );
        let s = committed(&env, &m, t.metadata_location().unwrap(), &files);
        for (filter, rows) in [
            ("true", 4),
            ("g IS NULL", 1),
            ("g IS NOT NULL", 3),
            ("st_asbinary(g) IS NOT NULL", 3),
            ("id = 1", 2),
        ] {
            assert_eq!(
                s.rows(&format!("SELECT count(*) FROM t WHERE {filter}")),
                [rows.to_string()],
                "{name}: {filter}"
            );
        }
    }
}

/// The format allows bounds of a geo column, Spark writes none: a table of an engine that does is read, and
/// nothing is pruned by them.
#[test]
fn a_manifest_with_geo_bounds_is_read() {
    let exp = expected();
    for name in ["geometry_0", "geometry_3857", "geography_nested"] {
        let o = open(name, &exp);
        let batches: Vec<RecordBatch> = o
            .session(&VersionSpec::Current)
            .run("SELECT * FROM t ORDER BY id")
            .unwrap();
        let env = env();
        let (m, location) = create(&env, o.table.table.metadata());
        let mut files = write_all(&env, writer(&env, &m, DEFAULT_MAX_OPEN_FILES), &batches);
        let schema = m.current_schema();
        let geo = geo_column(schema).unwrap();
        // The corners (1, 2) and (3, 4): x and y as little-endian doubles.
        let corner = |x: f64, y: f64| [x.to_le_bytes(), y.to_le_bytes()].concat();
        for f in &mut files {
            f.metrics.lower_bounds.insert(geo, corner(1.0, 2.0));
            f.metrics.upper_bounds.insert(geo, corner(3.0, 4.0));
        }
        let entry = data_file(&files[0], schema).unwrap();
        assert_eq!(
            entry.lower_bounds()[&geo].to_bytes().unwrap().as_ref(),
            corner(1.0, 2.0)
        );
        let s = committed(&env, &m, &location, &files);
        assert_eq!(rows(&s, &exp[name]), exp[name]["rows"], "{name}");
        let all = exp[name]["rows"].as_array().unwrap().len();
        let top = schema.name_by_field_id(geo).unwrap();
        if !top.contains('.') {
            let n: usize = ["IS NULL", "IS NOT NULL"]
                .iter()
                .map(|p| {
                    let got = s.rows(&format!("SELECT count(*) FROM t WHERE {top} {p}"));
                    got[0].parse::<usize>().unwrap()
                })
                .sum();
            assert_eq!(n, all, "{name}");
        }
    }
}

/// Java creates such a table and its writers fail; here the write is refused before any file.
#[test]
fn geometry_in_avro_and_orc_is_refused() {
    let exp = expected();
    for name in [
        "geometry_avro",
        "geography_avro",
        "geometry_orc",
        "geography_orc",
    ] {
        let insert = &exp[name]["steps"][1];
        assert!(insert["error"].is_object(), "{name}: {insert}");
        let o = open(name, &exp);
        let env = env();
        let (m, _) = create(&env, o.table.table.metadata());
        let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        let id = pool.register("write", None);
        let ids = TaskIds {
            partition_id: 0,
            attempt_id: 0,
            write_id: "w1",
        };
        let error = DataFileWriter::new(&m, &env.reg, ids, 1, Reservation::new(pool, id))
            .map(drop)
            .expect_err(name)
            .to_string();
        assert!(
            error.contains("KRISHIV_UNSUPPORTED_FEATURE"),
            "{name}: {error}"
        );
    }
}
