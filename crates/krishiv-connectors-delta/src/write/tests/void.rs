// SPDX-License-Identifier: Apache-2.0
//! VOID columns: the files do not hold them, their statistics count every row as NULL and keep no
//! bounds, and they read back as NULL. The expected statistics are those Spark 4.2.0 with
//! delta-spark 4.4.1 wrote for the same tables and rows. The refusals of a table or a struct with
//! nothing but VOID columns are those of the same Spark, for the same tables.

use std::collections::BTreeMap;

use arrow_array::{NullArray, StructArray, new_null_array};
use arrow_buffer::NullBuffer;
use arrow_schema::Fields;
use serde_json::json;

use super::*;

/// `id BIGINT, v VOID, s STRUCT<a: BIGINT, v: VOID>`.
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int64, true),
        Field::new("v", ArrowType::Null, true),
        Field::new("s", ArrowType::Struct(inner()), true),
    ]))
}

fn inner() -> Fields {
    Fields::from(vec![
        Field::new("a", ArrowType::Int64, true),
        Field::new("v", ArrowType::Null, true),
    ])
}

/// One row per id, `s` being NULL where `a` is.
fn batch(values: &[(i64, Option<i64>)]) -> RecordBatch {
    let a = Int64Array::from_iter(values.iter().map(|v| v.1));
    let valid = NullBuffer::from_iter(values.iter().map(|v| v.1.is_some()));
    let columns: Vec<ArrayRef> = vec![Arc::new(a), Arc::new(NullArray::new(values.len()))];
    let s = StructArray::new(inner(), columns, Some(valid));
    let ids = Int64Array::from_iter_values(values.iter().map(|v| v.0));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(ids),
        Arc::new(NullArray::new(values.len())),
        Arc::new(s),
    ];
    RecordBatch::try_new(schema(), columns).unwrap()
}

/// Creates a table with `properties` from `batches`, then appends them once more.
fn written(properties: &[(&str, &str)], batches: &[RecordBatch]) -> Env {
    let env = Env::new();
    let properties = properties
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect::<BTreeMap<_, _>>();
    let new =
        NewDeltaTable::new(env.engine.clone(), &schema(), Vec::new(), properties, None).unwrap();
    env.write(&new, WriteMode::Append, batches.to_vec(), &[])
        .unwrap();
    let table = env.open().unwrap();
    env.write(&table, WriteMode::Append, batches.to_vec(), &[])
        .unwrap();
    env
}

/// The statistics of the files commit `version` added.
fn stats(env: &Env, version: u64) -> Vec<Value> {
    env.log(version)
        .iter()
        .filter_map(|a| a["add"]["stats"].as_str())
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

/// `(id, s.a)` of every row, sorted, checking that both VOID columns are VOID.
fn read(env: &Env) -> Vec<(i64, Option<i64>)> {
    let mut out = Vec::new();
    for b in env.read(&env.open().unwrap()) {
        let s = b["s"].as_struct();
        assert_eq!(b["v"].data_type(), &ArrowType::Null);
        assert_eq!(s.column(1).data_type(), &ArrowType::Null);
        let (ids, a) = (
            b["id"].as_primitive::<Int64Type>(),
            s.column(0).as_primitive::<Int64Type>(),
        );
        for i in 0..b.num_rows() {
            let a = (s.is_valid(i) && a.is_valid(i)).then(|| a.value(i));
            out.push((ids.value(i), a));
        }
    }
    out.sort_unstable();
    out
}

/// A create and an append, the second row's struct NULL: `v` and `s.v` count both rows.
#[test]
fn void_columns_count_every_row_as_null() {
    let env = written(&[], &[batch(&[(1, Some(1)), (2, None)])]);
    for version in 0..=1 {
        let stats = stats(&env, version);
        assert_eq!(stats.len(), 1, "{stats:?}");
        assert_eq!(stats[0]["numRecords"], 2);
        assert_eq!(
            stats[0]["nullCount"],
            json!({"id": 0, "v": 2, "s": {"a": 1, "v": 2}})
        );
        for (bounds, id) in [("minValues", 1), ("maxValues", 2)] {
            assert_eq!(stats[0][bounds], json!({"id": id, "s": {"a": 1}}));
        }
    }
    assert_eq!(
        read(&env),
        [(1, Some(1)), (1, Some(1)), (2, None), (2, None)]
    );
}

/// The counts add up over a file's batches.
#[test]
fn void_counts_add_up_over_batches() {
    let batches: Vec<_> = (0..70).map(|i| batch(&[(i, Some(i)), (i, None)])).collect();
    let env = written(&[], &batches);
    for version in 0..=1 {
        let (mut rows, mut voids, mut nested) = (0, 0, 0);
        for s in stats(&env, version) {
            rows += s["numRecords"].as_i64().unwrap();
            voids += s["nullCount"]["v"].as_i64().unwrap();
            nested += s["nullCount"]["s"]["v"].as_i64().unwrap();
        }
        assert_eq!((rows, voids, nested), (140, 140, 140));
    }
}

/// With column mapping the counts are under the physical names.
#[test]
fn void_columns_with_column_mapping() {
    let mapped = [("delta.columnMapping.mode", "name")];
    let env = written(&mapped, &[batch(&[(1, Some(1)), (2, None)])]);
    let log = env.log(0);
    let metadata = log.iter().find(|a| !a["metaData"].is_null()).unwrap();
    let text = metadata["metaData"]["schemaString"].as_str().unwrap();
    let schema: Value = serde_json::from_str(text).unwrap();
    let physical = |f: &Value| {
        let name = f["metadata"]["delta.columnMapping.physicalName"].as_str();
        name.unwrap().to_owned()
    };
    let (v, s) = (&schema["fields"][1], &schema["fields"][2]);
    assert_eq!((&v["type"], physical(v) != "v"), (&json!("void"), true));
    let below = physical(&s["type"]["fields"][1]);
    for version in 0..=1 {
        let stats = stats(&env, version);
        assert_eq!(stats[0]["nullCount"][physical(v)], 2);
        assert_eq!(stats[0]["nullCount"][physical(s)][&below], 2);
    }
    assert_eq!(
        read(&env),
        [(1, Some(1)), (1, Some(1)), (2, None), (2, None)]
    );
}

const ALL_VOID: &str = "[DELTA_CANNOT_WRITE_EMPTY_SCHEMA.TABLE_ALL_VOID_COLUMNS]";
const STRUCT_ALL_VOID: &str = "[DELTA_CANNOT_WRITE_EMPTY_SCHEMA.STRUCT_ALL_VOID_FIELDS]";
const NO_DATA_COLUMN: &str = "[DELTA_NON_PARTITION_COLUMN_ABSENT]";

fn field(name: &str, data_type: ArrowType) -> Field {
    Field::new(name, data_type, true)
}

fn void(name: &str) -> Field {
    field(name, ArrowType::Null)
}

fn strukt(name: &str, fields: Vec<Field>) -> Field {
    field(name, ArrowType::Struct(fields.into()))
}

fn table_of(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
}

/// `rows` rows of NULLs.
fn nulls(schema: &SchemaRef, rows: usize) -> RecordBatch {
    let columns = schema.fields().iter();
    let columns = columns.map(|f| new_null_array(f.data_type(), rows));
    RecordBatch::try_new(Arc::clone(schema), columns.collect()).unwrap()
}

/// One row, `p = 1` and the other columns NULL.
fn partition_row(schema: &SchemaRef) -> RecordBatch {
    let mut columns = nulls(schema, 1).columns().to_vec();
    columns[0] = Arc::new(Int64Array::from(vec![1]));
    RecordBatch::try_new(Arc::clone(schema), columns).unwrap()
}

/// A new table of `schema`, column-mapped by name when `mapped`.
fn new_table(env: &Env, schema: &SchemaRef, partitions: &[&str], mapped: bool) -> NewDeltaTable {
    let partitions = partitions.iter().map(|p| (*p).to_owned()).collect();
    let mode = ("delta.columnMapping.mode".to_owned(), "name".to_owned());
    let properties = mapped.then_some(mode).into_iter().collect();
    NewDeltaTable::new(env.engine.clone(), schema, partitions, properties, None).unwrap()
}

/// The empty table of `schema`, which Delta creates whatever its columns are.
fn created(schema: &SchemaRef, partitions: &[&str], mapped: bool) -> Env {
    let env = Env::new();
    let new = new_table(&env, schema, partitions, mapped);
    env.rt.block_on(new.create_empty("w", None)).unwrap();
    assert_eq!(env.latest(), 0);
    env
}

/// Checks that `result` is the refusal `class` saying `text`, and that `env`'s table is still the
/// empty one of its create: no commit and no file.
fn assert_refused<T>(env: &Env, result: Result<T, KrishivError>, class: &str, text: &str) {
    let Err(e) = result else {
        panic!("not refused: {class} {text}")
    };
    let message = e.to_string();
    assert!(message.contains(class), "{class}: {message}");
    assert!(message.contains(text), "{text}: {message}");
    let state = if class == NO_DATA_COLUMN {
        "KD005"
    } else {
        "428GU"
    };
    assert_eq!(e.sql_state(), Some(state), "{message}");
    assert_eq!(env.latest(), 0, "{message}");
    let entries = std::fs::read_dir(&env.dir).unwrap();
    let names: Vec<_> = entries.map(|f| f.unwrap().file_name()).collect();
    assert_eq!(names, ["_delta_log"], "{message}");
}

/// A table of VOID columns only can be created; an append and an overwrite are refused, with rows
/// and without.
#[test]
fn a_table_of_void_columns_is_created_but_not_written() {
    for schema in [
        table_of(vec![void("v")]),
        table_of(vec![void("v"), void("w")]),
    ] {
        let env = created(&schema, &[], false);
        for mode in [WriteMode::Append, WriteMode::Truncate] {
            for rows in [1, 0] {
                let table = env.open().unwrap();
                let result = env.write(&table, mode.clone(), vec![nulls(&schema, rows)], &[]);
                assert_refused(&env, result, ALL_VOID, "VOID");
            }
        }
    }
}

/// A `CREATE TABLE .. AS SELECT` with only VOID columns leaves nothing, not even the table.
#[test]
fn a_create_from_a_query_of_void_columns_leaves_nothing() {
    let schema = table_of(vec![void("v")]);
    for rows in [1, 0] {
        let env = Env::new();
        let new = new_table(&env, &schema, &[], false);
        let e = env
            .write(&new, WriteMode::Append, vec![nulls(&schema, rows)], &[])
            .unwrap_err();
        assert!(e.to_string().contains(ALL_VOID), "{e}");
        assert_eq!(std::fs::read_dir(&env.dir).unwrap().count(), 0, "{e}");
    }
}

/// A struct with nothing but VOID fields is refused by its logical path, the first one depth
/// first.
#[test]
fn a_struct_of_void_fields_is_refused_by_its_path() {
    let id = || field("id", ArrowType::Int64);
    let t = || strukt("t", vec![void("w")]);
    let cases = [
        (vec![id(), strukt("s", vec![void("v")])], "s"),
        (vec![id(), strukt("s", vec![t()])], "s.t"),
        (
            vec![id(), strukt("z", vec![t()]), strukt("b", vec![void("v")])],
            "z.t",
        ),
        (
            vec![
                id(),
                strukt("s", vec![void("v"), t()]),
                strukt("b", vec![void("v")]),
            ],
            "s.t",
        ),
    ];
    for (fields, path) in cases {
        let schema = table_of(fields);
        for (mapped, rows) in [(false, 1), (false, 0), (true, 1)] {
            let env = created(&schema, &[], mapped);
            let table = env.open().unwrap();
            let result = env.write(&table, WriteMode::Append, vec![nulls(&schema, rows)], &[]);
            assert_refused(
                &env,
                result,
                STRUCT_ALL_VOID,
                &format!("The column {path} is"),
            );
        }
    }
}

/// A partitioned table whose other columns are all VOID, as an append, with a row and without.
#[test]
fn a_partitioned_table_needs_a_column_beside_its_partitions() {
    let schema = table_of(vec![field("p", ArrowType::Int64), void("v")]);
    let env = created(&schema, &["p"], false);
    for batch in [partition_row(&schema), nulls(&schema, 0)] {
        let table = env.open().unwrap();
        let result = env.write(&table, WriteMode::Append, vec![batch], &[]);
        let text = "at least one non-partitioned column. \
                    Columns which are of NullType have been dropped.";
        assert_refused(&env, result, NO_DATA_COLUMN, text);
    }
}

/// With another data column a partitioned write is refused by the first file it opens.
#[test]
fn a_partitioned_file_with_a_void_struct_is_refused() {
    let schema = table_of(vec![
        field("p", ArrowType::Int64),
        field("a", ArrowType::Int64),
        strukt("s", vec![void("v")]),
    ]);
    let env = created(&schema, &["p"], false);
    let table = env.open().unwrap();
    let result = env.write(&table, WriteMode::Append, vec![partition_row(&schema)], &[]);
    assert_refused(&env, result, STRUCT_ALL_VOID, "The column s is");
}

/// A `MERGE` that inserts opens a file too.
#[test]
fn a_merge_into_a_table_of_void_columns_is_refused() {
    let schema = table_of(vec![void("v")]);
    let env = created(&schema, &[], false);
    let result = super::merge::merge(
        &env,
        &env.open().unwrap(),
        Arc::clone(&schema),
        vec![],
        vec![nulls(&schema, 1)],
        r#"{"source_rows":1,"inserted":null}"#,
        super::merge::INSERT_ONLY,
        "w-merge",
    );
    assert_refused(&env, result, ALL_VOID, "VOID");
}
