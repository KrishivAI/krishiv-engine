// SPDX-License-Identifier: Apache-2.0
//! VOID columns: the files do not hold them, their statistics count every row as NULL and keep no
//! bounds, and they read back as NULL. The expected statistics are those Spark 4.2.0 with
//! delta-spark 4.4.1 wrote for the same tables and rows.

use std::collections::BTreeMap;

use arrow_array::{NullArray, StructArray};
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
    assert_eq!(read(&env).len(), 4);
}
