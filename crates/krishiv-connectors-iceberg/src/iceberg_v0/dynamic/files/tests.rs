// SPDX-License-Identifier: Apache-2.0
//! Tests of the data files that a task writes for its tables.

use std::path::PathBuf;
use std::time::Duration;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use iceberg::spec::{
    NestedField, PartitionSpec, PrimitiveType, Schema as IcebergSchema, Transform, Type,
};
use iceberg::{Catalog as _, NamespaceIdent, TableCreation};
use krishiv_memory::{MemoryConfig, MemoryPool as _, TreePool};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::super::super::provider_tests::{Env, env};
use super::super::super::sink_tests::local_path;
use super::*;

/// A table `(id long, name string)`, partitioned by `name` when asked.
fn table(env: &Env, name: &str, partitioned: bool) -> TableMetadata {
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let mut spec = PartitionSpec::builder(schema.clone()).with_spec_id(0);
    if partitioned {
        spec = spec
            .add_partition_field("name", "name", Transform::Identity)
            .unwrap();
    }
    let creation = TableCreation::builder()
        .name(name.to_owned())
        .schema(schema)
        .partition_spec(spec.build().unwrap().into_unbound())
        .build();
    env.rt.block_on(async {
        env.catalog
            .create_table(&NamespaceIdent::new("db".to_owned()), creation)
            .await
            .unwrap()
            .metadata()
            .clone()
    })
}

fn rows(
    ids: impl IntoIterator<Item = i64>,
    name: impl Fn(i64) -> Option<&'static str>,
) -> RecordBatch {
    let ids: Vec<i64> = ids.into_iter().collect();
    let names: StringViewArray = ids.iter().map(|i| name(*i)).collect();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8View, true),
    ]);
    let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(ids)), Arc::new(names)];
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

fn mem() -> Reservation {
    let pool = TreePool::new(&MemoryConfig::default());
    let id = pool.register("dynamic", None);
    Reservation::new(pool, id)
}

fn add(
    files: &mut TableFiles,
    env: &Env,
    section: u32,
    table: &TableMetadata,
    target: Option<u64>,
) {
    let ids = TaskIds {
        partition_id: 3,
        attempt_id: 7,
        write_id: "w1",
    };
    let registered = env.reg.registered().unwrap();
    files
        .add_section(section, table, registered, ids, target, mem())
        .unwrap();
}

/// Writes `batch` of `section`, a file per key; returns each key's files.
async fn write(
    files: &mut TableFiles,
    section: u32,
    batch: &RecordBatch,
) -> Vec<Vec<WrittenDataFile>> {
    let mut out = Vec::new();
    for (key, rows) in files.split(section, batch).unwrap() {
        let mut file = files.open(section, &key).await.unwrap();
        file.write(&rows).await.unwrap();
        out.push(file.finish().await.unwrap());
    }
    out
}

fn ids_in(file: &WrittenDataFile) -> Vec<i64> {
    let file = std::fs::File::open(local_path(&file.location)).unwrap();
    ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .flat_map(|b| {
            let b = b.unwrap();
            b.column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Files are deleted in the background.
fn wait_until_gone(paths: &[PathBuf]) {
    for _ in 0..1_000 {
        if paths.iter().all(|p| !p.exists()) {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("still there: {paths:?}");
}

fn paths(files: &[Vec<WrittenDataFile>]) -> Vec<PathBuf> {
    files
        .iter()
        .flatten()
        .map(|f| local_path(&f.location))
        .collect()
}

#[test]
fn each_partition_gets_a_file_with_its_rows() {
    let env = env();
    let t = table(&env, "parts", true);
    let mut files = TableFiles::default();
    add(&mut files, &env, 0, &t, None);
    let batch = rows(0..9, |i| {
        [Some("a"), Some("b"), None][usize::try_from(i % 3).unwrap()]
    });
    let out = env.rt.block_on(write(&mut files, 0, &batch));
    files.keep();
    let ids: Vec<Vec<i64>> = out.iter().map(|f| ids_in(&f[0])).collect();
    assert_eq!(ids, [vec![0, 3, 6], vec![1, 4, 7], vec![2, 5, 8]]);
    assert!(out.iter().all(|f| f.len() == 1 && f[0].rows == 3));
    assert_ne!(out[0][0].partition, out[1][0].partition);
}

#[test]
fn sections_of_one_table_and_a_key_opened_again_never_share_a_file_name() {
    let env = env();
    let t = table(&env, "names", false);
    let mut files = TableFiles::default();
    add(&mut files, &env, 0, &t, None);
    add(&mut files, &env, 1, &t, None);
    assert!(files.has_section(1) && !files.has_section(2));
    let batch = rows(0..4, |_| Some("a"));
    let mut out = Vec::new();
    for section in [0, 1, 0] {
        out.extend(env.rt.block_on(write(&mut files, section, &batch)));
    }
    files.keep();
    let mut names = paths(&out);
    names.sort();
    names.dedup();
    assert_eq!(names.len(), 3);
    assert!(out.iter().all(|f| ids_in(&f[0]) == [0, 1, 2, 3]));
}

#[test]
fn a_key_past_the_target_size_gets_more_files() {
    let env = env();
    let t = table(&env, "rolls", false);
    let mut files = TableFiles::default();
    add(&mut files, &env, 0, &t, Some(1));
    let out = env
        .rt
        .block_on(write(&mut files, 0, &rows(0..5_000, |_| Some("a"))));
    files.keep();
    assert_eq!(out.len(), 1);
    assert!(out[0].len() > 1);
    let ids: Vec<i64> = out[0].iter().flat_map(ids_in).collect();
    assert_eq!(ids, (0..5_000).collect::<Vec<_>>());
}

#[test]
fn a_flush_empties_the_buffer_and_loses_no_row() {
    let env = env();
    let t = table(&env, "flush", false);
    let mut files = TableFiles::default();
    add(&mut files, &env, 0, &t, None);
    let done = env.rt.block_on(async {
        let (key, batch) = files
            .split(0, &rows(0..5_000, |_| Some("a")))
            .unwrap()
            .remove(0);
        let mut file = files.open(0, &key).await.unwrap();
        file.write(&batch).await.unwrap();
        let before = file.held();
        file.flush().await.unwrap();
        assert!(file.held() < before, "{} of {before}", file.held());
        file.write(&batch).await.unwrap();
        file.finish().await.unwrap()
    });
    files.keep();
    assert_eq!(done[0].rows, 10_000);
    assert_eq!(ids_in(&done[0]).len(), 10_000);
}

#[test]
fn a_task_dropped_before_keep_deletes_its_files() {
    let env = env();
    let t = table(&env, "dropped", true);
    let mut files = TableFiles::default();
    add(&mut files, &env, 0, &t, None);
    let batch = rows(0..4, |i| Some(if i < 2 { "a" } else { "b" }));
    let out = env.rt.block_on(write(&mut files, 0, &batch));
    let paths = paths(&out);
    assert!(paths.len() == 2 && paths.iter().all(|p| p.exists()));
    drop(files);
    wait_until_gone(&paths);
}

#[test]
fn an_unknown_section_or_key_is_an_error() {
    let env = env();
    let t = table(&env, "unknown", true);
    let mut files = TableFiles::default();
    add(&mut files, &env, 0, &t, None);
    assert!(files.split(1, &rows(0..1, |_| None)).is_err());
    assert!(env.rt.block_on(files.open(1, b"")).is_err());
    assert!(env.rt.block_on(files.open(0, b"never split")).is_err());
}
