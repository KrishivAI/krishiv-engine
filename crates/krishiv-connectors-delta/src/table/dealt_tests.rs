// SPDX-License-Identifier: Apache-2.0
//! A Delta table shared by the tasks of a stage ([`super::dealt`]): together the tasks read the
//! rows of one task, in its order, over every readable oracle table; a split outside the table's
//! own listing is refused.

use std::sync::Arc;

use arrow_array::RecordBatch;
use krishiv_exec::physical::{ScanSplits, SplitFileRef};
use krishiv_exec::{ScanPushdown, ScanPushdowns};
use krishiv_io::split::FilePartition;
use krishiv_io::{ByteRange, ColumnPath, FileRef, PushdownExpr, ScalarValue};

use super::DeltaTable;
use super::oracle_tests::{Env, READABLE_TABLES, filter};

/// What each of `tasks` tasks was dealt of the table.
fn dealt(table: &DeltaTable, tasks: usize) -> Vec<(Vec<FileRef>, Vec<FilePartition>)> {
    let deal = table.delta_scan().deal().expect("a deal").deal(tasks);
    assert_eq!(deal.len(), tasks);
    deal.into_iter()
        .map(|splits| {
            let ScanSplits::Files {
                files, partitions, ..
            } = splits
            else {
                panic!("not files");
            };
            (
                files.iter().map(SplitFileRef::to_file_ref).collect(),
                partitions,
            )
        })
        .collect()
}

/// The batches of `scan` that hold rows.
fn read(env: &Env, scan: &dyn ScanPushdown, pushdowns: ScanPushdowns) -> Vec<RecordBatch> {
    env.run(scan.build(pushdowns).unwrap())
        .into_iter()
        .filter(|b| b.num_rows() > 0)
        .collect()
}

fn joined(batches: &[RecordBatch]) -> Option<RecordBatch> {
    let schema = batches.first()?.schema();
    Some(arrow_select::concat::concat_batches(&schema, batches).unwrap())
}

/// The rows of every task, one task after the other; each task opens the table itself.
fn read_by(env: &Env, tasks: usize, pushdowns: &ScanPushdowns) -> Option<RecordBatch> {
    let shares = dealt(&env.open().unwrap(), tasks);
    let mut all = Vec::new();
    for (files, partitions) in shares {
        let scan = env
            .open()
            .unwrap()
            .delta_scan()
            .with_file_splits(files, partitions)
            .unwrap();
        all.extend(read(env, &*scan, pushdowns.clone()));
    }
    joined(&all)
}

/// Deletion vectors, partition columns, column mapping and type widening included; eight tasks
/// are more than any of these tables has files.
#[test]
fn the_tasks_together_read_the_rows_of_one_task_in_its_order() {
    for name in READABLE_TABLES {
        let env = Env::fixture(name);
        let whole = joined(&read(
            &env,
            &env.open().unwrap().delta_scan(),
            ScanPushdowns::default(),
        ));
        assert!(whole.is_some(), "{name}");
        for tasks in [1, 3, 8] {
            assert_eq!(
                read_by(&env, tasks, &ScanPushdowns::default()),
                whole,
                "{name}, {tasks} tasks"
            );
        }
    }
}

#[test]
fn a_pushed_filter_prunes_the_dealt_files() {
    let env = Env::fixture("partitioned");
    let table = env.open().unwrap();
    let pushdowns = ScanPushdowns {
        filters: vec![filter(PushdownExpr::eq(
            ColumnPath::new("n"),
            ScalarValue::Int32(2),
        ))],
        ..ScanPushdowns::default()
    };
    let whole = joined(&read(&env, &table.delta_scan(), pushdowns.clone())).unwrap();
    // The kernel keeps the one file of n = 2.
    assert_eq!(whole.num_rows(), 1);
    assert!(table.units().len() > 1);
    for tasks in [1, 3, 8] {
        assert_eq!(
            read_by(&env, tasks, &pushdowns).as_ref(),
            Some(&whole),
            "{tasks} tasks"
        );
    }
}

/// A table without files, and a task without a share: no rows, never the whole table.
#[test]
fn nothing_dealt_reads_nothing() {
    let env = Env::empty();
    std::fs::write(
        env.dir.join("_delta_log/00000000000000000000.json"),
        concat!(
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
            "\n",
            r#"{"metaData":{"id":"e","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{}}}"#,
            "\n"
        ),
    )
    .unwrap();
    for tasks in [1, 3] {
        assert_eq!(read_by(&env, tasks, &ScanPushdowns::default()), None);
    }

    let env = Env::fixture("partitioned");
    let scan = env
        .open()
        .unwrap()
        .delta_scan()
        .with_file_splits(vec![], vec![])
        .unwrap();
    assert!(read(&env, &*scan, ScanPushdowns::default()).is_empty());
}

#[test]
fn a_split_outside_the_listing_is_refused() {
    let env = Env::fixture("partitioned");
    let table = env.open().unwrap();
    let scan = table.delta_scan();
    let (files, partitions) = dealt(&table, 1).remove(0);
    let refused = |files: Vec<FileRef>, partitions: Vec<FilePartition>, why: &str| {
        let e = scan.with_file_splits(files, partitions).unwrap_err();
        assert!(e.to_string().contains(why), "{e}");
    };

    let mut other = files.clone();
    other[0].path = format!("{}.other", other[0].path).into();
    refused(other, partitions.clone(), "not a live file");

    let mut resized = files.clone();
    resized[0].size += 1;
    refused(resized, partitions.clone(), "differs");

    refused(vec![], partitions.clone(), "of none");

    let mut part = partitions.clone();
    part[0].splits[0].range = ByteRange::new(0, 1);
    refused(files.clone(), part, "a part of");

    let mut twice = partitions.clone();
    twice.push(partitions[0].clone());
    refused(files.clone(), twice, "dealt twice");

    // A scan that was dealt is not dealt again.
    let task = scan
        .with_file_splits(files.clone(), partitions.clone())
        .unwrap();
    assert!(task.deal().is_none());
    assert!(task.with_file_splits(files, partitions).is_err());
}

/// A file the pinned version no longer holds (removed by a later commit) is refused by a task
/// that opened the later version.
#[test]
fn a_file_of_another_version_is_refused() {
    let env = Env::fixture("partitioned");
    let table = env.open().unwrap();
    let (files, partitions) = dealt(&table, 1).remove(0);
    let version = std::fs::read_dir(env.dir.join("_delta_log"))
        .unwrap()
        .filter_map(|e| {
            let name = e.unwrap().file_name().into_string().unwrap();
            name.strip_suffix(".json")?.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    std::fs::write(
        env.dir.join(format!("_delta_log/{:020}.json", version + 1)),
        format!(
            "{{\"remove\":{{\"path\":{},\"deletionTimestamp\":0,\"dataChange\":true}}}}\n",
            serde_json::Value::from(table.units()[0].path.clone())
        ),
    )
    .unwrap();
    let later = env.open().unwrap();
    assert_eq!(later.units().len() + 1, table.units().len());
    let e = later
        .delta_scan()
        .with_file_splits(files, partitions)
        .unwrap_err();
    assert!(e.to_string().contains("not a live file"), "{e}");
}
