// SPDX-License-Identifier: Apache-2.0
//! [`DeltaChanges`] on delta-spark's change feed tables (`tests/fixtures/delta-4.4.1/cdf/`): the rows of a
//! version and the changes after it are the rows of the later version.

use std::collections::BTreeMap;
use std::path::PathBuf;

use arrow_cast::display::array_value_to_string;
use futures::FutureExt as _;
use krishiv_common::config::Config;
use krishiv_types::batch::Weights;
use serde_json::{Value, json};

use super::*;
use crate::table::oracle_tests::Env;

/// Rows as text, each with its weight; none with weight 0.
type Rows = BTreeMap<Vec<String>, i64>;

fn fixture(name: &str) -> Env {
    Env::fixture(&format!("cdf/{name}"))
}

/// The changes of `columns` of the table at its latest version.
fn changes(env: &Env, columns: &[&str]) -> DeltaChanges {
    let table = env
        .block_on(DeltaTable::open(env.engine.clone(), None, &Config::new()))
        .unwrap();
    let columns = columns.iter().map(|c| ColumnPath::new(*c)).collect();
    DeltaChanges::new(table, columns).unwrap()
}

fn version(v: u64) -> TableVersion {
    TableVersion(i64::try_from(v).unwrap())
}

fn units(env: &Env, changes: &DeltaChanges, from: Option<u64>, to: u64) -> Vec<Unit> {
    env.block_on(changes.units(from.map(version), version(to)))
        .unwrap()
        .iter()
        .map(|u| decode(u).unwrap())
        .collect()
}

fn add_batch(rows: &mut Rows, batch: &Batch) {
    for r in 0..batch.num_rows() {
        let key = batch
            .data()
            .columns()
            .iter()
            .map(|c| array_value_to_string(c, r).unwrap())
            .collect();
        *rows.entry(key).or_default() += match batch.weights() {
            Weights::Column(w) => w.value(r),
            _ => 1,
        };
    }
    rows.retain(|_, w| *w != 0);
}

fn try_read(
    env: &Env,
    changes: &DeltaChanges,
    from: Option<u64>,
    to: u64,
) -> Result<Rows, KrishivError> {
    env.block_on(async {
        let mut rows = Rows::new();
        for unit in changes.units(from.map(version), version(to)).await? {
            let mut reader = changes.reader(unit).await?;
            while let Some(batch) = reader.next().await? {
                assert_eq!(batch.data().schema(), changes.schema());
                add_batch(&mut rows, &batch);
            }
            assert!(reader.next().await?.is_none());
        }
        Ok(rows)
    })
}

fn read(env: &Env, changes: &DeltaChanges, from: Option<u64>, to: u64) -> Rows {
    try_read(env, changes, from, to).unwrap()
}

/// The rows of version `to` read by the table's own scan, as [`Rows`].
fn scanned(env: &Env, columns: &[&str], to: u64) -> Rows {
    let table = env
        .block_on(DeltaTable::open(
            env.engine.clone(),
            Some(to),
            &Config::new(),
        ))
        .unwrap();
    let columns: Vec<_> = columns.iter().map(|c| ColumnPath::new(*c)).collect();
    let source = scan_source(&table, &columns).unwrap();
    let mut rows = Rows::new();
    for batch in env.run(Arc::new(source)) {
        add_batch(&mut rows, &Batch::new(batch));
    }
    rows
}

/// Every range of the versions `0..=last` applied to its first version gives its last.
fn every_range_applies(env: &Env, columns: &[&str], last: u64) {
    let changes = changes(env, columns);
    let at: Vec<Rows> = (0..=last).map(|v| scanned(env, columns, v)).collect();
    assert!(at.iter().any(|rows| !rows.is_empty()));
    for to in 0..=last {
        let whole = usize::try_from(to).unwrap();
        assert_eq!(read(env, &changes, None, to), at[whole], "all of {to}");
        for from in 0..=to {
            let mut rows = at[usize::try_from(from).unwrap()].clone();
            for (row, weight) in read(env, &changes, Some(from), to) {
                *rows.entry(row).or_default() += weight;
            }
            rows.retain(|_, w| *w != 0);
            assert_eq!(rows, at[whole], "{from} to {to}");
        }
    }
}

fn log(env: &Env) -> PathBuf {
    let root = env.engine.table_root().to_file_path().unwrap();
    root.join("_delta_log")
}

/// The actions of the commit `version`.
fn actions(env: &Env, version: u64) -> Vec<Value> {
    std::fs::read_to_string(log(env).join(format!("{version:020}.json")))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn write_commit(env: &Env, version: u64, actions: &[Value]) {
    let text: String = actions.iter().map(|a| format!("{a}\n")).collect();
    std::fs::write(log(env).join(format!("{version:020}.json")), text).unwrap();
}

/// The `add` of the append commit `version`.
fn added(env: &Env, version: u64) -> Value {
    actions(env, version)
        .into_iter()
        .find_map(|a| a.get("add").cloned())
        .unwrap()
}

/// `add` for a copy of its file named `to`.
fn copied(env: &Env, add: &Value, to: &str, data_change: bool) -> Value {
    let root = env.engine.table_root().to_file_path().unwrap();
    std::fs::copy(root.join(add["path"].as_str().unwrap()), root.join(to)).unwrap();
    let mut add = add.clone();
    add["path"] = json!(to);
    add["dataChange"] = json!(data_change);
    json!({ "add": add })
}

fn removed(add: &Value, data_change: bool) -> Value {
    json!({"remove": {
        "path": add["path"], "deletionTimestamp": 1_700_000_000_000_i64, "dataChange": data_change,
        "extendedFileMetadata": true, "partitionValues": add["partitionValues"], "size": add["size"],
    }})
}

/// The `basic` table after its two appends, then one commit that compacts the first file and appends
/// a copy of the second.
fn compacted() -> Env {
    let env = fixture("basic");
    for v in 3..=6 {
        for kind in ["json", "crc"] {
            std::fs::remove_file(log(&env).join(format!("{v:020}.{kind}"))).unwrap();
        }
    }
    let (first, second) = (added(&env, 1), added(&env, 2));
    let commit = [
        removed(&first, false),
        copied(&env, &first, "compacted.parquet", false),
        copied(&env, &second, "again.parquet", true),
    ];
    write_commit(&env, 3, &commit);
    env
}

#[test]
fn updates_deletes_and_merges_apply() {
    every_range_applies(&fixture("basic"), &["id", "name", "v"], 6);
}

/// Version 1 appends a file that version 2 puts a deletion vector on: read with the vector, the append
/// would lack the rows the feed then retracts.
#[test]
fn a_file_is_read_as_its_commit_wrote_it() {
    let env = fixture("dv");
    every_range_applies(&env, &["id", "name", "v"], 4);
    let changes = changes(&env, &["id"]);
    let planned = units(&env, &changes, Some(0), 2);
    assert!(
        matches!(planned[0], Unit::File { version: 1, .. }),
        "{planned:?}"
    );
    assert_eq!(planned[1..], [Unit::Feed { start: 2, end: 2 }]);
}

#[test]
fn a_projection_is_read_in_its_order() {
    let env = fixture("basic");
    every_range_applies(&env, &["v", "id"], 6);
    let changes = changes(&env, &["v", "id"]);
    let schema = changes.schema();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["v", "id"]);
}

#[test]
fn no_column_still_counts_the_rows() {
    let env = fixture("basic");
    let changes = changes(&env, &[]);
    let count = |from, to| read(&env, &changes, from, to).get(&Vec::new()).copied();
    assert_eq!(count(None, 2), Some(4));
    assert_eq!(count(Some(0), 1), Some(3));
    assert_eq!(count(Some(3), 4), Some(-1));
}

#[test]
fn a_partition_column_is_read_from_files_and_feed() {
    let env = fixture("partitioned");
    let table = env
        .block_on(DeltaTable::open(env.engine.clone(), None, &Config::new()))
        .unwrap();
    let names: Vec<String> = table
        .inner()
        .schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    every_range_applies(&env, &names, table.version());
}

#[test]
fn a_compaction_changes_nothing_and_an_append_beside_it_is_read() {
    let env = compacted();
    every_range_applies(&env, &["id", "name", "v"], 3);
    let changes = changes(&env, &["id"]);
    let file = |version, path: &str| Unit::File {
        version,
        path: path.to_owned(),
    };
    let path = |v| added(&env, v)["path"].as_str().unwrap().to_owned();
    // The first file is gone at version 3, so it is found through version 1.
    assert_eq!(
        units(&env, &changes, Some(0), 3),
        [
            file(1, &path(1)),
            file(3, &path(2)),
            file(3, "again.parquet"),
        ]
    );
    assert_eq!(units(&env, &changes, Some(3), 3), []);
}

/// Neighbouring commits that remove rows are one range of the feed.
#[test]
fn neighbouring_removing_commits_are_one_unit() {
    let env = fixture("basic");
    let changes = changes(&env, &["id"]);
    assert_eq!(
        units(&env, &changes, Some(2), 6),
        [Unit::Feed { start: 3, end: 6 }]
    );
}

#[test]
fn without_the_feed_appends_are_read_and_removes_fail() {
    let env = fixture("enabled-later");
    let columns = ["id"];
    let changes = changes(&env, &columns);
    assert_eq!(read(&env, &changes, Some(0), 1), scanned(&env, &columns, 1));
    try_read(&env, &changes, Some(1), 3).unwrap();
    let err = try_read(&env, &changes, Some(3), 5).unwrap_err();
    assert_eq!(err.error_class().name(), "DELTA_MISSING_CHANGE_DATA");
}

#[test]
fn a_missing_commit_and_a_backward_range_are_refused() {
    let env = fixture("basic");
    let changes = changes(&env, &["id"]);
    let units = |from, to| env.block_on(changes.units(Some(version(from)), version(to)));
    assert_eq!(
        units(5, 7).unwrap_err().error_class().name(),
        "DELTA_LOG_FILE_NOT_FOUND"
    );
    assert_eq!(
        units(2, 1).unwrap_err().error_class().name(),
        "INTERNAL_ERROR"
    );
}

/// Each read is polled once and dropped, then awaited: no batch is lost.
#[test]
fn a_dropped_read_loses_no_rows() {
    let env = fixture("basic");
    let changes = changes(&env, &["id", "v"]);
    let whole = read(&env, &changes, Some(1), 5);
    let rows = env.block_on(async {
        let mut rows = Rows::new();
        for unit in changes.units(Some(version(1)), version(5)).await.unwrap() {
            let mut reader = changes.reader(unit).await.unwrap();
            loop {
                let polled = reader.next().now_or_never();
                let batch = match polled {
                    Some(batch) => batch,
                    None => reader.next().await,
                };
                let Some(batch) = batch.unwrap() else { break };
                add_batch(&mut rows, &batch);
            }
        }
        rows
    });
    assert_eq!(rows, whole);
}

fn counts(env: &Env, from: u64, to: u64) -> Option<ChangeCounts> {
    let changes = changes(env, &["id"]);
    env.block_on(changes.change_counts(version(from), version(to)))
        .unwrap()
}

/// The counts of each commit, told from the log, are the insertions and retractions a reader gets, and the
/// range's are their sum.
#[test]
fn the_counts_of_a_commit_are_the_rows_it_changed() {
    for (name, last) in [("basic", 6), ("dv", 4)] {
        let env = fixture(name);
        let changes = changes(&env, &["id", "name", "v"]);
        let (mut added, mut removed) = (0, 0);
        for v in 1..=last {
            // An unchanged image cancels in `read`, so each batch's weights are added up as they come.
            let (mut plus, mut minus) = (0, 0);
            env.block_on(async {
                for unit in changes
                    .units(Some(version(v - 1)), version(v))
                    .await
                    .unwrap()
                {
                    let mut reader = changes.reader(unit).await.unwrap();
                    while let Some(batch) = reader.next().await.unwrap() {
                        for r in 0..batch.num_rows() {
                            match batch.weights() {
                                Weights::Column(w) if w.value(r) < 0 => minus += 1,
                                _ => plus += 1,
                            }
                        }
                    }
                }
            });
            let rows_after = scanned(&env, &["id", "name", "v"], v).values().sum::<i64>();
            let expected = ChangeCounts {
                added: plus,
                removed: minus,
                rows_after: u64::try_from(rows_after).unwrap(),
            };
            assert_eq!(counts(&env, v - 1, v), Some(expected), "{name} version {v}");
            added += plus;
            removed += minus;
        }
        let whole = counts(&env, 0, last).unwrap();
        assert_eq!((whole.added, whole.removed), (added, removed), "{name}");
    }
}

/// A compaction counts nothing; the append in the same commit counts its rows.
#[test]
fn a_compaction_counts_no_rows() {
    let env = compacted();
    let changes = changes(&env, &["id"]);
    let appended = read(&env, &changes, Some(2), 3).values().sum::<i64>();
    let counts = counts(&env, 2, 3).unwrap();
    assert_eq!(
        (counts.added, counts.removed),
        (u64::try_from(appended).unwrap(), 0)
    );
}

/// A file without a record count makes the count unknown, not zero.
#[test]
fn a_missing_record_count_is_unknown() {
    let env = compacted();
    let mut commit = actions(&env, 3);
    for action in &mut commit {
        if let Some(add) = action.get_mut("add").and_then(Value::as_object_mut) {
            add.remove("stats");
        }
    }
    write_commit(&env, 3, &commit);
    assert_eq!(counts(&env, 2, 3), None);
}

/// Two deletion vectors of one file can delete different rows, and the log has only how many: a change from one to
/// the other is unknown. A first vector, the last one taken away, and one a DELETE grew are counted.
#[test]
fn a_changed_deletion_vector_is_counted_only_when_the_log_tells_its_rows() {
    let env = compacted();
    let file = added(&env, 1);
    let with = |action: Value, rows: u64| {
        let mut action = action;
        if rows > 0 {
            for body in action.as_object_mut().unwrap().values_mut() {
                body["deletionVector"] = json!({
                    "storageType": "i", "pathOrInlineDv": "x", "sizeInBytes": 1, "cardinality": rows,
                });
            }
        }
        action
    };
    for (operation, before, after, want) in [
        ("RESTORE", 1, 1, None),
        ("RESTORE", 1, 2, None),
        ("RESTORE", 0, 1, Some((0, 1))),
        ("RESTORE", 2, 0, Some((2, 0))),
        ("DELETE", 1, 2, Some((0, 1))),
    ] {
        let mut add = file.clone();
        add["dataChange"] = json!(true);
        let commit = [
            json!({"commitInfo": {"operation": operation, "operationParameters": {}}}),
            with(removed(&file, true), before),
            with(json!({ "add": add }), after),
        ];
        write_commit(&env, 3, &commit);
        let changes = changes(&env, &["id"]);
        let commit = env.block_on(changes.commit(3)).unwrap();
        assert_eq!(
            super::counts::rows_changed(&commit),
            want,
            "{operation} {before} {after}"
        );
    }
}

/// Without operation metrics, a command that rewrote files does not say how many of their rows changed.
#[test]
fn a_rewrite_without_metrics_is_unknown() {
    let env = compacted();
    let (first, second) = (added(&env, 1), added(&env, 2));
    let commit = [
        json!({"commitInfo": {"operation": "UPDATE", "operationParameters": {}}}),
        removed(&first, true),
        copied(&env, &second, "rewritten.parquet", true),
    ];
    write_commit(&env, 3, &commit);
    assert_eq!(counts(&env, 2, 3), None);
}

/// A first refresh cuts the snapshot by them, so they must be those of the units, one for one.
#[test]
fn the_sizes_of_a_snapshot_are_those_of_its_units() {
    let env = compacted();
    let changes = changes(&env, &[]);
    let to = changes.table.version();
    let sizes = env.block_on(changes.snapshot_bytes(version(to))).unwrap();
    let size = |unit: &Unit| {
        let Unit::File { path, .. } = unit else {
            panic!("a snapshot is read from files");
        };
        let mut files = changes.table.units().iter();
        files.find(|file| file.path == *path).unwrap().size
    };
    let of_units: Vec<u64> = units(&env, &changes, None, to).iter().map(size).collect();
    assert!(!of_units.is_empty() && of_units.iter().all(|size| *size > 0));
    assert_eq!(sizes, Some(of_units));
}
