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
            Weights::Const(w) => *w,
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

/// The feed is turned on at version 2 and off at version 4: version 3 updates with it, version 5 deletes without.
#[test]
fn a_commit_without_a_feed_is_read_from_the_files_it_rewrote() {
    let env = fixture("enabled-later");
    every_range_applies(&env, &["id", "name", "v"], 5);
    let changes = changes(&env, &["id", "name", "v"]);
    assert_eq!(
        units(&env, &changes, Some(2), 3),
        [Unit::Feed { start: 3, end: 3 }]
    );
    let planned = units(&env, &changes, Some(4), 5);
    assert!(
        matches!(planned[..], [Unit::Rewrite { version: 5, .. }]),
        "{planned:?}"
    );
}

/// A commit that writes two rows again beside one it changes gives only the changed one.
#[test]
fn copied_rows_are_no_changes() {
    let env = fixture("enabled-later");
    let changes = changes(&env, &["id"]);
    let rows = env.block_on(async {
        let mut rows = 0;
        for unit in changes.units(Some(version(4)), version(5)).await.unwrap() {
            let mut reader = changes.reader(unit).await.unwrap();
            while let Some(batch) = reader.next().await.unwrap() {
                assert_eq!(batch.weights(), &Weights::Const(-1));
                rows += batch.num_rows();
            }
        }
        rows
    });
    let count = |v| scanned(&env, &["id"], v).values().sum::<i64>();
    assert_eq!(i64::try_from(rows).unwrap(), count(4) - count(5));
}

/// A vacuumed file of an older version is missing change data, not a broken table: the view is computed again.
#[test]
fn a_removed_file_that_is_gone_is_missing_change_data() {
    let env = fixture("enabled-later");
    let changes = changes(&env, &["id"]);
    let planned = units(&env, &changes, Some(4), 5);
    let Unit::Rewrite { removed, .. } = &planned[0] else {
        panic!("{planned:?}");
    };
    let root = env.engine.table_root().to_file_path().unwrap();
    std::fs::remove_file(root.join(&removed[0])).unwrap();
    let err = try_read(&env, &changes, Some(4), 5).unwrap_err();
    assert_eq!(err.error_class().name(), "DELTA_MISSING_CHANGE_DATA");
}

/// A reader of the first form still reads the units that have not changed.
#[test]
fn only_a_rewrite_has_the_second_unit_version() {
    let rewrite = Unit::Rewrite {
        version: 2,
        removed: vec!["a".to_owned()],
        added: Vec::new(),
    };
    for (unit, version) in [
        (Unit::Feed { start: 1, end: 2 }, 1),
        (rewrite, REWRITE_VERSION),
    ] {
        let mut encoded = encode(&unit).unwrap();
        assert_eq!(encoded.version, version);
        assert_eq!(decode(&encoded).unwrap(), unit);
        encoded.version = 3;
        decode(&encoded).unwrap_err();
    }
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

/// The table with column mapping, whose log goes to version 6, and a commit 7 that gives `a2` and `b`, both strings,
/// each other's column of the files, as two renames and one more do.
fn names_swapped() -> (Env, Value) {
    let env = Env::fixture("column-mapping-name");
    let actions = actions(&env, 5);
    let before = actions.into_iter().find(|a| a.get("metaData").is_some());
    let before = before.unwrap();
    let text = before["metaData"]["schemaString"].as_str().unwrap();
    let mut schema: Value = serde_json::from_str(text).unwrap();
    let fields = schema["fields"].as_array_mut().unwrap();
    let at = |name: &str| fields.iter().position(|f| f["name"] == name).unwrap();
    let (a, b) = (at("a2"), at("b"));
    fields[a]["name"] = json!("b");
    fields[b]["name"] = json!("a2");
    fields.swap(a, b);
    let mut after = before.clone();
    after["metaData"]["schemaString"] = json!(schema.to_string());
    write_commit(&env, 7, &[after]);
    (env, before)
}

/// Every row shows other values, and no commit lists one.
#[test]
fn a_read_column_that_moves_in_the_files_is_refused() {
    let (env, before) = names_swapped();
    let refused = |columns: &[&str], from, to| {
        let result = try_read(&env, &changes(&env, columns), Some(from), to);
        result
            .err()
            .map(|e| e.error_class().name() == "DELTA_MISSING_CHANGE_DATA")
    };
    assert_ne!(scanned(&env, &["a2"], 6), scanned(&env, &["a2"], 7));
    assert_eq!(refused(&["id", "a2"], 6, 7), Some(true));
    assert_eq!(refused(&["b"], 5, 7), Some(true));
    // The columns that stay where they are, and the version after the commit.
    assert_eq!(refused(&["id", "s", "p"], 5, 7), None);
    assert_eq!(refused(&["a2"], 7, 7), None);
    // Files of the commits in between are read by the names of their own commits.
    write_commit(&env, 8, &[before]);
    assert_eq!(scanned(&env, &["a2"], 6), scanned(&env, &["a2"], 8));
    assert_eq!(refused(&["a2"], 6, 8), Some(true));
    assert_eq!(refused(&["id"], 6, 8), None);
}

/// A dropped column's name given to a new column is another column; a rename of one that is not read is nothing.
#[test]
fn a_metadata_commit_is_judged_by_the_read_columns() {
    let env = Env::fixture("column-mapping-name");
    let fails = |column, from| {
        let result = try_read(&env, &changes(&env, &[column]), Some(from), 6);
        result.err().map(|e| e.error_class().name().to_owned())
    };
    assert_eq!(fails("b", 3).as_deref(), Some("DELTA_MISSING_CHANGE_DATA"));
    assert_eq!(fails("b", 5), None);
    assert_eq!(fails("id", 1), None);
    assert_eq!(fails("a2", 2), None);
}
