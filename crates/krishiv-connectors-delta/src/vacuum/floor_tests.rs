// SPDX-License-Identifier: Apache-2.0
//! The history a run keeps for the table's readers: the files after a reader's version, change
//! data and deletion vectors, `RETAIN 0 HOURS`, a history that is gone, the LITE record, and the
//! spill mode's equal answer.

use delta_kernel::Snapshot;

use super::floor::first_unbroken;
use super::run_tests::{request, run};
use super::tests::{DV_FILE, DV_ID, META, add, remove};
use super::{HistoryFloor, Horizon, VacuumOutcome, VacuumRequest, horizon, read_last_info};
use crate::engine::tests::Fixture;
use crate::table::hadoop_path;

const FILES: [&str; 6] = [
    "p=a/live.parquet",
    "p=b/one.parquet",
    "p=b/two.parquet",
    "p=b/three.parquet",
    "_change_data/c.parquet",
    DV_FILE,
];

fn commit(f: &Fixture, version: u64, actions: &[String]) {
    f.write(&format!("_delta_log/{version:020}.json"), &actions.concat());
}

/// A table at version 4. Version 2 removes `one`, version 3 `two` (with a deletion vector) and
/// writes a change file, version 4 removes `three`; every remove is at time 1, long expired.
fn table() -> Fixture {
    let f = Fixture::new();
    f.write("_delta_log/00000000000000000000.json", META);
    commit(
        &f,
        1,
        &[
            add("p=a/live.parquet", None),
            add("p=b/one.parquet", None),
            add("p=b/two.parquet", Some(DV_ID)),
            add("p=b/three.parquet", None),
        ],
    );
    commit(&f, 2, &[remove("p=b/one.parquet", Some(1))]);
    let two = format!(
        r#"{{"remove":{{"path":"p=b/two.parquet","dataChange":true,"deletionTimestamp":1,"size":1,"deletionVector":{{"storageType":"u","pathOrInlineDv":"{DV_ID}","offset":1,"sizeInBytes":10,"cardinality":1}}}}}}"#
    ) + "\n";
    let cdc = r#"{"cdc":{"path":"_change_data/c.parquet","partitionValues":{},"size":1,"dataChange":false}}"#
        .to_owned()
        + "\n";
    commit(&f, 3, &[two, cdc]);
    commit(&f, 4, &[remove("p=b/three.parquet", Some(1))]);
    for file in FILES {
        f.write(file, "x");
    }
    f
}

fn floors(versions: &[u64]) -> Vec<HistoryFloor> {
    versions
        .iter()
        .map(|&version| HistoryFloor {
            version,
            reader: format!("v{version}"),
        })
        .collect()
}

fn at(versions: &[u64]) -> VacuumRequest {
    VacuumRequest {
        floors: floors(versions),
        ..request(false)
    }
}

/// The table's files that are still there.
fn left(f: &Fixture) -> Vec<&'static str> {
    FILES
        .into_iter()
        .filter(|file| f.dir.join(file).exists())
        .collect()
}

#[test]
fn vacuum_keeps_files_a_view_needs() {
    let f = table();
    run(&f, &at(&[3])).unwrap();
    assert_eq!(left(&f), ["p=a/live.parquet", "p=b/three.parquet"]);
}

#[test]
fn the_lowest_reader_decides() {
    let f = table();
    run(&f, &at(&[4, 3, 2])).unwrap();
    // All but `one`, which version 2 itself removed.
    assert_eq!(
        left(&f),
        [
            "p=a/live.parquet",
            "p=b/two.parquet",
            "p=b/three.parquet",
            "_change_data/c.parquet",
            DV_FILE,
        ]
    );
}

#[test]
fn vacuum_keeps_change_data_and_deletion_vectors() {
    let f = table();
    run(&f, &at(&[2])).unwrap();
    assert!(f.dir.join("_change_data/c.parquet").exists());
    assert!(f.dir.join(DV_FILE).exists());
    // Without the reader both go.
    run(&f, &request(false)).unwrap();
    assert!(!f.dir.join(DV_FILE).exists());
    assert_eq!(left(&f).first(), Some(&"p=a/live.parquet"));
}

#[test]
fn vacuum_retain_zero_keeps_the_floor() {
    let f = table();
    let zero = |versions: &[u64]| {
        let mut r = at(versions);
        r.retain_hours = Some(0.0);
        r.retention.check = false;
        r
    };
    run(&f, &zero(&[3])).unwrap();
    assert_eq!(left(&f), ["p=a/live.parquet", "p=b/three.parquet"]);
}

#[test]
fn a_reader_at_the_latest_version_changes_nothing() {
    let (with, without) = (table(), table());
    let kept = run(&with, &at(&[4])).unwrap();
    let plain = run(&without, &request(false)).unwrap();
    let counts = |o: &VacuumOutcome| match o {
        VacuumOutcome::Done {
            files_to_delete,
            deleted,
            directories,
            ..
        } => (*files_to_delete, *deleted, *directories),
        VacuumOutcome::DryRun(_) => panic!("a dry run"),
    };
    assert_eq!(counts(&kept), counts(&plain));
    assert_eq!(left(&with), left(&without));
}

#[test]
fn a_dry_run_leaves_the_kept_files_out() {
    let f = table();
    let dry = VacuumRequest {
        dry_run: true,
        ..at(&[2])
    };
    let VacuumOutcome::DryRun(rows) = run(&f, &dry).unwrap() else {
        panic!("not a dry run");
    };
    assert_eq!(
        rows,
        [format!("{}/p=b/one.parquet", hadoop_path(&f.root))],
        "only what version 2 removed"
    );
}

#[test]
fn a_history_is_the_unbroken_run_of_commits() {
    assert_eq!(first_unbroken(&[2, 3, 4], 4), 2);
    assert_eq!(first_unbroken(&[2, 4], 4), 4);
    assert_eq!(first_unbroken(&[2, 3], 4), 5);
    assert_eq!(first_unbroken(&[], 4), 5);
}

#[test]
fn a_reader_below_a_cleaned_log_leaves_the_others_their_history() {
    let f = table();
    let root = f.root.clone();
    let dir = f.dir.clone();
    let keep = f.run(move |e| {
        let snapshot = Snapshot::builder_for(root.as_str()).build(e).unwrap();
        // Log cleanup after the snapshot was read: versions 0 to 2 are gone.
        for v in 0..3 {
            std::fs::remove_file(dir.join(format!("_delta_log/{v:020}.json"))).unwrap();
        }
        [
            horizon(e, &snapshot, 0, &floors(&[1, 3]), "t").unwrap(),
            horizon(e, &snapshot, 0, &floors(&[1]), "t").unwrap(),
        ]
    });
    assert_eq!(keep[0].floor, Some(3), "reader 1 lost its history");
    assert_eq!(keep[1], Horizon::at(0));
}

#[test]
fn a_lite_run_records_no_version_past_the_floor() {
    let f = table();
    let lite = |versions: &[u64]| VacuumRequest {
        lite: true,
        ..at(versions)
    };
    run(&f, &lite(&[3])).unwrap();
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), Some(3));
    assert_eq!(left(&f), ["p=a/live.parquet", "p=b/three.parquet"]);
    // The reader has moved on: the next LITE run finds the file it kept.
    run(&f, &lite(&[])).unwrap();
    assert_eq!(left(&f), ["p=a/live.parquet"]);
}

#[test]
fn the_lite_record_never_goes_back() {
    let keep = Horizon {
        floor: Some(3),
        ..Horizon::at(0)
    };
    assert_eq!(keep.lite_end(Some(9), None), Some(3));
    assert_eq!(keep.lite_end(Some(9), Some(5)), Some(5));
    assert_eq!(keep.lite_end(Some(2), None), Some(2));
    assert_eq!(keep.lite_end(None, Some(5)), None);
    assert_eq!(Horizon::at(0).lite_end(Some(9), Some(5)), Some(9));
}
