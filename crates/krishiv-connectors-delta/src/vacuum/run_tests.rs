// SPDX-License-Identifier: Apache-2.0
//! One `VACUUM` run end to end on a local table: the DRY RUN rows, the deletes with the two
//! commits and `_last_vacuum_info`, no commits when logging is off, the retention errors.

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;

use super::retention::RetentionConf;
use super::tests::{META, add, remove};
use super::{VacuumOutcome, VacuumRequest, read_last_info, vacuum};
use crate::engine::tests::Fixture;
use crate::table::{DeltaTable, hadoop_path};

const DAY_MS: i64 = 24 * 3_600_000;

/// A table at version 2: `p=a/live.parquet` live, `p=b/gone.parquet` removed at time 1, plus an
/// untracked `p=a/old.parquet`, an empty directory and a hidden file.
fn table() -> Fixture {
    let f = Fixture::new();
    f.write("_delta_log/00000000000000000000.json", META);
    f.write(
        "_delta_log/00000000000000000001.json",
        &[add("p=a/live.parquet", None), add("p=b/gone.parquet", None)].concat(),
    );
    f.write(
        "_delta_log/00000000000000000002.json",
        &remove("p=b/gone.parquet", Some(1)),
    );
    for file in [
        "p=a/live.parquet",
        "p=a/old.parquet",
        "p=b/gone.parquet",
        "_tmp/x.parquet",
    ] {
        f.write(file, "x");
    }
    std::fs::create_dir_all(f.dir.join("empty")).unwrap();
    f
}

/// Eight days from now: every file written by [`table`] is past the one-week horizon.
fn later() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(now.as_millis()).unwrap() + 8 * DAY_MS
}

fn request(dry_run: bool) -> VacuumRequest {
    VacuumRequest {
        dry_run,
        delete_concurrency: 2,
        now_ms: Some(later()),
        ..VacuumRequest::default()
    }
}

fn run(
    f: &Fixture,
    request: &VacuumRequest,
) -> Result<VacuumOutcome, krishiv_common::error::KrishivError> {
    let table = f.block_on(DeltaTable::open(f.engine.clone(), None, &Config::new()))?;
    f.block_on(vacuum(&table, request))
}

fn operations(f: &Fixture) -> Vec<String> {
    let mut out = Vec::new();
    for v in 3.. {
        let path = f.dir.join(format!("_delta_log/{v:020}.json"));
        let Ok(text) = std::fs::read_to_string(path) else {
            break;
        };
        let info: serde_json::Value = text
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .find(|a| a.get("commitInfo").is_some())
            .unwrap();
        out.push(info["commitInfo"]["operation"].as_str().unwrap().to_owned());
    }
    out
}

#[test]
fn dry_run_lists_the_delete_set_and_changes_nothing() {
    let f = table();
    let base = hadoop_path(&f.root);
    let VacuumOutcome::DryRun(rows) = run(&f, &request(true)).unwrap() else {
        panic!("not a dry run");
    };
    assert_eq!(
        rows,
        [
            format!("{base}/p=a/old.parquet"),
            format!("{base}/p=b/gone.parquet"),
            format!("{base}/empty"),
        ]
    );
    assert!(f.dir.join("p=a/old.parquet").exists());
    assert!(operations(&f).is_empty());
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), None);
    assert!(!f.dir.join("_delta_log/_last_vacuum_info").exists());
}

#[test]
fn a_run_deletes_and_commits_start_and_end() {
    let f = table();
    let outcome = run(&f, &request(false)).unwrap();
    assert_eq!(
        outcome,
        VacuumOutcome::Done {
            path: hadoop_path(&f.root),
            files_to_delete: 3,
            deleted: 3,
            // `p=a`, `p=b`, `empty`, `_tmp` hidden, `_delta_log` hidden: three, plus the root.
            directories: 4,
        }
    );
    assert!(!f.dir.join("p=a/old.parquet").exists());
    assert!(!f.dir.join("p=b/gone.parquet").exists());
    assert!(!f.dir.join("empty").exists());
    // Kept: the live file, the emptied partition (its old file went in this run), hidden files.
    assert!(f.dir.join("p=a/live.parquet").exists());
    assert!(f.dir.join("p=b").exists());
    assert!(f.dir.join("_tmp/x.parquet").exists());
    assert_eq!(operations(&f), ["VACUUM START", "VACUUM END"]);
    assert_eq!(
        std::fs::read_to_string(f.dir.join("_delta_log/_last_vacuum_info")).unwrap(),
        "{}"
    );

    // The next run takes the partition directory emptied by the first.
    let again = run(&f, &request(false)).unwrap();
    assert!(
        matches!(again, VacuumOutcome::Done { deleted: 1, .. }),
        "{again:?}"
    );
    assert!(!f.dir.join("p=b").exists());
}

#[test]
fn logging_off_makes_no_commits() {
    let f = table();
    let req = VacuumRequest {
        logging: Some(false),
        ..request(false)
    };
    assert!(matches!(
        run(&f, &req).unwrap(),
        VacuumOutcome::Done { deleted: 3, .. }
    ));
    assert!(operations(&f).is_empty());
}

#[test]
fn retention_is_checked_before_any_listing() {
    let f = table();
    let strict = RetentionConf {
        check: true,
        ignore_window: false,
    };
    let short = VacuumRequest {
        retain_hours: Some(100.0),
        retention: strict,
        ..request(false)
    };
    let err = run(&f, &short).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::DeltaVacuumRetentionPeriodTooShort
    );
    let negative = VacuumRequest {
        retain_hours: Some(-1.0),
        ..short
    };
    let err = run(&f, &negative).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::DeltaVacuumRetentionPeriodNegative
    );
    assert!(f.dir.join("p=a/old.parquet").exists());

    // RETAIN 0 with the check off, on the real clock: the horizon is now, so a file written a
    // moment ago is old too.
    let zero = VacuumRequest {
        retain_hours: Some(0.0),
        retention: RetentionConf {
            check: false,
            ignore_window: true,
        },
        dry_run: true,
        ..VacuumRequest::default()
    };
    let rows = |r: &VacuumRequest| match run(&f, r).unwrap() {
        VacuumOutcome::DryRun(rows) => rows.len(),
        other => panic!("not a dry run: {other:?}"),
    };
    // Files are written at least 20 ms before the clock is read (the cut is strict).
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(rows(&zero), 3);
    // Without it the week's horizon keeps them: only directories (any age) with no old file
    // and nothing valid below them are listed, `empty` and `p=b` (whose one file is new).
    let default = VacuumRequest {
        dry_run: true,
        ..VacuumRequest::default()
    };
    assert_eq!(rows(&default), 2);
}
