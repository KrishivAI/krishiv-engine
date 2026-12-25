// SPDX-License-Identifier: Apache-2.0
//! One `VACUUM` run end to end on a local table: the DRY RUN rows, the deletes with the two
//! commits and `_last_vacuum_info`, no commits when logging is off, the retention errors.

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;

use super::retention::RetentionConf;
use super::run::BeforeDelete;
use super::tests::{META, add, remove};
use super::{VacuumOutcome, VacuumRequest, read_last_info, vacuum};
use crate::engine::tests::Fixture;
use crate::table::{DeltaTable, hadoop_path};

const DAY_MS: i64 = 24 * 3_600_000;

/// A table at version 2: `p=a/live.parquet` live, `p=b/gone.parquet` removed at time 1, plus an
/// untracked `p=a/old.parquet`, an empty directory and a hidden file.
pub(super) fn table() -> Fixture {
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
pub(super) fn later() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(now.as_millis()).unwrap() + 8 * DAY_MS
}

pub(super) fn request(dry_run: bool) -> VacuumRequest {
    VacuumRequest {
        dry_run,
        delete_concurrency: 2,
        now_ms: Some(later()),
        ..VacuumRequest::default()
    }
}

pub(super) fn run(
    f: &Fixture,
    request: &VacuumRequest,
) -> Result<VacuumOutcome, krishiv_common::error::KrishivError> {
    let table = f.block_on(DeltaTable::open(f.engine.clone(), None, &Config::new()))?;
    f.block_on(vacuum(&table, request))
}

pub(super) fn operations(f: &Fixture) -> Vec<String> {
    commit_infos(f)
        .iter()
        .map(|i| i["operation"].as_str().unwrap_or("other").to_owned())
        .collect()
}

/// The `commitInfo` of every commit after the table's own three (`null` for a commit without).
pub(super) fn commit_infos(f: &Fixture) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    for v in 3.. {
        let path = f.dir.join(format!("_delta_log/{v:020}.json"));
        let Ok(text) = std::fs::read_to_string(path) else {
            break;
        };
        let info = text
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .find_map(|a| a.get("commitInfo").cloned());
        out.push(info.unwrap_or_default());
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
    // A directory no listing can read (unless the tests run as root): reaching the listing would
    // be another error.
    let closed = f.dir.join("closed");
    std::fs::create_dir(&closed).unwrap();
    let mode = |m| {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(m)).unwrap();
    };
    mode(0o000);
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
    mode(0o755);
    std::fs::remove_dir(&closed).unwrap();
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

/// A run on a table whose one live file the log names as `raw`, stored at `at` below the root,
/// beside an untracked old file that must go.
fn run_with_live(f: &Fixture, raw: &str, at: &str, lite: bool) -> VacuumOutcome {
    f.write("_delta_log/00000000000000000000.json", META);
    f.write("_delta_log/00000000000000000001.json", &add(raw, None));
    f.write(
        "_delta_log/00000000000000000002.json",
        // LITE's candidates: the same file removed before under its plain name, and a dead one.
        &[remove(at, Some(1)), remove("old.parquet", Some(1))].concat(),
    );
    f.write(at, "live");
    f.write("old.parquet", "x");
    let request = VacuumRequest {
        lite,
        ..request(false)
    };
    let outcome = run(f, &request).unwrap();
    assert!(f.dir.join(at).exists(), "the live file {raw} was deleted");
    assert!(!f.dir.join("old.parquet").exists());
    outcome
}

#[test]
fn a_live_file_named_through_a_link_to_the_root_is_kept() {
    for lite in [false, true] {
        let f = Fixture::new();
        let link = f.dir.parent().unwrap().join("link");
        std::os::unix::fs::symlink(&f.dir, &link).unwrap();
        let raw = format!("file://{}/x.parquet", link.display());
        run_with_live(&f, &raw, "x.parquet", lite);
    }
}

#[test]
fn a_live_file_behind_links_inside_the_root_is_kept_with_the_links() {
    let f = Fixture::new();
    // first -> second -> data
    std::os::unix::fs::symlink(f.dir.join("second"), f.dir.join("first")).unwrap();
    std::os::unix::fs::symlink("data", f.dir.join("second")).unwrap();
    run_with_live(&f, "first/x.parquet", "data/x.parquet", false);
    assert!(f.dir.join("first/x.parquet").exists(), "a link was deleted");
}

#[test]
fn a_live_file_named_with_other_encoding_is_kept() {
    for lite in [false, true] {
        let f = Fixture::new();
        // The last directory of the root, its first letter percent-encoded.
        let text = f.dir.display().to_string();
        let (above, last) = text.rsplit_once('/').unwrap();
        let encoded = format!("%{:02X}{}", last.as_bytes()[0], &last[1..]);
        let raw = format!("file://{above}/{encoded}/x.parquet");
        run_with_live(&f, &raw, "x.parquet", lite);
    }
}

#[test]
fn a_log_naming_another_store_stops_the_run_before_any_delete() {
    let f = table();
    f.write(
        "_delta_log/00000000000000000003.json",
        &add("s3a://bucket/t/x.parquet", None),
    );
    let err = run(&f, &request(false)).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(f.dir.join("p=a/old.parquet").exists());
    assert!(f.dir.join("p=b/gone.parquet").exists());
    assert_eq!(operations(&f).len(), 1, "no VACUUM START");
}

/// [`META`] with a retention property.
fn meta_retaining(text: &str) -> String {
    let config = format!(r#""configuration":{{"delta.deletedFileRetentionDuration":"{text}"}}"#);
    let meta = META.replace(r#""configuration":{}"#, &config);
    assert_ne!(meta, META);
    meta
}

#[test]
fn the_tables_retention_sets_the_cut_however_it_is_spelled() {
    for spelled in ["30 days", "INTERVAL 30 DAYS", "interval 1 week 2 days"] {
        let f = table();
        f.write(
            "_delta_log/00000000000000000000.json",
            &meta_retaining(spelled),
        );
        // Eight days on, every old file is past a week but not past the table's own horizon.
        let outcome = run(&f, &request(false)).unwrap();
        assert!(
            f.dir.join("p=a/old.parquet").exists(),
            "{spelled}: {outcome:?}"
        );
        let start = &commit_infos(&f)[0];
        assert_ne!(
            start["operationParameters"]["defaultRetentionMillis"], "604800000",
            "{spelled}"
        );
    }
    let f = table();
    f.write(
        "_delta_log/00000000000000000000.json",
        &meta_retaining("soon"),
    );
    let err = run(&f, &request(false)).unwrap_err();
    assert!(
        err.error_class()
            .name()
            .starts_with("INVALID_INTERVAL_FORMAT"),
        "{err}"
    );
    assert!(f.dir.join("p=a/old.parquet").exists());
    assert!(operations(&f).is_empty());
}

/// A commit that changes the table's metadata, as `ALTER TABLE` makes.
fn alter() -> String {
    let meta = META.lines().nth(1).unwrap();
    meta.replace(r#""configuration":{}"#, r#""configuration":{"k":"v"}"#) + "\n"
}

#[test]
fn a_metadata_change_during_the_run_is_no_conflict() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let f = table();
    let opened = f
        .block_on(DeltaTable::open(f.engine.clone(), None, &Config::new()))
        .unwrap();
    // Between the table's opening and START.
    f.write("_delta_log/00000000000000000003.json", &alter());
    // Between START (4) and END (6).
    let log = f.dir.join("_delta_log/00000000000000000005.json");
    let done = AtomicBool::new(false);
    let request = VacuumRequest {
        before_delete: Some(BeforeDelete(std::sync::Arc::new(move |_| {
            if !done.swap(true, Ordering::SeqCst) {
                std::fs::write(&log, alter()).unwrap();
            }
            Ok(())
        }))),
        delete_concurrency: 1,
        ..request(false)
    };
    let outcome = f.block_on(vacuum(&opened, &request)).unwrap();
    assert!(
        matches!(outcome, VacuumOutcome::Done { deleted: 3, .. }),
        "{outcome:?}"
    );
    let infos = commit_infos(&f);
    assert_eq!(
        operations(&f),
        ["other", "VACUUM START", "other", "VACUUM END"]
    );
    assert_eq!(infos[1]["readVersion"], 3);
    assert_eq!(infos[3]["readVersion"], 5);
    assert!(f.dir.join("_delta_log/_last_vacuum_info").exists());
}

#[test]
fn a_last_info_write_that_never_ends_does_not_fail_the_run() {
    let f = table();
    let stalled = VacuumRequest {
        last_info_stalls: true,
        ..request(false)
    };
    let outcome = run(&f, &stalled).unwrap();
    assert!(
        matches!(outcome, VacuumOutcome::Done { deleted: 3, .. }),
        "{outcome:?}"
    );
    assert_eq!(operations(&f), ["VACUUM START", "VACUUM END"]);
    let end = &commit_infos(&f)[1];
    assert_eq!(end["operationParameters"]["status"], "COMPLETED");
    assert!(!f.dir.join("_delta_log/_last_vacuum_info").exists());
}

/// A run stopped in its deletes by `step`: its error, after checking START and END `FAILED`.
fn stopped_run(
    f: &Fixture,
    step: impl Fn(&super::Doomed) -> Result<(), krishiv_common::error::KrishivError>
    + Send
    + Sync
    + 'static,
) -> krishiv_common::error::KrishivError {
    let request = VacuumRequest {
        before_delete: Some(BeforeDelete(std::sync::Arc::new(step))),
        ..request(false)
    };
    let err = run(f, &request).unwrap_err();
    assert_eq!(operations(f), ["VACUUM START", "VACUUM END"]);
    let end = &commit_infos(f)[1];
    assert_eq!(end["operationParameters"]["status"], "FAILED");
    assert!(end.get("operationMetrics").is_none(), "{end}");
    assert!(!f.dir.join("_delta_log/_last_vacuum_info").exists());
    err
}

#[test]
fn a_run_cancelled_in_its_deletes_still_commits_its_failed_end() {
    let f = table();
    let cancel = std::sync::Arc::clone(&f.cancel);
    // Cancelled while the files go: the directories' batch does not start.
    let err = stopped_run(&f, move |_| {
        cancel.cancel();
        Ok(())
    });
    assert_eq!(err.error_class(), ErrorClass::OperationCanceled);
    assert!(f.dir.join("empty").exists());
}

#[test]
fn a_run_whose_deletes_fail_commits_its_failed_end() {
    let f = table();
    let err = stopped_run(&f, |_| {
        Err(krishiv_common::error::InternalError {
            message: "the pool is gone".to_owned(),
        }
        .into())
    });
    assert!(err.to_string().contains("the pool is gone"), "{err}");
}
