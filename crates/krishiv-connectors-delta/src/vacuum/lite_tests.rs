// SPDX-License-Identifier: Apache-2.0
//! LITE `VACUUM` (design `0.4-delta-D1.md` §3.1 items 7 and 13): the commit range rule, commit
//! file names, and runs on a local table (removes, deletion vectors and change files as
//! candidates, `_last_vacuum_info`, LITE after LITE and after FULL, no commit before the cut).

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use url::Url;

use super::lite::commit_version;
use super::tests::{DV_FILE, DV_ID, META, add, remove};
use super::{VacuumOutcome, VacuumRequest, lite_range, read_last_info, vacuum};
use crate::engine::tests::Fixture;
use crate::table::{DeltaTable, hadoop_path};

const DAY_MS: i64 = 24 * 3_600_000;

#[test]
fn the_range_follows_delta_spark() {
    // No commit at or before the cut: nothing, whatever else holds.
    assert_eq!(lite_range(None, 5, None, 9).unwrap(), None);
    // A log from 0 with no last run: from the start.
    assert_eq!(lite_range(Some(3), 0, None, 9).unwrap(), Some((0, 3)));
    // After a last run: the version after it.
    assert_eq!(lite_range(Some(7), 0, Some(3), 9).unwrap(), Some((4, 7)));
    // Nothing new since the last run.
    assert_eq!(lite_range(Some(3), 0, Some(3), 9).unwrap(), None);
    // The start never passes the snapshot's version.
    assert_eq!(lite_range(Some(9), 0, Some(20), 9).unwrap(), Some((9, 9)));
    // A log past 0: a last run at or after its first commit is enough.
    assert_eq!(lite_range(Some(8), 5, Some(5), 9).unwrap(), Some((6, 8)));
    assert_eq!(lite_range(Some(8), 5, Some(7), 9).unwrap(), Some((8, 8)));
    for last in [None, Some(4)] {
        let err = lite_range(Some(8), 5, last, 9).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::DeltaCannotVacuumLite,
            "{last:?}"
        );
    }
}

#[test]
fn only_commit_files_have_a_version() {
    let v =
        |name: &str| commit_version(&Url::parse(&format!("file:///t/_delta_log/{name}")).unwrap());
    assert_eq!(v("00000000000000000012.json"), Some(12));
    assert_eq!(v("00000000000000000012.checkpoint.parquet"), None);
    assert_eq!(v("00000000000000000012.crc"), None);
    assert_eq!(v("0000000000000000012.json"), None);
    assert_eq!(v("0000000000000000001a.json"), None);
    assert_eq!(v("_last_checkpoint"), None);
    assert_eq!(v("_sidecars/00000000000000000012.json"), None);
}

/// A table at version 2: `p=a/live.parquet` live; `p=b/gone.parquet` (with a relative deletion
/// vector) removed at time 1; a change file; an untracked `p=a/old.parquet`, an empty
/// directory and a crafted remove of a commit file.
fn table() -> Fixture {
    let f = Fixture::new();
    f.write("_delta_log/00000000000000000000.json", META);
    f.write(
        "_delta_log/00000000000000000001.json",
        &[
            add("p=a/live.parquet", None),
            add("p=b/gone.parquet", Some(DV_ID)),
        ]
        .concat(),
    );
    let gone_dv = format!(
        r#"{{"remove":{{"path":"p=b/gone.parquet","dataChange":true,"deletionTimestamp":1,"size":1,"deletionVector":{{"storageType":"u","pathOrInlineDv":"{DV_ID}","offset":1,"sizeInBytes":10,"cardinality":1}}}}}}"#
    ) + "\n";
    let cdc = r#"{"cdc":{"path":"_change_data/c.parquet","partitionValues":{},"size":1,"dataChange":false}}"#
        .to_owned()
        + "\n";
    f.write(
        "_delta_log/00000000000000000002.json",
        &[
            gone_dv,
            cdc,
            remove("_delta_log/00000000000000000000.json", Some(1)),
        ]
        .concat(),
    );
    for file in [
        "p=a/live.parquet",
        "p=a/old.parquet",
        "p=b/gone.parquet",
        "_change_data/c.parquet",
        DV_FILE,
    ] {
        f.write(file, "x");
    }
    std::fs::create_dir_all(f.dir.join("empty")).unwrap();
    f
}

fn later() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(now.as_millis()).unwrap() + 8 * DAY_MS
}

fn lite(dry_run: bool, now_ms: i64) -> VacuumRequest {
    VacuumRequest {
        dry_run,
        lite: true,
        delete_concurrency: 2,
        now_ms: Some(now_ms),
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

#[test]
fn lite_dry_run_lists_the_logs_candidates_only() {
    let f = table();
    let base = hadoop_path(&f.root);
    let VacuumOutcome::DryRun(rows) = run(&f, &lite(true, later())).unwrap() else {
        panic!("not a dry run");
    };
    // No listing: `p=a/old.parquet` and `empty` are not candidates. `p=b` has one candidate
    // below it and nothing valid, so its row counts once; `_change_data` likewise (no hidden
    // filter in LITE). The commit file is never a candidate.
    assert_eq!(
        rows,
        [
            format!("{base}/_change_data/c.parquet"),
            format!("{base}/{DV_FILE}"),
            format!("{base}/p=b/gone.parquet"),
            format!("{base}/_change_data"),
            format!("{base}/ab"),
            format!("{base}/p=b"),
        ]
    );
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), None);
}

#[test]
fn lite_runs_record_their_end_and_read_on_from_it() {
    let f = table();
    let at = later();
    let outcome = run(&f, &lite(false, at)).unwrap();
    assert_eq!(
        outcome,
        VacuumOutcome::Done {
            path: hadoop_path(&f.root),
            files_to_delete: 6,
            deleted: 6,
            directories: 1,
        }
    );
    assert!(!f.dir.join("p=b").exists());
    assert!(!f.dir.join("_change_data").exists());
    assert!(f.dir.join("p=a/old.parquet").exists());
    assert!(f.dir.join("p=a/live.parquet").exists());
    assert!(f.dir.join("empty").exists());
    assert!(f.dir.join("_delta_log/00000000000000000000.json").exists());
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), Some(2));

    // LITE after LITE reads only the run's own START/END commits (3, 4): nothing to delete.
    let again = run(&f, &lite(false, at)).unwrap();
    assert!(
        matches!(
            again,
            VacuumOutcome::Done {
                files_to_delete: 0,
                ..
            }
        ),
        "{again:?}"
    );
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), Some(4));

    // FULL erases the record.
    let full = VacuumRequest {
        lite: false,
        ..lite(false, at)
    };
    run(&f, &full).unwrap();
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), None);
}

#[test]
fn lite_with_every_commit_after_the_cut_deletes_nothing() {
    let f = table();
    // A clock in 1970: the cut is before every commit file's time.
    let outcome = run(&f, &lite(false, 1_000)).unwrap();
    assert!(
        matches!(
            outcome,
            VacuumOutcome::Done {
                files_to_delete: 0,
                deleted: 0,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert!(f.dir.join("p=b/gone.parquet").exists());
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), None);
}
