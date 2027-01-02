// SPDX-License-Identifier: Apache-2.0
//! The host's zone: `scan.timestamp` is read in it, and a file whose column needs it to be
//! converted is refused.

use std::process::Command;

use super::*;

/// When the first two snapshots of `pk` were committed, and a millisecond before, in New York.
const FIRST: &str = "2026-12-22 10:32:17.244";
const BEFORE_FIRST: &str = "2026-12-22 10:32:17.243";
const SECOND: &str = "2026-12-22 10:32:17.941";
const BEFORE_SECOND: &str = "2026-12-22 10:32:17.940";

/// Read in UTC, every one of these times would be before the first snapshot.
#[test]
fn scan_timestamp_is_read_in_the_hosts_zone() {
    let empty = tempfile::tempdir().unwrap();
    // The system's zone files, then none: the bundled database.
    for zone_files in [None, Some(empty.path())] {
        let mut child = Command::new(std::env::current_exe().unwrap());
        let name = "tests::scans::zones::in_new_york";
        child.args(["--exact", name, "--ignored"]);
        child.env("TZ", "America/New_York");
        if let Some(folder) = zone_files {
            child.env("TZDIR", folder);
        }
        let output = child.output().unwrap();
        let said = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && said.contains("1 passed"),
            "{zone_files:?}: {said}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run by `scan_timestamp_is_read_in_the_hosts_zone` with TZ set"]
async fn in_new_york() {
    for (time, snapshot) in [(FIRST, 1), (BEFORE_SECOND, 1), (SECOND, 2)] {
        let table = open("pk", &[("scan.timestamp", time)]).await.unwrap();
        assert_eq!(table.snapshot_id(), Some(snapshot), "{time}");
    }
    let early = open("pk", &[("scan.timestamp", BEFORE_FIRST)]).await;
    let early = early.unwrap_err();
    assert_eq!(
        early.error_class(),
        ErrorClass::KrishivTimeTravelNotFound,
        "{early}"
    );
    // The library finds the zone too, so a write goes ahead.
    crate::zoned::check_write("t").unwrap();
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_needs_the_zone_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/spark-4.1.db");
    copy(&fixtures.join("ev"), folder.path());
    // `z` was an INT or BIGINT when the files were written.
    let schemas = folder.path().join("schema");
    let last = std::fs::read_to_string(schemas.join("schema-3")).unwrap();
    let next = last
        .replace("\"id\" : 3,", "\"id\" : 4,")
        .replace("\"BIGINT\"", "\"TIMESTAMP(6) WITH LOCAL TIME ZONE\"");
    std::fs::write(schemas.join("schema-4"), next).unwrap();

    let table = open_folder(folder.path(), &[]).await.unwrap();
    // Our own reader takes the other columns.
    assert_eq!(sums(&table, &["id"]).await, (3, vec![6.0]));
    let refused = run(&table, Some(&["z"])).await.unwrap_err();
    assert_eq!(
        refused.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{refused}"
    );
    assert!(
        refused.to_string().contains("column `z` changed"),
        "{refused}"
    );
}
