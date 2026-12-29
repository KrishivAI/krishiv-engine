// SPDX-License-Identifier: Apache-2.0
//! [`super::resolve_version`] on local logs whose commit files have chosen modification times.
//! The expected values follow delta-spark 4.4.1's source; the Spark run of design §6 confirms them.

use std::time::{Duration, SystemTime};

use krishiv_common::error::ErrorClass;

use super::*;
use crate::engine::tests::Fixture;

const META: &str = concat!(
    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
    "\n",
    r#"{"metaData":{"id":"6f3e4f0a-1111-2222-3333-444455556666","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1700000000000}}"#,
    "\n",
);
const T0: i64 = 1_700_000_000_000;

/// A table whose version `i` was committed at `T0 + offsets[i]`.
fn table(offsets: &[i64]) -> Fixture {
    let f = Fixture::new();
    for (v, offset) in offsets.iter().enumerate() {
        let rel = format!("_delta_log/{v:020}.json");
        let add = format!(
            r#"{{"add":{{"path":"f{v}.parquet","partitionValues":{{}},"size":1,"modificationTime":1,"dataChange":true}}}}"#
        ) + "\n";
        f.write(&rel, if v == 0 { META } else { &add });
        let at = Duration::from_millis(u64::try_from(T0 + offset).unwrap());
        std::fs::File::options()
            .write(true)
            .open(f.dir.join(&rel))
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + at)
            .unwrap();
    }
    f
}

fn options(now_ms: i64) -> TravelOptions {
    TravelOptions {
        enforce_retention: true,
        now_ms,
        zone: "UTC".to_owned(),
        text: TimeText {
            java: |ms, zone| format!("java {} {zone}", ms - T0),
            spark: |ms, zone| format!("spark {} {zone}", ms - T0),
        },
        name: "default.t".to_owned(),
    }
}

fn at(f: &Fixture, to: TravelTo) -> Result<u64, KrishivError> {
    f.block_on(resolve_version(&f.engine, to, options(T0 + 10_000)))
}

fn time(offset: i64) -> TravelTo {
    TravelTo::TimestampMs(T0 + offset)
}

#[test]
fn a_version_must_be_in_the_log() {
    let f = table(&[0, 1_000, 2_000]);
    for v in 0..3 {
        assert_eq!(
            at(&f, TravelTo::Version(v)).unwrap(),
            u64::try_from(v).unwrap()
        );
    }
    for v in [-1, 3, i64::MAX] {
        let e = at(&f, TravelTo::Version(v)).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::DeltaVersionNotFound);
        assert!(
            e.to_string()
                .contains(&format!("to version {v}. Available versions: [0, 2].")),
            "{e}"
        );
    }
}

#[test]
fn a_time_reads_the_last_commit_at_or_before_it() {
    let f = table(&[0, 1_000, 2_000]);
    for (offset, version) in [(0, 0), (999, 0), (1_000, 1), (1_999, 1), (2_000, 2)] {
        assert_eq!(at(&f, time(offset)).unwrap(), version, "{offset}");
    }
}

#[test]
fn a_time_outside_the_log_is_refused() {
    let f = table(&[0, 1_000, 2_000]);
    let e = at(&f, time(-1)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaTimestampEarlierThanCommitRetention
    );
    for part in ["java -1 UTC", "java 0 UTC", "spark 0 UTC"] {
        assert!(e.to_string().contains(part), "{part}: {e}");
    }
    let e = at(&f, time(2_001)).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DeltaTimestampGreaterThanCommit);
    for part in ["java 2001 UTC", "java 2000 UTC", "spark 2000 UTC"] {
        assert!(e.to_string().contains(part), "{part}: {e}");
    }
}

/// Commit files copied or restored out of order: version 1 is older than version 0, so it is taken
/// as one millisecond after it (the kernel's search would answer otherwise).
#[test]
fn commit_times_are_made_increasing() {
    let f = table(&[5_000, 1_000, 5_001, 9_000]);
    for (offset, version) in [(5_000, 0), (5_001, 1), (5_002, 2), (8_999, 2), (9_000, 3)] {
        assert_eq!(at(&f, time(offset)).unwrap(), version, "{offset}");
    }
    let e = at(&f, time(4_999)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaTimestampEarlierThanCommitRetention
    );
}

#[test]
fn an_old_version_is_refused_past_the_retention() {
    const WEEK_MS: i64 = 7 * 24 * HOUR_MS;
    let f = table(&[0, 1_000, 2_000]);
    let run = |to, options| f.block_on(resolve_version(&f.engine, to, options));
    // Committed exactly the retention ago is still readable; one millisecond more is not.
    assert_eq!(
        run(TravelTo::Version(1), options(T0 + 1_000 + WEEK_MS)).unwrap(),
        1
    );
    let late = options(T0 + 1_001 + WEEK_MS);
    let e = run(TravelTo::Version(1), late).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaUnsupportedTimeTravelBeyondDeletedFileRetentionDuration
    );
    assert!(e.to_string().contains("(168 HOURS)"), "{e}");
    // The latest version is always readable, and the conf turns the check off.
    let far = options(T0 + 100 * WEEK_MS);
    assert_eq!(run(TravelTo::Version(2), far.clone()).unwrap(), 2);
    let off = TravelOptions {
        enforce_retention: false,
        ..far
    };
    assert_eq!(run(TravelTo::Version(0), off).unwrap(), 0);
}

#[test]
fn a_log_without_its_first_commit_and_no_checkpoint_has_no_history() {
    let f = table(&[0, 1_000, 2_000]);
    std::fs::remove_file(f.dir.join("_delta_log/00000000000000000000.json")).unwrap();
    let e = at(&f, TravelTo::Version(1)).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DeltaNoRecreatableHistoryFound);
}

/// A table with in-commit timestamps: version `i` carries `T0 + times[i]` in its `commitInfo` from
/// version `from` on. Every commit file's modification time is far from all of them.
fn ict_table(times: &[i64], from: usize) -> Fixture {
    let f = Fixture::new();
    let mut configuration = r#""delta.enableInCommitTimestamps":"true""#.to_owned();
    if from > 0 {
        configuration += &format!(
            r#","delta.inCommitTimestampEnablementVersion":"{from}","delta.inCommitTimestampEnablementTimestamp":"{}""#,
            T0 + times[from]
        );
    }
    let protocol = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["inCommitTimestamp"]}}"#;
    let plain = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
    let metadata = |configuration: &str| {
        format!(
            r#"{{"metaData":{{"id":"6f3e4f0a-1111-2222-3333-444455556666","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{{}}}}]}}","partitionColumns":[],"configuration":{{{configuration}}},"createdTime":1700000000000}}}}"#
        )
    };
    for (v, offset) in times.iter().enumerate() {
        let mut lines = Vec::new();
        if v >= from {
            lines.push(format!(
                r#"{{"commitInfo":{{"inCommitTimestamp":{}}}}}"#,
                T0 + offset
            ));
        }
        if v == from {
            lines.push(protocol.to_owned());
            lines.push(metadata(&configuration));
        } else if v == 0 {
            lines.push(plain.to_owned());
            lines.push(metadata(""));
        }
        lines.push(format!(
            r#"{{"add":{{"path":"f{v}.parquet","partitionValues":{{}},"size":1,"modificationTime":1,"dataChange":true}}}}"#
        ));
        let rel = format!("_delta_log/{v:020}.json");
        f.write(&rel, &(lines.join("\n") + "\n"));
        // Before enablement the file's time is the commit's time; from it on, it must not be read.
        let mtime = if v < from { T0 + offset } else { T0 + 500_000 };
        std::fs::File::options()
            .write(true)
            .open(f.dir.join(&rel))
            .unwrap()
            .set_modified(
                SystemTime::UNIX_EPOCH + Duration::from_millis(u64::try_from(mtime).unwrap()),
            )
            .unwrap();
    }
    f
}

#[test]
fn in_commit_timestamps_from_creation_ignore_file_times() {
    let f = ict_table(&[0, 1_000, 2_000], 0);
    for (offset, version) in [(0, 0), (999, 0), (1_000, 1), (1_999, 1), (2_000, 2)] {
        assert_eq!(at(&f, time(offset)).unwrap(), version, "{offset}");
    }
    assert_eq!(
        at(&f, time(-1)).unwrap_err().error_class(),
        ErrorClass::DeltaTimestampEarlierThanCommitRetention
    );
    assert_eq!(
        at(&f, time(2_001)).unwrap_err().error_class(),
        ErrorClass::DeltaTimestampGreaterThanCommit
    );
}

#[test]
fn in_commit_timestamps_enabled_later_split_the_search_at_enablement() {
    let f = ict_table(&[0, 1_000, 5_000, 6_000], 2);
    for (offset, version) in [
        (0, 0),
        (1_000, 1),
        (4_999, 1),
        (5_000, 2),
        (5_999, 2),
        (6_000, 3),
    ] {
        assert_eq!(at(&f, time(offset)).unwrap(), version, "{offset}");
    }
}

#[test]
fn retention_is_counted_in_whole_hours_rounded_down() {
    let ninety_minutes = HOUR_MS + HOUR_MS / 2;
    let e = check_retention(T0 - ninety_minutes - 1, T0, ninety_minutes).unwrap_err();
    assert!(e.to_string().contains("(1 HOURS)"), "{e}");
    check_retention(T0 - ninety_minutes, T0, ninety_minutes).unwrap();
}

#[test]
fn equal_commit_times_step_by_one_millisecond() {
    let mut commits: Vec<CommitAt> = (0..4).map(|v| CommitAt::new(v, 7)).collect();
    make_increasing(&mut commits);
    let times: Vec<i64> = commits.iter().map(|c| c.timestamp).collect();
    assert_eq!(times, [7, 8, 9, 10]);
    assert_eq!(last_at_or_before(&commits, 9).map(|c| c.version), Some(2));
    assert_eq!(last_at_or_before(&commits, 6).map(|c| c.version), Some(0));
    assert!(last_at_or_before(&[], 6).is_none());
}
