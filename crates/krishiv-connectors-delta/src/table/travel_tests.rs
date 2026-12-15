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
    let e = run(TravelTo::Version(1), late.clone()).unwrap_err();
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
    assert!(at(&f, TravelTo::Version(1)).is_err());
}
