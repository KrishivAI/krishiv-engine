// SPDX-License-Identifier: Apache-2.0
//! Tests of the deferred and skipped records, and of what a retry takes.

use super::*;

fn files(epoch: u64, file: &str) -> Files<String> {
    Files {
        epoch,
        schema_id: 1,
        spec_id: 0,
        rows: 10,
        files: vec![file.into()],
    }
}

fn deferred(at_ms: u64, denied: bool, sections: Vec<Files<String>>) -> Deferred<String> {
    Deferred {
        table: "lake.events.a".into(),
        branch: "main".into(),
        at_ms,
        denied,
        error: "503".into(),
        sections,
    }
}

fn names(batch: &Batch<String>) -> Vec<(u64, &str)> {
    batch
        .sections
        .iter()
        .map(|s| (s.epoch, s.files[0].as_str()))
        .collect()
}

#[test]
fn the_formats_are_stable() {
    let record = deferred(1_766_600_000_000, true, vec![files(7, "a.parquet")]);
    let bytes = serialize(&record).unwrap();
    let expected = concat!(
        r#"{"version":1,"table":"lake.events.a","branch":"main","at-ms":1766600000000,"#,
        r#""denied":true,"error":"503","sections":[{"epoch":7,"schema-id":1,"spec-id":0,"#,
        r#""rows":10,"files":["a.parquet"]}]}"#
    );
    assert_eq!(String::from_utf8(bytes.clone()).unwrap(), expected);
    assert_eq!(parse::<Deferred<String>>(&bytes).unwrap(), record);

    let sections = [files(7, "a"), files(8, "b"), files(7, "c")];
    let skipped = Skipped::new("lake.events.a", &sections, "the table is gone");
    let bytes = serialize(&skipped).unwrap();
    let expected = concat!(
        r#"{"version":1,"table":"lake.events.a","rows":{"7":20,"8":10},"#,
        r#""reason":"the table is gone"}"#
    );
    assert_eq!(String::from_utf8(bytes.clone()).unwrap(), expected);
    assert_eq!(parse::<Skipped>(&bytes).unwrap(), skipped);
}

#[test]
fn other_records_are_refused() {
    for (bytes, version) in [(&br#"{"version":2}"#[..], 2), (br#"{"version":0}"#, 0)] {
        let error = parse::<Skipped>(bytes).unwrap_err();
        assert!(matches!(error, DeferError::Version(v) if v == version));
    }
    for bytes in [&b""[..], b"{}", br#"{"version":1}"#, br#"{"version":1,"#] {
        let error = parse::<Skipped>(bytes).unwrap_err();
        assert!(matches!(error, DeferError::Json(_)));
    }
}

#[test]
fn paths_read_back() {
    let uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1";
    // The second branch starts with an `e` in hexadecimal; the third is a path by itself.
    for branch in ["main", "\u{e9}t\u{e9}", "a/../e1"] {
        let key = table_key(uuid, branch);
        assert_eq!(key.matches('/').count(), 1, "{key}");
        assert_eq!(parse_path(&path(&key, 12)), Some((key.as_str(), 12)));
        assert_eq!(uuid_of(&key), uuid);
    }
    assert_eq!(table_key("a", "main"), "a/6d61696e");
    for other in [
        "",
        "e1",
        "/e1",
        "a/e1",
        "/6d/e1",
        "a//e1",
        "a/6D/e1",
        "a/6d/1",
        "a/6d/e",
        "a/6d/e01",
        "a/6d/e1.tmp",
        "a/6d/6d/e2",
    ] {
        assert_eq!(parse_path(other), None, "{other}");
    }
}

#[test]
fn a_group_takes_the_deferred_sections_with_its_own() {
    let waiting = BTreeMap::from([
        (4, deferred(0, false, vec![files(3, "a"), files(4, "b")])),
        (6, deferred(0, false, vec![files(6, "c")])),
    ]);
    let batch = join(waiting, Some((7, vec![files(7, "d")]))).unwrap();
    assert_eq!(names(&batch), [(3, "a"), (4, "b"), (6, "c"), (7, "d")]);
    assert_eq!((batch.mark, batch.taken), (7, vec![4, 6]));
}

#[test]
fn a_retry_is_marked_with_the_newest_deferred_group() {
    let waiting = BTreeMap::from([
        (4, deferred(0, false, vec![files(4, "a")])),
        (6, deferred(0, false, vec![files(5, "b")])),
    ]);
    let batch = join(waiting, None).unwrap();
    assert_eq!((batch.mark, batch.taken), (6, vec![4, 6]));
}

#[test]
fn a_replayed_epoch_is_taken_once_from_the_oldest_file() {
    let waiting = BTreeMap::from([
        (4, deferred(0, false, vec![files(4, "a"), files(4, "b")])),
        (5, deferred(0, false, vec![files(4, "x"), files(5, "c")])),
    ]);
    let replayed = vec![files(4, "y"), files(5, "z"), files(3, "d")];
    let batch = join(waiting, Some((4, replayed))).unwrap();
    assert_eq!(names(&batch), [(3, "d"), (4, "a"), (4, "b"), (5, "c")]);
    // Group 5 was closed before the fall-back, so everything up to it is in or here.
    assert_eq!(batch.mark, 5);
}

#[test]
fn nothing_to_commit() {
    assert_eq!(join::<String>(BTreeMap::new(), None), None);
    assert_eq!(join::<String>(BTreeMap::new(), Some((3, vec![]))), None);
}

const MINUTE: u64 = 60_000;
const HOUR: Duration = Duration::from_secs(3600);

#[test]
fn a_table_may_wait_as_long_as_the_option_says() {
    let lag = Lag::failed(None, 0, false);
    assert!(!lag.too_long(60 * MINUTE, HOUR));
    assert!(lag.too_long(60 * MINUTE + 1, HOUR));
    // Never longer than a day.
    let day = 24 * 60 * MINUTE;
    assert!(!lag.too_long(day, HOUR * 1000));
    assert!(lag.too_long(day + 1, HOUR * 1000));
    // The clock went back.
    assert!(!Lag::failed(None, day, true).too_long(0, Duration::ZERO));
}

#[test]
fn a_table_that_refuses_access_waits_less() {
    let lag = Lag::failed(None, 0, true);
    assert!(!lag.too_long(15 * MINUTE, HOUR));
    assert!(lag.too_long(15 * MINUTE + 1, HOUR));
    assert!(lag.too_long(MINUTE + 1, Duration::from_secs(60)));

    // The short limit counts from the first refusal in a row.
    let lag = Lag::failed(Some(Lag::failed(None, 0, false)), 30 * MINUTE, true);
    let lag = Lag::failed(Some(lag), 40 * MINUTE, true);
    assert!(!lag.too_long(45 * MINUTE, HOUR));
    assert!(lag.too_long(45 * MINUTE + 1, HOUR));
    let lag = Lag::failed(Some(lag), 46 * MINUTE, false);
    assert!(!lag.too_long(60 * MINUTE, HOUR));
}

#[test]
fn a_restart_reads_the_lag_from_the_files() {
    let waiting = BTreeMap::from([
        (4, deferred(100, true, vec![])),
        (5, deferred(200, false, vec![])),
        (6, deferred(300, true, vec![])),
        (7, deferred(400, true, vec![])),
    ]);
    let lag = Lag {
        since_ms: 100,
        denied_since_ms: Some(300),
    };
    assert_eq!(Lag::of(&waiting), Some(lag));
    assert_eq!(Lag::of::<String>(&BTreeMap::new()), None);
}
