// SPDX-License-Identifier: Apache-2.0
//! The expected ids are worked out from Spark 4.2.0's source, not from a Spark run; logs written by Spark come with the
//! sink's goldens.

use super::*;

const QUERY: QueryId = QueryId(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);

fn file(name: &str, time: i64) -> LogEntry {
    LogEntry::add(format!("file:///t/{name}"), 10, time)
}

fn mark(sink: &str, commit: u64) -> CommitMark {
    CommitMark {
        query: QUERY,
        sink: SinkId::parse(sink).unwrap(),
        commit,
        writer: MarkWriter {
            cluster_id: None,
            incarnation: 0,
            generation: 3,
        },
    }
}

fn entry(sink: &str, commit: u64) -> LogEntry {
    mark(sink, commit).to_entry("file:///t", 0).unwrap()
}

fn listing(names: &[&str], default: u32) -> LogListing {
    LogListing::new(names.iter().copied(), default).unwrap()
}

#[test]
fn file_bytes() {
    let bytes = serialize(&[file("a%20b", 7), entry("0", 5)]).unwrap();
    let expected = concat!(
        "v1\n",
        r#"{"path":"file:///t/a%20b","size":10,"isDir":false,"modificationTime":7,"blockReplication":1,"blockSize":0,"action":"add"}"#,
        "\n",
        r#"{"path":"file:///t/_spark_metadata/krishiv-mark/v1/01234567-89ab-cdef-0123-456789abcdef/0/5/-/0/3","size":0,"isDir":true,"modificationTime":0,"blockReplication":1,"blockSize":0,"action":"add"}"#,
    );
    assert_eq!(std::str::from_utf8(&bytes).unwrap(), expected);
    assert_eq!(parse(&bytes).unwrap(), [file("a%20b", 7), entry("0", 5)]);
    assert_eq!(serialize(&[]).unwrap(), b"v1");
    assert_eq!(parse(b"v1").unwrap(), []);
}

#[test]
fn damaged_files() {
    assert_eq!(parse(b""), Err(FileLogError::Incomplete));
    for text in ["1", "v", "v0", "v-1", "v1x", "{}"] {
        assert_eq!(
            parse(text.as_bytes()),
            Err(FileLogError::BadVersion(text.to_owned()))
        );
    }
    assert_eq!(
        parse(b"v2\nanything"),
        Err(FileLogError::NewerVersion { found: 2, max: 1 })
    );
    for bytes in [b"v1\n{}".as_slice(), b"v1\n{\"path\":", b"v1\n\xff"] {
        assert!(matches!(
            parse(bytes),
            Err(FileLogError::BadEntry { line: 2, .. })
        ));
    }
}

#[test]
fn error_classes() {
    let text = |e: FileLogError| KrishivError::from(e).to_string();
    assert!(text(FileLogError::BadVersion("x".to_owned())).contains("MALFORMED_LOG_FILE"));
    assert!(
        text(FileLogError::NewerVersion { found: 2, max: 1 })
            .contains("INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION")
    );
    assert!(text(FileLogError::Incomplete).contains("Incomplete log file"));
}

#[test]
fn mark_round_trip() {
    let mut m = mark("sink_a-1", u64::MAX);
    m.writer = MarkWriter {
        cluster_id: Some(Arc::from("prod-1")),
        incarnation: 2,
        generation: 9,
    };
    let e = m.to_entry("s3://b/t/", 1).unwrap();
    assert!(
        e.path
            .starts_with("s3://b/t/_spark_metadata/krishiv-mark/v1/")
    );
    assert_eq!(CommitMark::from_entry(&e).unwrap(), Some(m.clone()));
    for bad in ["-", "", "a/b", "a b"] {
        m.writer.cluster_id = Some(Arc::from(bad));
        assert!(m.to_entry("s3://b/t", 1).is_err(), "{bad:?}");
    }
}

#[test]
fn entries_that_are_not_marks() {
    let mut e = entry("0", 1);
    e.is_dir = false;
    assert_eq!(CommitMark::from_entry(&e), Ok(None));
    e = file("dir", 1);
    e.is_dir = true;
    assert_eq!(CommitMark::from_entry(&e), Ok(None));
}

#[test]
fn unreadable_marks_are_errors() {
    let good = entry("0", 1);
    let with = |from: &str, to: &str| {
        let mut e = good.clone();
        e.path = e.path.replace(from, to);
        assert_ne!(e.path, good.path);
        CommitMark::from_entry(&e)
    };
    assert_eq!(
        with("/v1/", "/v2/"),
        Err(FileLogError::NewerVersion { found: 2, max: 1 })
    );
    assert!(matches!(
        with("/v1/", "/one/"),
        Err(FileLogError::BadVersion(_))
    ));
    for (from, to) in [
        ("/0/3", "/0"),
        ("/0/3", "/0/3/4"),
        ("/1/-/", "/x/-/"),
        ("89ab-cdef", "89abcdef"),
    ] {
        assert!(
            matches!(with(from, to), Err(FileLogError::BadMark(_))),
            "{from}"
        );
    }
}

#[test]
fn newest_mark_of_one_sink() {
    let log = [entry("a", 4), entry("b", 9), entry("a", 7), file("x", 0)];
    let newest = |sink| newest_mark(&log, QUERY, &SinkId::parse(sink).unwrap()).unwrap();
    assert_eq!(newest("a"), Some(mark("a", 7)));
    assert_eq!(newest("b"), Some(mark("b", 9)));
    assert_eq!(newest("c"), None);
    let other = newest_mark(&log, QueryId(1), &SinkId::parse("a").unwrap());
    assert_eq!(other, Ok(None));
}

#[test]
fn compaction_keeps_newest_marks_and_retained_files() {
    let log = vec![
        file("old", 10),
        entry("a", 1),
        entry("b", 1),
        file("edge", 50),
        entry("a", 2),
        file("new", 90),
    ];
    let kept = compact(log.clone(), 100, Some(50)).unwrap();
    assert_eq!(
        kept,
        [
            entry("b", 1),
            file("edge", 50),
            entry("a", 2),
            file("new", 90)
        ]
    );
    let all = compact(log, i64::MAX, None).unwrap();
    assert_eq!(
        all,
        [
            file("old", 10),
            entry("b", 1),
            file("edge", 50),
            entry("a", 2),
            file("new", 90)
        ]
    );
}

#[test]
fn file_names() {
    assert_eq!(parse_file_name("12"), Some((12, false)));
    assert_eq!(parse_file_name("9.compact"), Some((9, true)));
    for name in [
        "",
        "-1",
        "krishiv.json",
        ".9.compact.crc",
        "9.compact.tmp",
        "x",
    ] {
        assert_eq!(parse_file_name(name), None, "{name:?}");
    }
}

#[test]
fn intervals() {
    assert_eq!(listing(&["0", "1"], 10).interval(), 10);
    assert_eq!(listing(&["2.compact", "5.compact"], 10).interval(), 3);
    // (default, only compact id, interval)
    for (default, only, expected) in [
        (5, 11, 6),
        (10, 9, 10),
        (10, 4, 5),
        (2, 5, 2),
        (3, 5, 6),
        (4, 6, 7),
        (1, 1, 2),
        (1, 3, 1),
    ] {
        let name = format!("{only}.compact");
        assert_eq!(
            listing(&[&name], default).interval(),
            expected,
            "{default} {only}"
        );
    }
    assert_eq!(LogListing::new([], 0), Err(FileLogError::ZeroInterval));
    // A name above the signed 64-bit range is no log file, so it sets no interval.
    for only in [1 << 40, i64::MAX.unsigned_abs()] {
        let name = format!("{only}.compact");
        assert_eq!(
            LogListing::new([name.as_str()], 10),
            Err(FileLogError::IdTooLarge(only))
        );
    }
}

#[test]
fn the_largest_id_has_no_next_one() {
    let last = i64::MAX.unsigned_abs();
    let name = last.to_string();
    assert_eq!(
        listing(&[&name], 3).next_id(),
        Err(FileLogError::NoIdLeft(last))
    );
    let name = (last - 1).to_string();
    assert_eq!(listing(&[&name], 3).next_id(), Ok(last));
}

#[test]
fn ids_and_files() {
    let empty = listing(&["krishiv.json"], 3);
    assert_eq!((empty.newest(), empty.next_id()), (None, Ok(0)));
    assert_eq!(empty.state_files().unwrap(), Vec::<String>::new());

    let log = listing(&["0", "1", "2.compact", "3", "4"], 3);
    assert_eq!(log.next_id(), Ok(5));
    assert_eq!(log.file_name(5), "5.compact");
    assert_eq!(log.state_files().unwrap(), ["2.compact", "3", "4"]);
    assert_eq!(log.compaction_inputs(5).unwrap(), ["2.compact", "3", "4"]);

    let first = listing(&["0", "1"], 3);
    assert_eq!(first.state_files().unwrap(), ["0", "1"]);
    assert_eq!(first.compaction_inputs(2).unwrap(), ["0", "1"]);

    let hole = listing(&["2.compact", "4"], 3);
    assert_eq!(
        hole.state_files(),
        Err(FileLogError::MissingFile("3".to_owned()))
    );
}

#[test]
fn a_late_create_sees_newer_compactions() {
    let log = listing(&["6", "9.compact", "10", "19.compact"], 10);
    assert_eq!(log.compactions_from(6), ["9.compact", "19.compact"]);
    assert_eq!(log.compactions_from(19), ["19.compact"]);
    assert_eq!(log.compactions_from(20), Vec::<String>::new());
}

#[test]
fn expiry() {
    let names = ["0", "1", "2.compact", "3", "4", "5.compact", "6", "7"];
    let log = listing(&names, 3);
    // The newest 2 batches are 6 and 7, and 5.compact holds what is before them.
    assert_eq!(log.expired(7, 2), ["0", "1", "3", "4", "2.compact"]);
    assert_eq!(log.expired(7, 5), ["0", "1"]);
    assert_eq!(log.expired(7, 6), Vec::<String>::new());
    assert_eq!(log.expired(7, 100), Vec::<String>::new());
}

#[test]
fn config_file() {
    let config = LogConfig {
        compact_interval: 10,
    };
    let bytes = config.serialize().unwrap();
    assert_eq!(bytes, br#"{"version":1,"compactInterval":10}"#);
    assert_eq!(LogConfig::parse(&bytes), Ok(config));
    assert!(
        LogConfig {
            compact_interval: 0
        }
        .serialize()
        .is_err()
    );
    assert_eq!(
        LogConfig::parse(br#"{"version":2,"other":true}"#),
        Err(FileLogError::NewerVersion { found: 2, max: 1 })
    );
    assert_eq!(
        LogConfig::parse(br#"{"version":1,"compactInterval":0}"#),
        Err(FileLogError::ZeroInterval)
    );
    for damaged in [
        "",
        "{}",
        r#"{"version":1}"#,
        r#"{"version":0,"compactInterval":10}"#,
        r#"{"version":1,"compactInterval":-1}"#,
    ] {
        assert!(
            matches!(
                LogConfig::parse(damaged.as_bytes()),
                Err(FileLogError::BadConfig(_))
            ),
            "{damaged}"
        );
    }
}

#[test]
fn the_config_file_is_not_a_log_file() {
    assert_eq!(listing(&[CONFIG_FILE], 10).newest(), None);
}
