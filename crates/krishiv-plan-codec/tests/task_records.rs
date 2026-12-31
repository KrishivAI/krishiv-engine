// SPDX-License-Identifier: Apache-2.0
//! The records of the coordinator's log: their golden bytes, and what a
//! reader refuses.
//!
//! The bytes in `tests/golden-task/` are on users' disks. They are never
//! written again: `KRISHIV_BLESS_GOLDEN=1` writes only a file that is
//! missing.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::path::Path;

use krishiv_plan_codec::task::{
    MAX_BINARY_VERSION, MemberId, PROTOCOL, Record, SUPPORTED, StoredRecord, Supported, TaskError,
    decode_record, encode_record,
};

fn term_start() -> Record {
    Record::TermStart {
        member: MemberId {
            node_id: 1,
            process_start: 0x0123_4567_89AB_CDEF,
        },
        binary_version: "0.4.0".to_owned(),
    }
}

fn records() -> [(&'static str, Record); 3] {
    [
        (
            "100-cluster-version",
            Record::ClusterVersion { protocol: PROTOCOL },
        ),
        ("102-term-start", term_start()),
        (
            "103-cluster-origin",
            Record::ClusterOrigin {
                cluster_id: *b"0123456789abcdef",
                incarnation: 1,
            },
        ),
    ]
}

fn good() -> Vec<u8> {
    encode_record(&term_start(), PROTOCOL, 3).unwrap()
}

fn refused(bytes: &[u8]) -> TaskError {
    decode_record(bytes, SUPPORTED).unwrap_err()
}

#[test]
fn the_records_have_not_changed() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden-task");
    for (name, record) in records() {
        let bytes = encode_record(&record, PROTOCOL, 3).unwrap();
        let path = root.join(format!("{name}.bin"));
        if !path.exists() && std::env::var_os("KRISHIV_BLESS_GOLDEN").is_some() {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(&path, &bytes).unwrap();
        }
        let golden = std::fs::read(&path).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(bytes, golden, "{name}: the format has changed");
        assert_eq!(
            decode_record(&golden, SUPPORTED).unwrap(),
            StoredRecord { term: 3, record },
            "{name}"
        );
    }
}

#[test]
fn a_cut_record_is_never_read_as_another() {
    for (name, record) in records() {
        let bytes = encode_record(&record, PROTOCOL, 3).unwrap();
        for length in 0..bytes.len() {
            // A cut between two fields is good protobuf, so the fields that
            // are gone must be missed.
            let error = refused(&bytes[..length]);
            assert!(
                !matches!(error, TaskError::TooLarge { .. }),
                "{name} cut at {length}: {error}"
            );
        }
    }
}

#[test]
fn another_release_is_told_from_damage() {
    // The first field is the protocol, the second the kind.
    let mut protocol = good();
    protocol[1] = 2;
    let error = refused(&protocol);
    assert!(
        matches!(error, TaskError::Protocol { found: 2, .. }),
        "{error}"
    );
    assert!(error.is_other_release());

    let mut kind = good();
    kind[3] = 110;
    let error = refused(&kind);
    assert!(matches!(error, TaskError::Kind(110)), "{error}");
    assert!(error.is_other_release());

    // Field 3, the name of a feature.
    let mut feature = good();
    feature.splice(4..4, [0x1A, 1, b'x']);
    let error = refused(&feature);
    assert!(matches!(error, TaskError::Features(_)), "{error}");
    assert!(error.is_other_release());

    // A message between nodes has no place in the log.
    let mut message = good();
    message[3] = 1;
    assert!(!refused(&message).is_other_release());
    // Field 15.
    let mut field = good();
    field.extend([0x78, 1]);
    assert!(!refused(&field).is_other_release());
}

/// `task.proto`: a later field that is not named in `required_features` is
/// one that an older reader may skip.
#[test]
fn a_later_field_in_a_body_is_skipped() {
    let record = Record::ClusterVersion { protocol: PROTOCOL };
    let mut bytes = encode_record(&record, PROTOCOL, 3).unwrap();
    // The body is the last field of the envelope: its tag, its length, and
    // two bytes.
    assert_eq!(bytes[6..8], [0x32, 2]);
    bytes[7] += 2;
    // Field 15.
    bytes.extend([0x78, 1]);
    assert_eq!(
        decode_record(&bytes, SUPPORTED).unwrap(),
        StoredRecord { term: 3, record }
    );
}

#[test]
fn an_active_version_that_is_not_supported_is_refused() {
    let bytes = encode_record(&Record::ClusterVersion { protocol: PROTOCOL }, PROTOCOL, 1).unwrap();
    // A later release that has dropped version 1.
    let later = Supported { min: 2, max: 3 };
    let error = decode_record(&bytes, later).unwrap_err();
    assert!(
        matches!(error, TaskError::Protocol { found: 1, .. }),
        "{error}"
    );
    let error = encode_record(&term_start(), 2, 1).unwrap_err();
    assert!(
        matches!(error, TaskError::Protocol { found: 2, .. }),
        "{error}"
    );

    // An envelope of version 1 that makes version 2 the active one.
    let next = Record::ClusterVersion { protocol: 2 };
    let mut bytes = bytes;
    assert_eq!(bytes[6..], [0x32, 2, 0x08, 1]);
    bytes[9] = 2;
    for error in [
        decode_record(&bytes, SUPPORTED).unwrap_err(),
        encode_record(&next, PROTOCOL, 1).unwrap_err(),
    ] {
        assert!(
            matches!(error, TaskError::Protocol { found: 2, supported } if supported == SUPPORTED),
            "{error}"
        );
    }
    let both = Supported { min: 1, max: 2 };
    assert_eq!(
        decode_record(&bytes, both).unwrap(),
        StoredRecord {
            term: 1,
            record: next
        }
    );
}

#[test]
fn a_record_that_breaks_a_rule_is_not_written() {
    let version = |binary_version: String| Record::TermStart {
        member: MemberId {
            node_id: 1,
            process_start: 1,
        },
        binary_version,
    };
    let member = |node_id, process_start| Record::TermStart {
        member: MemberId {
            node_id,
            process_start,
        },
        binary_version: "0.4.0".to_owned(),
    };
    for record in [
        version(String::new()),
        version("x".repeat(MAX_BINARY_VERSION + 1)),
        member(0, 1),
        member(1, 0),
        Record::ClusterVersion { protocol: 0 },
        Record::ClusterOrigin {
            cluster_id: [1; 16],
            incarnation: 0,
        },
    ] {
        let error = encode_record(&record, PROTOCOL, 1).unwrap_err();
        assert!(
            matches!(error, TaskError::Invalid(_)),
            "{record:?}: {error}"
        );
    }
    let longest = version("x".repeat(MAX_BINARY_VERSION));
    let bytes = encode_record(&longest, PROTOCOL, 1).unwrap();
    assert_eq!(
        decode_record(&bytes, SUPPORTED).unwrap(),
        StoredRecord {
            term: 1,
            record: longest
        }
    );
    let error = encode_record(&term_start(), PROTOCOL, 0).unwrap_err();
    assert!(matches!(error, TaskError::Invalid(_)), "{error}");
}
