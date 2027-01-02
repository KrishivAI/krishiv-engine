// SPDX-License-Identifier: Apache-2.0
//! Tests of the log entry: names, what each entry carries forward, and what a damaged or newer
//! file still tells.

use super::*;
use crate::checkpoint_level::CHECKPOINT_LEVEL;
use crate::manifest::tests::sample;

const W: WriterId = WriterId([7; 16]);

fn start_body() -> EntryBody {
    EntryBody::Start(StartBody {
        update_id: Some("deploy-1".to_owned()),
        expected_checkpoint: None,
        checkpoint_level: CHECKPOINT_LEVEL,
    })
}

fn checkpoint() -> (EntryHeader, EntryBody) {
    let m = sample();
    let start = EntryHeader::start(None, None, m.generation);
    let header = EntryHeader::checkpoint(&start, None, m.generation, m.epoch);
    (header, EntryBody::Checkpoint(Box::new(m)))
}

/// Writes any header and body under a valid checksum.
fn raw(kind: &'static str, version: u16, header: &EntryHeader, body: &str) -> Vec<u8> {
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    checkpoint_file::encode_with(kind, version, W, header, &body).unwrap()
}

#[test]
fn names_sort_as_numbers_and_only_entries_parse() {
    assert_eq!(entry_path(12), "log/00000000000000000012.json");
    for slot in [0, 12, u64::MAX] {
        let path = entry_path(slot);
        assert_eq!(entry_slot(path.trim_start_matches("log/")), Some(slot));
    }
    for bad in [
        "12.json",
        "00000000000000000012",
        "00000000000000000012.json.tmp",
        "+0000000000000000012.json",
        "99999999999999999999.json",
    ] {
        assert_eq!(entry_slot(bad), None, "{bad}");
    }
}

#[test]
fn every_kind_round_trips() {
    let operator = OperatorBody { update_id: None };
    let start = EntryHeader::start(None, Some(3), 1);
    let closing = EntryHeader::operator(Some(&start), 4);
    let (cp_header, cp) = checkpoint();
    // The build that a fence or a seal stops can be the one before: those two stay at format 1.
    for (header, body, version) in [
        (start, start_body(), 2),
        (cp_header, cp, 2),
        (closing.clone(), EntryBody::Fence(operator.clone()), 1),
        (closing, EntryBody::Sealed(operator), 1),
    ] {
        let bytes = encode_entry(&header, &body, W).unwrap();
        let entry = decode_entry(&bytes).unwrap();
        assert_eq!(entry.kind, body.kind());
        assert_eq!((entry.format_version, entry.writer), (version, W));
        assert_eq!(entry.header, header);
        assert_eq!(entry.body, Ok(body));
    }
}

/// An entry takes the maxima and the copied fields from the one before; a lower value of its own
/// does not lower a maximum.
#[test]
fn an_entry_carries_the_log_forward() {
    let txn_ids = vec![TxnIds {
        sink: "s".to_owned(),
        cluster: "c".to_owned(),
        topic: "t".to_owned(),
        ids: 8,
    }];
    let prev = EntryHeader {
        max_token: Some(9),
        max_generation: Some(4),
        max_epoch: Some(20),
        rollback_slot: Some(2),
        rollback_epoch: Some(5),
        rollback_token: Some(9),
        txn_ids: txn_ids.clone(),
        rebuilt_epoch: Some(6),
        rebuilt_slot: Some(1),
        ..EntryHeader::start(None, Some(9), 4)
    };
    let start = EntryHeader::start(Some(&prev), None, 5);
    assert_eq!((start.token, start.max_token), (None, Some(9)));
    assert_eq!(start.max_generation, Some(5));
    assert_eq!((start.epoch, start.max_epoch), (None, Some(20)));
    let cp = EntryHeader::checkpoint(&start, None, 5, EpochId(7));
    assert_eq!((cp.epoch, cp.max_epoch), (Some(7), Some(20)));
    let next = EntryHeader::checkpoint(&cp, None, 5, EpochId(21));
    assert_eq!(next.max_epoch, Some(21));
    for h in [&start, &cp, &next] {
        assert_eq!(h.txn_ids, txn_ids);
        assert_eq!(
            (h.rollback_slot, h.rollback_epoch, h.rollback_token),
            (Some(2), Some(5), Some(9))
        );
        assert_eq!((h.rebuilt_epoch, h.rebuilt_slot), (Some(6), Some(1)));
    }
}

/// A damaged body still shows the kind, the epoch and the maxima; a damaged header shows nothing.
#[test]
fn a_damaged_body_keeps_its_header() {
    let (header, body) = checkpoint();
    let mut bytes = encode_entry(&header, &body, W).unwrap();
    let mut bad_header = bytes.clone();
    bad_header[3] ^= 1;
    assert!(matches!(
        decode_entry(&bad_header),
        Err(CheckpointFileError::Header(_))
    ));
    bytes.pop();
    let entry = decode_entry(&bytes).unwrap();
    assert_eq!(
        (entry.kind, &entry.header),
        (EntryKind::Checkpoint, &header)
    );
    assert_eq!(entry.body, Err(CheckpointFileError::Checksum("checkpoint")));
}

/// An intact file this build cannot use is never damage, or a start would fall back past it.
#[test]
fn an_intact_file_of_another_build_is_a_hard_error() {
    let header = EntryHeader::start(None, None, 1);
    let ok = r#"{"update_id":null,"expected_checkpoint":null}"#;
    let hard = |bytes: &[u8]| {
        let e = decode_entry(bytes).unwrap_err();
        assert!(!e.is_corrupt(), "{e}");
        e
    };
    let newer = LOG_ENTRY_FORMAT_VERSION + 1;
    // Format 1 did not name the checkpoint level.
    let old = decode_entry(&raw("start", 1, &header, ok)).unwrap();
    let Ok(EntryBody::Start(start)) = old.body else {
        panic!("{old:?}");
    };
    assert_eq!(start.checkpoint_level, 1);
    for kind in ["start", "later"] {
        assert!(matches!(
            hard(&raw(kind, newer, &header, ok)),
            CheckpointFileError::Version { found, .. } if found == newer
        ));
    }
    assert!(matches!(
        hard(&raw("later", 1, &header, ok)),
        CheckpointFileError::Kind { .. }
    ));
    let no_fields = checkpoint_file::encode("start", 1, W, &()).unwrap();
    assert!(matches!(hard(&no_fields), CheckpointFileError::Body { .. }));
    let entry = decode_entry(&raw("start", 1, &header, r#"{"x":1}"#)).unwrap();
    assert!(entry.body.is_err_and(|e| !e.is_corrupt()));
}

#[test]
fn a_header_that_does_not_fit_is_refused() {
    let (header, body) = checkpoint();
    let wrong = [
        EntryHeader {
            generation: None,
            ..header.clone()
        },
        EntryHeader {
            epoch: None,
            ..header.clone()
        },
        EntryHeader {
            max_epoch: None,
            ..header.clone()
        },
        EntryHeader {
            epoch: header.epoch.map(|e| e + 1),
            max_epoch: header.max_epoch.map(|e| e + 1),
            ..header.clone()
        },
        EntryHeader {
            rollback_slot: Some(2),
            ..header.clone()
        },
        EntryHeader {
            rebuilt_epoch: Some(2),
            ..header.clone()
        },
    ];
    for h in wrong {
        assert!(encode_entry(&h, &body, W).is_err(), "{h:?}");
    }
    assert!(encode_entry(&header, &start_body(), W).is_err());

    // A fence and a seal always name the token they close below.
    let fence = EntryBody::Fence(OperatorBody { update_id: None });
    let closing = EntryHeader::operator(Some(&header), 4);
    assert!(encode_entry(&closing, &fence, W).is_ok());
    let nameless = EntryHeader {
        token: None,
        ..closing
    };
    assert!(encode_entry(&nameless, &fence, W).is_err());
}

/// A rollback is set as one and every later entry carries it on.
#[test]
fn a_rollback_is_carried_forward() {
    let start = EntryHeader::start(None, Some(3), 1).with_rollback(7, 5, 3);
    for next in [
        EntryHeader::start(Some(&start), Some(3), 2),
        EntryHeader::operator(Some(&start), 4),
        EntryHeader::checkpoint(&start, Some(3), 1, EpochId(9)),
    ] {
        assert_eq!(
            (next.rollback_slot, next.rollback_epoch, next.rollback_token),
            (Some(7), Some(5), Some(3))
        );
    }
}
