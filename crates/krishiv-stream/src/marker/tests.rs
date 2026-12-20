// SPDX-License-Identifier: Apache-2.0
//! Commit markers: round trip, path, and refusals.

use super::*;

fn writer() -> WriterId {
    WriterId::from_random([3; 16])
}

#[test]
fn a_marker_round_trips_with_its_writer() {
    let bytes = encode_marker(EpochId(4), writer()).unwrap();
    let file = decode_marker(EpochId(4), &bytes).unwrap();
    assert_eq!(file.body, EpochId(4));
    assert_eq!(file.writer, writer());
    assert_eq!(file.format_version, MARKER_FORMAT_VERSION);
    assert_eq!(marker_path(EpochId(4)), "commits/4");
}

#[test]
fn a_marker_of_another_group_is_refused() {
    let bytes = encode_marker(EpochId(4), writer()).unwrap();
    let err = decode_marker(EpochId(5), &bytes).unwrap_err();
    assert!(matches!(err, CheckpointFileError::Body { .. }), "{err}");
}

#[test]
fn a_torn_marker_or_another_kind_is_refused() {
    let bytes = encode_marker(EpochId(1), writer()).unwrap();
    let torn = &bytes[..bytes.len() - 1];
    assert!(matches!(
        decode_marker(EpochId(1), torn),
        Err(CheckpointFileError::Checksum(_))
    ));
    let record =
        checkpoint_file::encode("epoch_record", 1, writer(), &MarkerJson { c: 1 }).unwrap();
    assert!(matches!(
        decode_marker(EpochId(1), &record),
        Err(CheckpointFileError::Kind { .. })
    ));
}
