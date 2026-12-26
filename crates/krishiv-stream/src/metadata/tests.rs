// SPDX-License-Identifier: Apache-2.0
//! The metadata file: round trip and refusals.

use super::*;

fn writer() -> WriterId {
    WriterId([3; 16])
}

fn file(id: &str) -> Vec<u8> {
    let body = MetadataJson {
        id: id.to_owned(),
        created_at_ms: 5,
    };
    checkpoint_file::encode(KIND, METADATA_FORMAT_VERSION, writer(), &body).unwrap()
}

#[test]
fn metadata_round_trips() {
    // A leading zero must survive the text form.
    let metadata = CheckpointMetadata {
        query_id: QueryId(0x0123_4567_89ab_cdef_0011_2233_4455_6677),
        created_at_ms: 1_766_000_000_000,
    };
    let bytes = encode_metadata(&metadata, writer()).unwrap();
    let read = decode_metadata(&bytes).unwrap();
    assert_eq!(read.body, metadata);
    assert_eq!(read.format_version, METADATA_FORMAT_VERSION);
}

#[test]
fn an_id_in_another_form_is_refused() {
    assert!(decode_metadata(&file("01234567-89ab-cdef-0011-223344556677")).is_ok());
    for id in [
        "",
        "query",
        "0123456789abcdef0011223344556677",
        "01234567-89AB-cdef-0011-223344556677",
        "+1234567-89ab-cdef-0011-223344556677",
    ] {
        let err = decode_metadata(&file(id)).unwrap_err();
        assert!(
            matches!(err, CheckpointFileError::Body { .. }),
            "{id}: {err}"
        );
    }
}

#[test]
fn a_torn_file_is_refused() {
    let bytes = file("01234567-89ab-cdef-0011-223344556677");
    assert!(matches!(
        decode_metadata(&bytes[..bytes.len() - 1]),
        Err(CheckpointFileError::Checksum(_))
    ));
}
