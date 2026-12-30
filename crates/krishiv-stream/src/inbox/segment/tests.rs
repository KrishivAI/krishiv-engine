// SPDX-License-Identifier: Apache-2.0
//! Tests of the segment file: round trips, damage, and files another build wrote.

use std::collections::HashMap;

use arrow_array::{Int64Array, StringArray};
use arrow_schema::{DataType, Field};

use super::*;

const W: WriterId = WriterId([7; 16]);

fn schema() -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
        ],
        HashMap::from([("source".to_owned(), "test".to_owned())]),
    ))
}

fn batch(ids: &[i64]) -> RecordBatch {
    let bodies: Vec<_> = ids
        .iter()
        .map(|i| (i % 2 == 0).then(|| format!("message {i}")))
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(bodies)),
        ],
    )
    .unwrap()
}

fn file(batches: &[RecordBatch]) -> Vec<u8> {
    encode_segment(2, 17, 5, W, &schema(), batches).unwrap()
}

#[test]
fn a_segment_reads_back_as_written() {
    let batches = vec![batch(&[1, 2, 3]), batch(&[4])];
    let bytes = file(&batches);
    let head = SegmentHead {
        lane: 2,
        seq: 17,
        generation: 5,
        rows: 4,
    };
    assert_eq!(decode_head(&bytes), Ok(head));
    let segment = decode_segment(&bytes).unwrap();
    assert_eq!(segment.head, head);
    // The inbox's own keys are gone from the schema, the receiver's are kept.
    assert_eq!(segment.schema, schema());
    assert_eq!(segment.batches, batches);
}

#[test]
fn an_empty_segment_keeps_its_schema() {
    let segment = decode_segment(&file(&[])).unwrap();
    assert_eq!(segment.head.rows, 0);
    assert_eq!(segment.schema, schema());
    assert!(segment.batches.is_empty());
}

/// A retried write must send the same bytes, also when it encodes again.
#[test]
fn the_same_segment_encodes_to_the_same_bytes() {
    assert_eq!(file(&[batch(&[1, 2])]), file(&[batch(&[1, 2])]));
}

#[test]
fn every_cut_and_every_flipped_byte_is_damage() {
    let bytes = file(&[batch(&[1, 2, 3])]);
    for cut in 0..bytes.len() {
        let e = decode_segment(&bytes[..cut]).err();
        assert!(e.is_some_and(|e| e.is_corrupt()), "cut at {cut}");
    }
    for at in 0..bytes.len() {
        let mut flipped = bytes.clone();
        flipped[at] ^= 1;
        let e = decode_segment(&flipped).err();
        assert!(e.is_some_and(|e| e.is_corrupt()), "flipped at {at}");
    }
}

#[test]
fn a_newer_version_is_refused_and_is_not_damage() {
    let newer = encode_bytes(SEGMENT_KIND, SEGMENT_FORMAT_VERSION + 1, W, b"other").unwrap();
    let e = decode_segment(&newer).err();
    assert!(matches!(e, Some(CheckpointFileError::Version { .. })));
    assert!(e.is_some_and(|e| !e.is_corrupt()));
}

#[test]
fn an_intact_file_with_a_wrong_body_is_a_hard_error() {
    let not_ipc = encode_bytes(SEGMENT_KIND, SEGMENT_FORMAT_VERSION, W, b"not arrow").unwrap();
    // An IPC stream without the inbox's metadata.
    let body = write_stream(&schema(), &[batch(&[1])]).unwrap();
    let untagged = encode_bytes(SEGMENT_KIND, SEGMENT_FORMAT_VERSION, W, &body).unwrap();
    for bytes in [not_ipc, untagged] {
        let e = decode_segment(&bytes).err();
        assert!(matches!(e, Some(CheckpointFileError::Body { .. })), "{e:?}");
    }
}

#[test]
fn a_batch_of_another_schema_is_not_written() {
    let other = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    assert!(encode_segment(0, 0, 1, W, &other, &[batch(&[1])]).is_err());
}
